"""Pins what PR #378 added to .github/workflows/updater-heavy.yml for unctad_ictgoods (ledger R2590, review of
2026-12-14: a workflow with the member removed, and one with the keys given to another leg, both passed the whole
suite).

Four facts, each read from the PARSED workflow, never from a substring of the whole file:
  1. unctad_ictgoods is in the heavy matrix list (the ALL='[...]' JSON of the setup job) and is its LAST member;
  2. the two UNCTAD secret references are in the env of the ONE step that runs the updater, each exactly
     conditional on matrix.source == 'unctad_ictgoods' with the || '' fallback;
  3. no UNCTAD_ key and no secrets.UNCTAD_ reference is anywhere else in the file (workflow env, a job env,
     another step, a `with:` input, a run script);
  4. the two secret NAMES are the ones updater-daily.yml passes.

Every check takes the parsed workflow as an argument and returns a list of problems, so a mutant can be fed to
it. The mutants at the end are part of the test: each one must make its check report a problem (a check that
cannot fail proves nothing).
"""
from __future__ import annotations

import copy
import json
import os
import re
import sys

import pytest
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKFLOWS = os.path.join(ROOT, ".github", "workflows")
HEAVY = os.path.join(WORKFLOWS, "updater-heavy.yml")
DAILY = os.path.join(WORKFLOWS, "updater-daily.yml")

MEMBER = "unctad_ictgoods"
SECRETS = ("UNCTAD_CLIENT_ID", "UNCTAD_API_KEY")
RUN_STEP_ID = "run_updater"

# The literal the four readers of the matrix take (updater/registry.py _paused_run_members,
# tools/audit_schedule_coverage.py, tools/status_where_and_proven.py, catalog/gen_site.py), here anchored to a
# whole line of the script; test_the_registry_reader_sees_the_same_list holds the two readings together.
ALL_RE = re.compile(r"\s*ALL='(\[[^']*\])'\s*")
# The word `secrets` in any use that is not `secrets.<PLAIN_NAME>`: toJSON(secrets), toJSON(secrets.*),
# `${{ secrets }}`, secrets['X'], `secrets: inherit`. Such a use passes keys without naming them (or by an index
# this test would have to resolve), so it is refused anywhere in the file outside comment lines.
UNNAMED_SECRETS_RE = re.compile(r"(?<![\w.-])secrets\b(?!\.[A-Za-z_][A-Za-z0-9_]*(?![\w.*\[(]))", re.I)
# A reference to one of the UNCTAD secrets in any spelling GitHub accepts (names are case-insensitive):
# secrets.UNCTAD_X, secrets['UNCTAD_X'], secrets["UNCTAD_X"].
SECRET_REF_RE = re.compile(r"secrets\s*(?:\.\s*|\[\s*['\"])\s*(unctad_[a-z0-9_]*)", re.I)


def load(path: str) -> dict:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def wanted_expr(name: str) -> str:
    return "${{ matrix.source == '" + MEMBER + "' && secrets." + name + " || '' }}"


# ------------------------------------------------------------------ readers
def leaves(node, path=()):
    """Every scalar of the parsed YAML as (path, value); a path is the tuple of keys and list indexes."""
    if isinstance(node, dict):
        for k, v in node.items():
            yield from leaves(v, path + (k,))
    elif isinstance(node, list):
        for i, v in enumerate(node):
            yield from leaves(v, path + (i,))
    else:
        yield path, node


def matrix_members(wf: dict) -> list:
    """The heavy matrix list, as the workflow builds it: the setup job's `pick` step holds ONE shell assignment
    ALL='[...]'; its output `sources` is what the heavy job's matrix reads through fromJSON. Comment lines of the
    script are left out first, so text in a comment can never be read as the list."""
    jobs = wf["jobs"]
    picks = [s for s in jobs["setup"]["steps"] if s.get("id") == "pick"]
    assert len(picks) == 1, f"setup must have exactly one step with id pick, found {len(picks)}"
    assert jobs["setup"]["outputs"]["sources"] == "${{ steps.pick.outputs.sources }}"
    assert jobs["heavy"]["strategy"]["matrix"]["source"] == "${{ fromJSON(needs.setup.outputs.sources) }}"
    code = [ln for ln in picks[0]["run"].splitlines() if not ln.lstrip().startswith("#")]
    found = [m.group(1) for m in map(ALL_RE.fullmatch, code) if m]
    assert len(found) == 1, f"the pick script must hold exactly one line ALL='[...]', found {len(found)}"
    assert sum(ln.count("ALL=") for ln in code) == 1, "ALL= is assigned more than once in the pick script"
    members = json.loads(found[0])
    assert isinstance(members, list) and all(isinstance(x, str) for x in members), members
    assert len(members) > 1, "a list of one member makes 'last' mean nothing"
    return members


def run_step_index(wf: dict) -> int:
    """Index of the ONE step of the heavy job that runs the updater on the leg's source."""
    steps = wf["jobs"]["heavy"]["steps"]
    hits = [i for i, s in enumerate(steps) if s.get("id") == RUN_STEP_ID]
    assert len(hits) == 1, f"expected exactly one step with id {RUN_STEP_ID} in the heavy job, found {len(hits)}"
    step = steps[hits[0]]
    assert "python -m updater.run ${args}" in (step.get("run") or ""), "the step no longer runs the updater"
    assert "uses" not in step, "the updater step must be a run step, not an action"
    assert not any(RUN_STEP_ID == s.get("id") for j in wf["jobs"].values() if j is not wf["jobs"]["heavy"]
                   for s in j.get("steps") or []), f"another job also has a step with id {RUN_STEP_ID}"
    return hits[0]


def unctad_touches(wf: dict) -> list:
    """Every place in the parsed workflow that names an UNCTAD key or references an UNCTAD secret:
    (path, value) for a leaf whose own key starts with UNCTAD_ (any case), whose value references such a secret,
    or whose value passes every secret at once."""
    out = []
    for path, value in leaves(wf):
        key = path[-1] if path else ""
        text = value if isinstance(value, str) else ""
        code = "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith("#"))
        if (isinstance(key, str) and ("UNCTAD_" in key.upper() or key.lower() == "secrets")) \
                or SECRET_REF_RE.search(text) or UNNAMED_SECRETS_RE.search(code):
            out.append((path, value))
    return out


# ------------------------------------------------------------------ the checks (each returns its problems)
def problems_member(wf: dict) -> list:
    """Fact 1a: the member is in the list, exactly once, and the list holds no duplicate."""
    members = matrix_members(wf)
    out = []
    if members.count(MEMBER) != 1:
        out.append(f"{MEMBER} must be in the heavy matrix list exactly once, found {members.count(MEMBER)}")
    if len(set(members)) != len(members):
        out.append("the heavy matrix list holds a duplicate member")
    return out


LAST_WHY = (
    f"{MEMBER} must be the LAST member of the heavy matrix list (ALL='[...]' in the setup job of "
    "updater-heavy.yml). WHY: the legs run one at a time (max-parallel: 1), and this leg is long on a release "
    "day (run 49275769045, 2026-12-14: the unit took 4,667 s), so a member placed after it waits for it. "
    "WHAT TO DO: put a new member BEFORE it. If a member must come after it on purpose (for example a second "
    "long leg), change this test together with the comment at the list, in the same pull request.")


def problems_member_last(wf: dict) -> list:
    """Fact 1b, on its own so that its failure text is about the position only."""
    members = matrix_members(wf)
    return [] if members[-1] == MEMBER else [f"{LAST_WHY} The last member now is {members[-1]!r}."]


def problems_step_secrets(wf: dict) -> list:
    """Fact 2: on the updater step, the UNCTAD keys are exactly the two, and each value is exactly the
    conditional expression (equality on the whole value, runs of spaces folded; never a substring)."""
    env = wf["jobs"]["heavy"]["steps"][run_step_index(wf)].get("env") or {}
    out = []
    keys = sorted(k for k in env if "UNCTAD" in str(k).upper())
    if keys != sorted(SECRETS):
        out.append(f"the updater step's UNCTAD env keys must be exactly {sorted(SECRETS)}, found {keys}")
    for name in SECRETS:
        got = env.get(name)
        if got is None:
            out.append(f"the updater step's env has no {name}")
        elif " ".join(str(got).split()) != wanted_expr(name):
            out.append(f"{name} on the updater step must be exactly {wanted_expr(name)!r}, found {got!r}")
    return out


def problems_secrets_elsewhere(wf: dict) -> list:
    """Fact 3: the only UNCTAD places in the whole file are the two env keys of the updater step."""
    allowed = {("jobs", "heavy", "steps", run_step_index(wf), "env", name) for name in SECRETS}
    return [f"UNCTAD key or secret outside the updater step's env: {'/'.join(map(str, path))} = {value!r}"
            for path, value in unctad_touches(wf) if path not in allowed]


def problems_raw_text(text: str) -> list:
    """Fact 3 again, with a second instrument that does not depend on the YAML walk: in the file's text with
    full-line # comments removed, `secrets.UNCTAD_` occurs exactly twice, once per name and each time on the line
    of its own env key with the whole conditional value; and nothing passes secrets without naming them."""
    lines = [ln for ln in text.splitlines() if not ln.lstrip().startswith("#")]
    out = []
    refs = [ln.strip() for ln in lines if re.search(r"secrets\s*\.\s*unctad_", ln, re.I)]
    n = sum(len(re.findall(r"secrets\s*\.\s*unctad_", ln, re.I)) for ln in lines)
    if n != 2:
        out.append(f"secrets.UNCTAD_ must occur exactly 2 times outside comment lines, found {n}")
    want = sorted(f"{name}: {wanted_expr(name)}" for name in SECRETS)
    if sorted(" ".join(r.split()) for r in refs) != want:
        out.append(f"the lines that reference an UNCTAD secret must be exactly {want}, found {refs}")
    hit = [ln.strip() for ln in lines if UNNAMED_SECRETS_RE.search(ln)]
    if hit:
        out.append(f"`secrets` is used in a form that is not secrets.<NAME>: {hit}")
    return out


def problems_one_leg_at_a_time(wf: dict) -> list:
    """LAST_WHY rests on this: the legs of the heavy job run one at a time."""
    got = wf["jobs"]["heavy"]["strategy"].get("max-parallel")
    return [] if got == 1 and got is not True else [f"the heavy job's max-parallel must be 1, found {got!r}"]


def secret_names(wf: dict) -> set:
    return {m.group(1).upper() for _path, value in leaves(wf) if isinstance(value, str)
            for m in SECRET_REF_RE.finditer(value)}


def problems_same_names_as_daily(heavy: dict, daily: dict) -> list:
    """Fact 4: heavy and daily reference the same two secret names, and daily's env keys carry those names."""
    out = []
    if secret_names(heavy) != set(SECRETS):
        out.append(f"updater-heavy.yml references UNCTAD secrets {sorted(secret_names(heavy))}, "
                   f"expected {sorted(SECRETS)}")
    if secret_names(daily) != set(SECRETS):
        out.append(f"updater-daily.yml references UNCTAD secrets {sorted(secret_names(daily))}, "
                   f"expected {sorted(SECRETS)}")
    for name in SECRETS:
        vals = [v for path, v in leaves(daily) if path and path[-1] == name and len(path) >= 2 and path[-2] == "env"]
        if not vals or any(" ".join(str(v).split()) != "${{ secrets." + name + " }}" for v in vals):
            out.append(f"updater-daily.yml must pass env {name} from the secret of the same name, found {vals!r}")
    return out


# ------------------------------------------------------------------ the real files
@pytest.fixture(scope="module")
def heavy():
    return load(HEAVY)


@pytest.fixture(scope="module")
def daily():
    return load(DAILY)


@pytest.fixture(scope="module")
def heavy_text():
    with open(HEAVY, encoding="utf-8") as f:
        return f.read()


def test_member_is_in_the_heavy_matrix_exactly_once(heavy):
    assert problems_member(heavy) == []


def test_member_is_the_last_of_the_heavy_matrix(heavy):
    assert problems_member_last(heavy) == []
    assert problems_one_leg_at_a_time(heavy) == []


def test_unctad_secrets_are_on_the_updater_step_and_conditional_on_the_member(heavy):
    assert problems_step_secrets(heavy) == []


def test_no_unctad_key_or_secret_anywhere_else_in_the_heavy_workflow(heavy, heavy_text):
    assert problems_secrets_elsewhere(heavy) == []
    # the instrument sees the two real references (a walk that found nothing would pass the line above)
    assert len(unctad_touches(heavy)) == 2
    assert set(heavy["jobs"]) == {"guard", "setup", "heavy"}, (
        "updater-heavy.yml has a job this test does not know. The walk above already covers every job; add the "
        "new job's name here once you have checked that it needs no UNCTAD key.")
    for job_name, job in heavy["jobs"].items():
        assert not [k for k in (job.get("env") or {}) if "UNCTAD" in str(k).upper()], job_name
    assert not [k for k in (heavy.get("env") or {}) if "UNCTAD" in str(k).upper()]
    assert problems_raw_text(heavy_text) == []


def test_heavy_uses_the_same_two_secret_names_as_daily(heavy, daily):
    assert secret_names(daily), "updater-daily.yml references no UNCTAD secret: the comparison would be empty"
    assert problems_same_names_as_daily(heavy, daily) == []


def test_the_registry_reader_sees_the_same_list(heavy, heavy_text, tmp_path):
    """Drift guard (R349): updater/registry.py reads the list with its own regex over the whole file. On the real
    file it must give the members this test parses out of the setup step."""
    sys.path.insert(0, ROOT)
    try:
        from updater import registry
    finally:
        sys.path.remove(ROOT)
    got = registry._paused_run_members(ROOT)["updater-heavy.yml"]
    # and the sources that this workflow runs only when `source` names one
    extra = set(json.loads(re.search(r"EXTRA='(\[[^']*\])'", heavy_text).group(1)))
    assert extra and not extra & set(matrix_members(heavy))
    assert got == set(matrix_members(heavy)) | extra and MEMBER in got


# ------------------------------------------------------------------ mutants: every check must be able to fail
def _pick(wf):
    return [s for s in wf["jobs"]["setup"]["steps"] if s.get("id") == "pick"][0]


def _edit_list(wf, fn):
    step = _pick(wf)
    old = json.dumps(matrix_members(wf), separators=(",", ":"))
    assert old in step["run"], "the list is not written in compact JSON any more: update the mutant helper"
    members = json.loads(old)
    fn(members)
    step["run"] = step["run"].replace(old, json.dumps(members, separators=(",", ":")))


def _run_env(wf):
    return wf["jobs"]["heavy"]["steps"][run_step_index(wf)]["env"]


def m_member_removed(wf):
    _edit_list(wf, lambda m: m.remove(MEMBER))


def m_member_not_last(wf):
    def move(m):
        m.remove(MEMBER)
        m.insert(len(m) - 1, MEMBER)
    _edit_list(wf, move)


def m_member_first(wf):
    def move(m):
        m.remove(MEMBER)
        m.insert(0, MEMBER)
    _edit_list(wf, move)


def m_member_misspelt(wf):
    _edit_list(wf, lambda m: m.__setitem__(m.index(MEMBER), "unctad_ictgood"))


def m_member_twice(wf):
    _edit_list(wf, lambda m: m.append(MEMBER))


def m_one_secret_unconditional(wf):
    _run_env(wf)["UNCTAD_API_KEY"] = "${{ secrets.UNCTAD_API_KEY }}"


def m_secret_given_to_another_leg(wf):
    _run_env(wf)["UNCTAD_CLIENT_ID"] = wanted_expr("UNCTAD_CLIENT_ID").replace(MEMBER, "un_wpp")


def m_secret_condition_inverted(wf):
    _run_env(wf)["UNCTAD_API_KEY"] = wanted_expr("UNCTAD_API_KEY").replace("==", "!=")


def m_secret_fallback_dropped(wf):
    _run_env(wf)["UNCTAD_API_KEY"] = wanted_expr("UNCTAD_API_KEY").replace(" || ''", "")


def m_one_secret_missing_on_the_step(wf):
    del _run_env(wf)["UNCTAD_CLIENT_ID"]


def m_secret_at_job_env(wf):
    wf["jobs"]["heavy"]["env"]["UNCTAD_API_KEY"] = "${{ secrets.UNCTAD_API_KEY }}"


def m_secret_at_job_env_under_another_name(wf):
    wf["jobs"]["heavy"]["env"]["DATA_KEY"] = "${{ secrets.UNCTAD_API_KEY }}"


def m_secret_at_workflow_env(wf):
    wf["env"] = {"UNCTAD_CLIENT_ID": "${{ secrets.UNCTAD_CLIENT_ID }}"}


def m_secret_on_another_step(wf):
    steps = wf["jobs"]["heavy"]["steps"]
    other = [s for s in steps if s.get("id") == "pull_state"][0]
    other["env"] = {"UNCTAD_API_KEY": wanted_expr("UNCTAD_API_KEY")}


def m_secret_in_another_job(wf):
    wf["jobs"]["setup"]["steps"][0]["env"] = {"UNCTAD_API_KEY": "${{ secrets.UNCTAD_API_KEY }}"}


def m_secret_in_an_action_input(wf):
    step = [s for s in wf["jobs"]["heavy"]["steps"] if "uses" in s][0]
    step.setdefault("with", {})["token"] = "${{ secrets['UNCTAD_API_KEY'] }}"


def m_all_secrets_on_another_step(wf):
    other = [s for s in wf["jobs"]["heavy"]["steps"] if s.get("id") == "pull_state"][0]
    other["env"] = {"EVERYTHING": "${{ toJSON(secrets) }}"}


def m_all_secrets_star_on_another_step(wf):
    other = [s for s in wf["jobs"]["heavy"]["steps"] if s.get("id") == "pull_state"][0]
    other["env"] = {"EVERYTHING": "${{ toJSON(secrets.*) }}"}


def m_secrets_object_as_env(wf):
    other = [s for s in wf["jobs"]["heavy"]["steps"] if s.get("id") == "pull_state"][0]
    other["env"] = "${{ secrets }}"


def m_secrets_inherit(wf):
    wf["jobs"]["heavy"]["secrets"] = "inherit"


def m_max_parallel_2(wf):
    wf["jobs"]["heavy"]["strategy"]["max-parallel"] = 2


def m_max_parallel_gone(wf):
    del wf["jobs"]["heavy"]["strategy"]["max-parallel"]


def m_a_third_unctad_secret(wf):
    _run_env(wf)["UNCTAD_OTHER"] = "${{ matrix.source == '" + MEMBER + "' && secrets.UNCTAD_OTHER || '' }}"


MUTANTS = [
    (m_member_removed, problems_member),
    (m_member_removed, problems_member_last),
    (m_member_not_last, problems_member_last),
    (m_member_first, problems_member_last),
    (m_member_misspelt, problems_member),
    (m_member_twice, problems_member),
    (m_one_secret_unconditional, problems_step_secrets),
    (m_secret_given_to_another_leg, problems_step_secrets),
    (m_secret_condition_inverted, problems_step_secrets),
    (m_secret_fallback_dropped, problems_step_secrets),
    (m_one_secret_missing_on_the_step, problems_step_secrets),
    (m_secret_at_job_env, problems_secrets_elsewhere),
    (m_secret_at_job_env_under_another_name, problems_secrets_elsewhere),
    (m_secret_at_workflow_env, problems_secrets_elsewhere),
    (m_secret_on_another_step, problems_secrets_elsewhere),
    (m_secret_in_another_job, problems_secrets_elsewhere),
    (m_secret_in_an_action_input, problems_secrets_elsewhere),
    (m_all_secrets_on_another_step, problems_secrets_elsewhere),
    (m_a_third_unctad_secret, problems_secrets_elsewhere),
    (m_a_third_unctad_secret, problems_step_secrets),
    (m_all_secrets_star_on_another_step, problems_secrets_elsewhere),
    (m_secrets_object_as_env, problems_secrets_elsewhere),
    (m_secrets_inherit, problems_secrets_elsewhere),
    (m_max_parallel_2, problems_one_leg_at_a_time),
    (m_max_parallel_gone, problems_one_leg_at_a_time),
]


@pytest.mark.parametrize("mutate,check", MUTANTS, ids=[f"{m.__name__}-{c.__name__}" for m, c in MUTANTS])
def test_each_mutant_of_the_workflow_is_caught(heavy, mutate, check):
    wf = copy.deepcopy(heavy)
    assert check(wf) == [], "the check must be clean on the real workflow before the mutation"
    mutate(wf)
    assert wf != heavy, "the mutation changed nothing"
    assert check(wf), f"{check.__name__} did not see {mutate.__name__}"


def test_a_wrong_secret_name_in_either_workflow_is_caught(heavy, daily):
    wf = copy.deepcopy(daily)
    hit = [(path, v) for path, v in leaves(wf) if path and path[-1] == "UNCTAD_API_KEY"]
    assert len(hit) == 1
    node = wf
    for k in hit[0][0][:-1]:
        node = node[k]
    node["UNCTAD_API_KEY"] = "${{ secrets.UNCTAD_KEY }}"
    assert problems_same_names_as_daily(heavy, wf)
    wf = copy.deepcopy(heavy)
    _run_env(wf)["UNCTAD_API_KEY"] = wanted_expr("UNCTAD_KEY")
    assert problems_same_names_as_daily(wf, daily)


def test_moving_the_member_keeps_the_membership_check_clean_and_names_the_remedy(heavy):
    """The two facts are separate: a member moved from the last place is still a member, and the position check
    says what to do."""
    wf = copy.deepcopy(heavy)
    m_member_not_last(wf)
    assert problems_member(wf) == []
    (msg,) = problems_member_last(wf)
    was_second_last = matrix_members(heavy)[-2]
    assert "put a new member BEFORE it" in msg and repr(was_second_last) in msg


def test_a_new_member_put_before_the_member_passes(heavy):
    """The remedy the failure text gives must itself pass: a new member placed before unctad_ictgoods."""
    wf = copy.deepcopy(heavy)
    _edit_list(wf, lambda m: m.insert(m.index(MEMBER), "member_added_by_this_test"))
    assert "member_added_by_this_test" in matrix_members(wf) and len(matrix_members(wf)) == len(matrix_members(heavy)) + 1
    assert problems_member(wf) == [] and problems_member_last(wf) == []
    m_member_not_last(wf)
    (msg,) = problems_member_last(wf)
    assert repr("member_added_by_this_test") in msg


RAW_MUTANTS = [
    ("unconditional", lambda t: t.replace(wanted_expr("UNCTAD_API_KEY"), "${{ secrets.UNCTAD_API_KEY }}")),
    ("another leg", lambda t: t.replace(wanted_expr("UNCTAD_CLIENT_ID"),
                                        wanted_expr("UNCTAD_CLIENT_ID").replace(MEMBER, "un_wpp"))),
    ("third reference", lambda t: t.replace("      AQUEDUCT_BACKEND: r2\n",
                                            "      AQUEDUCT_BACKEND: r2\n      X: ${{ secrets.UNCTAD_API_KEY }}\n")),
    ("reference in a script", lambda t: t.replace("          set -o pipefail\n",
                                                  "          set -o pipefail\n"
                                                  "          echo ${{ secrets.unctad_api_key }}\n")),
    ("reference removed", lambda t: t.replace("UNCTAD_API_KEY: " + wanted_expr("UNCTAD_API_KEY"),
                                              "UNCTAD_API_KEY: ''")),
    ("all secrets", lambda t: t.replace("      AQUEDUCT_BACKEND: r2\n",
                                        "      AQUEDUCT_BACKEND: r2\n      ALL_OF_THEM: ${{ toJSON(secrets) }}\n")),
    ("index form", lambda t: t.replace("      AQUEDUCT_BACKEND: r2\n",
                                       "      AQUEDUCT_BACKEND: r2\n      X: ${{ secrets['UNCTAD_API_KEY'] }}\n")),
    ("all secrets star", lambda t: t.replace("      AQUEDUCT_BACKEND: r2\n",
                                             "      AQUEDUCT_BACKEND: r2\n      E: ${{ toJSON(secrets.*) }}\n")),
    ("secrets object", lambda t: t.replace("        id: pull_state\n",
                                           "        id: pull_state\n        env: ${{ secrets }}\n")),
    ("inherit", lambda t: t.replace("    timeout-minutes: 300\n", "    timeout-minutes: 300\n    secrets: inherit\n")),
]


@pytest.mark.parametrize("name,mutate", RAW_MUTANTS, ids=[n for n, _m in RAW_MUTANTS])
def test_each_mutant_of_the_text_is_caught_by_the_raw_scan(heavy_text, name, mutate):
    text = heavy_text.replace("\r\n", "\n")
    assert problems_raw_text(text) == []
    mutant = mutate(text)
    assert mutant != text, f"the mutation {name!r} changed nothing"
    assert problems_raw_text(mutant), name


def test_the_raw_scan_does_not_count_a_comment_line(heavy_text):
    text = heavy_text.replace("\r\n", "\n")
    with_comment = text.replace("      AQUEDUCT_BACKEND: r2\n",
                                "      AQUEDUCT_BACKEND: r2\n      # not here: secrets.UNCTAD_API_KEY\n")
    assert with_comment != text and problems_raw_text(with_comment) == []


def test_a_list_in_a_comment_is_not_read_as_the_matrix(heavy):
    """A comment line that holds the text of a list must not change what this test reads: with a decoy placed
    first, the members are still the real ones (the whole-file regex of the four readers would take the decoy)."""
    wf = copy.deepcopy(heavy)
    step = _pick(wf)
    step["run"] = "# ALL='[\"decoy\",\"" + MEMBER + "\"]'\n" + step["run"]
    assert matrix_members(wf) == matrix_members(heavy)
