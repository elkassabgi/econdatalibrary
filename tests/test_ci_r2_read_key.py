"""CI jobs that only READ R2 get the read-only key, not the write key (2026-11-30).

The owner added the repository secrets R2_READ_ACCESS_KEY_ID and R2_READ_SECRET_ACCESS_KEY on 2026-11-30.
A job that only reads R2 must get that pair and must NOT get R2_WRITE_ACCESS_KEY_ID or
R2_WRITE_SECRET_ACCESS_KEY. R2_WRITE_ENDPOINT is allowed: it is the account URL, not a credential.

READ_ONLY_JOBS lists each job that is proven read-only, with the tool it runs. To add a job here, show
from the code each step runs that it does not write R2, and make the tool ask for
r2_util.client(write=False, require_read_key=True) - else the read pair is only a fallback.

The checks run over the parsed workflow files. Each check is also run on a planted bad workflow
(negative control), so a check that can never fail is caught.
"""
import os
import sys

import pytest
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
WF = os.path.join(ROOT, ".github", "workflows")

WRITE_KEY_NAMES = ("R2_WRITE_ACCESS_KEY_ID", "R2_WRITE_SECRET_ACCESS_KEY")
READ_KEY_NAMES = ("R2_READ_ACCESS_KEY_ID", "R2_READ_SECRET_ACCESS_KEY")

# (workflow file, job id) -> the tool the job runs. The tool must use require_read_key=True.
# EMPTY SINCE STEP 6d: served-receipt.yml compared users' answers with R2. After T0 users get the workstation's
# store, which a GitHub runner cannot read, so the workflow, its tool and its secret ECON_RECEIPT_API_KEY went with
# the verifier change. test_no_job_reads_r2_without_being_listed keeps this table honest.
READ_ONLY_JOBS = {}


def _load(name):
    with open(os.path.join(WF, name), encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _env_names(job):
    """Every env name the job's steps can see: workflow env is added by the caller, job env, step env."""
    names = set((job.get("env") or {}).keys())
    for step in job.get("steps") or []:
        names |= set((step.get("env") or {}).keys())
    return names


def _job_names(doc, job_id):
    return set((doc.get("env") or {}).keys()) | _env_names(doc["jobs"][job_id])


def _read_only_job_problems(doc, job_id):
    """A list of problems; empty means the job gets the read pair and no part of the write pair."""
    names = _job_names(doc, job_id)
    problems = [f"write-key name {n} reaches the job" for n in WRITE_KEY_NAMES if n in names]
    problems += [f"read-key name {n} is missing" for n in READ_KEY_NAMES if n not in names]
    return problems


def _mixed_jobs(doc):
    """Jobs that get BOTH a read-key name and a write-key name: a mix that r2_util would need to resolve."""
    out = []
    for job_id in (doc.get("jobs") or {}):
        names = _job_names(doc, job_id)
        if any(n in names for n in READ_KEY_NAMES) and any(n in names for n in WRITE_KEY_NAMES):
            out.append(job_id)
    return out


@pytest.mark.parametrize("wf,job_id", sorted(READ_ONLY_JOBS))
def test_a_read_only_job_gets_the_read_pair_and_not_the_write_key(wf, job_id):
    assert _read_only_job_problems(_load(wf), job_id) == []


@pytest.mark.parametrize("wf,job_id", sorted(READ_ONLY_JOBS))
def test_the_read_secrets_are_the_repository_secrets_of_the_same_name(wf, job_id):
    job = _load(wf)["jobs"][job_id]
    envs = [job.get("env") or {}] + [s.get("env") or {} for s in job.get("steps") or []]
    for n in READ_KEY_NAMES:
        vals = [e[n] for e in envs if n in e]
        assert vals and all(v == "${{ secrets.%s }}" % n for v in vals), n


@pytest.mark.parametrize("wf,job_id", sorted(READ_ONLY_JOBS))
def test_the_tool_of_a_read_only_job_asks_for_the_read_key_only(wf, job_id):
    """Parsed code, not text: a docstring that names require_read_key=True does not count."""
    import ast
    with open(os.path.join(ROOT, READ_ONLY_JOBS[(wf, job_id)]), encoding="utf-8") as fh:
        tree = ast.parse(fh.read())
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)
             and getattr(n.func, "attr", getattr(n.func, "id", None)) == "client"]
    kw = [{k.arg: getattr(k.value, "value", None) for k in c.keywords} for c in calls]
    assert kw, "the tool builds no R2 client"
    assert all(k.get("require_read_key") is True and k.get("write") is not True for k in kw), kw


def _unlisted_readers(docs, listed):
    """(workflow, job) pairs that see a read-key name and are not in the table."""
    return sorted((name, j) for name, doc in docs.items() for j in (doc.get("jobs") or {})
                  if any(n in _job_names(doc, j) for n in READ_KEY_NAMES) and (name, j) not in listed)


def test_no_job_reads_r2_without_being_listed():
    docs = {n: _load(n) for n in os.listdir(WF) if n.endswith((".yml", ".yaml"))}
    assert _unlisted_readers(docs, READ_ONLY_JOBS) == []


def test_control_an_unlisted_reader_is_reported():
    assert _unlisted_readers({"w.yml": _planted({"R2_READ_ACCESS_KEY_ID": "x"})}, {}) == [("w.yml", "j")]


def test_no_workflow_job_gets_both_the_read_pair_and_the_write_key():
    bad = {name: _mixed_jobs(_load(name)) for name in sorted(os.listdir(WF)) if name.endswith((".yml", ".yaml"))}
    assert {k: v for k, v in bad.items() if v} == {}


# ---- negative controls: each check fires on a planted bad workflow ----------------------------------------
def _planted(step_env):
    return {"jobs": {"j": {"steps": [{"run": "true", "env": step_env}]}}}


def test_control_a_write_key_in_a_read_only_job_is_reported():
    doc = _planted({"R2_WRITE_ENDPOINT": "x", "R2_READ_ACCESS_KEY_ID": "x", "R2_READ_SECRET_ACCESS_KEY": "x",
                    "R2_WRITE_SECRET_ACCESS_KEY": "x"})
    assert _read_only_job_problems(doc, "j") == ["write-key name R2_WRITE_SECRET_ACCESS_KEY reaches the job"]
    assert _mixed_jobs(doc) == ["j"]


def test_control_a_write_key_at_workflow_level_is_reported():
    doc = _planted({"R2_READ_ACCESS_KEY_ID": "x", "R2_READ_SECRET_ACCESS_KEY": "x"})
    doc["env"] = {"R2_WRITE_ACCESS_KEY_ID": "x"}
    assert _read_only_job_problems(doc, "j") == ["write-key name R2_WRITE_ACCESS_KEY_ID reaches the job"]


def test_control_a_missing_read_name_is_reported():
    doc = _planted({"R2_WRITE_ENDPOINT": "x", "R2_READ_ACCESS_KEY_ID": "x"})
    assert _read_only_job_problems(doc, "j") == ["read-key name R2_READ_SECRET_ACCESS_KEY is missing"]


def test_control_the_endpoint_alone_is_allowed():
    doc = _planted({"R2_WRITE_ENDPOINT": "x", "R2_READ_ACCESS_KEY_ID": "x", "R2_READ_SECRET_ACCESS_KEY": "x"})
    assert _read_only_job_problems(doc, "j") == [] and _mixed_jobs(doc) == []
