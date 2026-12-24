"""tools/check_part_notes.py: a note "we hold only a part" is named when the stored table says something else."""
from __future__ import annotations

import datetime as dt
import importlib.util
import json
import os
import random
import shutil
import subprocess

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOW = dt.datetime(2026, 12, 24, 12, 0, tzinfo=dt.timezone.utc)
MEN, WOMEN, BOTH, OTHER = "Sex=1", "Sex=2", "Sex=3", "Sex=4"
D = ["2024-12-31", "2025-12-31", "2026-12-31"]


@pytest.fixture(scope="module")
def C():
    spec = importlib.util.spec_from_file_location("check_part_notes_under_test", os.path.join(ROOT, "tools", "check_part_notes.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def store(root, tables, group=4, value=lambda: 1.0):
    """{table: {date: [series, ...]}} as the store writes it: sorted by key and date, in small row groups."""
    files = {}
    for t, days in tables.items():
        files.setdefault(t.split(":")[0], []).extend((f"{t}:{s}", dt.date.fromisoformat(d), value()) for d, ss in days.items() for s in ss)
    os.makedirs(root / "scb", exist_ok=True)
    for name, rows in files.items():
        k, d, v = zip(*sorted(rows))
        pq.write_table(pa.table({"series_key": list(k), "obs_date": pa.array(d, pa.date32()), "value": list(v)}),
                       root / "scb" / f"{name}.parquet", row_group_size=group)
    return str(root)


def up_to(d):
    return [f"Up to {d} we hold only: sex: men", f"Part of a table up to {d}: men"]


def before(d, steps=None):
    begin = f"between that date and {steps}" if steps else "on that date"
    return [f"Before {d} we hold only: sex: men. The other groups begin {begin}", f"Part of a table before {d}: men"]


def notices(one, late):
    n = [{"title": "T.", "text": "X.", "own": own, "action": "A.", "scope": {"ids": {"scb:" + t: w for t, w in ids.items()}}, "series": len(ids)}
         for own, ids in (("{words}. The title describes the whole table.", one), ("{words}.", late)) if ids]
    return {"other": {"title": "W.", "text": "Y.", "action": "Z."}, "scb": n}


def run(C, root, file, old=None, now=NOW):
    return C.check(file, C._opener(root), old or {}, now)


TRUE = {"A:X:one": {D[0]: [MEN], D[1]: [MEN]}, "A:X:late": {D[0]: [MEN], D[1]: [MEN, WOMEN, BOTH]}}
NOTES = notices({"A:X:one": up_to(D[1])}, {"A:X:late": before(D[1])})


def test_true_notes_are_quiet(C, tmp_path):
    res = run(C, store(tmp_path, TRUE), NOTES)
    assert (res["notes"], res["false"], res["old"], res["not_measured"]) == (2, [], [], [])
    assert res["keys"] == {"scb:A:X:one": ["sex: men", f"A:X:one:{MEN}"], "scb:A:X:late": ["sex: men", f"A:X:late:{MEN}"]}
    assert C.verdict(res, NOW)[0] == 0


@pytest.mark.parametrize("days, fact", [
    ({D[0]: [MEN], D[1]: [MEN], D[2]: [MEN]}, {"until": D[2]}),                                        # a new date, still one series
    ({D[0]: [MEN], D[1]: [MEN], D[2]: [MEN, WOMEN]}, {"before": D[2], "steps": None}),                 # a new date with others
])
def test_a_note_that_newer_dates_leave_true_is_old_and_never_red(C, tmp_path, days, fact):
    root = store(tmp_path, {**TRUE, "A:X:one": days})
    first = run(C, root, NOTES)
    later = NOW + dt.timedelta(days=400)
    res = run(C, root, NOTES, first, later)
    assert res["false"] == [] and [(x["id"], x["fact"]) for x in res["old"]] == [("scb:A:X:one", fact)]
    code, lines = C.verdict(res, later)
    assert code == 0 and len(lines) == 1 and "1 old" in lines[0]
    # then it becomes false: the 3 days begin on that day
    res = run(C, store(tmp_path, {**TRUE, "A:X:one": {D[0]: [MEN, WOMEN], D[1]: [MEN]}}), NOTES, res, later)
    assert res["old"] == [] and res["false"][0]["since"] == later.strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.mark.parametrize("name, days, fact", [
    ("A:X:one", {D[0]: [MEN], D[2]: [MEN]}, {"until": D[2]}),                                          # the date of the note is not there
    ("A:X:one", {D[0]: [MEN, WOMEN], D[1]: [MEN, WOMEN]}, {"loaded": True}),
    ("A:X:one", {D[0]: [MEN]}, {"until": D[0]}),                                                       # the last date went
    ("A:X:late", {D[0]: [MEN, WOMEN, BOTH], D[1]: [MEN, WOMEN, BOTH]}, {"loaded": True}),
    ("A:X:late", {D[0]: [MEN], D[1]: [MEN], D[2]: [MEN, WOMEN, BOTH]}, {"before": D[2], "steps": None}),
    ("A:X:late", {D[0]: [MEN], D[1]: [MEN]}, {"until": D[1]}),
    ("A:X:late", {D[0]: [MEN], D[1]: [MEN, WOMEN], D[2]: [MEN, WOMEN, BOTH, OTHER]}, {"before": D[1], "steps": D[2]}),
    ("A:X:late", {D[0]: [MEN], D[1]: [MEN, WOMEN], D[2]: [MEN, WOMEN, BOTH]}, {"before": D[1], "steps": D[2]}),
    ("A:X:late", {D[0]: [MEN], D[1]: [MEN, WOMEN, BOTH], D[2]: [MEN]}, None),                           # changing places
    ("A:X:late", {}, None),                                                                            # no row
])
def test_a_false_note_is_named_with_what_is_true(C, tmp_path, name, days, fact):
    res = run(C, store(tmp_path, {**TRUE, name: days}), NOTES)
    assert [(x["id"], x["fact"], x["since"]) for x in res["false"]] == [("scb:" + name, fact, "2026-12-24T12:00:00Z")]
    code, lines = C.verdict(res, NOW)
    assert code == 0 and "1 false" in lines[0] and name in lines[1]


def test_a_note_for_two_of_many_series(C, tmp_path):
    two = notices({"A:X:one": [f"Up to {D[1]} we hold only 2 series: sex: men, women", f"Part of a table up to {D[1]}: men, women"]}, {})
    true = {D[0]: [MEN], D[1]: [MEN, WOMEN]}
    assert run(C, store(tmp_path, {"A:X:one": true}), two)["false"] == []
    res = run(C, store(tmp_path, {"A:X:one": {**true, D[2]: [MEN, WOMEN]}}), two)
    assert res["false"] == [] and res["old"][0]["fact"] == {"until": D[2]}
    for days in ({D[0]: [MEN], D[1]: [MEN]}, {D[0]: [MEN], D[1]: [MEN, WOMEN, BOTH]}):                  # less, or more, than it says
        res = run(C, store(tmp_path, {"A:X:one": days}), two)
        assert len(res["false"]) == 1 and res["old"] == []


def test_what_counts_as_steps(C):
    assert C.fact_of([(D[0], 1), (D[1], 3), (D[2], 3)])[0] == {"before": D[1], "steps": None}
    assert C.fact_of([(D[0], 1), (D[1], 6), (D[2], 12)])[0] == {"before": D[1], "steps": None}          # a large table that grows


def test_red_after_three_days_and_since_stays(C, tmp_path):
    root = store(tmp_path, {**TRUE, "A:X:one": {D[0]: [MEN]}})
    first = run(C, root, NOTES)
    for days, code in ((3, 0), (3.1, 1)):
        later = NOW + dt.timedelta(days=days)
        res = run(C, root, NOTES, first, later)
        assert res["false"][0]["since"] == "2026-12-24T12:00:00Z"
        assert C.verdict(res, later)[0] == code
    good = run(C, store(tmp_path, TRUE), NOTES, first, NOW + dt.timedelta(days=5))
    assert good["false"] == []


def test_another_series_on_the_old_dates_needs_a_person(C, tmp_path):
    old = run(C, store(tmp_path, TRUE), NOTES)
    root = store(tmp_path, {**TRUE, "A:X:one": {D[0]: [WOMEN], D[1]: [WOMEN]}})
    for _ in range(2):                                      # it is not learned as the right one at the second run
        old = run(C, root, NOTES, old)
        assert [(x["fact"], "another series" in x["why"]) for x in old["false"]] == [(None, True)]
    # newer dates do not make another series only "old"
    assert len(run(C, store(tmp_path, {**TRUE, "A:X:one": {d: [WOMEN] for d in D}}), NOTES, old)["false"]) == 1
    # a person corrects the words: the check is quiet at once, and the new series is the known one from then on
    store(tmp_path, {**TRUE, "A:X:one": {D[0]: [WOMEN], D[1]: [WOMEN]}})
    right = notices({"A:X:one": [w.replace("men", "women") for w in up_to(D[1])]}, {"A:X:late": before(D[1])})
    good = run(C, root, right, old)
    assert good["false"] == [] and good["keys"]["scb:A:X:one"] == ["sex: women", f"A:X:one:{WOMEN}"]
    assert len(run(C, store(tmp_path, TRUE), right, good)["false"]) == 1


def test_a_table_whose_name_begins_with_a_noted_name_is_another_table(C, tmp_path):
    root = store(tmp_path, {**TRUE, "A:X:one2": {D[0]: [MEN, WOMEN]}, "A:X:on": {D[2]: [MEN, WOMEN]}})
    assert run(C, root, NOTES)["false"] == []


def test_row_groups_without_a_noted_table_are_not_read(C, tmp_path):
    many = {f"A:{c}:t": {d: [MEN, WOMEN] for d in D} for c in "BCDEFGH"}
    res = run(C, store(tmp_path, {**TRUE, **many}), NOTES)
    assert res["false"] == [] and 0 < res["row_groups"][0] < res["row_groups"][1]


def test_what_cannot_be_read_is_not_true(C, tmp_path):
    root = store(tmp_path, TRUE)
    first = run(C, root, NOTES)
    more = notices({"A:X:one": up_to(D[1]), "B:X:t": up_to(D[1])}, {"A:X:late": ["We hold men", "men"]})
    res = run(C, root, more, first)
    assert {x["id"]: x["why"] for x in res["not_measured"]} == {
        "scb:B:X:t": "B.parquet: FileNotFoundError", "scb:A:X:late": "the words of the note have no form that this program knows"}
    assert C.verdict(res, NOW)[0] == 4
    assert res["keys"]["scb:A:X:late"] == ["sex: men", f"A:X:late:{MEN}"]
    for days, code in ((3, 4), (3.1, 1)):                   # one bad read is not red, a note that nobody can check is
        later = NOW + dt.timedelta(days=days)
        assert C.verdict(run(C, root, more, res, later), later)[0] == code
    other = {"made": [{**NOTES["scb"][0], "scope": {"ids": {"made:t": up_to(D[1])}}}]}
    assert C.verdict(run(C, root, other), NOW)[0] == 4


def test_main_keeps_since_over_a_run_that_could_not_read(C, tmp_path, capsys):
    root, notes, out = tmp_path / "s", tmp_path / "n.json", tmp_path / "r.json"
    notes.write_text(json.dumps(NOTES), encoding="utf-8")
    store(root, {**TRUE, "A:X:one": {D[2]: [MEN]}})
    go = ["--root", str(root), "--file", str(notes), "--out", str(out)]
    assert C.main(go) == 0
    r = json.loads(out.read_text())
    r["false"][0]["since"] = "2020-01-01T00:00:00Z"
    out.write_text(json.dumps(r))
    os.rename(root / "scb" / "A.parquet", root / "scb" / "away")
    assert C.main(go) == 4
    os.rename(root / "scb" / "away", root / "scb" / "A.parquet")
    assert C.main(go) == 1
    assert "FALSE since 2020-01-01" in capsys.readouterr().out
    assert [x[:15] for x in json.loads(out.read_text())["lines"]] == ["part notes: RED", "  FALSE since 2"]
    for bad in ("no json", "[]", '{"false": [1]}'):                        # said one time, then begun again
        out.write_text(bad)
        assert C.main(go) == 4 and "the last result could not be read" in capsys.readouterr().out
        assert C.main(go) == 0 and len(json.loads(out.read_text())["false"]) == 1
    assert C.main(go[:2] + ["--file", str(tmp_path / "none"), "--out", str(tmp_path / "x")]) == 3


class Fake:
    """A store with ranged reads; with `swap` another version is there after the first read."""

    def __init__(self, data, swap=False):
        self.data, self.swap, self.calls = data, swap, []

    def get_range(self, key, rng, *, if_match=None):
        from updater.blob import bytes_range
        self.calls.append((key, rng, if_match))
        if self.swap and if_match:
            raise OSError("412")
        body, n, _ = bytes_range(self.data, rng)
        return body, n, "tag"


def test_the_ranges_give_the_same_answer_and_not_the_whole_file(C, tmp_path):
    big = {f"A:{'Y' if i % 2 else 'B'}{chr(65 + i // 26)}{chr(65 + i % 26)}:t": {f"{y}-12-31": [f"Sex={s}" for s in range(9)] for y in range(1960, 2026)}
           for i in range(200)}
    root = store(tmp_path, {**TRUE, **big}, group=5000, value=random.Random(1).random)
    with open(os.path.join(root, "scb", "A.parquet"), "rb") as f:
        data = f.read()
    fake = Fake(data)
    res = C.check(NOTES, lambda s, n: C._Ranges(fake, f"clean_full/{s}/{n}"), {}, NOW)
    want = run(C, root, NOTES)
    assert (res["false"], res["not_measured"], res["keys"]) == ([], [], want["keys"])
    assert fake.calls[0][0] == "clean_full/scb/A.parquet"
    assert len(fake.calls) > 1 and all(c[2] == "tag" for c in fake.calls[1:])
    assert 0 < res["bytes"] < len(data)
    bad = C.check(NOTES, lambda s, n: C._Ranges(Fake(data, swap=True), n), {}, NOW)
    assert len(bad["not_measured"]) == 2 and bad["false"] == []


@pytest.mark.parametrize("backend, after_t0, cloud", [("r2", False, True), ("r2", True, False), ("local", False, False)])
def test_which_store_is_read(C, tmp_path, monkeypatch, backend, after_t0, cloud):
    from core import cutover
    from updater import blob, config
    root = store(tmp_path, TRUE)
    with open(os.path.join(root, "scb", "A.parquet"), "rb") as f:
        fake = Fake(f.read())
    monkeypatch.setenv("AQUEDUCT_BACKEND", backend)
    monkeypatch.setattr(cutover, "is_cut_over", lambda *a, **k: after_t0)
    monkeypatch.setattr(config, "source_dir", lambda s: os.path.join(root, s))
    monkeypatch.setattr(blob, "R2Blob", lambda write=True: fake if not write else pytest.fail("a store that can write"))
    res = C.check(NOTES, C._opener(None), {}, NOW)
    assert res["false"] == res["not_measured"] == [] and bool(fake.calls) == cloud


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not here")
def test_the_correction_makes_every_note_true_again(C, tmp_path):
    """check -> correct() of catalog/sync_notices.mjs -> check: nothing is false, except what needs a person."""
    tables = {"A:X:one": {D[0]: [MEN], D[1]: [MEN], D[2]: [MEN]}, "A:X:turns": {D[0]: [MEN], D[1]: [MEN], D[2]: [MEN, WOMEN, BOTH]},
              "A:X:full": {D[0]: [MEN, WOMEN]}, "A:X:late": TRUE["A:X:late"], "A:X:back": {D[0]: [MEN]},
              "A:X:steps": {D[0]: [MEN], D[1]: [MEN, WOMEN], D[2]: [MEN, WOMEN, BOTH, OTHER]},
              "A:X:mixed": {D[0]: [MEN], D[1]: [MEN, WOMEN], D[2]: [MEN]}}
    file = notices({t: up_to(D[1]) for t in ("A:X:one", "A:X:turns", "A:X:full")},
                   {t: before(D[1]) for t in ("A:X:late", "A:X:back", "A:X:steps", "A:X:mixed")})
    root = store(tmp_path, tables)
    res = run(C, root, file)
    assert len(res["false"]) == 4 and len(res["old"]) == 2
    (tmp_path / "in.json").write_text(json.dumps([file, res]), encoding="utf-8")
    prog = tmp_path / "go.mjs"
    prog.write_text('import { readFileSync } from "node:fs";\nconst { correct } = await import(process.argv[2]);\n'
                    'const [file, result] = JSON.parse(readFileSync(process.argv[3], "utf8"));\n'
                    'const lines = correct(file, result, process.argv[4]?.split(","));\nconsole.log(JSON.stringify([file, lines]));\n', encoding="utf-8")
    url = "file:///" + os.path.join(ROOT, "catalog", "sync_notices.mjs").replace("\\", "/").lstrip("/")

    def go(*a):
        p = subprocess.run(["node", str(prog), url, str(tmp_path / "in.json"), *a], capture_output=True, text=True, encoding="utf-8", timeout=60)
        assert p.returncode == 0, p.stderr
        return json.loads(p.stdout)
    # without a person's word no note goes out, and none says that the other groups are there
    new, lines = go()
    assert sum(x.startswith("NOT CONFIRMED") for x in lines) == 2
    assert new["scb"][0]["scope"]["ids"]["scb:A:X:full"] == new["scb"][0]["scope"]["ids"]["scb:A:X:turns"] == up_to(D[1])
    new, lines = go("scb:A:X:full,scb:A:X:turns")
    one, late = (n["scope"]["ids"] for n in new["scb"])
    assert [n["series"] for n in new["scb"]] == [2, 4] and new["other"] == file["other"]
    assert one == {"scb:A:X:one": up_to(D[2]), "scb:A:X:back": up_to(D[0])}
    assert late == {"scb:A:X:late": before(D[1]), "scb:A:X:turns": before(D[2]), "scb:A:X:steps": before(D[1], D[2]), "scb:A:X:mixed": before(D[1])}
    assert sum(x.startswith("TAKEN OUT") for x in lines) == 1 and sum(x.startswith("FOR A PERSON") for x in lines) == 1
    after = run(C, root, new, res)
    assert [x["id"] for x in after["false"]] == ["scb:A:X:mixed"] and after["old"] == []


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not here")
def test_the_one_command_corrects_the_file_and_the_copy_of_the_worker(C, tmp_path):
    repo, root, out = tmp_path / "repo", tmp_path / "s", tmp_path / "r.json"
    os.makedirs(repo / "catalog")
    os.makedirs(repo / "api" / "worker" / "src")
    shutil.copy(os.path.join(ROOT, "catalog", "sync_notices.mjs"), repo / "catalog")
    for name in ("withheld.json", "src/denylist.ts", "src/withheld.ts", "src/withheldFloor.ts"):
        shutil.copy(os.path.join(ROOT, "api", "worker", name), repo / "api" / "worker" / name)
    notes = repo / "catalog" / "source_notices.json"
    two = "we hold only 2 series: sex: men, women"
    file = notices({"A:X:one": up_to(D[1]), "A:X:two": [f"Up to {D[1]} {two}", f"Part of a table up to {D[1]}: men, women"]}, {"A:X:late": before(D[1])})
    notes.write_text(json.dumps(file, indent=2) + "\n", encoding="utf-8")
    store(root, {**TRUE, "A:X:one": {D[0]: [MEN], D[1]: [MEN], D[2]: [MEN]}, "A:X:two": {d: [MEN, WOMEN] for d in D}})

    def node(*a):
        p = subprocess.run(["node", str(repo / "catalog" / "sync_notices.mjs"), *a], capture_output=True, text=True, encoding="utf-8", timeout=60)
        return p.returncode, p.stdout + p.stderr
    go = ["--root", str(root), "--file", str(notes), "--out", str(out)]
    assert node() == (0, "sourceNoticesData.ts written" + chr(10)) and C.main(go) == 0 and len(json.loads(out.read_text())["old"]) == 2
    was = notes.read_bytes()
    for wrong in (["--from", str(out), "--check"], ["--confirm", "scb:A:X:one"], ["--from", str(out), "--confirm", "scb:A:X:none"]):
        assert node(*wrong)[0] == 1 and notes.read_bytes() == was
    code, text = node("--from", str(out))
    assert code == 0 and "CORRECTED scb:A:X:one" in text and f"CORRECTED scb:A:X:two: Up to {D[2]} {two}" in text
    assert node("--check")[0] == 0 and D[2] in (repo / "api" / "worker" / "src" / "sourceNoticesData.ts").read_text(encoding="utf-8")
    was = notes.read_bytes()
    code, text = node("--from", str(out))                   # the result is of the file before
    assert code == 1 and "run tools/check_part_notes.py again" in text and notes.read_bytes() == was
    assert C.main(go) == 0
    res = json.loads(out.read_text())
    assert res["false"] == res["old"] == []


def test_the_mail_says_what_the_check_found_and_when_there_is_no_result(tmp_path):
    from updater.send_digest import PART_NOTES_NAMED, part_notes_lines
    p = tmp_path / "part_notes.json"
    assert "NOT MEASURED; the check wrote no result in this run" in part_notes_lines(str(p), NOW)[0]
    p.write_text(json.dumps({"at": "2026-12-24T11:50:00Z", "lines": ["part notes: ok; 2 notes", "  FALSE a"]}))
    assert part_notes_lines(str(p), NOW) == ["  part notes: ok; 2 notes", "    FALSE a", ""]
    assert part_notes_lines(str(p), NOW + dt.timedelta(days=1)) == ["  part notes: NOT MEASURED; the last result is 24 h old", ""]
    p.write_text(json.dumps({"at": "2026-12-24T11:50:00Z", "lines": ["part notes: RED"] + ["  FALSE"] * (PART_NOTES_NAMED + 2)}))
    lines = part_notes_lines(str(p), NOW)
    assert len(lines) == PART_NOTES_NAMED + 3 and "and 2 more" in lines[-2]


def test_the_daily_run_keeps_the_result_and_the_mail_reads_the_same_file(C):
    import yaml
    import updater.send_digest as sd
    with open(os.path.join(ROOT, ".github", "workflows", "updater-daily.yml"), encoding="utf-8") as f:
        steps = yaml.safe_load(f)["jobs"]["update"]["steps"]
    at = next(i for i, s in enumerate(steps) if "check_part_notes.py" in s.get("run", ""))
    mail = next(i for i, s in enumerate(steps) if "send_digest.py" in s.get("run", ""))
    back, check, keep = steps[at - 1:at + 2]
    path = check["run"].split("--out ")[1].split()[0]
    assert at + 1 < mail and "continue-on-error" not in check
    assert all("always()" in s["if"] for s in (back, check, keep, steps[mail]))                    # none waits for the one before
    assert sum(s["timeout-minutes"] for s in (back, check, keep)) <= 20                            # a hanging read cannot eat the job
    assert check["run"].endswith("|| [ $? -eq 4 ]")
    with pytest.raises(SystemExit) as wrong:                           # a wrong argument is not "not measured": it is red
        C.main(["--no-such-argument"])
    assert wrong.value.code not in (0, 4)
    assert back["with"]["path"] == keep["with"]["path"] == path and back["with"]["key"] == keep["with"]["key"]
    assert keep["with"]["key"].startswith(back["with"]["restore-keys"]) and "always()" in keep["if"]
    assert os.path.normpath(os.path.join(ROOT, path)) == os.path.normpath(os.path.join(os.path.dirname(sd.STATE), "part_notes.json"))


def test_the_notes_of_the_repository_have_a_form_that_is_read(C):
    with open(os.path.join(ROOT, "catalog", "source_notices.json"), encoding="utf-8") as f:
        notes = C.notes_of(json.load(f))
    assert all(C.said_by(w)[1] == 1 for w in notes.values())
    assert all(i.partition(":")[0] in C.FILE for i in notes)
