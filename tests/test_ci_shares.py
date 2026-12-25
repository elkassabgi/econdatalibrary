"""The suite runs in shares (tools/ci_shares.py, .github/workflows/tests.yml). A test that is in no share, and a red share
that nobody reads, are the two ways to lose a failure. These tests plant both."""
import json
import os
import re

import pytest
import yaml

from tools import ci_shares as c

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WF = os.path.join(ROOT, ".github", "workflows", "tests.yml")


def workflow():
    with open(WF, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


# ---------------------------------------------------------------- the division

def test_every_file_is_in_exactly_one_share():
    files = c.test_files()
    of = len(workflow()["jobs"]["pytest-share"]["strategy"]["matrix"]["share"])
    shares = c.divide(files, c.read_seconds(), of, c.guesses(files, c.read_seconds()))
    assert sorted(f for s in shares for f in s) == files and all(shares)
    assert "tests/test_ci_shares.py" in files and "tests/conftest.py" not in files


def test_a_new_file_gets_a_share_and_moves_no_other():
    seconds = {f"tests/test_{x}.py": s for x, s in (("a", 100), ("b", 60), ("c", 50), ("d", 5))}
    before = c.divide(sorted(seconds), seconds, 2)
    assert before == [["tests/test_a.py", "tests/test_d.py"], ["tests/test_b.py", "tests/test_c.py"]]
    after = c.divide(sorted([*seconds, "tests/test_0new.py"]), seconds, 2)
    assert sum("tests/test_0new.py" in s for s in after) == 1
    assert [[f for f in s if f in seconds] for s in after] == before


def test_a_file_without_a_time_counts_by_its_size(tmp_path):
    (tmp_path / "tests").mkdir()
    for name, size in (("known", 1000), ("big", 50_000), ("small", 10)):
        (tmp_path / "tests" / f"test_{name}.py").write_bytes(b"#" * size)
    files = c.test_files(str(tmp_path))
    guess = c.guesses(files, {"tests/test_known.py": 2.0}, str(tmp_path))
    assert guess == {"tests/test_big.py": 100.0, "tests/test_small.py": c.NEW_FILE_S}
    assert c.divide(files, {"tests/test_known.py": 2.0}, 2, guess) == [
        ["tests/test_known.py", "tests/test_small.py"], ["tests/test_big.py"]]


# ---------------------------------------------------------------- the proof

def results(folder, shares, whole, **changes):
    folder.mkdir(exist_ok=True)
    (folder / "all.json").write_text(json.dumps({"exit": 0, "collected": whole}))
    for i, tests in enumerate(shares, 1):
        doc = {"exit": 0, "collected": tests, "ran": tests, "failed": [], "skipped": [], "seconds": {}}
        (folder / f"share_{i}.json").write_text(json.dumps({**doc, **(changes if i == 1 else {})}))
    return str(folder)


GOOD = json.dumps({"collect": {"result": "success"}, "worker": {"result": "success"}})


def test_the_proof_is_green_only_when_every_test_ran_once(tmp_path, capsys):
    whole = ["t.py::a", "t.py::b", "u.py::c"]
    f = results(tmp_path / "r", [whole[:2], whole[2:]], whole, skipped=["t.py::b"])
    assert c.check(f, 2, GOOD) == 0
    out = capsys.readouterr().out
    assert "GREEN: every test ran once" in out and "skipped 1" in out and "skipped t.py::b" in out, "a skipped test is named"


@pytest.mark.parametrize("shares,whole,changes,why", [
    ([["a", "b"], []], ["a", "b", "c"], {}, "1 test(s) of the full collection were in no share: c"),
    ([["a", "b"], ["b", "c"]], ["a", "b", "c"], {}, "or twice: b"),
    ([["a", "b"], ["c", "d"]], ["a", "b", "c"], {}, "not by the full collection, or twice: d"),
    ([["a", "b"], ["c"]], ["a", "b", "c"], {"ran": ["a"]}, "1 test(s) were collected and have no result: b"),
    ([["a", "b"], ["c"]], ["a", "b", "c"], {"exit": 1, "failed": ["a"]}, "FAILED a"),
    ([["a", "b"], ["c"]], ["a", "b", "c"], {"exit": 2}, "share 1 ended with 2"),
    ([["a", "b", "c"]], ["a", "b", "c"], {}, "share 2 left no result"),
    ([[], []], [], {}, "there is no full collection")])
def test_the_proof_is_red_for_each_planted_fault(tmp_path, capsys, shares, whole, changes, why):
    assert c.check(results(tmp_path / "r", shares, whole, **changes), 2, GOOD) == 1
    assert why in capsys.readouterr().out


@pytest.mark.parametrize("result", ["failure", "cancelled", "skipped"])
def test_another_job_that_did_not_succeed_is_red(tmp_path, capsys, result):
    f = results(tmp_path / "r", [["a"], ["b"]], ["a", "b"])
    assert c.check(f, 2, json.dumps({"worker": {"result": result}})) == 1
    assert f"RED the job worker is {result}" in capsys.readouterr().out


def test_a_missing_or_broken_collection_is_red(tmp_path):
    f = results(tmp_path / "r", [["a"], ["b"]], ["a", "b"])
    (tmp_path / "r" / "all.json").write_text("{")
    assert c.check(f, 2, GOOD) == 1
    (tmp_path / "r" / "all.json").unlink()
    assert c.check(f, 2, GOOD) == 1


def test_the_recorder_writes_what_pytest_really_did(pytester):
    pytester.makepyfile(test_x="""
        import pytest
        def test_ok(): pass
        def test_bad(): assert 0
        @pytest.mark.skip
        def test_skip(): pass
        @pytest.fixture
        def broken():
            yield
            raise ValueError
        def test_teardown(broken): pass
    """)
    out = pytester.path / "r.json"
    # a child process: this pytest has hooks of its own
    r = pytester.runpytest_subprocess("-p", "tools.ci_shares", "--ci-shares-out", str(out))
    r.assert_outcomes(passed=2, failed=1, skipped=1, errors=1)
    doc = json.loads(out.read_text())
    ids = [f"test_x.py::test_{n}" for n in ("ok", "bad", "skip", "teardown")]
    assert doc["exit"] == 1 and doc["collected"] == ids and doc["ran"] == ids
    assert doc["failed"] == ["test_x.py::test_bad", "test_x.py::test_teardown (teardown)"] and doc["skipped"] == [ids[2]]
    assert list(doc["seconds"]) == ["test_x.py"]


def test_a_file_that_skips_itself_is_named(pytester):
    """No test of it has an id, so the count of the collection cannot show it."""
    pytester.makepyfile(test_ok="def test_ok(): pass",
                        test_gone="import pytest\npytest.importorskip('no_such_module_here')\ndef test_a(): pass")
    out = pytester.path / "r.json"
    pytester.runpytest_subprocess("-p", "tools.ci_shares", "--ci-shares-out", str(out))
    doc = json.loads(out.read_text())
    assert doc["collected"] == ["test_ok.py::test_ok"] and doc["skipped"] == ["test_gone.py (the whole file)"]


@pytest.fixture(autouse=True)
def _the_child_finds_tools(monkeypatch):
    monkeypatch.setenv("PYTHONPATH", ROOT)


# ---------------------------------------------------------------- the workflow

def test_the_last_job_has_the_old_name_and_waits_for_every_other_job():
    jobs = workflow()["jobs"]
    last = jobs["pytest"]
    assert last.get("name", "pytest") == "pytest", "people and tools read this check by its name"
    assert set(last["needs"]) == set(jobs) - {"pytest"}, "a job that is not in `needs` can be red and nobody sees it"
    assert last["if"] == "${{ always() }}", "without it the job is skipped when a share is red, and a skipped check reads as green"
    steps = json.dumps(last["steps"])
    assert "toJSON(needs)" in steps and "ci_shares.py check" in steps
    said = [s for s in last["steps"] if s.get("if") == "${{ cancelled() }}"]
    assert len(said) == 1 and "exit 1" in said[0]["run"] and "CANCELLED, not failed" in said[0]["run"]
    assert not re.search(r"continue-on-error", open(WF, encoding="utf-8").read().split("\njobs:", 1)[1])


def test_a_red_step_of_the_small_suites_hides_no_other():
    """They share one runner. A step without this condition is skipped after a red one, as in the old single job."""
    steps = workflow()["jobs"]["other-suites"]["steps"]
    first = next(i for i, s in enumerate(steps) if "ci_shares.py collect" in s.get("run", ""))
    assert steps[first - 1]["name"] == "Install" and len(steps) > first + 2
    for s in steps[first:]:
        assert s.get("if") == "${{ !cancelled() }}", s
        assert "uses" in s or s["timeout-minutes"] <= 10, s


def test_the_number_of_shares_is_the_same_everywhere():
    jobs, text = workflow()["jobs"], open(WF, encoding="utf-8").read()
    share = jobs["pytest-share"]
    numbers = share["strategy"]["matrix"]["share"]
    assert numbers == list(range(1, len(numbers) + 1)) and share["strategy"]["fail-fast"] is False
    assert set(re.findall(r"--of (\d+)", text)) == {str(len(numbers))}
    assert not any("needs" in j for k, j in jobs.items() if k != "pytest"), "a red job must not stop another one"
