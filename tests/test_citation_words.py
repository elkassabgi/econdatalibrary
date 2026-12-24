"""The Python half of api/worker/test/citation.test.ts: core/build_series_metadata.py, run on a small catalogue with the
cases of api/worker/test/citation_cases.json, writes the citations that the service gives for a row without one. And
the worker's copy of the sources' own citations (tools/sync_citations.py) is the same as configs/series_metadata.yaml."""
import json
import os
import sqlite3
import sys

import pytest
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
from core import build_series_metadata as b  # noqa: E402
from core import catalog_path as cp  # noqa: E402
from core import cutover  # noqa: E402
from tools import sync_citations as sc  # noqa: E402

with open(os.path.join(ROOT, "api", "worker", "test", "citation_cases.json"), encoding="utf-8") as f:
    CASES = json.load(f)


def test_the_program_writes_the_words_of_the_cases(tmp_path, monkeypatch):
    db = tmp_path / "small.db"
    c = sqlite3.connect(db)
    c.execute("CREATE TABLE source (source_id TEXT PRIMARY KEY, name TEXT, homepage TEXT)")
    c.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, metadata TEXT)")
    c.executemany("INSERT INTO source VALUES (?,?,?)", [(x["id"].split(":")[0], x["name"], x["homepage"]) for x in CASES])
    c.executemany("INSERT INTO series VALUES (?,?,NULL)", [(x["id"], x["id"].split(":")[0]) for x in CASES])
    c.commit()
    c.close()
    monkeypatch.setattr(cp, "CHECKOUT_PATH", str(db))
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no-flag"))
    b.main()
    c = sqlite3.connect(db)
    got = {i: json.loads(m) for i, m in c.execute("SELECT series_id, metadata FROM series")}
    c.close()
    assert len(got) == len(CASES) >= 100
    for x in CASES:
        assert (got[x["id"]]["citation_short"], got[x["id"]]["citation_long"]) == (x["citation_short"], x["citation_long"]), x["id"]


def test_the_copy_of_the_worker_is_the_yaml():
    assert sc.main(["--check"]) == 0
    with open(b.YAML, encoding="utf-8") as f:
        sources = yaml.safe_load(f)["sources"]
    with open(sc.OUT, encoding="utf-8") as f:
        copy = json.loads(f.read().removeprefix(sc.HEAD).rstrip().rstrip(";"))
    assert len(copy) >= 7
    for s, v in copy.items():
        assert v == {k: sources[s][k] for k in sc.KEYS}, s


def test_the_copy_leaves_out_what_is_not_public_and_refuses_half_an_entry(tmp_path, monkeypatch, capsys):
    full = {"citation_short": "S.", "citation_long": "L."}
    text = sc.render({"aa": full, "bb": full, "cc": {"description_key": ["x"]}}, {"bb"})
    assert json.loads(text.removeprefix(sc.HEAD).rstrip(";\n")) == {"aa": full}
    with pytest.raises(SystemExit, match="needs both"):
        sc.render({"aa": {"citation_short": "S."}}, {"bb"})
    with pytest.raises(SystemExit, match="is empty"):
        sc.render({"aa": full}, set())
    old = tmp_path / "old.ts"
    old.write_text(text, encoding="utf-8")
    monkeypatch.setattr(sc, "OUT", str(old))
    assert sc.main(["--check"]) == 1 and "OLD" in capsys.readouterr().out
