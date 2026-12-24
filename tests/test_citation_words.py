"""The Python half of api/worker/test/citation.test.ts: core/build_series_metadata.py, run on a small catalogue with the
cases of api/worker/test/citation_cases.json, writes the citations that the service gives for a row without one.

A source with its own citation in configs/series_metadata.yaml gets that text from the program. The service cannot read
that file and gives the derived words, so for these sources the derived words are compared."""
import json
import os
import sqlite3
import sys

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
from core import build_series_metadata as b  # noqa: E402
from core import catalog_path as cp  # noqa: E402
from core import cutover  # noqa: E402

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
    with open(b.YAML, encoding="utf-8") as f:
        own = {s for s, v in yaml.safe_load(f)["sources"].items() if v.get("citation_short") or v.get("citation_long")}
    derived = 0
    for x in CASES:
        want = (x["citation_short"], x["citation_long"])
        assert b._derive_citation(x["name"], x["homepage"]) == want, x["id"]
        if x["id"].split(":")[0] not in own:
            assert (got[x["id"]]["citation_short"], got[x["id"]]["citation_long"]) == want, x["id"]
            derived += 1
    assert derived >= 100 and len(got) == len(CASES)
