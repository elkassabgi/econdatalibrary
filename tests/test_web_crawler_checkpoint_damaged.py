"""The slow web crawler stops on a checkpoint that it cannot read: no request, and the file stays as it is.
Local files only, no network."""
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jobs import ingest_gus_dbw as G  # noqa: E402

GOOD = {"done_sections": ["1_2"], "done_areas": [3], "done_year_sections": ["1_2_2024"]}


class Asked(Exception):
    pass


@pytest.fixture
def out(tmp_path, monkeypatch):
    for name, sub in (("OUT", ""), ("CACHE", "_cache"), ("PARTS", "parts")):
        monkeypatch.setattr(G, name, str(tmp_path / "s" / sub) if sub else str(tmp_path / "s"))
    monkeypatch.setattr(G, "CKPT", str(tmp_path / "s" / "_checkpoint.json"))
    (tmp_path / "s").mkdir()

    def api_get(path, *a, **k):
        raise Asked(path)
    monkeypatch.setattr(G, "api_get", api_get)
    return tmp_path / "s"


@pytest.mark.parametrize("raw", ["", '{"done_sections": ["1_', '["1_2"]', "null", '{"done_areas": null}', '{"done_areas": "3"}'])
def test_a_damaged_checkpoint_stops_before_the_first_request(out, raw, capsys):
    (out / "_checkpoint.json").write_text(raw, encoding="utf-8")
    (out / "_checkpoint.json.tmp").write_text(json.dumps(GOOD), encoding="utf-8")
    with pytest.raises(SystemExit) as ex:
        G.main()
    assert ex.value.code == 1
    assert (out / "_checkpoint.json").read_text(encoding="utf-8") == raw
    assert (out / "_checkpoint.json.tmp").exists(), "it can be the whole copy that a person needs for the repair"
    assert "cannot be read" in capsys.readouterr().out


@pytest.mark.parametrize("raw", [None, json.dumps(GOOD), "{}"])
def test_no_file_or_a_good_one_goes_on(out, raw):
    if raw is not None:
        (out / "_checkpoint.json").write_text(raw, encoding="utf-8")
    with pytest.raises(Asked):
        G.main()
    want = GOOD if raw and raw != "{}" else dict.fromkeys(GOOD, [])
    assert G.load_ckpt() == want
