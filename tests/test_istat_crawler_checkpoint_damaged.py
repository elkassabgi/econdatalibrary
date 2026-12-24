"""The ISTAT crawler stops on a checkpoint that it cannot read: no connect, no request, and the files stay as they are.
Local files only, no network."""
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jobs import ingest_istat_sliced as I  # noqa: E402


class Asked(Exception):
    pass


@pytest.fixture
def out(tmp_path, monkeypatch):
    monkeypatch.setattr(I, "OUT_DIR", str(tmp_path))
    monkeypatch.setattr(I, "DONE_PATH", str(tmp_path / "_sliced_done.json"))
    monkeypatch.setattr(I, "UNREC_PATH", str(tmp_path / "_sliced_unrecoverable.json"))
    monkeypatch.setattr(sys, "argv", ["ingest_istat_sliced.py"])

    def preflight():
        raise Asked
    monkeypatch.setattr(I, "_preflight", preflight)
    return tmp_path


@pytest.mark.parametrize("name,raw", [("_sliced_done.json", x) for x in ("", '["A", "B', '{"A": 1}', "null")]
                         + [("_sliced_unrecoverable.json", x) for x in ("", '{"A": {', '["A"]', "null")])
def test_a_damaged_checkpoint_stops_before_the_first_request(out, name, raw, capsys):
    files = {"_sliced_done.json": '["A"]', "_sliced_unrecoverable.json": '{"B": {"reason": "x"}}', name: raw}
    for n, text in files.items():
        (out / n).write_text(text, encoding="utf-8")
    with pytest.raises(SystemExit) as ex:
        I.main()
    assert ex.value.code == 1
    assert {n: (out / n).read_text(encoding="utf-8") for n in files} == files
    assert name in capsys.readouterr().out


@pytest.mark.parametrize("there", [False, True])
def test_no_file_or_a_good_one_goes_on(out, there):
    if there:
        (out / "_sliced_done.json").write_text(json.dumps(["A"]), encoding="utf-8")
        (out / "_sliced_unrecoverable.json").write_text(json.dumps({"B": {}}), encoding="utf-8")
    with pytest.raises(Asked):
        I.main()
    assert I._load_json(I.DONE_PATH, []) == (["A"] if there else [])
    assert I._load_json(I.UNREC_PATH, {}) == ({"B": {}} if there else {})
