"""tools/publish_ilostat_split_map.py --source istat and --source statcan, against a fake R2 and a temporary catalogue. No network.

Each guard fires on a planted bad input and stands down on its control. The labels are the ones that
econdl._resolve reads, so the last tests give the published map to the resolver itself."""
import hashlib
import json
import os
import sqlite3
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "tools"), os.path.join(ROOT, "clients", "python")]

import publish_ilostat_split_map as T  # noqa: E402

MAPS = {"istat": {"101_1": {"dim": "TERR", "trunc": 3, "parts": 2, "rows": 9}, "101_2": {"dim": "SEX+AGE", "trunc": 0, "parts": 2, "rows": 9},
                  "101_3": {"dim": "GEO", "trunc": None, "parts": 1, "rows": 9}},
        "statcan": {"10100001": {"dim": "geo", "parts": 2, "rows": 9}, "10100002": {"dim": "coordinate:2", "parts": 2, "rows": 9},
                    "10100003": {"dim": "geo+uom", "parts": 1, "rows": 9}}}
IDS = {"istat": ["istat:101_1#ITC", "istat:101_1#IT", "istat:101_2#M~Y15", "istat:101_2#F~Y15", "istat:101_3#ITALY", "istat:200_9"],
       "statcan": ["statcan:10100001#Canada", "statcan:10100001#Ontario", "statcan:10100002#1.2", "statcan:10100002#3",
                   "statcan:10100003#Canada~Dollars", "statcan:10100009", "statcan:V1"]}
BOTH = pytest.mark.parametrize("src", ["istat", "statcan"])


def _bytes(smap):
    return json.dumps(smap, indent=1, sort_keys=True).encode()


class FakeR2:
    def __init__(self, src, have=None, late=None):
        self.key = f"clean_full/{src}/_split_map.json"
        self.objs = {} if have is None else {self.key: have}
        self.puts, self.late = [], late                          # late: another writer's map, there when the PUT comes

    def get(self, key):
        return self.objs.get(key)

    def put_if(self, key, data, *, if_match=None, if_none_match=False):
        self.puts.append((key, if_match, if_none_match))
        if self.late is not None:
            self.objs[key] = self.late
        now = self.objs.get(key)
        if (if_none_match and now is not None) or (if_match and (now is None or hashlib.md5(now).hexdigest() != if_match)):
            return None
        self.objs[key] = data
        return hashlib.md5(data).hexdigest()

    def put_atomic(self, *a, **k):
        raise AssertionError("a PUT without a condition")


def _run(tmp_path, monkeypatch, src, fake, *args, smap=None, ids=None, folder=None, md5=None):
    from core import cutover
    from updater import blob
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "NO_CUTOVER"))
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    body = _bytes(MAPS[src] if smap is None else smap)
    local = tmp_path / "data" / "clean_full" / (folder or src) / "_split_map.json"
    local.parent.mkdir(parents=True, exist_ok=True)
    local.write_bytes(body)
    cat = tmp_path / "catalog.db"
    cat.unlink(missing_ok=True)
    con = sqlite3.connect(cat)
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY)")
    con.executemany("INSERT INTO series VALUES (?)", [(i,) for i in (IDS[src] if ids is None else ids) + ["census:t#1", "istatx:a#b"]])
    con.commit()
    con.close()
    monkeypatch.setattr(blob, "_r2_routed", lambda: fake)
    md5 = hashlib.md5(body).hexdigest() if md5 is None else md5
    return T.main(["--source", src, "--local", str(local), "--catalog", str(cat), *(["--expect-md5", md5] if md5 else []), *args])


@BOTH
def test_an_absent_map_is_only_reported_and_with_apply_sent_once(tmp_path, monkeypatch, capsys, src):
    fake = FakeR2(src)
    assert _run(tmp_path, monkeypatch, src, fake) == 0 and fake.puts == [] and "dry run - nothing written" in capsys.readouterr().out
    assert _run(tmp_path, monkeypatch, src, fake, "--apply") == 0
    assert fake.puts == [(fake.key, None, True)] and fake.objs == {fake.key: _bytes(MAPS[src])}
    assert "read back IDENTICAL" in capsys.readouterr().out
    assert _run(tmp_path, monkeypatch, src, fake, "--apply") == 0 and len(fake.puts) == 1, "identical: nothing to do"


@BOTH
def test_a_catalogued_flow_with_no_entry_is_refused(tmp_path, monkeypatch, capsys, src):
    fake, gone = FakeR2(src), sorted(MAPS[src])[0]
    code = _run(tmp_path, monkeypatch, src, fake, "--apply", smap={k: v for k, v in MAPS[src].items() if k != gone})
    assert (code, fake.puts) == (2, []) and f"{gone}: 2 catalogued '#part' id(s), and the map has no entry" in capsys.readouterr().out


@BOTH
def test_a_new_flow_and_another_count_are_told_and_not_refused(tmp_path, monkeypatch, capsys, src):
    """R566: `parts` counts values with no observation too. A new flow is in the map before it is in the catalogue."""
    first = sorted(MAPS[src])[0]
    smap = {**MAPS[src], "999": {"dim": "geo", "parts": 4}, first: {**MAPS[src][first], "parts": 7}}
    assert _run(tmp_path, monkeypatch, src, FakeR2(src), smap=smap) == 0
    assert f"1 map entries with no catalogued part; 1 flow(s) whose part count is not the catalogue's, e.g. ['{first}']" in capsys.readouterr().out


@pytest.mark.parametrize("src, flow, entry, what", [
    ("istat", "101_1", {"dim": "TERR", "trunc": 2}, "1 catalogued part(s) do not fit the cut 'TERR', e.g. ['ITC']"),
    ("istat", "101_1", {"dim": "TERR+SEX"}, "2 catalogued part(s) do not fit the cut 'TERR+SEX'"),
    ("istat", "101_1", {"dim": "TERR", "trunc": -1}, "is not a number of characters"),
    ("istat", "101_1", {"dim": "TERR=1|2"}, "is not NAME or NAME+NAME"),
    ("istat", "101_1", {"dim": "coordinate:2"}, "is not NAME or NAME+NAME"),
    ("istat", "101_1", {"parts": 2}, "names no split dimension"),
    ("istat", "101_1", "TERR", "names no split dimension"),
    ("statcan", "10100002", {"dim": "coordinate:1"}, "1 catalogued part(s) do not fit the cut 'coordinate:1', e.g. ['1.2']"),
    ("statcan", "10100001", {"dim": "coordinate:2"}, "2 catalogued part(s) do not fit the cut 'coordinate:2'"),
    ("statcan", "10100001", {"dim": "coordinate:0"}, "is not NAME or NAME+NAME"),
])
def test_an_entry_that_does_not_fit_its_ids_is_refused(tmp_path, monkeypatch, capsys, src, flow, entry, what):
    fake = FakeR2(src)
    code = _run(tmp_path, monkeypatch, src, fake, "--apply", smap={**MAPS[src], flow: entry})
    out = capsys.readouterr().out
    assert (code, fake.puts) == (2, []) and what in out, out


@BOTH
def test_a_different_map_needs_replace_and_is_replaced_on_its_etag(tmp_path, monkeypatch, capsys, src):
    old = _bytes({k: v for k, v in MAPS[src].items() if k != sorted(MAPS[src])[0]})      # an older map: one flow less
    fake = FakeR2(src, have=old)
    assert _run(tmp_path, monkeypatch, src, fake, "--apply") == 2 and "--replace to overwrite it" in capsys.readouterr().out
    assert _run(tmp_path, monkeypatch, src, fake, "--replace") == 0 and fake.puts == []
    assert _run(tmp_path, monkeypatch, src, fake, "--replace", "--apply") == 0
    assert fake.puts == [(fake.key, hashlib.md5(old).hexdigest(), False)] and fake.objs[fake.key] == _bytes(MAPS[src])


@BOTH
def test_replace_never_changes_the_cut_of_a_catalogued_flow(tmp_path, monkeypatch, capsys, src):
    flow = "101_3" if src == "istat" else "10100001"                                     # any part fits a plain NAME, so only this rule sees it
    old = _bytes({**MAPS[src], flow: {**MAPS[src][flow], "dim": "OTHER"}, "888": {"dim": "GONE"}})
    fake = FakeR2(src, have=old)
    code = _run(tmp_path, monkeypatch, src, fake, "--replace", "--apply")
    out = capsys.readouterr().out
    assert (code, fake.puts) == (2, []) and f"{flow}: the cut changes from ('OTHER', 0)" in out and "888" not in out, out


def test_recut_permits_the_named_flow_only(tmp_path, monkeypatch, capsys):
    old = {**MAPS["istat"], "101_3": {"dim": "OTHER"}, "101_1": {"dim": "OTHER"}}
    fake = FakeR2("istat", have=_bytes(old))
    assert _run(tmp_path, monkeypatch, "istat", fake, "--replace", "--apply", "--recut", "101_3") == 2 and fake.puts == []
    out = capsys.readouterr().out
    assert "101_1: the cut changes" in out and "101_3: the cut changes" not in out, out
    both = ["--replace", "--apply", "--recut", "101_3", "--recut", "101_1"]
    assert _run(tmp_path, monkeypatch, "istat", fake, *both, "--recut", "101_2") == 2 and fake.puts == []
    assert "--recut 101_2: its cut does not change" in capsys.readouterr().out
    assert _run(tmp_path, monkeypatch, "istat", fake, *both) == 0 and fake.objs[fake.key] == _bytes(MAPS["istat"])


@pytest.mark.parametrize("have", [b"not json", b"[1]"])
def test_a_map_on_r2_that_cannot_be_read_is_not_replaced(tmp_path, monkeypatch, capsys, have):
    fake = FakeR2("istat", have=have)
    assert _run(tmp_path, monkeypatch, "istat", fake, "--replace", "--apply") == 2 and fake.puts == []
    assert "cannot be parsed" in capsys.readouterr().out


@pytest.mark.parametrize("have", [None, _bytes({"101_1": MAPS["istat"]["101_1"]})])
def test_a_map_that_another_writer_sent_after_the_check_stays(tmp_path, monkeypatch, capsys, have):
    fake = FakeR2("istat", have=have, late=b'{"late": 1}')
    assert _run(tmp_path, monkeypatch, "istat", fake, "--replace", "--apply") == 2
    assert fake.objs[fake.key] == b'{"late": 1}' and len(fake.puts) == 1 and "after the check; nothing written" in capsys.readouterr().out


@BOTH
def test_the_md5_and_the_folder_are_checked(tmp_path, monkeypatch, capsys, src):
    fake = FakeR2(src)
    assert _run(tmp_path, monkeypatch, src, fake, "--apply", md5="") == 2 and f"--source {src} needs --expect-md5" in capsys.readouterr().out
    assert _run(tmp_path, monkeypatch, src, fake, "--apply", md5="0" * 32) == 2 and "not the expected" in capsys.readouterr().out
    assert _run(tmp_path, monkeypatch, src, fake, "--apply", folder="other") == 2
    assert f"does not end in data/clean_full/{src}/_split_map.json" in capsys.readouterr().out and fake.puts == []


@BOTH
def test_after_t0_it_is_refused(tmp_path, monkeypatch, src):
    from core import cutover
    flag = tmp_path / "CUTOVER"
    flag.write_text("")
    monkeypatch.setattr(cutover, "FLAG_PATH", str(flag))
    with pytest.raises(cutover.CutoverRefused, match=f"--source {src}"):
        T.main(["--source", src, "--apply"])


@BOTH
def test_a_catalogue_without_part_ids_is_refused(tmp_path, monkeypatch, capsys, src):
    fake = FakeR2(src)
    assert _run(tmp_path, monkeypatch, src, fake, "--apply", ids=[]) == 2 and fake.puts == []
    assert f"holds no {src} '#part' id" in capsys.readouterr().out


@BOTH
def test_the_resolver_reads_each_part_with_the_published_map_and_none_without(tmp_path, monkeypatch, src):
    """What the copy is for: the same store files on another computer, with the map that came from R2."""
    from econdl import _resolve as R
    fake = FakeR2(src)
    assert _run(tmp_path, monkeypatch, src, fake, "--apply") == 0
    other = tmp_path / "other"
    (other / src).mkdir(parents=True)
    parts = [i for i in IDS[src] if "#" in i]
    for i in parts:
        (other / src / (i.split(":", 1)[1].split("#")[0] + ".parquet")).write_bytes(b"PAR1")
    read = R._resolve_istat if src == "istat" else R._resolve_statcan_any
    for i in parts:
        with pytest.raises(R.ResolveError, match="is unreadable"):
            read(i, str(other))
    (other / src / "_split_map.json").write_bytes(fake.objs[fake.key])
    assert [read(i, str(other)).source for i in parts] == [src] * len(parts)
