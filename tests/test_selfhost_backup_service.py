"""tools/selfhost/backup_restore.py prove: the REAL origin worker (api/worker/src, in node) over a planted service and
over its restored backup, on loopback. Each planted damage must be caught.

Needs node and the worker's fflate package. CI's pytest step runs before `npm ci`, so the workflow runs this file
again after it with B7_REQUIRE_NODE=1, where a missing package is a failure and not a skip."""
import os
import shutil
import sqlite3
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tests"))
from test_selfhost_backup_restore import FREE, IDS, br, make, rig, sources  # noqa: E402,F401
from blobstore import BlobStore  # noqa: E402

DEPS = os.environ.get("B7_NODE_MODULES") or os.path.join(ROOT, "api", "worker", "node_modules")
READY = shutil.which("node") is not None and os.path.isfile(os.path.join(DEPS, "fflate", "package.json"))
pytestmark = pytest.mark.skipif(not READY and os.environ.get("B7_REQUIRE_NODE") != "1",
                                reason="needs node and api/worker/node_modules (npm ci --prefix api/worker)")


@pytest.fixture
def pair(rig):                                           # noqa: F811
    s = make(rig)
    into = rig["tmp"] / "restored"
    br.restore(set_dir=s, into=str(into), min_free=FREE, log=lambda *_: None)
    objects = str(rig["tmp"] / "service" / "blobs" / "objects")
    rig["said"] = []
    rig["original"] = {**{k: rig[k] for k in ("catalogue", "state", "index")}, "objects": objects}
    rig["restored"] = {"catalogue": br.restored_path(str(into), br.CATALOGUE), "objects": objects,
                       "state": br.restored_path(str(into), br.STATE), "index": br.restored_path(str(into), br.INDEX)}
    return rig


def prove(r, ids=None, **kw):
    return br.prove(original=r["original"], restored=r["restored"], ids=[i for i, _s in IDS] if ids is None else ids,
                    work=str(r["tmp"] / "work"), deps=DEPS, min_free=FREE, log=r["said"].append, **kw)


def change(path, sql, *args):
    c = sqlite3.connect(path)
    assert c.execute(sql, args).rowcount == 1
    c.commit()
    c.close()


def test_the_restored_service_answers_the_same(pair):
    got = prove(pair)
    assert got["served"]["metadata"] == {"200": 4} and got["served"]["csv"] == {"200": 4}
    assert got["served"]["sources"] == got["served"]["last-updates"] == got["served"]["catalog"] == {"200": 1}
    assert got["content_files_hashed"] == 4 and got["differences"] == 0
    assert not (pair["tmp"] / "work").exists()
    assert not any(i in s for i, _s in IDS for s in pair["said"]), "a series id is never printed"


def test_the_ids_are_one_of_each_source_and_random_ones(pair):
    got = br.pick_ids(pair["original"]["catalogue"], 50, 7)
    assert {i.split(":")[0] for i in got[:3]} == {"abs", "ecb", "noaa"} and sorted(got) == sorted(i for i, _s in IDS)


@pytest.mark.parametrize("role,sql,args,needle", [
    ("catalogue", "UPDATE series SET title = 'another title' WHERE series_id = ?", ("abs:CPI:1",), "metadata id #3"),
    ("catalogue", "UPDATE series SET title = 'another title' WHERE series_id = ?", ("noaa:gsom:A:CLDD",),
     "metadata id #4"),
    ("catalogue", "DELETE FROM series WHERE series_id = ?", ("ecb:EXR.D.USD",), "metadata id #1: status"),
    # /v1/sources prints source_state's time; /v1/last-updates prints unit_state's (api/worker/src/lastUpdates.ts)
    ("state", "UPDATE source_state SET last_success_utc = '2026-02-01T00:00:00+00:00' WHERE source_id = ?", ("abs",),
     "DIFFERENT sources (asked once): data"),
    ("state", "UPDATE unit_state SET last_success_utc = '2026-02-01T00:00:00+00:00' WHERE source_id = ?", ("abs",),
     "DIFFERENT last-updates (asked once): data"),
    ("index", "DELETE FROM blobs WHERE key = ?", (br.csv_key("ecb:EXR.D.GBP"),), "csv id #2: status"),
])
def test_a_planted_change_in_the_restored_stores_is_caught(pair, role, sql, args, needle):
    change(pair["restored"][role], sql, *args)
    with pytest.raises(br.Failed, match="NOT PROVEN"):
        prove(pair)
    assert any(needle in s for s in pair["said"]), pair["said"]


def test_an_index_that_names_another_series_file_is_caught(pair):
    c = sqlite3.connect(pair["restored"]["index"])
    sha, size, etag = c.execute("SELECT sha256, size, etag FROM blobs WHERE key=?", (br.csv_key("abs:CPI:1"),)).fetchone()
    c.execute("UPDATE blobs SET sha256=?, size=?, etag=? WHERE key=?", (sha, size, etag, br.csv_key("ecb:EXR.D.USD")))
    c.commit()
    c.close()
    with pytest.raises(br.Failed):
        prove(pair)
    said = [s for s in pair["said"] if s.startswith("DIFFERENT csv")]
    assert len(said) == 1 and said[0].startswith("DIFFERENT csv id #1: data and headers (") and "content-length" in said[0], \
        pair["said"]
    assert not any(i in s for i, _s in IDS for s in pair["said"]), "a series id is never printed"


@pytest.mark.parametrize("x,y,text", [
    ((200, {"etag": "a"}, b"1"), (404, {}, b"2"), "status differs (original 200, restored 404)"),
    ((200, {"etag": "a"}, b"1"), (200, {"etag": "a"}, b"2"), "data differ (status 200 in both)"),
    ((200, {"etag": "a", "x-new": "1"}, b"1"), (200, {"etag": "b"}, b"1"),
     "headers (etag, x-new) differ (status 200 in both)"),
    ((200, {"etag": "a"}, b"1"), (200, {"etag": "b"}, b"2"), "data and headers (etag) differ (status 200 in both)"),
])
def test_the_message_names_every_part_that_differs(x, y, text):
    assert br.what_differs(x, y) == text


@pytest.mark.parametrize("damage", ["same size", "cut", "missing"])
def test_a_damaged_content_file_is_caught_though_both_sides_read_it(pair, damage):
    """The restored index and the original read the SAME content files: both answer alike with a damaged one."""
    store = br.ReadOnlyBlobs(pair["restored"]["index"], pair["restored"]["objects"])
    path = store.head(br.csv_key("abs:CPI:1"))["path"]
    data = open(path, "rb").read()
    if damage == "missing":
        os.remove(path)
    elif damage == "cut":
        open(path, "wb").write(data[:-1])
    else:
        open(path, "wb").write(data[:-1] + bytes([data[-1] ^ 1]))
    with pytest.raises(br.Failed):
        prove(pair, object_sample=0)
    want = {"same size": "wrong content", "cut": "wrong size", "missing": "file missing"}[damage]
    assert f"DIFFERENT content file of id #3: {want}" in pair["said"], pair["said"]
    assert not any("csv id #3" in s for s in pair["said"]), "the comparison alone cannot see it"


def test_a_missing_content_file_outside_the_ids_is_caught_by_the_sample(pair):
    store = br.ReadOnlyBlobs(pair["restored"]["index"], pair["restored"]["objects"])
    os.remove(store.head(br.csv_key("noaa:gsom:A:CLDD"))["path"])
    with pytest.raises(br.Failed):
        prove(pair, ids=["ecb:EXR.D.USD"], object_sample=200)
    assert any("sampled key" in s and "file missing" in s for s in pair["said"])


def test_a_proof_that_compared_nothing_is_no_proof(pair):
    with pytest.raises(br.Failed, match="proves nothing"):
        prove(pair, ids=[])
    with pytest.raises(br.Failed, match="answered no metadata question with 200"):
        prove(pair, ids=["ecb:no-such-series"])


def test_the_proof_refuses_a_used_work_folder_and_low_space(pair, monkeypatch):
    work = pair["tmp"] / "work"
    work.mkdir()
    (work / "mine").write_text("keep")
    with pytest.raises(br.Refused, match="not an empty folder"):
        prove(pair)
    assert (work / "mine").exists()
    (work / "mine").unlink()
    monkeypatch.setattr(br, "free_bytes", lambda p: 5)
    with pytest.raises(br.Skipped, match="low disk space"):
        prove(pair)


def test_the_whole_road_on_the_command_line(pair, capsys):
    base = ["prove", "--objects", pair["original"]["objects"], "--restored", str(pair["tmp"] / "restored"),
            "--work", str(pair["tmp"] / "work"), "--deps", DEPS, "--min-free-gb", "0"]
    assert br.main(base) == 2
    assert br.main([*base, "--live"]) == 2 and "--writers-stopped" in capsys.readouterr().out
    good = [*base, "--catalogue", pair["catalogue"], "--state", pair["state"], "--index", pair["index"]]
    assert br.main(good) == 0 and "PROVEN" in capsys.readouterr().out
    change(pair["restored"]["catalogue"], "UPDATE series SET frequency = 'D' WHERE series_id = ?", "abs:CPI:1")
    assert br.main(good) == 1 and "FAILED: NOT PROVEN" in capsys.readouterr().out
    (pair["tmp"] / "restored" / br.RESTORED).unlink()
    assert br.main(good) == 2 and "not a complete restore" in capsys.readouterr().out


def test_the_proof_opens_the_blob_index_read_only(pair):
    before = os.stat(pair["restored"]["index"]).st_mtime_ns
    br.ReadOnlyBlobs(pair["restored"]["index"], pair["restored"]["objects"]).head("x")
    with pytest.raises(sqlite3.OperationalError):
        br.ReadOnlyBlobs(pair["restored"]["index"], "x")._r().execute("DELETE FROM blobs")
    assert os.stat(pair["restored"]["index"]).st_mtime_ns == before
    assert BlobStore                                     # the store class itself opens the index for writing
