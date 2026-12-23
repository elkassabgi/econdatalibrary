"""tools/rekey_hagstofa_tables.py - the reviewed one-table re-key (hagstofa PLAN_v2 3(c); VERDICT F2-F10, VERDICT 2
K3, K6, M6).

The publisher is a stub that answers what each POSTed query asks (json-stat2); everything else is real: the fetcher's
_get_meta/_post_data callers, parse_jsonstat2, _table_of, _second_key_scheme, _release_labels, merge_and_write, and
updater.blob.R2Blob over a FAKE S3 CLIENT (in memory: ETag = md5 of the bytes, If-Match answered 412 like R2,
copy_object for the backup). core.r2_util.client is replaced by a recorder, so each test sees WHICH client was built:
a dry run must build only the read-only key client (require_read_key=True, K3); only --apply builds a write client.
The CI writer gate is stubbed (never GitHub from a test) and counted: it must run at start AND before the PUT.

The planted table LIF01110 (Gini) is re-coded by the release the way the 2026 SILC tables were: positional codes
('Kyn=0', 'Eining=1') -> text codes ('Kyn=Alls', 'Eining=S80S20'), the same labels, a longer history. Two control
tables share its file: LIF09999 and 'LIF01110.px.old:Y.px' (its key STARTS WITH the target prefix, so a raw string
prefix would select it - the fetcher's _table_of does not).
"""
from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import importlib.util
import io
import itertools
import json
import os
import sys
import types

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
botocore_exc = pytest.importorskip("botocore.exceptions")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import catalog_path, cutover, r2_util  # noqa: E402
from updater import blob, config  # noqa: E402
from updater.strategies.fetchers import hagstofa as H  # noqa: E402

_spec = importlib.util.spec_from_file_location("rekey_hagstofa_tables",
                                               os.path.join(ROOT, "tools", "rekey_hagstofa_tables.py"))
T = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(T)

DB = "Samfelag"
PATH = "launogtekjur/3_tekjur/2_tekjur_silc/LIF01110.px"
TABLE = f"{DB}/{PATH}"
PRE = H._table_prefix(DB, PATH)
CTRL = f"ICE:{DB}:launogtekjur:3_tekjur:2_tekjur_silc:LIF09999.px"
TRICK = f"{PRE}.old:Y.px"                       # starts with PRE, is another table by _table_of
PQ_KEY = f"clean_full/hagstofa/{DB}.parquet"
LAB_KEY = "clean_full/hagstofa/_labels.json"
CAT_KEY = "clean_full/hagstofa/_catalog.json"
ROT_KEY = "clean_full/hagstofa/_rotation.json"

OLD_KYN = {"0": "Total", "1": "Males", "2": "Females"}
OLD_EIN = {"0": "Gini", "1": "S80/S20"}
NEW_KYN = {"Alls": "Total", "Karlar": "Males", "Konur": "Females"}
NEW_EIN = {"Gini": "Gini", "S80S20": "S80/S20"}
OLD_YEARS = [str(y) for y in range(2004, 2023)]
NEW_YEARS = [str(y) for y in range(2004, 2027)]
END = lambda y: dt.date(int(y), 12, 31)  # noqa: E731


def val(year, kyn_label, ein_label):
    return float(int(year) * 10 + sorted(OLD_KYN.values()).index(kyn_label) + 0.5 * (ein_label == "Gini"))


def new_vars(years=NEW_YEARS, kyn=NEW_KYN, ein=NEW_EIN):
    return [{"code": "Kyn", "text": "Sex", "values": list(kyn), "valueTexts": list(kyn.values())},
            {"code": "Eining", "text": "Unit", "values": list(ein), "valueTexts": list(ein.values())},
            {"code": "Ár", "text": "Year", "values": list(years), "valueTexts": list(years), "time": True}]


class Pub:
    """A stub px.hagstofa.is: GET answers the metadata, POST the json-stat2 cube of exactly what is asked."""

    def __init__(self, variables, title="Gini coefficient and quintile share ratio 2004-2026", fail_post=None):
        self.variables, self.title, self.gets, self.posts, self.fail_post = variables, title, [], [], fail_post
        self.labels = {v["code"]: dict(zip(v["values"], v["valueTexts"])) for v in variables}

    def meta(self, sess, url):
        self.gets.append(url)
        assert url == f"{H.BASE}/{DB}/{PATH}/", url
        return {"title": self.title, "variables": [dict(v) for v in self.variables]}

    def post(self, sess, url, body):
        i = len(self.posts)
        self.posts.append(body)
        if self.fail_post is not None and i == self.fail_post:
            raise H.TransientError("stub 503")
        q = body["query"]
        ids = [x["code"] for x in q]
        sels = [list(x["selection"]["values"]) for x in q]
        vals = []
        kc, ec = self.variables[0]["code"], self.variables[1]["code"]      # sex, unit - whatever their codes
        for combo in itertools.product(*sels):
            c = dict(zip(ids, combo))
            vals.append(val(c["Ár"], self.labels[kc][c[kc]], self.labels[ec][c[ec]]))
        return {"id": ids, "size": [len(s) for s in sels], "value": vals, "role": {"time": ["Ár"]},
                "dimension": {i: {"category": {"index": {c: k for k, c in enumerate(s)},
                                               "label": {c: self.labels[i].get(c, c) for c in s}}}
                              for i, s in zip(ids, sels)}}


# ---- the fake S3 client behind the real R2Blob ---------------------------------------------------------------------
def _err(code, status, op):
    return botocore_exc.ClientError({"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, op)


class FakeS3:
    def __init__(self, objects):
        self.obj = dict(objects)
        self.puts, self.copies = [], []
        self.before_put = None          # fn(fake, key) - another writer landing at that moment
        self.fail_put = {}              # key -> number of put_object calls to answer 412 regardless
        self.meta = types.SimpleNamespace(events=types.SimpleNamespace(register_first=lambda *a, **k: None))

    @staticmethod
    def tag(b):
        return hashlib.md5(b).hexdigest()

    def head_object(self, Bucket, Key):
        if Key not in self.obj:
            raise _err("404", 404, "HeadObject")
        return {"ETag": f'"{self.tag(self.obj[Key])}"', "ContentLength": len(self.obj[Key])}

    def get_object(self, Bucket, Key, **kw):
        if Key not in self.obj:
            raise _err("NoSuchKey", 404, "GetObject")
        return {"Body": io.BytesIO(self.obj[Key]), "ETag": f'"{self.tag(self.obj[Key])}"'}

    def put_object(self, Bucket, Key, Body, **kw):
        if self.before_put:
            self.before_put(self, Key)
        self.puts.append((Key, kw.get("IfMatch"), self.tag(self.obj[Key]) if Key in self.obj else None))
        if "IfMatch" not in kw and "IfNoneMatch" not in kw:
            raise AssertionError(f"an unconditional PUT reached the store of record: {Key}")
        if Key in getattr(self, "raise_put", {}):
            raise self.raise_put.pop(Key)
        if self.fail_put.get(Key, 0) > 0:
            self.fail_put[Key] -= 1
            raise _err("PreconditionFailed", 412, "PutObject")
        if "IfMatch" in kw and (Key not in self.obj or self.tag(self.obj[Key]) != kw["IfMatch"].strip('"')):
            raise _err("PreconditionFailed", 412, "PutObject")
        self.obj[Key] = bytes(Body)
        return {"ETag": f'"{self.tag(self.obj[Key])}"'}

    def copy_object(self, Bucket, Key, CopySource):
        self.copies.append((CopySource["Key"], Key))
        self.obj[Key] = self.obj[CopySource["Key"]]
        return {}


# ---- the planted store ----------------------------------------------------------------------------------------------
def _pq(rows):
    t = pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                  "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                  "value": pa.array([r[2] for r in rows], pa.float64())})
    b = io.BytesIO()
    pq.write_table(t, b)
    return b.getvalue()


def stored_rows(extra_old=(), years=OLD_YEARS, kyn=OLD_KYN, ein=OLD_EIN, ctrl_dup=False):
    rows = [(f"{PRE}:Kyn={k}:Eining={e}", END(y), val(y, kyn[k], ein[e])) for y in years for k in kyn for e in ein]
    rows += list(extra_old)
    rows += [(f"{CTRL}:Kyn=0", END(2020), 1.0), (f"{CTRL}:Kyn=0", END(2021), 2.0),
             (f"{TRICK}:Kyn=0", END(2021), 3.0)]
    if ctrl_dup:
        rows.append((f"{CTRL}:Kyn=0", END(2021), 9.0))
    return rows


OTHER_LABELS = {CTRL: {"Kyn": {"0": "Total"}}}


def labels_doc(entry=True, kyn=OLD_KYN, ein=OLD_EIN):
    d = dict(OTHER_LABELS)
    if entry:
        d[PRE] = {"Kyn": dict(kyn), "Eining": dict(ein)}
    return json.dumps(d, sort_keys=True, ensure_ascii=False).encode("utf-8")


CATALOG = json.dumps([{"db": DB, "path": PATH, "id": "LIF01110.px",
                       "text": "Gini coefficient and quintile share ratio 2004-2022"}]).encode("utf-8")


@pytest.fixture
def world(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))          # before T0
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path / "mirror" / "data" / "clean_full"))
    monkeypatch.setattr(T.time, "sleep", lambda s: None)
    monkeypatch.setattr(H.time, "sleep", lambda s: None)
    box = types.SimpleNamespace(tmp=tmp_path, mp=monkeypatch, clients=[], gates=[], gate_answers=[])

    def gate():
        box.gates.append(T._utc())
        return box.gate_answers.pop(0) if box.gate_answers else (0, "CLEAR: stub")
    monkeypatch.setattr(T, "_ci_writer_gate", gate)

    def plant(rows=None, labels=None, extra=None):
        box.s3 = FakeS3({PQ_KEY: _pq(rows if rows is not None else stored_rows()),
                         LAB_KEY: labels if labels is not None else labels_doc(),
                         CAT_KEY: CATALOG, ROT_KEY: b'{"after": "Samfelag/x.px"}', **(extra or {})})
        box.before = dict(box.s3.obj)

        def client(write=False, pool=None, *, require_read_key=False):
            box.clients.append((write, require_read_key))
            if getattr(box, "read_key_missing", False) and require_read_key:
                raise r2_util.ReadKeyMissing("R2 read-only key not set: ['R2_READ_ACCESS_KEY_ID'] (names only)")
            return box.s3
        monkeypatch.setattr(r2_util, "client", client)
        monkeypatch.setenv("AQUEDUCT_BACKEND", "r2")
        return box.s3
    box.plant = plant

    def run(pub, *args):
        monkeypatch.setattr(H, "_get_meta", pub.meta)
        monkeypatch.setattr(H, "_post_data", pub.post)
        capsys.readouterr()
        rc = T.main(list(args) + ["--out-dir", str(tmp_path / "out"), "--rate", "0.25"], session=object())
        return rc, capsys.readouterr().out
    box.run = run

    def receipt():
        fs = sorted(p for p in (tmp_path / "out").glob("*.json") if not p.name.endswith(".keys.json"))
        return json.loads(fs[-1].read_text(encoding="utf-8"))
    box.receipt = receipt

    def dry(pub=None):
        rc, out = run(pub or Pub(new_vars()), "--table", TABLE)
        return rc, out, receipt()
    box.dry = dry
    return box


def _table(b):
    return pq.read_table(io.BytesIO(b))


def _rows_of(b, pred):
    t = _table(b)
    return sorted((k, d, v) for k, d, v in zip(t.column("series_key").to_pylist(), t.column("obs_date").to_pylist(),
                                                t.column("value").to_pylist()) if pred(k))


def _apply(world, rec, *more, pub=None):
    return world.run(pub or Pub(new_vars()), "--table", TABLE, "--apply", "--expect-receipt-sha256",
                     rec["receipt_sha256"], "--expect-removed", str(rec["groups"]["old_only"]), *more)


# ==== the dry run ====================================================================================================
def test_dry_run_builds_only_the_read_only_key_client_and_measures_same(world):
    s3 = world.plant()
    rc, out, r = world.dry()
    assert rc == T.OK, out
    assert world.clients == [(False, True)], f"only the read-key client (K3): {world.clients}"
    assert s3.puts == [] and s3.copies == [] and s3.obj == world.before, "a dry run writes nothing"
    assert world.gates == [], "a dry run does not need the gate"
    assert r["identity"] == "SAME" and r["groups"] == {"matched_by_label": 6, "matched_by_key_no_label": 0,
                                                       "matched_by_key_onto_label_target": 0,
                                                       "old_only": 0, "new_only": 0,
                                                       "same_key_different_label": 0}, r["groups"]
    assert r["rekeyed_pairs"] == 6 and r["values_on_shared_dates"] == {"compared": 6 * 19, "equal": 6 * 19,
                                                                      "differ": 0, "examples": []}
    assert r["stored_rows"] == 6 * 19 and r["release_rows"] == 6 * 23 and r["other_rows"] == 3
    assert r["mode"] == "dry-run" and r["apply_refusals"] and "--expect-receipt-sha256" in out
    assert r["title_same_after_year_strip"] is True


def test_dry_run_refuses_without_the_read_key_and_never_falls_back(world):
    world.plant()
    world.read_key_missing = True
    rc, out = world.run(Pub(new_vars()), "--table", TABLE)
    assert rc == T.REFUSED and "ReadKeyMissing" in out, out
    assert world.clients == [(False, True)], "no write-key fallback"


def test_the_receipt_sha_is_stable_and_binds_the_store(world):
    world.plant()
    _rc, _o, r1 = world.dry()
    _rc, _o, r2 = world.dry()
    assert r1["receipt_sha256"] == r2["receipt_sha256"]
    world.s3.obj[PQ_KEY] = _pq(stored_rows(extra_old=[(f"{PRE}:Kyn=0:Eining=0", END(2003), 7.0)]))
    _rc, _o, r3 = world.dry()
    assert r3["receipt_sha256"] != r1["receipt_sha256"]


# ==== --apply: the happy path ========================================================================================
def test_apply_rekeys_with_conditional_puts_backups_two_gates_and_read_backs(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    world.clients.clear()
    etag_pq, etag_lab = FakeS3.tag(s3.obj[PQ_KEY]), FakeS3.tag(s3.obj[LAB_KEY])
    rc, out = _apply(world, r)
    assert rc == T.OK, out
    assert world.clients and set(world.clients) == {(True, False)}, f"--apply: write clients only: {world.clients}"
    assert len(world.gates) == 2, "the gate runs at start AND just before the PUT (M6)"
    assert [(k, m) for k, m, _c in s3.puts] == [(PQ_KEY, f'"{etag_pq}"'), (LAB_KEY, f'"{etag_lab}"')], s3.puts
    # archive-first, each backup the measured version
    bk = {dst: src for src, dst in s3.copies}
    assert len(bk) == 2 and all(k.startswith("_backup/hagstofa_rekey/") for k in bk)
    assert {FakeS3.tag(s3.obj[k]) for k in bk} == {etag_pq, etag_lab}
    # the table is the release; everything else is untouched
    got = _rows_of(s3.obj[PQ_KEY], lambda k: H._table_of(k) == PRE)
    assert len(got) == 6 * 23 and all(":Kyn=" in k and "Kyn=0" not in k for k, _d, _v in got)
    assert _rows_of(s3.obj[PQ_KEY], lambda k: H._table_of(k) != PRE) == \
        _rows_of(world.before[PQ_KEY], lambda k: H._table_of(k) != PRE), "rows outside the table unchanged"
    assert any(k.startswith(TRICK) for k, _d, _v in _rows_of(s3.obj[PQ_KEY], lambda k: True)), \
        "the table whose key starts with the target prefix is kept (_table_of, not a string prefix)"
    labs = json.loads(s3.obj[LAB_KEY].decode("utf-8"))
    assert labs[PRE] == {"Kyn": NEW_KYN, "Eining": NEW_EIN}, "the entry is WRITTEN from the release (F9)"
    assert labs[CTRL] == OTHER_LABELS[CTRL]
    assert s3.obj[ROT_KEY] == world.before[ROT_KEY] and s3.obj[CAT_KEY] == CATALOG, "rotation/catalogue untouched"
    rec = world.receipt()
    assert rec["result"] == "re-keyed and read back" and rec["read_back_problems"] == []
    assert rec["ci_writer_gate_at_start"]["exit"] == 0 and rec["ci_writer_gate_before_put"]["exit"] == 0
    assert rec["etag_parquet_after_put"] == FakeS3.tag(s3.obj[PQ_KEY])
    mirror = world.tmp / "mirror" / "data" / "clean_full" / "hagstofa"
    assert (mirror / f"{DB}.parquet").read_bytes() == s3.obj[PQ_KEY]
    assert (mirror / "_labels.json").read_bytes() == s3.obj[LAB_KEY]


def test_verify_passes_after_the_rekey_and_catches_a_revert(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    rc, out = _apply(world, r)
    assert rc == T.OK, out
    rp = str(sorted(p for p in (world.tmp / "out").glob("*.json") if not p.name.endswith(".keys.json"))[-1])
    world.clients.clear()
    rc, out = world.run(Pub(new_vars()), "--verify", rp)
    assert rc == T.OK, out
    assert world.clients == [(False, True)], "the revert check holds only the read key (K3)"
    # an updater pass that read the file before the re-key and wrote it after: the old keys are back
    s3.obj[PQ_KEY] = world.before[PQ_KEY]
    rc, out = world.run(Pub(new_vars()), "--verify", rp)
    assert rc == T.DEFECT and "removed key(s) are back" in out, out


def test_verify_catches_a_lost_labels_entry(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    assert _apply(world, r)[0] == T.OK
    rp = str(sorted(p for p in (world.tmp / "out").glob("*.json") if not p.name.endswith(".keys.json"))[-1])
    s3.obj[LAB_KEY] = labels_doc(entry=False)
    rc, out = world.run(Pub(new_vars()), "--verify", rp)
    assert rc == T.DEFECT and "entry is gone" in out, out


# ==== --apply: the owner's binding ===================================================================================
@pytest.mark.parametrize("args,why", [
    (["--expect-receipt-sha256", "0" * 64, "--expect-removed", "0"], "!= the receipt measured now"),
    (["--expect-removed", "0"], "needs --expect-receipt-sha256 and --expect-removed"),
    (["--expect-receipt-sha256", "x"], "needs --expect-receipt-sha256 and --expect-removed"),
])
def test_apply_needs_the_dry_runs_numbers(world, args, why):
    s3 = world.plant()
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, "--apply", *args)
    assert rc == T.REFUSED and why in out, out
    assert s3.obj == world.before and not s3.copies


def test_apply_refuses_a_wrong_expect_removed(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, "--apply", "--expect-receipt-sha256",
                        r["receipt_sha256"], "--expect-removed", "1")
    assert rc == T.REFUSED and "--expect-removed 1 != the 0 old-only" in out, out
    assert s3.obj == world.before


def test_apply_takes_one_table(world):
    world.plant()
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, TABLE.replace("LIF01110", "LIF01111"), "--apply",
                        "--expect-receipt-sha256", "x", "--expect-removed", "0")
    assert rc == T.REFUSED and "ONE table per invocation" in out


# ==== identity (F5/K6), floors (F3), labels (F4/K6) ==================================================================
def _lost_world(world):
    """The store also holds 'P90/P10' (Eining=2); the release does not."""
    ein = dict(OLD_EIN, **{"2": "P90/P10"})
    extra = [(f"{PRE}:Kyn={k}:Eining=2", END(y), 5.0) for y in OLD_YEARS for k in OLD_KYN]
    world.plant(rows=stored_rows(extra_old=extra), labels=labels_doc(ein=ein))


def test_an_old_only_series_is_lost_and_refused_without_the_owners_flag(world):
    _lost_world(world)
    rc, out, r = world.dry()
    assert rc == T.REFUSED and r["identity"] == "LOST" and r["groups"]["old_only"] == 3, out
    assert "the owner's decision" in out
    # receipt v2: a stored LABEL the release does not carry - a real loss, not an unproven one
    assert r["lost_kind"].startswith("NOT IN RELEASE") and r["old_only_causes"] == {"label_not_in_release": 3}, r
    assert r["old_only_all_positional"] is True, "positional codes alone do not tell real loss from unproven"
    rc, out = _apply(world, r)
    assert rc == T.REFUSED and "identity LOST" in out
    assert world.s3.obj == world.before


def test_lost_with_the_flag_naming_this_table_writes(world):
    _lost_world(world)
    _rc, _o, r = world.dry()
    rc, out = _apply(world, r, "--allow-lost", TABLE)
    assert rc == T.OK, out
    assert not [k for k, _d, _v in _rows_of(world.s3.obj[PQ_KEY], lambda k: "Eining=2" in k)]


def test_the_lost_flag_must_name_this_table(world):
    _lost_world(world)
    _rc, _o, r = world.dry()
    rc, out = _apply(world, r, "--allow-lost", TABLE.replace("LIF01110", "LIF01120"))
    assert rc == T.REFUSED and "not the table of this run" in out


def test_superset_is_allowed_lost_is_not_one_old_series_decides(world):
    world.plant()
    more = dict(NEW_EIN, P90P10="P90/P10")
    rc, out, r = world.dry(Pub(new_vars(ein=more)))
    assert rc == T.OK and r["identity"] == "SUPERSET" and r["groups"]["new_only"] == 3, out


def test_history_floor_refuses_unless_named(world):
    world.plant()
    late = [str(y) for y in range(2006, 2027)]
    _rc, out, r = world.dry(Pub(new_vars(years=late)))
    assert r["history"]["lost_history"] and "history floor" in out
    assert _apply(world, r, pub=Pub(new_vars(years=late)))[0] == T.REFUSED
    rc, out = _apply(world, r, "--allow-history-loss", TABLE, pub=Pub(new_vars(years=late)))
    assert rc == T.OK, out


def test_no_labels_entry_and_changed_keys_refuses_no_fallback(world):
    world.plant(labels=labels_doc(entry=False))
    rc, out, r = world.dry()
    assert rc == T.REFUSED and "no label match is possible (K6)" in out, out
    assert r["groups"]["old_only"] == 6 and r["identity"] == "LOST"


def test_a_positional_renumber_under_the_same_key_is_not_a_match(world):
    """R1124: 'Kyn=1' was Males and is now Females - the same key, another series. By label it is old-only."""
    world.plant()
    swapped = {"0": "Total", "1": "Females", "2": "Males"}
    pub = Pub(new_vars(kyn=swapped, ein=OLD_EIN))           # the SAME keys as stored, Kyn's labels moved
    rc, out, r = world.dry(pub)
    assert rc == T.OK, out
    # by label, Kyn=1 (Males) pairs with the release's Kyn=2 (Males): re-keyed, not kept under its key
    assert r["groups"]["same_key_different_label"] == 4 and r["groups"]["matched_by_label"] == 6, r["groups"]
    assert r["identity"] == "SAME" and r["rekeyed_pairs"] == 4, r
    assert r["values_on_shared_dates"]["differ"] == 0, "compared label-to-label, the values agree"


def test_a_dimension_renamed_maps_by_label(world):
    world.plant()
    vs = new_vars()
    vs[0] = dict(vs[0], code="Sex")
    rc, out, r = world.dry(Pub(vs))
    assert r["dimension_map"] == {"Eining": "Eining", "Kyn": "Sex"} and r["identity"] == "SAME", r


def test_duplicates_in_the_file_refuse(world):
    world.plant(rows=stored_rows(ctrl_dup=True))
    rc, out, r = world.dry()
    assert rc == T.REFUSED and r["dup_after"] == 1 and "duplicate" in out


def test_a_release_with_two_schemes_refuses(world):
    world.plant()
    pub = Pub(new_vars())
    real = pub.post

    def post(sess, url, body):
        resp = real(sess, url, body)
        return resp
    pub.post = post
    world.mp.setattr(T.H, "parse_jsonstat2", lambda resp, prefix, tc: [
        (f"{prefix}:Kyn=Alls:Eining=Gini", END(2020), 1.0), (f"{prefix}:Sex=Alls:Eining=Gini", END(2020), 1.0)])
    rc, out, r = world.dry(pub)
    assert rc == T.REFUSED and "the release itself holds 2 dimension-name schemes" in out, out


def test_a_table_the_store_does_not_hold_refuses(world):
    world.plant(rows=[(f"{CTRL}:Kyn=0", END(2020), 1.0)])
    rc, out, r = world.dry()
    assert rc == T.REFUSED and "holds no row of this table" in out


# ==== chunking (F10) =================================================================================================
def test_a_cube_over_max_cells_is_chunked_by_time_with_every_non_time_value(world):
    world.plant()
    world.mp.setattr(H, "MAX_CELLS", 20)                   # 6 cells per period -> 3 periods per POST
    pub = Pub(new_vars())
    rc, out, r = world.dry(pub)
    assert rc == T.OK, out
    assert len(pub.posts) == 8 and r["release"]["posts"] == 8          # 23 periods / 3
    for body in pub.posts:
        sel = {q["code"]: q["selection"]["values"] for q in body["query"]}
        assert sel["Kyn"] == list(NEW_KYN) and sel["Eining"] == list(NEW_EIN) and 1 <= len(sel["Ár"]) <= 3
    assert r["release_rows"] == 6 * 23


def test_one_period_over_max_cells_refuses(world):
    world.plant()
    world.mp.setattr(H, "MAX_CELLS", 5)
    pub = Pub(new_vars())
    rc, out = world.run(pub, "--table", TABLE)
    assert rc == T.REFUSED and "one period alone is 6 cells" in out and pub.posts == []


def test_a_failed_chunk_uses_nothing(world):
    world.plant()
    world.mp.setattr(H, "MAX_CELLS", 20)
    rc, out = world.run(Pub(new_vars(), fail_post=3), "--table", TABLE)
    assert rc == T.FETCH_FAILED and "data POST 4 of 8 failed" in out


# ==== the gate and the race (F2, M6) =================================================================================
def test_the_gate_not_clear_at_start_refuses_before_anything(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    world.gate_answers = [(3, "BLOCKED: stub")]
    pub = Pub(new_vars())
    rc, out = _apply(world, r, pub=pub)
    assert rc == T.REFUSED and "not CLEAR" in out and pub.gets == [] and s3.obj == world.before


def test_the_gate_not_clear_just_before_the_put_refuses_and_writes_nothing(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    world.gate_answers = [(0, "CLEAR"), (3, "BLOCKED: a dispatch started")]
    rc, out = _apply(world, r)
    assert rc == T.REFUSED and "just before the PUT" in out, out
    assert s3.puts == [] and s3.obj[PQ_KEY] == world.before[PQ_KEY] and s3.obj[LAB_KEY] == world.before[LAB_KEY]


def test_another_writer_between_the_measure_and_the_put_is_a_refusal_not_a_lost_update(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    landed = _pq(stored_rows()[1:])

    def other(fake, key):
        if key == PQ_KEY and not getattr(fake, "_done", False):
            fake._done = True
            fake.obj[PQ_KEY] = landed            # a CI pass writes the file at that moment
    s3.before_put = other
    rc, out = _apply(world, r)
    assert rc == T.REFUSED and "changed after it was measured" in out, out
    assert s3.obj[PQ_KEY] == landed, "the other writer's file stands"
    assert s3.obj[LAB_KEY] == world.before[LAB_KEY], "no sidecar is written after a refused parquet PUT"


def test_a_write_that_changed_a_row_outside_the_table_fails_the_read_back(world):
    """The proof is a hash of every non-target row, not a count: one changed value outside the table is caught."""
    s3 = world.plant()
    _rc, _o, r = world.dry()
    real = T.merge.merge_and_write

    def corrupt(key, tbl, **kw):
        keys = tbl.column("series_key").to_pylist()
        vals = [9.9 if k.startswith(CTRL) else v for k, v in zip(keys, tbl.column("value").to_pylist())]
        return real(key, tbl.set_column(2, "value", pa.array(vals, pa.float64())), **kw)
    world.mp.setattr(T.merge, "merge_and_write", corrupt)
    rc, out = _apply(world, r)
    assert rc == T.DEFECT and "rows OUTSIDE the table changed" in out, out
    assert world.receipt()["result"] == "read-back failed"


def _land_at_second_gate(world, fn):
    """Another writer lands while the second gate runs - after the measure, before the PUT."""
    real = T._ci_writer_gate
    n = {"calls": 0}

    def gate():
        n["calls"] += 1
        if n["calls"] == 2:
            fn(world.s3)
        return real()
    world.mp.setattr(T, "_ci_writer_gate", gate)


def test_a_writer_landing_after_the_measure_refuses_the_parquet_put(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    landed = _pq(stored_rows()[2:])
    _land_at_second_gate(world, lambda fake: fake.obj.__setitem__(PQ_KEY, landed))
    rc, out = _apply(world, r)
    assert rc == T.REFUSED and "changed after it was measured" in out, out
    assert s3.obj[PQ_KEY] == landed


def test_a_labels_writer_landing_after_the_measure_is_merged_not_overwritten(world):
    """K6: the sidecar's OWN ETag, read before the measure - a pass that saved _labels.json meanwhile keeps its
    entries (re-GET + merge of this table's entry only)."""
    s3 = world.plant()
    _rc, _o, r = world.dry()

    def other(fake):
        d = json.loads(fake.obj[LAB_KEY].decode("utf-8"))
        d["ICE:Samfelag:z:NEW.px"] = {"D": {"0": "x"}}
        fake.obj[LAB_KEY] = json.dumps(d, sort_keys=True).encode("utf-8")
    _land_at_second_gate(world, other)
    rc, out = _apply(world, r)
    assert rc == T.OK, out
    labs = json.loads(s3.obj[LAB_KEY].decode("utf-8"))
    assert "ICE:Samfelag:z:NEW.px" in labs and labs[PRE]["Kyn"] == NEW_KYN


# ==== the sidecar and recovery (K6) ==================================================================================
def test_a_labels_412_once_is_retried_on_a_fresh_copy_keeping_the_other_writers_entry(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()

    def other(fake, key):
        if key == LAB_KEY and not getattr(fake, "_lab", False):
            fake._lab = True
            d = json.loads(fake.obj[LAB_KEY].decode("utf-8"))
            d["ICE:Samfelag:z:NEW.px"] = {"D": {"0": "x"}}           # a pass saved its sidecars meanwhile
            fake.obj[LAB_KEY] = json.dumps(d, sort_keys=True).encode("utf-8")
    s3.before_put = other
    rc, out = _apply(world, r)
    assert rc == T.OK, out
    labs = json.loads(s3.obj[LAB_KEY].decode("utf-8"))
    assert labs[PRE] == {"Kyn": NEW_KYN, "Eining": NEW_EIN} and "ICE:Samfelag:z:NEW.px" in labs
    assert len(world.receipt()["labels_put"]) == 2


def test_a_planted_412_twice_on_the_labels_restores_the_parquet_and_stops(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    s3.fail_put[LAB_KEY] = 2
    rc, out = _apply(world, r)
    assert rc == T.DEFECT and "the parquet was restored" in out, out
    assert s3.obj[PQ_KEY] == world.before[PQ_KEY] and s3.obj[LAB_KEY] == world.before[LAB_KEY]
    rec = world.receipt()
    assert rec["recovery"]["parquet_restored_etag"] == FakeS3.tag(world.before[PQ_KEY])
    assert [k for k, _m, _c in s3.puts] == [PQ_KEY, LAB_KEY, LAB_KEY, PQ_KEY]


def test_a_failed_restore_stops_loudly_and_names_the_backup(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    s3.fail_put[LAB_KEY] = 2
    real = s3.put_object

    def put(Bucket, Key, Body, **kw):
        if Key == PQ_KEY and len([p for p in s3.puts if p[0] == PQ_KEY]) >= 1:
            s3.fail_put[PQ_KEY] = 1                       # another writer beat the restore
        return real(Bucket=Bucket, Key=Key, Body=Body, **kw)
    s3.put_object = put
    rc, out = _apply(world, r)
    assert rc == T.DEFECT and "could NOT be restored" in out and "_backup/hagstofa_rekey/" in out, out


@pytest.mark.parametrize("exc", [_err("InternalError", 500, "PutObject"), ConnectionError("dropped")])
def test_any_error_on_the_labels_put_restores_the_parquet(world, exc):
    """Review 3, finding 2: a NON-412 error left the parquet re-keyed and _labels.json old, with no restore."""
    s3 = world.plant()
    _rc, _o, r = world.dry()
    s3.raise_put = {LAB_KEY: exc}
    rc, out = _apply(world, r)
    assert rc == T.DEFECT and "the parquet was restored" in out, out
    assert s3.obj[PQ_KEY] == world.before[PQ_KEY] and s3.obj[LAB_KEY] == world.before[LAB_KEY]
    assert world.receipt()["labels_error"].startswith(type(exc).__name__)


def test_the_in_flight_receipt_is_written_before_the_first_put(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    seen = {}

    def look(fake, key):
        if key == PQ_KEY and "r" not in seen:
            seen["r"] = world.receipt()
    s3.before_put = look
    assert _apply(world, r)[0] == T.OK
    assert seen["r"]["result"].startswith("IN FLIGHT") and seen["r"]["backup_parquet_key"].startswith("_backup/")


def _killed_between_puts(world):
    """The process dies on the labels PUT (a BaseException, as a kill is not an error the tool can handle)."""
    s3 = world.plant()
    _rc, _o, r = world.dry()
    s3.raise_put = {LAB_KEY: KeyboardInterrupt()}
    with pytest.raises(KeyboardInterrupt):
        _apply(world, r)
    assert s3.obj[PQ_KEY] != world.before[PQ_KEY] and s3.obj[LAB_KEY] == world.before[LAB_KEY]
    return s3, str(sorted(p for p in (world.tmp / "out").glob("*.json") if not p.name.endswith(".keys.json"))[-1])


def test_restore_undoes_a_run_killed_between_the_puts(world):
    s3, rp = _killed_between_puts(world)
    world.clients.clear()
    rc, out = world.run(Pub(new_vars()), "--restore", rp)
    assert rc == T.OK and "RESTORED" in out, out
    assert s3.obj[PQ_KEY] == world.before[PQ_KEY]
    assert json.loads(s3.obj[LAB_KEY]) == json.loads(world.before[LAB_KEY])
    assert world.clients and set(world.clients) == {(True, False)}


def test_restore_refuses_when_another_writer_wrote_since(world):
    s3, rp = _killed_between_puts(world)
    landed = _pq(stored_rows()[3:])
    s3.obj[PQ_KEY] = landed
    rc, out = world.run(Pub(new_vars()), "--restore", rp)
    assert rc == T.REFUSED and "not exactly this run's write" in out and s3.obj[PQ_KEY] == landed


def test_a_value_change_on_a_matched_series_refuses_unless_named(world):
    """Review 3, minor M2: a re-based index reads SAME by label - the values must be the owner's decision."""
    class Rebased(Pub):
        def post(self, sess, url, body):
            resp = super().post(sess, url, body)
            resp["value"] = [v * 2 for v in resp["value"]]
            return resp
    world.plant()
    rc, out, r = world.dry(Rebased(new_vars()))
    assert rc == T.REFUSED and r["identity"] == "SAME" and r["values_on_shared_dates"]["differ"] == 114, out
    assert "--allow-value-change" in out
    assert _apply(world, r, pub=Rebased(new_vars()))[0] == T.REFUSED
    rc, out = _apply(world, r, "--allow-value-change", TABLE, pub=Rebased(new_vars()))
    assert rc == T.OK, out


# ==== where --apply may run (review 3, findings 3 and 4) ============================================================
def test_a_store_root_that_is_the_data_root_is_refused(world):
    d = world.tmp / "mirror" / "data" / "clean_full"
    _files(d)
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, "--store-root", str(d))
    assert rc == T.REFUSED and "is for a COPY" in out, out


def test_a_store_root_under_the_live_checkout_is_refused(world):
    live = world.tmp / "econfindatalibrary"
    world.mp.setattr(catalog_path, "LIVE_STORE_ROOT", str(live))
    d = live / "data" / "clean_full"
    _files(d)
    before = (d / "hagstofa" / f"{DB}.parquet").read_bytes()
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, "--store-root", str(d), "--apply",
                        "--expect-receipt-sha256", "x", "--expect-removed", "0")
    assert rc == T.REFUSED and "live checkout" in out, out
    assert (d / "hagstofa" / f"{DB}.parquet").read_bytes() == before


def test_a_pre_t0_apply_whose_data_root_is_in_the_live_checkout_is_refused(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    world.mp.setattr(catalog_path, "LIVE_STORE_ROOT", str(world.tmp / "mirror"))      # DATA_ROOT lies under it
    world.clients.clear()
    rc, out = _apply(world, r)
    assert rc == T.REFUSED and "run --apply only from an F: clone" in out, out
    assert s3.obj == world.before and world.clients == []


# ==== backends (R1670) ===============================================================================================
def test_apply_before_t0_needs_r2_or_a_store_root(world):
    world.plant()
    world.mp.setenv("AQUEDUCT_BACKEND", "local")
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, "--apply", "--expect-receipt-sha256", "x",
                        "--expect-removed", "0")
    assert rc == T.REFUSED and "before T0 the store of record is R2" in out


def test_after_t0_r2_is_refused(world):
    world.plant()
    (world.tmp / "CUTOVER").write_text("")
    pub = Pub(new_vars())
    rc, out = world.run(pub, "--table", TABLE)
    assert rc == T.REFUSED and "after T0 the R2 copy is frozen" in out and pub.gets == []


def _files(root, rows=None, labels=None):
    d = root / "hagstofa"
    d.mkdir(parents=True)
    (d / f"{DB}.parquet").write_bytes(_pq(rows or stored_rows()))
    (d / "_labels.json").write_bytes(labels or labels_doc())
    (d / "_catalog.json").write_bytes(CATALOG)
    (d / "_rotation.json").write_bytes(b'{"after": "x"}')
    return d


def test_after_t0_selfhost_writes_the_live_store_inside_the_write_session(world):
    live = world.tmp / "live" / "data" / "clean_full"
    d = _files(live)
    before = (d / f"{DB}.parquet").read_bytes()
    (world.tmp / "CUTOVER").write_text("")
    world.mp.setenv("AQUEDUCT_BACKEND", "selfhost")
    world.mp.setattr(config, "DATA_ROOT", str(live))
    world.mp.setattr(blob, "refuse_unless_live_checkout", lambda what: None)
    seen = {"inside": 0}

    @contextlib.contextmanager
    def session():
        seen["inside"] += 1
        old = catalog_path._held
        catalog_path._held = object()
        try:
            yield
        finally:
            catalog_path._held = old
    world.mp.setattr(catalog_path, "write_session", session)
    world.mp.setattr(r2_util, "client", lambda *a, **k: (_ for _ in ()).throw(AssertionError("R2 after T0")))
    _rc, _o, r = world.dry()
    assert _rc == T.OK, _o
    rc, out = _apply(world, r)
    assert rc == T.OK, out
    assert seen["inside"] == 1 and world.gates == [], "the lock, not the CI gate, after T0"
    after = (d / f"{DB}.parquet").read_bytes()
    assert _rows_of(after, lambda k: H._table_of(k) != PRE) == _rows_of(before, lambda k: H._table_of(k) != PRE)
    assert json.loads((d / "_labels.json").read_text(encoding="utf-8"))[PRE] == {"Kyn": NEW_KYN, "Eining": NEW_EIN}
    bk = list((world.tmp / "live" / "data" / "_backup" / "hagstofa_rekey").rglob(f"{DB}.parquet"))
    assert len(bk) == 1 and bk[0].read_bytes() == before


def test_after_t0_a_write_outside_the_lock_is_refused(world):
    live = world.tmp / "live" / "data" / "clean_full"
    _files(live)
    (world.tmp / "CUTOVER").write_text("")
    world.mp.setattr(config, "DATA_ROOT", str(live))
    world.mp.setattr(blob, "refuse_unless_live_checkout", lambda what: None)
    store = T.FileStore(str(live), live=True)
    body, etag = store.read(PQ_KEY)
    assert catalog_path._held is None
    with pytest.raises(cutover.CutoverRefused):
        store.put_if(PQ_KEY, body, etag)


def test_a_store_root_copy_is_a_rehearsal_without_r2(world):
    copy = world.tmp / "pin" / "clean_full"
    d = _files(copy)
    world.mp.setattr(r2_util, "client", lambda *a, **k: (_ for _ in ()).throw(AssertionError("no R2 for a copy")))
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, "--store-root", str(copy))
    assert rc == T.OK, out
    r = world.receipt()
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, "--store-root", str(copy), "--apply",
                        "--expect-receipt-sha256", r["receipt_sha256"], "--expect-removed", "0")
    assert rc == T.OK, out
    assert json.loads((d / "_labels.json").read_text(encoding="utf-8"))[PRE]["Kyn"] == NEW_KYN


def test_a_store_root_needs_the_local_backend(world):
    world.mp.setenv("AQUEDUCT_BACKEND", "r2")
    rc, out = world.run(Pub(new_vars()), "--table", TABLE, "--store-root", str(world.tmp))
    assert rc == T.REFUSED and "needs AQUEDUCT_BACKEND=local" in out


# ==== C1 (review 3b): an ambiguous labels write - R2 committed it, the client saw an error ============================
def _commit_then_raise(s3, key, times=1, after=None):
    """The PUT reaches the store (R2 commits) and the client still sees an error - a timeout after the commit on
    botocore's last retry. `times` such PUTs; then `after` (an exception raised WITHOUT committing), if given."""
    real = s3.put_object
    box = {"left": times}

    def put(Bucket, Key, Body, **kw):
        if Key == key and box["left"] > 0:
            box["left"] -= 1
            real(Bucket=Bucket, Key=Key, Body=Body, **kw)
            raise _err("RequestTimeout", 500, "PutObject")
        if Key == key and after is not None:
            s3.puts.append((Key, kw.get("IfMatch"), None))
            raise after
        return real(Bucket=Bucket, Key=Key, Body=Body, **kw)
    s3.put_object = put


@pytest.mark.parametrize("times", [1, 2])        # 2: the put-back PUT also commits, then errors
def test_p2_a_labels_put_that_committed_then_errored_is_put_back_and_read_back(world, times):
    """Reviewer probe P2: before C1 the run said "the store is as before" while _labels.json held the NEW map."""
    s3 = world.plant()
    _rc, _o, r = world.dry()
    _commit_then_raise(s3, LAB_KEY, times=times)
    rc, out = _apply(world, r)
    assert rc == T.DEFECT and "the store is as before" in out, out
    assert s3.obj[PQ_KEY] == world.before[PQ_KEY]
    assert json.loads(s3.obj[LAB_KEY]) == json.loads(world.before[LAB_KEY])
    rec = world.receipt()["recovery"]
    assert rec["parquet_read_back_is_the_measured_bytes"] is True
    assert rec["labels_entry_read_back_is_the_backup"] is True
    assert [s["step"] for s in rec["labels_steps"]] == ["read", "put", "read"]


def test_p2_when_the_entry_cannot_be_put_back_it_stops_naming_both_backups_and_the_manual_step(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    _commit_then_raise(s3, LAB_KEY, after=_err("InternalError", 500, "PutObject"))
    rc, out = _apply(world, r)
    assert rc == T.DEFECT, out
    assert "store is as before" not in out and "run --restore again" not in out.replace("NOT run --restore again", "")
    rec = world.receipt()
    assert rec["backup_parquet_key"] in out and rec["backup_labels_key"] in out and "by hand" in out, out
    assert rec["recovery"]["labels_entry_read_back_is_the_backup"] is False
    assert s3.obj[PQ_KEY] == world.before[PQ_KEY]
    assert json.loads(s3.obj[LAB_KEY])[PRE] == {"Kyn": NEW_KYN, "Eining": NEW_EIN}     # the state the text names


def test_a_parquet_restore_that_committed_then_errored_is_proved_by_its_read_back(world):
    s3 = world.plant()
    _rc, _o, r = world.dry()
    s3.fail_put[LAB_KEY] = 2
    real = s3.put_object

    def put(Bucket, Key, Body, **kw):
        res = real(Bucket=Bucket, Key=Key, Body=Body, **kw)
        if Key == PQ_KEY and len([p for p in s3.puts if p[0] == PQ_KEY]) == 2:
            raise _err("RequestTimeout", 500, "PutObject")               # the restore PUT committed
        return res
    s3.put_object = put
    rc, out = _apply(world, r)
    assert rc == T.DEFECT and "the store is as before" in out, out
    assert s3.obj[PQ_KEY] == world.before[PQ_KEY] and s3.obj[LAB_KEY] == world.before[LAB_KEY]


def _entry_differs_from_the_backup(world, s3):
    s3.obj[LAB_KEY] = json.dumps({**json.loads(world.before[LAB_KEY]), PRE: {"Kyn": NEW_KYN}},
                                 sort_keys=True).encode("utf-8")


def test_restore_puts_back_an_entry_whose_put_committed_then_errored(world):
    s3, rp = _killed_between_puts(world)
    _entry_differs_from_the_backup(world, s3)
    _commit_then_raise(s3, LAB_KEY)
    rc, out = world.run(Pub(new_vars()), "--restore", rp)
    assert rc == T.OK and "the store is as before" in out, out
    assert s3.obj[PQ_KEY] == world.before[PQ_KEY]
    assert json.loads(s3.obj[LAB_KEY]) == json.loads(world.before[LAB_KEY])


def test_restore_whose_parquet_put_committed_then_errored_is_proved_by_its_read_back(world):
    s3, rp = _killed_between_puts(world)
    _commit_then_raise(s3, PQ_KEY)
    rc, out = world.run(Pub(new_vars()), "--restore", rp)
    assert rc == T.OK and "the store is as before" in out, out
    assert s3.obj[PQ_KEY] == world.before[PQ_KEY]
    assert json.loads(s3.obj[LAB_KEY]) == json.loads(world.before[LAB_KEY])


def test_restore_that_cannot_prove_the_entry_names_the_manual_step_not_restore_again(world):
    s3, rp = _killed_between_puts(world)
    _entry_differs_from_the_backup(world, s3)
    real = s3.put_object

    def put(Bucket, Key, Body, **kw):
        if Key == LAB_KEY:
            raise _err("InternalError", 500, "PutObject")
        return real(Bucket=Bucket, Key=Key, Body=Body, **kw)
    s3.put_object = put
    rc, out = world.run(Pub(new_vars()), "--restore", rp)
    with open(rp, encoding="utf-8") as fh:
        rec = json.load(fh)
    assert rc == T.DEFECT and "store is as before" not in out, out
    assert "run --restore again" not in out.replace("NOT run --restore again", "") and "by hand" in out, out
    assert rec["backup_parquet_key"] in out and rec["backup_labels_key"] in out, out
    # and the text is right: a second --restore refuses
    rc2, out2 = world.run(Pub(new_vars()), "--restore", rp)
    assert rc2 == T.REFUSED and "not exactly this run's write" in out2, out2


# ==== units ==========================================================================================================
def test_target_mask_uses_table_of_not_a_string_prefix():
    t = pa.table({"series_key": [f"{PRE}:Kyn=0", f"{TRICK}:Kyn=0", f"{CTRL}:Kyn=0", None],
                  "obs_date": pa.array([END(2020)] * 4, pa.date32()), "value": [1.0, 2.0, 3.0, 4.0]})
    assert T.target_mask(t, PRE).to_pylist() == [True, False, False, False]


def test_rows_digest_is_order_free_and_value_exact():
    a = pa.table({"series_key": ["a", "b"], "obs_date": pa.array([END(2020), END(2021)], pa.date32()),
                  "value": [1.0, 2.0]})
    b = a.take([1, 0])
    c = pa.table({"series_key": ["a", "b"], "obs_date": pa.array([END(2020), END(2021)], pa.date32()),
                  "value": [1.0, 2.0000000000000004]})
    assert T.rows_digest(a) == T.rows_digest(b) and T.rows_digest(a) != T.rows_digest(c)


# ==== a MIXED-scheme store (review of step 4, finding 1) =============================================================
# After a re-code the daily pass merges the release's new-scheme keys beside the stored positional ones, and it does
# NOT re-seed _labels.json from that merge (the new keys miss the boundary check, R1130) - so the store holds BOTH
# schemes for the same series while the labels entry still names the OLD codes. The old key then pairs with the
# release key by label, and the stored copy of that same release key (label unknown) used to be refused its by-key
# match because the target was 'taken': a series the release still has was reported old-only -> a false LOST.
MIX_YEARS = [str(y) for y in range(2023, 2027)]


def _mixed_rows(years=MIX_YEARS, value=val):
    return [(f"{PRE}:Kyn={k}:Eining={e}", END(y), value(y, NEW_KYN[k], NEW_EIN[e]))
            for y in years for k in NEW_KYN for e in NEW_EIN]


def test_a_mixed_store_new_scheme_key_the_release_has_is_not_old_only(world):
    world.plant(rows=stored_rows(extra_old=_mixed_rows()))                  # labels: the OLD entry (realistic)
    rc, out, r = world.dry()
    assert r["groups"]["old_only"] == 0 and r["identity"] == "SAME", (r["groups"], r["old_only_sample"])
    assert r["groups"]["matched_by_label"] == 6 and r["groups"]["matched_by_key_onto_label_target"] == 6, r["groups"]
    assert r["values_on_shared_dates"]["differ"] == 0 and r["values_on_shared_dates"]["compared"] == 6 * 19 + 6 * 4
    assert rc == T.OK, out


def test_a_mixed_store_applies_and_leaves_one_scheme(world):
    world.plant(rows=stored_rows(extra_old=_mixed_rows()))
    _rc, _o, r = world.dry()
    rc, out = _apply(world, r)
    assert rc == T.OK, out
    got = _rows_of(world.s3.obj[PQ_KEY], lambda k: H._table_of(k) == PRE)
    assert {k for k, _d, _v in got} == {f"{PRE}:Kyn={k}:Eining={e}" for k in NEW_KYN for e in NEW_EIN}
    assert len(got) == 6 * 23, "the release's rows, no duplicate (series_key, obs_date)"


def test_a_mixed_store_key_whose_values_differ_stays_old_only(world):
    """Negative control: the shared-target match needs the stored values to AGREE with the release's."""
    world.plant(rows=stored_rows(extra_old=_mixed_rows(value=lambda y, kl, el: val(y, kl, el) + 1.0)))
    rc, out, r = world.dry()
    assert r["groups"]["old_only"] == 6 and r["identity"] == "LOST", r["groups"]
    assert r["groups"]["matched_by_key_onto_label_target"] == 0
    assert rc == T.REFUSED, out


def test_a_mixed_store_key_with_no_shared_date_stays_old_only(world):
    """Negative control: nothing compared is no evidence - a stored key with no date the release has stays old-only."""
    world.plant(rows=stored_rows(extra_old=_mixed_rows(years=["2031"])))
    rc, out, r = world.dry()
    assert r["groups"]["old_only"] == 6 and r["identity"] == "LOST", r["groups"]
    assert rc == T.REFUSED, out


def test_a_mixed_store_key_with_a_row_the_release_lacks_stays_old_only(world):
    """Negative control: every stored row of the copy must be in the release - one extra date (equal elsewhere)
    would be dropped by the write, so the copy is not matched."""
    world.plant(rows=stored_rows(extra_old=_mixed_rows(years=MIX_YEARS + ["2031"])))
    rc, out, r = world.dry()
    assert r["groups"]["old_only"] == 6 and r["groups"]["matched_by_key_onto_label_target"] == 0, r["groups"]
    assert r["identity"] == "LOST" and rc == T.REFUSED, out


def test_a_mixed_store_whose_labels_name_the_new_codes_is_lost_unproven(world):
    """The other mixed state (a later checked pass re-seeded _labels.json with the NEW codes): the positional keys'
    labels are gone, so they cannot be matched and are old-only - none of them is a key the release has. This is
    the conservative answer (unproven, not shown lost); the owner reads it from the receipt."""
    world.plant(rows=stored_rows(extra_old=_mixed_rows()), labels=labels_doc(kyn=NEW_KYN, ein=NEW_EIN))
    rc, out, r = world.dry()
    assert r["identity"] == "LOST" and r["groups"]["old_only"] == 6 and r["groups"]["matched_by_label"] == 6
    assert all(":Kyn=" in k and k.split(":Kyn=")[1][0].isdigit() for k in r["old_only_sample"]), r["old_only_sample"]
    assert rc == T.REFUSED, out
    # receipt v2: this LOST is marked UNPROVEN, so it is not handed to the owner as content loss
    assert r["lost_kind"] == "UNPROVEN (the stored labels entry does not name these codes)", r["lost_kind"]
    assert r["old_only_causes"] == {"code_not_in_stored_entry": 6}, r["old_only_causes"]
    assert r["old_only_all_positional"] is True and "LOST kind UNPROVEN" in out


def test_match_series_onto_a_taken_target_needs_agree():
    old = {f"{PRE}:Kyn=0", f"{PRE}:Kyn=Alls"}
    new = {f"{PRE}:Kyn=Alls"}
    om, nm = {"Kyn": {"0": "Total"}}, {"Kyn": {"Alls": "Total"}}
    m = T.match_series(old, new, PRE, om, nm)
    assert m["old_only"] == {f"{PRE}:Kyn=Alls"} and m["by_key_shared"] == 0, "no agree callable: never shared"
    m = T.match_series(old, new, PRE, om, nm, agree=lambda k: True)
    assert m["old_only"] == set() and m["by_key_shared"] == 1 and m["by_key"] == 0
    m = T.match_series(old, new, PRE, om, nm, agree=lambda k: False)
    assert m["old_only"] == {f"{PRE}:Kyn=Alls"} and m["by_key_shared"] == 0


# ==== receipt v2: rows, stored duplicates, a dimension-NAME mix (review of #370) ======================================
def test_p11_matched_series_whose_stored_rows_the_release_lacks_refuse(world):
    """P11: every stored row is mid-year (06-30) and +7; the release is on year-ends. By label every series matches
    (SAME), 0 values are compared, and before v2 the write replaced every stored value with no refusal."""
    rows = [(f"{PRE}:Kyn={k}:Eining={e}", dt.date(int(y), 6, 30), val(y, OLD_KYN[k], OLD_EIN[e]) + 7)
            for y in OLD_YEARS[1:] for k in OLD_KYN for e in OLD_EIN]
    world.plant(rows=stored_rows()[-3:] + rows)                         # keep the two control tables' rows only
    rc, out, r = world.dry()
    assert rc == T.REFUSED, out                                        # behaviour first (AR-371 N5)
    assert "rows: 108 stored row(s) of 6 matched series" in out, out
    assert "values: 6 series matched, but 0 stored (series, date) pairs were compared" in out, out
    assert f"--allow-row-loss {TABLE}" in out
    assert r["identity"] == "SAME" and r["values_on_shared_dates"]["compared"] == 0, r["groups"]
    assert r["matched_unmatched_rows"]["rows"] == 6 * 18 and r["matched_unmatched_rows"]["pairs"] == 6
    assert r["matched_unmatched_rows"]["before_release_start"] == 0
    rc, out = _apply(world, r)
    assert rc == T.REFUSED and world.s3.obj == world.before
    rc, out = _apply(world, r, "--allow-history-loss", TABLE)          # the history flag does NOT answer it (S2)
    assert rc == T.REFUSED and "--allow-row-loss" in out and world.s3.obj == world.before, out
    rc, out = _apply(world, r, "--allow-row-loss", TABLE)
    assert rc == T.OK, out


def test_rows_before_the_release_start_are_the_history_floors_not_row_loss(world):
    world.plant()
    late = [str(y) for y in range(2006, 2027)]
    rc, out, r = world.dry(Pub(new_vars(years=late)))
    assert rc == T.REFUSED and "history floor" in out and "--allow-row-loss" not in out, out
    assert r["matched_unmatched_rows"]["rows"] == 0 and r["matched_unmatched_rows"]["before_release_start"] == 12


def test_all_lost_is_not_also_a_row_loss_refusal(world):
    """AR-371 S2: with no matched series, compared == 0 is LOST's business, not a row-loss flag's."""
    world.plant(labels=labels_doc(kyn=NEW_KYN, ein=NEW_EIN))           # labels name codes the store does not hold
    rc, out, r = world.dry()
    assert rc == T.REFUSED and "identity LOST" in out and "--allow-row-loss" not in out, out


def test_p8_one_interior_stored_row_the_release_lacks_refuses(world):
    extra = [(f"{PRE}:Kyn=0:Eining=0", dt.date(2010, 6, 30), 1.25)]
    world.plant(rows=stored_rows(extra_old=extra))
    rc, out, r = world.dry()
    assert rc == T.REFUSED and "rows: 1 stored row(s) of 1 matched series" in out, out
    assert r["identity"] == "SAME" and r["values_on_shared_dates"]["compared"] == 6 * 19
    assert r["matched_unmatched_rows"]["rows"] == 1 and r["matched_unmatched_rows"]["pairs"] == 1
    assert r["matched_unmatched_rows"]["examples"][0][2] == "2010-06-30"


def test_a_stored_duplicate_in_the_table_refuses_with_no_flag(world):
    """P4: a duplicate (key, date) in the stored table would be folded - one value compared, the other never seen."""
    dup = [(f"{PRE}:Kyn=0:Eining=0", END(2010), 999.0)]                 # 2010 also stored with the right value
    world.plant(rows=stored_rows(extra_old=dup))
    rc, out, r = world.dry()
    assert rc == T.REFUSED and "duplicate (series_key, obs_date) among the table's STORED rows" in out, out
    assert r["stored_dup"] == 1
    rc, out = _apply(world, r, "--allow-lost", TABLE, "--allow-history-loss", TABLE, "--allow-row-loss", TABLE,
                     "--allow-value-change", TABLE)
    assert rc == T.REFUSED and "STORED rows" in out and world.s3.obj == world.before, out


def _renamed_pub():
    vs = new_vars()
    vs[0] = dict(vs[0], code="Sex")
    return Pub(vs)


def _stray(value=val):
    """One stored key already under the release's NAMES (Sex/Eining) and codes, 2023-2026 - SJA04903's shape."""
    return [(f"{PRE}:Sex=Alls:Eining=Gini", END(y), value(y, "Total", "Gini")) for y in MIX_YEARS]


def test_a_dimension_name_mix_maps_and_matches_the_stray_by_its_rows(world):
    world.plant(rows=stored_rows(extra_old=_stray()))
    rc, out, r = world.dry(_renamed_pub())
    assert r["name_scheme_mix"] is True and r["dimension_map"] == {"Eining": "Eining", "Kyn": "Sex"}, r
    assert r["groups"]["old_only"] == 0 and r["identity"] == "SAME", (r["groups"], r["old_only_sample"])
    assert r["groups"]["matched_by_label"] == 6 and r["groups"]["matched_by_key_onto_label_target"] == 1
    assert rc == T.OK, out


def test_a_dimension_name_mix_stray_whose_values_differ_stays_lost(world):
    """Negative control: the stray is matched only when every row of it agrees with the release."""
    world.plant(rows=stored_rows(extra_old=_stray(value=lambda y, kl, el: val(y, kl, el) + 1.0)))
    rc, out, r = world.dry(_renamed_pub())
    assert r["dimension_map"] == {"Eining": "Eining", "Kyn": "Sex"} and r["groups"]["matched_by_label"] == 6
    assert r["groups"]["old_only"] == 1 and r["identity"] == "LOST", r["groups"]
    assert r["old_only_sample"] == [f"{PRE}:Sex=Alls:Eining=Gini"] and rc == T.REFUSED, out


def test_no_name_mix_keeps_the_old_dimension_map():
    """Control: every stored key under one name set -> no mix, map_dimensions exactly as before."""
    old = {f"{PRE}:Kyn=0:Eining=0", f"{PRE}:Kyn=1:Eining=0"}
    m = T.match_series(old, {f"{PRE}:Sex=Alls:Eining=Gini", f"{PRE}:Sex=Karlar:Eining=Gini"}, PRE,
                       {"Kyn": {"0": "Total", "1": "Males"}, "Eining": {"0": "Gini"}},
                       {"Sex": {"Alls": "Total", "Karlar": "Males"}, "Eining": {"Gini": "Gini"}})
    assert m["name_mix"] is False and m["dim_map"] == {"Kyn": "Sex", "Eining": "Eining"} and not m["old_only"]


# ---- lost_kind from the CAUSE of each old-only key (AR-371 B1, S1, N3) -----------------------------------------------
def _causes(old, new, om, nm, agree=None):
    m = T.match_series(set(old), set(new), PRE, om, nm, agree=agree)
    return m["old_only_causes"], T.lost_kind(m["old_only_causes"])


def test_lost_kind_a_dropped_dimension_is_not_in_release_not_unproven():
    """B1: every stored code is labelled; the release drops Eining. Real content loss - never UNPROVEN."""
    old = [f"{PRE}:Kyn=0:Eining=0", f"{PRE}:Kyn=0:Eining=1"]
    c, k = _causes(old, [f"{PRE}:Kyn=Alls"], {"Kyn": {"0": "Total"}, "Eining": {"0": "Gini", "1": "S80/S20"}},
                   {"Kyn": {"Alls": "Total"}})
    assert c == {"dimension_not_in_release": 2} and k.startswith("NOT IN RELEASE"), (c, k)


def test_lost_kind_a_label_held_twice_in_the_release_is_ambiguous_not_absent():
    """S1: 'Total' is in the release twice - present, not absent."""
    c, k = _causes([f"{PRE}:Kyn=0"], [f"{PRE}:Kyn=Alls", f"{PRE}:Kyn=Alls2"], {"Kyn": {"0": "Total"}},
                   {"Kyn": {"Alls": "Total", "Alls2": "Total"}})
    assert c == {"ambiguous_label": 1} and k.startswith("AMBIGUOUS"), (c, k)


def test_lost_kind_a_dimension_mapping_collision_is_ambiguous_not_absent():
    """Same arity on both sides; Kyn and Ein both overlap Sex by label -> both dropped -> ambiguity, not absence."""
    old = [f"{PRE}:Kyn=0:Ein=0"]
    c, k = _causes(old, [f"{PRE}:Sex=Alls:Unit=G"], {"Kyn": {"0": "Total"}, "Ein": {"0": "Total"}},
                   {"Sex": {"Alls": "Total"}, "Unit": {"G": "Gini"}})
    assert c == {"ambiguous_dimension": 1} and k.startswith("AMBIGUOUS"), (c, k)


def test_lost_kind_a_dropped_dimension_with_its_own_total_is_not_in_release():
    """AR-371 re-review case 1 (the hagstofa shape): Eining has a 'Total' code that collides with Kyn by label."""
    old = [f"{PRE}:Kyn={a}:Eining={b}" for a in ("0", "1") for b in ("0", "1", "2")]
    c, k = _causes(old, [f"{PRE}:Kyn=Alls", f"{PRE}:Kyn=Karlar"],
                   {"Kyn": {"0": "Total", "1": "Males"}, "Eining": {"0": "Total", "1": "Gini", "2": "S80/S20"}},
                   {"Kyn": {"Alls": "Total", "Karlar": "Males"}})
    assert c == {"dimension_not_in_release": 6} and k.startswith("NOT IN RELEASE"), (c, k)


def test_lost_kind_an_entry_naming_no_stored_code_of_a_dropped_dimension_is_not_unproven():
    """Case 4: the entry names Eining but not these codes - the release still has no Eining at all."""
    c, k = _causes([f"{PRE}:Kyn=0:Eining=7"], [f"{PRE}:Kyn=Alls"], {"Kyn": {"0": "Total"}, "Eining": {"0": "Gini"}},
                   {"Kyn": {"Alls": "Total"}})
    assert c == {"dimension_not_in_release": 1} and k.startswith("NOT IN RELEASE"), (c, k)


def test_lost_kind_a_release_that_adds_a_dimension_is_not_called_absent():
    """Case 6: every stored label is in the release; the release adds Aldur - the stored series may be its total."""
    c, k = _causes([f"{PRE}:Kyn=0"], [f"{PRE}:Kyn=Alls:Aldur=A", f"{PRE}:Kyn=Alls:Aldur=B"], {"Kyn": {"0": "Total"}},
                   {"Kyn": {"Alls": "Total"}, "Aldur": {"A": "Total", "B": "0-15"}})
    assert c == {"release_adds_dimension": 1} and k.startswith("AMBIGUOUS"), (c, k)


def test_lost_kind_a_name_mix_copy_whose_rows_disagree_is_not_in_release():
    """Case 7: the entry names the release dimension (Sex) too; the stray copy failed agree() -> rows disagree."""
    old = [f"{PRE}:Kyn=0", f"{PRE}:Sex=Alls"]
    c, k = _causes(old, [f"{PRE}:Sex=Alls"], {"Kyn": {"0": "Total"}, "Sex": {"Alls": "Total"}},
                   {"Sex": {"Alls": "Total"}}, agree=lambda key: False)
    assert c == {"copy_rows_disagree": 1} and k.startswith("NOT IN RELEASE"), (c, k)


def test_lost_kind_no_labels_entry_says_so():
    c, k = _causes([f"{PRE}:Kyn=0"], [f"{PRE}:Kyn=Alls"], None, {"Kyn": {"Alls": "Total"}})
    assert c == {"no_labels_entry": 1} and k == "UNPROVEN (no stored labels entry for this table)", (c, k)


def test_lost_kind_a_stored_copy_whose_rows_disagree_is_not_in_release():
    c, k = _causes([f"{PRE}:Kyn=0", f"{PRE}:Kyn=Alls"], [f"{PRE}:Kyn=Alls"], {"Kyn": {"0": "Total"}},
                   {"Kyn": {"Alls": "Total"}}, agree=lambda key: False)
    assert c == {"copy_rows_disagree": 1} and k.startswith("NOT IN RELEASE"), (c, k)


def test_lost_kind_any_shown_loss_outranks_unproven():
    assert T.lost_kind({"code_not_in_stored_entry": 5, "label_not_in_release": 1}).startswith("NOT IN RELEASE")
    assert T.lost_kind({"code_not_in_stored_entry": 5, "ambiguous_label": 1}).startswith("AMBIGUOUS")
    assert T.lost_kind({}) is None
