"""tools/publish_local_crawl.py against a fake object store: what it takes, what it refuses, and what is stored after a
crash at each step. Every guard is tested with the fault planted and without it."""
import contextlib
import datetime as dt
import gzip
import hashlib
import json
import math
import os
import sqlite3
import sys
import time

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

pytest.importorskip("duckdb")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from tools import publish_local_crawl as p  # noqa: E402
from updater import writer_lock  # noqa: E402

D = dt.date
OLD = dt.datetime(2026, 8, 24, tzinfo=dt.timezone.utc)
IN_BACKUP_WINDOW = p.in_backup_window           # the fixture replaces it: these tests run at any hour


class Store:
    """R2 as this tool uses it: ETag = md5 of the bytes, conditional writes, server-side copies."""

    def __init__(self):
        self.o, self.clock, self.log, self.fail = {}, OLD, [], {}

    def seed(self, key, data, **meta):
        self.o[key] = {"b": data, "t": self.clock, "etag": hashlib.md5(data).hexdigest(), "enc": None, "md": {}, **meta}

    def list_meta(self, prefix):
        return {k: {"etag": v["etag"], "size": len(v["b"]), "modified": v["t"]}
                for k, v in self.o.items() if k.startswith(prefix)}

    def etag(self, key):
        return self.o[key]["etag"] if key in self.o else None

    def head_meta(self, key):
        v = self.o.get(key)
        return v and {"ContentLength": len(v["b"]), "ETag": f'"{v["etag"]}"', "Metadata": v["md"],
                      "ContentEncoding": v["enc"]}

    def download(self, key, dst, if_match=None):
        assert if_match in (None, self.o[key]["etag"])
        with open(dst, "wb") as f:
            f.write(self.o[key]["b"])
        return hashlib.md5(self.o[key]["b"]).hexdigest()

    def copy_if(self, key, dst, if_match):
        assert self.o[key]["etag"] == if_match.strip('"')
        self.log.append(("copy", dst))
        self.o[dst] = dict(self.o[key])

    def put_file_if(self, key, path, *, if_match=None, if_none_match=False, gzip_csv=False, metadata=None):
        assert (if_match is not None) != bool(if_none_match)
        mode = self.fail.pop(key, None)
        if mode == "before":
            raise ConnectionError("x")
        if (if_none_match and key in self.o) or (if_match and self.etag(key) != if_match):
            return None
        with open(path, "rb") as f:
            self.seed(key, f.read(), enc="gzip" if gzip_csv else None, md=metadata or {})
        self.o[key]["t"] = self.clock + dt.timedelta(days=100)
        self.log.append(("put", key))
        if mode == "after":
            raise ConnectionError("the answer was lost")
        return self.o[key]["etag"]


def table(rows):
    return pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                     "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                     "value": pa.array([r[2] for r in rows], pa.float64())})


@pytest.mark.parametrize("written,refused", [("2026-12-09T22:59", True), ("2026-12-10T01:29", True), ("2026-12-10T01:30", False)])
def test_a_file_from_before_the_release_of_its_version_is_not_published(w, written, refused):
    """CBS's stamp is Dutch time: 02:00 is 01:00Z in winter. The crawler of before 2026-12-24 noted it for a mixed file."""
    f = w.local("T", MORE)
    os.utime(f, (dt.datetime.fromisoformat(written + "+00:00").timestamp(),) * 2)
    (f.parent / "_modified.json").write_text('{"T": "2026-12-10T02:00:00"}')
    w.served("T", BASE[:1] + BASE[1:])
    w.store.clock = dt.datetime(2026, 8, 1, tzinfo=dt.timezone.utc)
    w.catalogue("T")
    w.run("--apply", "--only", "T")
    r = w.last("T")
    assert (r["state"] == "REFUSED" and "BEFORE_RELEASE" in r["why"][0]) is refused, r


@pytest.mark.parametrize("minutes_after,rows,rule,refused", [
    (29, 10, "", True), (31, 10, "", False), (31, 900 * 60 * 40, "", True), (71, 900 * 60 * 40, "", False),
    (-60, 10, "2026-12-23b", True), (-60, 10, "2026-12-24", False)])
def test_a_long_crawl_that_can_have_begun_before_the_release(minutes_after, rows, rule, refused):
    """The time of the file is the end of its crawl. The crawler of rule 2026-12-24 waits by itself."""
    end = dt.datetime(2026, 12, 10, 1, tzinfo=dt.timezone.utc).timestamp() + 60 * minutes_after
    pub = type("P", (), {"source": "cbs_nl"})()
    assert bool(p.Publisher.before_release(pub, "2026-12-10T02:00:00", end, rows, rule)) is refused


def blob_of(rows, tmp):
    f = os.path.join(tmp, "seed.parquet")
    pq.write_table(table(rows), f)
    with open(f, "rb") as fh:
        return fh.read()


def csv_of(rows):
    body = "series_id,obs_date,value\n" + "".join(
        f"{k},{d},{'' if v is None else v}\n" for k, d, v in sorted(rows, key=lambda r: (r[0], r[1])) if k is not None)
    return gzip.compress(body.encode(), mtime=0)


# (a, 2020) twice with other values: cbs_nl's key and date are not unique
BASE = [("a", D(2020, 1, 1), 1.0), ("a", D(2020, 7, 1), 2.0), ("a", D(2021, 1, 1), 3.5), ("b", D(2020, 1, 1), None)]
MORE = BASE + [("b", D(2021, 1, 1), 7.25), ("c", D(2021, 1, 1), 0.1)]


@pytest.fixture
def w(tmp_path, monkeypatch):
    class W:
        data, work, store = tmp_path / "data", tmp_path / "work", Store()
        source = "cbs_nl"

        def local(self, tid, rows, age=3600):
            (self.data / self.source).mkdir(parents=True, exist_ok=True)
            f = self.data / self.source / f"{tid}.parquet"
            pq.write_table(table(rows), f)
            os.utime(f, (time.time() - age,) * 2)
            return f

        def served(self, tid, rows, csv_rows=None, no_parquet=False):
            if not no_parquet:
                self.store.seed(self.pk(tid), blob_of(rows, str(tmp_path)))
            self.store.seed(self.ck(tid), csv_of(rows if csv_rows is None else csv_rows), enc="gzip")

        def pk(self, tid):
            return f"clean_full/{self.source}/{tid}.parquet"

        def ck(self, tid):
            return f"series/{self.source}%3A{tid}.csv"

        def catalogue(self, *tids):
            db = tmp_path / "catalog.db"
            db.unlink(missing_ok=True)
            con = sqlite3.connect(db)
            con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, start_date TEXT, end_date TEXT)")
            con.executemany("INSERT INTO series VALUES (?,?,'1900-01-01','1901-01-01')",
                            [(f"{self.source}:{t}", self.source) for t in tids])
            con.commit()
            con.close()
            monkeypatch.setenv("ECONDL_CATALOG", str(db))

        def run(self, *args):
            return p.main(["--source", self.source, "--data", str(self.data), "--work", str(self.work), "--max-gb", "1",
                           "--mem-gb", "1", *args], store=self.store)

        def last(self, tid):
            return [r for r in p.read_receipts(str(self.work / self.source / "receipts.jsonl")) if r["table"] == tid][-1]

        def csv_lines(self, tid):
            return gzip.decompress(self.store.o[self.ck(tid)]["b"]).decode().splitlines()
    monkeypatch.setattr(p.shutil, "disk_usage", lambda _p: type("U", (), {"free": 10 ** 12})())
    monkeypatch.setattr(p.time, "sleep", lambda _s: None)
    monkeypatch.setattr(p, "in_backup_window", lambda _now: False)
    monkeypatch.setattr(p, "QUIET_FILE", str(tmp_path / "QUIET_PYTHON"))
    monkeypatch.setattr(p, "hang_limit", lambda _s: None)
    monkeypatch.setattr(p, "LIMIT_MEASURED", {"cbs_nl": "a test", "gus_dbw": "a test"})
    for src in p.SOURCES:
        (tmp_path / "work" / src).mkdir(parents=True)
        (tmp_path / "work" / src / "never_publish.txt").write_text("")
    (tmp_path / "work" / "ENABLED").write_text("")
    yield W()
    writer_lock.release("publish_cbs_nl")
    writer_lock.release("publish_gus_dbw")


# ---------------------------------------------------------------- publishing

def test_the_dry_run_writes_nothing_and_says_what_it_would_do(w):
    w.local("T", MORE), w.served("T", BASE), w.catalogue("T")
    before = dict(w.store.o)
    assert w.run() == 0
    r = w.last("T")
    assert r["state"] == "WOULD_PUBLISH" and r["parquet"] and r["csv"]
    assert r["versus_parquet"]["new_rows_added"] == 2 and r["versus_parquet"]["keys_new"] == 1
    assert w.store.log == [] and w.store.o == before


def test_apply_replaces_both_objects_with_a_backup_and_a_receipt(w):
    f = w.local("T", MORE)
    w.served("T", BASE), w.catalogue("T")
    old_pq, old_csv = w.store.o[w.pk("T")]["b"], w.store.o[w.ck("T")]["b"]
    assert w.run("--apply") == 0
    r = w.last("T")
    assert r["state"] == "PUBLISHED"
    assert w.store.o[w.pk("T")]["b"] == f.read_bytes()
    assert w.store.o[w.ck("T")]["enc"] == "gzip" and w.store.o[w.ck("T")]["md"]["rows"] == "6"
    assert len(w.csv_lines("T")) == 7 and "c,2021-01-01,0.1" in w.csv_lines("T")
    assert w.store.o[r["backup"][w.pk("T")]]["b"] == old_pq and w.store.o[r["backup"][w.ck("T")]]["b"] == old_csv
    kinds = [k for k, _ in w.store.log]
    assert kinds == ["copy", "copy", "put", "put"], "both backups before the first write"
    dates = w.work / "cbs_nl" / "dates.tsv"
    assert dates.read_text() == "cbs_nl:T\t2020-01-01\t2021-01-01\n"
    dates.unlink()
    w.run("--quick")
    assert dates.read_text() == "cbs_nl:T\t2020-01-01\t2021-01-01\n", "a killed run: the next one makes the file again"
    w.store.log.clear()
    assert w.run("--apply") == 0 and w.store.log == [], "a second run has nothing to do"


def test_a_table_whose_parquet_was_never_sent_is_created(w):
    """The 105 tables: catalogued, a served CSV, no parquet."""
    w.local("T", BASE), w.served("T", BASE, no_parquet=True), w.catalogue("T")
    assert w.run("--apply") == 0
    assert w.store.log == [("put", w.pk("T"))], "the CSV already holds these rows, so it is not written"
    assert w.run("--apply") == 0 and len(w.store.log) == 1


def test_a_revised_value_with_equal_rows_and_dates_is_found_and_published(w):
    """A footer comparison (rows, last date) cannot see this one."""
    new = [BASE[0], BASE[1], ("a", D(2021, 1, 1), 99.0), BASE[3]]
    w.local("T", new), w.served("T", BASE), w.catalogue("T")
    assert w.run("--apply") == 0
    v = w.last("T")["versus_parquet"]
    assert (v["changed_values"], v["lost_rows"], v["new_rows_added"]) == (1, 0, 0)
    assert "a,2021-01-01,99.0" in w.csv_lines("T")


def test_a_csv_older_than_its_parquet_is_made_again(w):
    w.local("T", MORE), w.catalogue("T")
    w.served("T", MORE, csv_rows=BASE)
    w.store.seed(w.pk("T"), (w.data / "cbs_nl" / "T.parquet").read_bytes(), t=OLD + dt.timedelta(days=1))
    assert w.run("--apply") == 0
    assert [k for k in w.store.log if k[0] == "put"] == [("put", w.ck("T"))] and len(w.csv_lines("T")) == 7


# ---------------------------------------------------------------- refusals

@pytest.mark.parametrize("new,reason", [
    (MORE[1:], "lost_rows"),
    ([r for r in MORE if r[0] != "b"], "lost_rows"),
    ([("a", D(2020, 1, 1), None)] + MORE[1:], "more_empty"),
    ([("a", D(2020, 1, 1), math.nan)] + MORE[1:], "more_empty"),                      # NaN is an empty cell too
    (MORE + [(None, D(2021, 1, 1), 1.0)], "null_keys_or_dates"),
    (MORE + [("d", D(3004, 1, 1), 1.0)], "impossible_dates"),
    (MORE + [(f"e{i}", D(2021, 1, 1), None) for i in range(200)], "mostly_empty"),
])
def test_a_worse_table_is_refused_and_a_named_reason_allows_it(w, new, reason, tmp_path):
    w.local("T", new), w.served("T", BASE), w.catalogue("T")
    before = dict(w.store.o)
    assert w.run("--apply") == 1
    r = w.last("T")
    assert r["state"] == "REFUSED" and [x.split(":")[0] for x in r["why"]] == [reason], r["why"]
    assert w.store.o == before
    n = int(r["why"][0].split(": ")[1].replace(",", ""))
    f = tmp_path / "why.json"

    def allow(k):
        f.write_text(json.dumps({"cbs_nl": {"T": {"allow": {reason: k}, "why": "CBS withdrew these rows itself"}}}))
    if n > 1:
        allow(n - 1)
        assert w.run("--apply", "--reasons", str(f)) == 1, "a smaller number does not cover it"
    allow(n)
    assert w.run("--apply", "--reasons", str(f)) == 0 and w.last("T")["state"] == "PUBLISHED"


@pytest.mark.parametrize("new", [[], [("a", D(2020, 1, 1), None)] * 4, [("a", D(2020, 1, 1), math.nan)] * 4])
def test_a_table_of_empty_cells_is_never_published_whatever_the_reasons_say(w, new, tmp_path):
    w.local("T", new), w.catalogue("T", "U"), w.served("U", BASE)
    f = tmp_path / "why.json"
    f.write_text(json.dumps({"cbs_nl": {"T": {"allow": {"mostly_empty": 9999, "more_empty": 9999, "lost_rows": 9999},
                                              "why": "somebody allowed everything"}}}))
    assert w.run("--apply", "--reasons", str(f)) == 1
    assert w.last("T")["state"] == "REFUSED" and "EMPTY" in w.last("T")["why"][0] and w.store.log == []


OLD_X = [("a:T1", D(2018, 7, 31), 1.0), ("a:T1", D(2019, 7, 31), 2.0)]                    # '2016X000' "2016 - 2018" by the old rule
NEW_X = [("a:period_span=3y:T1", D(2016, 1, 1), 1.0), ("a:period_span=3y:T1", D(2017, 1, 1), 2.0)]


def by_rule(path, rule):
    """The same file, as a crawler of this date rule writes it."""
    t = pq.read_table(path)
    pq.write_table(t.replace_schema_metadata({"cbs_date_rule": rule}), path)
    os.utime(path, (time.time() - 3600,) * 2)


def test_made_up_dates_are_refused_whatever_the_reasons_say(w, tmp_path, monkeypatch):
    f = tmp_path / "list.json"
    f.write_text(json.dumps({"rule": "2026-12-23", "tables": {"T1": "X codes"}}))
    monkeypatch.setattr(p, "MADE_UP_LIST", str(f))
    why = tmp_path / "r.json"
    why.write_text(json.dumps({"cbs_nl": {"T1": {"allow": {x: 99 for x in p.REASONS}, "why": "a test of the refusal"}}}))
    w.catalogue("T1", "T2", "Z"), w.served("Z", BASE)                # one served object: an empty listing stops the run
    w.local("T1", OLD_X)
    w.local("T2", OLD_X)                      # the same dates in a table that is not listed: school years
    assert w.run("--apply", "--reasons", str(why)) == 1
    assert w.last("T1")["state"] == "REFUSED" and "MADE_UP_DATES: made before date rule 2026-12-23" in w.last("T1")["why"][0]
    assert w.last("T2")["state"] == "PUBLISHED"
    assert not [k for _op, k in w.store.log if "T1" in k]
    by_rule(w.local("T1", NEW_X), "2026-12-23")                      # the table after a new pull
    assert w.run("--apply", "--only", "T1") == 0 and w.last("T1")["state"] == "PUBLISHED"


def test_marked_rows_or_an_older_rule_do_not_clear_a_listed_table(w, tmp_path, monkeypatch):
    """A crawl that started by the old rule and ended by the new one holds rows of both."""
    f = tmp_path / "list.json"
    f.write_text(json.dumps({"rule": "2026-12-23", "tables": {"T1": "X codes"}}))
    monkeypatch.setattr(p, "MADE_UP_LIST", str(f))
    w.catalogue("T1", "Z"), w.served("Z", BASE)
    mixed = w.local("T1", OLD_X + NEW_X)
    assert w.run("--apply") == 1 and w.last("T1")["state"] == "REFUSED"
    by_rule(mixed, "2026-09-01")
    assert w.run("--apply") == 1 and w.last("T1")["state"] == "REFUSED"


@pytest.fixture
def listed(tmp_path, monkeypatch):
    f = tmp_path / "list.json"
    f.write_text(json.dumps({"rule": "2026-12-23", "tables": {"T1": "a test"}}))
    monkeypatch.setattr(p, "MADE_UP_LIST", str(f))


def test_a_repaired_table_needs_no_permission_when_every_value_is_still_there(w, listed):
    w.catalogue("T1")
    w.served("T1", [("a", D(2018, 7, 31), 1.0), ("T1:V", D(2009, 7, 31), 5.0), ("b:W", D(2009, 7, 31), 6.0)])
    by_rule(w.local("T1", [("a:period_span=3y", D(2016, 1, 1), 1.0), ("Startjaar=2008SJ00:period_undated=no-time-axis:V", None, 5.0),
                           ("b:Bouwjaar=2008:W", D(2020, 12, 31), 6.0), ("b:Bouwjaar=-1995:W", D(2020, 12, 31), 9.0)]),
            "2026-12-23")
    assert w.run("--apply") == 0
    r = w.last("T1")
    assert r["state"] == "PUBLISHED" and r["versus_parquet"]["lost_rows"] == 3 and \
        r["versus_parquet"]["re_dated"] == {"lost_rows": 0, "changed_values": 0}


def test_a_repaired_table_that_loses_a_row_is_refused(w, listed):
    w.catalogue("T1"), w.served("T1", OLD_X)
    by_rule(w.local("T1", NEW_X[:1]), "2026-12-23")
    assert w.run("--apply") == 1 and w.last("T1")["why"] == ["lost_rows: 1"]


def test_the_group_of_another_code_is_not_taken_out_of_the_key(w, listed):
    """BrugklastypeStartjaar=T001166 is an ordinary dimension: a value that moves to another group is a lost row."""
    w.catalogue("T1"), w.served("T1", [("BrugklastypeStartjaar=T001166:V", D(2009, 7, 31), 5.0)])
    by_rule(w.local("T1", [("BrugklastypeStartjaar=A043849:Startjaar=2008SJ00:V", D(2020, 12, 31), 5.0)]), "2026-12-23")
    assert w.run("--apply") == 1 and w.last("T1")["why"] == ["lost_rows: 1"]


def test_a_table_without_any_date_gives_empty_dates(w, listed, tmp_path):
    from tools import catalog_table_grain as c
    w.catalogue("T1"), w.served("T1", [("T1:V", D(2009, 7, 31), 5.0)])
    by_rule(w.local("T1", [("Startjaar=2008SJ00:period_undated=no-time-axis:V", None, 5.0)]), "2026-12-23")
    assert w.run("--apply") == 0
    f = w.work / "cbs_nl" / "dates.tsv"
    assert f.read_text() == "cbs_nl:T1\t\t\t2026-12-23\n"
    con = sqlite3.connect(tmp_path / "catalog.db")
    c.refresh_dates(con, {"cbs_nl"}, str(f), True)
    assert con.execute("SELECT start_date, end_date FROM series").fetchall() == [(None, None)]
    for bad in ("cbs_nl:T1\t\t2020-01-01\n", "cbs_nl:T1\t2020-01-01\t\n", "cbs_nl:T1\t\t\tx\ty\n"):
        f.write_text(bad)
        with pytest.raises(SystemExit):
            c.refresh_dates(con, {"cbs_nl"}, str(f), True)
    con.close()


def test_a_repaired_table_is_judged_like_any_other_once_the_new_dates_are_served(w, listed):
    """N3: a later shift of dates in a listed table must not pass unseen."""
    w.catalogue("T1"), w.served("T1", OLD_X)
    by_rule(w.local("T1", NEW_X), "2026-12-23")
    assert w.run("--apply") == 0 and "re_dated" in w.last("T1")["versus_csv"]
    assert w.store.o[w.ck("T1")]["md"][p.CSV_RULE_KEY] == "2026-12-23"
    shifted = [(k, d.replace(year=d.year + 1), v) for k, d, v in NEW_X]
    by_rule(w.local("T1", shifted), "2026-12-23")
    assert w.run("--apply") == 1
    r = w.last("T1")
    assert "re_dated" not in r["versus_parquet"] and "re_dated" not in r["versus_csv"] and r["why"][0].startswith("lost_rows")


def test_a_csv_that_was_not_replaced_yet_is_still_compared_without_the_period(w, listed):
    """A run killed between the two uploads: the parquet has the new dates, the CSV the old ones."""
    w.catalogue("T1")
    f = w.local("T1", NEW_X)
    by_rule(f, "2026-12-23")
    w.store.seed(w.ck("T1"), csv_of(OLD_X), enc="gzip")
    w.store.seed(w.pk("T1"), f.read_bytes(), t=OLD + dt.timedelta(days=1))
    assert w.run("--apply") == 0 and w.last("T1")["state"] == "PUBLISHED"


YTD = "a:period_span=year-to-date:T"


def running(year, value, month=7):
    return [("a:T", D(y, 12, 31), float(y)) for y in range(2020, year)] + [(YTD, D(year, month, 28), value)]


def test_the_running_year_changes_every_month_and_ends(w):
    w.catalogue("T"), w.served("T", running(2022, 7.0))
    w.local("T", running(2022, 7.5))                                 # CBS revised the same months
    assert w.run("--apply") == 0
    assert w.last("T")["versus_parquet"]["year_to_date"] == {"lost_rows": 0, "ended": 0, "changed_values": 1}
    w.local("T", running(2022, 8.0, month=8))
    assert w.run("--apply") == 0
    assert w.last("T")["versus_parquet"]["year_to_date"] == {"lost_rows": 1, "ended": 1, "changed_values": 0}
    w.local("T", running(2023, 1.0))                                 # 2022 is whole now, and 2023 began
    assert w.run("--apply") == 0 and w.last("T")["versus_parquet"]["year_to_date"]["lost_rows"] == 1


def test_a_running_year_that_disappears_without_its_year_is_a_loss(w):
    w.catalogue("T"), w.served("T", running(2022, 7.0))
    w.local("T", running(2022, 7.0)[:-1])
    assert w.run("--apply") == 1 and w.last("T")["why"] == ["lost_rows: 1"]
    w.local("T", running(2022, 7.0)[:-1] + [("b:T", D(2022, 12, 31), 1.0)])
    assert w.run("--apply") == 1 and w.last("T")["why"] == ["lost_rows: 1"], "a row of another series does not replace it"


def test_a_csv_that_was_already_equal_is_known_by_its_receipt(listed, tmp_path):
    """Nothing was written, so its metadata say nothing, and after T0 there is no parquet to ask."""
    store = Store()
    pub = p.Publisher(type("A", (), {"source": "cbs_nl"})(), store, str(tmp_path), str(tmp_path), {}, "s", True)
    store.seed(pub.csv_key("T1"), csv_of(NEW_X), enc="gzip")
    obj = store.list_meta("series/")[pub.csv_key("T1")]
    assert pub.csv_rule("T1", obj, None, "2026-12-23") == ""
    pub.proved = {"T1": {"csv_etag": obj["etag"], "facts": {"date_rule": "2026-12-23"}}}
    assert pub.csv_rule("T1", obj, None, "2026-12-23") == "2026-12-23"
    pub.proved["T1"]["csv_etag"] = "another object"
    assert pub.csv_rule("T1", obj, None, "2026-12-23") == ""


def test_the_dates_of_a_repaired_table_reach_the_catalogue_although_it_is_named_as_a_defect(tmp_path, monkeypatch):
    from tools import catalog_table_grain as c
    (tmp_path / "defects.txt").write_text("# why\ncbs_nl:T1\ta reason\ncbs_nl:T2\tanother defect\n")
    (tmp_path / "made.json").write_text(json.dumps({"rule": "2026-12-23b", "tables": {"T1": "x"}}))
    monkeypatch.setattr(c, "DEFECTS", str(tmp_path / "defects.txt"))
    monkeypatch.setattr(c, "MADE_UP", str(tmp_path / "made.json"))
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, start_date TEXT, end_date TEXT)")
    con.executemany("INSERT INTO series VALUES (?, '1900-01-01', '1901-01-01')", [("cbs_nl:T1",), ("cbs_nl:T2",)])
    f = tmp_path / "dates.tsv"

    def dates(rule):
        f.write_text("".join(f"cbs_nl:{t}\t2001-01-01\t2002-01-01{rule}\n" for t in ("T1", "T2")))
        c.refresh_dates(con, {"cbs_nl"}, str(f), True)
        return [r[0] for r in con.execute("SELECT start_date FROM series ORDER BY series_id")]
    assert dates("") == ["1900-01-01"] * 2
    assert dates("\t2026-12-23") == ["1900-01-01"] * 2, "the rule before the repair"
    assert dates("\t2026-12-23b") == ["2001-01-01", "1900-01-01"], "the other defect is not a matter of the date rule"


def test_every_defect_of_cbs_nl_is_one_that_the_date_rule_repairs():
    from tools import catalog_table_grain as c
    from jobs import ingest_cbs_nl as m
    named = {s for s in c.named_defects() if s.startswith("cbs_nl:")}
    assert named and {s for s in named if not c.is_repaired(s, m.DATE_RULE)} == set()
    assert not c.is_repaired(sorted(named)[0], "") and p.load_made_up()["rule"] <= m.DATE_RULE


# ---------------------------------------------------------------- the older table, and too many changes

def test_a_served_object_that_is_newer_than_the_local_file_is_not_replaced(w):
    revised = [BASE[0], BASE[1], ("a", D(2021, 1, 1), 99.0), BASE[3]]
    w.served("T", BASE), w.catalogue("T")
    w.local("T", revised, age=(dt.datetime.now(dt.timezone.utc) - OLD).total_seconds() + 86400)
    assert w.run("--apply") == 1 and w.last("T")["why"] == ["served_is_newer: 1"] and w.store.log == []


def test_CONTROL_our_own_last_upload_may_be_newer_than_the_next_local_file(w, monkeypatch):
    w.local("T", MORE), w.served("T", BASE), w.catalogue("T")
    assert w.run("--apply") == 0
    for k in (w.pk("T"), w.ck("T")):
        w.store.o[k]["t"] = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1)
    w.local("T", MORE + [("d", D(2022, 1, 1), 1.0)])
    assert w.run("--apply") == 0 and len(w.csv_lines("T")) == 8


@pytest.mark.parametrize("changed,rc", [(150, 0), (250, 1)])
def test_too_large_a_share_of_changed_values_waits_for_a_person(w, changed, rc, tmp_path):
    old = [(f"k{i}", D(2020, 1, 1), float(i)) for i in range(1000)]
    w.served("T", old), w.catalogue("T")
    w.local("T", [(k, d, v + 0.5 if i < changed else v) for i, (k, d, v) in enumerate(old)])
    assert w.run("--apply") == rc
    if rc:
        assert w.last("T")["why"] == ["changed_values: 250"]
        f = tmp_path / "why.json"
        f.write_text(json.dumps({"cbs_nl": {"T": {"allow": {"changed_values": 250}, "why": "CBS moved the base year"}}}))
        assert w.run("--apply", "--reasons", str(f)) == 0


@pytest.mark.parametrize("rows,changed,rc", [(90, 45, 0), (90, 46, 1), (90, 90, 1), (300, 100, 0), (300, 101, 1), (4, 1, 0)])
def test_a_small_table_has_a_limit_too(w, rows, changed, rc):
    old = [(f"k{i:04}", D(2020, 1, 1), float(i)) for i in range(rows)]
    w.served("T", old), w.catalogue("T")
    w.local("T", [(k, d, v + 0.5 if i < changed else v) for i, (k, d, v) in enumerate(old)])
    assert w.run("--apply") == rc


def test_nothing_is_uploaded_before_the_limit_is_measured_and_the_list_of_a_person_exists(w, monkeypatch):
    w.local("T", MORE), w.served("T", BASE), w.catalogue("T")
    monkeypatch.setattr(p, "LIMIT_MEASURED", {"gus_dbw": "a test"})          # the line of another source does not count
    with pytest.raises(SystemExit, match="not measured"):
        w.run("--apply")
    assert w.run() == 0, "a dry run is how it is measured"
    monkeypatch.setattr(p, "LIMIT_MEASURED", {"cbs_nl": "a test", "gus_dbw": "a test"})
    (w.work / "cbs_nl" / "never_publish.txt").unlink()
    with pytest.raises(SystemExit, match="never_publish"):
        w.run("--apply")
    assert w.store.log == []


@pytest.mark.parametrize("source", ["cbs_nl", "gus_dbw"])
def test_an_upload_by_hand_needs_the_ENABLED_file_too_and_a_rollback_does_not(w, source):
    if source == "cbs_nl":
        w.local("T", MORE), w.served("T", BASE), w.catalogue("T")
        old = w.store.o[w.pk("T")]["b"]
        assert w.run("--apply") == 0 and w.last("T")["state"] == "PUBLISHED"
        w.store.log.clear()
    w.source = source
    (w.work / "ENABLED").unlink()
    with pytest.raises(SystemExit, match="no ENABLED file"):
        w.run("--apply")
    assert w.store.log == []
    if source == "cbs_nl":
        assert w.run() == 0, "a dry run needs no file"
        assert w.run("--rollback", "T", "--apply") == 0 and w.store.o[w.pk("T")]["b"] == old


def test_the_shipped_limit_is_the_measured_one():
    """A change of a limit needs a new dry run: LIMIT_MEASURED names it, and this test changes in the same commit. gus_dbw
    was not measured, so it is not uploaded."""
    assert list(p.LIMIT_MEASURED) == ["cbs_nl"]
    assert p.LIMIT_MEASURED["cbs_nl"].startswith("dry run of 2026-12-24")
    assert (p.MAX_CHANGED, p.MIN_CHANGED, p.SMALL_SHARE) == (0.20, 100, 0.50)


def test_the_receipt_holds_the_publishers_stamp(w):
    f = w.local("T", MORE)
    w.served("T", BASE), w.catalogue("T")
    (f.parent / "_modified.json").write_text('{"T": "2026-12-01T02:00:00"}')
    w.run("--apply")
    assert w.last("T")["publisher_stamp"] == "2026-12-01T02:00:00"


def test_temporary_files_of_the_csv_step_stay_in_the_work_folder(w, monkeypatch):
    import tempfile
    from core import derive_csv
    seen, real = [], derive_csv._series_csv_bytes
    monkeypatch.setattr(derive_csv, "_series_csv_bytes", lambda sid: (seen.append(tempfile.gettempdir()), real(sid))[1])
    before = tempfile.tempdir
    w.local("T", MORE), w.served("T", BASE), w.catalogue("T")
    assert w.run("--apply") == 0 and seen and seen[0].startswith(str(w.work)) and tempfile.tempdir == before


def test_a_period_without_a_date_is_published_only_with_its_mark(w):
    w.catalogue("U1", "U2", "Z"), w.served("Z", BASE)
    w.local("U1", BASE + [("a:period_undated=2000X011:T1", None, 5.0)])
    w.local("U2", BASE + [("a", None, 5.0)])
    assert w.run("--apply") == 1
    assert w.last("U1")["state"] == "PUBLISHED" and "a:period_undated=2000X011:T1,,5.0" in w.csv_lines("U1")
    assert w.last("U2")["state"] == "REFUSED" and w.last("U2")["why"][0].startswith("null_keys_or_dates: 1")


def test_the_shipped_list_is_whole_and_an_empty_one_stops_the_run(tmp_path):
    t = p.load_made_up()["tables"]
    assert {"07223ENG", "81560NED", "82967NED", "80006eng", "84553NED", "82926NED", "37436",
            "85005NED", "71206ned", "37763", "80029ned", "82291NED", "86398ENG", "85071NED", "37450", "85011NED", "82810NED", "82811NED", "81976NED", "80066ned", "80066eng", "60046ned",
            "60046eng", "37117", "80004ned", "70895ned", "70895ENG"} <= set(t)
    f = tmp_path / "e.json"
    f.write_text('{"tables": {}}')
    with pytest.raises(SystemExit):
        p.load_made_up(str(f))


def test_rows_that_only_the_served_csv_holds_are_a_loss_too(w):
    """The CSV can be newer than the served parquet (the September derives)."""
    w.local("T", MORE), w.served("T", BASE, csv_rows=MORE + [("z", D(2022, 1, 1), 5.0)]), w.catalogue("T")
    assert w.run("--apply") == 1
    r = w.last("T")
    assert r["versus_parquet"]["lost_rows"] == 0 and r["versus_csv"]["lost_rows"] == 1 and r["state"] == "REFUSED"


def test_a_reason_needs_a_sentence_and_a_known_name(tmp_path):
    f = tmp_path / "r.json"
    for bad in ({"allow": {"lost_rows": 5}}, {"allow": {"anything": 5}, "why": "a long enough sentence"},
                {"allow": {"lost_rows": True}, "why": "a long enough sentence"}, {"why": "a long enough sentence"}):
        f.write_text(json.dumps({"cbs_nl": {"T": bad}}))
        with pytest.raises(SystemExit):
            p.load_reasons(str(f), "cbs_nl")
    f.write_text(json.dumps({"cbs_nl": {"T": {"allow": {"lost_rows": 5}, "why": "a long enough sentence"}}}))
    assert p.load_reasons(str(f), "cbs_nl") == {"T": {"lost_rows": 5}}


# ---------------------------------------------------------------- finished tables only

@pytest.mark.parametrize("beside,ok", [
    ("T.repull.json", False), ("T.ckpt.json", False), ("T.parquet.tmp", False),
    ("T.part0.parquet", True),                      # an orphan of an old run, no marker and no checkpoint (R636)
    ("T2.ckpt.json", True), ("_modified.json", True)])
def test_a_table_in_flight_is_held(w, beside, ok):
    f = w.local("T", MORE)
    (f.parent / beside).write_bytes(b"{}")
    good, held = p.inventory(str(f.parent), "cbs_nl")
    assert (list(good), [t for t, _ in held]) == ((["T"], []) if ok else ([], ["T"]))


def test_part_files_and_fresh_files_are_not_tables(w):
    f = w.local("T", MORE)
    w.local("T.part12", MORE), w.local("NEW", MORE, age=5)
    (f.parent / "parts").mkdir()
    good, held = p.inventory(str(f.parent), "cbs_nl")
    assert list(good) == ["T"] and [t for t, _ in held] == ["NEW"]


def test_gus_dbw_candidates_hold_their_area(w):
    w.source = "gus_dbw"
    f = w.local("area_16", MORE)
    w.local("area_2", MORE), w.local("other", MORE)
    (f.parent / "area_2.parquet.cand").write_bytes(b"")
    good, held = p.inventory(str(f.parent), "gus_dbw")
    assert list(good) == ["area_16"] and [t for t, _ in held] == ["area_2", "other"]


def test_gus_dbw_publish_clears_the_crawlers_owed_record(w):
    from jobs import gus_dbw_refresh as g
    w.source = "gus_dbw"
    f = w.local("area_16", MORE)
    w.served("area_16", BASE), w.catalogue("area_16")
    g.note_publish_owed(str(f.parent), 16, str(f), {}, {})
    assert list(g.owed_areas(str(f.parent))[0]) == ["16"]
    assert w.run() == 0 and list(g.owed_areas(str(f.parent))[0]) == ["16"], "a dry run pays nothing"
    assert w.run("--apply") == 0 and g.owed_areas(str(f.parent)) == ({}, 0)


def test_a_file_replaced_during_the_copy_is_held(w, monkeypatch):
    f = w.local("T", MORE)
    w.served("T", BASE), w.catalogue("T")
    real = p.shutil.copyfile

    def copy(a, b):
        real(a, b)
        os.utime(f, (1, 1))
    monkeypatch.setattr(p.shutil, "copyfile", copy)
    w.run("--apply")
    assert w.last("T")["state"] == "HELD" and w.store.log == []


def test_an_uncatalogued_table_is_reported_and_needs_its_name(w):
    w.local("T", MORE), w.local("N", MORE), w.served("T", BASE), w.catalogue("T")
    assert w.run("--apply") == 0 and w.pk("N") not in w.store.o
    plan = json.loads(sorted((w.work / "cbs_nl").glob("plan_*.json"))[-1].read_text())
    assert plan["not_catalogued"] == ["N"]
    assert w.run("--apply", "--only", "N") == 1 and w.pk("N") not in w.store.o
    with pytest.raises(SystemExit):
        w.run("--apply", "--new-tables")
    assert w.run("--apply", "--only", "N", "--new-tables") == 0 and w.pk("N") in w.store.o and w.ck("N") in w.store.o


# ---------------------------------------------------------------- races, crashes, resume

def test_another_writer_between_the_compare_and_the_put_wins(w, monkeypatch):
    w.local("T", MORE), w.served("T", BASE), w.catalogue("T")
    real = w.store.put_file_if

    def put(key, *a, **k):
        w.store.seed(w.pk("T"), b"another writer")
        return real(key, *a, **k)
    w.store.put_file_if = put
    assert w.run("--apply") == 1
    assert w.last("T")["state"] == "FAILED" and w.store.o[w.pk("T")]["b"] == b"another writer"


@pytest.mark.parametrize("mode", ["before", "after"])
@pytest.mark.parametrize("which", ["pk", "ck"])
def test_a_lost_answer_is_settled_by_asking_the_store(w, mode, which):
    w.local("T", MORE), w.served("T", BASE), w.catalogue("T")
    w.store.fail[getattr(w, which)("T")] = mode
    assert w.run("--apply") == 0 and w.last("T")["state"] == "PUBLISHED" and len(w.csv_lines("T")) == 7


@pytest.mark.parametrize("step", ["backup", "pk", "ck", "readback"])
def test_a_run_killed_at_any_step_is_completed_by_the_next(w, step, monkeypatch):
    class Killed(BaseException):
        pass
    w.local("T", MORE), w.served("T", BASE), w.catalogue("T")
    old_csv, old_pq = w.store.o[w.ck("T")]["b"], w.store.o[w.pk("T")]["b"]
    put, down, copy = w.store.put_file_if, w.store.download, w.store.copy_if

    def kput(key, *a, **k):
        r = put(key, *a, **k)
        if step in ("pk", "ck") and key == getattr(w, step)("T"):
            raise Killed
        return r

    def kdown(key, dst, if_match=None):
        if step == "readback" and if_match is None:
            raise Killed
        return down(key, dst, if_match)

    def kcopy(*a):
        copy(*a)
        if step == "backup":
            raise Killed
    w.store.put_file_if, w.store.download, w.store.copy_if = kput, kdown, kcopy
    with pytest.raises(Killed):
        w.run("--apply")
    w.store.put_file_if, w.store.download, w.store.copy_if = put, down, copy
    monkeypatch.setattr(p, "now_utc", lambda: dt.datetime(2030, 1, 1, tzinfo=dt.timezone.utc))      # a later stamp
    assert w.run("--apply") == 0
    assert w.store.o[w.pk("T")]["b"] == (w.data / "cbs_nl" / "T.parquet").read_bytes() and len(w.csv_lines("T")) == 7
    assert any(v["b"] == old_csv for k, v in w.store.o.items() if k.startswith("_backup/")), "the first version is kept"
    assert w.last("T")["state"] in ("PUBLISHED", "CURRENT"), "the completed table has its proof"
    assert w.run("--rollback", "T", "--apply") == 0
    assert w.store.o[w.ck("T")]["b"] == old_csv and w.store.o[w.pk("T")]["b"] == old_pq, "both objects go back"


def test_a_torn_receipt_line_is_skipped(w):
    w.local("T", MORE), w.served("T", BASE), w.catalogue("T")
    assert w.run("--apply") == 0
    with open(w.work / "cbs_nl" / "receipts.jsonl", "a", encoding="utf-8") as f:
        f.write('{"table": "T", "sta')
    w.store.log.clear()
    assert w.run("--apply") == 0 and w.store.log == []


def test_rollback_restores_both_and_leaves_a_later_write_alone(w):
    w.local("T", MORE), w.served("T", BASE), w.catalogue("T")
    old = {k: v["b"] for k, v in w.store.o.items()}
    w.run("--apply")
    ours = w.store.o[w.ck("T")]["b"]
    assert w.run("--rollback", "T") == 0 and w.store.o[w.ck("T")]["b"] == ours, "a dry run restores nothing"
    assert w.run("--rollback", "T", "--apply") == 0
    assert {k: w.store.o[k]["b"] for k in old} == old and w.store.o[w.ck("T")]["enc"] == "gzip"
    assert w.run("--apply") == 0 and w.store.o[w.ck("T")]["b"] != ours, "a rolled-back table waits until it is named"
    assert w.run("--apply", "--only", "T") == 0 and w.store.o[w.ck("T")]["b"] == ours
    w.store.seed(w.pk("T"), b"later")
    w.run("--rollback", "T", "--apply")
    assert w.store.o[w.pk("T")]["b"] == b"later"


# ---------------------------------------------------------------- the round of the desktop pass

@pytest.fixture
def rnd(w, tmp_path, monkeypatch):
    """w with a finished crawl round, the ENABLED file, titles and a catalogue that the real catalogue step can write."""
    from core import catalog_path
    from tools import catalog_table_grain as g

    def crawl_ended(utc, **titles):
        (w.data / "cbs_nl").mkdir(parents=True, exist_ok=True)
        (w.data / "cbs_nl" / "_round.json").write_text(json.dumps({"ended_utc": utc}))
        (w.data / "cbs_nl" / "_titles.json").write_text(json.dumps(titles))

    def catalogue(*tids):
        db = tmp_path / "catalog.db"
        con = sqlite3.connect(db)
        con.executescript(
            "CREATE TABLE license (license_id TEXT); INSERT INTO license VALUES ('cc-by-4.0');"
            "CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id, title, frequency, unit, geography, category, "
            "license_id, start_date, end_date, last_updated, metadata);"
            "CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title, geography);")
        con.executemany("INSERT INTO series (series_id, source_id, title) VALUES (?, 'cbs_nl', 'x')", [(f"cbs_nl:{t}",) for t in tids])
        con.commit()
        con.close()
        monkeypatch.setenv("ECONDL_CATALOG", str(db))

    def rows():
        con = sqlite3.connect(tmp_path / "catalog.db")
        try:
            return {r[0]: r[1:] for r in con.execute("SELECT series_id, title, start_date, end_date FROM series")}
        finally:
            con.close()
    w.crawl_ended, w.catalogue, w.rows = crawl_ended, catalogue, rows
    w.status = lambda: json.loads((w.work / "cbs_nl" / "status.json").read_text())
    w.round = lambda *a: w.run("--round", "--apply", *a)
    (w.work / "ENABLED").write_text("")
    # the writers do not follow $ECONDL_CATALOG: they open core/catalog_path's own path, which conftest makes an absent file
    monkeypatch.setattr(catalog_path, "CHECKOUT_PATH", str(tmp_path / "catalog.db"))
    monkeypatch.setattr(g, "STORE", str(w.data))
    monkeypatch.setattr(g, "_served_tables", lambda s: {
        k[len("series/cbs_nl%3A"):-4] for k in w.store.o if k.startswith("series/cbs_nl%3A")})
    return w


def test_a_round_publishes_and_lists_a_new_table_without_a_hand(rnd):
    rnd.catalogue("T")
    rnd.local("T", BASE), rnd.served("T", BASE)
    rnd.local("NEW1", MORE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00", NEW1="A new table of CBS")
    assert rnd.round() == 0
    assert rnd.pk("NEW1") in rnd.store.o and rnd.ck("NEW1") in rnd.store.o
    assert rnd.rows()["cbs_nl:NEW1"] == ("A new table of CBS", "2020-01-01", "2021-01-01")
    s = rnd.status()
    assert s["new"] == {"published": 1, "refused": {}, "waiting": 0} and s["round_done"] == "2026-12-23T10:00:00+00:00"
    assert (rnd.work / "cbs_nl" / "catalogue_owed.txt").read_text().split() == ["cbs_nl:NEW1"]
    assert s["catalogue_owed"] == 1 and s["not_in_search"] == ["cbs_nl:NEW1"], "the public search is not written; it is said"
    rnd.crawl_ended("2026-12-24T10:00:00+00:00", NEW1="A new table of CBS")
    assert rnd.round() == 0 and rnd.status()["not_in_search"] == ["cbs_nl:NEW1"], "said until somebody sends the row"
    (rnd.work / "cbs_nl" / "catalogue_owed.txt").write_text("")
    rnd.crawl_ended("2026-12-25T10:00:00+00:00", NEW1="A new table of CBS")
    assert rnd.round() == 0 and rnd.status()["not_in_search"] == []


def test_a_new_table_that_is_bad_or_without_a_title_is_not_public(rnd):
    rnd.catalogue("T")
    rnd.local("T", BASE), rnd.served("T", BASE)
    rnd.local("EMPTY", [("a", D(2020, 1, 1), None)] * 3), rnd.local("NAMELESS", MORE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00", EMPTY="An empty table")
    assert rnd.round() == 0, "a refusal waits for a person; it is no error of the run"
    s = rnd.status()
    assert s["new"]["published"] == 0 and s["new"]["waiting"] == 1 and list(s["new"]["refused"]) == ["EMPTY"]
    assert set(rnd.rows()) == {"cbs_nl:T"} and not [k for k in rnd.store.o if "EMPTY" in k or "NAMELESS" in k]


def test_tables_without_any_served_file_go_first(rnd):
    rnd.catalogue("A", "B")
    rnd.local("A", MORE), rnd.served("A", BASE)
    many = [(f"{k}{i}", d, v) for i in range(50) for k, d, v in MORE]
    rnd.local("B", many), rnd.served("B", many, no_parquet=True)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00")
    assert rnd.round("--max-tables", "1") == 3
    assert rnd.last("B")["state"] == "PUBLISHED" and "round_done" not in rnd.status()


def test_a_round_is_refused_when_it_reads_one_catalogue_and_would_write_another(rnd, monkeypatch, tmp_path):
    """Else the files are sent, the rows go into another catalogue (or nowhere), and no id is recorded."""
    from core import catalog_path
    from tools import catalog_table_grain as g
    rnd.catalogue("T")
    rnd.local("T", MORE), rnd.served("T", BASE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00")
    for obj, name, what in ((catalog_path, "CHECKOUT_PATH", "catalogue"), (g, "STORE", "store")):
        with monkeypatch.context() as mp:
            mp.setattr(obj, name, str(tmp_path / "other"))
            with pytest.raises(SystemExit, match=f"reads the {what}"):
                rnd.round()
        assert f"reads the {what}" in rnd.status()["off"], "the mail shows the reason"
    assert rnd.store.log == []
    assert rnd.round() == 0 and rnd.store.log and rnd.status()["off"] == ""


class KilledInTheStep(BaseException):
    pass


@pytest.mark.parametrize("fault", [ValueError, KilledInTheStep])
def test_no_id_is_lost_when_the_step_ends_before_its_record_is_written(rnd, monkeypatch, fault):
    """The rows are in the catalogue, and catalogue_owed.txt does not have them yet."""
    rnd.catalogue("T")
    rnd.local("T", MORE), rnd.served("T", BASE), rnd.local("NEW1", MORE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00", NEW1="A title")
    real, reads, owed = p.catalogue_rows, [], rnd.work / "cbs_nl" / "catalogue_owed.txt"

    def second_fails(source):
        reads.append(source)
        if len(reads) == 2:
            raise fault("planted")
        return real(source)
    monkeypatch.setattr(p, "catalogue_rows", second_fails)
    if fault is ValueError:
        assert rnd.round() == 1 and "ValueError" in rnd.status()["steps_failed"][0]
    else:
        with pytest.raises(KilledInTheStep):
            rnd.round()
    assert "cbs_nl:NEW1" in rnd.rows() and rnd.rows()["cbs_nl:T"][1:] == ("2020-01-01", "2021-01-01") and not owed.exists()
    n = len(rnd.store.log)
    assert rnd.round() == 0 and len(rnd.store.log) == n, "nothing is sent again"
    assert owed.read_text().split() == ["cbs_nl:NEW1", "cbs_nl:T"] and rnd.status()["not_in_search"] == ["cbs_nl:NEW1"]
    assert not (rnd.work / "cbs_nl" / ("dates.tsv" + p.BEFORE)).exists()


def test_a_catalogue_step_that_fails_half_way_is_said_recorded_and_done_again(rnd, monkeypatch, capsys):
    from tools import catalog_table_grain as g
    rnd.catalogue("T")
    rnd.local("T", MORE), rnd.served("T", BASE), rnd.local("NEW1", MORE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00", NEW1="A title")
    real, owed = g.refresh_dates, rnd.work / "cbs_nl" / "catalogue_owed.txt"

    def planted(*_a):
        raise ValueError("https://a.host/?key=hidden")
    monkeypatch.setattr(g, "refresh_dates", planted)
    assert rnd.round() == 1
    s, said = rnd.status(), capsys.readouterr().out
    assert s["steps_failed"][0].startswith("catalogue: ValueError at test_publish_local_crawl.py:") and "round_done" not in s
    assert "the catalogue step FAILED: ValueError at " in said and "hidden" not in said + json.dumps(s)
    assert owed.read_text().split() == ["cbs_nl:NEW1"] == s["not_in_search"], "the row was written, so it is recorded"
    assert rnd.rows()["cbs_nl:T"][1:] == (None, None)
    monkeypatch.setattr(g, "refresh_dates", real)
    n = len(rnd.store.log)
    assert rnd.round() == 0 and len(rnd.store.log) == n, "nothing is sent again"
    assert rnd.rows()["cbs_nl:T"][1:] == ("2020-01-01", "2021-01-01") and rnd.status()["steps_failed"] == []
    assert owed.read_text().split() == ["cbs_nl:NEW1", "cbs_nl:T"] and rnd.status()["not_in_search"] == ["cbs_nl:NEW1"]


def test_the_writer_map_describes_the_record_of_this_tool():
    """C7 of the catalogue reconcile reads catalogue_owed.txt as one id per line."""
    from tools.selfhost import reconcile_catalogue as rc
    rows = {r["writer"]: r for r in rc.read_tsv(os.path.join(rc.LISTS_DIR, "writers.tsv"), ("writer", "parser", "grain", "evidence"))}
    r = rows["tools/publish_local_crawl.py"]
    assert (r["parser"], r["grain"]) == ("ids_file", "ids") and "catalogue_owed.txt" in r["receipt_pattern"]


def test_two_runs_in_one_second_have_two_backups(w, monkeypatch):
    t0 = dt.datetime(2026, 12, 23, 23, 14, 31, tzinfo=dt.timezone.utc)
    ticks = iter(range(100_000))
    monkeypatch.setattr(p, "now_utc", lambda: t0 + dt.timedelta(microseconds=next(ticks)))
    w.catalogue("T"), w.served("T", BASE)
    for rows in (MORE, MORE + [("d", D(2022, 1, 1), 1.0)]):
        w.local("T", rows)
        assert w.run("--apply") == 0
    saved = {r["backup"][w.pk("T")] for r in p.read_receipts(str(w.work / "cbs_nl" / "receipts.jsonl")) if r["state"] == "PUBLISHED"}
    assert len(saved) == 2 and all(k in w.store.o for k in saved)


def test_a_round_is_done_once_and_a_failure_is_tried_again(rnd, monkeypatch):
    rnd.catalogue("T")
    rnd.local("T", MORE), rnd.served("T", BASE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00")
    real = rnd.store.put_file_if

    def down(*_a, **_k):                                              # not once: put() tries four times
        raise ConnectionError("x")
    monkeypatch.setattr(rnd.store, "put_file_if", down)
    assert rnd.round() == 1 and "round_done" not in rnd.status() and rnd.status()["half_done"] == ["T"]
    monkeypatch.setattr(rnd.store, "put_file_if", real)
    assert rnd.round() == 0 and rnd.last("T")["state"] == "PUBLISHED" and rnd.status()["half_done"] == []
    rnd.local("T", MORE + [("d", D(2022, 1, 1), 1.0)])
    n = len(rnd.store.log)
    assert rnd.round() == 0 and len(rnd.store.log) == n, "no crawl round ended since"
    rnd.crawl_ended("2026-12-24T10:00:00+00:00")
    assert rnd.round() == 0 and len(rnd.store.log) > n


def test_a_refusal_is_remembered_until_something_changes(rnd, monkeypatch):
    rnd.catalogue("T")
    rnd.local("T", BASE[1:]), rnd.served("T", BASE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00")
    assert rnd.round() == 0 and list(rnd.status()["refused"]) == ["T"]
    calls, real = [], rnd.store.download
    monkeypatch.setattr(rnd.store, "download", lambda *a, **k: (calls.append(a), real(*a, **k))[1])
    rnd.crawl_ended("2026-12-24T10:00:00+00:00")
    assert rnd.round() == 0 and calls == [] and list(rnd.status()["refused"]) == ["T"], "still reported, not compared again"
    (rnd.work / "cbs_nl" / "reasons.json").write_text(json.dumps(
        {"cbs_nl": {"T": {"allow": {"lost_rows": 1}, "why": "CBS withdrew this row itself"}}}))
    rnd.crawl_ended("2026-12-25T10:00:00+00:00")
    assert rnd.round() == 0 and calls and rnd.last("T")["state"] == "PUBLISHED" and rnd.status()["refused"] == {}


def test_a_round_does_nothing_without_the_ENABLED_file(rnd):
    rnd.catalogue("T")
    rnd.local("T", MORE), rnd.served("T", BASE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00")
    (rnd.work / "ENABLED").unlink()
    assert rnd.round() == 0 and rnd.store.log == [] and rnd.status()["off"] == "no ENABLED file"


def test_a_forbidden_table_is_never_uploaded_and_never_listed(rnd):
    rnd.catalogue("T")
    rnd.local("T", BASE), rnd.served("T", BASE)
    rnd.local("BAD", MORE), rnd.local("NEW1", MORE)
    rnd.store.seed(rnd.ck("BAD"), csv_of(BASE), enc="gzip")           # a file of it is still served
    (rnd.work / "cbs_nl" / "never_publish.txt").write_text("# by the owner\nBAD the owner forbade it\n")
    rnd.crawl_ended("2026-12-23T10:00:00+00:00", BAD="A title", NEW1="A title")
    assert rnd.round() == 0 and set(rnd.rows()) == {"cbs_nl:T", "cbs_nl:NEW1"} and rnd.pk("BAD") not in rnd.store.o
    assert rnd.status()["never"] == 1 and rnd.status()["new"] == {"published": 1, "refused": {}, "waiting": 0}
    assert rnd.run("--apply", "--only", "BAD", "--new-tables") == 1 and rnd.pk("BAD") not in rnd.store.o
    (rnd.work / "cbs_nl" / "never_publish.txt").write_text("BAD\n")
    with pytest.raises(SystemExit, match="line 1"):
        rnd.round()


def test_a_table_that_somebody_took_out_of_the_catalogue_is_not_new(rnd, tmp_path):
    rnd.catalogue("T", "OUT")
    rnd.local("T", BASE), rnd.served("T", BASE), rnd.local("OUT", BASE), rnd.served("OUT", BASE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00", OUT="A title")
    assert rnd.round() == 0
    con = sqlite3.connect(tmp_path / "catalog.db")
    con.execute("DELETE FROM series WHERE series_id='cbs_nl:OUT'")
    con.commit(), con.close()
    rnd.local("OUT", MORE), rnd.local("T", MORE)
    rnd.crawl_ended("2026-12-24T10:00:00+00:00", OUT="A title")
    n = len([x for x in rnd.store.log if "OUT" in x[1]])
    assert rnd.round() == 0 and len([x for x in rnd.store.log if "OUT" in x[1]]) == n
    assert set(rnd.rows()) == {"cbs_nl:T"} and "taken out" in rnd.status()["refused"]["OUT"]


def test_a_round_deletes_nothing_and_says_how_large_the_backups_are(rnd, monkeypatch):
    rnd.catalogue("T")
    rnd.local("T", MORE), rnd.served("T", BASE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00")
    assert rnd.round() == 0
    held = {k: v for k, v in rnd.store.o.items() if k.startswith("_backup/")}
    assert rnd.status()["backups"] == {"objects": 2, "bytes": sum(len(v["b"]) for v in held.values())}
    late = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=3650)
    monkeypatch.setattr(p, "now_utc", lambda: late)
    rnd.crawl_ended("2036-12-23T10:00:00+00:00")
    assert rnd.round() == 0 and set(held) <= set(rnd.store.o) and rnd.status()["backups"]["objects"] == 2
    with open(p.__file__, encoding="utf-8") as fh:
        src = fh.read()
    assert "store.delete" not in src and "sync_catalog_d1.py" not in src


@pytest.mark.parametrize("form", [["--source", "all"], ["--source=all"]])
def test_all_sources_run_inside_one_time_limit_and_one_fault_does_not_stop_the_next(w, monkeypatch, form):
    seen, ends, real = [], set(), p.main

    def one(argv, store=None, until=None):
        seen.append(argv[-1])
        ends.add(until)
        if len(seen) == 1:
            raise SystemExit("REFUSING")
        return 0
    monkeypatch.setattr(p, "main", one)
    args = [*form, "--round", "--work", str(w.work), "--max-hours", "1"]
    assert real(args) == 1 and seen == list(p.SOURCES) and len(ends) == 1 and abs(ends.pop() - time.time() - 3600) < 60
    (w.work / "cbs_nl" / "status.json").write_text('{"worked_utc": "2026-12-23T10:00:00+00:00"}')
    seen.clear()
    assert real(args) == 1 and seen == ["gus_dbw", "cbs_nl"], "first the one that waited longest"


# ---------------------------------------------------------------- when it waits, and when it ends

@pytest.mark.parametrize("utc,inside", [
    ("2026-12-23T07:59", False), ("2026-12-23T08:00", True), ("2026-12-23T11:59", True), ("2026-12-23T12:00", False),
    ("2026-07-01T06:59", False), ("2026-07-01T07:00", True), ("2026-07-01T10:59", True), ("2026-07-01T11:00", False),
    ("2026-03-08T07:30", False), ("2026-03-08T08:30", True), ("2026-03-08T11:00", False),      # 02:00 becomes 03:00
    ("2026-11-01T06:30", False), ("2026-11-01T07:30", False), ("2026-11-01T08:00", True)])
def test_the_backup_window_is_02_to_06_in_Chicago(utc, inside):
    assert IN_BACKUP_WINDOW(dt.datetime.fromisoformat(utc + ":00+00:00")) is inside


@pytest.mark.parametrize("what", ["lock", "quiet", "backup"])
def test_the_run_waits_while_the_workstation_is_busy(w, monkeypatch, tmp_path, capsys, what):
    w.local("T", MORE), w.served("T", BASE), w.catalogue("T")
    f = tmp_path / "local_heavy.lock" if what == "lock" else tmp_path / "QUIET_PYTHON"
    if what == "backup":
        monkeypatch.setattr(p, "in_backup_window", lambda _n: f.exists())
        monkeypatch.setattr(p, "QUIET_FILE", str(tmp_path / "other"))
    if what == "lock":
        monkeypatch.setattr(writer_lock, "LIVE_LOGS", str(tmp_path))
    f.write_text("")
    naps = []

    def nap(_s):
        assert w.store.log == []
        naps.append(1)
        if len(naps) == 3:
            f.unlink()
    monkeypatch.setattr(p.time, "sleep", nap)
    assert w.run("--apply") == 0 and len(naps) == 3 and w.last("T")["state"] == "PUBLISHED"
    assert "waiting: " in capsys.readouterr().out


def test_a_source_that_got_no_time_did_not_have_its_turn(rnd):
    """Else the source that used the whole limit would be first again in every run."""
    rnd.catalogue("T")
    rnd.local("T", MORE), rnd.served("T", BASE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00")
    assert rnd.round("--max-hours", "0") == 3 and "worked_utc" not in rnd.status() and rnd.store.log == []
    assert rnd.round() == 0 and rnd.status()["worked_utc"]


def test_the_stop_file_ends_the_first_md5_pass(rnd, monkeypatch):
    rnd.catalogue("A", "B")
    for t in "AB":
        rnd.local(t, MORE), rnd.served(t, BASE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00")
    real = p.Digests.of

    def of(self, tid, path):
        (rnd.work / "STOP").write_text("")
        assert tid == "A", "it read on"
        return real(self, tid, path)
    monkeypatch.setattr(p.Digests, "of", of)
    assert rnd.round() == 3 and rnd.store.log == []
    s = rnd.status()
    assert "stop file" in s["ended_early"] and "round_done" not in s and s["running_since"] is None
    (rnd.work / "STOP").unlink()
    monkeypatch.setattr(p.Digests, "of", real)
    assert rnd.round() == 0 and rnd.last("B")["state"] == "PUBLISHED"


def test_a_run_that_hangs_is_ended_from_inside(tmp_path):
    import subprocess
    code = f"import sys, time; sys.path.insert(0, {ROOT!r}); from tools import publish_local_crawl as p; p.hang_limit(1); time.sleep(60)"
    t0 = time.time()
    r = subprocess.run([sys.executable, "-B", "-c", code], capture_output=True, text=True, timeout=55)
    assert r.returncode != 0 and "Timeout" in r.stderr and time.time() - t0 < 50


def test_the_mail_says_what_was_published_and_what_waits(rnd):
    from tools import guard_heartbeat as gh
    from updater import send_digest as sd
    now = dt.datetime.now(dt.timezone.utc)
    rnd.catalogue("T")
    rnd.local("T", BASE[1:]), rnd.served("T", BASE)
    rnd.local("NEW1", MORE), rnd.local("EMPTY", [("a", D(2020, 1, 1), None)])
    rnd.crawl_ended("2026-12-23T10:00:00+00:00", NEW1="A title", EMPTY="Another title")
    assert rnd.round() == 0
    beat = json.loads(json.dumps({"local_publish": gh._local_publish_beat(str(rnd.work))}))
    text = "\n".join(sd.local_publish_lines(beat, now))
    assert "cbs_nl new tables: stored 1, waiting 0, refused 1 - ATTENTION EMPTY: EMPTY" in text
    assert "ATTENTION 2 table(s) wait for a person" in text and "T: lost_rows: 1" in text
    assert "1 new table(s) are stored but NOT visible to users yet: no search, no download" in text
    assert "0 backup object(s), 0.0 GB" in text
    assert "gus_dbw publish round: ATTENTION it never ran" in text, "its folder is there, without a status.json"
    assert "corrected dates" not in text and "did not end" not in text
    s = beat["local_publish"]["cbs_nl"]
    more = {"local_publish": {"cbs_nl": {**s, "catalogue_owed": 118, "names_to_clear_n": 5, "never": 2, "cut_over": True,
                                         "running_since": "2026-12-23T10:00:00+00:00"}}}
    text = "\n".join(sd.local_publish_lines(more, now + dt.timedelta(hours=10)))
    assert "117 table(s) have corrected dates that users do NOT see yet" in text and "did not end" in text
    assert "5 repaired table(s) are still named" in text and "2 table(s) on the never-publish list" in text
    assert "after the next nightly swap" in text
    off = {"local_publish": {"cbs_nl": {**s, "off": "no ENABLED file"}}}
    assert "switched off: no ENABLED file" in sd.local_publish_lines(off, now)[0]
    assert "gus_dbw publish round: ATTENTION the workstation beat does not name it" in text, "`more` has cbs_nl only"
    nothing = "\n".join(sd.local_publish_lines({"local_publish": {}}, now))
    assert all(f"{src} publish round: ATTENTION the workstation beat does not name it" in nothing for src in p.SOURCES)
    assert "not checked for" in "\n".join(sd.local_publish_lines(beat, now + dt.timedelta(days=3)))
    assert "UNKNOWN" in sd.local_publish_lines({"utc": "x"}, now)[0] and sd.local_publish_lines({"unreadable": "x"}, now) == []


# ---------------------------------------------------------------- after T0: the hours and the single writer lock

HOURS = {"timezone": "America/Chicago", "small": {"start": "06:00"}, "big": {"start": "14:00"}, "second": {"start": "18:00"},
         "backup": {"first_start": "23:30"}}


def at(clock, day="2027-01-12"):
    """That wall-clock time in Chicago (winter)."""
    return dt.datetime.fromisoformat(f"{day}T{clock}:00+00:00") + dt.timedelta(hours=6)


@pytest.fixture
def t0(rnd, tmp_path, monkeypatch, live_checkout):
    """rnd on the day after T0, at 09:00 in Chicago. `held` = was the writer lock held, for each access of the store."""
    from core import catalog_path, cutover
    from econdl import _catalog
    from tools import catalog_table_grain as g
    rnd.data = live_checkout / "data" / "clean_full"                  # after T0 the lock is given for the live store only
    monkeypatch.setattr(g, "STORE", str(rnd.data))
    rnd.catalogue("A", "B")                                           # before the flag: then it is an ordinary file still
    with open(cutover.FLAG_PATH, "w") as f:
        f.write("x")
    rnd.hours = tmp_path / "desktop_passes.json"
    rnd.hours.write_text(json.dumps(HOURS))
    rnd.now, rnd.held, rnd.limits, rnd.naps = at("09:00"), [], [], []
    monkeypatch.setattr(p, "HOURS_FILE", str(rnd.hours))
    monkeypatch.setattr(p, "now_utc", lambda: rnd.now)
    monkeypatch.setattr(p, "hang_limit", rnd.limits.append)
    monkeypatch.setattr(p.time, "sleep", rnd.naps.append)
    monkeypatch.setattr(catalog_path, "BUILD_PATH", str(tmp_path / "catalog.db"))
    monkeypatch.setattr(_catalog, "_BUILD_DB", str(tmp_path / "catalog.db"))
    monkeypatch.setenv("ECONDL_DATA", str(rnd.data))
    monkeypatch.setattr(p, "SERVED_DATA", str(rnd.data))

    def seen(name):
        real = getattr(rnd.store, name)

        def call(*a, **k):
            rnd.held.append((name, catalog_path._held is not None))
            return real(*a, **k)
        monkeypatch.setattr(rnd.store, name, call)
    for name in ("download", "copy_if", "put_file_if"):
        seen(name)
    rnd.crawl_ended("2027-01-12T10:00:00+00:00")
    yield rnd
    assert catalog_path._held is None, "the lock is still held"


def two_tables(t0):
    for t in "AB":
        t0.local(t, MORE), t0.store.seed(t0.ck(t), csv_of(BASE), enc="gzip")


def test_the_writer_lock_is_held_for_each_write_and_free_between_two_tables(t0):
    two_tables(t0)
    assert t0.round() == 0 and t0.last("A")["state"] == t0.last("B")["state"] == "PUBLISHED"
    assert t0.held == [("download", False), ("copy_if", True), ("put_file_if", True), ("download", True)] * 2
    assert t0.rows()["cbs_nl:A"][1:] == ("2020-01-01", "2021-01-01") and t0.status()["catalogue_s"] >= 0


# ---------------------------------------------------------------- the crawler's files wait in a folder of their own

@pytest.fixture(params=["R2 before T0", "the folder of the store after T0"])
def place(request, tmp_path, monkeypatch):
    """One finished crawl round with new files, and the two places where the served parquets can be. `pq`: the bytes that are
    served for a key or None; `put_pq`: serve these rows; `olds`: the bytes of the parquets that were set aside."""
    after = "after" in request.param
    x = request.getfixturevalue("t0" if after else "rnd")
    served, side = tmp_path / "live" / "clean_full", tmp_path / "live" / "_backup"
    if after:
        from tools import catalog_table_grain as g
        from updater import blob
        monkeypatch.setattr(p, "SERVED_DATA", str(served))
        monkeypatch.setattr(g, "STORE", str(served))
        monkeypatch.setattr(blob, "refuse_unless_live_checkout", lambda _w: None)
        (served / "cbs_nl").mkdir(parents=True)

        def put_pq(tid, rows):
            f = served / "cbs_nl" / f"{tid}.parquet"
            f.write_bytes(blob_of(rows, str(tmp_path)))
            os.utime(f, (OLD.timestamp(),) * 2)
        x.put_pq = put_pq
        x.pq = lambda tid: f.read_bytes() if (f := served / "cbs_nl" / f"{tid}.parquet").exists() else None
        x.olds = lambda: [f.read_bytes() for f in side.rglob("*.parquet")]
    else:
        x.catalogue("A", "B")
        x.crawl_ended("2027-01-12T10:00:00+00:00")
        x.put_pq = lambda tid, rows: x.store.seed(x.pk(tid), blob_of(rows, str(tmp_path)))
        x.pq = lambda tid: x.store.o[x.pk(tid)]["b"] if x.pk(tid) in x.store.o else None
        x.olds = lambda: [v["b"] for k, v in x.store.o.items() if k.startswith("_backup/") and k.endswith(".parquet")]
    x.after, x.side = after, side
    return x


def serve(x, tid, rows):
    x.put_pq(tid, rows), x.store.seed(x.ck(tid), csv_of(rows), enc="gzip")


def test_a_waiting_file_takes_the_place_of_the_served_one_and_the_old_one_is_kept(place):
    serve(place, "A", BASE), serve(place, "B", BASE)
    old, new, same = place.pq("A"), place.local("A", MORE), place.local("B", BASE)
    assert place.round() == 0
    r = place.last("A")
    assert r["state"] == "PUBLISHED" and r["parquet"] and r["csv"]
    assert {x["table"] for x in p.read_receipts(str(place.work / "cbs_nl" / "receipts.jsonl"))} == {"A"}, "B is the same"
    assert place.pq("A") == new.read_bytes() and place.olds() == [old] and place.csv_lines("A")[-1].startswith("c,2021-01-01")
    assert new.exists() and same.exists(), "the crawler compares with its own files: they stay"
    if place.after:
        assert not list(place.side.parent.rglob("*.tmp")) and not [k for k in place.store.o if "clean_full" in k]
    n = len(p.read_receipts(str(place.work / "cbs_nl" / "receipts.jsonl")))
    place.crawl_ended("2027-01-13T10:00:00+00:00")
    assert place.round() == 0 and len(p.read_receipts(str(place.work / "cbs_nl" / "receipts.jsonl"))) == n, "the second time it is SAME"


def test_a_table_that_was_never_served_comes_out_with_its_title(place):
    serve(place, "A", BASE), place.local("A", BASE), place.local("NEW1", MORE)
    place.crawl_ended("2027-01-12T11:00:00+00:00", NEW1="A new table of CBS")
    assert place.round() == 0 and place.pq("NEW1") and place.olds() == []
    assert place.rows()["cbs_nl:NEW1"] == ("A new table of CBS", "2020-01-01", "2021-01-01")


@pytest.mark.parametrize("rows,why", [(BASE[:2], "lost_rows"), (BASE + [("a", D(2020, 1, 1), 9.0)], "DOUBLED_KEY_DATE")])
def test_a_bad_waiting_file_replaces_nothing(place, rows, why):
    serve(place, "A", BASE)
    old = place.pq("A"), dict(place.store.o)
    place.local("A", rows)
    place.round()
    assert place.last("A")["state"] == "REFUSED" and why in place.last("A")["why"][0]
    assert (place.pq("A"), dict(place.store.o)) == old and place.olds() == []


def test_a_served_file_that_changed_since_the_comparison_is_not_overwritten(place, monkeypatch):
    serve(place, "A", BASE), place.local("A", MORE)
    real, other = p.judge, BASE + [("z", D(2022, 1, 1), 1.0)]

    def comes(*a):
        place.put_pq("A", other)
        return real(*a)
    monkeypatch.setattr(p, "judge", comes)
    got = place.pq("A")
    place.round()
    assert place.last("A")["state"] == "FAILED" and place.pq("A") not in (got, None)
    assert pq.read_table(pa.BufferReader(place.pq("A"))).num_rows == len(other)


def test_the_rollback_puts_the_old_parquet_back(place):
    serve(place, "A", BASE), place.local("A", MORE)
    old = place.pq("A"), place.store.o[place.ck("A")]["b"]
    assert place.round() == 0 and place.pq("A") != old[0]
    assert place.run("--rollback", "A", "--apply") == 0 and (place.pq("A"), place.store.o[place.ck("A")]["b"]) == old


def test_the_served_folder_is_not_written_without_the_writer_lock(t0, tmp_path, monkeypatch):
    from core import cutover
    from updater import blob
    monkeypatch.setattr(blob, "refuse_unless_live_checkout", lambda _w: None)
    s, f = p.ServedFolder(t0.store, str(tmp_path / "live" / "clean_full"), str(tmp_path / "d.json")), t0.local("A", MORE)
    with pytest.raises(cutover.CutoverRefused, match="writer lock"):
        s.put_file_if(t0.pk("A"), str(f), if_none_match=True)
    for bad in ("clean_full/../x.parquet", "other/clean_full/x.parquet", "clean_full/C:/x"):
        with pytest.raises(ValueError):
            s.etag(bad)


def test_a_run_before_T0_does_not_ask_for_the_hours_and_takes_no_writer_lock(rnd, monkeypatch, tmp_path):
    from core import catalog_path
    monkeypatch.setattr(p, "HOURS_FILE", str(tmp_path / "absent.json"))
    monkeypatch.setattr(catalog_path, "writer_lock", lambda: pytest.fail("it took the lock"))
    rnd.catalogue("T")
    rnd.local("T", MORE), rnd.served("T", BASE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00")
    assert rnd.round() == 0 and rnd.last("T")["state"] == "PUBLISHED"


@pytest.mark.parametrize("bad", [
    None, "{", "[]", json.dumps({**HOURS, "timezone": "Europe/Paris"}), json.dumps({**HOURS, "big": {}}),
    json.dumps({**HOURS, "small": {"start": "6:00"}}), json.dumps({**HOURS, "backup": {"first_start": None}}),
    json.dumps({**HOURS, "backup": {"first_start": "06:00"}})])
def test_no_round_after_T0_without_good_hours_and_the_mail_says_it(t0, bad):
    from updater import send_digest as sd
    two_tables(t0)
    t0.hours.unlink() if bad is None else t0.hours.write_text(bad)
    t0.round()
    assert t0.held == [] and "desktop_passes.json" in t0.status()["off"] and "round_done" not in t0.status()
    with pytest.raises(SystemExit, match="desktop_passes.json"):
        t0.run("--apply")
    line = sd.local_publish_lines({"local_publish": {"cbs_nl": t0.status()}}, t0.now)[0]
    assert "ATTENTION switched off: no usable hours of the passes" in line
    t0.hours.write_text(json.dumps(HOURS))
    assert t0.round() == 0 and t0.held


@pytest.mark.parametrize("now,closed,minutes,name", [
    (at("05:59"), True, 1, "small.start"), (at("06:00"), False, 0, "small.start"), (at("06:01"), False, 479, "big.start"),
    (at("14:30"), False, 210, "second.start"), (at("23:29"), False, 1, "backup.first_start"), (at("23:30"), True, 0, "backup.first_start"),
    (at("01:00"), True, 300, "small.start"), (dt.datetime(2026, 7, 2, 4, 29, tzinfo=dt.timezone.utc), False, 1, "backup.first_start")])
def test_the_hours_of_the_passes(tmp_path, monkeypatch, now, closed, minutes, name):
    f = tmp_path / "h.json"
    f.write_text(json.dumps(HOURS))
    monkeypatch.setattr(p, "now_utc", lambda: now)
    h = p.Hours(str(f))
    assert bool(h.closed()) is closed and h.next()[0] == minutes * 60 and h.next()[1].startswith(name)


@pytest.mark.parametrize("clock,why", [("23:30", "nightly backup"), ("02:30", "nightly backup"), ("17:40", "second.start 18:00"),
                                       ("23:10", "backup.first_start 23:30")])
def test_nothing_begins_that_would_not_end_before_the_next_hour(t0, clock, why):
    two_tables(t0)
    t0.now = at(clock)
    assert t0.round() == 3 and t0.held == [] and why in t0.status()["ended_early"] and "round_done" not in t0.status()
    t0.now = at("09:00")
    assert t0.round() == 0 and t0.last("B")["state"] == "PUBLISHED"


def test_a_table_that_is_too_long_waits_and_a_smaller_one_goes(t0):
    two_tables(t0)
    with open(t0.work / "cbs_nl" / "receipts.jsonl", "w") as f:       # B took 3 hours the last time
        f.write(json.dumps({"table": "B", "state": "PUBLISHED", "seconds": 10800, "bytes": 5 * 10 ** 7, "md5": "x", "csv_etag": "x"}) + "\n")
    t0.now = at("14:30")
    assert t0.round() == 3 and t0.last("A")["state"] == "PUBLISHED" and "WRITING" not in [
        r["state"] for r in p.read_receipts(str(t0.work / "cbs_nl" / "receipts.jsonl")) if r["table"] == "B"]
    assert t0.status()["ended_early"].startswith("1 table(s) wait for more time")


def test_a_table_that_fits_no_gap_is_named_in_the_mail(t0, tmp_path):
    from tools import guard_heartbeat as gh
    from updater import send_digest as sd
    two_tables(t0)
    assert p.Hours(str(t0.hours)).longest() == 8 * 3600, "06:00 to 14:00, not the night"
    with open(t0.work / "cbs_nl" / "receipts.jsonl", "w") as f:       # with the margin 9 h
        f.write(json.dumps({"table": "B", "state": "PUBLISHED", "seconds": 21600, "bytes": 5 * 10 ** 7, "md5": "x", "csv_etag": "x"}) + "\n")
    assert t0.round() == 3 and t0.last("A")["state"] == "PUBLISHED" and t0.status()["cannot_fit"] == ["B"]
    assert t0.status()["ended_early"] == "1 table(s) cannot fit between two passes: B"
    text = "\n".join(sd.local_publish_lines({"local_publish": gh._local_publish_beat(str(t0.work))}, t0.now))
    assert "ATTENTION 1 table(s) cannot fit into any gap between the update passes, so they stay old: B" in text


def test_a_catalogue_step_without_time_is_a_wait_and_no_fault(t0, monkeypatch):
    two_tables(t0)
    real = p.Publisher.run_table

    def late(self, tid, served):
        r = real(self, tid, served)
        t0.now = at("13:50") if tid == "B" else t0.now
        return r
    monkeypatch.setattr(p.Publisher, "run_table", late)
    before = t0.rows()
    assert t0.round() == 3 and t0.rows() == before
    s = t0.status()
    assert s["steps_failed"] == [] and "the catalogue step waits for the next round: it needs" in s["ended_early"]
    t0.now = at("14:30")
    assert t0.round() == 0 and t0.rows()["cbs_nl:B"][1:] == ("2020-01-01", "2021-01-01"), "nothing new was sent, and it is done"


def test_the_time_of_the_catalogue_step_is_without_the_wait(t0, monkeypatch):
    two_tables(t0)
    clock, step, writing = time.time, p.catalogue_step, p.Gate.writing

    def slow_gate(*a, **k):
        g = writing(p.Publisher.gate_of_test, *a, **k)

        @contextlib.contextmanager
        def wait():
            monkeypatch.setattr(p.time, "time", lambda: clock() + 5000)
            with g:
                yield
        return wait()

    def stepped(source, dates, owed, not_these, new, gate, need_s, folder):
        monkeypatch.setattr(p.Publisher, "gate_of_test", gate, raising=False)
        monkeypatch.setattr(gate, "writing", slow_gate, raising=False)
        return step(source, dates, owed, not_these, new, gate, need_s, folder)
    monkeypatch.setattr(p, "catalogue_step", stepped)
    assert t0.round() == 0 and 0 <= t0.status()["catalogue_s"] < 4000


@pytest.mark.parametrize("fault", [PermissionError(13, "denied"), sqlite3.DatabaseError("malformed"), RuntimeError("hot journal")])
def test_a_lock_that_cannot_be_opened_is_no_failed_table(t0, monkeypatch, fault):
    from core import catalog_path
    two_tables(t0)

    def broken():
        raise fault
    monkeypatch.setattr(catalog_path, "writer_lock", broken)
    assert t0.round() == 3
    s = t0.status()
    assert s["failed"] == s["half_done"] == [] and f"ATTENTION the writer lock could not be taken: {type(fault).__name__}" in s["ended_early"]


def test_a_marker_that_cannot_be_read_counts_as_a_waiter(t0, monkeypatch):
    assert p.wanted() == ""
    real = os.stat
    with monkeypatch.context() as m:
        def stat(path, *a, **k):
            if str(path).endswith(".want"):
                raise PermissionError(13, "denied")
            return real(path, *a, **k)
        m.setattr(p.os, "stat", stat)
        assert "cannot be read" in p.wanted()


def test_a_busy_run_does_not_wait_through_the_night(t0, monkeypatch, tmp_path):
    monkeypatch.setattr(p, "busy", lambda: "local_heavy.lock exists")
    monkeypatch.setattr(p.time, "sleep", lambda s: pytest.fail("it waits"))
    t0.now = at("23:40")
    assert "nightly backup" in p.wait_until_free(time.time() + 3600, str(tmp_path / "STOP"), p.Hours(str(t0.hours)))


def test_the_time_model_takes_the_slowest():
    r = [{"table": t, "state": s, "seconds": sec, "bytes": b} for t, s, sec, b in (
        ("a", "PUBLISHED", 5, 1000), ("b", "PUBLISHED", 9, 1000), ("c", "PUBLISHED", 100, 10 ** 8), ("d", "PUBLISHED", 100, 10 ** 9),
        ("e", "REFUSED", 9999, 1000))]
    f = p.time_model(r)
    assert f("x", 1000) == pytest.approx(9.001) and f("x", 10 ** 9) == pytest.approx(1009) and f("d", 1000) == 100
    assert p.time_model([])("x", 10 ** 9) == p.UNMEASURED_S + p.UNMEASURED_S_PER_GB
    big = {"state": "PUBLISHED", "seconds": 120, "bytes": 10 ** 7, "table": "s"}
    f = p.time_model([big, {**big, "table": "B", "seconds": 1200, "bytes": 10 ** 9}])
    assert f("B", 10 ** 9) == 1200 and f("B", 2 * 10 ** 9) == 2400, "its own time, not the rate of a file of 10 MB"
    assert f("x", 10 ** 9) == pytest.approx(p.UNMEASURED_S + 1200) and f("x", 10 ** 7) == pytest.approx(p.UNMEASURED_S + 120)
    assert p.time_model([big])("x", 10 ** 9) == p.UNMEASURED_S + p.UNMEASURED_S_PER_GB
    f = p.time_model([], {"A": {"seconds": 21600, "bytes": 1000}, "L": {"seconds": 21600, "bytes": 10 ** 8}})
    assert f("A", 1000) == f("L", 10 ** 8) == 21600, "a table that stood still"
    assert f("B", 1000) == p.time_model([])("B", 1000) and f("C", 10 ** 8) == p.time_model([])("C", 10 ** 8), "not the others"
    assert p.margin(60) == 900 and p.margin(7200) == 3600


def test_the_hour_that_came_during_the_comparison_stops_the_write(t0, monkeypatch):
    two_tables(t0)
    real = p.describe

    def slow(*a):
        t0.now = at("13:50")
        return real(*a)
    monkeypatch.setattr(p, "describe", slow)
    assert t0.round() == 3 and [n for n, _h in t0.held] == ["download"], "compared, not written"
    assert "A" in t0.status()["slow"] and t0.status()["ended_early"].startswith("2 table(s) wait for more time") and t0.status()["failed"] == []


def test_a_table_that_became_slow_does_not_stop_the_ones_after_it(t0, monkeypatch):
    two_tables(t0)
    real, clock = p.Gate.writing, []

    def writing(self, need_s, by_a_person=False):                     # the first table was compared for 6 hours
        clock.append(1)
        return real(self, 21600 if len(clock) == 1 else need_s, by_a_person)
    monkeypatch.setattr(p.Gate, "writing", writing)
    assert t0.round() == 3 and "WRITING" not in [r["state"] for r in p.read_receipts(
        str(t0.work / "cbs_nl" / "receipts.jsonl")) if r["table"] == "A"] and t0.last("B")["state"] == "PUBLISHED"
    s = t0.status()
    assert s["slow"]["A"]["seconds"] == 43200 and "1 table(s) wait for more time, the last: A was compared" in s["ended_early"]
    assert t0.round() == 3 and t0.status()["cannot_fit"] == ["A"], "the measured time is used the next time"
    t0.now = at("09:00", "2027-01-20")
    assert t0.round() == 0 and t0.last("A")["state"] == "PUBLISHED" and t0.status()["slow"] == {}


def test_a_round_killed_before_the_catalogue_step_leaves_a_mark(rnd, monkeypatch):
    rnd.catalogue("T")
    rnd.local("T", MORE), rnd.served("T", BASE)
    rnd.crawl_ended("2026-12-23T10:00:00+00:00")

    class Killed(BaseException):
        pass
    with monkeypatch.context() as m:
        def kill(*_a, **_k):
            raise Killed
        m.setattr(p, "end_round", kill)
        with pytest.raises(Killed):
            rnd.round()
    before = rnd.rows()
    assert rnd.last("T")["state"] == "PUBLISHED" and rnd.status()["catalogue_waits"] is True
    assert rnd.round() == 0 and rnd.rows() != before and rnd.rows()["cbs_nl:T"][1:] == ("2020-01-01", "2021-01-01")
    assert rnd.status()["published"] == 0 and rnd.status()["catalogue_waits"] is False, "nothing was sent, and the step is done"


@pytest.mark.parametrize("free_after", [2, None])
def test_a_lock_that_another_program_holds_is_waited_for_and_then_left(t0, monkeypatch, free_after):
    from core import catalog_path, cutover
    two_tables(t0)
    real, tries = catalog_path.writer_lock, []

    def lock():
        tries.append(1)
        if free_after and len(tries) > free_after:
            return real()

        @contextlib.contextmanager
        def refused():
            raise cutover.WriterLockHeld("another process")
            yield
        return refused()
    monkeypatch.setattr(catalog_path, "writer_lock", lock)
    if free_after:
        assert t0.round() == 0 and t0.naps == [30, 30]
    else:
        assert t0.round() == 3 and sum(t0.naps) == p.WRITE_WAIT_S and "holds the writer lock" in t0.status()["ended_early"]
        assert not [n for n, _h in t0.held if n != "download"] and len(tries) == p.WRITE_WAIT_S // 30 + 1, "one table, then the end"


def test_a_run_from_another_checkout_ends_at_once_with_the_true_reason(t0, monkeypatch):
    """The real writer_lock() refuses here: no wait, nothing written, and the reason is not "another program"."""
    from updater import blob
    two_tables(t0)
    monkeypatch.setattr(blob, "_code_root", lambda: str(t0.data / "a_worktree"))
    assert t0.round() == 3 and t0.naps == []
    why = t0.status()["ended_early"]
    assert "NotLiveCheckout" in why and "holds the writer lock" not in why
    assert not [n for n, _h in t0.held if n != "download"]


@pytest.mark.parametrize("what", ["want", "local_heavy"])
def test_a_waiting_pass_or_backup_goes_first(t0, monkeypatch, tmp_path, what):
    from core import catalog_path
    two_tables(t0)
    os.makedirs(os.path.dirname(catalog_path.LOCK_PATH), exist_ok=True)
    mark = catalog_path.LOCK_PATH + ".want" if what == "want" else os.path.join(writer_lock.LIVE_LOGS, "local_heavy.lock")
    real = p.describe

    def comes(*a):                                                    # during the comparison of the first table
        if not t0.naps:
            open(mark, "w").close()
        return real(*a)

    def nap(s):
        assert catalog_path._held is None
        t0.naps.append(s)
        if len(t0.naps) == 3:
            os.remove(mark)
    monkeypatch.setattr(p, "describe", comes)
    monkeypatch.setattr(p.time, "sleep", nap)
    assert t0.round() == 0 and len(t0.naps) == 3 and t0.last("B")["state"] == "PUBLISHED"
    open(mark, "w").close()
    os.utime(mark, (time.time() - 7200,) * 2)
    assert p.wanted() == "", "the marker of a waiter that is gone"


def test_a_write_that_hangs_is_ended_before_the_next_hour(t0):
    two_tables(t0)
    t0.now = at("12:00")
    real, during = t0.store.put_file_if, []

    def put(*a, **k):
        during.append(t0.limits[-1])
        return real(*a, **k)
    t0.store.put_file_if = put
    assert t0.round("--max-hours", "2") == 0
    assert during == [7200 - p.KILL_BEFORE_S] * 2, "14:00 comes before the end of the run by force"
    assert 7200 + p.HANG_GRACE_S - 120 < t0.limits[-1] <= 7200 + p.HANG_GRACE_S, "after the write the limit of the run is back"


def test_a_rollback_after_T0_takes_the_lock_and_is_not_stopped_by_the_hour(t0, monkeypatch):
    two_tables(t0)
    assert t0.round() == 0
    t0.now, t0.held[:] = at("02:30"), []
    monkeypatch.setattr(p, "busy", lambda: "the nightly backup window")
    assert t0.run("--rollback", "A", "--apply") == 0 and t0.held == [("copy_if", True)]


# ---------------------------------------------------------------- the lock and the limits

def test_a_live_owner_of_the_lock_stops_the_run(w, monkeypatch):
    w.local("T", MORE), w.served("T", BASE), w.catalogue("T")
    monkeypatch.setattr(writer_lock, "owner", lambda name: {"pid": 1, "what": "a derive"})
    monkeypatch.setattr(writer_lock, "acquire", lambda name, what="": False)
    with pytest.raises(SystemExit, match="REFUSING"):
        w.run("--apply")
    assert w.store.log == []


def test_the_lock_is_the_machines_and_the_list_is_the_updaters(tmp_path, monkeypatch):
    from updater import orchestrate
    assert set(writer_lock.LOCAL_CRAWLS) == orchestrate.FIRSTPASS_DIRS == set(p.SOURCES)
    assert writer_lock.lock_path("publish_cbs_nl") == os.path.join(writer_lock.LIVE_LOGS, "publish_cbs_nl.lock")
    assert writer_lock.lock_path("statcan_lane").startswith(writer_lock.LOCK_DIR)
    assert "econfindatalibrary\\logs" not in writer_lock.LIVE_LOGS, "conftest keeps the real folder out of a test"
    monkeypatch.setattr(writer_lock, "LIVE_LOGS", str(tmp_path / "absent"))
    assert writer_lock.lock_path("publish_cbs_nl").startswith(writer_lock.LOCK_DIR)


def test_the_stop_file_and_the_table_limit_end_the_run_as_not_complete(w):
    for t in ("A", "B"):
        w.local(t, MORE), w.served(t, BASE)
    w.catalogue("A", "B")
    assert w.run("--apply", "--max-tables", "1") == 3 and len([k for k in w.store.log if k[0] == "put"]) == 2
    (w.work / "STOP").write_text("")
    assert w.run("--apply") == 3 and len([k for k in w.store.log if k[0] == "put"]) == 2
    (w.work / "STOP").unlink()
    assert w.run("--apply") == 0


def test_an_empty_listing_refuses_instead_of_calling_every_table_new(w):
    w.local("T", MORE), w.catalogue("T")
    with pytest.raises(SystemExit, match="REFUSING"):
        w.run("--apply")


def test_three_failures_in_a_row_stop_the_run(w):
    for t in "ABCDE":
        w.local(t, MORE), w.served(t, BASE)
    w.catalogue(*"ABCDE")
    w.store.copy_if = lambda *a: (_ for _ in ()).throw(ConnectionError("no"))
    assert w.run("--apply") == 1
    rec = p.read_receipts(str(w.work / "cbs_nl" / "receipts.jsonl"))
    assert [r["state"] for r in rec] == ["FAILED"] * 3 and rec[0]["why"] == ["ConnectionError"]


# ---------------------------------------------------------------- the real store class: what R2 is asked

def test_r2_put_file_if_sends_one_conditional_put(tmp_path):
    from botocore.exceptions import ClientError
    from updater import blob
    sent = []

    class S3:
        def put_object(self, **kw):
            sent.append({**kw, "Body": kw["Body"].read()})
            if kw.get("IfMatch") == '"stale"':
                raise ClientError({"Error": {"Code": "PreconditionFailed"},
                                   "ResponseMetadata": {"HTTPStatusCode": 412}}, "PutObject")
            return {"ETag": '"new"'}
    r2 = blob.R2Blob()
    r2._client = S3()
    f = tmp_path / "x.gz"
    f.write_bytes(gzip.compress(b"a", mtime=0))
    assert r2.put_file_if("series/x%3A1.csv", str(f), if_match="old", gzip_csv=True, metadata={"rows": "1"}) == "new"
    assert sent[0]["IfMatch"] == '"old"' and sent[0]["ContentEncoding"] == "gzip" and sent[0]["Metadata"] == {"rows": "1"}
    assert r2.put_file_if("clean_full/s/t.parquet", str(f), if_none_match=True) == "new" and sent[1]["IfNoneMatch"] == "*"
    assert r2.put_file_if("clean_full/s/t.parquet", str(f), if_match="stale") is None
    f.write_bytes(b"plain")
    with pytest.raises(ValueError):
        r2.put_file_if("series/x%3A1.csv", str(f), if_match="old", gzip_csv=True)
    for bad in ({}, {"if_match": "a", "if_none_match": True}, {"if_match": ""}):
        with pytest.raises(ValueError):
            r2.put_file_if("k", str(f), **bad)
    assert len(sent) == 3


def test_the_self_hosted_twin_keeps_the_same_conditions(tmp_path):
    from updater import blob
    sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
    from blobstore import BlobStore
    BlobStore(str(tmp_path / "blobs"), create=True)
    sb = blob.SelfhostBlob(root=str(tmp_path / "blobs"))
    f = tmp_path / "x.gz"
    f.write_bytes(gzip.compress(b"a", mtime=0))
    key = "series/cbs_nl%3AT.csv"
    tag = sb.put_file_if(key, str(f), if_none_match=True, gzip_csv=True, metadata={"rows": "1"})
    assert tag == p.file_md5(str(f)) and sb.put_file_if(key, str(f), if_none_match=True, gzip_csv=True) is None
    assert sb.list_meta("series/")[key]["etag"] == tag
    sb.copy_if(key, "_backup/a", tag)
    assert sb.head_meta("_backup/a")["ContentEncoding"] == "gzip"
    with pytest.raises(RuntimeError):
        sb.copy_if(key, "_backup/b", "other")
    assert sb.download(key, str(tmp_path / "o"), tag) == tag


# ---------------------------------------------------------------- the catalogue side

def test_the_cataloguer_lists_only_what_is_served(monkeypatch):
    from tools import catalog_table_grain as c
    from updater import blob
    keys = ["clean_full/cbs_nl/A.parquet", "clean_full/cbs_nl/B.parquet", "series/cbs_nl%3AA.csv", "series/cbs_nl%3AC.csv"]
    monkeypatch.setattr(blob.R2Blob, "list_keys", lambda self, pre: [k for k in keys if k.startswith(pre)])
    assert c._served_tables("cbs_nl") == {"A"} and c._served_tables("ilo") is None


def test_no_dates_are_written_for_a_table_of_the_known_defects_list(w, tmp_path):
    from tools import catalog_table_grain as c
    w.catalogue("37448", "T")
    con = sqlite3.connect(tmp_path / "catalog.db")
    f = tmp_path / "dates.tsv"
    f.write_text("cbs_nl:37448\t1999-12-31\t2027-07-31\ncbs_nl:T\t2020-01-01\t2021-01-01\n")
    c.refresh_dates(con, {"cbs_nl"}, str(f), True)
    assert dict((r[0], r[1:]) for r in con.execute("SELECT series_id, start_date, end_date FROM series")) == {
        "cbs_nl:37448": ("1900-01-01", "1901-01-01"), "cbs_nl:T": ("2020-01-01", "2021-01-01")}
    assert (tmp_path / "dates.tsv.ids").read_text() == "cbs_nl:T\n"
    con.close()


def test_dates_are_refreshed_from_published_tables_only(w, tmp_path):
    from tools import catalog_table_grain as c
    w.catalogue("T", "U")
    con = sqlite3.connect(tmp_path / "catalog.db")
    f = tmp_path / "dates.tsv"
    f.write_text("cbs_nl:T\t2020-01-01\t2021-01-01\ncbs_nl:GONE\t2020-01-01\t2021-01-01\n")
    get = lambda: dict((r[0], r[1:]) for r in con.execute("SELECT series_id, start_date, end_date FROM series"))  # noqa: E731
    c.refresh_dates(con, {"cbs_nl"}, str(f), False)
    assert get()["cbs_nl:T"] == ("1900-01-01", "1901-01-01")
    c.refresh_dates(con, {"cbs_nl"}, str(f), True)
    assert get() == {"cbs_nl:T": ("2020-01-01", "2021-01-01"), "cbs_nl:U": ("1900-01-01", "1901-01-01")}
    assert (tmp_path / "dates.tsv.ids").read_text() == "cbs_nl:T\n"
    f.write_text("cbs_nl:T\tNone\t2021-01-01\n")
    with pytest.raises(SystemExit):
        c.refresh_dates(con, {"cbs_nl"}, str(f), True)
    con.close()
