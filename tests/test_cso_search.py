"""cso: the list of all tables, one Search per subject, and what a hole in that list may never do.

CSO refuses a Search with no filter since 2026-09-12. 149 cloud runs took the refusal as an empty list, and none
said it in its result. tests/fixtures/cso/search.json has the publisher's own answers of 2026-12-24: the subject
list (two subjects of it), both subjects in full, one named table, and the refusal.
The real update(), tally, cursor, held list, catalogue and merge run here. Only requests.post and the table bodies
are replaced.
"""
from __future__ import annotations

import copy
import datetime as dt
import json
import os
import sys
import types

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import cso_search as S  # noqa: E402
from updater import health  # noqa: E402
from updater.strategies.fetchers import cso  # noqa: E402

with open(os.path.join(ROOT, "tests", "fixtures", "cso", "search.json"), encoding="utf-8") as _f:
    FIX = json.load(_f)
REFUSED = FIX["refused"]


class Resp:
    def __init__(self, body, status=200):
        self.status_code, self._body = status, body

    def json(self):
        if isinstance(self._body, Exception):
            raise self._body
        return copy.deepcopy(self._body)


class Site:
    """CSO: subjects and tables. `say(kind, code)` may give another answer; None means the true one."""

    def __init__(self, nav, by_subject, say=None):
        self.nav, self.by_subject, self.say, self.asked = nav, by_subject, say or (lambda *a: None), []

    def post(self, url, json=None, headers=None, timeout=None):          # noqa: A002
        method, p = json["method"].rsplit(".", 1)[1], json["params"]
        assert url == S.URL and p["LngIsoCode"] == "en" and timeout
        kind = "nav" if method == "Read" else "SbjCode" if "SbjCode" in p else "MtrCode" if "MtrCode" in p else "all"
        code = p.get("SbjCode", p.get("MtrCode"))
        self.asked.append((kind, code))
        other = self.say(kind, code)
        if other is not None:
            if isinstance(other, Exception):
                raise other
            return other
        if kind == "all":
            return Resp(REFUSED)                                          # the publisher's rule since 2026-09-12
        if kind == "nav":
            return Resp({"result": self.nav})
        if kind == "SbjCode":
            return Resp({"result": self.by_subject.get(code, [])})
        return Resp({"result": [r for v in self.by_subject.values() for r in v if r["MtrCode"] == code][:1]})


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    naps = []
    monkeypatch.setattr(S.time, "sleep", naps.append)
    return naps


def real_site(say=None):
    return Site(FIX["nav"], {91: FIX["sbj91"], 95: FIX["sbj95"]}, say)


def use(monkeypatch, site):
    monkeypatch.setattr(S.requests, "post", site.post)
    return site


# ---- the list, on the publisher's own answers -------------------------------------------------

def test_the_whole_list_from_the_publishers_answers(monkeypatch, quick):
    site = use(monkeypatch, real_site())
    got = S.by_subject({})
    assert got.complete and got.asked == 2
    assert site.asked == [("nav", None), ("SbjCode", 91), ("SbjCode", 95)], "one request per subject, no other"
    assert quick.count(S.PAUSE) == 2, "a pause before each Search"
    both = {r["MtrCode"] for r in FIX["sbj91"] + FIX["sbj95"]}
    assert set(got.rows) == both and len(FIX["sbj91"]) == 56 and len(FIX["sbj95"]) == 47


def test_the_old_call_is_refused_and_is_never_used(monkeypatch):
    assert REFUSED["error"]["code"] == -32099
    site = use(monkeypatch, real_site())
    S.by_subject({})
    S.by_table({"A0207"}, {})
    assert not [a for a in site.asked if a[0] == "all"]


SHORT = "short answer, fewer tables than the subject list counts"


@pytest.mark.parametrize("answer, reason", [
    (lambda: Resp(REFUSED), "JSON-RPC error -32099"),
    (lambda: Resp({}, 500), "HTTP 500"),
    (lambda: Resp(ValueError("cut")), "ValueError"),
    (lambda: S.requests.Timeout("slow"), "Timeout"),
    (lambda: Resp({"result": None}), "answer without a list"),
    (lambda: Resp([1]), "JSON-RPC error None"),
    (lambda: Resp({"result": []}), "no table"),
    (lambda: Resp({"result": FIX["sbj91"][:55]}), SHORT),
    (lambda: Resp({"result": FIX["sbj91"][:55] + [FIX["sbj91"][0]]}), SHORT),
    (lambda: Resp({"result": FIX["sbj91"][:55] + [{**FIX["sbj91"][55], "RlsLiveDatetimeFrom": None}]}), SHORT),
])
def test_one_failed_subject_is_named_and_the_other_stays(monkeypatch, answer, reason):
    use(monkeypatch, real_site(lambda kind, code: answer() if code == 91 else None))
    got = S.by_subject({})
    assert not got.complete and got.failed == {"91": reason}
    assert {r["MtrCode"] for r in FIX["sbj95"]} <= set(got.rows)


def test_more_tables_than_counted_is_not_a_failure(monkeypatch):
    extra = {**FIX["sbj91"][0], "MtrCode": "NEWONE"}
    use(monkeypatch, real_site(lambda k, c: Resp({"result": FIX["sbj91"] + [extra]}) if c == 91 else None))
    got = S.by_subject({})
    assert got.complete and "NEWONE" in got.rows


def test_a_bad_minute_is_asked_again_a_refusal_is_not(monkeypatch):
    for status, times in ((500, 3), (403, 1), (429, 1)):
        site = use(monkeypatch, real_site(lambda k, c, s=status: Resp({}, s) if c == 91 else None))
        S.by_subject({})
        assert site.asked.count(("SbjCode", 91)) == times, status


@pytest.mark.parametrize("status", [403, 429])
def test_a_refusal_stops_the_sweep(monkeypatch, status):
    site = use(monkeypatch, real_site(lambda k, c: Resp({}, status) if c == 91 else None))
    got = S.by_subject({})
    assert ("SbjCode", 95) not in site.asked
    assert got.failed == {"91": f"HTTP {status}", "95": f"not asked after HTTP {status}"}


def many(n):
    return [{"ThmCode": 1, "subject": [{"SbjCode": i, "product": [{"PrcReleaseCount": 1}]} for i in range(n)]}]


def test_five_failures_in_a_row_stop_the_sweep_and_a_good_one_starts_the_count_again(monkeypatch):
    rows = {i: [{"MtrCode": f"T{i}", "RlsLiveDatetimeFrom": "2026-01-01T11:00:00"}] for i in range(20)}
    site = use(monkeypatch, Site(many(20), rows, lambda k, c: Resp({}, 500) if k == "SbjCode" and c != 4 else None))
    got = S.by_subject({})
    assert {c for k, c in site.asked if k == "SbjCode"} == set(range(10)), "0-3 fail, 4 is good, 5-9 fail"
    assert len(got.failed) == 19 and len(got.reasons()) == 2, got.reasons()


def test_the_time_limit_names_what_was_not_asked(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(S.time, "monotonic", lambda: now[0])
    rows = {i: [{"MtrCode": f"T{i}", "RlsLiveDatetimeFrom": "2026-01-01T11:00:00"}] for i in range(6)}

    def slow(kind, code):
        now[0] += 60
    use(monkeypatch, Site(many(6), rows, slow))
    got = S.by_subject({}, minutes=3)
    assert 0 < len(got.failed) < 6 and set(got.failed.values()) == {"not asked: 3 min spent"}


@pytest.mark.parametrize("nav, reason", [(Resp({}, 500), "HTTP 500"), (Resp(REFUSED), "JSON-RPC error -32099"),
                                         (Resp({"result": []}), "empty"),
                                         (Resp({"result": [{"ThmCode": 1, "subject": []}]}), "empty")])
def test_no_subject_list_is_a_failure_never_an_empty_full_list(monkeypatch, nav, reason):
    use(monkeypatch, real_site(lambda k, c: nav if k == "nav" else None))
    got = S.by_subject({})
    assert not got.complete and got.failed == {"the subject list": reason} and not got.rows


def test_named_tables(monkeypatch):
    site = use(monkeypatch, real_site(lambda k, c: Resp({"result": FIX["A0207"]}) if c == "A0207" else None))
    got = S.by_table({"A0207", "NOSUCH"}, {})
    assert set(got.rows) == {"A0207"} and got.failed == {"NOSUCH": "Search has no such table"}
    assert ("nav", None) not in site.asked
    # Search gives another table than the one that was asked for: that is not an answer
    use(monkeypatch, real_site(lambda k, c: Resp({"result": FIX["sbj91"][:1]})))
    got = S.by_table({"A0207"}, {})
    assert not got.rows and got.failed == {"A0207": "Search has no such table"}


def test_dimensions_of_a_real_table():
    # ReadDataset A0207, 2026-12-24: id = STATISTIC, C02199V02655, C02076V03371, TLIST(A1)
    assert S.dimensions(FIX["A0207"][0]) == {"STATISTIC", "C02199V02655", "C02076V03371"}
    assert S.dimensions({}) == S.dimensions({"classification": []}) == frozenset()


# ---- the ingester's catalogue -----------------------------------------------------------------

@pytest.fixture
def job(tmp_path, monkeypatch):
    from jobs import ingest_cso_ireland as m
    monkeypatch.setattr(m, "OUT", str(tmp_path))
    monkeypatch.setattr(m, "CATALOG_FILE", str(tmp_path / "_catalog.json"))
    return m, tmp_path / "_catalog.json"


def test_the_ingester_writes_a_full_list(job, monkeypatch):
    m, path = job
    use(monkeypatch, real_site())
    cat = m.build_catalog()
    assert json.loads(path.read_text(encoding="utf-8")) == cat and len(cat) > 56
    assert set(cat[0]) == {"MtrCode", "MtrTitle", "SbjCode", "SbjValue", "ThmCode", "ThmValue", "PrcCode",
                           "FrqCode", "Archived"}


def test_the_ingester_keeps_no_list_with_a_hole(job, monkeypatch):
    m, path = job
    path.write_text('[{"MtrCode": "OLD"}]')
    use(monkeypatch, real_site(lambda k, c: Resp({}, 500) if c == 95 else None))
    assert m.build_catalog(refresh=True) == []
    assert path.read_text() == '[{"MtrCode": "OLD"}]'


# ---- a whole pass -----------------------------------------------------------------------------

D1 = "2026-09-01T11:00:00"
OLD = {"LISTED1": "2020-01-01T11:00:00Z"}


def row(m, sbj, when=D1, cls=("C1",)):
    return {"MtrCode": m, "SbjCode": sbj, "SbjValue": f"S{sbj}", "RlsLiveDatetimeFrom": when,
            "classification": [{"ClsCode": c} for c in cls]}


def body(m, dims=("C1",)):
    return [(":".join([f"CSO:{m}", f"STATISTIC={m}S", *(f"{d}=a" for d in dims)]), dt.date(2025, 12, 31), 1.0)]


class Pass:
    """LISTED1/2 are in ReadCollection. ONLY1 (subject 1) and ONLY2 (subject 2) are in Search alone."""

    def __init__(self, tmp_path, monkeypatch):
        self.dir, self.mp, self.pulled = tmp_path, monkeypatch, []
        monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
        monkeypatch.delenv("CSO_ONLY_MATRICES", raising=False)
        monkeypatch.setattr(cso.config, "source_dir", lambda s: str(tmp_path))
        self.listing = {"LISTED1": D1 + "Z", "LISTED2": D1 + "Z"}
        self.rows = {1: [row("LISTED1", 1), row("ONLY1", 1)], 2: [row("LISTED2", 2), row("ONLY2", 2)]}
        self.held = ["LISTED1", "LISTED2", "ONLY1", "ONLY2"]
        self.bodies, self.say = {}, None
        self.catalogue([r for v in self.rows.values() for r in v])

    def catalogue(self, rows):
        (self.dir / "_catalog.json").write_text(json.dumps([S.catalogue_row(r) for r in rows]))

    def cursor(self, stamps):
        (self.dir / "_collupd.json").write_text(json.dumps(stamps, sort_keys=True))

    def store(self, sbj, keys):
        pq.write_table(pa.table({"series_key": keys, "value": [0.5] * len(keys),
                                 "obs_date": pa.array([dt.date(2020, 12, 31)] * len(keys), pa.date32())}),
                       str(self.dir / f"{sbj}_S{sbj}.parquet"))

    def run(self, only=None):
        nav = [{"ThmCode": 1, "subject": [{"SbjCode": s, "product": [{"PrcReleaseCount": len(v)}]}
                                          for s, v in self.rows.items()]}]
        self.site = use(self.mp, Site(nav, self.rows, self.say))
        self.mp.setattr(cso, "_collection_updates", lambda epoch, timeout=300: (dict(self.listing), None))
        if only is not None:
            self.mp.setenv("CSO_ONLY_MATRICES", only)
        if not (self.dir / "_held.json").exists():
            (self.dir / "_held.json").write_text(json.dumps(self.held))
        self.pulled = []

        def fetch(m):
            self.pulled.append(m)
            return self.bodies.get(m, body(m)), getattr(self, "outcome", {}).get(m, "ok")
        self.mp.setattr(cso, "_ingester", lambda: types.SimpleNamespace(fetch_table_detailed=fetch))
        res = cso.update(types.SimpleNamespace(config={}, key="cso/_all"), None)
        path = self.dir / "_collupd.json"
        self.after = json.loads(path.read_text()) if path.exists() else None
        return res

    def current(self):
        return {"LISTED1": D1 + "Z", "LISTED2": D1 + "Z", "ONLY1": D1, "ONLY2": D1}


@pytest.fixture
def p(tmp_path, monkeypatch):
    return Pass(tmp_path, monkeypatch)


def test_a_table_that_only_search_shows_is_pulled(p):
    res = p.run()
    assert sorted(p.pulled) == ["LISTED1", "LISTED2", "ONLY1", "ONLY2"] and res.status == "ok", res.error
    assert p.after == p.current()


def test_everything_current_is_no_change(p):
    p.cursor(p.current())
    res = p.run()
    assert p.pulled == [] and res.status == "no_change", res.error
    assert p.after == p.current()


FAILS = {"refused as since September": (lambda k, c: Resp(REFUSED), "JSON-RPC error -32099"),
         "no subject list": (lambda k, c: Resp({}, 500) if k == "nav" else None, "the subject list"),
         "one subject": (lambda k, c: Resp({}, 500) if c == 2 else None, "(HTTP 500): 2"),
         "one short subject": (lambda k, c: Resp({"result": [row("LISTED2", 2)]}) if c == 2 else None, SHORT)}


@pytest.mark.parametrize("name", FAILS)
def test_a_failed_search_is_never_ok_nor_no_change(p, name):
    p.say, reason = FAILS[name]
    p.cursor(p.current())
    res = p.run()
    assert p.pulled == [] and res.status == "partial", res.error
    assert "Search by subject" in res.error and reason in res.error, res.error
    assert p.after == p.current(), "a table that this run could not see keeps its place in the cursor"
    assert not health._deferral_only([{"status": "partial", "last_error": res.error}]), "a failure, not a backlog"


def test_one_failed_subject_stops_only_its_own_unlisted_tables(p):
    before = {r["MtrCode"] for v in p.rows.values() for r in v}
    p.say = FAILS["one subject"][0]
    res = p.run()
    assert sorted(p.pulled) == ["LISTED1", "LISTED2", "ONLY1"] and res.status == "partial", (p.pulled, res.error)
    assert "ONLY2" not in p.after
    assert {t["MtrCode"] for t in json.loads((p.dir / "_catalog.json").read_text())} == before
    assert "ONLY2" in json.loads((p.dir / "_held.json").read_text())


def test_a_listed_table_that_a_full_search_lacks_shows_a_hole_in_the_subject_list(p):
    p.listing["LISTED9"] = D1 + "Z"
    p.cursor({**p.current(), "LISTED9": D1 + "Z"})
    res = p.run()
    assert res.status == "partial" and "not 1 listed ones: LISTED9" in res.error, res.error


def test_a_held_table_that_no_list_shows_is_kept_and_not_a_failure(p, capsys):
    p.held.append("NOWHERE")
    p.cursor({**p.current(), "NOWHERE": D1})
    res = p.run()
    assert res.status == "no_change" and p.after["NOWHERE"] == D1, res.error
    assert "NOWHERE" in json.loads((p.dir / "_held.json").read_text())
    assert "in no list of CSO: NOWHERE" in capsys.readouterr().out


def test_a_table_new_in_search_gets_its_subject_and_a_known_one_keeps_its_own(p):
    p.catalogue([row("LISTED1", 7)])                 # the store has it in subject 7
    p.run()
    assert set(cso._stored_dims(str(p.dir / "7_S7.parquet"))) == {"LISTED1"}
    assert set(cso._stored_dims(str(p.dir / "1_S1.parquet"))) == {"ONLY1"}
    cat = json.loads((p.dir / "_catalog.json").read_text())
    assert [t["SbjCode"] for t in cat if t["MtrCode"] == "LISTED1"] == [7] and len(cat) == 4


# ---- a targeted run ---------------------------------------------------------------------------

def test_a_targeted_run_that_loads_nothing_leaves_the_cursor_as_it_is(p):
    """Search refuses, so the named table is not found; three others wait. The old code wrote ALL dates."""
    p.cursor(OLD)
    before = (p.dir / "_collupd.json").read_bytes()
    p.say = FAILS["refused as since September"][0]
    res = p.run(only="ONLY1")
    assert p.pulled == [] and (p.dir / "_collupd.json").read_bytes() == before
    assert res.status == "partial" and "ONLY1" in res.error and "Search by table" in res.error, res.error


def test_a_targeted_run_moves_only_its_own_table_and_is_partial(p):
    p.cursor(OLD)
    res = p.run(only="ONLY1")
    assert p.pulled == ["ONLY1"] and p.after == {**OLD, "ONLY1": D1}
    assert res.status == "partial" and "2 deferred by budget" in res.error and "LISTED2" in res.error, res.error
    assert p.site.asked == [("MtrCode", "ONLY1")], "a named table needs no full list"
    p.mp.delenv("CSO_ONLY_MATRICES")
    assert p.run().status == "ok" and sorted(p.pulled) == ["LISTED1", "LISTED2", "ONLY2"]


def test_a_named_table_that_we_do_not_hold_is_pulled(p):
    """The 27 tables with a catalogue row and no stored row (R510)."""
    p.held.remove("ONLY2")
    p.cursor({k: v for k, v in p.current().items() if k != "ONLY2"})
    assert p.run().status == "no_change" and p.pulled == [], "a normal run cannot know it"
    res = p.run(only="ONLY2")
    assert p.pulled == ["ONLY2"] and p.after["ONLY2"] == D1 and res.status == "ok", res.error


def test_a_named_table_that_cso_does_not_have_is_named(p, capsys):
    p.cursor(p.current())
    res = p.run(only="NOSUCH,ONLY1")
    assert res.status == "partial" and "(Search has no such table): NOSUCH" in res.error, res.error
    out = capsys.readouterr().out
    assert "NOSUCH: named, NOT pulled - no list of CSO shows it" in out
    assert f"ONLY1: named, NOT pulled - our copy is of its last release, {D1}" in out


def test_a_value_that_names_no_table_is_partial(p):
    p.cursor(OLD)
    res = p.run(only=" , ")
    assert res.status == "partial" and "names no table" in res.error and p.site.asked == [], res.error
    assert p.after == OLD


# ---- a table of spans (jobs/cso_span_tables.tsv) -----------------------------------------------

def _spans(p, m="ONLY1"):
    p.mp.setattr(cso, "SPAN_TABLES", frozenset({m}))
    p.bodies[m] = [(f"{k}:PERIOD=2016-2021", d, v) for k, d, v in body(m)]


def test_a_span_table_that_was_skipped_before_is_asked_for_until_it_is_held(p):
    """Its cursor moved when it was skipped, so CSO's release alone would never bring it back."""
    p.held.remove("ONLY1")
    p.cursor(p.current())
    assert p.run().status == "no_change" and p.pulled == [], "any other table waits for its next release"
    _spans(p)
    res = p.run()
    assert p.pulled == ["ONLY1"] and res.status == "ok", res.error
    assert pq.read_table(str(p.dir / "1_S1.parquet"))["series_key"].to_pylist() == ["CSO:ONLY1:STATISTIC=ONLY1S:C1=a:PERIOD=2016-2021"]
    assert p.run().status == "no_change" and p.pulled == [], "it is held now"


def test_the_span_in_a_key_is_no_dimension_and_only_in_a_span_table(p):
    _spans(p)
    assert p.run().status == "ok"
    p.cursor(OLD)
    p.mp.setattr(cso, "SPAN_TABLES", frozenset())
    res = p.run()
    assert res.status == "partial" and "ONLY1: other dimensions than CSO lists, not stored" in res.error, res.error


# ---- the five half-year tables wait for the repair of their dates --------------------------------

def _half(p, sbj=1, name=None, months=(1, 4), m="ONLY1"):
    p.mp.setattr(cso, "HALF_YEAR_TABLES", {m: name or f"{sbj}_S{sbj}"})
    keys = [f"CSO:{m}:STATISTIC={m}S:C1=a"] * len(months) + ["CSO:ONLY11:STATISTIC=S:C1=a", "CSO:LISTED1:STATISTIC=S:C1=a"]
    days = [dt.date(2020, x, 1) for x in months] + [dt.date(2020, 4, 1)] * 2
    path = p.dir / f"{name or f'{sbj}_S{sbj}'}.parquet"
    pq.write_table(pa.table({"series_key": keys, "obs_date": pa.array(days, pa.date32()), "value": [0.5] * len(keys)}), str(path))
    return path


def test_a_half_year_table_with_april_rows_is_not_asked_not_stored_and_named(p, capsys):
    path = _half(p)
    before = [r for r in pq.read_table(str(path)).to_pylist() if ":ONLY1:" in r["series_key"]]
    res = p.run()
    assert sorted(p.pulled) == ["LISTED1", "LISTED2", "ONLY2"], "no request for it, and the others go on"
    assert res.status == "partial" and "ONLY1: 1_S1.parquet has second half-years at 1 April" in res.error, res.error
    assert "ONLY1" not in p.after and "[cso] ONLY1: HELD" in capsys.readouterr().out
    assert [r for r in pq.read_table(str(path)).to_pylist() if ":ONLY1:" in r["series_key"]] == before


def test_after_the_repair_it_loads_with_no_change_of_the_code(p):
    """The April rows of ONLY11 and LISTED1 are other tables: they hold nothing."""
    _half(p, months=(1, 7))
    res = p.run()
    assert "ONLY1" in p.pulled and res.status == "ok" and p.after == p.current(), res.error


def test_a_half_year_table_that_moved_is_held_by_its_old_file(p):
    _half(p, name="9_Old")
    res = p.run()
    assert "ONLY1" not in p.pulled and "9_Old.parquet has" in res.error, res.error


def test_a_half_year_table_whose_new_file_has_april_is_held_too(p):
    _half(p)
    p.mp.setattr(cso, "HALF_YEAR_TABLES", {"ONLY1": "9_Old"})
    assert "1_S1.parquet has" in p.run().error and "ONLY1" not in p.pulled


def test_a_file_that_cannot_be_read_holds_the_table(p):
    p.mp.setattr(cso, "HALF_YEAR_TABLES", {"ONLY1": "9_Old"})
    (p.dir / "9_Old.parquet").write_bytes(b"no parquet")
    res = p.run()
    assert "ONLY1" not in p.pulled and "9_Old.parquet not read" in res.error and "ONLY1" not in p.after, res.error


def test_the_alarm_of_the_pass_is_not_taken_for_a_bad_file(p):
    class UnitTimeout(Exception):
        pass

    def slow(*a, **k):
        raise UnitTimeout()
    _half(p)
    p.mp.setattr(cso.blob, "iter_batches", slow)
    with pytest.raises(UnitTimeout):
        cso._held_for_repair(str(p.dir), "1_S1", "ONLY1")


def test_the_five_tables_and_no_other():
    assert cso.HALF_YEAR_TABLES == {**dict.fromkeys(("HMAA01", "HMAA03", "HMAA04", "HMAA05"), "23_Housing_&_Households"),
                                    "RIH02": "43_Residential_Tenancies_Board"}


# ---- the dimensions ---------------------------------------------------------------------------

@pytest.mark.parametrize("dims", [(), ("C1", "TLIST(A1)"), ("C2",)])
def test_a_pulled_table_with_other_dimensions_is_not_stored(p, dims):
    p.bodies["ONLY1"] = body("ONLY1", dims)
    res = p.run()
    assert res.status == "partial" and "ONLY1: other dimensions than CSO lists, not stored" in res.error, res.error
    assert "ONLY1" not in p.after and set(cso._stored_dims(str(p.dir / "1_S1.parquet"))) == {"LISTED1"}


@pytest.mark.parametrize("bad", ["CSO:ONLY1:STATISTIC=S:C1=a:TLIST(A1)=2011", "CSO:ONLY1:STATISTIC=S"])
def test_a_stored_table_with_other_dimensions_is_named(p, bad):
    """Both shapes found on 2026-12-24: time in the key, and a lost dimension. ONLY1 is not pulled in this run."""
    p.store(1, ["CSO:ONLY1:STATISTIC=S:C1=a", bad, "CSO:LISTED1:STATISTIC=x=y:C1=b"])
    p.cursor({**p.current(), **OLD})
    res = p.run()
    assert p.pulled == ["LISTED1"] and p.after["LISTED1"] == D1 + "Z", "the load itself goes on"
    assert res.status == "partial" and "1 stored tables" in res.error and "lists: ONLY1" in res.error, res.error


def test_right_dimensions_are_not_named(p):
    p.store(1, ["CSO:LISTED1:STATISTIC=x=y:C1=b", "CSO:STRANGER:STATISTIC=S:ODD=1", "CSO:ONLY1:C1=a:STATISTIC=S"])
    res = p.run()
    assert res.status == "ok", res.error


def test_a_subject_file_that_cannot_be_read_is_named(p, monkeypatch):
    monkeypatch.setattr(cso, "_stored_dims", lambda path: (_ for _ in ()).throw(OSError("gone")))
    res = p.run()
    assert res.status == "partial" and "1_S1: stored dimensions not read (OSError)" in res.error, res.error
    assert p.after == p.current()


# ---- one clock for the whole pass ----------------------------------------------------------------

class Clock:
    """Minutes that pass only when a list or a table is asked."""
    def __init__(self, p, collection=0.0, search=0.0, table=0.0):
        self.now, self.p, self.at_table = 0.0, p, []
        p.mp.setattr(cso.cso_search.time, "monotonic", lambda: self.now * 60)       # the time module is one for all

        def say(kind, code):
            self.now += search
        p.say = say
        real = p.mp.setattr

        def patch(where, name, value, *a, **k):
            if name == "_collection_updates":
                return real(where, name, lambda *x, **y: (self.tick(collection), value(*x, **y))[1], *a, **k)
            if name == "_ingester":
                def ing():
                    i = value()
                    get = i.fetch_table_detailed
                    i.fetch_table_detailed = lambda m: (self.at_table.append(self.now), get(m), self.tick(table))[1]
                    return i
                return real(where, name, ing, *a, **k)
            return real(where, name, value, *a, **k)
        p.mp = types.SimpleNamespace(setattr=patch, setenv=p.mp.setenv, delenv=p.mp.delenv)

    def tick(self, minutes):
        self.now += minutes


def test_a_slow_search_leaves_less_time_for_the_tables(p):
    """Seven minutes a table: three start in 20 minutes when the lists are quick, and two after a Search of 9."""
    p.rows, p.held = {1: [row(f"T{i}", 1) for i in range(6)]}, [f"T{i}" for i in range(6)]
    p.listing = {f"T{i}": D1 + "Z" for i in range(6)}
    Clock(p, table=7)
    p.run()
    assert len(p.pulled) == 3
    (p.dir / "_collupd.json").unlink()
    c = Clock(p, search=4.5, table=7)                       # the subject list and one subject: 9 minutes
    res = p.run()
    assert len(p.pulled) == 2 and max(c.at_table) < cso.BUDGET_MIN and res.status == "partial"
    assert set(p.after) == set(p.pulled), "the marks of the tables that were loaded are kept"


def test_a_search_that_uses_its_time_is_cut_named_and_the_tables_still_go(p):
    p.rows = {i: [row(f"T{i}", i)] for i in range(30)}
    p.held, p.listing = [f"T{i}" for i in range(30)], {f"T{i}": D1 + "Z" for i in range(30)}
    c = Clock(p, search=1, table=1)
    res = p.run()
    assert res.status == "partial" and "of 30 not read (not asked: 10 min spent)" in res.error, res.error
    assert c.at_table and 10 <= c.at_table[0] <= 13 and len(p.pulled) >= 7
    assert set(p.after) == set(p.pulled)


def test_a_late_search_gets_half_of_what_is_left(p):
    p.rows = {i: [row(f"T{i}", i)] for i in range(30)}
    p.held, p.listing = [f"T{i}" for i in range(30)], {f"T{i}": D1 + "Z" for i in range(30)}
    c = Clock(p, collection=12, search=1, table=1)           # 8 minutes left: 4 for Search, the rest for tables
    res = p.run()
    assert "not asked: 4 min spent" in res.error and 16 <= c.at_table[0] <= 18 and len(p.pulled) >= 2, res.error


def test_the_whole_time_gone_before_the_search_is_partial_by_name_and_keeps_the_marks(p):
    p.cursor({**OLD, "ONLY1": D1})
    before = json.loads((p.dir / "_collupd.json").read_text())
    Clock(p, collection=21)
    res = p.run()
    assert p.pulled == [] and res.status == "partial" and "not asked: 0 min spent" in res.error, res.error
    assert p.after == before


def test_a_search_that_hangs_past_its_time_keeps_the_marks_too(p):
    """One request can hang for minutes after the last look at the clock: nothing is loaded, nothing is lost."""
    p.cursor({**OLD, "ONLY1": D1})
    before = json.loads((p.dir / "_collupd.json").read_text())
    Clock(p, search=25)
    res = p.run()
    assert p.pulled == [] and res.status == "partial" and "Search by subject" in res.error, res.error
    assert p.after == before
