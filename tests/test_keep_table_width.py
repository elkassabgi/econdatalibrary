"""A table that is stored whole is never asked with one value a dimension when it grows over the cell limit.

The nine fetchers of the PxWeb family and dst take one value of each dimension for a request over their limit. A table
that was stored whole and grew over it then got ONE series for the new periods; the others stopped, and the last date of
the table moved on, so they were never asked again. Here the real update() of each fetcher runs over a real store in a
tmp folder; only the publisher's answers are faked, and the fake answers exactly the cells that a request selects.

The table: REG (12 regions) x SEX (3) = 36 series a period, yearly. The limit is 40 cells: one period fits, two do not."""
from __future__ import annotations

import datetime as dt
import itertools
import json
import os
import sys
import types

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from updater.errors import DefinitiveError, TransientError  # noqa: E402
from updater.strategies.fetchers import _common  # noqa: E402
from updater.strategies.fetchers import (_table_width as W, bfs, dst, hagstofa, scb, ssb, stat_estonia,  # noqa: E402
                                         stat_latvia, stat_slovenia, statfin)

Y = dt.date.today().year
REG, SEX = [f"r{i}" for i in range(1, 13)], ["1", "2", "3"]
OLD, NEW = [Y - 5, Y - 4, Y - 3], [Y - 2, Y - 1]
DAY = lambda y: dt.date(y, 12, 31)  # noqa: E731


class Pub:
    """The publisher: its regions, its years, and each request it got as {dimension: values}."""

    def __init__(self, reg=REG, years=tuple(OLD + NEW), refuse_after=None, first=None):
        """`first`: {year: series that have a number then}; the other cells of the year are empty."""
        self.reg, self.years, self.asked, self.refuse_after = list(reg), [str(y) for y in years], [], refuse_after
        self.first = first or {}

    def variables(self, tcode):
        return [{"code": "REG", "text": "REG", "values": self.reg, "valueTexts": self.reg},
                {"code": "SEX", "text": "SEX", "values": SEX, "valueTexts": SEX},
                {"code": tcode, "text": tcode, "values": self.years, "valueTexts": self.years, "time": True}]

    def answer(self, sel):
        """json-stat2 for [(code, values)], or None when it refuses."""
        self.asked.append({c: list(v) for c, v in sel})
        if self.refuse_after is not None and len(self.asked) > self.refuse_after:
            return None
        ids = [c for c, _ in sel]
        cells = list(itertools.product(*[v for _, v in sel]))
        at = {c: i for i, c in enumerate(ids)}
        year = next(i for i, c in enumerate(ids) if c not in ("REG", "SEX"))

        def number(i, cell):
            n = self.first.get(int(cell[year]))
            return None if n is not None and self.reg.index(cell[at["REG"]]) * 3 + SEX.index(cell[at["SEX"]]) >= n else 1.0 + i
        return {"class": "dataset", "id": ids, "size": [len(v) for _, v in sel],
                "value": [number(i, c) for i, c in enumerate(cells)],
                "role": {"time": [ids[-1]]},
                "dimension": {c: {"label": c, "category": {"index": {x: i for i, x in enumerate(v)},
                                                           "label": {x: x for x in v}}} for c, v in sel}}

    def px(self, body):
        return self.answer([(q["code"], q["selection"]["values"]) for q in body["query"]])

    def widths(self):
        """(series asked, years asked) of each request."""
        return [(len(a["REG"]) * len(a["SEX"]), next(v for c, v in a.items() if c not in ("REG", "SEX")))
                for a in self.asked]


# source -> (module, store file, key prefix, name in the tally)
SRC = {
    "scb": (scb, "AM", "AM:T1", "AM/T1"),
    "ssb": (ssb, "grp_Aa", "SSB:AaOne", "AaOne"),
    "statfin": (statfin, "aaa", "aaa:11a.px", "aaa:11a.px"),
    "hagstofa": (hagstofa, "Db", "ICE:Db:f:T1.px", "ICE:Db:f:T1.px"),
    "dst": (dst, "FOLK", "DST:FOLK1", "FOLK1"),
    "stat_estonia": (stat_estonia, "maj", "EE:maj:T1.PX", "EE:maj:T1.PX"),
    "stat_latvia": (stat_latvia, None, "LV:DB:G:T1", "LV:DB:G:T1"),
    "stat_slovenia": (stat_slovenia, "AAA", "SI:AAA01S", "AAA01S"),
    "bfs": (bfs, "bfs", "BFS:T1", "T1"),
}


class Env:
    def __init__(self, source, tmp, mp):
        self.source, self.tmp, self.mp = source, tmp, mp
        self.m, self.file, self.prefix, self.name = SRC[source]
        if source == "stat_latvia":
            self.file = stat_latvia._group_filename("DB", "G/T1").replace(".parquet", "")
            assert stat_latvia._table_prefix("DB", "G/T1") == self.prefix
        self.path = tmp / f"{self.file}.parquet"

    def key(self, r, s):
        return f"{self.prefix}:REG={r}:SEX={s}"

    def store(self, full, one=(), reg=REG):
        rows = [(self.key(r, s), DAY(y), 5.0) for y in full for r in reg for s in SEX]
        rows += [(self.key(REG[0], SEX[0]), DAY(y), 5.0) for y in one]
        pq.write_table(pa.table({"series_key": [r[0] for r in rows], "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                                 "value": pa.array([r[2] for r in rows], pa.float64())}), self.path)

    def held(self):
        """{year: series stored}"""
        out: dict = {}
        for r in pq.read_table(self.path).to_pylist():
            out.setdefault(r["obs_date"].year, set()).add(r["series_key"])
        return {y: len(k) for y, k in sorted(out.items())}

    def run(self, pub, limit=40):
        m, mp, src = self.m, self.mp, self.source
        limits = m.ing if src == "dst" else m
        t = {"scb": "Tid", "ssb": "Tid", "dst": "Tid", "stat_slovenia": "LETO", "bfs": "Jahr", "stat_estonia": "Aasta"}.get(src, "TIME")
        meta = {"title": "t", "variables": pub.variables(t)}
        if src == "stat_estonia":
            ing = m._ingester()
            ing.BASE, limits = "https://x", ing
            mp.setattr(m, "_ingester", lambda: ing)
            mp.setattr(m, "OPERATOR_ACTIVATED_ON", None, raising=False)
        mp.setattr(limits, "MAX_CELLS", limit)
        mp.setattr(m, "RATE", 0, raising=False)
        if src == "stat_slovenia":
            mp.setattr(m, "_out_dir", lambda: str(self.tmp))
            mp.setattr(m, "_load_catalog", lambda out_dir: ["AAA01S.px"])
            mp.setattr(m, "_get_meta", lambda sess, tid: meta)
            mp.setattr(m, "_post_query", lambda sess, tid, body: pub.px(body))
            cat = [{"id": "AAA01S.px"}]
        elif src == "scb":
            mp.setattr(m, "_get_meta", lambda sess, url: (meta, False))
            mp.setattr(m, "_post_data", lambda sess, url, body: (lambda a: (a, a is None))(pub.px(body)))
            cat = [{"path": "AM/T1"}]
        elif src == "ssb":
            mp.setattr(m, "_get_meta", lambda sess, tid: meta)
            mp.setattr(m, "_post_data", lambda sess, tid, body: pub.px(body))
            mp.setattr(m, "_group_of", lambda tid: tid[:2])
            cat = [{"id": "AaOne"}]
        elif src == "bfs":
            mp.setattr(m, "_get_json", lambda sess, url: [{"dbid": "T1", "text": "x"}] if url.rstrip("/") == m.BASE_EN.rstrip("/") else meta)
            mp.setattr(m, "_post_json", lambda sess, url, body: pub.px(body))
            cat = [{"dbid": "T1", "text": "x"}]
        elif src == "dst":
            mp.setattr(m, "_fetch_catalog", lambda tries=4: [{"id": "FOLK1", "updated": "2026-12-01"}])
            mp.setattr(m.ing, "RATE", 0)
            mp.setattr(m.ing, "get_json", lambda url, retries=3: {"variables": [
                {"id": v["code"], "time": bool(v.get("time")), "values": [{"id": x} for x in v["values"]]} for v in meta["variables"]]})
            mp.setattr(m.ing, "post_json", lambda url, body, retries=3: (lambda a: a and {"dataset": {
                "dimension": {**a["dimension"], "id": a["id"], "size": a["size"], "role": a["role"]}, "value": a["value"]}})(
                pub.answer([(v["code"], v["values"]) for v in body["variables"]])))
            (self.tmp / m.MANIFEST_NAME).write_text(json.dumps({"tables": {"FOLK1": "2026-11-01"}}), encoding="utf-8")
            cat = []
        elif src == "statfin":
            mp.setattr(m, "_crawl_catalog", lambda sess: [{"path": "aaa/11a.px"}])
            mp.setattr(m, "_get_meta", lambda sess, path, base=None: meta)
            mp.setattr(m, "_post_data", lambda sess, path, body, base=None: pub.px(body))
            cat = []
        elif src == "stat_latvia":
            mp.setattr(m, "_get", lambda sess, url: meta)
            mp.setattr(m, "_post", lambda sess, url, body: pub.px(body))
            cat = [{"db": "DB", "path": "G/T1", "id": "T1", "text": "x"}]
        elif src == "hagstofa":
            mp.setattr(m, "_load_catalog", lambda: [{"db": "Db", "path": "f/T1.px", "id": "T1.px", "text": "x"}])
            mp.setattr(m, "_get_meta", lambda sess, url: meta)
            mp.setattr(m, "_post_data", lambda sess, url, body: pub.px(body))
            cat = []
        else:
            mp.setattr(m, "_get_meta", lambda sess, url: meta)
            mp.setattr(m, "_post_data", lambda sess, url, body: pub.px(body))
            cat = [{"path": "maj/T1.PX"}]
        (self.tmp / "_catalog.json").write_text(json.dumps(cat), encoding="utf-8")
        return m.update(types.SimpleNamespace(config={}, key=f"{src}/_all"), None)


@pytest.fixture(params=sorted(SRC))
def env(request, tmp_path, monkeypatch):
    for k in ("AQUEDUCT_BACKEND", "AQUEDUCT_BUDGET_MIN_OVERRIDE", "STAT_LATVIA_ONLY_GROUPS"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(W, "PUBLISHER_CELLS", {})
    m = SRC[request.param][0]
    monkeypatch.setattr(m, "_WIDTH", W.Width(m._WIDTH.source))        # what one test read is not left for the next file
    monkeypatch.setattr(m.config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(m.time, "sleep", lambda s: None)
    return Env(request.param, tmp_path, monkeypatch)


FULL = {y: 36 for y in OLD}


def test_a_table_that_grew_over_the_limit_goes_on_whole(env):
    env.store(OLD)
    pub = Pub()
    res = env.run(pub)
    assert env.held() == {**FULL, **{y: 36 for y in NEW}}, (res.status, res.error, pub.widths())
    assert all(n == 36 for n, _ in pub.widths()), pub.widths()


def test_the_gap_behind_a_row_of_one_series_is_asked_again(env):
    env.store(OLD, one=NEW)
    pub = Pub()
    res = env.run(pub)
    assert env.held() == {**FULL, **{y: 36 for y in NEW}}, (res.status, res.error, pub.widths())


def test_one_period_over_the_limit_comes_in_blocks(env):
    env.store(OLD)
    pub = Pub()
    res = env.run(pub, limit=30)
    assert env.held() == {**FULL, **{y: 36 for y in NEW}} and res.status != "partial", (res.status, res.error)
    assert all(n * len(years) <= 30 and len(years) == 1 for n, years in pub.widths()), pub.widths()


@pytest.mark.parametrize("n", [0, 1, 2, 3])
def test_a_block_that_does_not_come_stores_no_half_period(env, n):
    env.store(OLD)
    res = env.run(Pub(refuse_after=n), limit=30)
    assert env.held() == FULL and res.status == "partial", (env.held(), res.status, res.error)
    env.run(Pub(), limit=30)                                       # and the whole of it comes later
    assert env.held() == {**FULL, **{y: 36 for y in NEW}}


def test_the_periods_that_do_not_fit_come_in_later_passes(env, monkeypatch):
    env.store(OLD)
    monkeypatch.setattr(W, "PERIOD_PARTS", 2)
    res = env.run(Pub(), limit=30)
    assert res.status == "partial" and "newer period(s) not asked yet" in res.error, (res.status, res.error)
    assert env.held() == {**FULL, NEW[0]: 36}, env.held()          # one period in each pass, never a half one
    env.run(Pub(), limit=30)
    assert env.held() == {**FULL, **{y: 36 for y in NEW}}, env.held()
    pub = Pub()
    env.run(pub, limit=30)                                         # nothing newer: no blocks for the last period again
    assert len(pub.asked) <= 1, pub.widths()


def test_the_large_tables_of_one_pass_have_one_limit_together(monkeypatch, tmp_path):
    """The rows of a pass are held together until the merge. The first table always has room, whatever its size."""
    monkeypatch.setattr(W.config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(W, "PERIOD_CELLS", 10)
    w = W.Width("scb")
    keys = {f"{t}:A={a}": dt.date(2020, 1, 1) for t in "tu" for a in "123456"}
    dates = {}
    w.read(keys, lambda k: k[0], dates)
    v = [{"code": "A", "values": list("123456")}, {"code": "T", "values": ["2020", "2021"]}]
    q = [{"code": "A", "selection": {"filter": "item", "values": ["1"]}}, {"code": "T", "selection": {"filter": "item", "values": ["2021"]}}]
    day = lambda c: dt.date(int(c), 1, 1)  # noqa: E731
    w.deadline = types.SimpleNamespace()
    assert len(w.plan("u", q, v, "T", day, 4)) == 2 and len(w.plan("t", q, v, "T", day, 4)) == 2        # no row of u came: no room taken
    w.older("t", [(f"t:A={a}", dt.date(2021, 1, 1), 1.0) for a in "123456"], None)
    assert w.rows_of_pass() == 6
    with pytest.raises(W.Later, match="has 6 of 10 for large tables"):
        w.plan("u", q, v, "T", day, 4)
    with pytest.raises(W.Later):
        w.plan("new", q, v, "T", day, 4)
    w.deadline = types.SimpleNamespace()                           # a later pass
    today = W.Width._today().isoformat()
    w._refused = {n: {"days": W.REFUSED_DAYS, "last": today} for n in ("no1", "no2")}
    for n in ("no1", "no2"):                                       # refused for days: they ask nothing and take no room
        with pytest.raises(W.Refused):
            w.plan(n, q, v, "T", day, 4)
    assert len(w.plan("new", q, v, "T", day, 4)) == 2
    assert len(w.plan("u", q, v, "T", day, 4)) == 2


def test_a_gap_of_many_periods_stays_below_the_same_limit(monkeypatch, tmp_path):
    monkeypatch.setattr(W.config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(W, "PERIOD_CELLS", 40)
    w = W.Width("scb")
    w.read({f"t:A={a}": dt.date(2000, 1, 1) for a in "123456"}, lambda k: "t", {})
    years = [str(y) for y in range(2000, 2020)]
    v = [{"code": "A", "values": list("123456")}, {"code": "T", "values": years}]
    q = [{"code": "A", "selection": {"filter": "item", "values": ["1"]}}, {"code": "T", "selection": {"filter": "item", "values": years}}]
    parts = w.plan("t", q, v, "T", lambda c: dt.date(int(c), 1, 1), 12)
    assert [len(p[1]["selection"]["values"]) for p in parts] == [2, 2, 2] and "14 newer" in w.left["t"]


def test_the_blocks_have_each_cell_once_and_are_as_few_as_they_can():
    w = W.Width("scb")
    lists = {"A": [f"a{i}" for i in range(613)], "B": [f"b{i}" for i in range(97)], "C": list("xyz")}
    b = w._cut(lists, 10_000)
    cells = [c for x in b for c in itertools.product(x["A"], x["B"], x["C"])]
    assert len(cells) == len(set(cells)) == 613 * 97 * 3 and all(len(x["A"]) * len(x["B"]) * len(x["C"]) <= 10_000 for x in b)
    assert len(b) == 19                                            # 178,383 cells: 18 is the least


def test_one_period_over_the_limit_of_a_pass_is_named_and_the_last_date_stays(env, monkeypatch):
    env.store(OLD)
    monkeypatch.setattr(W, "PERIOD_CELLS", 35)
    pub = Pub()
    if env.source in ("ssb", "stat_estonia", "stat_slovenia", "statfin"):      # not their higher limit here either
        assert not W.PUBLISHER_CELLS
    res = env.run(pub, limit=30)
    assert pub.asked == [], pub.widths()
    assert env.held() == FULL
    assert res.status == "partial" and f"{env.name}: 36 series held in the last full period, the request takes 1;" in res.error
    assert not any(str(d) > f"{Y - 3}-12-31" for d in (res.series_cursors or {}).values()), res.series_cursors


def test_the_publishers_higher_limit_is_used_for_such_a_table(env, monkeypatch):
    env.store(OLD)
    monkeypatch.setattr(W, "PUBLISHER_CELLS", {env.source: 1000})
    pub = Pub()
    env.run(pub, limit=30)
    assert env.held() == {**FULL, **{y: 36 for y in NEW}}
    assert len(pub.asked) == 1, pub.widths()


def test_a_table_that_lost_values_at_the_publisher_is_not_blocked(env):
    """20 of 36 series are gone there. It is asked with all that the publisher lists, and stored."""
    env.store(OLD)
    pub = Pub(reg=REG[:5])
    res = env.run(pub, limit=100)
    assert env.held() == {**FULL, **{y: 15 for y in NEW}}, (res.status, res.error)
    assert "a person decides" not in (res.error or "")


def test_a_table_that_was_always_one_series_stays_one_series(env):
    env.store([], one=OLD)
    pub = Pub()
    res = env.run(pub)
    assert env.held() == {y: 1 for y in OLD + NEW}, (res.status, res.error)
    if env.source != "stat_estonia":        # it asks each period whole and holds back series that the table never had
        assert all(n == 1 for n, _ in pub.widths())


def test_an_old_table_where_one_series_really_goes_on_is_not_changed_and_not_an_error(env):
    """The publisher itself has only one series for the newest years: the rows are asked again and nothing changes."""
    env.store(OLD, one=NEW)
    pub = Pub(reg=REG[:1])
    pub.variables = lambda t, real=pub.variables: [dict(v, values=["1"], valueTexts=["1"]) if v["code"] == "SEX" else v
                                                   for v in real(t)]
    before = env.held()
    res = env.run(pub)
    assert env.held() == before and res.status in ("ok", "no_change"), (res.status, res.error)


class Alone(Pub):
    """The publisher lists every cell; after the year `end` only the first series has values."""
    end = 0

    def answer(self, sel):
        a = super().answer(sel)
        names, first = [c for c, _ in sel], {"REG": REG[0], "SEX": SEX[0]}
        for i, cell in enumerate(itertools.product(*[v for _, v in sel])):
            c = dict(zip(names, cell))
            year = next(int(v) for k, v in c.items() if k not in first)
            if year > self.end and any(c[k] != v for k, v in first.items()):
                a["value"][i] = None
        return a


def test_one_series_that_goes_on_alone_is_never_held_up_by_a_long_gap(env):
    """The others ended 20 years ago: more periods than MAX_PARTS. The living one gets its row in the first pass."""
    end = Y - 20
    env.store([end - 1, end], one=range(end + 1, Y - 1))
    pub = Alone(years=range(end - 1, Y))
    pub.end = end
    res = env.run(pub)
    assert max(env.held()) == Y - 1, (res.status, res.error)
    if env.source != "stat_estonia":        # it sends all parts of a table before it looks at one
        assert len(pub.asked) <= 3 and "not asked yet" not in (res.error or ""), (pub.widths(), res.error)


def test_one_series_that_goes_on_alone_is_never_held_up_by_a_wide_period(env):
    """One period of the others is over the limit: it is named, and the living series goes on."""
    env.store([Y - 5, Y - 4], one=[Y - 3, Y - 2])
    pub = Alone(years=range(Y - 5, Y))
    pub.end = Y - 4
    res = env.run(pub, limit=30)
    assert max(env.held()) == Y - 1, (res.status, res.error)
    assert res.status == "partial" and "the gap of 35 series" in res.error, (res.status, res.error)


def test_a_part_that_is_refused_ends_the_table_with_no_gap_behind_it(env):
    if env.source == "stat_estonia" or env.source == "dst":
        pytest.skip("a table of these two is merged whole or not at all")
    env.store([Y - 5])
    pub = Pub(refuse_after=2)
    res = env.run(pub)
    got = env.held()
    years = sorted(got)
    assert set(got.values()) == {36} and years == list(range(Y - 5, years[-1] + 1)) and years[-1] < Y - 1, got
    assert res.status == "partial" and "parts not asked yet" in res.error, res.error


# ---- the rule itself ------------------------------------------------------------------------------------------------
def _q(reg, sex, years):
    return [{"code": c, "selection": {"filter": "item", "values": list(v)}} for c, v in (("REG", reg), ("SEX", sex), ("T", years))]


def _parse(c):
    return dt.date(int(c), 12, 31)


def test_at_most_max_parts_in_one_pass_and_the_rest_is_booked():
    w, years = W.Width("x"), [str(y) for y in range(1990, 2010)]
    w.held["t"] = 36
    parts = w.plan("t", _q(["r1"], ["1"], reversed(years)), Pub(years=years).variables("T"), "T", _parse, 40)
    assert [p[2]["selection"]["values"] for p in parts] == [[y] for y in years[:W.MAX_PARTS]]
    said = []
    w.book(types.SimpleNamespace(deferred_unit=said.append), "t")
    assert said == ["t: 8 newer period(s) not asked yet"] and not w.left


def test_a_request_that_takes_every_listed_value_is_never_stopped():
    """36 held, 15 left at the publisher, all 15 asked: sent as it is, whatever its size."""
    w, q = W.Width("x"), _q(REG[:5], SEX, ["2025"])
    w.held["t"] = 36
    assert w.plan("t", q, Pub(reg=REG[:5], years=["2025"]).variables("T"), "T", _parse, 10) == [q]


def _wide(keys):
    w = W.Width("x")
    w.read({k: DAY(2025) for k in keys}, lambda k: "T1", {"T1": DAY(2025)})
    return w


def test_a_dimension_held_at_one_value_keeps_it_and_the_others_are_asked_whole():
    """12 regions are held for the total of SEX alone, and a period with every value is over the limit: the 12 go on."""
    w = _wide([f"T1:REG={r}:SEX=2" for r in REG])
    var = Pub(reg=REG + ["new"], years=["2025"]).variables("T")
    parts = w.plan("T1", _q(["r1"], ["1"], ["2025"]), var, "T", _parse, 20)
    assert parts == [_q(REG + ["new"], ["2"], ["2025"])]
    newer = Pub(reg=REG + ["new"], years=["2025", "2026"]).variables("T"); parts = w.plan("T1", _q(["r1"], ["1"], ["2025", "2026"]), newer, "T", _parse, 12)
    assert [r for p in parts for r in p[0]["selection"]["values"]] == REG + ["new"] and len(parts) == 2
    assert all([x["selection"]["values"] for x in p[1:]] == [["2"], ["2026"]] for p in parts)      # SEX is still 2


def test_a_held_value_that_left_the_publisher_gives_the_fetchers_own_value():
    w = _wide([f"T1:REG={r}:SEX=gone" for r in REG])
    var = Pub(years=["2025"]).variables("T")
    assert w.plan("T1", _q(["r1"], ["1"], ["2025"]), var, "T", _parse, 20) == [_q(REG, ["1"], ["2025"])]


def test_a_table_with_the_time_dimension_in_its_keys_has_no_width():
    """Old rows whose date came from another dimension: `REG=r1:T=2007` is not a series."""
    w, q = _wide([f"T1:REG=r{y % 9 + 1}:SEX=1:T={y}" for y in range(1990, 2010)]), _q(["r1"], ["1"], ["2025"])
    assert w.held["T1"] == 20 and w.plan("T1", q, Pub(years=["2025"]).variables("T"), "T", _parse, 20) == [q]


def test_no_part_is_asked_after_one_that_did_not_come():
    w, answers = W.Width("x"), [["a"], None, ["c"]]
    assert w.more("t", [1, 2, 3], lambda q: answers[q - 1]) == ["a"] and w.left["t"] == "2 of 4 parts"


def test_a_stop_of_the_whole_pass_is_not_swallowed():
    class Stop(TransientError):
        pass

    def ask(q):
        raise Stop("Retry-After 3600")
    with pytest.raises(Stop):
        W.Width("x").more("t", [_q(["r1"], ["1"], ["2020"])], ask)


def test_the_last_full_period_needs_ten_series_that_end_together():
    w, d = W.Width("x"), {"t": DAY(2025)}
    last = {f"t:{i}": DAY(2023) for i in range(W.FULL_MIN - 1)}
    w.read({**last, "t:one": DAY(2025)}, lambda k: "t", d)
    assert d == {"t": DAY(2025)}
    w.read({**last, "t:more": DAY(2023), "t:one": DAY(2025)}, lambda k: "t", d)
    assert d == {"t": DAY(2023)} and w.held["t"] == W.FULL_MIN
    d = {"t": DAY(2025)}
    w.read({**last, "t:more": DAY(2023), "t:one": DAY(2025), "t:two": DAY(2025)}, lambda k: "t", d)
    assert d == {"t": DAY(2025)} and not w.newest, "two series that go on together are not the shape"
    assert w.held["t"] == len(w.keys["t"]) == W.FULL_MIN, "the width is that of the fuller of the two newest dates"
    w.read({**last, "t:more": DAY(2023), "t:one": DAY(2024), "t:two": DAY(2025)}, lambda k: "t", d)
    assert d == {"t": DAY(2023)} and w.newest == {"t": DAY(2025)}, "the one series changed on the way"


def test_the_gap_of_a_table_that_was_set_back_is_booked_when_a_period_is_too_large():
    w, said = _wide([f"T1:REG={r}:SEX={s}" for r in REG for s in SEX]), []
    w.newest["T1"] = DAY(2025)
    q = _q(["r1"], ["1"], ["2024", "2025"])
    assert w.plan("T1", q, Pub(years=["2024", "2025"]).variables("T"), "T", _parse, 20) == [q]
    w.book(types.SimpleNamespace(deferred_unit=said.append), "T1")
    assert said == ["T1: the gap of 36 series (one period is 36 cells, the limit 20) is not asked yet"]


def test_the_own_request_comes_first_and_counts_as_a_part():
    w, years = _wide([f"T1:REG={r}:SEX={s}" for r in REG for s in SEX]), [str(y) for y in range(2005, 2026)]
    w.newest["T1"] = DAY(2024)
    parts = w.plan("T1", _q(["r1"], ["1"], years), Pub(years=years).variables("T"), "T", _parse, 40)
    assert parts[0] == _q(["r1"], ["1"], ["2024", "2025"]) and len(parts) == W.MAX_PARTS
    assert parts[1] == _q(REG, SEX, ["2005"]) and w.left["T1"].startswith("10 newer")


def test_the_limits_never_go_under_the_fetchers_own():
    assert W.Width("ssb").limit(80_000) == 720_000 and W.Width("scb").limit(100_000) == 100_000
    assert W.Width("stat_slovenia").limit(100_000) == W.MOST_CELLS


def _another_table(env):
    """The store file holds another table, and nothing of T1."""
    other = env.prefix
    for a, b in (("T1", "T9"), ("AaOne", "AaTwo"), ("11a", "12a"), ("FOLK1", "FOLK9"), ("AAA01S", "AAA02S")):
        other = other.replace(a, b)
    assert other != env.prefix
    pq.write_table(pa.table({"series_key": [f"{other}:REG=r1:SEX=1"] * 2,
                             "obs_date": pa.array([DAY(OLD[0]), DAY(NEW[-1])], pa.date32()),
                             "value": pa.array([1.0, 2.0], pa.float64())}), env.path)


def _mine(pub):
    """The requests for T1: statfin asks the other table for its last period again."""
    return [w for w in pub.widths() if w != (1, [str(NEW[-1])])]


def _of_table(env):
    out: dict = {}
    for r in pq.read_table(env.path).to_pylist():
        if r["series_key"].startswith(env.prefix + ":"):
            out.setdefault(r["obs_date"].year, set()).add(r["series_key"])
    return {y: len(k) for y, k in sorted(out.items())}


def test_a_new_table_over_the_limit_comes_whole(env):
    _another_table(env)
    pub = Pub()
    res = env.run(pub)
    assert _of_table(env) == {y: 36 for y in OLD + NEW}, (res.status, res.error, pub.widths())
    assert [y for _, ys in _mine(pub) for y in ys] == [str(y) for y in OLD + NEW], "the oldest first, each one time"


def test_a_new_table_with_one_period_over_the_limit_comes_whole_in_blocks(env):
    _another_table(env)
    pub = Pub()
    res = env.run(pub, limit=30)
    assert _of_table(env) == {y: 36 for y in OLD + NEW} and all(n * len(y) <= 30 for n, y in pub.widths()), (res.error, pub.widths())


def test_a_new_table_that_is_too_large_is_named_and_not_cut(env, monkeypatch, capsys):
    _another_table(env)
    monkeypatch.setattr(W, "NEW_CELLS", 100)
    pub = Pub()
    res = env.run(pub, limit=30)
    assert _mine(pub) == [] and _of_table(env) == {}, pub.widths()
    assert res.status != "partial", res.error
    held = 1 if env.source == "statfin" else 0            # it asks the other table for its last period again
    assert f"tables not held whole: {held} held in one series, 1 too large for a pass [" in res.error, res.error
    assert "a new table of 36 series and 5 periods" in capsys.readouterr().out


def test_a_table_that_is_decided_as_too_large_is_in_the_log_only(env, monkeypatch, capsys):
    _another_table(env)
    monkeypatch.setattr(W, "NEW_CELLS", 100)
    monkeypatch.setattr(W, "NOT_HELD", {(env.m._WIDTH.source, x): "why" for x in (env.name, env.prefix)})
    res = env.run(Pub(), limit=30)
    assert "1 new and too large" not in (res.error or "") and "(NOT_HELD)" in capsys.readouterr().out, res.error


def test_a_new_table_whose_part_does_not_come_is_not_stored_and_comes_whole_later(env):
    """The oldest periods hold one series: a stored beginning would keep the table at one series for ever."""
    _another_table(env)
    first = {OLD[0]: 1, OLD[1]: 1}
    res = env.run(Pub(refuse_after=3, first=first))
    assert _of_table(env) == {}, (res.status, res.error)
    assert res.status == "partial" and env.name.split("/")[-1] in res.error, res.error
    res = env.run(Pub(first=first))
    assert _of_table(env) == {OLD[0]: 1, OLD[1]: 1, OLD[2]: 36, NEW[0]: 36, NEW[1]: 36}, (res.status, res.error)


def test_a_new_table_that_is_refused_is_named(env):
    _another_table(env)
    res = env.run(Pub(refuse_after=0))
    assert _of_table(env) == {} and res.status == "partial" and env.name.split("/")[-1] in res.error, (res.status, res.error)


def test_a_new_table_whose_first_periods_are_empty_comes_whole(env):
    _another_table(env)
    res = env.run(Pub(first={y: 0 for y in OLD}))
    assert _of_table(env) == {y: 36 for y in NEW}, (res.status, res.error)


def test_a_table_held_in_one_series_is_counted_in_the_note(env, capsys):
    if env.source == "stat_estonia":
        pytest.skip("it holds back the other series and names the table: not in the note, in the failure")
    env.store([], one=OLD)
    res = env.run(Pub())
    assert "list note: tables not held whole: 1 held in one series, 0 too large for a pass" in res.error, res.error
    assert f"{env.name} (1 of 36)" in capsys.readouterr().out


def test_a_new_table_of_too_many_cells_or_parts(monkeypatch):
    w = W.Width("scb")
    v = [{"code": "A", "values": [str(i) for i in range(40)]}, {"code": "T", "values": [str(y) for y in range(1990, 2020)]}]
    q = [{"code": "A", "selection": {"filter": "item", "values": ["0"]}},
         {"code": "T", "selection": {"filter": "item", "values": v[1]["values"]}}]
    day = lambda c: dt.date(int(c), 1, 1)  # noqa: E731
    parts = w.plan("t", q, v, "T", day, 50)
    assert [p[1]["selection"]["values"] for p in parts] == [[str(y)] for y in range(1990, 2020)] and not w.left
    assert all(p[0]["selection"]["values"] == v[0]["values"] for p in parts)
    for name, n, words in (("NEW_CELLS", 1199, "over the limit of 1,199 cells for a new table"),
                           ("NEW_PARTS", 29, "over the limit of 29 requests for a new table")):
        with monkeypatch.context() as m:
            m.setattr(W, name, n)
            with pytest.raises(W.TooLarge, match=words):
                w.plan("t", q, v, "T", day, 50)


def test_a_table_whose_other_series_ended_is_not_called_one_series():
    w = W.Width("scb")
    last = {f"t:A={i}": dt.date(2020, 1, 1) for i in range(5)} | {"t:A=9": dt.date(2024, 1, 1), "t:A=8": dt.date(2023, 1, 1)}
    w.read(last, lambda k: "t", {"t": dt.date(2024, 1, 1)})
    v = [{"code": "A", "values": [str(i) for i in range(10)]}, {"code": "T", "values": ["2025"]}]
    q = [{"code": "A", "selection": {"filter": "item", "values": ["9"]}},
         {"code": "T", "selection": {"filter": "item", "values": ["2025"]}}]
    assert w.held["t"] == 1 and w.plan("t", q, v, "T", lambda c: dt.date(int(c), 1, 1), 5) == [q] and not w.one


def test_the_mail_prints_the_tables_that_are_not_whole():
    from updater import send_digest as sd
    from updater.notes import NOT_WHOLE_NOTE
    run = {"source_id": "scb", "unit_id": "_all", "status": "ok", "ts_utc": "2026-12-25T03:00:00+00:00",
           "note": f"+5 new rows; list note: {NOT_WHOLE_NOTE}: 3 held in one series, 1 too large for a pass [AM/T1]"}
    out = sd.fallback_route_lines([run], {("scb", "_all")}, NOT_WHOLE_NOTE, head=sd.NOT_WHOLE_HEAD, width=600)
    assert out[0] == sd.NOT_WHOLE_HEAD and "AM/T1" in out[1]


def _with_new_code(first=None, **kw):
    return Pub(reg=REG + ["99"], first=first, **kw)


def _years(env, reg):
    return sorted({r["obs_date"].year for r in pq.read_table(env.path).to_pylist() if f":REG={reg}:" in r["series_key"]})


def _only_new(asked):
    return [a for a in asked if set(a["REG"]) == {"99"}]


def test_a_new_code_in_a_list_brings_its_older_periods(env):
    env.store(OLD)
    pub = _with_new_code()
    res = env.run(pub, limit=50)
    assert env.held() == {y: 36 + 3 * (y in _years(env, "99")) for y in OLD + NEW} and res.status != "partial", (res.status, res.error)
    assert _years(env, "99") == OLD + NEW, (res.status, res.error, pub.asked)
    assert _only_new(pub.asked), pub.asked                         # the older periods are asked for the new code only
    n = len(pub.asked)
    env.run(pub, limit=50)
    assert not _only_new(pub.asked[n:])                            # and once only


@pytest.mark.parametrize("limit", [40, 5000])
def test_a_table_held_at_the_total_of_a_list_never_gets_a_series_with_a_hole(env, limit):
    """Region r1 alone is stored, in all three values of SEX. The request of one period is narrow (40) or takes every value
    (5000). A series that comes has each period of the publisher; the others do not come, and the note names the table."""
    env.store(OLD, reg=REG[:1])
    if (env.source, limit) == ("hagstofa", 5000):                  # its own rule: 33 of 36 fetched series are not stored
        with pytest.raises(DefinitiveError, match="T1.px: CODES SHIFTED"):
            env.run(Pub(), limit=limit)
        assert env.held() == {y: 3 for y in OLD}
        return
    res = env.run(Pub(), limit=limit)
    years: dict = {}
    for r in pq.read_table(env.path).to_pylist():
        years.setdefault(r["series_key"], set()).add(r["obs_date"].year)
    assert all(sorted(y) == OLD + NEW for y in years.values()), (len(years), res.status, res.error)
    assert len(years) in (3, 36), len(years)
    if len(years) == 3:
        assert "1 held at one value of a list [" in res.error and "REG 1 of 12" in res.error or "WITHHELD" in res.error, res.error


def test_an_estonian_table_at_the_total_keeps_old_and_new_out_together(tmp_path, monkeypatch):
    """The newest stored period has more new series than the growth bound: nothing of them comes, also not their past."""
    e = Env("stat_estonia", tmp_path, monkeypatch)
    monkeypatch.setattr(stat_estonia, "_WIDTH", W.Width("stat_estonia"))
    monkeypatch.setattr(stat_estonia.config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(stat_estonia.time, "sleep", lambda s: None)
    monkeypatch.setattr(stat_estonia, "GROWTH_MIN_ROWS", 5)
    monkeypatch.setenv(stat_estonia.BOUNDARY_ENV, "all")           # the last stored period is asked again
    e.store(OLD, reg=REG[:1])
    pub = Pub()
    res = e.run(pub, limit=5000)
    assert e.held() == {y: 3 for y in OLD + NEW} and res.status == "partial" and "WITHHELD" in res.error, (e.held(), res.error)
    assert not [a for a in pub.asked if OLD[0] in map(int, a["Aasta"])], "the past is not asked for nothing"


def _past(pub, do):
    """`do(sel)` answers each request for the new code alone."""
    answer = pub.answer
    pub.answer = lambda sel: do(sel) if set(dict(sel)["REG"]) == {"99"} else answer(sel)
    return pub


def _no(sel):
    dst.ing._LAST_POST.update(status=403)
    return None


KNOWN = {y: 36 for y in OLD + NEW}


def _left(env):
    p = env.tmp / W.LEFT_FILE
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def test_a_refused_past_leaves_the_new_code_out_and_stores_the_known_ones(env):
    env.store(OLD)
    res = env.run(_past(_with_new_code(), _no), limit=50)
    assert env.held() == KNOWN and _years(env, "99") == [], (res.status, res.error)          # the public table goes on
    assert list(_left(env).values()) == [{"REG": ["99"]}], _left(env)
    assert res.status != "partial" and "1 with new codes left out [" in res.error and "REG=99" in res.error, (res.status, res.error)


def test_the_new_code_is_named_in_each_pass_until_it_is_stored(env):
    env.store(OLD)
    env.run(_past(_with_new_code(), _no), limit=50)
    res = env.run(_with_new_code(), limit=50)                      # no newer period at the publisher
    assert "1 with new codes left out [" in (res.error or ""), (res.status, res.error)
    env.store(OLD + NEW, reg=REG + ["99"])                         # a load brought it
    res = env.run(_with_new_code(), limit=50)
    assert "left out" not in (res.error or ""), (res.status, res.error)


def test_a_past_that_does_not_come_in_time_stores_nothing_and_is_a_failure(env):
    env.store(OLD)

    def down(sel):
        dst.ing._LAST_POST.update(status=503)
        if env.source == "dst":
            return None
        raise W.TransientError("HTTP 503")
    res = env.run(_past(_with_new_code(), down), limit=50)
    assert env.held() == FULL and res.status == "partial" and _left(env) == {}, (res.status, res.error)


def test_a_code_that_begins_now_is_asked_for_its_oldest_and_newest_period(env, monkeypatch, capsys):
    env.store(OLD)
    monkeypatch.setattr(W, "NEW_CELLS", 2)
    pub = _with_new_code(first={y: 36 for y in OLD})
    res = env.run(pub, limit=50)
    assert _years(env, "99") == NEW and res.status != "partial" and _left(env) == {}, (res.status, res.error)
    asked = [y for a in _only_new(pub.asked) for k, v in a.items() if k not in ("REG", "SEX") for y in v]
    assert {str(OLD[0]), str(OLD[1])} <= set(asked), asked           # OLD[-1] is asked again with the new ones in some
    assert "so the code(s) begin now" in capsys.readouterr().out


def test_a_number_long_ago_is_found_and_the_code_is_left_out(env, monkeypatch):
    env.store(OLD)
    monkeypatch.setattr(W, "NEW_CELLS", 2)
    res = env.run(_with_new_code(first={y: 36 for y in OLD[1:]}), limit=50)      # numbers in the oldest period only
    assert env.held() == KNOWN and res.status != "partial" and "1 with new codes left out [" in res.error, (res.status, res.error)


def test_a_list_with_new_codes_only_is_a_failure(monkeypatch, tmp_path):
    monkeypatch.setattr(W.config, "source_dir", lambda s: str(tmp_path))
    w, q, v = _small()
    with pytest.raises(W.Narrow, match="no known code has a row.*To do: load the whole table"):
        w.older("t", [("t:A=3:B=x", dt.date(2021, 1, 1), 1.0)], lambda q: None)
    assert not (tmp_path / W.LEFT_FILE).exists()


def test_a_refused_query_for_a_held_table_is_never_quiet(env):
    """Each of the nine offices: the request is in its limits, the office refuses it."""
    env.store(OLD)
    pub = Pub(refuse_after=0)
    dst.ing._LAST_POST.update(status=403)
    res = env.run(pub, limit=1000)
    assert pub.asked and env.held() == FULL and res.status == "partial", (res.status, res.error)
    assert env.name.split(":")[-1] in res.error, res.error


def test_a_file_that_can_not_be_read_is_not_written_over(monkeypatch, tmp_path):
    monkeypatch.setattr(W.config, "source_dir", lambda s: str(tmp_path))
    for name in (W.LEFT_FILE, W.REFUSED_FILE):
        (tmp_path / name).write_text("{ broken", encoding="utf-8")
    w, q, v = _small()
    rows = [("t:A=1:B=x", dt.date(2021, 1, 1), 1.0), ("t:A=3:B=x", dt.date(2021, 1, 1), 1.0)]
    with pytest.raises(W.Narrow, match="could not be put on record"):
        w.older("t", rows, lambda q: None)
    assert len(rows) == 2 and w.left_names() == [f"{W.LEFT_FILE} could not be read"]
    w.new["n"] = 2
    assert w.refused("n").n == 1
    for name in (W.LEFT_FILE, W.REFUSED_FILE):
        assert (tmp_path / name).read_text(encoding="utf-8") == "{ broken"


def test_a_left_out_code_that_the_publisher_dropped_goes_off_the_record(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(W.config, "source_dir", lambda s: str(tmp_path))
    (tmp_path / W.LEFT_FILE).write_text(json.dumps({"t": {"A": ["3", "9"], "Z": ["1"]}, "u": {"A": ["9"]}}), encoding="utf-8")
    w, q, v = _small()                                   # the list A has 1, 2, 3; there is no list Z in the answer: not judged
    want = {"t": {"A": ["3"], "Z": ["1"]}, "u": {"A": ["9"]}}
    assert json.loads((tmp_path / W.LEFT_FILE).read_text(encoding="utf-8")) == want
    assert "no longer lists A=9" in capsys.readouterr().out and w.left_names() == ["t A=3, Z=1", "u A=9"]
    v[0]["values"] = ["1", "2"]
    w.remember("t", q, v, "T", None, 100)
    assert w.left_names() == ["t Z=1", "u A=9"]


def test_no_request_for_the_past_when_the_time_of_the_pass_is_too_short():
    w, q, v = _small()
    w.deadline = types.SimpleNamespace(budget=5.0, t0=W.time.monotonic())
    tally = _common.Tally()
    with pytest.raises(W.Later) as e:
        w.older("t", [("t:A=3:B=x", dt.date(2021, 1, 1), 1.0)], lambda q: pytest.fail("asked"))
    e.value.book(tally)
    assert tally.deferred == 1 and tally.transient == 0


def _small():
    """A table of two lists, held for the codes A=1, 2 and B=x, y in 2020; the pass asked for 2021."""
    w = W.Width("scb")
    w.read({f"t:A={a}:B={b}": dt.date(2020, 1, 1) for a in "12" for b in "xy"}, lambda k: "t", {"t": dt.date(2020, 1, 1)})
    v = [{"code": "A", "values": list("123")}, {"code": "B", "values": list("xy")}, {"code": "T", "values": ["2019", "2020", "2021"]}]
    q = [{"code": x["code"], "selection": {"filter": "item", "values": x["values"] if x["code"] != "T" else ["2021"]}} for x in v]
    w.plan("t", q, v, "T", lambda c: dt.date(int(c), 1, 1), 100)
    return w, q, v


def test_the_measures_of_latvia_are_never_cut(monkeypatch, tmp_path):
    """One of several measures comes back without its code. A new measure is asked with the known ones, and only its rows are kept."""
    monkeypatch.setattr(W.config, "source_dir", lambda s: str(tmp_path))
    w = W.Width("stat_latvia")
    b = w._cut({"ContentsCode": list("abcdefgh"), "R": [str(i) for i in range(9)]}, 20)
    assert all(x["ContentsCode"] == list("abcdefgh") and len(x["R"]) <= 2 for x in b) and sum(len(x["R"]) for x in b) == 9
    b = w._cut({"ContentsCode": ["a"], "R": [str(i) for i in range(5000)]}, 100_000)
    assert max(len(x["R"]) for x in b) < 3600 and sum(len(x["R"]) for x in b) == 5000
    v = [{"code": "ContentsCode", "values": list("ab")}, {"code": "T", "values": ["2019", "2020", "2021"]}]
    q = [{"code": x["code"], "selection": {"filter": "item", "values": x["values"] if x["code"] != "T" else ["2021"]}} for x in v]
    day = lambda c: dt.date(int(c), 1, 1)  # noqa: E731
    w.read({"t:ContentsCode=a": day("2020")}, lambda k: "t", {"t": day("2020")})
    w.plan("t", q, v, "T", day, 100)

    def ask(query):
        assert query[0]["selection"]["values"] == ["a", "b"]
        return [(f"t:ContentsCode={c}", day(y), 1.0) for c in "ab" for y in query[1]["selection"]["values"]]
    got = w.older("t", [(f"t:ContentsCode={c}", day("2021"), 1.0) for c in "ab"], ask)
    assert sorted(got) == [("t:ContentsCode=b", day(y), 1.0) for y in ("2019", "2020")]


def test_two_new_codes_are_asked_without_a_cell_twice():
    w = W.Width("scb")
    last = {f"t:A={a}:B={b}": dt.date(2020, 1, 1) for a in "12" for b in "xy"}
    w.read(last, lambda k: "t", {"t": dt.date(2020, 1, 1)})
    v = [{"code": "A", "values": list("123")}, {"code": "B", "values": list("xyz")}, {"code": "T", "values": ["2019", "2020", "2021"]}]
    q = [{"code": x["code"], "selection": {"filter": "item", "values": x["values"] if x["code"] != "T" else ["2021"]}} for x in v]
    w.plan("t", q, v, "T", lambda c: dt.date(int(c), 1, 1), 4)
    seen = []

    def ask(query):
        s = [x["selection"]["values"] for x in query]
        assert len(s[0]) * len(s[1]) * len(s[2]) <= 4
        seen.extend((a, b, t) for a in s[0] for b in s[1] for t in s[2])
        return []
    assert w.older("t", [(f"t:A={a}:B={b}", dt.date(2021, 1, 1), 1.0) for a in "123" for b in "xyz"], ask) == []
    assert sorted(seen) == sorted((a, b, t) for a in "123" for b in "xyz" for t in ("2019", "2020") if a == "3" or b == "z")
    assert w.older("t", [("t:A=1:B=x", dt.date(2021, 1, 1), 1.0)], ask) == [] and len(seen) == 10


def test_a_long_list_of_failures_does_not_cut_the_note_of_the_tables_that_are_not_whole():
    from updater.orchestrate import _clip_err
    t = _common.Tally()
    for i in range(60):
        t.transient_unit(f"a/very/long/path/of/a/table/number{i:03d}/that/failed/in/this/pass.px")
    t.too_large += [f"SUBJECT/LONG/NAME/TABLE{i:03d}" for i in range(30)]
    text = _clip_err(_common.finalize(t, 1, None, source="x").error)
    seg = next(s for s in text.split("; ") if "tables not held whole" in s)
    assert "0 held in one series, 30 too large for a pass [SUBJECT/LONG/NAME/TABLE000" in seg and seg.endswith("]"), text


def _refuses_the_new_table():
    """Only the request for the whole past is refused: a held table that is asked for its last period gets its answer."""
    pub = Pub()
    answer = pub.answer

    def said(sel):
        if any(str(OLD[0]) in v for _, v in sel):
            dst.ing._LAST_POST.update(status=403)
            return None
        return answer(sel)
    pub.answer = said
    return pub


def _on(monkeypatch, day):
    monkeypatch.setattr(W.Width, "_today", staticmethod(lambda: day))


def test_a_new_table_that_is_refused_for_days_is_named_and_the_source_is_judged_without_it(env, monkeypatch):
    _another_table(env)
    d0 = dt.date(2026, 12, 1)
    for i in range(W.REFUSED_DAYS - 1):
        _on(monkeypatch, d0 + dt.timedelta(days=i))
        for _ in range(2):                                         # two passes of one day are one day
            res = env.run(_refuses_the_new_table())
        assert res.status == "partial" and f"refused on {i + 1} day" in res.error, (i, res.status, res.error)
    _on(monkeypatch, d0 + dt.timedelta(days=6))
    env.run(_refuses_the_new_table())
    _on(monkeypatch, d0 + dt.timedelta(days=9))                    # named, and not asked before a week is over
    pub = Pub()
    res = env.run(pub)
    assert res.status != "partial" and "1 refused by the publisher for days [" in res.error, (res.status, res.error)
    assert env.name.split("/")[-1] in res.error and _of_table(env) == {}
    _on(monkeypatch, d0 + dt.timedelta(days=13))                   # asked again after a week, and it comes: the count ends
    res = env.run(Pub())
    assert _of_table(env) == {y: 36 for y in OLD + NEW} and "refused by the publisher" not in (res.error or ""), (res.status, res.error)


def test_a_timeout_is_no_refusal(env, monkeypatch):
    if env.source == "dst":
        pytest.skip("its loader answers None for both and keeps the HTTP status: the next test")
    _another_table(env)
    pub = Pub()

    def down(sel):
        raise W.TransientError("HTTP 503")
    pub.answer = down
    res = env.run(pub)
    assert res.status == "partial" and "refused on" not in res.error, (res.status, res.error)
    assert not (env.tmp / W.REFUSED_FILE).exists()


@pytest.mark.parametrize("status,counts", [(403, True), (400, True), (503, False), (None, False)])
def test_dst_counts_only_a_real_refusal(tmp_path, monkeypatch, status, counts):
    monkeypatch.setattr(dst.config, "source_dir", lambda s: str(tmp_path))
    w = W.Width("dst")
    monkeypatch.setattr(dst, "_WIDTH", w)
    w.new["T"] = 3
    monkeypatch.setattr(dst.ing, "_post_rows", lambda *a: ([], "failed"))
    monkeypatch.setitem(dst.ing._LAST_POST, "status", status)
    if counts:
        with pytest.raises(W.Refused, match="request 1 of 3"):
            dst._ask_wide("T", [], [[]], None)
    else:
        assert dst._ask_wide("T", [], [[]], None) == ([], "failed")
    assert (tmp_path / W.REFUSED_FILE).exists() is counts
