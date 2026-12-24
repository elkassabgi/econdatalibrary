"""The opt-in time columns of the Python client (econdl.time_standard, econdl.join_periods).

The same year is stored as 1 January by some sources and as 31 December by others, so a join on obs_date is
empty. The answers for single series are hand-written in tests/fixtures/time_standard_cases.tsv; the R client is
held to the same file by clients/r/econdatalibrary/tests/time_standard.R. The tests here are for the join, for the
memory of the downloaded id, and for the equality of the two rule tables.
"""
import datetime as dt
import importlib.util
import json
import os
import re
import sys
import warnings

import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

import econdl  # noqa: E402
from econdl import TimeRule, TimeStandardError, join_periods, time_standard  # noqa: E402
from econdl import _timerules as rules_py  # noqa: E402
from econdl import _wrongdates  # noqa: E402
from econdl._timestd import TIME_COLUMNS, date_rules, merge_tags, tag_rows  # noqa: E402

D = dt.date
NOW = D(2026, 12, 23)
quiet = pytest.mark.filterwarnings("ignore:econdl")


def frame(sid, dates, source):
    return pd.DataFrame({"series_id": sid, "source": source, "obs_date": list(dates),
                         "value": [float(i) for i in range(len(dates))]})


def one(t, col):
    """The single value of a column; a test that gets two values must fail."""
    got = {None if v is None else v for v in t[col]}
    assert len(got) == 1, (col, got)
    return got.pop()


def years(a, b, m=12, d=31):
    return [D(y, m, d) for y in range(a, b + 1)]


def steps(first, n, unit):
    """n dates from ``first``; a month end stays a month end."""
    if unit in "dw":
        return [first + dt.timedelta(i * {"d": 1, "w": 7}[unit]) for i in range(n)]
    out = []
    for i in range(n):
        k = first.year * 12 + first.month - 1 + i * {"m": 1, "q": 3, "h": 6, "y": 12}[unit]
        last = D((k + 1) // 12, (k + 1) % 12 + 1, 1) - dt.timedelta(1)
        out.append(last if (first + dt.timedelta(1)).day == 1 else last.replace(day=first.day))
    return out


START_A = ("ilostat:X_A:DEU", "ilostat")            # stored on 1 January
END_A = ("EXR.A.USD", "ecb")                         # stored on 31 December


# ---- the shared cases -----------------------------------------------------------------------------------

def _cases():
    with open(os.path.join(ROOT, "tests", "fixtures", "time_standard_cases.tsv"), encoding="utf-8") as fh:
        rows = [line.rstrip("\n").split("\t") for line in fh if not line.startswith("#")]
    head = rows[0]
    assert all(len(r) == len(head) for r in rows), [r[0] for r in rows if len(r) != len(head)]
    return [dict(zip(head, r)) for r in rows[1:]]


def _dates(text):
    out = []
    for x in text.split():
        if "/" in x:
            day, n = x.split("/")
            out += [d.isoformat() for d in steps(D.fromisoformat(day), int(n[:-1]), n[-1])]
        else:
            out.append(None if x == "~" else x)
    return out


def _show(values):
    return "|".join(dict.fromkeys("-" if v in (None, "") else str(v) for v in values))


@quiet
@pytest.mark.parametrize("k", _cases(), ids=lambda k: k["case"])
def test_case(k):
    f = pd.DataFrame({"series_id": k["series_id"], "source": None if k["source"] == "-" else k["source"],
                      "obs_date": _dates(k["dates"])})
    before = f.copy(deep=True)
    rules = {n: TimeRule(*v.split(",")) for n, v in (r.rsplit("=", 1) for r in k["rule"].split())}
    t = time_standard(f, rules=rules, frequencies=dict(r.rsplit("=", 1) for r in k["known"].split()), as_of=NOW,
                      catalog_id=k["catalog_id"] or None)
    pd.testing.assert_frame_equal(t[list(f.columns)], before)
    firsts = [v for v in t["period_start"] if v is not None]
    lasts = [v for v in t["period_end"] if v is not None]
    got = {"frequency": _show(t["frequency"]), "stamp": _show(t["time_stamp"]), "basis": _show(t["time_basis"]),
           "reason": _show(t["time_reason"]), "start": firsts[0].isoformat() if firsts else "-",
           "end": lasts[-1].isoformat() if lasts else "-", "n": str(len(firsts))}
    assert got == {c: k[c] for c in got}
    assert [v is None for v in t["period_start"]] == [bool(r) for r in t["time_reason"]]


def test_the_case_file_is_not_empty():
    names = [k["case"] for k in _cases()]
    assert len(names) > 80 and len(set(names)) == len(names)


# ---- the case the owner asked for -----------------------------------------------------------------------

def test_a_year_stored_on_1_january_joins_the_same_year_stored_on_31_december():
    a, b = frame(START_A[0], years(2018, 2020, 1, 1), START_A[1]), frame(END_A[0], years(2019, 2021), END_A[1])
    # Control: on obs_date they share nothing. If they did, this test would prove nothing.
    assert not set(a["obs_date"]) & set(b["obs_date"])
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        j = join_periods(pd.concat([a, b], ignore_index=True), as_of=NOW)
    assert list(j.columns) == ["period_start", "period_end", "frequency", "future", "not_ended", "ilostat:X_A:DEU",
                               "ecb:EXR.A.USD"]
    assert list(j["period_end"]) == years(2018, 2021) and list(j["period_start"]) == years(2018, 2021, 1, 1)
    row = j[j["period_end"] == D(2019, 12, 31)].iloc[0]
    assert (row["ilostat:X_A:DEU"], row["ecb:EXR.A.USD"]) == (1.0, 0.0)
    assert j.iloc[:, 5:].notna().all(axis=1).sum() == 2


def test_the_input_does_not_change_and_the_index_and_attrs_stay():
    a = frame(START_A[0], years(2018, 2020, 1, 1), START_A[1])
    a.index = [7, 3, 9]
    a.attrs["econdl_unresolved"] = ["q"]
    before = a.copy(deep=True)
    t = time_standard(a, as_of=NOW)
    pd.testing.assert_frame_equal(a, before)
    assert list(t.columns) == list(a.columns) + TIME_COLUMNS and list(t.index) == [7, 3, 9]
    assert t.attrs["econdl_unresolved"] == ["q"]


# ---- the join: what it refuses, and what it says ---------------------------------------------------------

def test_the_join_refuses_an_inferred_period_and_says_which_series():
    both = pd.concat([frame(*[END_A[0], years(2010, 2020), END_A[1]]), frame("Y", years(2010, 2020, 1, 1), "nosuch")])
    with pytest.warns(UserWarning, match="1 series was read from the gaps .*nosuch:Y"):
        time_standard(both)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with pytest.raises(TimeStandardError, match=r"nosuch:Y: basis_inferred_not_accepted \(11 rows\)"):
            join_periods(both)
        assert join_periods(both, basis=("declared", "inferred")).notna().all().all()
    with pytest.warns(UserWarning, match="left out rows.*nosuch:Y"):
        k = join_periods(both, on_unknown="drop")
    assert "nosuch:Y" not in k.columns
    assert k.attrs["econdl_time_dropped"] == {"nosuch:Y": {"basis_inferred_not_accepted": 11}}


def test_the_error_of_the_join_shows_a_rule_to_copy():
    def told(df, **kw):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            with pytest.raises(TimeStandardError) as e:
                join_periods(df, **kw)
        return str(e.value).partition("say it: rules=")[2]
    ends, a = years(2010, 2020), "ER:USA.A"
    imf, line = frame(a, ends, "imf_er_direct"), '{"imf_er_direct": TimeRule("annual", "end")}'
    assert told(imf) == line
    assert len(join_periods(imf, rules=eval(line))) == 11                      # the line works as it stands
    assert told(frame("FAO_QA:1", years(2010, 2020, 1, 1), "fao_qa")) == '{"fao_qa": TimeRule("annual", "start")}'
    # another frequency of the same source: a rule for the whole source would refuse that series
    line = '{"imf_er_direct:ER:USA.A": TimeRule("annual", "end")}'
    assert told(pd.concat([imf, frame("ER:USA.Q", steps(D(2019, 3, 31), 8, "q"), "imf_er_direct")])) == line
    school = {"freq=A:geo=DE": "eurostat:educ_uoe_enra02"}                     # one table of a source, never all of them
    line = '{"eurostat:freq=A:geo=DE": TimeRule("annual", "end")}'
    assert told(frame("freq=A:geo=DE", ends, "eurostat"), catalog_id=school) == line
    assert told(frame("Y", years(2010, 2020, 1, 1), "nosuch")) == '{"nosuch:Y": TimeRule("annual", "start")}'
    assert told(frame("FAO_PP:1", years(2010, 2020, 1, 1), "fao_pp")) == ""     # no rule can help


def test_a_series_of_another_frequency_is_left_out_with_its_name():
    a, m = frame("EXR.A.USD", years(2010, 2020), "ecb"), frame("EXR.M.USD", steps(D(2019, 1, 1), 24, "m"), "ecb")
    with pytest.raises(TimeStandardError, match="different frequencies"):
        join_periods(pd.concat([a, m]))
    with pytest.warns(UserWarning, match=r"left out 1 series that are not annual: ecb:EXR.M.USD: .*24 rows"):
        j = join_periods(pd.concat([a, m]), frequency="A")
    assert len(j) == 11 and "ecb:EXR.M.USD" not in j.columns
    assert j.attrs["econdl_time_dropped"] == {"ecb:EXR.M.USD": {"frequency_is_monthly": 24}}


def test_one_inner_key_in_two_sources_is_two_series():
    two = pd.concat([frame("A.1", years(2010, 2012), "unctad_merchantfleet"),
                     frame("A.1", years(2013, 2015), "unctad_biotrademerch")])
    j = join_periods(two, as_of=NOW)
    assert list(j.columns[5:]) == ["unctad_merchantfleet:A.1", "unctad_biotrademerch:A.1"]
    assert j.iloc[:, 5:].notna().sum().tolist() == [3, 3]


def test_the_rules_are_recorded_and_never_ignored():
    f, r = frame("F", years(2010, 2020, 6, 30), "rba"), {"rba": TimeRule("annual", "end")}
    assert join_periods(f, rules=r).attrs["econdl_time_rules"] == {"rba": "annual, end"}
    done = time_standard(f, rules=r)
    assert len(join_periods(done)) == 11
    for kw in ({"rules": r}, {"frequencies": {"F": "A"}}, {"catalog_id": "x:Y"}, {"as_of": NOW}):
        with pytest.raises(ValueError, match="would change nothing"):
            join_periods(done, **kw)
    with pytest.raises(TimeStandardError, match="different calendars"):
        join_periods(pd.concat([f, frame("EXR.A.USD", years(2010, 2020), "ecb")]), rules=r)


def test_two_values_for_one_period():
    with pytest.raises(TimeStandardError, match="two values"):
        join_periods(frame("F", [D(2020, 6, 30)] * 2, "rba"), rules={"F": TimeRule("annual", "end")})


def test_projections_and_a_period_that_has_not_ended_are_marked():
    j = join_periods(frame("EXR.A.USD", years(2025, 2028), "ecb"), as_of=NOW)
    assert list(j["future"]) == [False, False, True, True] and list(j["not_ended"]) == [False, True, True, True]


@pytest.mark.parametrize("empty", [None, float("nan"), pd.NA, "", " "])
def test_an_empty_source_does_not_switch_the_checks_off(empty):
    t = time_standard(frame("ICE:x:MAN02007.px:Kyn=0", years(2000, 2005), "x").assign(source=empty),
                      catalog_id="hagstofa:ICE:x:MAN02007.px")
    assert one(t, "time_reason").startswith("no_valid_period_known_wrong_date")
    assert one(time_standard(frame("ilostat:X_A:DEU", years(2000, 2005, 1, 1), "x").assign(source=empty)),
               "time_basis") == "declared"


def test_a_source_that_is_not_known_gives_a_warning():
    f = frame("G=1:c", years(2000, 2005), "x").drop(columns="source")
    with pytest.warns(UserWarning, match="the source of 1 series is not known"):
        time_standard(f)


def test_dates_as_text_as_timestamps_and_as_dates_give_one_answer():
    ds = years(2000, 2010)
    a, b, c = (time_standard(frame("EXR.A.USD", x, "ecb"), as_of=NOW)[TIME_COLUMNS]
               for x in (ds, [d.isoformat() for d in ds], [pd.Timestamp(d) for d in ds]))
    pd.testing.assert_frame_equal(a, b)
    pd.testing.assert_frame_equal(a, c)


def test_empty_frame_and_wrong_input():
    e = pd.DataFrame(columns=["series_id", "source", "obs_date", "value"])
    assert list(time_standard(e).columns) == list(e.columns) + TIME_COLUMNS
    assert len(join_periods(e)) == 0
    with pytest.raises(ValueError, match="obs_date"):
        time_standard(pd.DataFrame({"series_id": []}))
    with pytest.raises(ValueError, match="already has"):
        time_standard(time_standard(e))
    with pytest.raises(ValueError, match="unknown basis"):
        join_periods(e, basis="dates")
    with pytest.raises(ValueError):
        TimeRule("annual", "middle")
    with pytest.raises(ValueError):
        TimeRule("fortnightly", "end")
    with pytest.raises(TypeError):
        time_standard(e, rules={"x": ("annual", "end")})


# ---- the id that the user asked for ----------------------------------------------------------------------

@quiet
def test_the_client_remembers_the_table_you_asked_for(monkeypatch):
    """The rows of these sources do not name their table, so the client keeps the id of the request."""
    from econdl import _bundle
    from econdl._http import HttpClient
    body = b"series_id,obs_date,value\n" + b"".join(b"G=1:c,%d-12-31,1.5\n" % y for y in range(2000, 2009))
    monkeypatch.setattr(HttpClient, "_get_full",
                        lambda self, path, params=None: (200, body, "text/csv", {"content-length": str(len(body))}))
    client = HttpClient("http://localhost")
    good, bad = client.fetch_series_csv("cbs_nl:00000ned"), client.fetch_series_csv("cbs_nl:85071NED")
    assert list(good.columns) == ["series_id", "source", "obs_date", "value"]
    assert one(time_standard(good), "frequency") == "annual"
    assert one(time_standard(bad), "time_reason").startswith("no_valid_period_known_wrong_date")
    assert one(time_standard(bad[bad["value"] > 1]), "time_reason").startswith("no_valid_period_known_wrong_date")
    # The id of ilostat states the frequency; the rows do not.
    ilo = client.fetch_series_csv("ilostat:X_M").assign(obs_date=steps(D(2020, 1, 1), 9, "m"))
    assert (one(time_standard(ilo), "frequency"), one(time_standard(ilo), "time_basis")) == ("monthly", "declared")

    parts, done = [], []
    _bundle._acquire_via_http("http://localhost", ["cbs_nl:00000ned", "cbs_nl:85071NED"], {}, {}, parts, done)
    both = _bundle.merge_tags(pd.concat(parts, ignore_index=True), parts)
    # One row id in a right and in a wrong table of one bundle: nobody can say which one a row is from.
    assert one(time_standard(both), "time_reason") == "no_valid_period_table_not_certain"
    # A plain concat loses the tables. Then no date is accepted, and nothing is mixed up.
    assert one(time_standard(pd.concat([good, bad])), "time_reason") == "no_valid_period_table_not_named"


@quiet
def test_a_repaired_table_is_accepted_when_the_download_says_so(monkeypatch, tmp_path):
    """The client keeps its old list. The header says by which date rule the file was made, so no new client is needed."""
    from econdl import _bundle
    from econdl._http import HttpClient
    body = b"series_id,obs_date,value\n" + b"".join(b"G=1:c,%d-12-31,1.5\n" % y for y in range(2000, 2009))
    head = {"content-length": str(len(body))}
    monkeypatch.setattr(HttpClient, "_get_full", lambda self, path, params=None: (200, body, "text/csv", dict(head)))
    client = HttpClient("http://localhost")
    for rule, fine in (("", False), ("2026-12-23", False), ("junk", False), ("2026-12-23b", True), ("2027-01-05", True)):
        head["x-econdl-date-rule"] = rule
        t = time_standard(client.fetch_series_csv("cbs_nl:85071NED"))
        assert (one(t, "time_reason") == "") is fine, rule
    # pull() reads the rule back from the bundle. A bundle that was made before the repair stays refused.
    part = client.fetch_series_csv("cbs_nl:85071NED")
    assert date_rules(part) == {"cbs_nl:85071NED": "2027-01-05"}
    _bundle.pq.write_table(_bundle._tidy_to_native_table(part), tmp_path / "cbs_nl.parquet")
    for rules, reason in ((date_rules(part), ""), (None, "no_valid_period_known_wrong_date (list of 2026-12-23b)")):
        res = {"name": "cbs_nl", "path": "cbs_nl.parquet", "econdl:key_col": "series_id",
               "econdl:series_ids": ["cbs_nl:85071NED"], **({"econdl:date_rules": rules} if rules else {})}
        (tmp_path / "datapackage.json").write_text(json.dumps({"resources": [res]}), encoding="utf-8")
        assert one(time_standard(econdl.pull(str(tmp_path / "datapackage.json"))), "time_reason") == reason


@quiet
def test_the_key_of_the_oecd_in_a_download_and_in_a_bundle(monkeypatch, tmp_path):
    """The rows hold the key of the OECD and not the id of the request, and a bundle gives every row all its ids."""
    from econdl import _bundle
    from econdl._http import HttpClient
    gdp, cpi = "Q.Y.DEU.S1.S1.B1GQ._Z._Z._Z.PC.L.G1.T0102", "USA.M.N.CPI.PA._T.N.GY"
    ids = {"oecd:GDP_GROWTH_QOQ:DEU": (gdp, "q"), "oecd:CPI_YOY:USA": (cpi, "m")}

    def answer(self, path, params=None):
        sid, unit = next(v for k, v in ids.items() if k.split(":")[1] in path)
        body = "series_id,obs_date,value\n" + "".join(f"{sid},{d},1.5\n" for d in steps(D(2020, 1, 1), 8, unit))
        return 200, body.encode(), "text/csv", {"content-length": str(len(body))}
    monkeypatch.setattr(HttpClient, "_get_full", answer)
    parts = [HttpClient("http://localhost").fetch_series_csv(i) for i in ids]

    def answers(df):
        t = time_standard(df)
        return {s: (one(t[t["series_id"] == s], "frequency"), one(t[t["series_id"] == s], "time_basis")) for s in (gdp, cpi)}
    want = {gdp: ("quarterly", "declared"), cpi: ("monthly", "declared")}
    both = pd.concat(parts, ignore_index=True)
    assert answers(both) == want
    _bundle.pq.write_table(_bundle._tidy_to_native_table(both), tmp_path / "oecd.parquet")
    res = {"name": "oecd", "path": "oecd.parquet", "econdl:key_col": "series_id", "econdl:series_ids": list(ids)}
    (tmp_path / "datapackage.json").write_text(json.dumps({"resources": [res]}), encoding="utf-8")
    assert answers(econdl.pull(str(tmp_path / "datapackage.json"))) == want


def test_the_ids_of_a_download_count_only_when_all_are_in_the_list():
    from econdl._timestd import _listed_codes, _stated
    q, m, other = "oecd:GDP_GROWTH_QOQ:DEU", "oecd:CPI_YOY:USA", "oecd:GDP_GROWTH_YOY:CHE"
    assert _listed_codes("oecd", "DEU.X", (q,)) == {"Q"}
    assert _listed_codes("oecd", "DEU.X", (q, m)) == {"Q", "M"} and _stated("oecd", "DEU.X", (q, m)) == "?"
    assert _listed_codes("oecd", "DEU.X", (q, other)) == _listed_codes("oecd", "DEU.X", ()) == set()
    assert _listed_codes("oecd", "USA.M.N.CPI.PA._T.N.GY", (q, m)) == {"M"}


@quiet
def test_one_row_id_in_two_tables_of_different_kind_is_not_certain():
    def reason(ids, sid, source, dates):
        return one(time_standard(tag_rows(frame(sid, dates, source), ids)), "time_reason")
    ends, starts = years(2015, 2020), years(2015, 2020, 1, 1)
    assert reason(["eurostat:nama_10_gdp"], "freq=A:geo=DE", "eurostat", ends) == ""
    two = ["eurostat:nama_10_gdp", "eurostat:educ_uoe_enra02"]
    assert reason(two, "freq=A:geo=DE", "eurostat", ends) == "table_not_certain"
    assert reason(["ilostat:X_A", "ilostat:X_Q"], "ilostat:X:DEU", "ilostat", starts) == "table_not_certain"
    assert reason(["cbs_nl:85071NED", "cbs_nl:00000ned"], "G=1:c", "cbs_nl", ends) == "no_valid_period_table_not_certain"
    assert reason(["cbs_nl:85071NED", "cbs_nl:85094NED"], "G=1:c", "cbs_nl", ends).startswith("no_valid_period_known_wrong")


def test_nothing_changes_for_a_caller_who_does_not_ask():
    w = econdl.to_wide(frame("EXR.A.USD", years(2010, 2012), "ecb"))
    assert list(w.columns) == ["EXR.A.USD"] and w.index.name == "obs_date"


@quiet
@pytest.mark.parametrize("said", ["B", "b", "two-monthly", "Two-Monthly", "bimonthly"])
def test_two_monthly_never_becomes_daily(said):
    """INSEE writes B for two-monthly; in other code lists B is a business day."""
    dates = steps(D(2020, 1, 1), 12, "m")[::2]
    df = frame("001586917", dates, "insee_bdm")
    with pytest.raises(ValueError, match="two-monthly|unknown frequency"):
        time_standard(df, frequencies={"001586917": said})
    with pytest.raises(ValueError, match="two-monthly|unknown frequency"):
        TimeRule(said, "start")
    assert one(time_standard(df), "frequency") is None


# ---- the rule tables --------------------------------------------------------------------------------------

def test_the_rule_table_is_consistent():
    assert sum(len(n.split()) for n in rules_py._FAMILIES.values()) == len(rules_py.DECLARED)
    frequency = (set(rules_py.KEY_FREQUENCY) | set(rules_py.SOURCE_FREQUENCY) | set(rules_py.ID_FREQUENCY)
                 | set(rules_py.SERIES_FREQUENCY))
    assert frequency <= set(rules_py.DECLARED)
    # Only these known loaders have no stated frequency. Their periods stay "inferred". (A source in PERIOD_NOT_STATED
    # gives no period at all.)
    shared = {s for s, f in rules_py.DECLARED.items() if f == rules_py.SHARED_YEAR_END}
    assert set(rules_py.DECLARED) - frequency - shared - rules_py.PERIOD_NOT_STATED == {"insee_bdm", "bls"}
    imf = {s for s in rules_py.DECLARED if s.startswith("imf_") and s.endswith("_direct")}
    assert imf and imf <= set(rules_py.OTHER_YEARS)
    assert set(rules_py.OTHER_YEARS) | rules_py.PERIOD_NOT_STATED <= set(rules_py.DECLARED)
    assert not rules_py.PERIOD_NOT_STATED & frequency


def test_the_listed_frequency_is_the_one_in_the_key_of_the_oecd():
    from econdl._resolve import _OECD_TEMPLATES
    listed = {i: code for code, ids in rules_py.SERIES_FREQUENCY["oecd"].items() for i in ids.split()}
    assert len(listed) == sum(len(ids.split()) for ids in rules_py.SERIES_FREQUENCY["oecd"].values()) == 28
    for series, code in listed.items():
        indicator, area = series.split(":")
        parts = _OECD_TEMPLATES[indicator][1].format(geo=area).split(".")
        assert [p for p in parts if p in ("A", "S", "Q", "M")] == [code], series
    assert rules_py.SERIES_KEYS["oecd"] == {k: v[1].replace("{geo}", "*") for k, v in _OECD_TEMPLATES.items()}


def test_the_clients_read_the_list_of_wrong_tables_and_no_copy_of_it():
    """One list, two readers. When this fails: python tools/gen_client_wrong_dates.py, and release the clients."""
    spec = importlib.util.spec_from_file_location("gen", os.path.join(ROOT, "tools", "gen_client_wrong_dates.py"))
    gen = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen)
    for path, text in gen.render().items():
        with open(os.path.join(ROOT, path), encoding="utf-8") as fh:
            assert fh.read() == text, f"{path} is not what the lists give"
    rule, lists = gen.read_lists()
    assert _wrongdates.DATE_RULE == rule
    assert _wrongdates.WRONG_DATES == {s: frozenset(t) for s, t in lists.items()}
    # Control: the lists are read, not only compared with themselves.
    assert {"82291NED", "37763", "70895ned", "CDIENST1"} <= _wrongdates.WRONG_DATES["cbs_nl"]
    assert _wrongdates.WRONG_DATES["hagstofa"] == {"MAN02007.px"} and "Adopterade" in _wrongdates.WRONG_DATES["scb"]


def _strings(text):
    return re.sub(r"\\u([0-9a-f]{4})", lambda m: chr(int(m.group(1), 16)), text)


def test_the_r_client_has_the_same_rule_table():
    """R is not installed in CI, so CI holds the two tables equal and holds Python to the shared case file."""
    with open(os.path.join(ROOT, "clients", "r", "econdatalibrary", "R", "time_standard.R"), encoding="utf-8") as fh:
        r = _strings(fh.read())

    def block(name, end="\n)\n"):
        return r.split(f"{name} <- ", 1)[1].split(end, 1)[0]
    family = {s: fam for fam, names in re.findall(r'(\w+) = "([^"]*)"', block(".EDL_FAMILY")) for s in names.split()}
    assert family == rules_py.DECLARED

    keys = {k: frozenset(v.split()) for k, v in re.findall(r'(\w+) = "([^"]*)"', block(".EDL_KEY"))}
    assert keys == {"year": rules_py.KEY_YEAR, "month": rules_py.KEY_MONTH, "quarter": rules_py.KEY_QUARTER}

    place = dict(re.findall(r'(\w+) = "([^"]*)"', block(".EDL_KEY_FREQUENCY", ")\n")))
    rest = {s: "2" for s, f in family.items() if re.fullmatch("imf_.*_direct", s) and f == "end" and s not in place}
    assert {**place, **rest} == {s: str(v) for s, v in rules_py.KEY_FREQUENCY.items()}

    freq = {s: "annual" for s in family if re.match("(unctad|fao|unesco)_", s) and s not in rules_py.PERIOD_NOT_STATED}
    for names, word in re.findall(r'\.EDL_SOURCE_FREQUENCY\[([^\]]*)\] <-\s+"([\w-]+)"', r):
        freq.update(dict.fromkeys(re.findall(r'"(\w+)"', names), word))
    assert freq == rules_py.SOURCE_FREQUENCY
    assert rules_py.ID_FREQUENCY == {re.search(r'\.EDL_ID_FREQUENCY <- "(\w+)"', r).group(1)}

    series = {s: {c: v.split() for c, v in re.findall(r'(\w) = "([^"]*)"', body)}
              for s, body in re.findall(r'(\w+) = c\((.*?)\)', block(".EDL_SERIES_FREQUENCY"), re.S)}
    assert series == {s: {c: v.split() for c, v in d.items()} for s, d in rules_py.SERIES_FREQUENCY.items()}
    keys = {s: dict(re.findall(r'(\w+) = "([^"]*)"', body))
            for s, body in re.findall(r'(\w+) = c\((.*?)\)', block(".EDL_SERIES_KEYS"), re.S)}
    assert keys == rules_py.SERIES_KEYS

    def names(name):
        return re.findall(r'"(\w+)"', block(name, ")\n"))
    assert frozenset(names(".EDL_PERIOD_NOT_STATED")) == rules_py.PERIOD_NOT_STATED
    other = dict(re.findall(r'(\w+) = "(\w+)"', block(".EDL_OTHER_YEARS", ")\n")))
    other.update({s: "financial" for s in family if re.fullmatch("imf_.*_direct", s)})
    assert other == rules_py.OTHER_YEARS
    tables = dict(re.findall(r'(\w+) = "([^"]*)"', block(".EDL_OTHER_YEAR_TABLES", "))\n")))
    assert tables == rules_py.OTHER_YEAR_TABLES["eurostat"]
    assert dict(re.findall(r'(\w+) = "([^"]*)"', block(".EDL_TWELVE_MONTH_TABLES", ")\n"))) == rules_py.TWELVE_MONTH_TABLES
    several = "".join(re.findall(r'"([^"]*)"', block(".EDL_SEVERAL_YEAR_TABLES", "))\n")))
    assert {"eurostat": several} == rules_py.SEVERAL_YEAR_TABLES
    assert set(rules_py.TWELVE_MONTH_TABLES) == set(rules_py.SEVERAL_YEAR_TABLES)      # one lookup serves both
