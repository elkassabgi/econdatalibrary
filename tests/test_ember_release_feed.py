"""ember: the release files that replaced the long-format files carry on the 60 public series (2026-12-24).

On 2026-11-02 Ember replaced monthly_full_release_long_format.csv by a one-row notice with a new address. The fetcher
called it "unparsed", booked an empty sub-unit, stored the stamp and said ok; the 60 public series stood still at the
July edition. Here the real update(), route(), reader and merge run on small CSV files in Ember's own two forms; only
the bucket is faked.
"""
from __future__ import annotations

import datetime as dt
import os
import sys

import pytest

pa = pytest.importorskip("pyarrow")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from jobs import ingest_ember as ig  # noqa: E402
from updater import orchestrate  # noqa: E402
from updater.strategies.fetchers import ember as E  # noqa: E402

PRE = "public-downloads/"
YEARLY, MONTHLY = "yearly_full_release_long_format", "monthly_full_release_long_format"
NEW_Y, NEW_M = "generation/outputs/release_generation_yearly_global", "generation/outputs/release_generation_monthly_global"
DS_Y, DS_M = "generation_release_generation_yearly_global", "generation_release_generation_monthly_global"
HOST = "https://files.ember-energy.org/public-downloads/"
PLACES = [("World", ""), ("EU", ""), ("United States of America", "USA"), ("China", "CHN"), ("India", "IND"),
          ("Germany", "DEU")]
SOURCES = {"Solar": 1.0, "Wind": 2.0, "Coal": 3.0, "Clean": 4.0, "Fossil": 5.0, "Total generation": 9.0, "Demand": 8.0}
COLS = ["Generation (TWh)", "Share of generation (%)", "Emissions (MtCO2e)", "Emissions intensity (gCO2e/kWh)"]


def wide(freq, periods, places=PLACES, sources=SOURCES, plus=0.0, cols=COLS):
    """A release file: value = source number + 0.1 x column number + place number x 100 + plus."""
    out = [",".join(["Area", "ISO 3 code", "Year" if freq == "A" else "Date", "Electricity source"] + list(cols))]
    for p in periods:
        for i, (area, iso) in enumerate(places):
            for s, base in sources.items():
                vals = [f"{base + 0.1 * j + 100 * i + plus:.3f}" for j in range(len(cols))]
                if s == "Demand":
                    vals[2:] = ["" for _ in vals[2:]]
                out.append(",".join([area, iso, str(p), s] + vals))
    return "\n".join(out) + "\n"


def notice(name, page="monthly-electricity-data"):
    """The text that Ember publishes; test_the_notices_are_the_published_bytes compares it with the real files."""
    return ('notice,new_url\n"This file is no longer updated. Download the latest data from new_url, or use the Ember API: '
            f'https://ember-energy.org/data/api/. Documentation: https://ember-energy.org/data/{page}/",{HOST}{name}.csv\n')


NEW_US = "generation/outputs/release_us_subnational_generation_"
# sha256 of the six published notices, read on 2026-12-24T20:38Z (the europe_ files are equal to the plain ones)
PUBLISHED = {
    YEARLY: ("7d02465d2c89eb1d9be5b6b1cc99c90880fb300e7e9a4074275d90d8b4469736", NEW_Y, "yearly-electricity-data"),
    "europe_" + YEARLY: ("7d02465d2c89eb1d9be5b6b1cc99c90880fb300e7e9a4074275d90d8b4469736", NEW_Y, "yearly-electricity-data"),
    MONTHLY: ("03ce169ef69640cb786e2e87e2b8567aa518f0cec07dff933977f97eeaec6b66", NEW_M, "monthly-electricity-data"),
    "europe_" + MONTHLY: ("03ce169ef69640cb786e2e87e2b8567aa518f0cec07dff933977f97eeaec6b66", NEW_M, "monthly-electricity-data"),
    "us_" + YEARLY: ("7d506dad7484f6892d413e3d54653bb2872dfc4f498a3ddfbe3672b665305182", NEW_US + "yearly", "us-electricity-data"),
    "us_" + MONTHLY: ("07530df1587a2fbcef937a7a611b9d6ec5b29e7d6f92fd6de852fc13f6ca48a7", NEW_US + "monthly", "us-electricity-data"),
}


def old_long(freq, rows):
    col = "Year" if freq == "A" else "Date"
    return (f"Area,ISO 3 code,{col},Category,Subcategory,Variable,Unit,Value\n"
            + "".join(",".join(map(str, r)) + "\n" for r in rows))


GEN = ("Electricity generation", "Total", "Total Generation", "TWh")


def go(monkeypatch, tmp_path, files, version="v1"):
    """One pass over `files` {object name without prefix and .csv: text}. The size is the real one."""
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(E.config, "source_dir", lambda s: str(tmp_path))
    version = version if isinstance(version, dict) else {n: version for n in files}
    objs = [{"name": f"{PRE}{n}.csv", "updated": version[n], "size": str(len(t))} for n, t in files.items()]
    monkeypatch.setattr(E.ig, "enumerate_catalog", lambda sess: objs)
    asked = []

    def _get(sess, key):
        asked.append(key)
        return files[key[len(PRE):-len(".csv")]].encode("utf-8")
    monkeypatch.setattr(E.ig, "download_bytes", _get)
    res = E.update(None, None)
    res.asked = [k[len(PRE):-len(".csv")] for k in asked]
    return res


def stored(tmp_path, stem):
    t = E.blob.read_table(os.path.join(str(tmp_path), stem + ".parquet"))
    return {(k, str(d)): v for k, d, v in zip(*(t.column(c).to_pylist() for c in ("series_key", "obs_date", "value")))}


def side(tmp_path):
    return E._load_sidecar(str(tmp_path))


BOTH = {NEW_Y: wide("A", [2024, 2025]), NEW_M: wide("M", ["2026-09-01", "2026-10-01"])}


# ---- the reading -----------------------------------------------------------------------------------
def test_the_feed_writes_every_public_key_of_the_resolver_and_nothing_with_a_new_name(monkeypatch, tmp_path):
    res = go(monkeypatch, tmp_path, BOTH)
    assert res.status == "ok", res.error
    for stem, n in ((YEARLY, 42), (MONTHLY, 18)):
        keys = {k for k, _d in stored(tmp_path, stem)}
        assert len(E.public_keys(stem)) == n and E.public_keys(stem) <= keys, stem
        assert {k.split("|", 1)[1] for k in keys} == {"|".join(m) for m in ig.RELEASE_METRICS}


@pytest.mark.parametrize("measure, want", [
    ("Electricity generation|Total|Total Generation|TWh", 209.0), ("Electricity generation|Aggregate fuel|Clean|%", 204.1),
    ("Electricity generation|Aggregate fuel|Fossil|%", 205.1), ("Electricity generation|Fuel|Solar|TWh", 201.0),
    ("Electricity generation|Fuel|Wind|TWh", 202.0), ("Electricity demand|Demand|Demand|TWh", 208.0),
    ("Power sector emissions|Total|Total emissions|mtCO2", 209.2),
    ("Power sector emissions|CO2 intensity|CO2 intensity|gCO2/kWh", 209.3)])
def test_each_measure_comes_from_its_own_source_and_column(monkeypatch, tmp_path, measure, want):
    go(monkeypatch, tmp_path, BOTH)
    assert stored(tmp_path, YEARLY)[(f"USA|{measure}", "2025-12-31")] == want
    assert stored(tmp_path, MONTHLY)[(f"USA|{measure}", "2026-10-01")] == want


def test_a_place_without_a_code_keeps_its_old_name(monkeypatch, tmp_path):
    go(monkeypatch, tmp_path, BOTH)
    got = stored(tmp_path, YEARLY)
    m = "|".join(GEN)
    assert (got[(f"World|{m}", "2025-12-31")], got[(f"EU|{m}", "2025-12-31")]) == (9.0, 109.0)


def test_the_keys_are_the_keys_of_the_old_file(monkeypatch, tmp_path):
    """The old long file and the new wide file give the same key and date for the same figure."""
    old = ig.read_csv_bytes(old_long("A", [("World", "", 2025, *GEN, 9.0), ("China", "CHN", 2025, *GEN, 3.0)]).encode())
    _f, a = ig.route(YEARLY, old)
    b = ig.release_to_long(ig.read_csv_bytes(wide("A", [2025]).encode()))
    assert {(r["series_key"], r["obs_date"]) for r in a} <= {(r["series_key"], r["obs_date"]) for r in b}
    assert set(a[0]) == set(b[0]), "another column would change the stored file"


@pytest.mark.parametrize("col", ["Generation (TWh)", "Emissions (MtCO2e)", "Emissions intensity (gCO2e/kWh)"])
def test_a_missing_column_is_an_error_with_its_name(monkeypatch, tmp_path, col):
    go(monkeypatch, tmp_path, BOTH)
    was = stored(tmp_path, YEARLY)
    files = {**BOTH, NEW_Y: BOTH[NEW_Y].replace(col, "Renamed", 1)}
    res = go(monkeypatch, tmp_path, files, "v2")
    assert res.status == "partial" and f"release file without column(s) ['{col}']" in res.error, res.error
    assert YEARLY in res.error
    assert stored(tmp_path, YEARLY) == was and side(tmp_path)[E.FEED + DS_Y].startswith("v1")


def test_two_rows_for_one_figure_are_refused():
    text = wide("A", [2025])
    with pytest.raises(ValueError, match="two rows for one area"):
        ig.release_to_long(ig.read_csv_bytes((text + text.splitlines()[1] + "\n").encode()))


def test_german_years_with_gas_only_are_left_out_and_come_when_they_are_full(monkeypatch, tmp_path, capsys):
    """The real file gives Germany only gas for 1985 to 1989 and calls that the total."""
    part = "\n".join(x for x in wide("A", [1989, 1990]).splitlines() if not (",DEU,1989," in x and ",Coal," in x)) + "\n"
    m = "|".join(GEN)
    res = go(monkeypatch, tmp_path, {**BOTH, NEW_Y: part})
    got = stored(tmp_path, YEARLY)
    assert res.status == "ok" and (f"DEU|{m}", "1989-12-31") not in got and (f"DEU|{m}", "1990-12-31") in got, res.error
    assert (f"CHN|{m}", "1989-12-31") in got and "DEU: years [1989] left out" in capsys.readouterr().out
    go(monkeypatch, tmp_path, {**BOTH, NEW_Y: wide("A", [1989, 1990])}, "v2")
    assert (f"DEU|{m}", "1989-12-31") in stored(tmp_path, YEARLY)


# ---- the stamps ------------------------------------------------------------------------------------
def test_the_feed_runs_although_the_release_file_was_seen_before(monkeypatch, tmp_path):
    """The live case: the loader had stored the stamps of the new files as wide files of their own, and our two files
    still held the rows of July."""
    go(monkeypatch, tmp_path, BOTH)
    for stem in (YEARLY, MONTHLY):
        path = os.path.join(str(tmp_path), stem + ".parquet")
        t = E.blob.read_table(path)
        E.blob.write_table_atomic(path, t.set_column(t.column_names.index("value"), "value", pa.array([1.0] * t.num_rows)))
    s = {k: v for k, v in side(tmp_path).items() if not k.startswith(E.FEED)}
    E._save_sidecar(str(tmp_path), s)
    res = go(monkeypatch, tmp_path, BOTH)
    assert res.status == "ok" and E.public_keys(MONTHLY) <= {k for k, _d in stored(tmp_path, MONTHLY)}
    assert stored(tmp_path, MONTHLY)[("World|" + "|".join(GEN), "2026-10-01")] == 9.0
    assert sorted(res.asked) == sorted([NEW_Y, NEW_M]), "one download for both uses"


def test_negative_control_a_second_pass_asks_nothing_and_changes_nothing(monkeypatch, tmp_path):
    big = {k: v + "\n" * 1200 for k, v in BOTH.items()}
    go(monkeypatch, tmp_path, big)
    res = go(monkeypatch, tmp_path, big)
    assert res.asked == [] and res.status == "no_change" and res.changed_keys == {}, res.error


def test_a_revised_value_and_a_new_period_reach_the_public_ids(monkeypatch, tmp_path):
    go(monkeypatch, tmp_path, BOTH)
    m = "|".join(GEN)
    files = {**BOTH, NEW_M: wide("M", ["2026-09-01", "2026-10-01", "2026-11-01"])}
    res = go(monkeypatch, tmp_path, files, "v2")
    assert res.status == "ok" and res.changed_keys.get(f"{MONTHLY}:World|{m}") == "2026-11-01"
    res = go(monkeypatch, tmp_path, {**files, NEW_Y: wide("A", [2024, 2025], plus=0.5)}, "v3")
    assert res.status == "ok" and f"{YEARLY}:World|{m}" in res.changed_keys
    assert stored(tmp_path, YEARLY)[(f"World|{m}", "2024-12-31")] == 9.5


def test_the_feeds_come_first_when_the_budget_is_short(monkeypatch, tmp_path):
    class One:
        def __init__(self, minutes):
            self.n = 0

        def spent(self):
            self.n += 1
            return self.n > 2
    monkeypatch.setattr(E, "Deadline", One)
    res = go(monkeypatch, tmp_path, {"a_file": old_long("A", [("World", "", 2025, *GEN, 1.0)]), **BOTH})
    assert "a_file" not in res.asked and sorted(res.asked) == sorted([NEW_Y, NEW_M])
    assert E.public_keys(YEARLY) <= {k for k, _d in stored(tmp_path, YEARLY)}


# ---- a notice --------------------------------------------------------------------------------------
def test_a_notice_that_names_the_file_we_read_is_good(monkeypatch, tmp_path, capsys):
    res = go(monkeypatch, tmp_path, {**BOTH, MONTHLY: notice(NEW_M), YEARLY: notice(NEW_Y)})
    assert res.status == "ok", res.error
    assert f"{MONTHLY}: ended by Ember, we read {DS_M} instead" in capsys.readouterr().out


def test_the_notices_are_the_published_bytes():
    import hashlib
    for name, (sha, new, page) in PUBLISHED.items():
        text = notice(new, page).encode()
        assert hashlib.sha256(text).hexdigest() == sha, name
        assert ig.notice_address(ig.read_csv_bytes(text)) == f"{HOST}{new}.csv", name


def test_the_six_published_notices_are_no_error_beside_the_files_that_they_name(monkeypatch, tmp_path, capsys):
    """The state of Ember's bucket on 2026-12-24, with old rows of all six files in our store."""
    old = {n: old_long("A" if YEARLY in n else "M", [("World", "", 2025 if YEARLY in n else "2026-09-01", *GEN, 1.0)])
           for n in PUBLISHED}
    go(monkeypatch, tmp_path, old)
    us = {NEW_US + "yearly": wide("A", [2025]), NEW_US + "monthly": wide("M", ["2026-10-01"])}
    ended = {n: notice(new, page) for n, (_s, new, page) in PUBLISHED.items()}
    res = go(monkeypatch, tmp_path, {**BOTH, **us, **ended}, "v2")
    out = capsys.readouterr().out
    assert res.status == "ok" and all(f"{n}: ended by Ember, we read" in out for n in PUBLISHED), res.error
    gone = {**BOTH, **ended}                          # the two files for the US states are not in the list
    res = go(monkeypatch, tmp_path, gone, "v2")
    assert res.status == "partial" and res.error.count("we do not read it") == 2 and "us_" + YEARLY in res.error


def test_a_notice_for_a_file_that_we_never_took_is_no_error(monkeypatch, tmp_path, capsys):
    res = go(monkeypatch, tmp_path, {**BOTH, "never_ours": notice("somewhere/else")})
    assert res.status == "ok" and "never_ours" in side(tmp_path), res.error
    assert f"never_ours: a file that we never took, ended by Ember, new address {HOST}somewhere/else.csv" in capsys.readouterr().out


def test_a_notice_for_a_file_with_public_series_is_an_error_also_when_our_copy_is_not_there(monkeypatch, tmp_path):
    res = go(monkeypatch, tmp_path, {NEW_Y: BOTH[NEW_Y], MONTHLY: notice("somewhere/else")})
    assert not os.path.exists(os.path.join(str(tmp_path), MONTHLY + ".parquet"))
    assert res.status == "partial" and f"{MONTHLY}: Ember replaced this file, new address {HOST}somewhere/else.csv" in res.error, res.error


@pytest.mark.parametrize("addr, name", [("generation/outputs/release_generation_monthly_v3", MONTHLY),
                                        (NEW_Y, MONTHLY), ("somewhere/else", "price_daily")])
def test_a_notice_with_another_address_is_an_error_with_that_address(monkeypatch, tmp_path, addr, name):
    if name == "price_daily":                                      # a file of ours that moved
        go(monkeypatch, tmp_path, {name: old_long("A", [("World", "", 2025, *GEN, 1.0)])}, "v0")
    res = go(monkeypatch, tmp_path, {**BOTH, name: notice(addr)})
    assert res.status == "partial" and f"{HOST}{addr}.csv" in res.error and name in res.error, res.error
    assert not side(tmp_path).get(name, "").startswith("v1")
    assert E.public_keys(MONTHLY) <= {k for k, _d in stored(tmp_path, MONTHLY)}, "the other files must go on"


def test_a_notice_that_was_sealed_before_is_found_on_the_next_pass(monkeypatch, tmp_path):
    """Four notices had their stamps stored by the old code, with our old rows still held."""
    text = notice("gone/away")
    go(monkeypatch, tmp_path, {**BOTH, "price_daily": old_long("A", [("World", "", 2025, *GEN, 1.0)])})
    s = side(tmp_path)
    s["price_daily"] = f"v9|{len(text)}"
    E._save_sidecar(str(tmp_path), s)
    ver = {NEW_Y: "v1", NEW_M: "v1", "price_daily": "v9"}
    for _ in range(2):                                             # and again on each later pass
        res = go(monkeypatch, tmp_path, {**BOTH, "price_daily": text}, ver)
        assert res.status == "partial" and HOST + "gone/away.csv" in res.error, res.error
    assert len(stored(tmp_path, "price_daily")) == 1


def test_a_notice_without_the_header_is_found_by_its_text():
    df = ig.read_csv_bytes(b"info\nThis dataset is no longer updated; see https://x.org/public-downloads/a/b.csv\n")
    assert ig.notice_address(df) == "https://x.org/public-downloads/a/b.csv"
    assert ig.notice_address(ig.read_csv_bytes(b"notice,new_url\nstopped,\n")) == ""
    assert ig.notice_address(ig.read_csv_bytes(wide("A", [2025]).encode())) is None


def test_a_file_without_a_data_row_or_with_no_readable_row_is_an_error(monkeypatch, tmp_path):
    head = old_long("A", [])
    ok = old_long("A", [("World", "", 2025, *GEN, 1.0)])
    bad = old_long("A", [("World", "", 2025, *GEN, "x")])
    go(monkeypatch, tmp_path, {**BOTH, "held": ok, "held2": ok})
    res = go(monkeypatch, tmp_path, {**BOTH, "held": bad, "held2": head, "new": head}, "v2")
    assert res.status == "partial", res.error
    for want in ("held: parsed to 0 rows, stored rows kept", "held2: no data row in the file, stored rows kept",
                 "new: no data row in the file"):
        assert want in res.error, res.error
    assert not {"new"} & set(side(tmp_path)) and side(tmp_path)["held"].startswith("v1")


def test_negative_control_a_file_that_is_no_series_and_was_never_held_stays_quiet(monkeypatch, tmp_path):
    res = go(monkeypatch, tmp_path, {**BOTH, "links": "name,url\nmine,https://x.org/a\n"})
    assert res.status == "ok" and "links" in side(tmp_path), res.error


# ---- nothing leaves in silence ---------------------------------------------------------------------
def test_a_year_that_the_new_edition_lacks_is_named_and_kept(monkeypatch, tmp_path, capsys):
    go(monkeypatch, tmp_path, BOTH)
    m = "|".join(GEN)
    places = PLACES + [("France", "FRA")]
    go(monkeypatch, tmp_path, {**BOTH, NEW_Y: wide("A", [2023, 2024, 2025], places)}, "v2")
    files = {**BOTH, NEW_Y: wide("A", [2024, 2025], places, plus=0.5)}
    for _ in range(2):                                             # it is said again until a person looked
        res = go(monkeypatch, tmp_path, files, "v3")
        assert res.status == "partial" and "lacks 0 public series and 42 stored row(s)" in res.error, res.error
    out = capsys.readouterr().out
    assert f"only ours, kept: World|{m} 2023-12-31" in out and "7 stored row(s) of series that are not public" in out
    got = stored(tmp_path, YEARLY)
    assert got[(f"World|{m}", "2023-12-31")] == 9.0 and got[(f"World|{m}", "2025-12-31")] == 9.5
    monkeypatch.setattr(E, "_ONLY_OURS_PROVEN", {(YEARLY, k, d): "read" for k, d in got if d == "2023-12-31"})
    assert not side(tmp_path)[E.FEED + DS_Y].startswith("v3")
    assert go(monkeypatch, tmp_path, files, "v3").status == "ok"
    assert side(tmp_path)[E.FEED + DS_Y].startswith("v3")
    assert go(monkeypatch, tmp_path, files, "v3").status == "no_change"


def test_a_public_series_that_the_new_edition_lacks_is_named(monkeypatch, tmp_path):
    res = go(monkeypatch, tmp_path, {**BOTH, NEW_Y: wide("A", [2025], [p for p in PLACES if p[1] != "DEU"])})
    assert res.status == "partial" and "lacks 7 public series" in res.error and "DEU|" in res.error, res.error
    assert E.FEED + DS_Y not in side(tmp_path)


def test_a_renamed_source_is_an_error_and_not_an_empty_series(monkeypatch, tmp_path):
    src = {("Total" if k == "Total generation" else k): v for k, v in SOURCES.items()}
    res = go(monkeypatch, tmp_path, {**BOTH, NEW_M: wide("M", ["2026-10-01"], sources=src)})
    assert res.status == "partial" and "lacks 6 public series" in res.error, res.error


def test_other_measures_of_the_old_file_stay_and_are_not_called_lost(monkeypatch, tmp_path, capsys):
    head = ("Electricity demand", "Demand per capita", "Demand per capita", "MWh")
    go(monkeypatch, tmp_path, {YEARLY: old_long("A", [("World", "", 2025, *head, 7.0), ("World", "", 2025, *GEN, 1.0)])})
    res = go(monkeypatch, tmp_path, {**BOTH, YEARLY: notice(NEW_Y)}, "v2")
    got, out = stored(tmp_path, YEARLY), capsys.readouterr().out
    assert res.status == "ok" and got[("World|" + "|".join(head), "2025-12-31")] == 7.0, res.error
    assert got[("World|" + "|".join(GEN), "2025-12-31")] == 9.0 and "only ours" not in out
    assert f"1 stored row(s) of series that are not public are not in the new edition, kept: {'|'.join(head)}, newest 2025-12-31" in out


def test_the_other_measures_that_we_hold_follow_the_same_edition(monkeypatch, tmp_path):
    """Without this the stored file would hold a new total beside the coal of July. Capitals may differ."""
    held = [(("Electricity generation", "Fuel", "Coal", "TWh"), 3.0), (("Electricity generation", "Fuel", "COAL", "%"), 3.1),
            (("Power sector emissions", "Fuel", "Coal", "mtCO2"), 3.2)]
    go(monkeypatch, tmp_path, {YEARLY: old_long("A", [("World", "", 2025, *m, 77.0) for m, _v in held])})
    go(monkeypatch, tmp_path, {**BOTH, YEARLY: notice(NEW_Y)}, "v2")
    got = stored(tmp_path, YEARLY)
    for m, want in held:
        assert got[("World|" + "|".join(m), "2025-12-31")] == want, m


def test_a_stop_between_the_merge_and_the_stamps_loses_no_changed_series(monkeypatch, tmp_path):
    def _die(out_dir, data):
        raise KeyboardInterrupt
    with monkeypatch.context() as mp:
        mp.setattr(E, "_save_sidecar", _die)
        with pytest.raises(KeyboardInterrupt):
            go(mp, tmp_path, BOTH)
    assert len(stored(tmp_path, YEARLY)) and not side(tmp_path)
    res = go(monkeypatch, tmp_path, BOTH)
    want = {f"{s}:{k}" for s in (YEARLY, MONTHLY) for k in E.public_keys(s)}
    assert want <= set(res.changed_keys) and orchestrate._should_derive_csvs(res.status), (res.status, res.error)


def test_the_first_pass_gives_all_60_public_ids(monkeypatch, tmp_path):
    """Through the orchestrator's own way back from a changed key to a catalogue id."""
    import sqlite3
    res = go(monkeypatch, tmp_path, BOTH)
    from connectors.ember import connector as C
    ids = ([f"ember:A:{m}:{g}" for m in C.YEARLY_METRICS for g in C.YEARLY_GEO]
           + [f"ember:M:{m}:{g}" for m in C.MONTHLY_METRICS for g in C.MONTHLY_GEO])
    db = tmp_path / "catalog.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT)")
    con.executemany("INSERT INTO series VALUES (?,'ember')", [(i,) for i in ids])
    con.commit()
    con.close()
    monkeypatch.setattr(orchestrate.config, "BACKEND", "r2")
    monkeypatch.setenv("ECONDL_CATALOG", str(db))
    got, _un = orchestrate._catalog_ids_for("ember", list(res.changed_keys))
    assert len(ids) == 60 and sorted(got) == sorted(ids)


def test_a_refused_merge_stores_no_stamp_and_the_other_files_go_on(monkeypatch, tmp_path):
    real = E.merge.merge_and_write

    def _refuse(path, tbl, **kw):
        if os.path.basename(path) == YEARLY + ".parquet":
            raise E.DefinitiveError("would shrink")
        return real(path, tbl, **kw)
    with monkeypatch.context() as mp:
        mp.setattr(E.merge, "merge_and_write", _refuse)
        res = go(mp, tmp_path, BOTH)
    assert res.status == "partial" and "merge guard" in res.error and YEARLY in res.error, res.error
    assert E.FEED + DS_Y not in side(tmp_path) and E.FEED + DS_M in side(tmp_path)
    assert go(monkeypatch, tmp_path, BOTH).status == "ok" and E.FEED + DS_Y in side(tmp_path)


def test_a_new_feed_rule_changes_the_probe(monkeypatch, tmp_path):
    go(monkeypatch, tmp_path, BOTH)
    was = E.current_vintage(None)
    assert was.startswith("ember:") and was == E.current_vintage(None)
    monkeypatch.setattr(E, "FEED_RULE", "other")
    assert E.current_vintage(None) != was


def test_an_empty_cell_is_no_zero(monkeypatch, tmp_path):
    go(monkeypatch, tmp_path, BOTH)
    text = wide("A", [2024, 2025]).replace("World,,2025,Total generation,9.000", "World,,2025,Total generation,")
    res = go(monkeypatch, tmp_path, {**BOTH, NEW_Y: text}, "v2")
    assert "only" not in (res.error or "") and "1 stored row(s) of public series" in res.error, res.error
    assert stored(tmp_path, YEARLY)[("World|" + "|".join(GEN), "2025-12-31")] == 9.0


@pytest.mark.parametrize("addr", [
    "http://files.ember-energy.org/" + PRE + NEW_M + ".csv", "https://files.ember-energy.org.evil.org/" + PRE + NEW_M + ".csv",
    "https://example.org/?u=https://files.ember-energy.org/" + PRE + NEW_M + ".csv", HOST + "old/" + NEW_M + ".csv", ""])
def test_an_address_that_only_looks_like_ours_is_an_error(monkeypatch, tmp_path, addr):
    text = f'notice,new_url\n"This file is no longer updated.",{addr}\n'
    res = go(monkeypatch, tmp_path, {**BOTH, MONTHLY: text})
    assert res.status == "partial" and f"new address {addr or 'not given'}" in res.error, res.error


def test_both_hosts_of_ember_are_read_as_the_same_object():
    want = f"{PRE}{NEW_M}.csv"
    assert ig.notice_object("https://files.ember-energy.org/" + want) == want == ig.notice_object(ig.GCS_OBJ + want)


def test_a_small_data_file_is_no_notice(monkeypatch, tmp_path):
    small = "year,plumes_pct\n2023,10.5\n2024,20.5\n"
    go(monkeypatch, tmp_path, {**BOTH, "plumes": small})
    res = go(monkeypatch, tmp_path, {**BOTH, "plumes": small})
    assert "plumes" in res.asked and res.status == "no_change", res.error


def test_a_release_file_that_left_the_list_is_an_error(monkeypatch, tmp_path):
    go(monkeypatch, tmp_path, BOTH)
    res = go(monkeypatch, tmp_path, {NEW_Y: BOTH[NEW_Y], MONTHLY: notice(NEW_M)})
    assert res.status == "partial" and f"{DS_M} is not in Ember's list" in res.error, res.error
    assert HOST + NEW_M in res.error


def test_negative_control_the_old_file_alone_with_data_is_read_as_before(monkeypatch, tmp_path):
    res = go(monkeypatch, tmp_path, {YEARLY: old_long("A", [("World", "", 2025, *GEN, 1.0)])})
    assert res.status == "ok" and len(stored(tmp_path, YEARLY)) == 1, res.error
    assert go(monkeypatch, tmp_path, {YEARLY: old_long("A", [("World", "", 2025, *GEN, 1.0)])}).status == "no_change"


def test_an_old_file_with_data_beside_its_successor_is_not_mixed_in(monkeypatch, tmp_path):
    res = go(monkeypatch, tmp_path, {**BOTH, YEARLY: old_long("A", [("World", "", 2025, *GEN, 1.0)])})
    assert res.status == "partial" and f"{YEARLY}: is a data file again" in res.error, res.error
    assert stored(tmp_path, YEARLY)[("World|" + "|".join(GEN), "2025-12-31")] == 9.0


# ---- the tables ------------------------------------------------------------------------------------
def test_every_measure_of_the_resolver_has_a_place_in_the_new_files():
    import core.derive_csv  # noqa: F401
    from econdl import _resolve as R
    assert {d for f in R._EMBER_METRICS.values() for d in f.values()} == set(ig.RELEASE_METRICS)
    assert {s + ".parquet" for s in ig.RELEASE_FEEDS.values()} == set(R._EMBER_FILE.values())
    assert {ig.dataset_id(f"{PRE}{n}.csv") for n in (NEW_Y, NEW_M)} == set(ig.RELEASE_FEEDS)


def test_the_public_monthly_places_are_those_of_the_connector():
    from connectors.ember import connector as C
    assert set(E._PUBLIC_MONTHLY_GEO) == set(C.MONTHLY_GEO)
    assert len(E.public_keys(YEARLY)) == len(C.YEARLY_GEO) * len(C.YEARLY_METRICS)


def test_a_partial_pass_still_makes_the_csvs():
    assert orchestrate._should_derive_csvs("partial")
    assert dt.date(2026, 10, 1) == ig.parse_date("2026-10-01")
