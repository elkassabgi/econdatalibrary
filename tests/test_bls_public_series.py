"""bls makes the CSV of every PUBLIC series whose value changed, and never loses one (2026-12-23).

THE FAULT. The changed-series report of a pass holds at most CURSOR_CAP keys. bls filled it survey by survey, so the
CPI, payroll and unemployment series that the library serves were not in it: their CSVs were not made, and the next
quiet pass moved the public last_updated.

Everything goes through the real run_once, the real merge and a real local store and state store. Replaced: the BLS
network calls (probe and download), the catalogue read, the CSV bytes and the PUT.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import shutil
import sqlite3
import types

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from tests.test_drain_retry_on_no_change import _Strategy, rig  # noqa: E402,F401 - rig is a fixture
from updater import config, orchestrate, registry  # noqa: E402
from updater.errors import DefinitiveError, TransientError  # noqa: E402
from updater.strategies.base import Result  # noqa: E402
from updater.strategies.fetchers import _common as C  # noqa: E402
from updater.strategies.fetchers import _owed_mark as O  # noqa: E402
from updater.strategies.fetchers import bls as B  # noqa: E402

N = "2026-11-01"

CPI, CORE, JOBS = "CUUR0000SA0", "CUUR0000SA0L1E", "CES0000000001"
PUBLIC = {CPI, CORE, JOBS}
HEAD = "series_id\tyear\tperiod\tvalue\tfootnote_codes\n"


class Bls:
    """BLS with three surveys; `ca` (alphabetically first) holds more series than the cap and none is public."""

    def __init__(self, rig, mp):  # noqa: F811
        self.rig, self.mp, self.reads = rig, mp, []
        self.down = set()                                    # surveys whose download fails
        self.odd = {}                                        # {survey: the body served in place of its data}
        self.data = {(f"CAUR{i:07d}", 2026, 10): 1.0 for i in range(6)}
        self.data.update({(k, 2026, m): 100.0 + m for k in PUBLIC for m in (9, 10)})
        self.ver = {"ca": 1, "cu": 1, "ce": 1}
        self.dir = config.source_dir("bls")
        os.makedirs(self.dir, exist_ok=True)
        self.mark = os.path.join(self.dir, "_owed_keys.json")
        for sv in self.ver:
            rows = sorted(k for k in self.data if k[0][:2].lower() == sv)
            pq.write_table(pa.table({
                "series_id": pa.array([r[0] for r in rows], pa.string()),
                "obs_date": pa.array([dt.date(r[1], r[2], 1) for r in rows], pa.date32()),
                "value": pa.array([self.data[r] for r in rows], pa.float64()),
                "period": pa.array([f"M{r[2]:02d}" for r in rows], pa.string())}), self.file(sv))
        mp.setattr(B, "CURSOR_CAP", 3)
        mp.setattr(B, "public_keys", lambda s: set(PUBLIC))
        mp.setattr(B, "_session", lambda: None)
        mp.setattr(B, "_survey_vintage", lambda s, sv, r=None: (f"v{self.ver[sv]}", [f"{sv}.data.0.Current"], False, False))
        mp.setattr(B, "_download", self._download)
        mp.setattr(orchestrate, "_map_changed", lambda s, changed, merge_measured: ([f"{s}:{k}" for k in changed], []))

    def file(self, sv):
        return os.path.join(self.dir, f"{sv}.parquet")

    def _download(self, sess, sv, f, dest):
        self.reads.append(sv)
        if sv in self.down:
            raise TransientError("planted outage")
        with open(dest, "w", encoding="utf-8") as fh:
            fh.write(HEAD)
            if sv in self.odd:
                fh.write(self.odd[sv])
                return
            for (k, y, m), v in sorted(self.data.items()):
                if k[:2].lower() == sv:
                    fh.write(f"{k}\t{y}\tM{m:02d}\t{v}\t\n")

    def publish(self, sv, rows):
        self.data.update(rows)
        self.ver[sv] += 1

    def turn(self):
        self.rig.derived.clear()
        self.reads.clear()
        s = _Strategy(vintage="v2")
        s.run = lambda unit, since=None: B.update(unit, since)
        ((_unit, status),) = self.rig.run(strategy=s, sources=("bls",))
        return status, {i.split(":", 1)[1] for i in self.rig.derived}

    def store(self, k, day):
        t = pq.read_table(self.file(B._survey_of(k))).to_pydict()
        return {(a, str(d)): v for a, d, v in zip(t["series_id"], t["obs_date"], t["value"])}.get((k, day))

    def form(self):
        with open(self.mark, encoding="utf-8") as fh:
            return json.load(fh).get("form")


@pytest.fixture
def bls(rig, monkeypatch):  # noqa: F811
    return Bls(rig, monkeypatch)


@pytest.fixture
def settled(bls):
    assert bls.turn() == ("ok", PUBLIC), "the first pass with an absent mark makes every public CSV once"
    assert bls.turn() == ("no_change", set()), "and then nothing is owed"
    assert bls.reads == [], "an unmoved survey without a debt is not read"
    return bls


def test_a_new_month_reaches_cpi_although_an_earlier_survey_fills_the_cap(settled):
    settled.publish("ca", {(f"CAUR{i:07d}", 2026, 11): 2.0 for i in range(6)})
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    assert settled.turn() == ("ok", {CPI}), "CORE did not change, and no ca series has a CSV"
    assert settled.store(CPI, N) == 336.04
    assert not settled.rig.state.full_rederives_owed(), "a changed series without a catalogue row is no debt"
    assert settled.turn() == ("no_change", set())


def test_a_revision_without_a_new_row_makes_the_csv(settled):
    settled.publish("ce", {(JOBS, 2026, 9): 159209.0})
    assert settled.turn() == ("ok", {JOBS})
    assert settled.store(JOBS, "2026-09-01") == 159209.0


def test_the_same_values_again_make_nothing(settled):
    settled.publish("cu", {})
    assert settled.turn() == ("no_change", set())
    assert settled.reads == ["cu"], "positive control: the survey was read"


def test_a_lost_csv_step_is_repaired_by_a_later_pass(settled, monkeypatch):
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_derive_changed_csvs", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("planted")))
        assert settled.turn()[1] == set()
    assert settled.form() == "handed"
    assert settled.turn()[1] == {CPI}, "BLS did not move, the store is right, and the CSV is made"
    assert settled.reads == ["cu"], "only the survey that owes is read again"
    assert settled.turn() == ("no_change", set())


def test_an_owed_series_survives_an_outage_of_its_survey(bls):
    bls.down = {"cu"}
    status, made = bls.turn()
    assert (status, made) == ("partial", {JOBS})
    assert bls.form() == "handed"
    bls.down = set()
    assert bls.turn() == ("ok", {CPI, CORE}), "the series that was delivered is not made again"
    assert bls.turn() == ("no_change", set())


def test_a_kill_after_the_merge_owes_every_public_series(settled, monkeypatch):
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    real = B.merge.merge_and_write

    def merge_then_die(*a, **k):
        real(*a, **k)
        raise KeyboardInterrupt
    with monkeypatch.context() as m:
        m.setattr(B.merge, "merge_and_write", merge_then_die)
        with pytest.raises(KeyboardInterrupt):
            B.update(None, None)
    assert settled.form() == "merging"
    assert settled.turn()[1] == PUBLIC


GONE = "CUUR0000GONE"


@pytest.fixture
def rowless(bls, monkeypatch):
    monkeypatch.setattr(B, "public_keys", lambda s: PUBLIC | {GONE})
    assert bls.turn() == ("ok", PUBLIC), "the others are delivered, and the pass keeps the status that they earned"
    for _ in range(2):
        assert bls.turn() == ("no_change", set())
        assert bls.reads == [], "it stays in sight, and no survey is downloaded for it"
        assert f"[1 public series: {GONE} since" in _last_error(bls)
    return bls


def test_a_catalogued_series_without_any_row_is_paid_when_its_row_comes(rowless):
    rowless.publish("ce", {(JOBS, 2026, 11): 1.0})
    before = rowless.rig.state.get_unit("bls", "_all")["last_success_utc"]
    assert before and rowless.turn() == ("ok", {JOBS}), "a new payroll number has a new date beside the dead series"
    assert O.HANDED == rowless.form() and GONE in _last_error(rowless)
    rowless.publish("cu", {(GONE, 2026, 11): 5.0})
    assert rowless.turn() == ("ok", {GONE})
    assert rowless.turn() == ("no_change", set()) and _mark(rowless) == {}
    assert "WITHOUT DATA" not in _last_error(rowless)


def test_a_row_that_came_in_a_pass_that_another_survey_stopped_is_still_paid(rowless):
    rowless.publish("cu", {(GONE, 2026, 11): 5.0})
    rowless.ver["ce"] += 1
    rowless.odd = {"ce": "X\t2026\tM10\t-\t\n"}             # a body without one usable row: finalize raises at the end
    assert rowless.turn() == ("partial", set()), "run_once books a raised structural break as partial, without a CSV step"
    assert "structural break" in _last_error(rowless) and rowless.form() == O.OWED, "it was raised: nothing was handed over"
    assert rowless.store(GONE, N) == 5.0, "positive control: the row was merged before the stop"
    assert GONE in _mark(rowless)["keys"] and "unread" not in _mark(rowless)
    rowless.odd = {}
    assert rowless.turn() == ("ok", {GONE}), "BLS does not move cu again, and the CSV is made"


@pytest.mark.parametrize("closed", [GONE, "cu"])
def test_a_catalogued_series_without_any_row_leaves_when_a_person_closes_it(rowless, monkeypatch, capsys, closed):
    monkeypatch.setattr(B, "_closed_debts", lambda: {closed: "BLS ended this series"})
    capsys.readouterr()
    assert rowless.turn() == ("no_change", set())
    assert "BLS ended this series" in capsys.readouterr().out and _mark(rowless) == {}
    assert "WITHOUT DATA" not in _last_error(rowless)


def test_a_closed_survey_does_not_drop_a_series_that_has_rows(settled, monkeypatch):
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    monkeypatch.setattr(B, "_closed_debts", lambda: {"cu": "BLS ended this survey"})
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_derive_changed_csvs", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("planted")))
        settled.turn()
    settled.down = {"cu"}
    assert settled.turn() == ("partial", set()) and _mark(settled)["keys"] == [CPI]
    settled.down = set()
    assert settled.turn() == ("ok", {CPI})


def test_a_series_that_is_closed_by_its_own_id_leaves_only_when_it_cannot_be_paid(settled, monkeypatch):
    monkeypatch.setattr(B, "_closed_debts", lambda: {CPI: "a person closed exactly this one"})
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    assert settled.turn() == ("ok", {CPI}), "it can be paid, so it is"
    settled.publish("cu", {(CPI, 2026, 11): 337.0})
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_derive_changed_csvs", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("planted")))
        settled.turn()
    settled.down = {"cu"}
    assert settled.turn() == ("partial", set()) and _mark(settled) == {}


def test_a_catalogued_series_without_any_row_leaves_with_its_catalogue_row(rowless, monkeypatch):
    monkeypatch.setattr(B, "public_keys", lambda s: set(PUBLIC))
    assert rowless.turn() == ("no_change", set()) and _mark(rowless) == {}


def test_health_and_the_mail_name_a_series_without_data_although_the_pass_is_ok(rowless, tmp_path, monkeypatch, capsys):
    import html as H
    from tests.test_csv_retry_backlog import SRC, _digest, _healthy
    from updater import health, send_digest
    from updater.state import StateStore
    err, now = _last_error(rowless), dt.datetime.now(dt.timezone.utc)
    assert err.startswith(B.NO_DATA + " since "), "health reads exactly these words back"
    rows = {}
    for name, e in (("clean", None), ("held", "hand-over ab12: " + err)):
        st = StateStore(path=str(tmp_path / f"{name}.db"))
        _healthy(st, now, err=e)
        rows[name] = next(x for x in health.assess(store=st)["sources"] if x["source"] == SRC)
        st.close()
    assert rows["clean"]["health"] != "ATTENTION" and rows["clean"]["no_data_hold"] is None
    assert rows["held"]["health"] == "ATTENTION" and rows["held"]["no_data_hold"]["age_days"] is not None
    said = rows["held"]["attention"][0]
    assert said.startswith("CATALOGUED WITHOUT DATA since ") and GONE in said and "csv_debt_closed" in said
    at = "2026-12-01T00:00:00+00:00"
    sent = _digest(tmp_path, monkeypatch, capsys, [], [("bls", "no_change", at[:10], at, err, at)])
    for name, body in (("TEXT", sent["body"]), ("HTML", H.unescape(sent["html"]))):
        assert "CATALOGUED WITHOUT DATA (ATTENTION): 1 source(s)" in body, name
        assert "bls (not live): CATALOGUED WITHOUT DATA since" in body and GONE in body, name
    assert send_digest.no_data_lines([("bls", "ok", None, None, "+3 new rows", None)], now) == []


def test_an_unreadable_catalogue_stops_the_pass_before_a_merge(settled, monkeypatch):
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    monkeypatch.setattr(B, "public_keys", lambda s: (_ for _ in ()).throw(TransientError("planted")))
    assert settled.turn()[0] == "transient_fail"
    assert settled.store(CPI, N) is None


def test_a_catalogue_without_a_bls_row_stops_the_pass_and_keeps_the_debt(bls, tmp_path, monkeypatch):
    bls.down = {"cu"}
    bls.turn()                                               # CPI and CORE stay owed
    with open(bls.mark, encoding="utf-8") as fh:
        before = fh.read()
    bls.down = set()
    root = tmp_path / "empty_catalogue"
    os.makedirs(root / "data")
    con = sqlite3.connect(root / "data" / "catalog.db")
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT)")
    con.execute("INSERT INTO series VALUES ('blsx:NO', 'blsx')")
    con.commit()
    con.close()
    with monkeypatch.context() as m:
        m.setattr(B, "public_keys", C.public_keys)           # the real one
        m.setattr(config, "ROOT", str(root))
        with pytest.raises(TransientError, match="no series of this source"):
            B.update(None, None)
    with open(bls.mark, encoding="utf-8") as fh:
        assert fh.read() == before
    assert {CPI, CORE} <= bls.turn()[1], "the debt is paid when the catalogue is there again"


def test_an_owed_id_that_left_the_catalogue_is_named(bls, monkeypatch, capsys):
    bls.down = {"cu"}
    bls.turn()
    bls.down = set()
    monkeypatch.setattr(B, "public_keys", lambda s: PUBLIC - {CORE})
    assert CPI in bls.turn()[1]
    said = [x for x in capsys.readouterr().out.splitlines() if "no longer in the catalogue" in x]
    assert len(said) == 1 and said[0].rsplit(": ", 1)[1] == CORE, "CORE alone (its id begins with the id of CPI)"


@pytest.mark.parametrize("odd", ["table:cax", "table:ca:", "table:CA", "group:ca"])
def test_an_id_of_an_unknown_form_stops_the_pass_before_a_read(settled, monkeypatch, odd):
    monkeypatch.setattr(B, "public_keys", lambda s: PUBLIC | {odd})
    settled.publish("cu", {(CPI, 2026, 11): 336.04})
    settled.reads.clear()
    with pytest.raises(DefinitiveError, match=odd):
        B.update(None, None)
    assert settled.reads == [] and settled.store(CPI, N) is None


# ---- bls, table ids ------------------------------------------------------------------------------------------

HEAD_0, HEAD_9, OTHER_CU = "table:ca:CAUR0000", "table:ca:CAUR9999", "table:cu:other"
TABLES = PUBLIC | {HEAD_0, HEAD_9, OTHER_CU}


@pytest.fixture
def tables(bls, monkeypatch):
    monkeypatch.setattr(B, "public_keys", lambda s: set(TABLES))
    bls.data.update({("CAUR9999001", 2026, m): 7.0 for m in (9, 10)})
    bls.data[(CPI, 2025, 13)] = 105.0                        # an annual average: the only kind of row that OTHER_CU holds
    bls.ver["ca"] += 1
    bls.ver["cu"] += 1
    assert bls.turn() == ("ok", TABLES), "every public id once"
    assert bls.turn() == ("no_change", set())
    return bls


def test_the_flag_and_the_resolver_know_table_ids_together(bls):
    from econdl import _resolve
    assert B.TABLE_IDS is True
    got = _resolve.resolve("bls:" + HEAD_0, os.path.dirname(bls.dir)).parquet_path
    assert os.path.normcase(os.path.abspath(got)) == os.path.normcase(os.path.abspath(bls.file("ca")))


def test_a_changed_series_names_its_table_and_no_other(tables):
    tables.publish("ca", {("CAUR0000003", 2026, 11): 2.0})
    assert tables.turn() == ("ok", {HEAD_0})
    assert tables.turn() == ("no_change", set())


def test_a_revision_in_a_table_makes_its_csv(tables):
    tables.publish("ca", {("CAUR9999001", 2026, 9): 8.0})
    assert tables.turn() == ("ok", {HEAD_9})


def test_a_series_outside_every_table_names_nothing(tables):
    tables.publish("ca", {("CAUR5555001", 2026, 11): 2.0})
    assert tables.turn()[1] == set()
    assert tables.store("CAUR5555001", N) == 2.0, "positive control: it was merged"


def test_a_series_and_the_table_of_its_averages_are_both_named(tables):
    tables.publish("cu", {(CPI, 2026, 11): 336.04})
    assert tables.turn() == ("ok", {CPI, OTHER_CU}), "CORE did not change"


def test_the_same_table_values_again_make_nothing(tables):
    tables.publish("ca", {})
    assert tables.turn() == ("no_change", set())
    assert tables.reads == ["ca"]


def test_a_lost_csv_step_of_a_table_is_repaired(tables, monkeypatch):
    tables.publish("ca", {("CAUR0000003", 2026, 11): 2.0})
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_derive_changed_csvs", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("planted")))
        assert tables.turn()[1] == set()
    assert tables.turn()[1] == {HEAD_0}
    assert tables.turn() == ("no_change", set())


def test_a_table_without_a_row_stays_in_sight_and_is_paid_when_a_row_comes(bls, monkeypatch):
    monkeypatch.setattr(B, "public_keys", lambda s: PUBLIC | {HEAD_0, "table:ca:CAUZ"})
    assert bls.turn() == ("ok", PUBLIC | {HEAD_0})
    assert bls.turn() == ("no_change", set()) and bls.reads == []
    assert "[1 public series: table:ca:CAUZ since" in _last_error(bls)
    bls.publish("ca", {("CAUZ0000001", 2026, 11): 1.0})
    bls.ver["ce"] += 1
    bls.odd = {"ce": "X\t2026\tM10\t-\t\n"}                     # another survey stops the pass after the merge
    assert bls.turn()[1] == set() and "unread" not in _mark(bls)
    bls.odd = {}
    assert bls.turn() == ("ok", {"table:ca:CAUZ"})
    assert bls.turn() == ("no_change", set())


def test_a_table_survey_with_a_series_of_another_survey_is_not_merged(tables):
    tables.publish("ca", {("CAUR0000003", 2026, 11): 2.0})
    tables.odd = {"ca": "CAUR0000003\t2026\tM11\t2.0\t\nNWUR0000001\t2026\tM11\t3.0\t\n"}
    assert tables.turn() == ("partial", set())
    assert "1 series do not begin with ca (first: NWUR0000001) - not merged" in _last_error(tables)
    assert tables.store("CAUR0000003", N) is None
    tables.odd = {}
    assert tables.turn() == ("ok", {HEAD_0})


def test_many_single_series_use_the_merge_report_with_the_same_answer(settled, monkeypatch):
    monkeypatch.setattr(B, "COMPARE_MAX", 1)
    monkeypatch.setattr(B, "_public_rows", lambda *a: pytest.fail("cu has 2 public series: no dict comparison"))
    settled.publish("cu", {(CORE, 2026, 9): 1.5})
    assert settled.turn() == ("ok", {CORE})


@pytest.mark.parametrize("text", [False, True])
def test_newest_dates_of_every_id_form(tmp_path, text):
    p = str(tmp_path / "ca.parquet")
    days = ["2026-01-01", "2026-03-01", "2026-02-01", "2025-12-31", "2024-12-31"]
    pq.write_table(pa.table({"series_id": ["CAA1", "CAA2", "CAB1", "CAB1", "CAA2"],
                             "period": ["M01", "M03", "M02", "M13", "M13"], "obs_date": pa.array(
        days if text else [dt.date.fromisoformat(d) for d in days], pa.string() if text else pa.date32())}), p)
    assert B._newest_dates(p, {"CAA1", "CAZZ", "table:ca", "table:ca:other", "table:ca:CAA", "table:ca:CAB1",
                               "table:ca:CAX", "table:ca:other:CAA", "table:ca:other:CAA1"}) == {
        "CAA1": days[0], "table:ca": days[1], "table:ca:other": days[3], "table:ca:other:CAA": days[4], "table:ca:CAA": days[1],
        "table:ca:CAB1": days[2]}
    assert B._newest_dates(str(tmp_path / "absent.parquet"), set()) == {}, "nothing asked, nothing read"


def test_public_keys_reads_the_catalogue_and_fails_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ROOT", str(tmp_path))
    with pytest.raises(TransientError):
        C.public_keys("bls")
    os.makedirs(tmp_path / "data")
    con = sqlite3.connect(tmp_path / "data" / "catalog.db")
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT)")
    con.executemany("INSERT INTO series VALUES (?,?)", [("bls:" + CPI, "bls"), ("blsx:NO", "blsx"), ("bl:NO", "bl")])
    con.commit()
    con.close()
    assert C.public_keys("bls") == {CPI}


# ---- what could not be paid stays owed, alone and in sight ----------------------------------------------------------

CA = "CAUR0000003"


def _last_error(b):
    return b.rig.state.get_unit("bls", "_all")["last_error"]


def _mark(b):
    with open(b.mark, encoding="utf-8") as fh:
        return json.load(fh)


def test_one_survey_down_does_not_make_the_delivered_ones_again(bls, monkeypatch):
    monkeypatch.setattr(B, "public_keys", lambda s: PUBLIC | {CA})
    monkeypatch.setattr(O, "_utc", lambda: "2026-01-05T00:00:00Z")
    bls.down = {"cu"}
    assert bls.turn() == ("partial", {JOBS, CA})
    assert _mark(bls)["rest"] == [CPI, CORE]
    monkeypatch.setattr(O, "_utc", lambda: "2026-02-09T00:00:00Z")
    for _ in range(2):
        assert bls.turn() == ("partial", set()), "still down: nothing is derived twice"
        assert bls.reads == ["cu"]
    assert "2 public CSV(s) stay OWED: cu since 2026-01-05" in _last_error(bls)
    assert "planted outage" in _last_error(bls), "the reason is there"
    bls.down = set()
    assert bls.turn() == ("ok", {CPI, CORE})
    assert "unread" not in _mark(bls)
    assert bls.turn() == ("no_change", set()) and _mark(bls) == {}


def test_a_lost_csv_step_owes_both_parts_again(bls, monkeypatch):
    bls.down = {"cu"}
    with monkeypatch.context() as m:
        m.setattr(orchestrate, "_derive_changed_csvs", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("planted")))
        assert bls.turn()[1] == set()
    bls.down = set()
    assert bls.turn() == ("ok", PUBLIC)


def test_a_survey_without_a_tail_file_pays_from_the_store(bls, monkeypatch):
    real = B._survey_vintage
    monkeypatch.setattr(B, "_survey_vintage",
                        lambda s, sv, r=None: (None, [], False, False) if sv == "ce" else real(s, sv, r))
    assert bls.turn() == ("ok", PUBLIC)
    assert "ce" not in bls.reads
    assert bls.turn() == ("no_change", set()) and _mark(bls) == {}, "the mark is settled"


class _R2(B.blob.LocalBlob):
    """R2 on a folder; the client answers a HEAD as R2 does for a single-part object."""
    bucket = "econ-data"

    def __init__(self, root):
        super().__init__(root=str(root))

        def head(Bucket, Key):                                           # noqa: N803 - boto3's names
            return {"ContentLength": len(self.get(Key)), "ETag": f'"{self.etag(Key)}"', "LastModified": None}
        self.client = types.SimpleNamespace(head_object=head)


def test_under_r2_only_the_file_that_the_store_holds_pays_a_debt(bls, tmp_path, monkeypatch):
    monkeypatch.setattr(B, "public_keys", lambda s: {JOBS})
    monkeypatch.setattr(B, "_existing_surveys", lambda d: ["ce"])
    monkeypatch.setattr(B, "_survey_vintage", lambda s, sv, r=None: (None, [], False, False))
    stored = tmp_path / "bucket" / "clean_full" / "bls" / "ce.parquet"
    os.makedirs(stored.parent)
    shutil.copy(bls.file("ce"), stored)
    fake = _R2(tmp_path / "bucket")
    monkeypatch.setattr(B.blob, "_r2_routed", lambda: fake)
    t = pq.read_table(bls.file("ce"))
    pq.write_table(t.slice(0, t.num_rows - 1), bls.file("ce"))           # an older copy on this machine
    res = B.update(None, None)
    assert (res.status, res.changed_keys) == ("partial", {})
    assert "is not shown to equal the stored one (differs)" in res.error
    assert O.OwedMark(bls.dir, "bls").load()["keys"] == [JOBS]
    os.remove(bls.file("ce"))
    res = B.update(None, None)
    assert (res.status, res.changed_keys) == ("partial", {}) and "is not on this machine" in res.error
    shutil.copy(stored, bls.file("ce"))
    res = B.update(None, None)
    assert (res.status, set(res.changed_keys)) == ("ok", {JOBS})


def test_an_empty_download_says_so(bls):
    bls.odd = {"ce": ""}
    assert bls.turn() == ("partial", {CPI, CORE})
    assert "1 public CSV(s) stay OWED: ce since" in _last_error(bls) and "BLS served an empty file" in _last_error(bls)
    bls.odd = {}
    assert bls.turn() == ("ok", {JOBS})


def test_a_survey_without_a_stored_file_stays_owed_until_a_person_closes_it(bls, monkeypatch):
    monkeypatch.setattr(B, "public_keys", lambda s: PUBLIC | {"JTS000000000000000JOL"})
    assert bls.turn() == ("ok", PUBLIC)
    for _ in range(2):
        assert bls.turn() == ("no_change", set())
        assert "[1 public series: jt since" in _last_error(bls) and "no stored file of this survey" in _last_error(bls)
    monkeypatch.setattr(B, "_closed_debts", lambda: {"jt": "BLS ended this survey"})
    assert bls.turn() == ("no_change", set()) and _mark(bls) == {}


def test_the_closed_debts_come_from_the_registry_and_need_a_reason(monkeypatch):
    entry = {"source_id": "bls", "strategy": "bulk_snapshot_if_changed", "cadence": "weekly"}
    good = {"jt": "BLS ended this survey"}

    def problems(closed):
        found = registry.validate({"sources": [{**entry, "csv_debt_closed": closed}]})
        return [p for p in found if "csv_debt_closed" in p]
    assert problems(good) == []
    for bad in ({}, None, ["jt"], {"jt": ""}, {"jt": None}, {"jt": "x"}):
        assert problems(bad), bad
    monkeypatch.setattr(registry, "load", lambda: {"sources": [{**entry, "csv_debt_closed": good}]})
    assert B._closed_debts() == good


@pytest.mark.parametrize("rest,owes", [(["a"], {"a"}), (None, O.ALL)])
def test_a_settled_hand_over_leaves_the_rest_on_the_disk(tmp_path, monkeypatch, rest, owes):
    monkeypatch.setattr(config, "STATE_DB", str(tmp_path / "absent.db"))       # settled: no orchestrator
    m = O.OwedMark(str(tmp_path), "bls")
    m.hand_over(Result(status="ok"), {"b"}, O.ALL if rest is None else set(rest))
    assert O.OwedMark(str(tmp_path), "bls").debt(1)[:2] == (True, owes)
    again = O.OwedMark(str(tmp_path), "bls")
    assert again.load()["form"] == "owed" and again.debt(1)[:2] == (True, owes), "a kill before the merge loses nothing"


@pytest.mark.parametrize("wrong", [None, True, "5", 5.0])
@pytest.mark.parametrize("marked", [False, True])
def test_the_owed_mark_refuses_a_row_count_that_is_not_a_number(tmp_path, monkeypatch, wrong, marked):
    monkeypatch.setattr(config, "STATE_DB", str(tmp_path / "absent.db"))
    m = O.OwedMark(str(tmp_path), "bls")
    if marked:
        m.save(O.OWED, {"a"})
    with pytest.raises(TypeError, match="number of stored rows"):
        m.debt(wrong)
    assert m.debt(5)[0] is True, "positive control"


def test_the_owed_mark_takes_a_function_and_calls_it_only_without_a_mark(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "STATE_DB", str(tmp_path / "absent.db"))
    calls = []

    def rows(n):
        return lambda: calls.append(n) or n
    m = O.OwedMark(str(tmp_path), "bls")
    assert m.debt(rows(5))[:2] == (True, O.ALL) and calls == [5], "a store without a mark owes every key"
    assert m.debt(rows(0))[0] is False and calls == [5, 0], "no store: the answer of the function counts, not the function"
    for wrong in (None, True, "5", 5.0):
        with pytest.raises(TypeError, match="number of stored rows"):
            m.debt(lambda w=wrong: w)
    m.save(O.OWED, {"a"})
    assert m.debt(rows(7))[:2] == (True, {"a"}) and calls == [5, 0]


def test_an_empty_file_of_a_survey_that_we_hold_is_named_and_asked_again(settled):
    settled.odd["ca"] = ""
    settled.ver["ca"] += 1
    assert settled.turn()[0] == "partial" and "ca: BLS served an empty file, stored rows kept" in _last_error(settled)
    assert settled.turn()[0] == "partial" and settled.reads == ["ca"], "the stamp was not stored"
    del settled.odd["ca"]
    assert settled.turn()[0] == "no_change" and settled.reads == ["ca"]
