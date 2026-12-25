"""insee_bdm keeps the frequency that INSEE states (attribute FREQ of <Series>), beside the data and not in it.

obs_date cannot give it back: "2024-01" and "2024-Q1" are both 1 January 2024. No test here uses the network.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import json
import os
import sys
import xml.etree.ElementTree as ET

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import catalog_path, cutover  # noqa: E402
from jobs import ingest_insee_bdm as job  # noqa: E402
from updater import blob, config  # noqa: E402
from updater.errors import TransientError  # noqa: E402
from updater.strategies.fetchers import insee_bdm as F  # noqa: E402

NS = "http://www.sdmx.org/resources/sdmxml/schemas/v2_1/message"


def message(*series):
    """(idbank, freq, {period: value}) for each series. None = the attribute is not there."""
    def attributes(i, f):
        return "".join(f' {name}="{v}"' for name, v in (("IDBANK", i), ("FREQ", f)) if v is not None)
    body = "".join(
        f"<Series{attributes(i, f)}>"
        + "".join(f'<Obs TIME_PERIOD="{p}" OBS_VALUE="{v}"/>' for p, v in obs.items()) + "</Series>"
        for i, f, obs in series)
    return ET.fromstring(f'<m:StructureSpecificData xmlns:m="{NS}"><m:DataSet>{body}</m:DataSet>'
                         f"</m:StructureSpecificData>")


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    monkeypatch.setattr(config, "source_dir", lambda source: str(tmp_path / source))
    monkeypatch.setattr(F.time, "sleep", lambda s: None)
    d = tmp_path / "insee_bdm"
    d.mkdir()
    return d


@pytest.fixture
def after_the_switch(monkeypatch):
    """The three questions of the job, answered as on the live server. Gives the order in which it asked them."""
    seen = []

    @contextlib.contextmanager
    def lock():
        seen.append("lock")
        yield
        seen.append("released")
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    monkeypatch.setattr(blob, "refuse_unless_live_checkout", lambda what: seen.append("live checkout"))
    monkeypatch.setattr(catalog_path, "write_session", lock)
    return seen


def kept(store):
    return json.loads((store / F.FREQUENCIES).read_text(encoding="utf-8"))


def test_the_frequency_is_read_with_and_without_observations():
    root = message(("1", "M", {"2024-01": "1"}), ("2", "T", {}), ("3", None, {}), (None, "A", {}), ("", "A", {}))
    assert F._series_frequencies(root) == [("1", "M"), ("2", "T"), ("3", "")]


def test_a_series_that_is_not_in_the_new_answer_stays_in_the_list(store):
    first = F.keep_frequencies(str(store), {"1": "M", "2": "A"})
    assert (first.total, first.is_new, first.added, first.changed) == (2, True, 2, 0)
    assert "NEW LIST" in str(first)
    second = F.keep_frequencies(str(store), {"2": "T", "3": "S"})
    assert (second.total, second.is_new, second.added, second.changed) == (3, False, 1, 1)
    assert "NEW LIST" not in str(second) and "1 added, 1 changed" in str(second)
    assert kept(store) == {"1": "M", "2": "T", "3": "S"}


def test_two_letters_for_one_series_leave_none(store):
    F.keep_frequencies(str(store), {"1": "M", "2": "A"})
    stated, differ = {}, {}
    F.add_stated(stated, differ, [("1", "M"), ("3", "T")])
    F.add_stated(stated, differ, [("1", "A"), ("3", "T"), ("4", "S")])
    assert differ == {"1": {"M", "A"}}
    k = F.keep_frequencies(str(store), stated, differ)
    assert (k.added, k.changed, k.two_letters, k.unknown) == (2, 1, 1, [])
    assert kept(store) == {"1": "A/M", "2": "A", "3": "T", "4": "S"}
    assert "A/M" not in F.FREQUENCY_WORDS
    assert "1 (A/M)" in F.differ_text(differ)


def test_a_later_run_that_hears_one_flow_does_not_end_the_disagreement(store):
    F.keep_frequencies(str(store), {"1": "M"}, {"1": {"M", "A"}})
    k = F.keep_frequencies(str(store), {"1": "M", "2": "T"})
    assert (k.added, k.changed, k.two_letters) == (1, 0, 1)
    assert kept(store) == {"1": "A/M", "2": "T"}
    F.keep_frequencies(str(store), {"1": "T"})
    assert kept(store)["1"] == "A/M/T"
    # A run that heard every flow, and they agree now, puts the letter back.
    assert F.keep_frequencies(str(store), {"1": "M"}, settle=True).two_letters == 0
    assert kept(store) == {"1": "M", "2": "T"}


def test_nothing_is_written_when_nothing_changed(store, monkeypatch):
    F.keep_frequencies(str(store), {"1": "M"})
    monkeypatch.setattr(F.blob, "write_bytes_atomic", lambda *a: pytest.fail("written again"))
    assert F.keep_frequencies(str(store), {"1": "M"})[:5] == (1, False, 0, 0, 0)


def test_the_letters_of_insee_are_kept_as_they_are_and_b_is_two_monthly(store):
    letters = {"1": "B", "2": "S", "3": "T", "4": "M", "5": "A"}
    assert F.keep_frequencies(str(store), letters).unknown == []
    assert kept(store) == letters
    assert (F.FREQUENCY_WORDS["B"], F.FREQUENCY_WORDS["S"], F.FREQUENCY_WORDS["T"]) == (
        "two-monthly", "half-yearly", "quarterly")
    assert "daily" not in F.FREQUENCY_WORDS.values()


def test_a_letter_that_is_not_in_the_list_of_insee_is_kept_and_named(store):
    k = F.keep_frequencies(str(store), {"1": "M", "2": "Z"})
    assert k.unknown == ["Z"] and "['Z']" in str(k)
    assert kept(store)["2"] == "Z"


@pytest.mark.parametrize("text", ["{", "[]"])
def test_a_list_that_cannot_be_read_is_not_written_over(store, text):
    (store / F.FREQUENCIES).write_text(text, encoding="utf-8")
    with pytest.raises(ValueError):
        F.keep_frequencies(str(store), {"1": "M"})
    assert (store / F.FREQUENCIES).read_text(encoding="utf-8") == text


def flow_file(store, name="FLOW"):
    """One stored flow, with one month."""
    pq.write_table(pa.table({"idbank": ["1"], "obs_date": pa.array([dt.date(2024, 1, 1)], pa.date32()),
                             "value": [1.0], "dataflow": [name]}), store / f"{name}.parquet")


def test_an_update_keeps_the_frequency_and_the_same_four_columns(store, monkeypatch):
    flow_file(store)
    monkeypatch.setattr(F, "_get_xml", lambda sess, url, *_: message(
        ("1", "M", {"2024-01": "1", "2024-02": "2"}), ("2", "B", {"2024-B1": "7"}), ("3", "S", {"2024-S2": "8"})))
    F.update(None, None)
    assert kept(store) == {"1": "M", "2": "B", "3": "S"}
    t = pq.read_table(store / "FLOW.parquet")
    assert set(t.column_names) == {"idbank", "obs_date", "value", "dataflow"}
    assert t.num_rows == 4


def test_an_update_names_a_series_with_two_letters(store, monkeypatch, capsys):
    flow_file(store, "F1")
    flow_file(store, "F2")
    monkeypatch.setattr(F, "_get_xml", lambda sess, url, *_: message(
        ("1", "M" if "F1" in url else "A", {"2024-01": "1"}), ("2", "T", {"2024-Q1": "7"})))
    F.update(None, None)
    assert kept(store) == {"1": "A/M", "2": "T"}
    assert "1 series with two different letters" in capsys.readouterr().out


def test_an_update_is_not_broken_by_a_bad_list(store, monkeypatch, capsys):
    flow_file(store)
    (store / F.FREQUENCIES).write_text("{", encoding="utf-8")
    monkeypatch.setattr(F, "_get_xml", lambda sess, url, *_: message(("1", "M", {"2024-01": "1", "2024-02": "2"})))
    F.update(None, None)
    assert pq.read_table(store / "FLOW.parquet").num_rows == 2
    assert "NOT kept this run" in capsys.readouterr().out


def answers(monkeypatch, by_flow, seen=None):
    asked = []

    def get(sess, url, *_):
        asked.append(url)
        if seen is not None:
            seen.append("asked")
        a = by_flow[url.split("/data/")[1].split("?")[0]]
        if isinstance(a, Exception):
            raise a
        return a
    monkeypatch.setattr(job, "get_dataflows", lambda: [(f, "") for f in by_flow])
    monkeypatch.setattr(F, "_get_xml", get)
    return asked


def test_the_job_asks_for_keys_only_and_writes_no_parquet(store, monkeypatch, after_the_switch, capsys):
    asked = answers(monkeypatch, {"A1": message(("1", "M", {})), "B1": message(("2", "A", {}))}, after_the_switch)
    assert job.keep_stated_frequencies(dry=False) == 0
    assert asked == [f"{job.BASE}/data/{f}?detail=serieskeysonly" for f in ("A1", "B1")]
    assert kept(store) == {"1": "M", "2": "A"}
    assert [p.name for p in store.iterdir()] == [F.FREQUENCIES]
    assert after_the_switch == ["live checkout", "asked", "asked", "lock", "released"]
    assert f"backend local, list {store}" in capsys.readouterr().out


def test_the_job_waits_for_a_busy_lock_and_keeps_what_an_update_wrote(store, monkeypatch, after_the_switch):
    """The list is read under the lock: an update that held it has changed the list after INSEE was asked."""
    F.keep_frequencies(str(store), {"8": "A"})
    answers(monkeypatch, {"A1": message(("1", "M", {}))})
    free, tries = catalog_path.write_session, []

    def busy_twice():
        tries.append(1)
        if len(tries) < 3:
            F.keep_frequencies(str(store), {"8": "S", "9": "T"})          # the update that holds the lock
            raise cutover.WriterLockHeld("another process holds the catalogue writer lock")
        return free()
    monkeypatch.setattr(catalog_path, "write_session", busy_twice)
    assert job.keep_stated_frequencies(dry=False) == 0
    assert len(tries) == 3 and kept(store) == {"1": "M", "8": "S", "9": "T"}


def test_the_list_is_read_and_written_while_the_lock_is_held(store, monkeypatch, after_the_switch):
    answers(monkeypatch, {"A1": message(("1", "M", {}))}, after_the_switch)
    for name in ("read_bytes", "write_bytes_atomic"):
        real = getattr(blob, name)
        monkeypatch.setattr(blob, name, lambda *a, name=name, real=real: (after_the_switch.append(name), real(*a))[1])
    assert job.keep_stated_frequencies(dry=False) == 0
    assert after_the_switch == ["live checkout", "asked", "lock", "read_bytes", "write_bytes_atomic", "released"]


@pytest.mark.parametrize("refusal, n", [(cutover.WriterLockHeld, job.LOCK_TRIES), (cutover.NotLiveCheckout, 1)])
def test_the_job_gives_up_when_the_lock_stays_busy(store, monkeypatch, after_the_switch, refusal, n):
    """A held lock is tried LOCK_TRIES times. A refusal that no wait can end is raised at the first try."""
    answers(monkeypatch, {"A1": message(("1", "M", {}))})
    tries = []

    def busy():
        tries.append(1)
        raise refusal("no")
    monkeypatch.setattr(catalog_path, "write_session", busy)
    with pytest.raises(refusal):
        job.keep_stated_frequencies(dry=False)
    assert len(tries) == n and list(store.iterdir()) == []


def test_the_job_refuses_the_old_store_at_the_start(store, monkeypatch, after_the_switch, capsys):
    monkeypatch.setenv("AQUEDUCT_BACKEND", " R2 ")
    asked = answers(monkeypatch, {"A1": message(("1", "M", {}))})
    assert job.keep_stated_frequencies(dry=False) == 2
    assert asked == [] and after_the_switch == []
    assert "REFUSED: AQUEDUCT_BACKEND is r2" in capsys.readouterr().out


def test_the_job_refuses_before_the_switch_and_asks_nothing(store, monkeypatch, capsys):
    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)
    asked = answers(monkeypatch, {"A1": message(("1", "M", {}))})
    assert job.keep_stated_frequencies(dry=False) == 2
    assert asked == [] and list(store.iterdir()) == []
    assert "REFUSED" in capsys.readouterr().out


def test_the_job_runs_dry_before_the_switch_and_writes_nothing(store, monkeypatch):
    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)
    asked = answers(monkeypatch, {"A1": message(("1", "M", {}))})
    assert job.keep_stated_frequencies(dry=True) == 0
    assert len(asked) == 1 and list(store.iterdir()) == []


def test_the_job_names_what_it_did_not_get_and_keeps_the_rest(store, monkeypatch, after_the_switch, capsys):
    answers(monkeypatch, {"A1": message(("1", "M", {})), "B1": TransientError("HTTP 503"),
                          "C1": ("NOT_FOUND", "Could not find Dataflow C1"),
                          "D1": message(("4", None, {}), ("5", "A", {}))})
    assert job.keep_stated_frequencies(dry=False) == 1
    assert kept(store) == {"1": "M", "5": "A"}
    out = capsys.readouterr().out
    assert all(f"NOT KEPT {f}" in out for f in ("B1", "C1", "D1")) and "NOT KEPT A1" not in out


def test_a_flow_that_holds_none_of_our_series_is_counted_and_is_no_failure(store, monkeypatch, after_the_switch, capsys):
    by_flow = {"A1": message(("1", "M", {})), "CGD": message((None, "M", {})), "E1": ("NOT_FOUND", "NoRecordsFound")}
    answers(monkeypatch, by_flow)
    assert job.keep_stated_frequencies(dry=False) == 0
    out = capsys.readouterr().out
    assert "1 flows with no IDBANK, not stored by us: CGD" in out
    assert "1 flows with no records, not stored by us: E1" in out
    # The same answers for flows that we do store are failures.
    flow_file(store, "CGD")
    flow_file(store, "E1")
    assert job.keep_stated_frequencies(dry=False) == 1
    out = capsys.readouterr().out
    assert "NOT KEPT CGD" in out and "NOT KEPT E1" in out


def test_the_job_keeps_no_letter_when_two_flows_do_not_agree(store, monkeypatch, after_the_switch, capsys):
    answers(monkeypatch, {"A1": message(("1", "M", {}), ("2", "T", {})), "B1": message(("1", "A", {}))})
    assert job.keep_stated_frequencies(dry=False) == 1
    assert kept(store) == {"1": "A/M", "2": "T"}
    assert "1 (A/M)" in capsys.readouterr().out
    # One flow does not answer: the other one alone cannot end the disagreement. Both answer and agree: it ends.
    answers(monkeypatch, {"A1": message(("1", "M", {})), "B1": TransientError("HTTP 503")})
    assert job.keep_stated_frequencies(dry=False) == 1
    assert kept(store)["1"] == "A/M"
    answers(monkeypatch, {"A1": message(("1", "M", {})), "B1": message(("1", "M", {}))})
    assert job.keep_stated_frequencies(dry=False) == 0
    assert kept(store)["1"] == "M"
