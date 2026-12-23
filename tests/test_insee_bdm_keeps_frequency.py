"""insee_bdm keeps the frequency that INSEE states (attribute FREQ of <Series>), beside the data and not in it.

obs_date cannot give it back: "2024-01" and "2024-Q1" are both 1 January 2024. No test here uses the network.
"""
from __future__ import annotations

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

from jobs import ingest_insee_bdm as job  # noqa: E402
from updater import config  # noqa: E402
from updater.errors import TransientError  # noqa: E402
from updater.strategies.fetchers import insee_bdm as F  # noqa: E402

NS = "http://www.sdmx.org/resources/sdmxml/schemas/v2_1/message"


def message(*series):
    """(idbank, freq, {period: value}) for each series. freq None = the attribute is not there."""
    body = "".join(
        f'<Series IDBANK="{i}"' + (f' FREQ="{f}"' if f is not None else "") + ">"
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


def kept(store):
    return json.loads((store / F.FREQUENCIES).read_text(encoding="utf-8"))


def test_the_frequency_is_read_with_and_without_observations():
    root = message(("1", "M", {"2024-01": "1"}), ("2", "T", {}), ("3", None, {}), ("", "A", {}))
    assert F._series_frequencies(root) == {"1": "M", "2": "T"}


def test_a_series_that_is_not_in_the_new_answer_stays_in_the_list(store):
    assert F.keep_frequencies(str(store), {"1": "M", "2": "A"}) == (2, 2, [])
    assert F.keep_frequencies(str(store), {"2": "T", "3": "S"}) == (3, 2, [])
    assert kept(store) == {"1": "M", "2": "T", "3": "S"}


def test_nothing_is_written_when_nothing_changed(store, monkeypatch):
    F.keep_frequencies(str(store), {"1": "M"})
    monkeypatch.setattr(F.blob, "write_bytes_atomic", lambda *a: pytest.fail("written again"))
    assert F.keep_frequencies(str(store), {"1": "M"}) == (1, 0, [])


def test_a_code_that_is_not_in_the_list_of_insee_is_kept_and_named(store):
    assert F.keep_frequencies(str(store), {"1": "M", "2": "Z"}) == (2, 2, ["Z"])
    assert kept(store)["2"] == "Z"


@pytest.mark.parametrize("text", ["{", "[]"])
def test_a_list_that_cannot_be_read_is_not_written_over(store, text):
    (store / F.FREQUENCIES).write_text(text, encoding="utf-8")
    with pytest.raises(ValueError):
        F.keep_frequencies(str(store), {"1": "M"})
    assert (store / F.FREQUENCIES).read_text(encoding="utf-8") == text


def flow_file(store):
    """One stored flow, with one month."""
    pq.write_table(pa.table({"idbank": ["1"], "obs_date": pa.array([dt.date(2024, 1, 1)], pa.date32()),
                             "value": [1.0], "dataflow": ["FLOW"]}), store / "FLOW.parquet")


def test_a_daily_run_keeps_the_frequency_and_the_same_four_columns(store, monkeypatch):
    flow_file(store)
    monkeypatch.setattr(F, "_get_xml", lambda sess, url: message(
        ("1", "M", {"2024-01": "1", "2024-02": "2"}), ("2", "T", {"2024-Q1": "7"})))
    F.update(None, None)
    assert kept(store) == {"1": "M", "2": "T"}
    t = pq.read_table(store / "FLOW.parquet")
    assert set(t.column_names) == {"idbank", "obs_date", "value", "dataflow"}
    assert t.num_rows == 3


def test_a_daily_run_is_not_broken_by_a_bad_list(store, monkeypatch, capsys):
    flow_file(store)
    (store / F.FREQUENCIES).write_text("{", encoding="utf-8")
    monkeypatch.setattr(F, "_get_xml", lambda sess, url: message(("1", "M", {"2024-01": "1", "2024-02": "2"})))
    F.update(None, None)
    assert pq.read_table(store / "FLOW.parquet").num_rows == 2
    assert "NOT kept this run" in capsys.readouterr().out


def answers(monkeypatch, by_flow):
    asked = []

    def get(sess, url):
        asked.append(url)
        a = by_flow[url.split("/data/")[1].split("?")[0]]
        if isinstance(a, Exception):
            raise a
        return a
    monkeypatch.setattr(job, "get_dataflows", lambda: [(f, "") for f in by_flow])
    monkeypatch.setattr(F, "_get_xml", get)
    return asked


def test_the_job_asks_for_keys_only_and_writes_no_parquet(store, monkeypatch):
    asked = answers(monkeypatch, {"A1": message(("1", "M", {})), "B1": message(("2", "A", {}))})
    assert job.keep_stated_frequencies(dry=False) == 0
    assert asked == [f"{job.BASE}/data/{f}?detail=serieskeysonly" for f in ("A1", "B1")]
    assert kept(store) == {"1": "M", "2": "A"}
    assert [p.name for p in store.iterdir()] == [F.FREQUENCIES]


def test_the_job_names_what_it_did_not_get_and_keeps_the_rest(store, monkeypatch, capsys):
    answers(monkeypatch, {"A1": message(("1", "M", {})), "B1": TransientError("HTTP 503"),
                          "C1": ("NOT_FOUND", "NoRecordsFound"), "D1": message(("4", None, {}))})
    assert job.keep_stated_frequencies(dry=False) == 1
    assert kept(store) == {"1": "M"}
    out = capsys.readouterr().out
    assert all(f"NOT KEPT {f}" in out for f in ("B1", "C1", "D1")) and "NOT KEPT A1" not in out


def test_the_job_fails_when_two_flows_do_not_agree(store, monkeypatch):
    answers(monkeypatch, {"A1": message(("1", "M", {})), "B1": message(("1", "A", {}))})
    assert job.keep_stated_frequencies(dry=False) == 1


def test_the_job_writes_nothing_when_dry(store, monkeypatch):
    answers(monkeypatch, {"A1": message(("1", "M", {}))})
    assert job.keep_stated_frequencies(dry=True) == 0
    assert list(store.iterdir()) == []
