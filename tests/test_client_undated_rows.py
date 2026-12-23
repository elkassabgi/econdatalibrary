"""econdl and rows without a date (a table with no time axis): kept in the long frame, left out of the wide matrix with
a warning, and in no time window - also when the server still sends them for date_to alone."""
import os
import sys
import warnings

import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from econdl import _http, to_wide  # noqa: E402

NONE = "T1:Start=A:period_undated=no-time-axis:V_1"
HEAD = "# a citation line\nseries_id,obs_date,value\n"
MIXED = HEAD + f"D,2020-12-31,1\n{NONE},,12.5\nD,2021-12-31,2\nD,2022-12-31,3\n"
BARE = HEAD + f"{NONE},,12.5\n"


def _client(monkeypatch, body, status=200):
    def get(self, path, params=None):
        raw = body.encode()
        return status, raw, "text/csv", {"content-length": str(len(raw))}
    monkeypatch.setattr(_http.HttpClient, "_get_full", get)
    return _http.HttpClient("http://127.0.0.1:9")


def test_the_long_frame_keeps_them(monkeypatch):
    df = _client(monkeypatch, MIXED).fetch_series_csv("s:T1")
    assert len(df) == 4 and df["obs_date"].isna().sum() == 1
    assert df.loc[df["obs_date"].isna(), "value"].tolist() == [12.5]
    assert len(_client(monkeypatch, BARE).fetch_series_csv("s:T1")) == 1


@pytest.mark.parametrize("window", [{"date_from": "1900-01-01"}, {"date_to": "2100-01-01"},
                                    {"date_from": "1900-01-01", "date_to": "2100-01-01"}])
def test_every_window_leaves_them_out(monkeypatch, window):
    df = _client(monkeypatch, MIXED).fetch_series_csv("s:T1", **window)
    assert df["series_id"].tolist() == ["D", "D", "D"] and df["obs_date"].notna().all()
    with pytest.raises(_http.HttpResolveError, match="without date_from and date_to") as e:
        _client(monkeypatch, BARE).fetch_series_csv("s:T1", **window)
    assert e.value.error == "resolver_empty"


def test_the_servers_own_empty_window_says_what_to_do(monkeypatch):
    body = '{"error": "resolver_empty", "detail": "no rows"}'
    with pytest.raises(_http.HttpResolveError, match="without date_from and date_to") as e:
        _client(monkeypatch, body, 502).fetch_series_csv("s:T1", date_to="2000-01-01")
    assert (e.value.status, e.value.error) == (502, "resolver_empty")
    with pytest.raises(_http.HttpResolveError) as e:
        _client(monkeypatch, body, 502).fetch_series_csv("s:T1")
    assert "date_from" not in str(e.value), "no window was asked for"


def test_wide_warns_with_the_number_and_the_ids(monkeypatch):
    long = _client(monkeypatch, MIXED).fetch_series_csv("s:T1")
    long.attrs["econdl_unresolved"] = ["other"]
    with pytest.warns(UserWarning) as got:
        out = to_wide(long)
    assert len(got) == 1, [str(w.message) for w in got]          # and no "mixed frequencies" because of them
    assert "1 rows of 1 series have no date" in str(got[0].message) and NONE in str(got[0].message)
    assert list(out.columns) == ["D"] and len(out) == 3
    assert out.attrs["econdl_undated"] == [NONE] and out.attrs["econdl_unresolved"] == ["other"]
    assert "econdl_undated" not in long.attrs


def test_wide_of_only_undated_rows_is_empty_and_says_so(monkeypatch):
    with pytest.warns(UserWarning, match="have no date"):
        out = to_wide(_client(monkeypatch, BARE).fetch_series_csv("s:T1"))
    assert out.empty and out.attrs["econdl_undated"] == [NONE]


def test_wide_without_undated_rows_does_not_warn():
    df = pd.DataFrame({"series_id": "D", "source": "s", "value": [1.0, 2.0],
                       "obs_date": [pd.Timestamp("2020-12-31").date(), pd.Timestamp("2021-12-31").date()]})
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        out = to_wide(df)
    assert out.shape == (2, 1) and "econdl_undated" not in out.attrs
