"""econdl and a table that is given in one file for each year (api/CONTRACT.md): `year` goes to the server, and the
refusal without a year reaches the user with the words of the server."""
import json
import os
import sys
import urllib.parse

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from econdl import _http  # noqa: E402

TEXT = "This table has 300,000,000 rows. That is too much for one file, so we give it as 3 files, one for each year from 2022 to 2024."


def _client(monkeypatch, asked):
    def get(self, path, params=None):
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(self._url(path, params)).query)
        asked.append(query)
        if "year" not in query:
            return 400, json.dumps({"error": "table_in_years", "detail": TEXT}).encode(), "application/json", {}
        raw = f"series_id,obs_date,value\nk,{query['year'][0]}-01-01,1.5\n".encode()
        return 200, raw, "text/csv", {"content-length": str(len(raw))}
    monkeypatch.setattr(_http.HttpClient, "_get_full", get)
    return _http.HttpClient("http://127.0.0.1:9")


def test_a_year_is_asked_for_and_read(monkeypatch):
    asked = []
    df = _client(monkeypatch, asked).fetch_series_csv("scb:T", year=2024)
    assert (df["obs_date"].iloc[0].year, len(df)) == (2024, 1)
    assert asked == [{"format": ["full"], "year": ["2024"]}]


def test_month_has_two_digits_and_the_piece_goes_with_it(monkeypatch):
    asked = []
    _client(monkeypatch, asked).fetch_series_csv("scb:T", year="2024", month=3, piece=2)
    assert (asked[0]["month"], asked[0]["piece"]) == (["03"], ["2"])


def test_without_a_year_the_words_of_the_server_reach_the_user(monkeypatch):
    asked = []
    with pytest.raises(_http.HttpResolveError, match="one for each year from 2022 to 2024") as e:
        _client(monkeypatch, asked).fetch_series_csv("scb:T")
    assert (e.value.status, e.value.error) == (400, "table_in_years")
    assert asked == [{"format": ["full"]}], "one request: it is not tried again"
