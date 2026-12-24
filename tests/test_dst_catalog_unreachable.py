"""An unreachable Statistics Denmark costs the daily run about a minute, not six, and stays a failure.

Daily run 51341499501 (2026-12-23): api.statbank.dk accepted no connection, and dst took 859 s because the
catalog request waited 90 s for each connection, four times, in the probe and again in the update.
"""
from __future__ import annotations

import pytest
import requests

from updater.errors import TransientError
from updater.strategies.fetchers import dst


def test_no_connection_ends_soon_and_is_transient(monkeypatch):
    """The fake host never accepts: each try costs its CONNECT limit, as the real one did."""
    spent = []

    def get(url, headers=None, timeout=None):
        connect = timeout[0] if isinstance(timeout, tuple) else timeout
        spent.append(connect)
        raise requests.ConnectTimeout("no connection")

    monkeypatch.setattr(dst.requests, "get", get)
    monkeypatch.setattr(dst.time, "sleep", spent.append)
    with pytest.raises(TransientError):
        dst._fetch_catalog()
    assert sum(spent) <= 90, f"{sum(spent)} s for one unreachable catalog"
    assert len(spent) == 7, "still four tries with three waits between them"


def test_a_slow_answer_keeps_its_read_limit(monkeypatch):
    seen = []

    def get(url, headers=None, timeout=None):
        seen.append(timeout)
        raise requests.ReadTimeout("slow")

    monkeypatch.setattr(dst.requests, "get", get)
    monkeypatch.setattr(dst.time, "sleep", lambda s: None)
    with pytest.raises(TransientError):
        dst._fetch_catalog(tries=1)
    assert seen[0][1] == 90
