"""cnb: when www.cnb.cz gives no HTTP answer, the same year comes from the publisher's api.cnb.cz.

THE DEFECT (daily runs of 2026-12-12 and 2026-12-13). www.cnb.cz stopped answering (connection
refused / no answer). The one year.txt request cost 690 s (5 attempts, each the operating system's
connect give-up) and the unit ended `partial` with no new fixing, while the publisher's API host
answered. The fetcher now reads the year from
    GET https://api.cnb.cz/cnbapi/exrates/daily-year?year=YYYY
when, and only when, the year.txt request ends at connection level.

THE RULES PINNED HERE (each test names what goes red without its rule):
  * www at connection level -> the API supplies the rows after the stored max, equal to year.txt's;
  * www answers -> the API is never called and the old path is unchanged;
  * www answers with an HTTP error -> no fallback (the old behaviour), 5 attempts, read timeout 180 s;
  * both hosts fail -> transient, nothing written;
  * the fallback only ADDS dates after the stored max (no look-back rewrite from API rows);
  * the overlap canary fails closed (stored max date absent from the API, or a value differs);
  * an API 200 with zero rows, no `rates` list or one malformed row is a failure, never `empty`;
  * a run that used the fallback says so in its message, also a no_change run, and no reader of the
    note in updater/health.py takes the sentence for a deferral or for progress;
  * after one connection-level failure the next year gets one www attempt, not the ladder again;
  * a body that breaks off (short body, broken chunk, bad encoding, a stall or reset in the body) is an
    ANSWER: from www it is retried, then transient for the year, the API is never called and www is not
    marked as down; from the API it is retried, then the fallback fails closed with the fixed reason
    "body read failed". The header step and the body step are separate (stream=True), because a stall in
    a body and a refused connection are the same exception class (follow-up of 2026-12-14). Pinned with
    the fake wire AND on real 127.0.0.1 sockets;
  * the fallback sentence holds updater/notes.FALLBACK_USED_NOTE, the words the daily mail looks for.

The API values are the publisher's own, recorded from api.cnb.cz on 2026-12-14 (five of the thirty
currencies, 2026-12-08 .. 2026-12-11). The year.txt text is built from the same figures in the
format `_parse_year` reads (www.cnb.cz did not answer, so no year.txt body could be recorded).
Hermetic: requests.Session is faked; no network.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import socket
import sys
import threading
import time as real_time
import types

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import config, health, merge                         # noqa: E402
from updater.strategies.fetchers import cnb as C                  # noqa: E402

# (amount, rate as the publisher prints it) - recorded from api.cnb.cz/cnbapi/exrates/daily-year?year=2026
DAYS = {
    dt.date(2026, 12, 8): {"AUD": (1, "14.849"), "EUR": (1, "24.485"), "HUF": (100, "6.640"),
                           "JPY": (100, "14.055"), "USD": (1, "22.577")},
    dt.date(2026, 12, 9): {"AUD": (1, "14.810"), "EUR": (1, "24.450"), "HUF": (100, "6.644"),
                           "JPY": (100, "13.935"), "USD": (1, "22.460")},
    dt.date(2026, 12, 10): {"AUD": (1, "14.844"), "EUR": (1, "24.470"), "HUF": (100, "6.655"),
                            "JPY": (100, "13.985"), "USD": (1, "22.546")},
    dt.date(2026, 12, 11): {"AUD": (1, "14.793"), "EUR": (1, "24.495"), "HUF": (100, "6.651"),
                            "JPY": (100, "14.048"), "USD": (1, "22.647")},
}
LAST = dt.date(2026, 12, 10)          # the stored max obs_date
NEW = dt.date(2026, 12, 11)           # the fixing the store does not have
CCYS = ["AUD", "EUR", "HUF", "JPY", "USD"]


def _year_txt(days):
    """A year.txt body in the publisher's layout: 'Date|1 AUD|...|100 HUF|...' then 'DD.MM.YYYY|rate|...'."""
    first = next(iter(days.values()))
    lines = ["Date|" + "|".join(f"{first[c][0]} {c}" for c in CCYS)]
    for d, row in sorted(days.items()):
        lines.append(d.strftime("%d.%m.%Y") + "|" + "|".join(row[c][1] for c in CCYS))
    return "\n".join(lines) + "\n"


def _api_payload(days):
    """The daily-year answer for the same figures: {"rates":[{currencyCode, amount, validFor, rate}]}."""
    return {"rates": [{"currencyCode": c, "amount": a, "validFor": d.isoformat(), "rate": float(r)}
                      for d, row in sorted(days.items()) for c, (a, r) in sorted(row.items())]}


class _Resp:
    """A stream=True response as requests gives it: the status is there, the body is read by .content
    (and by .text / .json(), which go through .content). `body_error`: what that read raises."""

    def __init__(self, status, text="", payload=None, body_error=None):
        self.status_code = status
        self._text = text
        self._payload = payload
        self._body_error = body_error
        self.closed = False

    @property
    def content(self):
        if self._body_error is not None:
            raise self._body_error
        return self._text.encode("utf-8")

    @property
    def text(self):
        return self.content.decode("utf-8")

    def json(self):
        self.content
        if self._payload is None:
            raise ValueError("not json")
        return self._payload

    def close(self):
        self.closed = True


def body(err):
    """A wire answer: the host answers 200 and reading the BODY raises `err`."""
    return ("body", err)


def _year_of(url, params):
    return int(params["year"]) if params else int(url.rsplit("year=", 1)[1])


@pytest.fixture
def env(tmp_path, monkeypatch):
    """A local cnb store holding 2026-12-08 .. 2026-12-10, and a fake wire.

    `wire.www`: "ok" (year.txt answers), "down" (ConnectionError), "timeout" (ConnectTimeout), an int
    HTTP status, an Exception (raised by session.get: no answer), body(err) (200, then the body read
    raises err), or a function year -> one of those (one answer per call). `wire.api`: a function
    year -> payload | int status | Exception (raised by session.get) | body(err); default = the recorded
    figures for 2026 and {"rates": []} for any other year. Every request must be made with stream=True
    and every response must be closed (`wire.resps`)."""
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    root = str(tmp_path / "store")
    monkeypatch.setattr(config, "source_dir", lambda sid: os.path.join(root, sid))
    d = os.path.join(root, C.SOURCE)
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, C.FILE)
    held = {k: v for k, v in DAYS.items() if k <= LAST}
    ks, ds, vs = [], [], []
    for day, row in sorted(held.items()):
        for c, (a, r) in sorted(row.items()):
            ks.append(f"CNB_FX:{c}_CZK"); ds.append(day); vs.append(float(r) / a)
    pq.write_table(pa.table({"series_key": pa.array(ks, pa.string()),
                             "obs_date": pa.array(ds, pa.date32()),
                             "value": pa.array(vs, pa.float64())}), path)

    w = types.SimpleNamespace(www="ok", api=None, calls=[], sleeps=[], merges=0, path=path,
                              www_days=dict(DAYS), api_days=dict(DAYS), resps=[])
    w.api = lambda year: _api_payload(w.api_days) if year == 2026 else {"rates": []}

    def answer(**kw):
        w.resps.append(_Resp(**kw))
        return w.resps[-1]

    class FakeSession:
        def get(self, url, headers=None, timeout=None, params=None, stream=None):
            host = "api" if url.startswith(C.API_YEAR) else "www"
            assert host == "api" or url.startswith(C.BASE + "?year="), url
            assert stream is True, "the body must be read in its own step (stream=True)"
            year = _year_of(url, params)
            w.calls.append((host, year, timeout))
            if host == "www":
                mode = w.www(year) if callable(w.www) else w.www     # a function: one answer per call
                if isinstance(mode, Exception):
                    raise mode
                if mode == "down":
                    raise requests.ConnectionError("Connection refused")
                if mode == "timeout":
                    raise requests.ConnectTimeout("connect timed out")
                if isinstance(mode, int):
                    return answer(status=mode)
                if isinstance(mode, tuple):
                    return answer(status=200, body_error=mode[1])
                return answer(status=200, text=_year_txt(w.www_days) if year == 2026 else "Date|1 AUD\n")
            ans = w.api(year)
            if isinstance(ans, Exception):
                raise ans
            if isinstance(ans, int):
                return answer(status=ans)
            if isinstance(ans, tuple):
                return answer(status=200, body_error=ans[1])
            return answer(status=200, payload=ans)

    real_merge = merge.merge_and_write

    def counting_merge(*a, **k):
        w.merges += 1
        return real_merge(*a, **k)

    monkeypatch.setattr(C.requests, "Session", FakeSession)
    monkeypatch.setattr(C, "time", types.SimpleNamespace(sleep=lambda s: w.sleeps.append(s)))
    monkeypatch.setattr(merge, "merge_and_write", counting_merge)
    return w


def _store(path):
    t = pq.read_table(path)
    return {(k, d): v for k, d, v in zip(t.column("series_key").to_pylist(),
                                         t.column("obs_date").to_pylist(),
                                         t.column("value").to_pylist())}


def _sha(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def _hosts(w):
    return [c[0] for c in w.calls]


def _expected_new():
    return {(f"CNB_FX:{c}_CZK", NEW): float(r) / a for c, (a, r) in DAYS[NEW].items()}


# ---------------------------------------------------------------- (a) www down -> the API supplies the rows

@pytest.mark.parametrize("how", ["down", "timeout"])
def test_www_no_answer_api_supplies_the_new_fixing(env, how):
    env.www = how
    before = _store(env.path)
    res = C.update(None, None)
    after = _store(env.path)
    assert res.status == "ok", res.error
    assert {k: v for k, v in after.items() if k not in before} == _expected_new()
    assert {k: after[k] for k in before} == before
    assert res.last_obs_date == NEW.isoformat()
    assert res.series_cursors == {f"CNB_FX:{c}_CZK": NEW.isoformat() for c in CCYS}
    assert "api" in _hosts(env)
    assert C.FALLBACK_SENTENCE in res.error and "+5 new rows" in res.error
    assert "new to the store" not in res.error


def test_api_rows_equal_the_year_txt_rows(env, tmp_path):
    """The discriminating pair: one store filled by year.txt, one by the API, the new fixing bit-equal."""
    env.www = "down"
    C.update(None, None)
    by_api = {k: v for k, v in _store(env.path).items() if k[1] == NEW}
    # the same store again, this time with www answering
    kept = sorted((k, d, v) for (k, d), v in _store(env.path).items() if d <= LAST)
    pq.write_table(pa.table({"series_key": pa.array([r[0] for r in kept], pa.string()),
                             "obs_date": pa.array([r[1] for r in kept], pa.date32()),
                             "value": pa.array([r[2] for r in kept], pa.float64())}), env.path)
    env.www, env.calls = "ok", []
    res = C.update(None, None)
    by_www = {k: v for k, v in _store(env.path).items() if k[1] == NEW}
    assert res.status == "ok" and "api" not in _hosts(env)
    assert by_api == by_www == _expected_new() and len(by_api) == 5


def test_amount_100_is_normalised(env):
    env.www = "down"
    C.update(None, None)
    got = _store(env.path)
    assert got[("CNB_FX:JPY_CZK", NEW)] == 14.048 / 100
    assert got[("CNB_FX:HUF_CZK", NEW)] == 6.651 / 100
    assert got[("CNB_FX:USD_CZK", NEW)] == 22.647


# ---------------------------------------------------------------- (b) www answers -> the API is never called

def test_www_answers_api_never_called(env):
    res = C.update(None, None)
    assert res.status == "ok", res.error
    assert set(_hosts(env)) == {"www"}
    assert C.FALLBACK_SENTENCE not in (res.error or "") and "api.cnb.cz" not in (res.error or "")
    assert {k: v for k, v in _store(env.path).items() if k[1] == NEW} == _expected_new()


def test_www_http_error_keeps_old_behaviour_no_fallback(env):
    """An HTTP status is an answer: no fallback. Pins the primary's 5 attempts and its 180 s read timeout."""
    env.www = 503
    sha = _sha(env.path)
    res = C.update(None, None)
    www_2026 = [c for c in env.calls if c[0] == "www" and c[1] == 2026]
    assert "api" not in _hosts(env)
    assert len(www_2026) == 5 == C.WWW_TRIES
    assert all(c[2] == (C.CONNECT_TIMEOUT_S, 180) for c in www_2026)
    assert C.WWW_READ_TIMEOUT_S == 180
    assert res.status == "partial" and "transient-failed" in res.error and "HTTP 503" in res.error
    assert C.FALLBACK_SENTENCE not in res.error
    assert _sha(env.path) == sha and env.merges == 0


def test_www_404_no_fallback(env):
    env.www = 404
    res = C.update(None, None)
    assert "api" not in _hosts(env) and res.status == "partial"


# ---------------------------------------------------------------- (c) both fail -> transient, nothing written

@pytest.mark.parametrize("api_answer", [requests.ConnectionError("refused"), requests.ReadTimeout("slow"), 500, 404])
def test_both_hosts_fail_is_transient_and_writes_nothing(env, api_answer):
    env.www = "down"
    env.api = lambda year: api_answer
    sha = _sha(env.path)
    res = C.update(None, None)
    assert res.status == "partial"
    assert "transient-failed" in res.error and "api.cnb.cz fallback failed" in res.error
    assert C.FALLBACK_SENTENCE not in res.error          # it was tried, it was not USED
    assert _sha(env.path) == sha and env.merges == 0
    assert res.last_obs_date == LAST.isoformat()


# ---------------------------------------------------------------- the fallback only ADDS dates

def test_fallback_does_not_rewrite_held_dates(env):
    """The API prints another value for a HELD date before the stored max: the store keeps its value.
    (year.txt's 30-day look-back would overwrite it; that stays with year.txt.)"""
    env.www = "down"
    env.api_days[dt.date(2026, 12, 9)] = dict(DAYS[dt.date(2026, 12, 9)], USD=(1, "99.999"))
    before = _store(env.path)
    res = C.update(None, None)
    after = _store(env.path)
    assert res.status == "ok", res.error
    assert after[("CNB_FX:USD_CZK", dt.date(2026, 12, 9))] == 22.460
    assert {k: after[k] for k in before} == before
    assert len(after) == len(before) + 5


def test_year_txt_lookback_still_rewrites_held_dates(env):
    """Control for the test above: on the primary path the same revision IS taken (unchanged behaviour)."""
    env.www_days[dt.date(2026, 12, 9)] = dict(DAYS[dt.date(2026, 12, 9)], USD=(1, "99.999"))
    C.update(None, None)
    assert _store(env.path)[("CNB_FX:USD_CZK", dt.date(2026, 12, 9))] == 99.999


# ---------------------------------------------------------------- the overlap canary, fail closed

def _break_value(env):
    env.api_days[LAST] = dict(DAYS[LAST], EUR=(1, "24.471"))


def _drop_last_date(env):
    del env.api_days[LAST]


def _drop_one_currency_at_last(env):
    env.api_days[LAST] = {c: v for c, v in DAYS[LAST].items() if c != "JPY"}


def _amount_changed(env):
    env.api_days[LAST] = dict(DAYS[LAST], JPY=(1, "13.985"))


@pytest.mark.parametrize("breaker", [_break_value, _drop_last_date, _drop_one_currency_at_last, _amount_changed])
def test_overlap_canary_fails_closed(env, breaker, monkeypatch):
    env.www = "down"
    breaker(env)
    sha = _sha(env.path)
    res = C.update(None, None)
    assert res.status == "partial", res.error
    assert "overlap check failed" in res.error and C.FALLBACK_SENTENCE not in res.error
    assert _sha(env.path) == sha and env.merges == 0

    # NEGATIVE CONTROL: with the canary removed the same answer IS written - the canary is what stops it.
    monkeypatch.setattr(C, "_canary_ok", lambda *a, **k: True)
    res2 = C.update(None, None)
    assert res2.status == "ok" and env.merges == 1 and _sha(env.path) != sha


def test_no_stored_rows_means_no_fallback(env):
    os.remove(env.path)
    env.www = "down"
    res = C.update(None, "2026-01-01")
    assert res.status == "partial" and "no stored rows to check against" in res.error
    assert "api" not in _hosts(env) and not os.path.exists(env.path)


# ---------------------------------------------------------------- an unusable API body is a failure, not `empty`

def _bad_row(**change):
    def make(year):
        p = _api_payload(DAYS)
        p["rates"][-1] = {k: v for k, v in dict(p["rates"][-1], **change).items() if v is not ...}
        return p
    return make


@pytest.mark.parametrize("api, reason", [
    (lambda year: {"rates": []}, "overlap check failed"),
    (lambda year: {"rate": []}, "no rates list"),
    (lambda year: [], "no rates list"),
    (lambda year: {"rates": None}, "no rates list"),
    (_bad_row(rate=None), "malformed row"),
    (_bad_row(rate="22.647"), "malformed row"),
    (_bad_row(rate=0), "malformed row"),
    (_bad_row(amount=0), "malformed row"),
    (_bad_row(amount=1.5), "malformed row"),
    (_bad_row(amount=...), "malformed row"),
    (_bad_row(currencyCode="usd"), "malformed row"),
    (_bad_row(validFor="11.12.2026"), "malformed row"),
    (_bad_row(validFor="2025-12-11"), "row of another year"),
    (_bad_row(currencyCode="AUD", validFor="2026-12-08"), "duplicate row"),
])
def test_unusable_api_body_is_a_failure_not_empty(env, api, reason):
    env.www = "down"
    env.api = api
    sha = _sha(env.path)
    res = C.update(None, None)
    assert res.status == "partial", (res.status, res.error)      # never no_change, never ok
    assert reason in res.error
    assert _sha(env.path) == sha and env.merges == 0


def test_zero_rows_for_a_year_the_store_has_rows_in(env):
    """Direct: the canary passed (cached year), then the year answers zero rows -> failure, not empty."""
    with pytest.raises(C.ApiFallbackFailed):
        C._parse_year_api({"no": "rates"}, 2026)
    assert C._parse_year_api({"rates": []}, 2026) == []          # the parser reports zero rows as zero rows ...
    env.www = "down"
    env.api = lambda year: {"rates": []}
    res = C.update(None, None)                                   # ... and update() refuses them
    assert res.status == "partial" and "no new rows" not in res.error


# ---------------------------------------------------------------- visible on every run that used it

def test_no_change_run_on_the_fallback_still_names_it(env):
    env.www = "down"
    del env.api_days[NEW]                                        # the API has nothing after the stored max
    sha = _sha(env.path)
    res = C.update(None, None)
    assert res.status == "no_change", res.error
    assert res.error.startswith("no new rows; " + C.FALLBACK_SENTENCE)
    assert _sha(env.path) == sha and env.merges == 0


def test_new_currency_is_merged_counted_and_named(env):
    """R278: what year.txt does for a currency the store never held (it merges it) - and here it is said."""
    env.www = "down"
    env.api_days[NEW] = dict(DAYS[NEW], BGN=(1, "12.524"))
    res = C.update(None, None)
    assert res.status == "ok"
    assert _store(env.path)[("CNB_FX:BGN_CZK", NEW)] == 12.524
    assert "1 series new to the store - CNB_FX:BGN_CZK" in res.error
    # (control: test_www_no_answer_api_supplies_the_new_fixing asserts the phrase is absent when nothing is new)


def test_zero_rows_for_an_earlier_held_year_is_a_failure(env):
    """The canary passes on the stored-max year; an EARLIER year the store has rows in answers zero rows."""
    env.www = "down"
    unit = types.SimpleNamespace(config={"revision_lookback_days": 400})     # anchor in 2025 -> two years
    res = C.update(unit, None)
    assert res.status == "partial", res.error
    assert "2025: www.cnb.cz did not answer and the api.cnb.cz fallback failed - zero rows" in res.error
    assert C.FALLBACK_SENTENCE in res.error and "year 2026" in res.error       # 2026 was still taken


def test_fallback_message_is_read_by_no_health_matcher(env):
    env.www = "down"
    ok_msg = C.update(None, None).error
    env.api = lambda year: 500
    fail_msg = C.update(None, None).error
    s = C.FALLBACK_SENTENCE
    assert "; " not in s and "[" not in s and "]" not in s
    for msg in (ok_msg, fail_msg):
        assert not health._is_clean_deferral_note(msg)
        assert not health._DEFERRAL_BASE.search(msg)
        assert not health._STUCK_PROGRESS.search(msg)
        assert not health._STUCK_DEFERRED.search(msg)
        assert not health._STUCK_SHRINK.search(msg)
    assert not health._STUCK_ALL_FAILED.search(ok_msg)
    # the failure note keeps the shape the stuck tracker reads: N/M ... [label]
    assert health._STUCK_ALL_FAILED.search(fail_msg)
    m = health._STUCK_BRACKET.search(fail_msg)
    assert m and m.group(1).startswith("2026: www.cnb.cz did not answer")
    # control: the matchers are alive - they do match what they are written for
    assert health._STUCK_PROGRESS.search("x (+5 new rows)")
    assert health._is_clean_deferral_note("3 sub-unit(s) attempted, none failed; 2 deferred by budget, "
                                          "not reached in this pass")


# ---------------------------------------------------------------- the time budget with www down

def test_connect_timeout_and_no_second_ladder(env):
    """Year one: 5 attempts, each with the short CONNECT timeout. Year two: ONE attempt, then the API."""
    env.www = "timeout"
    env.api_days[dt.date(2025, 12, 31)] = dict(DAYS[LAST])
    full = env.api
    env.api = lambda year: ({"rates": [r for r in _api_payload(env.api_days)["rates"]
                                       if r["validFor"].startswith(str(year))]} if year in (2025, 2026) else full(year))
    unit = types.SimpleNamespace(config={"revision_lookback_days": 400})     # anchor in 2025 -> two years
    res = C.update(unit, None)
    www = [c for c in env.calls if c[0] == "www"]
    assert [c[1] for c in www][:6] == [2025] * 5 + [2026]
    assert sum(1 for c in www if c[1] == 2026) == 1
    assert all(c[2][0] == C.CONNECT_TIMEOUT_S for c in env.calls)
    assert C.CONNECT_TIMEOUT_S <= 10
    assert res.status == "ok" and C.FALLBACK_SENTENCE in res.error and "year 2025 2026" in res.error
    # the worst case the docstring and the PR state: 5 connect timeouts + the sleeps between them
    ladder_sleeps = [s for s in env.sleeps if s in (1, 2, 4, 8)][:4]
    assert C.WWW_TRIES * C.CONNECT_TIMEOUT_S + sum(ladder_sleeps) == 65


def test_only_the_pinned_api_endpoint(env):
    env.www = "down"
    C.update(None, None)
    assert C.API_YEAR == "https://api.cnb.cz/cnbapi/exrates/daily-year"
    api = [c for c in env.calls if c[0] == "api"]
    assert api[0] == ("api", 2026, (C.CONNECT_TIMEOUT_S, C.API_READ_TIMEOUT_S))
    assert len(api) == len({c[1] for c in api})                  # one request per year, no per-date loop


# ---------------------------------------------------------------- a body that breaks off is an ANSWER
# The four things a body read raises (measured on local sockets by the review of 2026-12-14, and again by
# the socket tests below). A stall in the middle of a body is a plain requests.ConnectionError: by class it
# is the same as "connection refused", so only the PHASE (session.get or the body read) tells them apart.
BODY_ERRORS = [requests.exceptions.ChunkedEncodingError("Connection broken: IncompleteRead"),
               requests.exceptions.ContentDecodingError("failed to decode it"),
               requests.ConnectionError("Read timed out."),
               requests.ReadTimeout("read timed out")]
_BODY_IDS = ["chunked", "decoding", "stall", "timeout"]


def test_the_body_read_classes_and_why_class_alone_cannot_decide():
    assert [type(e) for e in BODY_ERRORS] == [requests.exceptions.ChunkedEncodingError,
                                              requests.exceptions.ContentDecodingError,
                                              requests.ConnectionError, requests.ReadTimeout]
    assert all(isinstance(e, C.BODY_READ_ERRORS) for e in BODY_ERRORS)
    no_answer = (requests.Timeout, requests.ConnectionError)                 # what session.get() is caught for
    assert [isinstance(e, no_answer) for e in BODY_ERRORS] == [False, False, True, True]
    # the signal of a failed body read is no TransientError: no handler of the fallback's classes takes it
    assert not issubclass(C._BodyReadFailed, (C.TransientError, requests.RequestException))


@pytest.mark.parametrize("err", BODY_ERRORS, ids=_BODY_IDS)
def test_api_body_read_error_is_retried_then_fails_closed(env, err):
    """www gives no answer; every API answer breaks off in the body."""
    env.www = "down"
    env.api = lambda year: body(err)
    sha = _sha(env.path)
    res = C.update(None, None)
    api_2026 = [c for c in env.calls if c[0] == "api" and c[1] == 2026]
    assert len(api_2026) == C.API_TRIES == 2                     # the same retry count as its other transport errors
    assert res.status == "partial", res.error
    assert "2026: www.cnb.cz did not answer and the api.cnb.cz fallback failed - body read failed" in res.error
    assert C.FALLBACK_SENTENCE not in res.error                  # it was tried, it was not USED
    assert type(err).__name__ not in res.error and str(err) not in res.error    # a short fixed reason word
    assert _sha(env.path) == sha and env.merges == 0
    assert res.last_obs_date == LAST.isoformat()
    assert env.resps and all(r.closed for r in env.resps)


@pytest.mark.parametrize("err", BODY_ERRORS, ids=_BODY_IDS)
def test_api_body_read_error_once_then_the_retry_supplies_the_year(env, err):
    """The other half of the pair: the same error on the FIRST API attempt only - the retry is used."""
    env.www = "down"
    good, seen = env.api, []

    def once(year):
        seen.append(year)
        return body(err) if len(seen) == 1 else good(year)

    env.api = once
    res = C.update(None, None)
    assert res.status == "ok", res.error
    assert [c[1] for c in env.calls if c[0] == "api"] == [2026, 2026]
    assert C.FALLBACK_SENTENCE in res.error and "+5 new rows" in res.error
    assert {k: v for k, v in _store(env.path).items() if k[1] == NEW} == _expected_new()
    assert all(r.closed for r in env.resps)


@pytest.mark.parametrize("err", BODY_ERRORS, ids=_BODY_IDS)
def test_www_body_read_error_does_not_open_the_fallback(env, err):
    """www ANSWERED and the body broke off: transient for the year after the full ladder, and the API is
    never called - although it would answer (the default `env.api` holds the new fixing)."""
    env.www = body(err)
    sha = _sha(env.path)
    res = C.update(None, None)
    www_2026 = [c for c in env.calls if c[0] == "www" and c[1] == 2026]
    assert "api" not in _hosts(env)
    assert len(www_2026) == 5 == C.WWW_TRIES
    assert all(c[2] == (C.CONNECT_TIMEOUT_S, 180) for c in www_2026)
    assert [s for s in env.sleeps if s in (1, 2, 4, 8)][:4] == [1, 2, 4, 8]        # the primary's own ladder
    assert res.status == "partial", res.error
    assert "transient-failed" in res.error and "2026: cnb 2026: body read failed" in res.error
    assert C.FALLBACK_SENTENCE not in res.error and "api.cnb.cz" not in res.error
    assert _sha(env.path) == sha and env.merges == 0
    assert len(env.resps) == 5 and all(r.closed for r in env.resps)

    # CONTROL, the same store, the same API and the SAME exception object: raised by session.get() (no
    # answer at all) it DOES open the fallback - for the two classes that session.get() is caught for.
    if isinstance(err, (requests.Timeout, requests.ConnectionError)):
        env.www, env.calls = err, []
        res2 = C.update(None, None)
        assert "api" in _hosts(env) and res2.status == "ok" and C.FALLBACK_SENTENCE in res2.error


@pytest.mark.parametrize("err", BODY_ERRORS, ids=_BODY_IDS)
def test_www_body_read_error_once_then_year_txt_answers(env, err):
    seen = []

    def once(year):
        seen.append(year)
        return body(err) if len(seen) == 1 else "ok"

    env.www = once
    res = C.update(None, None)
    assert res.status == "ok", res.error
    assert _hosts(env) == ["www", "www"]
    assert C.FALLBACK_SENTENCE not in res.error
    assert {k: v for k, v in _store(env.path).items() if k[1] == NEW} == _expected_new()
    assert all(r.closed for r in env.resps)


def test_www_body_read_error_does_not_mark_www_as_down(env):
    """Two years, both answered with a broken body: the SECOND year still gets the whole ladder (5 attempts).
    Only a year that got no answer shortens the next year to one attempt."""
    env.www = body(BODY_ERRORS[2])
    unit = types.SimpleNamespace(config={"revision_lookback_days": 400})     # anchor in 2025 -> two years
    res = C.update(unit, None)
    assert [c[1] for c in env.calls if c[0] == "www"] == [2025] * 5 + [2026] * 5
    assert "api" not in _hosts(env) and res.status == "partial"
    assert "2/2 sub-unit(s) transient-failed" in res.error


def test_www_body_read_error_after_a_connection_failure_still_no_fallback_for_that_year(env):
    """Year one: no answer -> the API. Year two: www answers and the body breaks off -> transient for that
    year, ONE www attempt (the ladder was already spent in this run), and no API row of that year is used."""
    env.api_days[dt.date(2025, 12, 31)] = dict(DAYS[LAST])
    full = env.api
    env.api = lambda year: ({"rates": [r for r in _api_payload(env.api_days)["rates"]
                                       if r["validFor"].startswith(str(year))]} if year in (2025, 2026) else full(year))
    env.www = lambda year: "down" if year == 2025 else body(BODY_ERRORS[0])
    unit = types.SimpleNamespace(config={"revision_lookback_days": 400})     # anchor in 2025 -> two years
    res = C.update(unit, None)
    assert [c[1] for c in env.calls if c[0] == "www"] == [2025] * 5 + [2026]
    # the API was asked for 2025 (the year www did not answer) and for 2026 ONLY as the canary's year of the
    # stored max; no 2026 row from the API is written
    assert res.status == "partial", res.error
    assert "2026: cnb 2026: body read failed" in res.error
    assert C.FALLBACK_SENTENCE in res.error and "year 2025 -" in res.error and "year 2025 2026" not in res.error
    assert not any(k[1] == NEW for k in _store(env.path))


# ---------------------------------------------------------------- the same rules on REAL sockets
# A fake that raises where the author expects proves the handler, not the place: these run the two fetch
# functions with a real requests.Session against 127.0.0.1 listeners that send raw bytes.
_HDR = b"HTTP/1.1 200 OK\r\nConnection: close\r\n"
_STALL_S = 3.0
_READ_TIMEOUT_S = 0.4


def _truncated(c):
    c.sendall(_HDR + b"Content-Length: 1000\r\n\r\n" + b"x" * 100)


def _stall_in_body(c):
    c.sendall(_HDR + b"Content-Length: 1000\r\n\r\n" + b"x" * 100)
    real_time.sleep(_STALL_S)


def _broken_chunk(c):
    c.sendall(_HDR + b"Transfer-Encoding: chunked\r\n\r\n5\r\nhello\r\nZZ\r\n")


def _bad_gzip(c):
    c.sendall(_HDR + b"Content-Encoding: gzip\r\nContent-Length: 20\r\n\r\n" + b"notgzipnotgzipnotgzi")


def _stall_before_header(c):
    real_time.sleep(_STALL_S)


def _clean(payload: bytes):
    def send(c):
        c.sendall(_HDR + b"Content-Length: " + str(len(payload)).encode() + b"\r\n\r\n" + payload)
    return send


BODY_FAULTS = [_truncated, _stall_in_body, _broken_chunk, _bad_gzip]
_FAULT_IDS = ["truncated", "stall in body", "broken chunk", "bad gzip"]


@pytest.fixture
def wire(monkeypatch):
    """start(handler) -> (base url, hits): a 127.0.0.1 listener that runs `handler(connection)` once per
    connection, after it read the request. `closed_port()` -> a base url nothing listens on."""
    socks = []

    def start(handler):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        s.listen(8)
        socks.append(s)
        hits = []

        def one(c):
            try:
                c.settimeout(5)
                c.recv(65536)
                handler(c)
            except OSError:
                pass
            finally:
                try:
                    c.close()
                except OSError:
                    pass

        def loop():
            while True:
                try:
                    c, _ = s.accept()
                except OSError:
                    return
                hits.append(1)
                threading.Thread(target=one, args=(c,), daemon=True).start()

        threading.Thread(target=loop, daemon=True).start()
        return f"http://127.0.0.1:{s.getsockname()[1]}", hits

    def closed_port():
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        return f"http://127.0.0.1:{port}"

    monkeypatch.setattr(C, "time", types.SimpleNamespace(sleep=lambda s: None))      # no retry sleeps
    monkeypatch.setattr(C, "CONNECT_TIMEOUT_S", 3)
    monkeypatch.setattr(C, "WWW_READ_TIMEOUT_S", _READ_TIMEOUT_S)
    monkeypatch.setattr(C, "API_READ_TIMEOUT_S", _READ_TIMEOUT_S)
    yield types.SimpleNamespace(start=start, closed_port=closed_port)
    for s in socks:
        s.close()


def _session():
    s = requests.Session()
    s.trust_env = False                      # no proxy from the environment between the test and 127.0.0.1
    return s


@pytest.mark.parametrize("fault", BODY_FAULTS, ids=_FAULT_IDS)
def test_socket_www_broken_body_is_transient_and_never_no_answer(wire, monkeypatch, fault):
    base, hits = wire.start(fault)
    monkeypatch.setattr(C, "BASE", base + "/year.txt")
    with pytest.raises(C.TransientError) as ei:
        C._fetch_year(_session(), 2026, tries=2)
    assert not isinstance(ei.value, C.WwwNoAnswer), "a body-read error must not open the fallback"
    assert str(ei.value) == "cnb 2026: body read failed"
    assert len(hits) == 2                                        # retried on the ladder


@pytest.mark.parametrize("how", ["refused", "stall before header"])
def test_socket_www_no_answer_is_still_no_answer(wire, monkeypatch, how):
    """CONTROL of the test above: with no status line at all the same function still raises WwwNoAnswer."""
    base = wire.closed_port() if how == "refused" else wire.start(_stall_before_header)[0]
    monkeypatch.setattr(C, "BASE", base + "/year.txt")
    with pytest.raises(C.WwwNoAnswer):
        C._fetch_year(_session(), 2026, tries=2)


def test_socket_www_clean_body_is_returned(wire, monkeypatch):
    text = _year_txt(DAYS)
    base, hits = wire.start(_clean(text.encode("utf-8")))
    monkeypatch.setattr(C, "BASE", base + "/year.txt")
    got = C._fetch_year(_session(), 2026, tries=2)
    assert got == text and len(hits) == 1
    assert len(C._parse_year(got)) == 20


@pytest.mark.parametrize("fault", BODY_FAULTS, ids=_FAULT_IDS)
def test_socket_api_broken_body_fails_closed_with_the_fixed_reason(wire, monkeypatch, fault):
    base, hits = wire.start(fault)
    monkeypatch.setattr(C, "API_YEAR", base + "/daily-year")
    with pytest.raises(C.ApiFallbackFailed) as ei:
        C._fetch_year_api(_session(), 2026)
    assert ei.value.reason == "body read failed" and str(ei.value) == "api.cnb.cz fallback failed (body read failed)"
    assert len(hits) == C.API_TRIES == 2


@pytest.mark.parametrize("how", ["refused", "stall before header"])
def test_socket_api_no_answer_keeps_its_own_reason(wire, monkeypatch, how):
    base = wire.closed_port() if how == "refused" else wire.start(_stall_before_header)[0]
    monkeypatch.setattr(C, "API_YEAR", base + "/daily-year")
    with pytest.raises(C.ApiFallbackFailed) as ei:
        C._fetch_year_api(_session(), 2026)
    assert ei.value.reason == "no answer"


def test_socket_api_clean_json_and_non_json(wire, monkeypatch):
    payload = _api_payload(DAYS)
    base, hits = wire.start(_clean(json.dumps(payload).encode("utf-8")))
    monkeypatch.setattr(C, "API_YEAR", base + "/daily-year")
    assert C._fetch_year_api(_session(), 2026) == payload and len(hits) == 1
    base, _ = wire.start(_clean(b"hello"))
    monkeypatch.setattr(C, "API_YEAR", base + "/daily-year")
    with pytest.raises(C.ApiFallbackFailed) as ei:
        C._fetch_year_api(_session(), 2026)
    assert ei.value.reason == "body is not JSON"


# ---------------------------------------------------------------- the sentence holds the words the mail looks for
def test_the_fallback_sentence_holds_the_shared_marker_and_its_words_are_unchanged(env):
    from updater import notes
    assert notes.FALLBACK_USED_NOTE == "fallback used"
    assert notes.FALLBACK_USED_NOTE in C.FALLBACK_SENTENCE
    assert C.FALLBACK_SENTENCE == "api.cnb.cz fallback used - www.cnb.cz did not answer"   # PR #377's words
    env.www = "down"
    used = C.update(None, None).error                            # the REAL message of a run on the fallback
    assert sum(notes.FALLBACK_USED_NOTE in seg for seg in used.split("; ")) == 1
    env.api = lambda year: 500
    tried = C.update(None, None).error                           # tried and failed: not "used"
    env.www, env.calls = "ok", []
    primary = C.update(None, None).error                         # the primary route
    assert notes.FALLBACK_USED_NOTE not in tried and notes.FALLBACK_USED_NOTE not in primary
