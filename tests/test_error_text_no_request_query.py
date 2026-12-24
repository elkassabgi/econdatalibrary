"""An error text holds no query of a request address (updater/error_text.py).

The planted value is built at run time and is not a key of any service. No request leaves the test: each fake
session raises the error text that `requests` gives for an unreachable host.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import time

import pytest
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))

from _repo_walk import tracked_files                                                  # noqa: E402
from updater.error_text import REMOVED, no_request_query                               # noqa: E402

PLANTED = "Planted0" * 4                       # 32 characters, made up


def _pool_text(param: str) -> str:
    return (f"HTTPSConnectionPool(host='api.example.org', port=443): Max retries exceeded with url: "
            f"/data/v1?series_id=AAA&{param}={PLANTED}&file_type=json (Caused by NameResolutionError('no host'))")


@pytest.mark.parametrize("text", [
    *(_pool_text(p) for p in ("api_key", "key", "UserID", "registrationkey", "anything_else")),
    f"404 Client Error: Not Found for url: https://api.example.org/x?key={PLANTED}",
    f"https://api.example.org/x?for=us:*&time=from+(2020)&key={PLANTED}",             # legal ( ) * in a query
    f"https://api.example.org/x?a='1'&key={PLANTED}",                                 # a quote in a query
    f"next=https%3A%2F%2Fapi.example.org%2Fx%3Fapi_key%3D{PLANTED}",                  # percent-coded
    f"GET /x?{PLANTED}=1",
    f"es_id=AAA&api_key={PLANTED}&file_type=json",                                    # cut at its start
    f"id=AAA&key={PLANTED}",
    f"id=AAA&amp;key={PLANTED}&amp;b=1",
    f"next=https%253A%252F%252Fapi.example.org%252Fx%253Fapi_key%253D{PLANTED}",
    f"params {{'UserID': '{PLANTED}', 'method': 'GetData'}}",
    f'params {{"api_key": "{PLANTED}"}}',
    repr(repr({"UserID": PLANTED, "it's": 1})),
    json.dumps(json.dumps({"api_key": PLANTED})),
    json.dumps(json.dumps(json.dumps({"api_key": PLANTED}))),
    repr({"ParameterName": "USERID", "ParameterValue": PLANTED}),
    json.dumps({"ParameterName": "USERID", "ParameterValue": PLANTED}),
    repr([("api_key", PLANTED), ("a", 1)]),
    repr({"Authorization": f"Bearer {PLANTED}"}),
    f"token={PLANTED} refused",
    f"Ocp-Apim-Subscription-Key: {PLANTED}",
])
def test_the_value_is_removed(text):
    assert PLANTED in text                                                            # the plant is there
    out = no_request_query(text)
    assert PLANTED not in out and REMOVED in out
    assert no_request_query(out) == out, "cleaned on write and again on read"


def test_the_useful_part_stays():
    out = no_request_query(_pool_text("api_key"))
    assert "host='api.example.org'" in out and "/data/v1?" in out and "Caused by NameResolutionError" in out


@pytest.mark.parametrize("text", [
    "why? the answer = 3", "HTTP 503: busy", "12 keys=4 series_key=A:B", "date=2026-12-23; owed=3 (a=b)", "",
    "is it late? no", "2/3 tables: T1:A, T2:Q", "hand-over 2026-12-23T00:00:00Z-0123456789ab", "the token is new",
    "cursor cap hit; csv coverage note: 3 of 4", 'probe note: W/"abc"',
])
def test_a_text_without_an_address_is_not_changed(text):
    assert no_request_query(text) == text


def test_none_stays_none_and_twice_is_once():
    assert no_request_query(None) is None
    once = no_request_query(_pool_text("key"))
    assert no_request_query(once) == once


def test_the_text_after_an_address_stays():
    """Notes are joined with "; " and read back by splitting there (orchestrate._with_probe_note, health)."""
    from updater.health import strip_probe_note
    note = f"GET https://api.example.org/x?a=1&key={PLANTED}; probe note: tok-1"
    assert no_request_query(note) == f"GET https://api.example.org/x?{REMOVED}; probe note: tok-1"
    assert strip_probe_note(no_request_query(note)) == f"GET https://api.example.org/x?{REMOVED}"
    assert no_request_query("('GET /x?a=1')") == f"('GET /x?{REMOVED}')"


def test_a_long_text_takes_linear_time():
    for text in ("?" * 60_000, "? " * 60_000, "%" + "25" * 60_000, "user_id" * 20_000, "api_key" + "\\" * 60_000,
                 "api_key" + " " * 60_000, "ParameterName" * 9_000):
        t0 = time.perf_counter()
        no_request_query(text)
        assert time.perf_counter() - t0 < 1.0, text[:20]


def test_a_known_value_is_replaced_in_every_form():
    odd = "aB3/+xyz-0987"                                                             # made up; changes when it is coded
    for text in (f"/v1/{odd}/data", "/v1/aB3%2F%2Bxyz-0987/data", f"user:{odd}@host"):
        assert no_request_query(text) == text, "the patterns alone do not cover this form"
        out = no_request_query(text, odd)
        assert REMOVED in out and "xyz-0987" not in out
    assert no_request_query("a short word", "a") == "a short word"
    assert no_request_query("a text", None) == "a text"


def test_the_list_of_owed_keys_is_data_and_is_not_changed(tmp_path):
    from updater import orchestrate
    from updater import state as S
    assert S._KEYS_MARK == orchestrate._UNMAPPED_KEYS_MARK
    keys = ["DS:A=1:B=?:C=2", "DS:A=1:B=3", "X?a=1&KEY=1", "USER_ID=3"]
    st = S.StateStore(str(tmp_path / "state.db"))
    try:
        assert orchestrate._note_unmapped_debt(st, "zzz", keys[:2], f"why {_pool_text('api_key')}")
        assert orchestrate._note_unmapped_debt(st, "zzz", keys[2:], "again")
        note = st.full_rederives_owed()[0]["note"]
        assert json.loads(note.split(S._KEYS_MARK, 1)[1]) == sorted(keys), "the earlier keys are still owed"
        st.note_full_rederive_owed("zzz", note=f"{_pool_text('api_key')}{S._KEYS_MARK}{json.dumps(keys)}")
        note = st.full_rederives_owed()[0]["note"]
        assert PLANTED not in note and json.loads(note.split(S._KEYS_MARK, 1)[1]) == keys
        st.note_full_rederive_owed("zzz", note=f"text{S._KEYS_MARK}{_pool_text('api_key')}")
        assert PLANTED not in st.full_rederives_owed()[0]["note"], "a tail that is no list is text"
    finally:
        st.close()


# ---- where every error passes ----
def test_the_error_classes_clean_their_own_text():
    from updater.errors import DefinitiveError, TransientError
    for cls in (TransientError, DefinitiveError):
        e = cls(_pool_text("api_key"))
        assert PLANTED not in str(e) and PLANTED not in repr(e) and "api.example.org" in str(e)
        assert cls("plain", 3).args == ("plain", 3)


def test_the_orchestrators_repr_is_clean():
    from updater import orchestrate
    assert PLANTED not in orchestrate._repr_of(requests.ConnectionError(_pool_text("UserID")))


def _dump(path) -> str:
    con = sqlite3.connect(str(path))
    try:
        return "\n".join(con.iterdump())
    finally:
        con.close()


def test_the_state_file_never_receives_it(tmp_path):
    from updater import state as S
    p = tmp_path / "state.db"
    st = S.StateStore(str(p))
    t = _pool_text("api_key")
    try:
        st.upsert_unit("zzz", "u", status="transient_fail", last_error=t)
        st.upsert_source("zzz", status="ok", note=t)
        st.log_run("zzz", "u", "transient_fail", note=t)
        st.enqueue_csv_retry("zzz", ["zzz:1"], error=t)
        st.enqueue_csv_retry("zzz", ["zzz:2"], error={"zzz:2": t})
        st.note_csv_retry_refailed({"zzz:1": t, "zzz:2": None})
        st.note_full_rederive_owed("zzz", note=t)
        st.note_csv_drain_crash("zzz", f"RuntimeError: {t}")
    finally:
        st.close()
    text = _dump(p)
    assert text.count(REMOVED) >= 7, "the texts are stored"
    assert PLANTED not in text


# ---- the readers clean as well ----
def _raw_state(path):
    """A state file with a planted text, written with plain SQL so that only the reader can clean it."""
    from updater import state as S
    S.StateStore(str(path)).close()
    con = sqlite3.connect(str(path))
    con.execute("INSERT INTO unit_state(source_id, unit_id, status, last_error) VALUES('zzz','_all','transient_fail',?)",
                (_pool_text("api_key"),))
    con.execute("INSERT INTO runs(ts_utc, source_id, unit_id, status, note) VALUES('2026-12-01T00:00:00+00:00',"
                "'zzz','_all','transient_fail',?)", (_pool_text("api_key"),))
    con.commit()
    con.close()
    assert PLANTED in _dump(path)


def test_a_runbook_page_shows_no_query(tmp_path, monkeypatch):
    from tools import gen_runbook as G
    p = tmp_path / "state.db"
    _raw_state(p)
    monkeypatch.setattr(G.config, "STATE_DB", str(p))
    units, runs = G.load_state()
    assert REMOVED in units["zzz"][0]["error"] and REMOVED in runs["zzz"][0]["note"]
    assert PLANTED not in repr((units, runs))


def test_the_stuck_report_shows_no_query(tmp_path):
    from updater import health
    p = tmp_path / "state.db"
    _raw_state(p)
    rows = health.read_runs_readonly(str(p))
    assert len(rows) == 1 and REMOVED in rows[0]["note"] and PLANTED not in repr(rows)


def test_the_mail_shows_no_query(tmp_path, monkeypatch, capsys):
    from updater import registry as R
    from updater import send_digest as D
    p = tmp_path / "state.db"
    _raw_state(p)
    con = sqlite3.connect(str(p))                  # the mail shows 72 characters: put the address inside them
    con.execute("UPDATE unit_state SET last_error=?", (f"GET /x?api_key={PLANTED}",))
    con.commit()
    con.close()
    out_html = tmp_path / "mail.html"
    monkeypatch.setattr(D, "STATE", str(p))
    monkeypatch.setattr(R, "load", lambda: {"sources": [
        {"source_id": "zzz", "live": True, "cadence": "daily", "run_location": "cloud"}]})
    monkeypatch.delenv("RESEND_API_KEY", raising=False)
    monkeypatch.setenv("AQUEDUCT_DIGEST_HTML_OUT", str(out_html))
    monkeypatch.setenv("RUN_STATUS", "success")
    D.main()
    text = capsys.readouterr().out + (out_html.read_text(encoding="utf-8") if out_html.exists() else "")
    assert "GET /x?" in text, "the row is in the mail"
    assert PLANTED not in text


# ---- three fetchers ----
class _Dead:
    def __init__(self, param):
        self.param = param

    def get(self, *a, **k):
        raise requests.ConnectionError(_pool_text(self.param))


def _chain(e) -> str:
    """The texts a printed traceback would show."""
    out = [str(e)]
    while (n := e.__cause__ or (None if e.__suppress_context__ else e.__context__)) is not None:
        e = n
        out.append(str(e))
    return "\n".join(out)


def test_nyfed(monkeypatch):
    from updater.strategies.fetchers import nyfed as N
    monkeypatch.setattr(N.time, "sleep", lambda s: None)
    with pytest.raises(N.TransientError) as ei:
        N._fetch(_Dead("api_key"), "SOFR", "2026-01-01", PLANTED, tries=2)
    assert "api.example.org" in str(ei.value) and PLANTED not in _chain(ei.value)


def test_bea(monkeypatch):
    os.environ.setdefault("BEA_API_KEY", "test-key-not-real")
    from jobs import ingest_bea_full as B
    monkeypatch.setattr(B, "KEY", PLANTED)
    monkeypatch.setattr(B, "_session", lambda: _Dead("UserID"))
    monkeypatch.setattr(B, "_rate_limit_acquire", lambda: None)
    monkeypatch.setattr(B.time, "sleep", lambda s: None)
    with pytest.raises(B.CallFailed) as ei:
        B.call(strict=True, DatasetName="NIPA", TableName="T10101")
    assert "T10101" in str(ei.value) and "api.example.org" in str(ei.value) and PLANTED not in _chain(ei.value)


def test_census_reason_line():
    from updater.strategies.fetchers import census as C
    said = C._why(requests.ConnectionError(f"GET /x?key={PLANTED}"))
    assert said.startswith("ConnectionError: GET /x?") and PLANTED not in said


# ---- programs that a person starts by hand ----
def _raise(text):
    def get(*a, **k):
        raise requests.ConnectionError(text)
    return get


def test_a_request_without_a_handler():
    from updater.error_text import clean_request_errors
    with pytest.raises(RuntimeError) as ei:
        with clean_request_errors():
            _raise(_pool_text("api_key"))()
    assert "ConnectionError" in str(ei.value) and "api.example.org" in str(ei.value)
    assert PLANTED not in _chain(ei.value)
    with clean_request_errors():
        value = 1
    assert value == 1


@pytest.mark.parametrize("name, env, param", [("bea", "BEA_API_KEY", "UserID"), ("eia", "EIA_API_KEY", "api_key")])
def test_the_connectors_without_a_handler(name, env, param, monkeypatch):
    import importlib
    C = importlib.import_module(f"connectors.{name}.connector")
    monkeypatch.setattr(C, "require", lambda n: PLANTED)
    monkeypatch.setattr(C.requests, "get", _raise(_pool_text(param)))
    cls = next(v for v in vars(C).values() if isinstance(v, type) and v.__module__ == C.__name__ and hasattr(v, "fetch"))
    with pytest.raises(RuntimeError) as ei:
        list(cls().fetch())
    assert "api.example.org" in str(ei.value) and PLANTED not in _chain(ei.value)


@pytest.mark.parametrize("name, fn", [("title_eia_eba_all", "respondents"), ("title_eia_nuclear_status", "facilities")])
def test_the_eia_title_tools(name, fn, monkeypatch, tmp_path):
    import importlib
    T = importlib.import_module(f"tools.{name}")
    monkeypatch.setattr(T, "CACHE", str(tmp_path / "none.json"))
    monkeypatch.setattr(T, "_key", lambda: PLANTED)
    monkeypatch.setattr(requests, "get", _raise(_pool_text("api_key")))
    with pytest.raises(RuntimeError) as ei:
        getattr(T, fn)()
    assert "api.example.org" in str(ei.value) and PLANTED not in _chain(ei.value)


def test_the_credential_audit(monkeypatch, capsys):
    from tools import audit_credentials as A
    monkeypatch.setattr(A, "api_key", lambda name: PLANTED)

    def dead(url, headers=None):
        raise ValueError(f"unknown url type: {url}")
    monkeypatch.setattr(A, "_get", dead)
    assert A.main() == 1
    out = capsys.readouterr().out
    assert "ERROR: ValueError" in out and "Planted0" not in out          # not even the start of it

    monkeypatch.setattr(A, "_get", lambda url, headers=None: (200, f'{{"ParameterName":"USERID","ParameterValue":"{PLANTED}"}}'))
    A.main()
    out = capsys.readouterr().out
    assert REMOVED in out and "Planted0" not in out


# ---- no tracked file holds a key-like value in an address ----
_KEY_IN_ADDRESS = re.compile(
    rb"(?i)(?:api[_-]?key|registration[_-]?key|subscription[_-]?key|user[_-]?id|access[_-]?token|[?&](?:key|token))"
    rb"(?:=|%3D)([a-z0-9_-]{16,})")


def key_like_lines(data: bytes) -> list[int]:
    """Line numbers of the key-like values: 16 or more characters with a digit and 5 or more different characters
    (a made-up value such as 00000000-0000-0000-0000-000000000000 is not one). Never the value itself."""
    out = []
    for m in _KEY_IN_ADDRESS.finditer(data):
        v = re.sub(rb"[-_]", b"", m.group(1).lower())
        if re.search(rb"\d", v) and len(set(v)) >= 5:
            out.append(data.count(b"\n", 0, m.start()) + 1)
    return out


@pytest.mark.parametrize("param", ["api_key", "?key", "&key", "UserID", "registrationkey", "subscription-key"])
def test_the_scan_finds_a_planted_value(param):
    assert key_like_lines(f"first line\nhttps://api.example.org/x?a=1 {param}={PLANTED} end".encode()) == [2]
    assert key_like_lines(f"{param}=" .encode() + b"0" * 32) == []
    assert key_like_lines(f"{param}=YOUR_KEY_GOES_IN_THIS_PLACE".encode()) == []
    assert key_like_lines(f"{param}=os.environ".encode()) == []


def test_no_tracked_file_holds_a_key_like_value_in_an_address():
    files = tracked_files(ROOT)
    if files is None:
        assert not os.environ.get("CI"), "CI runs in a git checkout"
        pytest.skip("not a git checkout: there is no list of tracked files")
    read, bad = 0, []
    for rel in files:
        p = os.path.join(ROOT, *rel.split("/"))
        if not os.path.isfile(p):
            continue
        with open(p, "rb") as fh:
            data = fh.read()
        read += 1
        bad += [f"{rel}:{n}" for n in key_like_lines(data)]
    assert read > 1000, f"only {read} files read"
    assert not bad, (f"a key-like value in an address (the value is not shown here): {bad}. If it is only a long "
                     f"name in code, write it in quotes or give it another name")
