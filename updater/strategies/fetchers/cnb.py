"""S2 fetcher — CNB (Czech National Bank daily FX fixing). No key.

Layout: single parquet clean_full/cnb/cnb.parquet, schema (series_key,
obs_date, value); series_key = "CNB_FX:<CCY>_CZK", values normalized to
per-1-unit (year.txt quotes per `amount` units — e.g. JPY per 100) — identical
to the legacy jobs/ingest_cnb.py so the merge EXTENDS the existing 264k-row
history.

Date-tail: year.txt?year=YYYY files; fetch every year from the stored max
obs_date's year through the current year (boundary year re-fetched; dedup
keep-last). Jan-1 boundary is safe by construction: the stored-max year is
always included, so late-December rows published after New Year are caught.
First run backfills from 1991 (CNB's published history).

HONEST-STATUS: timeouts/5xx/429 -> TransientError per year (run partial). A
200 whose body yields zero parseable rows for a NON-current year that should
have data -> structural. Current-year-only quiet window -> earned no_change.

FALLBACK TO THE PUBLISHER'S API HOST (2026-12-14). www.cnb.cz stopped answering
on 2026-12-12 (connection refused / no answer from three vantage points) while
the same publisher's api.cnb.cz answered. When - and only when - the year.txt
request for a year ends in a CONNECTION-LEVEL failure (requests.Timeout or
requests.ConnectionError on the last attempt), the same year is read from
    GET https://api.cnb.cz/cnbapi/exrates/daily-year?year=YYYY
(the one endpoint used; its shape is read from the host's own OpenAPI document,
https://api.cnb.cz/cnbapi/api-docs: {"rates":[{"currencyCode","amount",
"validFor","rate"}]}). obs_date = validFor, value = rate / amount, the same
per-1-unit rule as year.txt. An HTTP status from www (4xx/5xx/429) or a body
that does not parse keeps the old behaviour: no fallback.

The fallback is narrower than the primary path, on purpose:
  * it only ADDS dates after the stored max obs_date. The revision look-back
    (re-writing held dates) stays with year.txt;
  * it FAILS CLOSED on an overlap canary: the API's year of the stored max
    obs_date must hold that date, and every stored row of that date must be in
    the API rows with an EQUAL value. A missing date, a different value, a body
    without a `rates` list, one malformed row, a row of another year, or zero
    rows for a year the store already has rows in: nothing from the API is
    written and the year counts transient (so both hosts failing = transient,
    as before);
  * with no stored rows there is nothing to check against, so it is not used;
  * a currency the API has and the store has never held is merged as year.txt
    would merge it, and is COUNTED AND NAMED in the result message (R278);
  * every run that used it says so in the result message (also a no_change
    run). The sentence holds notes.FALLBACK_USED_NOTE. It is in the run log
    line of the unit, in the stored result message and in the run's row of
    the `runs` table. The daily mail has a section "ran on a fallback route"
    (send_digest.fallback_route_lines): it lists a unit, whatever its status,
    when the NEWEST recorded pass of that unit holds the words, with that
    pass's own time (a row that is no pass, e.g. `locked`, is not read). It
    shows the last recorded pass, which is a pass of this mail's run only
    when that time says so.
Not used: exrates/daily?date= (it answers the PREVIOUS fixing for a weekend, a
holiday and today before the fixing) and fxrates/* (a different list).

A BODY THAT BREAKS OFF IS AN ANSWER, NOT "no HTTP answer". Both requests are
made with stream=True, so the status line and headers come back from
session.get() and the body is read in a second step (_read_body). What
session.get() raises (Timeout, ConnectionError) keeps its meaning: no answer.
What the body read raises (a body shorter than its length, a broken chunk, a
body that does not decode, a stall or a reset in the middle of the body) is a
body-read error: from www it is retried on the same ladder and then counts
transient for the year with NO fallback and without marking www as down; from
the API it is retried like the API's other transport errors and then fails
the fallback closed ("body read failed"). Before 2026-12-14 the two phases
were one call: a stall in the middle of a www body opened the fallback, and a
broken body left update() as an unexpected error (unit transient_fail).

COST WITH www DOWN. The primary keeps its 5 attempts and its 180 s read
timeout, and gets an explicit CONNECT timeout (CONNECT_TIMEOUT_S). Before it,
a host that drops packets cost the operating system's own connect give-up per
attempt (the 690 s unit of 2026-12-12/13 was one year x 5 attempts + 15 s of
sleeps). After one year has failed at connection level, later years in the
same run get ONE attempt at www, not the ladder again.
"""
from __future__ import annotations
import datetime as dt
import os
import re
import time

import pyarrow as pa
import requests

from ... import config, blob, merge
from ...errors import TransientError
from ...notes import FALLBACK_USED_NOTE
from ..base import Result
from ._common import Tally, finalize, revision_since

SOURCE = "cnb"
FILE = "cnb.parquet"
BASE = "https://www.cnb.cz/en/financial_markets/foreign_exchange_market/exchange_rate_fixing/year.txt"
API_YEAR = "https://api.cnb.cz/cnbapi/exrates/daily-year"
UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
DEDUP = ("series_key", "obs_date")
EARLIEST_YEAR = 1991

WWW_TRIES = 5              # unchanged
WWW_READ_TIMEOUT_S = 180   # unchanged
CONNECT_TIMEOUT_S = 10     # new: a healthy host connects in well under a second
API_TRIES = 2
API_READ_TIMEOUT_S = 60
# The sentence a run on the fallback carries in its result message. It holds no "; ", no bracket and
# no "(+N rows)", so no reader of the note in updater/health.py takes it for something else
# (tests/test_cnb_api_fallback.py pins that). The words "fallback used" are notes.FALLBACK_USED_NOTE,
# which the daily mail looks for (send_digest.fallback_route_lines); the sentence's words are unchanged.
FALLBACK_SENTENCE = f"api.cnb.cz {FALLBACK_USED_NOTE} - www.cnb.cz did not answer"
# What reading the body of a stream=True response raises when the body breaks off, does not decode, stalls
# or is reset (measured on local sockets, review of 2026-12-14). In THAT step all four mean: the host
# answered and the body failed. The same ConnectionError / Timeout from session.get() mean: no answer.
BODY_READ_ERRORS = (requests.exceptions.ChunkedEncodingError, requests.exceptions.ContentDecodingError,
                    requests.ConnectionError, requests.Timeout)

_CCY = re.compile(r"[A-Z]{3}$")


class WwwNoAnswer(TransientError):
    """The last www.cnb.cz attempt for a year ended at connection level (no HTTP answer)."""


class _BodyReadFailed(Exception):
    """The host answered and reading the body failed. It never leaves the two fetch functions. It is not a
    TransientError on purpose: no handler of WwwNoAnswer or ApiFallbackFailed can take it (R353)."""


def _read_body(r) -> None:
    """Read the whole body of a stream=True response (requests keeps it for .text / .json()). The caller
    closes the response. Raises _BodyReadFailed."""
    try:
        r.content
    except BODY_READ_ERRORS as e:
        raise _BodyReadFailed(type(e).__name__)


class ApiFallbackFailed(TransientError):
    """api.cnb.cz could not supply a year the fallback may trust. `reason` is a short fixed word."""

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"api.cnb.cz fallback failed ({reason}) {detail}".strip())
        self.reason = reason


def _fetch_year(session, year, tries=WWW_TRIES) -> str:
    url = f"{BASE}?year={year}"
    for a in range(tries):
        try:
            r = session.get(url, headers=UA, timeout=(CONNECT_TIMEOUT_S, WWW_READ_TIMEOUT_S), stream=True)
        except (requests.Timeout, requests.ConnectionError) as e:
            if a == tries - 1:
                raise WwwNoAnswer(f"cnb {year}: {e}")
            time.sleep(min(2 ** a, 30)); continue
        try:
            if r.status_code == 200:
                try:
                    _read_body(r)
                except _BodyReadFailed:
                    # www ANSWERED: never WwwNoAnswer, so never the fallback and never "www is down"
                    if a == tries - 1:
                        raise TransientError(f"cnb {year}: body read failed")
                    time.sleep(min(2 ** a, 30)); continue
                return r.text
            if r.status_code in (429, 500, 502, 503, 504):
                if a == tries - 1:
                    raise TransientError(f"cnb {year} HTTP {r.status_code}")
                time.sleep(min(2 ** a, 30)); continue
            raise TransientError(f"cnb {year} HTTP {r.status_code}")
        finally:
            r.close()
    raise TransientError(f"cnb {year}: retry budget exhausted")


def _parse_year(text: str) -> list[tuple[str, dt.date, float]]:
    """The one parser of year.txt (jobs/ingest_cnb.py and tools/repair_cnb_history.py use it). A file can hold
    several header rows: each one is valid for the rows below it. Pipe-delimited, header row like
    'Date|amount CODE|…', data rows 'DD.MM.YYYY|rate|…'; values normalized
    per-1-unit (v_raw / amount)."""
    rows: list[tuple[str, dt.date, float]] = []
    col_map: dict[int, tuple[str, float]] = {}
    for line in (text or "").splitlines():
        parts = [p.strip() for p in line.split("|")]
        if len(parts) < 2:
            continue
        if parts[0].lower().startswith("date"):
            col_map = {}
            for j, cell in enumerate(parts[1:], start=1):
                m = re.match(r"([\d.,]+)\s+([A-Z]{3})$", cell.strip())
                if m:
                    try:
                        amount = float(m.group(1).replace(",", "."))
                    except ValueError:
                        continue
                    if amount > 0:
                        col_map[j] = (m.group(2), amount)
            continue
        if not col_map:
            continue
        try:
            d_parts = parts[0].split(".")
            if len(d_parts) != 3:
                continue
            obs_date = dt.date(int(d_parts[2]), int(d_parts[1]), int(d_parts[0]))
        except (ValueError, TypeError):
            continue
        for j, (ccy, amount) in col_map.items():
            if j >= len(parts):
                continue
            v_str = parts[j].strip().replace(",", ".")
            if not v_str or v_str in ("N/A", "-"):
                continue
            try:
                v = float(v_str) / amount
            except (ValueError, TypeError):
                continue
            if v == v:  # NaN guard
                rows.append((f"CNB_FX:{ccy}_CZK", obs_date, v))
    return rows


def _fetch_year_api(session, year, tries=API_TRIES):
    """The parsed JSON body of the API's daily-year answer for `year`. Raises ApiFallbackFailed."""
    for a in range(tries):
        try:
            r = session.get(API_YEAR, params={"year": int(year)}, headers=UA,
                            timeout=(CONNECT_TIMEOUT_S, API_READ_TIMEOUT_S), stream=True)
        except (requests.Timeout, requests.ConnectionError) as e:
            if a == tries - 1:
                raise ApiFallbackFailed("no answer", str(e)[:200])
            time.sleep(1); continue
        try:
            if r.status_code == 200:
                try:
                    _read_body(r)
                except _BodyReadFailed:
                    if a == tries - 1:
                        raise ApiFallbackFailed("body read failed")
                    time.sleep(1); continue
                try:
                    return r.json()
                except ValueError:
                    raise ApiFallbackFailed("body is not JSON")
            if r.status_code in (429, 500, 502, 503, 504) and a < tries - 1:
                time.sleep(1); continue
            raise ApiFallbackFailed(f"HTTP {r.status_code}")
        finally:
            r.close()
    raise ApiFallbackFailed("no answer")


def _parse_year_api(payload, year) -> list[tuple[str, dt.date, float]]:
    """Rows of one daily-year answer, in year.txt's terms. STRICT: a body without a `rates` list, or
    ONE row that is not {currencyCode: 3 capitals, amount: integer > 0, validFor: a date of `year`,
    rate: number > 0}, fails the whole year. A parser that drops what it does not understand would
    turn a changed API into quiet missing rows (R419)."""
    if not isinstance(payload, dict) or not isinstance(payload.get("rates"), list):
        raise ApiFallbackFailed("no rates list")
    rows: list[tuple[str, dt.date, float]] = []
    seen = set()
    for rec in payload["rates"]:
        try:
            ccy, amount, rate = rec["currencyCode"], rec["amount"], rec["rate"]
            obs_date = dt.date.fromisoformat(rec["validFor"])
        except (KeyError, TypeError, ValueError):
            raise ApiFallbackFailed("malformed row")
        if (not isinstance(ccy, str) or not _CCY.match(ccy)
                or isinstance(amount, bool) or not isinstance(amount, int) or amount <= 0
                or isinstance(rate, bool) or not isinstance(rate, (int, float))
                or not rate > 0 or rate != rate or rate == float("inf")):
            raise ApiFallbackFailed("malformed row")
        if obs_date.year != int(year):
            raise ApiFallbackFailed("row of another year")
        key = f"CNB_FX:{ccy}_CZK"
        if (key, obs_date) in seen:
            raise ApiFallbackFailed("duplicate row")
        seen.add((key, obs_date))
        rows.append((key, obs_date, float(rate) / amount))
    return rows


def _canary_ok(api_rows, stored_at_last: dict, last: dt.date) -> bool:
    """Every stored row of the stored max obs_date is in the API rows with an EQUAL value."""
    at_last = {k: v for k, d, v in api_rows if d == last}
    if not stored_at_last or not at_last:
        return False
    return all(k in at_last and at_last[k] == v for k, v in stored_at_last.items())


def _unit_last(path) -> dt.date | None:
    if not blob.exists(path):
        return None
    t = blob.read_table(path)
    if t.num_rows == 0 or "obs_date" not in t.column_names:
        return None
    import pyarrow.compute as pc
    d = pc.max(t.column("obs_date")).as_py()
    return d if isinstance(d, dt.date) else None


def _stored_view(path, last: dt.date):
    """({series_key: value} of the stored rows dated `last`, the set of every stored series_key).
    Read only when the fallback is needed."""
    t = blob.read_table(path)
    import pyarrow.compute as pc
    keys = set(pc.unique(t.column("series_key")).to_pylist())
    at = t.filter(pc.equal(t.column("obs_date"), pa.scalar(last, pa.date32())))
    return dict(zip(at.column("series_key").to_pylist(), at.column("value").to_pylist())), keys


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, FILE)

    last = _unit_last(path)
    today = dt.date.today()
    if last is not None:
        # anchor at the revision-lookback window so a January frontier still
        # re-pulls the prior year's file (provider back-postings, edge-case fix)
        anchor = revision_since(last, unit)
        years = range(anchor.year, today.year + 1)
    else:
        try:
            start_year = dt.date.fromisoformat(str(since)[:10]).year if since else EARLIEST_YEAR
        except ValueError:
            start_year = EARLIEST_YEAR
        years = range(start_year, today.year + 1)

    tally = Tally()
    keys, dates, vals = [], [], []
    session = requests.Session()
    www_down = False          # one year already failed at connection level in this run
    api_cache: dict = {}      # year -> parsed API rows
    fb = {"years": [], "rows": 0, "canary": None, "stored": None, "new_keys": set()}

    def api_rows_for(y):
        if y not in api_cache:
            api_cache[y] = _parse_year_api(_fetch_year_api(session, y), y)
        return api_cache[y]

    def fallback_rows(year):
        """API rows of `year` dated after the stored max. Raises ApiFallbackFailed."""
        if last is None:
            raise ApiFallbackFailed("no stored rows to check against")
        if fb["stored"] is None:
            fb["stored"] = _stored_view(path, last)
        stored_at_last, _all_keys = fb["stored"]
        if fb["canary"] is None:
            # the overlap canary, once per run, on the API's year of the stored max obs_date
            fb["canary"] = _canary_ok(api_rows_for(last.year), stored_at_last, last)
        if not fb["canary"]:
            raise ApiFallbackFailed("overlap check failed")
        rows = api_rows_for(year)
        if not rows and year <= last.year:
            raise ApiFallbackFailed("zero rows")
        return [(k, d, v) for k, d, v in rows if d > last]

    for year in years:
        try:
            text = _fetch_year(session, year, tries=1 if www_down else WWW_TRIES)
        except WwwNoAnswer:
            www_down = True
            try:
                rows = fallback_rows(year)
            except ApiFallbackFailed as e:
                tally.transient_unit(f"{year}: www.cnb.cz did not answer and the api.cnb.cz fallback "
                                     f"failed - {e.reason}")
                time.sleep(0.5)
                continue
            fb["years"].append(year)
            fb["rows"] += len(rows)
            fb["new_keys"] |= {k for k, _, _ in rows} - fb["stored"][1]
            for k, d, v in rows:
                keys.append(k); dates.append(d); vals.append(v)
            if rows:
                tally.added_unit(len(rows))
            else:
                tally.empty_unit()
            time.sleep(0.3)
            continue
        except TransientError as e:
            tally.transient_unit(f"{year}: {str(e)[:120].replace(',', ' ').replace('[', '(').replace(']', ')')}")
            time.sleep(0.5)
            continue
        rows = _parse_year(text)
        if not rows:
            # A past year with a real body but zero parseable rows = the format
            # broke (structural); an empty current-year early January is possible
            # but CNB publishes from Jan 2, so treat current-year-empty as empty.
            if year < today.year and len((text or "").strip()) > 200:
                tally.structural_unit(f"{year}")
            else:
                # the current year in its first days has no row; a year of which we hold rows has some
                tally.missing_unit(SOURCE, str(year), "a file without a rate", held=last is not None and year <= last.year)
            time.sleep(0.3)
            continue
        added = 0
        for k, d, v in rows:
            if last is not None and d < anchor:
                continue                       # only the lookback window + tail
            keys.append(k); dates.append(d); vals.append(v)
            added += 1
        genuinely_new = any(d > last for _, d, _ in rows) if last is not None else added > 0
        if genuinely_new:
            tally.added_unit(added)
        else:
            tally.empty_unit()
        time.sleep(0.3)

    last_db = last.isoformat() if last else None
    if not keys:
        return _announce(finalize(tally, blob.row_count(path), last_db, source=SOURCE), fb)

    new_table = pa.table({
        "series_key": pa.array(keys, pa.string()),
        "obs_date": pa.array(dates, pa.date32()),
        "value": pa.array(vals, pa.float64()),
    })
    n, maxd = merge.merge_and_write(path, new_table, mode="merge", dedup_keys=DEDUP)

    cur: dict[str, str] = {}
    for k, d in zip(keys, dates):
        iso = d.isoformat()
        if k not in cur or iso > cur[k]:
            cur[k] = iso
    return _announce(finalize(tally, n, maxd or last_db, source=SOURCE, series_cursors=cur), fb)


def _announce(res: Result, fb: dict) -> Result:
    """Name the fallback in the result message of every run that USED it (R419, R344)."""
    if not fb["years"]:
        return res
    note = (f"{FALLBACK_SENTENCE} - year {' '.join(str(y) for y in fb['years'])} - "
            f"{fb['rows']} row(s) after the stored max taken from the API")
    if fb["new_keys"]:
        names = " ".join(sorted(fb["new_keys"])[:10])
        note += f" - {len(fb['new_keys'])} series new to the store - {names}"
    res.error = f"{res.error}; {note}" if res.error else note
    return res
