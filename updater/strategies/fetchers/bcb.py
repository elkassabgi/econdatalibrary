"""S2 fetcher - Banco Central do Brasil (BCB), SGS time-series system. No key.

One file, clean_full/bcb/bcb.parquet (series_key "label:sid", obs_date, value).
Address: https://api.bcb.gov.br/dados/serie/bcdata.sgs.{sid}/dados?formato=json, dates DD/MM/YYYY. A daily series answers 406
without dates and gives at most 10 years in one request.

EVERY PASS READS EVERY SERIES WHOLE (since 2026-12-24). Before, a pass asked only from the last stored day, so a revision of an
older day never came: of 104,118 stored values, 2,057 were not the bank's values any more, 655 of them by more than 1 %. The daily
series also began in 1994, although the bank has six of them from 1984 to 1991 on. All series whole are about 150 requests.

Rules:
  - NO ROW EVER LEAVES. A stored day that the bank does not give now stays. An answer that lacks more than 5 % of the stored days
    is not used, and the series is named. The same when the newest stored day is not in the answer: else a series whose last
    years the bank does not send would read "nothing changed".
  - A 400, a 404 or an error page for a series of which we hold rows is an ERROR with its name (Tally.missing_unit), never "no data".
  - Result.changed_keys names the series whose numbers changed, so only their CSVs are made again. The names also stand in
    _changed.json until the pass has ended: a pass that is stopped after the write does not lose them.
  - The pass has a time limit. What is left is "deferred", and the next pass asks only that (RotationCycle).
"""
from __future__ import annotations
import datetime as dt
import json
import os
import time

import pyarrow as pa
import requests

from ... import config, blob, merge
from ...errors import DefinitiveError, TransientError
from ..base import Result
from ._common import (Deadline, RotationCycle, Tally, finalize, load_rotation,
                      rotate_after, save_rotation)

UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
BASE = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{sid}/dados"
DEDUP = ("series_key", "obs_date")
SOURCE = "bcb"
RATE = 0.3
WINDOW = dt.timedelta(days=9 * 365)       # a daily series gives at most 10 years in one request
HISTORY_START = dt.date(1980, 1, 1)      # the first day of the oldest daily series is 1984-11-28 (looked back to 1966 on 2026-12-24)
LACKS = 0.05
CHANGED = "_changed.json"
# The bank answers with an error page for these seven numbers (2026-12-24) and we hold no row of them. The page takes 30 seconds,
# so each pass asks only one of them: a number that comes back is seen within a week of daily passes.
REFUSED = (3699, 13008, 20619, 22562, 27792, 27793, 31916)

# ── Curated SGS series catalog — copied from jobs/ingest_bcb.py (series_id, label, desc).
# Reused verbatim so the fetcher writes the SAME series_key "label:sid" the ingester did.
SERIES = [
    (1,      "USDBRL_sell",   "USD/BRL commercial selling rate (daily)"),
    (10813,  "USDBRL_buy",    "USD/BRL commercial buying rate (daily)"),
    (21619,  "EURBRL_sell",   "EUR/BRL selling rate"),
    (21620,  "EURBRL_buy",    "EUR/BRL buying rate"),
    (3697,   "GBPBRL",        "GBP/BRL rate"),
    (3688,   "JPYBRL",        "JPY/BRL rate"),
    (3696,   "CHFBRL",        "CHF/BRL rate"),
    (3700,   "CADBRL",        "CAD/BRL rate"),
    (3692,   "CNYBRL",        "CNY/BRL rate"),
    (3699,   "ARSBRL",        "ARS/BRL rate"),
    (3694,   "MXNBRL",        "MXN/BRL rate"),
    (10792,  "REER",          "Real effective exchange rate (broad basket)"),
    (11,     "SELIC_overnight","SELIC overnight interbank rate (daily %)"),
    (12,     "CDI",           "CDI interbank deposit rate (daily %)"),
    (25,     "SELIC_target",  "SELIC target rate (%)"),
    (226,    "TR",            "Referential interest rate (TR, monthly)"),
    (253,    "TJLP",          "Long-term interest rate (TJLP, monthly)"),
    (7812,   "TLP",           "Long-term rate TLP"),
    (1,      "USDBRL",        "BRL/USD PTAX (daily)"),
    (7326,   "swap_pre_DI360","360-day pre-DI swap rate"),
    (7327,   "swap_pre_DI720","720-day pre-DI swap rate"),
    (7333,   "NTNB_5Y",       "NTNB real yield 5Y"),
    (7341,   "NTNB_10Y",      "NTNB real yield 10Y"),
    (7344,   "NTNB_20Y",      "NTNB real yield 20Y"),
    (7347,   "NTNF_5Y",       "NTNF nominal yield 5Y"),
    (13522,  "IPCA",          "IPCA consumer price index (monthly % change)"),
    (433,    "IPCA_12m",      "IPCA accumulated 12 months (%)"),
    (189,    "IGPM",          "IGP-M general price index (monthly %)"),
    (190,    "IGPDI",         "IGP-DI general price index (monthly %)"),
    (191,    "IPA",           "IPA wholesale price index (monthly %)"),
    (188,    "IPC_FIPE",      "IPC-FIPE consumer price index"),
    (188,    "INPC",          "INPC national consumer price index"),
    (10764,  "IPCA_admin",    "IPCA administered prices"),
    (10765,  "IPCA_free",     "IPCA free market prices"),
    (4447,   "IPCA_food",     "IPCA food and beverages"),
    (4448,   "IPCA_housing",  "IPCA housing"),
    (4449,   "IPCA_transport","IPCA transport"),
    (4451,   "IPCA_health",   "IPCA health"),
    (7478,   "PPI_industry",  "Producer price index - industry"),
    (1823,   "M0",            "Monetary base M0 (BRL millions)"),
    (27790,  "M1",            "Money supply M1 (BRL millions)"),
    (27791,  "M2",            "Money supply M2 (BRL millions)"),
    (27792,  "M3",            "Money supply M3 (BRL millions)"),
    (27793,  "M4",            "Money supply M4 (BRL millions)"),
    (20539,  "credit_total",  "Total credit outstanding (BRL millions)"),
    (20541,  "credit_household","Household credit (BRL millions)"),
    (20542,  "credit_corporate","Corporate credit (BRL millions)"),
    (21082,  "default_total", "Credit default rate - total (%)"),
    (21083,  "default_household","Credit default rate - households (%)"),
    (21084,  "default_corporate","Credit default rate - corporates (%)"),
    (20619,  "avg_rate_total","Average credit interest rate - total (%)"),
    (20620,  "avg_rate_hh",   "Average credit interest rate - households (%)"),
    (20621,  "avg_rate_corp", "Average credit interest rate - corporates (%)"),
    (22706,  "trade_balance", "Trade balance (USD millions, monthly)"),
    (22707,  "exports",       "Exports FOB (USD millions, monthly)"),
    (22708,  "imports",       "Imports FOB (USD millions, monthly)"),
    (22562,  "current_account","Current account balance (USD millions, monthly)"),
    (3546,   "FDI",           "Foreign direct investment inflows (USD millions)"),
    (13008,  "FX_reserves",   "Foreign exchange reserves (USD millions)"),
    (7456,   "FX_reserves_liq","Liquid foreign exchange reserves (USD millions)"),
    (22099,  "GDP_quarterly", "GDP at current prices - quarterly (BRL millions)"),
    (22100,  "GDP_real",      "GDP at constant prices - quarterly (BRL millions)"),
    (7326,   "GDP_real_growth","Real GDP growth QoQ SA (%)"),
    (4380,   "GDP_deflator",  "Implicit GDP deflator"),
    (4513,   "primary_balance","Central govt primary balance (BRL millions)"),
    (4514,   "nominal_balance","Central govt nominal balance (BRL millions)"),
    (13762,  "NFSP_nominal",  "Public sector borrowing requirement - nominal (% GDP)"),
    (4537,   "net_debt_GDP",  "Net public debt (% GDP)"),
    (13762,  "gross_debt_GDP","Gross public debt (% GDP)"),
    (4472,   "revenue",       "Government revenue - federal (BRL millions)"),
    (4473,   "expenditure",   "Government expenditure - federal (BRL millions)"),
    (24369,  "unemployment",  "Unemployment rate - PNAD Contínua (%)"),
    (28763,  "employment",    "Number of employed persons (thousands)"),
    (25239,  "CAGED_net",     "Formal employment net creation - CAGED"),
    (17623,  "avg_real_wage", "Average real wage (BRL)"),
    (7440,   "IBOVESPA",      "Ibovespa stock index (points)"),
    (11753,  "B3_market_cap", "B3 market capitalization (BRL billions)"),
    (11754,  "B3_volume",     "B3 trading volume (BRL millions)"),
    (4189,   "CDS_5Y",        "Brazil 5Y CDS spread (bps)"),
    (1401,   "industrial_prod","Industrial production index"),
    (21864,  "services_vol",  "Services volume index"),
    (1475,   "retail_vol",    "Retail trade volume index"),
    (7376,   "PMI_mfg",       "PMI manufacturing (Markit)"),
    (7377,   "PMI_services",  "PMI services (Markit)"),
    (7378,   "PMI_composite", "PMI composite (Markit)"),
    (7470,   "oil_production","Oil production (thousands barrels/day)"),
    (10837,  "electricity_consumption","Electricity consumption (GWh)"),
    (31916,  "agri_production","Agricultural production value"),
    (7396,   "soy_price",     "Soybean price (USD/bushel)"),
    (7397,   "corn_price",    "Corn price (USD/bushel)"),
    (7420,   "coffee_price",  "Coffee price (USD/60kg bag)"),
    (7421,   "sugar_price",   "Sugar price (USD/lb)"),
    (7431,   "cotton_price",  "Cotton price (USD/lb)"),
    (24369,  "population",    "Population estimate (thousands)"),
]

# Deduplicate by series_id (preserve first label) — matches the ingester exactly.
_seen: set[int] = set()
_dedup_series = []
for _sid, _label, _desc in SERIES:
    if _sid not in _seen:
        _seen.add(_sid)
        _dedup_series.append((_sid, _label, _desc))
SERIES = _dedup_series

def _parse_bcb_date(s: str) -> dt.date | None:
    """Parse BCB date formats: DD/MM/YYYY, MM/YYYY, YYYY."""
    s = (s or "").strip()
    try:
        if len(s) == 10 and s[2] == "/":
            return dt.date(int(s[6:10]), int(s[3:5]), int(s[0:2]))
        if len(s) == 7 and s[2] == "/":
            return dt.date(int(s[3:7]), int(s[0:2]), 1)
        if len(s) == 4 and s.isdigit():
            return dt.date(int(s), 12, 31)
    except (ValueError, TypeError):
        pass
    return None


def _get(sid: int, sess: requests.Session, di: dt.date | None = None, df: dt.date | None = None,
         tries: int = 5, html_tries: int = 3) -> tuple[list | None, str]:
    """(the rows, "") or (None, what the bank answered: "HTTP 404", "HTTP 406" = needs dates, an error page).

    SGS gives its page "Requisicao invalida / Bad request" with status 200 for a number that does not exist AND under load, so
    it is asked again a few times first. On 2026-12-24 its cache gave an empty 304 for one series for minutes, to a request that
    names no known copy; the same question with other dates got the series. Raises TransientError when the bank cannot be reached
    or answers something else: one series is then named, and the others go on."""
    params = {"formato": "json"}

    def dates(a, b):
        params.update(dataInicial=a.strftime("%d/%m/%Y"), dataFinal=b.strftime("%d/%m/%Y"))
    if di:
        dates(di, df)
    why = "no response"
    for a in range(tries):
        if a:
            time.sleep(min(2 ** a, 30))
        try:
            r = sess.get(BASE.format(sid=sid), params=params, headers=UA, timeout=120)
        except (requests.Timeout, requests.ConnectionError) as e:
            why = type(e).__name__
            continue
        if r.status_code == 200:
            try:
                got = r.json()
            except ValueError:
                got = None
            if isinstance(got, list):
                return got, ""
            why = "200 without a list"
            low = r.text.lstrip().lower()
            if a >= html_tries - 1 and (low.startswith("<") or "requisi" in low or "bad request" in low):
                return None, "an error page with status 200"
        elif r.status_code in (400, 404, 406):
            return None, f"HTTP {r.status_code}"
        elif r.status_code in (304, 429, 500, 502, 503, 504):
            why = f"HTTP {r.status_code}"
            if r.status_code == 304:                   # another question with the same answer: all years, or the window a day longer
                di, df = (di - dt.timedelta(days=1), df) if di else (dt.date(1900, 1, 1), dt.date.today() + dt.timedelta(days=3650))
                dates(di, df)
        else:
            raise TransientError(f"BCB sid={sid}: HTTP {r.status_code}")
    raise TransientError(f"BCB sid={sid}: {why} after {tries} attempts")


def _values(rows: list) -> dict[dt.date, float]:
    out = {}
    for x in rows:
        d, v = _parse_bcb_date(x.get("data", "")), x.get("valor")
        try:
            v = float(str(v).replace(",", "."))
        except ValueError:
            continue
        if d is not None and v == v:
            out[d] = v
    return out


def _whole(sid: int, first: dt.date | None, today: dt.date, sess: requests.Session) -> tuple[dict, str]:
    """({date: value} of the whole series, ""), or ({}, what the bank answered). `first` = our oldest day, None if we hold no row:
    then an error page is believed at once."""
    rows, why = _get(sid, sess, html_tries=3 if first else 1)
    if rows is not None:
        return _values(rows), ""
    if why != "HTTP 406":
        return {}, why
    out, end, start = {}, today, min(HISTORY_START, first or HISTORY_START)
    while end >= start:                        # back from today, so that the newest years are always in one whole window
        cur = max(end - WINDOW, start)
        time.sleep(RATE)
        rows, w = _get(sid, sess, cur, end)
        if rows is not None:
            out.update(_values(rows))
        elif w != "HTTP 404":                  # 404: no value in these years, such as those before the first day
            return {}, f"{w} for {cur}..{end}"
        end = cur - dt.timedelta(days=1)
    return out, "" if out else "HTTP 404"


def _changed_before(path: str) -> dict:
    b = blob.read_bytes(path)
    if b is None:
        return {}
    try:
        got = json.loads(b)
    except ValueError as e:
        raise DefinitiveError(f"bcb: {CHANGED} cannot be read ({e}); nothing was written") from None
    if not isinstance(got, dict):
        raise DefinitiveError(f"bcb: {CHANGED} is not a list of names; nothing was written")
    return got


def update(unit, since) -> Result:
    out_dir = config.source_dir("bcb")
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, "bcb.parquet")
    old: dict[str, dict[dt.date, float]] = {}
    before = 0
    if blob.exists(path):
        t = blob.read_table(path, columns=["series_key", "obs_date", "value"])
        before = t.num_rows
        for k, d, v in zip(t["series_key"].to_pylist(), t["obs_date"].to_pylist(), t["value"].to_pylist()):
            old.setdefault(k, {})[d] = v

    today = dt.date.today()
    sess = requests.Session()
    tally = Tally()
    # a frozen series cannot hide behind the last date of the source: every series reports its own
    cursors = {k: max(v) for k, v in old.items()}
    names = os.path.join(out_dir, CHANGED)
    changed: dict[str, str] = _changed_before(names)      # of a pass that was stopped; {} after a finished one
    left = bool(changed)
    keys: list[str] = []
    dates: list[dt.date] = []
    vals: list[float] = []
    rows_new = 0

    # One write after the loop, so the limit is well below the 45 minutes after which the orchestrator stops a source (R243).
    # The bookmark is "label:sid": sids are ints and would never match it, and "label:sid" is the identity in the store.
    dl = Deadline(minutes=float(os.environ.get("BCB_BUDGET_MIN", "30")))
    due = [t for t in SERIES if t[0] not in REFUSED or f"{t[1]}:{t[0]}" in old
           or REFUSED.index(t[0]) == today.toordinal() % len(REFUSED)]
    # no sweep_days: in a daily source a lost series must not hold the others back for days
    cycle = RotationCycle(out_dir, [f"{t[1]}:{t[0]}" for t in due])
    order = [t for t in rotate_after(due, load_rotation(out_dir), key=lambda t: f"{t[1]}:{t[0]}")
             if not cycle.done(f"{t[1]}:{t[0]}")]
    stopped = False
    last_key = ""
    for n, (sid, label, _desc) in enumerate(order):
        if dl.spent():
            stopped = True
            print(f"[{SOURCE}] {dl.elapsed_min():.0f} minutes spent: {n} of {len(order)} series read; a later pass goes on "
                  f"after {last_key!r}", flush=True)
            break
        last_key = key = f"{label}:{sid}"
        cycle.step(key, tally)
        have = old.get(key, {})
        time.sleep(RATE)
        try:
            got, why = _whole(sid, min(have, default=None), today, sess)
        except TransientError as e:
            if sid in REFUSED and not have:              # a failure here would leave only the next such number for the next pass
                tally.empty_unit(f"{key}: {e}, nothing stored")
            else:
                tally.transient_unit(f"{key}: {e}")
            continue
        if not got:
            tally.missing_unit(SOURCE, key, why or "no value in the answer", bool(have))
            continue
        lost = [d for d in have if d not in got]
        if len(lost) > LACKS * len(have):
            tally.transient_unit(f"{key}: the answer lacks {len(lost):,} of {len(have):,} stored days - not used")
            continue
        if have and max(have) not in got:
            tally.transient_unit(f"{key}: our newest day {max(have)} is not in the answer - not used")
            continue
        if lost:
            print(f"[{SOURCE}] {key}: {len(lost)} stored day(s) that the bank does not give now stay", flush=True)
        diff = sorted(d for d, v in got.items() if have.get(d) != v)
        if not diff:
            tally.empty_unit(f"{key}: nothing changed")
            continue
        add = sum(d not in have for d in diff)
        rows_new += add
        keys += [key] * len(diff)
        dates += diff
        vals += [got[d] for d in diff]
        changed[key] = diff[-1].isoformat()
        cursors[key] = max(cursors.get(key, diff[-1]), max(got))
        if add:
            tally.added_unit(add, key)
        else:
            tally.revised_unit(key)
    cycle.step(None, tally)
    if stopped:
        cycle.defer_unvisited(tally, skip_failed=True)
    if last_key:
        save_rotation(out_dir, last_key)

    total = before
    if vals:
        print(f"[{SOURCE}] {len(changed)} of {len(order)} series changed: {rows_new:,} new rows, {len(vals) - rows_new:,} other values",
              flush=True)
        new = pa.table({"series_key": pa.array(keys, pa.string()), "obs_date": pa.array(dates, pa.date32()),
                        "value": pa.array(vals, pa.float64())})
        # every stored row and every new one must be there after the merge, or nothing is written
        ratio = (before + rows_new - 0.5) / before if before else 0.97
        blob.write_bytes_atomic(names, json.dumps(changed, sort_keys=True).encode())
        left = True
        total, _last = merge.merge_and_write(path, new, mode="merge", dedup_keys=DEDUP, min_ratio=ratio)
    last = max(cursors.values()).isoformat() if cursors else (since or None)
    # every series read and nothing new is a quiet pass, never "all sub-units empty"; a lost series is counted as missing
    res = finalize(tally, total, last, source=SOURCE, series_cursors={k: v.isoformat() for k, v in cursors.items()},
                   empty_window_floor=cycle.floor(tally, default=len(SERIES) if not tally.missing else 10))
    cycle.settle(tally)                                  # after the merge: a visited series is a stored one
    res.changed_keys = changed
    if changed and res.status == "no_change":            # only the names of the stopped pass: their CSVs are still to be made
        res.status = "ok"
    if left:
        blob.write_bytes_atomic(names, b"{}")
    return res
