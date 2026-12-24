#!/usr/bin/env python3
"""GUS Poland — DBW (Dziedzinowe Bazy Wiedzy) API, full crawl.

License: Open data (GUS public data policy, CC BY 4.0)
Source: https://api-dbw.stat.gov.pl/ (replaces the dead sdmx.stat.gov.pl)
No API key required; optional registered key via env GUS_DBW_CLIENT_ID
(sent as X-ClientId header).

Endpoints (api/1.2.0):
  * /area/area-area?lang=en                       → flat tree of subject areas
  * /area/area-variable?id-obszaru={a}&lang=en    → variables of an area
  * /variable/variable-meta?id-zmiennej={v}&lang=en → sections (przekroje) with
        frequency (id-czestotliwosc) and year range (szereg-czasowy)
  * /dictionaries/periods-dictionary?lang=en      → id-okres → symbol (M01..M12,
        K1..K4, P1/P2, R...; id-okres=282 = annual)
  * /variable/variable-data-section?id-zmienna=&id-przekroj=&id-rok=&id-okres=
        &ile-na-stronie=5000&numer-strony=&lang=en → observations ("wartosc")

RATE LIMITS (anonymous): 5 req/s, 100 req/15min, 1000 req/12h, 10000 req/7days.
  → 45 s minimum between requests (anonymous), 9 s with X-ClientId
    (registered tier: 10/s, 500/15min, 5000/12h, 50000/7d).
  This source takes WEEKS at anonymous rates — it is a long-haul crawler built
  around aggressive checkpointing: a JSON checkpoint of completed
  variable×section pairs, metadata cached on disk so restarts spend no budget,
  and one parquet part file per completed variable×section. When every
  variable of an area is done, parts merge into area_{id}.parquet.

series_key: GUSDBW:{var_id}:{section_id}:{id-pozycja-* values}[:m{measure}]
obs_date:   annual → Dec 31; quarter → quarter start; month/half/week → start.

Run: python jobs/ingest_gus_dbw.py
"""
from __future__ import annotations
import datetime as dt, glob, json, os, re, shutil, sys, time, types

# The guard launches this as `python jobs/ingest_gus_dbw.py` from the repo root, so sys.path[0]
# is jobs/ and the repo root is NOT importable — `from jobs import ...` raises
# ModuleNotFoundError before main() is ever reached. Put the root on the path first, so the
# same import works whether this is run as a script or imported by the tests.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jobs import gus_dbw_refresh as R                                        # noqa: E402
from updater.strategies.fetchers._common import parse_retry_after_s          # noqa: E402
import pyarrow as pa, pyarrow.parquet as pq                                  # noqa: E402
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # derived, never hardcoded
OUT   = os.path.join(ROOT, "data", "clean_full", "gus_dbw")
CACHE = os.path.join(OUT, "_cache")
PARTS = os.path.join(OUT, "parts")
CKPT  = os.path.join(OUT, "_checkpoint.json")
BASE  = "https://api-dbw.stat.gov.pl/api/1.2.0"

CLIENT_ID = os.environ.get("GUS_DBW_CLIENT_ID", "").strip()
# Pacing is bound by the MOST restrictive published window, which is the 7-day cap:
#   registered 50000/7d -> 604800/50000 = 12.10 s/request (NOT the old 9 s, which
#   exceeded the weekly cap on a sustained crawl and would eventually trip 429s);
#   anonymous  10000/7d -> 604800/10000 = 60.48 s/request.
# (Verified 2026-06-24 against the live OpenAPI spec api-dbw.stat.gov.pl/apidocs.)
# 2026-07-13: GUS (api-dbw@stat.gov.pl) DISABLED the request limits on this
# registered ClientId (email confirmation on file). The old 12.1s pacing existed
# only to stay under the 50000/7d cap, which no longer applies. Ease to a still-
# respectful ~1 req/s (well under the 10 req/s technical tier, honoring the
# "capped, low-impact" commitment made to GUS): ~12x faster, ~13wk backfill -> ~1wk.
# api_get() backs off on a 5xx answer and ends the run at a 429, so this
# self-throttles if the gateway ever pushes back.
SLEEP = 1.0 if CLIENT_ID else 60.5
HEADERS = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
if CLIENT_ID:
    HEADERS["X-ClientId"] = CLIENT_ID

PAGE_SIZE = 5000
THIS_YEAR = dt.date.today().year
# Split connect vs read timeout. The api-dbw gateway intermittently load-sheds new
# TCP connections under concurrent load (confirmed by live probe: ~50% of fresh
# connects hang); a single 300 s value made every dropped SYN cost 5 min × 6 retries
# (~40 min/page). A 15 s CONNECT ceiling fails a dead connect fast, while the 300 s
# READ ceiling still covers deep-pagination pages on very large variables
# (e.g. var 581 ≈ 343k obs/year). Rate-limit overage is HTTP 429, never a timeout.
CONNECT_TIMEOUT = 15
READ_TIMEOUT = 300
PAGE_CAP = 2000            # safety stop per (year, period), in pages of PAGE_SIZE; was 300 — too low
                           # for the largest variables.
# How a page is asked: (rows on the page, tries). Read 2026-12-24: two periods of section 1116 of variable 220 gave no answer
# with 5,000 rows in 100 s and answered with 1,000 rows in 5 s; its year 2025 answered to neither. The rows have the same order
# and the same numbers with each size.
PAGE_TRIES = ((PAGE_SIZE, 1), (1000, 2))
PAGE_PAUSE_S = 30          # before the next try of the same page
SILENT_PAGES = 3           # so many owed pages one after the other, without an answer between them: the run ends
OPEN_YEAR_H = 24           # the pages of a year that is not complete are used again for so long

# Reuse one keep-alive connection across requests. Establishing fewer NEW TCP/TLS
# connections is the main lever against the gateway's connection load-shedding
# (a kept-alive socket idle for ~12 s stays well under the IIS 120 s keep-alive
# timeout). urllib3 auto-retry is left OFF here — api_get() owns retry/backoff so
# 429 (ends the run) and definitive 4xx are handled distinctly.
SESSION = requests.Session()
SESSION.headers.update(HEADERS)
_adapter = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=4, max_retries=0)
SESSION.mount("https://", _adapter)
SESSION.mount("http://", _adapter)


def log(m):
    try:
        print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)
    except UnicodeEncodeError:
        print(f"[{time.strftime('%H:%M:%S')}] {str(m).encode('ascii','replace').decode()}", flush=True)


_last_req = [0.0]


def throttle():
    wait = SLEEP - (time.time() - _last_req[0])
    if wait > 0:
        time.sleep(wait)


class TransientError(Exception):
    """A request kept failing transiently (timeout / 5xx / network, never a
    429) after every retry. Callers MUST NOT treat this as 'no data' or 'done' —
    the query has to be retried on a later run so coverage stays complete. This
    is the guard against silently dropping pages of a large variable."""


class SlowAnswer(TransientError):
    """The publisher took the request and did not answer in time. A smaller page can help."""


class PageOwed(TransientError):
    """A page did not come after all tries of PAGE_TRIES. It is named in R.PAGES_OWED_FILE, its year is not done.
    `years`: from fetch_section(), all years of the section that are owed; its other years are here."""
    years: tuple = ()


class PageWaits(PageOwed):
    """The page is owed and its next try is later. Nothing was asked."""


class CrawlStopped(BaseException):
    """The whole run ends now. Not an Exception, because each area and section catches those and goes on with the next request."""

    def __init__(self, state: str, why: str):
        super().__init__(f"{state}: {why}")
        self.state, self.why = state, why


RATE_LIMITED, NO_ANSWER = "RATE LIMITED (429)", "NO ANSWER"
_silent = [0]                              # owed pages since the last answer


def _parse_retry_after(val) -> int:
    """Retry-After is delta-seconds OR an HTTP-date (RFC 7231). Return seconds >= 0.

    The api-dbw gateway is Microsoft-IIS/ARR, which commonly emits the HTTP-date
    form; parsing it as int() (the old behavior) raised and silently degraded to a
    0 → 30 s floor, defeating a multi-hour backoff. This honors both forms.

    Since the Retry-After sweep this delegates to the shared strict parser
    (`_common.parse_retry_after_s`, R1870). The old int() accepted "+5", "1_000" and "١٢", and a
    5,000-digit header raised inside int() and read as 0; it now saturates. The value is
    only named when a 429 ends the run (api_get). A naive HTTP-date is read as UTC (RFC 9110), not local time."""
    ra = parse_retry_after_s(types.SimpleNamespace(headers={"Retry-After": val}))
    return max(ra, 0) if ra is not None else 0


def api_get(path: str, retries: int = 6):
    """GET BASE+path with the mandatory inter-request gap.

    Returns parsed JSON on HTTP 200, or None for a DEFINITIVE empty response
    (HTTP 400/404/422 — the query legitimately has no data). Raises
    TransientError if the request keeps failing transiently after `retries`
    attempts, so a timeout is never mistaken for 'no more pages'.
    """
    attempt = 0
    a_page = path.startswith("/variable/variable-data-section")
    while attempt < retries:
        throttle()
        try:
            r = SESSION.get(BASE + path, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT))
            _last_req[0] = time.time()
            if r.status_code == 200:
                return r.json()
            if r.status_code in (400, 404, 422):
                log(f"  HTTP {r.status_code}: {path[:120]}")
                return None
            if r.status_code == 429:
                # The publisher says "too many requests". This program does not decide to go on: it ends, and it asks nothing
                # again before a person has looked (main, --go-on).
                ra = _parse_retry_after(r.headers.get("Retry-After"))
                raise CrawlStopped(RATE_LIMITED, f"the publisher answered 429 (Retry-After {ra or 'not given'}) to {path[:120]}")
            if r.status_code == 504 and a_page:
                raise SlowAnswer(f"HTTP 504: {path[:140]}")
            log(f"  HTTP {r.status_code} (try {attempt + 1}/{retries}): {path[:120]}")
        except SlowAnswer:
            raise
        except Exception as e:
            _last_req[0] = time.time()
            if a_page and (isinstance(e, requests.exceptions.ReadTimeout) or "Read timed out" in str(e)):
                raise SlowAnswer(f"no answer in {READ_TIMEOUT} s: {path[:140]}") from e
            log(f"  ERR {e} (try {attempt + 1}/{retries}) on {path[:90]}")
        attempt += 1
        if attempt < retries:
            time.sleep(min(30 * attempt, 120))   # capped exponential-ish backoff
    raise TransientError(f"{retries} failed attempts: {path[:140]}")


# Statistics Poland's lists (areas, the variables of an area, the sections and years of a variable) say what there is to fetch.
# A list older than LIST_DAYS is read again when it is needed. The new one takes its place only when it is whole; the one
# before stays in _cache/_previous.
LIST_DAYS = 30
LISTS_NOT_RENEWED: dict = {}               # name -> why this run still uses an old list; the daily mail gives the number


def _items(j) -> list:
    return (j.get("przekroje") or []) if isinstance(j, dict) else (j if isinstance(j, list) else [])


def list_fault(name: str, new, old) -> str | None:
    """Why `new` may not take the place of the stored list `old`, or None."""
    want = {"areas": "id", "periods": "id-okres"}.get(name, "id-zmienna" if name.startswith("vars_") else "id-przekroj")
    got = _items(new)
    if not got:
        return "empty" if _items(old) else None
    if not all(isinstance(x, dict) and x.get(want) is not None for x in got):
        return f"an entry without {want}"
    if name.startswith("meta_") and str(new.get("id-zmienna")) != name[5:]:
        return "the answer is of another variable"
    if 2 * len(got) < len(_items(old)):
        return f"{len(got)} entries, {len(_items(old))} before"
    return None


def save_list(name: str, j) -> None:
    f = os.path.join(CACHE, f"{name}.json")
    tmp = f + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(j, fh, ensure_ascii=False)
    if os.path.exists(f):
        os.makedirs(os.path.join(CACHE, "_previous"), exist_ok=True)
        shutil.copy2(f, os.path.join(CACHE, "_previous", f"{name}.json"))
    os.replace(tmp, f)


def cached_get(name: str, path: str, read=None):
    """A list of Statistics Poland from the disk, or from Statistics Poland when there is none or it is older than LIST_DAYS (a restart must not ask
    for all of them again). If Statistics Poland does not give a whole new list, the old one is used and LISTS_NOT_RENEWED says so."""
    f = os.path.join(CACHE, f"{name}.json")
    old = None
    try:
        with open(f, encoding="utf-8") as fh:
            old = json.load(fh)
        if time.time() - os.path.getmtime(f) <= LIST_DAYS * 86400:
            return old
    except (OSError, ValueError):
        pass
    try:
        j = read() if read else api_get(path)
    except TransientError as e:
        if old is None:
            raise
        j, why = None, str(e)
    else:
        why = "no answer" if j is None else list_fault(name, j, old)
    if old is not None and why:
        LISTS_NOT_RENEWED[name] = why
        log(f"  list {name}: older than {LIST_DAYS} days and not renewed ({why}); the old one is used")
        return old
    if j is not None:
        save_list(name, j)
        LISTS_NOT_RENEWED.pop(name, None)
    return j


# ---------------------------------------------------------------- checkpoint
def load_ckpt() -> dict:
    if os.path.exists(CKPT):
        try:
            with open(CKPT, encoding="utf-8") as f:
                ck = json.load(f)
            ck.setdefault("done_sections", [])
            ck.setdefault("done_areas", [])
            ck.setdefault("done_year_sections", [])   # year-granular resume within a section
            return ck
        except Exception as e:
            log(f"checkpoint unreadable ({e}); starting fresh")
    return {"done_sections": [], "done_areas": [], "done_year_sections": []}


def save_ckpt(ck: dict):
    tmp = CKPT + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(ck, f)
    os.replace(tmp, CKPT)


# ---------------------------------------------------------------- periods
def fetch_periods() -> list[dict]:
    def read():
        entries, page = [], 0
        while True:
            j = api_get(f"/dictionaries/periods-dictionary?lang=en&ile-na-stronie=100&numer-strony={page}")
            if not isinstance(j, dict):
                raise TransientError(f"periods-dictionary: page {page} is missing")     # half a list is not a list
            data = j.get("data") or []
            entries.extend(data)
            page += 1
            if page >= (j.get("page-count") or 1) or not data:
                return entries
    return cached_get("periods", "", read=read)


def build_period_map(entries: list[dict]) -> dict[int, tuple[str, int]]:
    """id-okres → (kind, n) for plain calendar periods only (M/K/P/R/W symbols).
    Exotic period types (cumulative ranges etc.) are excluded so one series_key
    never mixes two period concepts at the same date."""
    pmap: dict[int, tuple[str, int]] = {}
    for e in entries:
        try:
            pid = int(e.get("id-okres"))
        except (TypeError, ValueError):
            continue
        sym = str(e.get("symbol") or "").strip().upper()
        opis = str(e.get("opis") or "").lower()
        freqname = str(e.get("nazwa-czestotliwosc") or "").lower()
        m = re.fullmatch(r"M(\d{1,2})", sym)
        if m and 1 <= int(m.group(1)) <= 12:
            pmap[pid] = ("M", int(m.group(1)))
            continue
        m = re.fullmatch(r"[QK]([1-4])", sym)   # DBW uses Q1..Q4 (id 270-273)
        if m:
            pmap[pid] = ("Q", int(m.group(1)))
            continue
        m = re.fullmatch(r"P([12])", sym)
        if m:
            pmap[pid] = ("H", int(m.group(1)))
            continue
        m = re.fullmatch(r"W(\d{1,2})", sym)
        if m and 1 <= int(m.group(1)) <= 53:
            pmap[pid] = ("W", int(m.group(1)))
            continue
        if sym == "R" or "year" in freqname or "rok" in opis or "annual" in opis or "year" in opis:
            pmap[pid] = ("A", 0)
    pmap.setdefault(282, ("A", 0))   # documented: id-okres=282 = annual
    return pmap


def period_date(year: int, pid: int, pmap: dict) -> dt.date | None:
    k = pmap.get(pid)
    if not k or not (1900 <= year <= 2100):
        return None
    kind, n = k
    try:
        if kind == "A":
            return dt.date(year, 12, 31)
        if kind == "M":
            return dt.date(year, n, 1)
        if kind == "Q":
            return dt.date(year, (n - 1) * 3 + 1, 1)
        if kind == "H":
            return dt.date(year, 1 if n == 1 else 7, 1)
        if kind == "W":
            return dt.date.fromisocalendar(year, n, 1)
    except ValueError:
        return None
    return None


def candidate_periods(freq_id, entries, pmap) -> list[int]:
    """All plain-calendar periods of the section's frequency. A frequency can
    publish under several period concepts (e.g. annual freq → id 282 'year' OR
    id 328/329 March/October snapshots; quarterly freq → Q1..Q4 OR end-of-quarter
    months) — fetch_section() learns which ones actually carry data."""
    cands = []
    for e in entries:
        try:
            pid = int(e.get("id-okres"))
        except (TypeError, ValueError):
            continue
        if e.get("id-czestotliwosc") == freq_id and pid in pmap and pid not in cands:
            cands.append(pid)
    cands.sort(key=lambda p: (pmap[p][0], pmap[p][1]))
    return cands


# Periods that belong together: the 12 months, the 4 quarters (three ways to name them), the 2 halves of a year.
PERIOD_FAMILIES = (frozenset(range(247, 259)), frozenset(range(270, 274)), frozenset({332, 389, 333, 334, 335}),
                   frozenset(range(341, 345)), frozenset({278, 279}), frozenset({390, 391}))


def with_family(hit: set[int], cands: list[int]) -> set[int]:
    """The periods that gave a row, and the others of their families: a year can begin or end in the middle."""
    return set(hit).union(*(f & set(cands) for f in PERIOD_FAMILIES if f & hit))


def periods_each_year(days: set[int], cands: list[int], pmap: dict) -> int:
    """For the dry run: how many periods fetch_section() asks in each year after the first, when the stored days are `days`."""
    return min((len(f & set(cands)) for f in PERIOD_FAMILIES if days and days <= frequency_days(sorted(f & set(cands)), pmap)),
               default=max(1, len(days)))


def frequency_days(cands: list[int], pmap: dict) -> set[int]:
    """The days (month * 100 + day) that a frequency can give. A week has another day each year: no fixed days, empty set."""
    if any(pmap[p][0] == "W" for p in cands):
        return set()
    return {d.month * 100 + d.day for d in (period_date(2001, p, pmap) for p in cands) if d}


def choose_frequency(listed: dict[int, set[int]], stored: set[int] | None) -> int | None:
    """Which of the frequencies that Statistics Poland lists for one section belongs to its key. `listed`: {frequency: its days} in Statistics Poland's
    order; `stored`: the days of the stored rows.
    The first crawl took the first frequency listed in most cases, so that is the answer whenever it can give the stored days.
    The STORED rows decide when it cannot: section 1144 of variable 220 holds months and section 1193 of variable 592
    half-years, and Statistics Poland lists the years of both first (read 2026-12-24). Then it is the only other one that can.
    A section without a stored row takes the first one listed. None = no single frequency gives the stored days."""
    first = next(iter(listed), None)
    if first is None or not stored or stored <= listed[first]:
        return first
    fits = [f for f, days in listed.items() if stored <= days]
    return fits[0] if len(fits) == 1 else None


# Statistics Poland publishes projections, for example the population to 2060. They are kept as the publisher gives them. A list that
# names a year after this one is wrong, and then the section is read to next year only.
LAST_YEAR = 2150


def year_range(pz: dict) -> tuple[int, int] | None:
    s = str(pz.get("szereg-czasowy") or "")
    m = re.search(r"(\d{4})\s*[-–]\s*(\d{4})", s)
    if m:
        a, b = int(m.group(1)), int(m.group(2))
    else:
        m = re.search(r"(\d{4})", s)
        if not m:
            return None
        a = b = int(m.group(1))
    a, b = max(1900, a), max(a, b)
    if b > LAST_YEAR:
        b = THIS_YEAR + 1
    return (a, b) if a <= b else None


def last_year_told(pz: dict) -> bool:
    """Does the list name a last year that can be right? "2010 - 2060" and "2023" do; "", "2010 - 9999" and "since 2010" do not."""
    m = re.fullmatch(r"\s*(?:\d{4}\s*[-–]\s*)?(\d{4})\s*", str(pz.get("szereg-czasowy") or ""))
    return bool(m) and int(m.group(1)) <= LAST_YEAR


# ---------------------------------------------------------------- data fetch
# Statistics Poland's running totals of the frequency "Half-year": 280 = the first half, 281 = both halves, a whole year. This crawler
# dates both 31 December.
HALF_YEAR_TOTALS = frozenset({280, 281})


class TwoPeriodsOneDate(ValueError):
    """Two different periods of Statistics Poland want the same date in the same key. Which of them the stored series holds cannot be
    told here, so the refresh writes nothing and the area keeps its file."""


def read_page(var: int, sec: int, year: int, pid: int, at: int, size: int, area=None) -> tuple:
    """(the answer, the page size it was asked with) for the rows after row `at`. After a time-out the page is asked again
    smaller; after the last try of PAGE_TRIES it is written down as owed and PageOwed ends the year. SILENT_PAGES owed pages
    one after the other end the run."""
    name = R.page_name(var, sec, year, pid)
    wait = R.page_waits(OUT, name)
    if wait:
        raise PageWaits(f"{name} row {at + 1}: owed, next try after {wait}")
    asked, why = [], None
    for rows, tries in PAGE_TRIES:
        if rows > size:
            continue
        for _ in range(tries):
            if asked:
                time.sleep(PAGE_PAUSE_S)
            asked.append(rows)
            try:
                j = api_get(f"/variable/variable-data-section?id-zmienna={var}&id-przekroj={sec}"
                            f"&id-rok={year}&id-okres={pid}&ile-na-stronie={rows}"
                            f"&numer-strony={at // rows}&lang=en")
                _silent[0] = 0
                return j, rows
            except SlowAnswer as e:
                why = e
                log(f"    {name} row {at + 1}, {rows} rows a page: {e}")
            except TransientError as e:                  # api_get() has tried it several times: a smaller page does not help
                why = e
                break
        if not isinstance(why, SlowAnswer):
            break
    R.note_page_owed(OUT, name, area=area, first_row=at + 1, asked=asked, why=str(why))
    _silent[0] += 1
    log(f"    OWED: {name} from row {at + 1} (asked with {asked} rows a page): {why}")
    if _silent[0] >= SILENT_PAGES:
        raise CrawlStopped(NO_ANSWER, f"{_silent[0]} pages one after the other did not come, the last one is {name}")
    raise PageOwed(f"{name} from row {at + 1}: {why}")


class OpenYear:
    """The pages of one year that are here, while the year is not complete: one line for each page, written before the next page
    is asked. A run that ends in the middle goes on after the last whole line. `owner` is the sweep: the lines of another
    sweep, or older than OPEN_YEAR_H, are not used, because the publisher can have changed the rows between two pages."""

    def __init__(self, folder: str | None, var: int, sec: int, year: int, owner: str):
        self.path = os.path.join(folder, f"{R.OPEN_PREFIX}v{var}_s{sec}_y{year}.jsonl") if folder else None
        self.pages: list = []
        if not self.path or not os.path.exists(self.path):
            self._new(owner)
            return
        good, whole = 0, []
        with open(self.path, "rb") as fh:
            for ln in fh:
                try:
                    if not ln.endswith(b"\n"):
                        break
                    whole.append(json.loads(ln))
                except ValueError:
                    break
                good += len(ln)
        head = whole[0] if whole and isinstance(whole[0], dict) else {}
        if head.get("owner") != owner or not 0 <= time.time() - float(head.get("time") or 0) <= OPEN_YEAR_H * 3600:
            self._new(owner)
            return
        with open(self.path, "r+b") as fh:              # a line that was cut is gone, so the next one stands alone
            fh.truncate(good)
        self.pages = whole[1:]

    def _new(self, owner: str) -> None:
        self.pages = []
        if self.path:
            with open(self.path, "w", encoding="utf-8") as fh:
                fh.write(json.dumps({"owner": owner, "time": time.time()}) + "\n")

    def of(self, pid: int) -> list:
        return [p for p in self.pages if p["okres"] == pid]

    def add(self, **page) -> None:
        if self.path:                       # no fsync: after a power cut the last lines are asked again, a broken line is cut off
            with open(self.path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(page) + "\n")

    def done(self) -> None:
        if self.path and os.path.exists(self.path):
            os.remove(self.path)


def fetch_year(var: int, sec: int, year: int, cands: list[int], pmap: dict,
               out_rows: list, seen: set, stop_two_periods: bool = False,
               keep: OpenYear | None = None, area=None) -> dict[int, int]:
    """`keep`: the pages that an earlier run got of this year, and the place for the new ones. The caller calls keep.done() when
    the year is stored. "page-count" is the number of the LAST page, counted from 0, and "rownumber" goes on over the pages (read
    2026-12-24: 423 rows, 100 on a page: the pages 0 to 4, page-count 4, page 5 = 404)."""
    keep = keep or OpenYear(None, var, sec, year, "")
    per_period: dict[int, int] = {}
    n_new = 0
    for pid in cands:
        period_start = n_new
        mine: set = set()                      # what this period gave: a repeat inside it is a page echo
        at, size, base, last_sig, ended = 0, PAGE_SIZE, None, None, False
        before = keep.of(pid)
        for p in before:
            for key, day, value in p["rows"]:
                tok = (key, dt.date.fromisoformat(day))
                seen.add(tok)
                mine.add(tok)
                out_rows.append((key, tok[1], value))
                n_new += 1
            at, size, base, last_sig, ended = p["at"] + p["n"], p["size"], p["base"], tuple(p["sig"] or ()) or None, p["end"]
        if before:
            log(f"    y={year} okres={pid}: {at} rows are here from an earlier run")
        while not ended:
            j, size = read_page(var, sec, year, pid, at, size, area)
            data = (j.get("data") or []) if isinstance(j, dict) else []
            sig = (data[0].get("rownumber"), len(data)) if data else None
            if data and sig == last_sig:       # guard against 0/1-based page echo
                data = []
            told = (j.get("page-count") or 0) * size if isinstance(j, dict) else 0
            if at and not data:                # after full pages: was that the end?
                told = max(told, max((p.get("told") or 0) for p in before) if before else 0)
            first = data[0].get("rownumber") if data else None
            base = first if at == 0 else base
            if data and isinstance(base, int) and first != base + at:
                keep.done()                    # the rows moved: this year begins again
                raise TransientError(f"var={var} sec={sec} y={year} okres={pid}: the page after row {at} begins with row number {first}")
            page_from = n_new
            for rec in data:
                if not isinstance(rec, dict):
                    continue
                w = rec.get("wartosc")
                if not isinstance(w, (int, float)) or w != w:
                    continue
                try:
                    yr = int(rec.get("id-daty", year))
                except (TypeError, ValueError):
                    yr = year
                try:
                    okr = int(rec.get("id-okres", pid))
                except (TypeError, ValueError):
                    okr = pid
                d = period_date(yr, okr, pmap)
                if d is None:
                    continue
                if stop_two_periods and okr in HALF_YEAR_TOTALS:
                    # not only when both answer: a year that is not over has the first half alone
                    raise TwoPeriodsOneDate(f"var={var} sec={sec} y={year}: period {okr} is a half-year total dated {d}; "
                                            f"the stored series can hold the other one (280 or 281)")
                poz = []
                for kk, vv in rec.items():
                    m = re.fullmatch(r"id-pozycja-(\d+)", kk)
                    if m and vv is not None:
                        poz.append((int(m.group(1)), str(vv)))
                poz.sort()
                parts = ["GUSDBW", str(var), str(sec)] + [p[1] for p in poz]
                mi = rec.get("id-sposob-prezentacji-miara")
                if mi is not None:
                    parts.append(f"m{mi}")
                key = ":".join(parts)
                tok = (key, d)
                if tok in seen:
                    if stop_two_periods and tok not in mine:
                        raise TwoPeriodsOneDate(f"var={var} sec={sec} y={year}: period {okr} and an earlier "
                                                f"period both give {key} on {d}")
                    continue
                seen.add(tok)
                mine.add(tok)
                out_rows.append((key, d, float(w)))
                n_new += 1
            ended = len(data) < size
            if ended and at + len(data) < told:
                keep.done()
                raise TransientError(f"var={var} sec={sec} y={year} okres={pid}: the rows end after {at + len(data)}, "
                                     f"and the publisher counts more than {told}")
            new = out_rows[len(out_rows) - (n_new - page_from):] if n_new > page_from else []
            page = {"okres": pid, "at": at, "n": len(data), "size": size, "base": base, "sig": sig, "told": told, "end": ended,
                    "rows": [[k, d.isoformat(), v] for k, d, v in new]}
            keep.add(**page)
            before.append({"told": told})
            at, last_sig = at + len(data), sig
            if not ended and at > PAGE_CAP * PAGE_SIZE:
                raise TransientError(f"var={var} sec={sec} y={year} okres={pid}: more than {PAGE_CAP} pages; raise PAGE_CAP. "
                                     f"The year is not done")
        per_period[pid] = n_new - period_start
        log(f"    y={year} okres={pid}: {n_new - period_start} obs")
    return per_period


def fetch_section(aid: int, var: int, sec: int, yr: tuple[int, int] | None,
                  cands: list[int], pmap: dict, ck: dict,
                  done_year_sections: set, section_dir: str | None = None,
                  ckpt_key: str | None = "done_year_sections", sweep_id: str | None = None) -> int:
    """Sweep years × candidate periods and WRITE the section's data, returning the
    total rows written this call.

    For a bounded year range we checkpoint at YEAR granularity: each year is
    written to its own part (v{var}_s{sec}_y{year}.parquet) and recorded in
    done_year_sections the moment it is durably stored. So a TransientError on a
    late year of a giant section (e.g. v571 'Live births' ≈ 4.4M rows / ~880
    pages) NEVER discards the years already fetched, and the next run resumes at
    the failing year instead of re-spending the 7-day request cap on megabytes it
    already has. A frequency can map to several period concepts; once any year
    produced data we restrict later years to the periods that have carried data
    (ever_hit) AND the others of their families: when the first year begins in the
    third quarter, the first and the second quarter are still asked for in each later year.

    The unknown-year-range case keeps the original adaptive descent + single
    whole-section part: its 'stop after 4 empty years' heuristic relies on a live
    empty-streak that can't be reconstructed from a year checkpoint, and these
    sections are small/rare, so per-year checkpointing buys little there."""
    # section_dir and ckpt_key are parameterised for the REFRESH pass, which must write its
    # tail parts somewhere the area merge will not mistake for backfill parts, and must
    # checkpoint under its own key. Passing the refresh's year set under the backfill's key
    # would overwrite "done_year_sections" in the shared checkpoint - the backfill and the
    # refresh would then read each other's progress as their own.
    # sweep_id is the REFRESH's sweep identity (gus_dbw_refresh.begin_sweep): every part is stamped
    # with it and every completed year - including one that returned NO rows (the zero-row marker) -
    # is recorded in the area's sweep manifest, so the rebuild merges only this sweep's parts.
    section_dir = section_dir or os.path.join(PARTS, f"area_{aid}")
    os.makedirs(section_dir, exist_ok=True)
    skey = f"v{var}:s{sec}"
    # ever_hit is WITHIN-RUN only (not persisted): a resumed run re-probes the full
    # candidate set on its first fresh year and can re-widen coverage, instead of
    # inheriting and freezing a prior partial run's possibly-too-narrow hit set.
    ever_hit: set[int] = set()

    def plist():
        return sorted(with_family(ever_hit, cands), key=lambda p: (pmap[p][0], pmap[p][1])) if ever_hit else cands

    if yr is not None:
        total = 0
        owed, years = None, []                 # the other years are still read; the section is not done
        for y in range(yr[0], yr[1] + 1):
            ykey = f"{skey}:y{y}"
            if ykey in done_year_sections:
                continue                       # attempted on a prior run — skip
            rows: list[tuple] = []
            seen: set = set()                  # per-year: (key,date) carry the year, so this is complete
            keep = OpenYear(section_dir, var, sec, y, sweep_id or "first crawl")
            try:
                per = fetch_year(var, sec, y, plist(), pmap, rows, seen, stop_two_periods=sweep_id is not None, keep=keep, area=aid)
            except PageOwed as e:
                owed = owed or e
                years.append(y)
                continue
            for pid, n in per.items():
                if n > 0:
                    ever_hit.add(pid)
            fname = R.part_name(var, sec, y)
            if rows:                           # write the part BEFORE checkpointing the year
                write_part(os.path.join(section_dir, fname), rows,
                           metadata=R.sweep_metadata(sweep_id) if sweep_id else None)
                total += len(rows)
            if sweep_id:                       # after the part is durable; rows 0 = zero-row marker
                R.record_sweep_year(section_dir, sweep_id, var, sec, y, len(rows),
                                    fname if rows else None)
            done_year_sections.add(ykey)
            if ckpt_key:
                ck[ckpt_key] = sorted(done_year_sections)
                save_ckpt(ck)
            keep.done()
            if ckpt_key:                       # ask_alone settles after the rebuild: a run that is killed before still owes the year
                R.settle_pages(OUT, prefix=f"{var}:{sec}:{y}:")
        if owed:
            owed.years = tuple(years)
            raise owed
        return total

    # unknown year range — adaptive descent, single whole-section part
    rows = []
    seen = set()
    streak = 0
    for y in range(THIS_YEAR, 1989, -1):
        before = len(rows)
        per = fetch_year(var, sec, y, plist(), pmap, rows, seen, area=aid)
        for pid, n in per.items():
            if n > 0:
                ever_hit.add(pid)
        streak = 0 if (len(rows) - before) > 0 else streak + 1
        if streak >= 4:
            break
    if rows:
        write_part(os.path.join(section_dir, f"v{var}_s{sec}.parquet"), rows)
    return len(rows)


def write_part(path: str, rows: list[tuple], metadata: dict | None = None):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tbl = pa.table({
        "series_key": pa.array([r[0] for r in rows], pa.string()),
        "obs_date":   pa.array([r[1] for r in rows], pa.date32()),
        "value":      pa.array([r[2] for r in rows], pa.float64()),
    })
    if metadata:                     # the refresh's sweep identity, read back from the footer
        tbl = tbl.replace_schema_metadata(metadata)
    # Atomic publish: a crash mid-write must never leave a corrupt part that a
    # saved year-checkpoint would later treat as complete and merge.
    tmp = f"{path}.{os.getpid()}.tmp"
    try:
        pq.write_table(tbl, tmp, compression="zstd")
        R.replace_retrying(tmp, path)            # a reader's open handle on Windows (R1938 r4)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


# ---------------------------------------------------------------- refresh
REFRESH_PARTS = os.path.join(PARTS, "_refresh")

# Wall-clock budget for one refresh pass, checked BETWEEN AREAS. Between units and not
# inside them because that is the only place it can be honoured: SIGALRM is a no-op on
# Windows and a fetch already in flight cannot be interrupted safely (R456). A pass that
# runs out of budget stops cleanly; per-area state is durable, so the next run continues.
REFRESH_BUDGET_H = 6.0

# The row-loss guard's working files (R1936). A refused rebuild's tail parts go to REFUSED_PARTS,
# under parts/ so no upload or listing of the store ever sees them; the guard's DuckDB spill goes to
# _tmp/, which core/upload_r2 excludes as well.
CANDIDATE_SUFFIX = ".cand"
REFUSED_PARTS = os.path.join(OUT, R.REFUSED_SUBDIR)      # one definition: the digest reads it too
GUARD_SPILL = os.path.join(OUT, "_tmp", "guard_spill")


def use_folder(folder: str) -> None:
    """Everything that this program writes goes below `folder`: the store's local folder, or the waiting folder."""
    global OUT, CACHE, PARTS, CKPT, REFRESH_PARTS, REFUSED_PARTS, GUARD_SPILL
    OUT, CACHE, PARTS, CKPT = folder, os.path.join(folder, "_cache"), os.path.join(folder, "parts"), os.path.join(folder, "_checkpoint.json")
    REFRESH_PARTS, REFUSED_PARTS = os.path.join(PARTS, "_refresh"), os.path.join(folder, R.REFUSED_SUBDIR)
    GUARD_SPILL = os.path.join(folder, "_tmp", "guard_spill")


def _remove_quietly(p: str) -> None:
    try:
        if os.path.exists(p):
            os.remove(p)
    except OSError:
        pass


def finish_area(aid, final: str, state: dict, tail_start: int,
                expected_keys: set | None = None, starts: dict | None = None, ends: dict | None = None,
                silent: set | None = None, only: set | None = None, parts_root: str | None = None) -> bool:
    """After a COMPLETE refresh sweep of one area: rebuild a candidate, guard it, replace the final,
    record the owed publish, mark the area refreshed. True only when all of that happened; False
    leaves the area due (the final untouched unless the replace itself succeeded and only the
    owed record failed - then the next run rebuilds and records it). Split out of refresh_pass so
    the post-sweep path can be tested without the network (R1936).

    ONLY THE CURRENT SWEEP'S PARTS ARE MERGED (R1554 class). The area's refresh dir also holds parts
    from earlier, incomplete sweeps and from before sweep identities existed; a year that now returns
    0 rows, a section the metadata dropped, or a year that left the window kept its OLD part there,
    and merging every *.parquet resurrected it. select_tail_parts names the parts the current sweep's
    manifest recorded; everything else is excluded and logged. A manifest that cannot be trusted
    refuses the rebuild and leaves the area due - nothing is moved or deleted for that (no
    quarantine: it moves parts, and its prune removes old refusal folders). `expected_keys` is the
    set of year keys refresh_pass attempted in this sweep; the manifest must record exactly those.
    `starts`: {(var, section): first year} for the sections that were read from a year before tail_start on.
    `silent`: the (var, section, year) without an answer; their old rows stay. `only` (ask_alone): only these section-years
    are replaced, from the parts under `parts_root`; the area does not count as refreshed, and no clearance is used."""
    parts_root = parts_root or REFRESH_PARTS
    try:
        base = R.held(OUT, aid) if R.in_waiting_folder(OUT) else final     # what is read; `final` is what is written
    except (OSError, R.crawl_out.StoreIsNewer) as e:
        log(f"REFRESH area {aid}: ERROR {e}; NOT rebuilt, the area stays due")
        return False
    sel = R.select_tail_parts(aid, parts_root, tail_start, starts=starts)
    if expected_keys is not None and set(sel["keys"]) != set(expected_keys):
        miss = sorted(set(expected_keys) - set(sel["keys"]))
        extra = sorted(set(sel["keys"]) - set(expected_keys))
        sel["problems"].append(f"manifest keys differ from the keys this sweep attempted: "
                               f"{len(miss)} unrecorded (e.g. {miss[:3]}), {len(extra)} unexpected "
                               f"(e.g. {extra[:3]})")
    if sel["problems"]:
        log(f"REFRESH area {aid}: ERROR the sweep's parts cannot be trusted - "
            + "; ".join(sel["problems"][:R.SWEEP_EXCLUDED_EXAMPLES])
            + (f" (+{len(sel['problems']) - R.SWEEP_EXCLUDED_EXAMPLES} more)"
               if len(sel["problems"]) > R.SWEEP_EXCLUDED_EXAMPLES else "")
            + ". NOT rebuilt; the final is untouched and the area stays due")
        try:
            R.note_sweep_refused(REFUSED_PARTS, aid, sel["sweep"], sel["problems"])
        except Exception as e:                   # noqa: BLE001
            log(f"REFRESH area {aid}: the sweep refusal record was NOT written ({type(e).__name__}: {e})")
        return False
    if sel["excluded"]:
        eg = ", ".join(f"{x['file']} ({x['reason']})" for x in sel["excluded"][:R.SWEEP_EXCLUDED_EXAMPLES])
        log(f"REFRESH area {aid}: {len(sel['excluded']):,} part(s) in the refresh dir are NOT from sweep "
            f"{sel['sweep']} and are excluded from the rebuild, e.g. {eg}")
    # WHAT A ZERO-ROW MARKER REMOVES FROM THE FINAL. In steady state the last rebuild cleared the
    # refresh dir, so there is no old part to compare with: the loss is measured on the final itself.
    try:
        zlost = R.zero_marker_loss(base, sel["zero_keys"], spill_dir=GUARD_SPILL)
    except Exception as e:                       # noqa: BLE001 - cannot measure = refuse
        log(f"REFRESH area {aid}: ERROR the zero-row loss could not be measured ({type(e).__name__}: {e}); "
            f"NOT rebuilt, the area stays due")
        try:                                     # visible to refused_still_due / the digest
            R.note_sweep_refused(REFUSED_PARTS, aid, sel["sweep"],
                                 [f"the zero-row loss could not be measured: {type(e).__name__}: {e}"])
        except Exception as e2:                  # noqa: BLE001
            log(f"REFRESH area {aid}: the sweep refusal record was NOT written ({type(e2).__name__}: {e2})")
        return False
    if zlost:
        eg = ", ".join(f"{x['key']} ({x['final_rows']:,} rows)" for x in zlost[:R.SWEEP_EXCLUDED_EXAMPLES])
        log(f"REFRESH area {aid}: {len(zlost):,} section-year(s) returned NO rows in sweep {sel['sweep']} "
            f"while the final holds {sum(x['final_rows'] for x in zlost):,} rows for them - the rebuild "
            f"removes those rows, e.g. {eg}")
    sweep_note = {"sweep": sel["sweep"], "included": len(sel["included"]),
                  "excluded": len(sel["excluded"]),
                  "excluded_eg": sel["excluded"][:R.SWEEP_EXCLUDED_EXAMPLES],
                  "zero_keys": len(sel["zero_keys"]),
                  "superseded_by_zero": len(zlost),
                  "superseded_by_zero_rows": sum(x["final_rows"] for x in zlost),
                  "superseded_by_zero_eg": zlost[:R.SWEEP_EXCLUDED_EXAMPLES],
                  "superseded_parts_on_disk": len(sel["superseded_parts_on_disk"]),
                  "superseded_parts_on_disk_eg": sel["superseded_parts_on_disk"][:R.SWEEP_EXCLUDED_EXAMPLES]}
    parts = sel["included"]
    # The rebuild writes a CANDIDATE beside the final; the final is replaced only after the
    # row-loss guard passes it (R1936). The candidate's name does not end in .parquet, so no
    # store listing, resolver or upload can ever mistake it for an area.
    cand = final + CANDIDATE_SUFFIX
    try:
        res = R.rebuild_with_tail(base, parts, tail_start, out_path=cand, starts=starts, ends=ends, silent=silent, only=only)
    except Exception as e:                       # noqa: BLE001
        _remove_quietly(cand)
        log(f"REFRESH area {aid}: rebuild failed ({e}); the served copy is untouched")
        return False
    try:
        guard = R.row_loss_guard(base, cand, tail_start, spill_dir=GUARD_SPILL,
                                 clearance=None if only else R.guard_clearance(OUT, aid, state=state), starts=starts,
                                 silent=silent, only=only)
    except Exception as e:                       # noqa: BLE001 - cannot measure = refuse
        guard = {"ok": False, "reasons": [f"the guard could not run: {type(e).__name__}: {e}"]}
    if silent:
        sweep_note["no_answer"] = sorted(f"{v}:{s}:{y}" for v, s, y in silent)
    guard["sweep"] = sweep_note                  # into guard.json (refused) and the owed record (passed)
    if not guard["ok"]:
        _remove_quietly(cand)
        try:
            where = R.quarantine_tail_parts(aid, parts_root, REFUSED_PARTS, guard)
        except Exception as e:                   # noqa: BLE001
            where = f"NOT moved ({type(e).__name__}: {e})"
        log(f"REFRESH area {aid}: ERROR row-loss guard REFUSED the rebuild - "
            + "; ".join(guard["reasons"])
            + f". The final is untouched, the area stays due, nothing is owed for publish; "
              f"tail parts quarantined at {where}")
        return False
    try:
        R.replace_final(cand, final)
    except R.crawl_out.FolderChanged:            # not one area: the whole run writes into the wrong folder
        _remove_quietly(cand)
        raise
    except Exception as e:                       # noqa: BLE001
        _remove_quietly(cand)
        log(f"REFRESH area {aid}: rebuild passed the guard but could not replace the final "
            f"({e}); the served copy is untouched, retried next run")
        return False
    R.clear_tail_parts(aid, parts_root)
    delta = res['rows_after'] - res['rows_before']
    log(f"REFRESH area {aid}: {res['rows_before']:,} -> {res['rows_after']:,} obs "
        f"({delta:+,}; kept {res['kept']:,} below {tail_start}, replaced "
        f"{res['dropped']:,} with {res['added']:,}; guard: {guard['tail_lost']:,} tail pair(s) "
        f"lost, floor {guard['tail_loss_floor']:,}; {guard.get('series_dropped', 0):,} series dropped)")
    # THE DEBT IS RECORDED BEFORE THE AREA IS MARKED REFRESHED: if the record cannot be written,
    # the area stays due, so the next run rebuilds it again and records it then - a rebuilt area
    # is never both current locally and forgotten by the publisher.
    try:
        R.note_publish_owed(OUT, aid, final, guard, res)
    except Exception as e:                       # noqa: BLE001
        log(f"REFRESH area {aid}: ERROR the owed-publish record was NOT written "
            f"({type(e).__name__}: {e}); the area is left due so the next run records it")
        return False
    if only:                                     # one year alone: the date of the area's next refresh stays
        state.setdefault(str(aid), {}).update(rows_before=res['rows_before'], rows_after=res['rows_after'])
    else:
        R.mark_refreshed(aid, state, rows_before=res['rows_before'], rows_after=res['rows_after'])
    R.save_state(state, OUT)
    return True


def ask_alone(areas: list, entries, pmap: dict, state: dict, deadline: float) -> None:
    """Ask again, each one alone, for the years that the publisher did not give on R.NO_ANSWER_DAYS days. `areas`: those that this
    pass does not refresh. A year that comes replaces the old rows of that section-year and nothing else."""
    root = os.path.join(REFRESH_PARTS, "_alone")
    for (var, sec, year), names in sorted(R.no_answer_years(OUT).items()):
        owed = R.pages_owed(OUT)
        was = {n: owed[n] for n in names}
        aid = next((a for a in areas if str(a) == was[names[0]]["area"]), None)
        if aid is None or any(R.page_waits(OUT, n) for n in names) or time.time() > deadline:
            continue
        cell = f"{var}:{sec}:{year}"
        area_dir = os.path.join(root, f"area_{aid}")
        try:
            meta = cached_get(f"meta_{var}", f"/variable/variable-meta?id-zmiennej={var}&lang=en")
            pid = int(names[0].rsplit(":", 1)[1])
            lists = [candidate_periods(p.get("id-czestotliwosc"), entries, pmap) for p in (meta or {}).get("przekroje") or []
                     if p.get("id-przekroj") == sec]
            cands = next((c for c in lists if pid in c), None)
            if cands is None:
                log(f"ALONE {cell}: Statistics Poland no longer lists it; our rows stay, a person decides")
                continue
            R.clear_tail_parts(aid, root)
            sweep_id = R.begin_sweep(area_dir, aid)
            fetch_section(aid, var, sec, (year, year), cands, pmap, {}, set(), section_dir=area_dir, ckpt_key=None, sweep_id=sweep_id)
        except Exception as e:                   # noqa: BLE001 - one year; it stays owed
            log(f"ALONE {cell}: did not come ({type(e).__name__}: {e}); our rows stay, it stays owed")
            continue
        ok = False
        try:
            ok = finish_area(aid, os.path.join(OUT, f"area_{aid}.parquet"), state, year, expected_keys={R.year_key(var, sec, year)},
                             only={(var, sec, year)}, parts_root=root)
        finally:
            if ok:
                R.settle_pages(OUT, prefix=f"{cell}:")
            else:
                R.owe_again(OUT, {n: {**r, "next_utc": (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=R.OWED_WAIT_H[-1])).isoformat(timespec="seconds")}
                                  for n, r in was.items()})
        log(f"ALONE {cell}: " + ("came, and stands in the file" if ok else "came, but the file was not changed; it stays owed"))


class NoSingleFrequency(ValueError):
    """The stored rows of a section belong to no single frequency that Statistics Poland lists for it."""


def plan_variable(var: int, meta: dict, hist: dict, known: set, tail_start: int, entries, pmap: dict, far: dict | None = None) -> list[dict]:
    """What the refresh asks for one variable: [{sec, start, hi, cands, last, newer, left_out}]. The dry run prints the same.
    An entry with hi < start asks for nothing; it is there because Statistics Poland lists another frequency that is left out.

    ONE FREQUENCY FOR EACH KEY. Statistics Poland lists a section once for each frequency, and the key does not name the frequency.
    choose_frequency() takes that of the stored rows; the others are left out.
    THE FIRST YEAR is the last one that OUR file holds in that frequency, if it is before the tail: with the years 2026
    and 2027 in the tail, a section stored to 2024 also needs 2025.
    THE YEARS AFTER NEXT YEAR (projections) are read when Statistics Poland changed the section, or when our file does not hold what the
    last complete reading brought. `far`: {"v1:s2": [Statistics Poland's last year, Statistics Poland's date of the last change, the years after next year that had a row]}.
    Else the refresh ends at next year ("keep_after"), and the rebuild keeps the stored rows after it.
    A LIST WITHOUT A USABLE LAST YEAR (last_year_told) does not say that later years are gone: the stored rows after the years read stay.
    A section that this crawler never finished (`known`) and that has no row is new: it is read from Statistics Poland's first year."""
    listed: dict = {}                            # section -> {frequency: its days}, in Statistics Poland's order
    spans: dict = {}
    for pz in (meta.get('przekroje') or []):
        sec, freq = pz.get('id-przekroj'), pz.get('id-czestotliwosc')
        c = candidate_periods(freq, entries, pmap)
        if sec is None or not c:
            continue
        yr = year_range(pz)
        changed = str(pz.get("aktualizacja-ostatnia") or "")
        told = last_year_told(pz)
        if freq in listed.setdefault(sec, {}):
            was = spans[sec, freq][0]
            yr = (min(was[0], yr[0]), max(was[1], yr[1])) if was and yr else None
            changed = max(changed, spans[sec, freq][2])
            told = told and spans[sec, freq][3]
        listed[sec][freq] = frequency_days(c, pmap)
        spans[sec, freq] = (yr, c, changed, told)
    plan = []
    for sec, fs in listed.items():
        years = hist.get((var, sec)) or {}       # {year: {day: rows}}
        have = R.history_days(years, tail_start)
        freq = choose_frequency(fs, have)
        if freq is None:
            raise NoSingleFrequency(f"var={var} sec={sec}: the stored days {sorted(have)[:6]} belong to no single "
                                    f"frequency of Statistics Poland's {list(fs)}")
        yr, cands, changed, told = spans[sec, freq]
        hi = yr[1] if yr and told else max(THIS_YEAR, yr[1] if yr else 0)
        last = max((y for y, by in years.items() if fs[freq] & set(by)), default=None)
        if last is not None:
            start = min(last, tail_start)
        elif yr and not years and f"v{var}:s{sec}" not in known:
            start = yr[0]
        else:
            start = tail_start
        newer = bool(yr) and (last is None or (told and hi > last))
        left = [f for f in fs if f != freq]
        if hi < tail_start and not newer:        # Statistics Poland has nothing after our last year: nothing to ask
            if not left:
                continue
            start, hi = 0, -1
        keep_after = hi if last is not None and last > hi and not told else None
        if hi > THIS_YEAR + 1 and changed and last is not None:
            seen = (far or {}).get(f"v{var}:s{sec}")
            if seen and seen[:2] == [hi, changed] and set(seen[2]) <= {y for y, by in years.items() if fs[freq] & set(by)} and start <= THIS_YEAR + 1:
                keep_after, newer = THIS_YEAR + 1, False
        plan.append({"sec": sec, "start": start, "hi": keep_after or hi, "listed": [hi, changed], "keep_after": keep_after, "cands": cands, "last": last, "newer": newer,
                     "freq": freq, "left_out": left})
    return plan


def refresh_pass(var_areas: list, entries, pmap: dict, ck: dict) -> None:
    """Re-sweep the recent-year tail of every area that is due, and upsert it.

    This is what makes gus_dbw auto-update. The backfill gate is `if os.path.exists(final):
    skip`, so an area crawled once was frozen forever, and on completion the crawler wrote
    logs/gus_dbw.DONE - which RELAUNCH_GUARD.ps1 reads as 'never relaunch' - so the source
    retired itself with 1,237,766,278 rows and no update path at all (R475).

    GUS publishes no last-modified, so freshness cannot be asked for the way CBS is asked.
    The registry's own strategy_reason prescribes the alternative and this implements it:
    re-fetch the latest years and replace them wholesale. An area is rebuilt ONLY if its
    sweep completed with zero transient failures - a partial fetch must never be mistaken
    for the publisher having withdrawn data.
    """
    state = R.load_state(OUT)
    tail_start = R.tail_start_year()
    deadline = time.time() + REFRESH_BUDGET_H * 3600
    other = R.marks_of_another_file(OUT)
    if other:
        log(f"REFRESH: the store's file is not the one that was refreshed, so these areas are due again: {sorted(other)}")
    due = [a for a in var_areas
           if R.is_held(OUT, a.get('id'))
           and (R.area_due(a.get('id'), state) or str(a.get('id')) in other)]
    # The areas that GUS_REFRESH_FIRST names, then the area whose last try is the oldest: an area that fails each time waits for all others.
    first = [x.strip() for x in os.environ.get("GUS_REFRESH_FIRST", "").split(",") if x.strip()]
    tried = R.last_tried(OUT)
    due.sort(key=lambda a: (first.index(str(a.get("id"))) if str(a.get("id")) in first else len(first), tried.get(str(a.get("id")), "")))
    log(f"REFRESH: {len(due)} of {len(var_areas)} areas due (tail from {tail_start}, "
        f"cadence {R.REFRESH_DAYS}d, budget {REFRESH_BUDGET_H}h)")

    known = set(ck.get("done_sections") or [])
    note = {"areas_new": R.new_areas(var_areas, ck.get("done_areas") or [], OUT), "areas_gone": R.gone_areas(var_areas, OUT)}
    if note["areas_new"] or note["areas_gone"]:
        log(f"REFRESH: Statistics Poland lists area(s) {note['areas_new']} that have no file here yet, and no longer lists "
            f"{note['areas_gone']} (their files stay)")

    def tell(area=None, **rec):
        """The numbers for the daily mail. A note that cannot be written never stops the refresh."""
        try:
            R.note_lists(OUT, {**note, "not_renewed": len(LISTS_NOT_RENEWED),
                               "not_reached": len(due) - refreshed - skipped}, area, rec)
        except Exception as e:                   # noqa: BLE001
            log(f"REFRESH: ERROR the note about Statistics Poland's lists was NOT written ({type(e).__name__}: {e})")

    refreshed = skipped = 0
    tell()
    for a in due:
        if time.time() > deadline:
            log(f"REFRESH: budget spent; {len(due) - refreshed - skipped} area(s) left "
                f"for the next run (per-area state is durable)")
            break
        aid = a.get("id")
        final = os.path.join(OUT, f"area_{aid}.parquet")
        tell(aid, tried=True)                    # before the first request: a run that is killed here has tried too
        try:
            vlist = cached_get(f"vars_{aid}", f"/area/area-variable?id-obszaru={aid}&lang=en") or []
        except TransientError as e:
            log(f"REFRESH area {aid}: variable list failed transiently ({e}); next run")
            skipped += 1
            continue
        var_ids = sorted({int(e['id-zmienna']) for e in vlist
                          if isinstance(e, dict) and e.get('id-zmienna') is not None})
        area_dir = os.path.join(REFRESH_PARTS, f"area_{aid}")
        # Only the parts this sweep writes and records are merged by finish_area, whatever earlier sweeps left in area_dir. A
        # sweep that did not end goes on: the years that it recorded are not asked again (R.open_sweep has the conditions).
        try:
            sweep_id, there, plans = R.open_sweep(area_dir, aid, tail_start)
            if there:
                log(f"REFRESH area {aid}: sweep {sweep_id} goes on, {len(there)} section-year(s) are here")
        except Exception as e:                   # noqa: BLE001 - confined to this area
            log(f"REFRESH area {aid}: ERROR the sweep could not begin ({type(e).__name__}: {e}); "
                f"area skipped, retried next run")
            skipped += 1
            continue
        area_ok = True
        stopped = None
        ryears: set = set()
        fetched = 0
        starts: dict = {}                        # (var, section) -> its first year, where that is before the tail
        newer: dict = {}                         # (var, section) -> our last year; Statistics Poland lists a later one
        ends: dict = {}                          # (var, section) -> the last year read; the stored rows after it are kept
        silent: set = set()                      # (var, section, year) without an answer on R.NO_ANSWER_DAYS days: the old rows stay
        far_read: dict = {}                      # (var, section) -> what Statistics Poland's list said when all its later years were read
        try:
            hist = R.section_history(R.held(OUT, aid), spill_dir=GUARD_SPILL)
        except Exception as e:                   # noqa: BLE001 - cannot tell = do not write
            hist = {}
            stopped = f"the stored rows cannot be read: {type(e).__name__}: {e}"
        for var in var_ids:
            if stopped:
                break
            try:
                meta = cached_get(f"meta_{var}", f"/variable/variable-meta?id-zmiennej={var}&lang=en")
            except TransientError as e:
                log(f"  REFRESH var {var}: metadata failed transiently ({e})")
                area_ok = False
                continue
            if not isinstance(meta, dict):
                continue
            try:
                plan = plan_variable(var, meta, hist, known, tail_start, entries, pmap, ck.get("far_years"))
            except NoSingleFrequency as e:
                stopped = str(e)
                break
            for p in plan:
                sec = p["sec"]
                if p["left_out"]:
                    log(f"  REFRESH var {var} sec {sec}: frequency {', '.join(map(str, p['left_out']))} left out - the key holds frequency {p['freq']}")
                if p["hi"] < p["start"]:
                    continue
                if p["newer"]:
                    newer[var, sec] = p["last"]
                if p["keep_after"]:
                    ends[var, sec] = p["keep_after"]
                elif p["hi"] > THIS_YEAR + 1:
                    far_read[var, sec] = p["listed"]
                if p["start"] < tail_start:
                    starts[var, sec] = p["start"]
                    log(f"  REFRESH var {var} sec {sec}: from {p['start']} - our last year is {p['last']}, Statistics Poland's is {p['hi']}")
                plan_now = [p["start"], p["hi"], p["freq"], *p["listed"]]
                name = f"v{var}:s{sec}"
                if plans.setdefault(name, plan_now) != plan_now:
                    # the rows of this section that are here belong to another list of Statistics Poland: a new sweep, next run
                    log(f"REFRESH area {aid}: Statistics Poland changed {name} since sweep {sweep_id} began; the area begins again next run")
                    R.close_sweep(area_dir)
                    area_ok = False
                    break
                R.save_plans(area_dir, sweep_id, tail_start, plans)
                ryears |= there & {R.year_key(var, sec, y) for y in range(p["start"], p["hi"] + 1)}
                try:
                    fetched += fetch_section(aid, var, sec, (p["start"], p["hi"]), p["cands"], pmap,
                                             ck, ryears, section_dir=area_dir,
                                             ckpt_key='refresh_year_sections',
                                             sweep_id=sweep_id)
                except TwoPeriodsOneDate as e:       # the area cannot be rebuilt: ask Statistics Poland for nothing more
                    stopped = str(e)
                    break
                except PageOwed as e:
                    dead = R.no_answer_years(OUT)
                    now_silent = {(var, sec, y) for y in e.years if (var, sec, y) in dead}
                    silent |= now_silent
                    if len(now_silent) < max(1, len(e.years)):
                        area_ok = False
                    log(f"  REFRESH var {var} sec {sec}: owed year(s) {list(e.years)}; no answer on {R.NO_ANSWER_DAYS} days, so the old rows "
                        f"stay: {sorted(y for _v, _s, y in now_silent)}")
                except Exception as e:               # noqa: BLE001
                    log(f"  REFRESH var {var} sec {sec} ERR: {e}")
                    area_ok = False

            if plans and not R.sweep_is_open(area_dir):
                break
        if stopped:
            # The whole area waits, because a rebuild replaces the last years of the whole file: without this section
            # its rows would be gone. Statistics Poland has the half-year totals in section 709 only, and area 356 holds nothing else.
            log(f"REFRESH area {aid}: STOPPED, NOT rebuilt - {stopped}")
            skipped += 1
            tell(aid, refreshed=False, newer=len(newer))
            try:                                     # the daily mail counts this note as a refused area, with its number
                R.note_sweep_refused(REFUSED_PARTS, aid, sweep_id, [stopped])
            except Exception as e:                   # noqa: BLE001
                log(f"REFRESH area {aid}: ERROR the refusal note was NOT written ({type(e).__name__}: {e})")
            continue
        if not area_ok:
            log(f"REFRESH area {aid}: INCOMPLETE sweep - NOT rebuilt, retried next run "
                f"(a partial fetch must never look like an upstream withdrawal)")
            skipped += 1
            tell(aid, refreshed=False, newer=len(newer))
            continue
        came = R.sweep_years_with_rows(area_dir)     # before finish_area clears the parts
        R.close_sweep(area_dir)                      # a rebuild uses a sweep once
        if finish_area(aid, final, state, tail_start, expected_keys=ryears, starts=starts, ends=ends, silent=silent):
            refreshed += 1
            R.settle_pages(OUT, area=aid, but=silent)
            for (v, s), listed in far_read.items():
                if (v, s) in came:
                    ck.setdefault("far_years", {})[f"v{v}:s{s}"] = [*listed, sorted(y for y in came[v, s] if y > THIS_YEAR + 1)]
            known |= {k.rsplit(":y", 1)[0] for k in ryears}
            ck["done_sections"] = sorted(known)
            save_ckpt(ck)
            still = [k for k, last in newer.items() if max(came.get(k, {0})) <= (last or 0)]
            tell(aid, refreshed=True, newer=0, listed_no_rows=len(still))
        else:
            skipped += 1
            tell(aid, refreshed=False, newer=len(newer))
            sel = R.select_tail_parts(aid, REFRESH_PARTS, tail_start, starts=starts)
            if sel["included"] and not sel["problems"] and set(sel["keys"]) == ryears:
                R.save_plans(area_dir, sweep_id, tail_start, plans)      # not refused, only not written (a full disk, an open file)
    ask_alone([a.get("id") for a in var_areas if a not in due and R.is_held(OUT, a.get("id"))], entries, pmap, state, deadline)
    log(f"REFRESH: {refreshed} area(s) rebuilt, {skipped} left for the next run")

# ---------------------------------------------------------------- the dry run
def print_plan(var_areas: list, entries, pmap: dict, ck: dict) -> dict:
    """What the next refresh would do. It asks Statistics Poland for lists only, those older than LIST_DAYS, and changes no data file."""
    state, tail_start = R.load_state(OUT), R.tail_start_year()
    known, other = set(ck.get("done_sections") or []), R.marks_of_another_file(OUT)
    new, gone = R.new_areas(var_areas, ck.get("done_areas") or [], OUT), R.gone_areas(var_areas, OUT)
    tot = {"areas": 0, "sections": 0, "newer": 0, "requests": 0, "likely": 0, "rows": 0, "stopped": [], "new": new, "gone": gone}
    log(f"PLAN: tail from {tail_start}; areas new at Statistics Poland {new}; files whose area Statistics Poland no longer lists {gone}")
    for a in var_areas:
        aid = a.get("id")
        have = R.is_held(OUT, aid)
        if not (aid in new or (have and (R.area_due(aid, state) or str(aid) in other))):
            continue
        vlist = cached_get(f"vars_{aid}", f"/area/area-variable?id-obszaru={aid}&lang=en") or []
        n = {"sections": 0, "newer": 0, "requests": 0, "likely": 0, "rows": 0}
        stop, more = None, []
        try:
            hist = R.section_history(R.held(OUT, aid), spill_dir=GUARD_SPILL) if have else {}
            for var in sorted({int(e['id-zmienna']) for e in vlist if isinstance(e, dict) and e.get('id-zmienna') is not None}):
                meta = cached_get(f"meta_{var}", f"/variable/variable-meta?id-zmiennej={var}&lang=en")
                if not isinstance(meta, dict):
                    continue
                for p in plan_variable(var, meta, hist, known if have else set(), tail_start, entries, pmap, ck.get("far_years")):
                    by = (hist.get((var, p["sec"])) or {}).get(p["last"]) or {}
                    of_period = max(by.values(), default=0)          # rows of the fullest period of our last year
                    years = p["hi"] - p["start"] + 1
                    if years < 1:
                        continue
                    n["sections"] += 1
                    n["newer"] += p["newer"]
                    pages = of_period // PAGE_SIZE + 1
                    n["requests"] += years * len(p["cands"]) * pages
                    # fetch_section() asks for every period in the first year, then for the families of those that gave a row
                    each = periods_each_year(set(by), p["cands"], pmap)
                    n["likely"] += len(p["cands"]) - each + years * each * pages
                    n["rows"] += years * sum(by.values())
                    if p["newer"]:
                        more.append(f"{var}:{p['sec']} {p['last']}->{p['hi']}")
        except (NoSingleFrequency, TransientError) as e:
            stop = str(e)
        except Exception as e:                       # noqa: BLE001
            stop = f"{type(e).__name__}: {e}"
        log(f"PLAN area {aid}{'' if have else ' (NEW: rows not known)'}: {n['sections']} sections, {n['newer']} with newer years at Statistics Poland, "
            f"about {n['likely']:,} requests, at most {n['requests']:,}, about {n['rows']:,} rows" + (f"; e.g. {', '.join(more[:5])}" if more else "")
            + (f"; WILL STOP: {stop}" if stop else ""))
        tot["areas"] += 1
        for k in n:
            tot[k] += n[k]
        if stop:
            tot["stopped"].append(aid)
    log(f"PLAN: {tot['areas']} areas, {tot['sections']} sections, {tot['newer']} with newer years at Statistics Poland, about {tot['likely']:,} "
        f"requests (at most {tot['requests']:,}) = {tot['likely'] * SLEEP / 3600:.1f} h of waiting between them and the time of the answers, about {tot['rows']:,} "
        f"rows; areas that will stop {tot['stopped']}; lists not renewed {len(LISTS_NOT_RENEWED)}. No data file was changed.")
    return tot


# ---------------------------------------------------------------- one run at a time
def take_run_lock():
    """An open handle while this process is the only one that asks Statistics Poland from this store; None if another one is. Statistics Poland counts
    all requests of one registration together, so two runs would share its allowance. The system frees the lock at the end."""
    fh = open(os.path.join(OUT, "_gus_run.oslock"), "a+b")
    try:
        if os.name == "nt":
            import msvcrt
            fh.seek(0)
            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        fh.close()
        return None
    return fh


# ---------------------------------------------------------------- main
def main(argv: list | None = None):
    argv = list(argv or [])
    go_on = argv[1] if len(argv) == 2 and argv[0] == "--go-on" and len(argv[1].strip()) >= 15 else None
    if set(argv) - {"--plan"} and not go_on:
        raise SystemExit(f"unknown argument {argv}; only --plan (a dry run that reads Statistics Poland's lists and prints the plan) and "
                         f"--go-on \"why the publisher may be asked again\" (after an answer 429)")
    for d in (OUT, CACHE, PARTS):
        os.makedirs(d, exist_ok=True)
    lock = take_run_lock()
    if lock is None:
        log("Another run of this program asks Statistics Poland from this store; this one ends (one allowance, one run)")
        return
    try:
        if go_on:
            log(f"the stop is taken away: {R.go_on(OUT, go_on)}. Nothing was asked; start the program again")
            return
        held = R.stopped(OUT)
        if held:
            log(f"STOPPED since {held.get('utc')}: {held.get('state')} - {held.get('why')}. Nothing is asked. A person looks at the "
                f"publisher's answer first, then: python jobs/ingest_gus_dbw.py --go-on \"why\"")
            return
        _run("--plan" in argv)
    except CrawlStopped as e:
        log(f"THE RUN ENDS: {e}")
        if e.state == RATE_LIMITED:
            R.note_stopped(OUT, e.state, e.why)
    finally:
        lock.close()


def _run(plan_only: bool = False):
    # Reclaim any *.tmp orphaned by a hard-killed prior run (write_part, the area
    # merge, save_ckpt and cached_get all write tmp + os.replace; a SIGKILL/OOM
    # between the two can leave a stray tmp). They are never merged (the glob is
    # *.parquet), just disk litter — sweep them so a multi-week crawl stays clean.
    swept = 0
    for pat in (os.path.join(PARTS, "area_*", "*.tmp"),
                os.path.join(PARTS, "_refresh", "area_*", "*.tmp"),     # write_part / begin_sweep
                os.path.join(PARTS, "_refresh", "area_*", "*.new"),     # save_plans
                os.path.join(OUT, "*.tmp"),
                os.path.join(OUT, "*" + CANDIDATE_SUFFIX),        # a rebuild candidate a kill left
                os.path.join(CACHE, "*.tmp")):
        for stale in glob.glob(pat):
            try:
                os.remove(stale)
                swept += 1
            except OSError:
                pass
    if swept:
        log(f"Swept {swept} stale .tmp file(s) from a prior run")
    tier = "registered (X-ClientId)" if CLIENT_ID else "anonymous"
    log(f"GUS DBW crawl — {tier} tier, {SLEEP:.0f}s between requests")

    ck = load_ckpt()
    done_sections = set(ck["done_sections"])
    done_areas = set(ck["done_areas"])
    done_year_sections = set(ck.get("done_year_sections", []))

    areas = cached_get("areas", "/area/area-area?lang=en")
    if not isinstance(areas, list) or not areas:
        log("FATAL: cannot fetch area tree")
        return
    log(f"Areas: {len(areas)} nodes")

    entries = fetch_periods()
    pmap = build_period_map(entries)
    kinds = {}
    for k, _ in pmap.values():
        kinds[k] = kinds.get(k, 0) + 1
    log(f"Periods dictionary: {len(entries)} entries, usable calendar periods: {kinds}")

    var_areas = sorted([a for a in areas if isinstance(a, dict) and a.get("czy-zmienne")],
                       key=lambda a: a.get("id", 0))
    log(f"Areas with variables: {len(var_areas)}")
    if plan_only:
        print_plan(var_areas, entries, pmap, ck)
        return

    total_obs = 0
    all_complete = True
    for a in var_areas:
        aid = a.get("id")
        final = os.path.join(OUT, f"area_{aid}.parquet")
        if R.is_held(OUT, aid):
            try:
                n = pq.read_metadata(R.held(OUT, aid)).num_rows
            except Exception as e:
                # Corrupt final (e.g. disk fault). Do NOT crash the crawler on
                # every watchdog relaunch — skip this area this run and surface it
                # for manual repair; the other areas still progress.
                log(f"Area {aid}: final parquet unreadable ({e}) — skipping this run, needs manual repair")
                all_complete = False
                continue
            total_obs += n
            if aid not in done_areas:
                done_areas.add(aid)
                ck["done_areas"] = sorted(done_areas)
                save_ckpt(ck)
            log(f"Skip area {aid}: {n:,} rows")
            continue
        if aid in done_areas:
            # Completed on a prior run but yielded 0 rows (no final written). Skip
            # it — never re-crawl a known-empty area and re-burn the scarce 7-day cap.
            log(f"Skip area {aid}: previously completed, 0 rows")
            continue

        try:
            vlist = cached_get(f"vars_{aid}", f"/area/area-variable?id-obszaru={aid}&lang=en") or []
        except TransientError as e:
            log(f"Area {aid}: variable list fetch failed transiently ({e}); "
                f"not finalizing — retry next run")
            all_complete = False
            continue
        var_ids = sorted({int(e["id-zmienna"]) for e in vlist
                          if isinstance(e, dict) and e.get("id-zmienna") is not None})
        log(f"Area {aid} '{a.get('nazwa', '')}': {len(var_ids)} variables")

        # An area is finalized (merged + marked done) ONLY if every one of its
        # sections succeeds. Any transient failure flips this flag and the area
        # is left for the next run, so coverage is never silently partial.
        area_complete = True
        freq_of: dict = {}                        # one frequency for each key, as in refresh_pass
        for var in var_ids:
            try:
                meta = cached_get(f"meta_{var}", f"/variable/variable-meta?id-zmiennej={var}&lang=en")
            except TransientError as e:
                log(f"  var {var}: metadata fetch failed transiently ({e}); retry next run")
                area_complete = False
                continue
            if not isinstance(meta, dict):
                log(f"  var {var}: no metadata, skip")
                continue
            przekroje = meta.get("przekroje") or []
            if not przekroje:
                log(f"  var {var}: no sections, skip")
                continue
            for pz in przekroje:
                sec = pz.get("id-przekroj")
                if sec is None:
                    continue
                skey = f"v{var}:s{sec}"
                freq = pz.get("id-czestotliwosc")
                cands = candidate_periods(freq, entries, pmap)
                if cands and freq_of.setdefault(skey, freq) != freq:
                    continue                      # also when the first frequency failed in this pass
                if skey in done_sections:
                    continue
                part = os.path.join(PARTS, f"area_{aid}", f"v{var}_s{sec}.parquet")
                if os.path.exists(part):
                    done_sections.add(skey)
                    ck["done_sections"] = sorted(done_sections)
                    save_ckpt(ck)
                    continue
                if not cands:
                    log(f"  var {var} sec {sec}: no calendar periods for freq "
                        f"{freq} ({pz.get('nazwa-czestotliwosc')}), skip")
                    if any(q.get("id-przekroj") == sec and candidate_periods(q.get("id-czestotliwosc"), entries, pmap)
                           for q in przekroje):
                        continue                  # Statistics Poland lists it with another frequency too, and that one has periods
                    done_sections.add(skey)
                    ck["done_sections"] = sorted(done_sections)
                    save_ckpt(ck)
                    continue
                yr = year_range(pz)
                log(f"  var {var} sec {sec} [{pz.get('nazwa-czestotliwosc')}, "
                    f"{pz.get('szereg-czasowy') or 'years unknown'}; "
                    f"{len(cands)} period(s)/yr] '{str(meta.get('nazwa',''))[:60]}'")
                try:
                    n_obs = fetch_section(aid, var, sec, yr, cands, pmap, ck, done_year_sections)
                except Exception as e:
                    log(f"  var {var} sec {sec} ERR: {e} — section retried next run")
                    area_complete = False
                    continue
                # Section fully fetched. Mark it done and prune its year-level
                # checkpoint entries (the year parts persist on disk until the
                # area merges). done_year_sections therefore holds only the year
                # keys of sections ATTEMPTED-but-incomplete in the current pass —
                # a failed section keeps its keys for resume and is pruned once it
                # later completes; bounded, and self-heals as sections finish.
                done_sections.add(skey)
                done_year_sections -= {k for k in done_year_sections
                                       if k.startswith(skey + ":y")}
                ck["done_sections"] = sorted(done_sections)
                ck["done_year_sections"] = sorted(done_year_sections)
                save_ckpt(ck)
                log(f"  var {var} sec {sec}: {n_obs:,} obs")

        # Finalize the area ONLY if every section completed. Otherwise leave the
        # section parts in place and do NOT mark the area done, so the next run
        # retries the failed sections (completed parts are skipped on restart).
        if not area_complete:
            all_complete = False
            kept = len(glob.glob(os.path.join(PARTS, f"area_{aid}", "*.parquet")))
            log(f"Area {aid}: INCOMPLETE — {kept} section part(s) kept, not merged; "
                f"failed sections will be retried next run.")
            continue

        # merge area parts → final parquet (atomic: tmp + os.replace, so a crash
        # mid-write can never leave a corrupt final that wedges the next run).
        part_files = sorted(glob.glob(os.path.join(PARTS, f"area_{aid}", "*.parquet")))
        if part_files:
            tbl = pa.concat_tables([pq.read_table(p) for p in part_files])
            tmp = final + ".tmp"
            try:
                pq.write_table(tbl, tmp, compression="zstd")
                R.crawl_out.still("gus_dbw")
                os.replace(tmp, final)
            finally:
                if os.path.exists(tmp):
                    os.remove(tmp)
            n = pq.read_metadata(final).num_rows
            total_obs += n
            log(f"Area {aid} merged: {n:,} obs from {len(part_files)} parts")
            for p in part_files:
                try:
                    os.remove(p)
                except OSError:
                    pass
        else:
            log(f"Area {aid}: 0 obs")
        done_areas.add(aid)
        ck["done_areas"] = sorted(done_areas)
        save_ckpt(ck)

    if all_complete:
        log(f"BACKFILL COMPLETE: {total_obs:,} total GUS DBW observations — all areas done")
        # NOT logs/gus_dbw.DONE. That filename is RELAUNCH_GUARD.ps1's retire flag, meaning
        # 'never start this job again' - so writing it on a successful pass retired the
        # source outright, freezing 1.24 billion rows with no update path (R475). A success
        # sentinel and a retire flag must not be the same file. This one is a record only;
        # nothing schedules off it.
        try:
            done_path = os.path.join(ROOT, "logs", "gus_dbw.BACKFILL_COMPLETE")
            os.makedirs(os.path.dirname(done_path), exist_ok=True)
            with open(done_path, "w", encoding="utf-8") as fh:
                fh.write(f"{total_obs} obs at {dt.datetime.now().isoformat()}" + chr(10))
        except OSError:
            pass
    else:
        log(f"PASS COMPLETE WITH GAPS: {total_obs:,} obs so far; some areas had "
            f"transient failures and were left for the next run (no .DONE written).")
    # Also with a gap: Statistics Poland adds areas, and one new area that cannot be read must not stop the refresh of all the others.
    try:
        refresh_pass(var_areas, entries, pmap, ck)
    except Exception as e:                       # noqa: BLE001
        log(f"REFRESH pass aborted: {type(e).__name__}: {e}")


if __name__ == "__main__":
    use_folder(R.crawl_out.begin("gus_dbw"))
    main(sys.argv[1:])
