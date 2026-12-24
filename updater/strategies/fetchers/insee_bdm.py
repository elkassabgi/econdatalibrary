"""S3 fetcher — INSEE BDM (Banque de Donnees Macroeconomiques). SDMX 2.1, no key.

Layout (set by jobs/ingest_insee_bdm.py): ONE parquet per DATAFLOW under
clean_full/insee_bdm/<FLOW_ID>.parquet. Each file holds that flow's full long table:
  idbank   : the BDM series id (a flow contains many idbanks)
  obs_date : date32, parsed from SDMX TIME_PERIOD (M=YYYY-MM->1st, T=YYYY-Qn->1st of
             quarter, A=YYYY->Dec-31, daily=YYYY-MM-DD)
  value    : float64 (OBS_VALUE)
  dataflow : the flow id (constant within a file)
The natural identity within a flow is (idbank, obs_date) — that is the dedup key.

INSEE states the frequency of each series (attribute FREQ of <Series>), and obs_date alone cannot give it
back: "2024-01" and "2024-Q1" are both 1 January. The rows keep their four columns; FREQ goes, in INSEE's
own letters, to the file _frequencies.json beside them ({"<idbank>": "M", ...}). INSEE's letters are not the
usual ones: B is two-monthly (elsewhere a business day) and T is quarterly. So no reader gets the bare letter:
FREQUENCY_WORDS gives the word. This run adds what the tail answers state. A series that ended before the
tail is not in those answers: the complete list comes from
`python jobs/ingest_insee_bdm.py --frequencies`, one short request for each flow.

WHAT A FLOW IS ASKED FOR (2026-12-24). INSEE revises OLD years: compared with INSEE's full history that day, 12,522 of
the 103,110 public series differed from the store (962,490 values, back to before 1990), because every pass asked only
for the newest year. So a flow is asked IN FULL (no startPeriod) when its last full answer is FULL_DAYS old or not known;
the date is kept for each flow in _full_history.json beside the data. The source is monthly, so in practice that is each
pass, with the same number of requests (203 flows, 1.06 GB, 27 minutes on 2026-12-24). A pass that runs again
soon asks those flows for the tail only. When the full answer does not come, the tail is asked and merged, the flow is named, and
the pass is `partial`: the full answer stays due. The same after FULL_BUDGET_MIN minutes, because the cloud stops a source
at 45: the other flows get the tail and are `deferred`, and the next pass asks them in full (the done ones are skipped).

The tail (sdmx_delta / date-tail). Each on-disk dataflow file is a SUB-UNIT:
  - read the file's max(obs_date) and request the year-tail from upstream via the
    SDMX 2.1 query  GET /data/<FLOW_ID>?startPeriod=<year-of-max>, but never a year after the current one: two
    surveys hold values dated 2027-12-31, and the pass asked them from 2027 while their months of 2026 stayed behind
    startPeriod with a bare year matches January of that year onward and works
    UNIFORMLY for monthly/quarterly/annual series (verified live), so we re-fetch at
    most ~1 year of overlap per flow — cheap — and, because it RE-fetches the boundary
    period, an in-place revision of the latest value is also captured (merge dedups the
    overlap, new row wins). No per-series FREQ detection is needed.
  - parse with the SAME logic as jobs/ingest_insee_bdm.py (Series IDBANK attr, Obs
    TIME_PERIOD / OBS_VALUE, parse_period) — enumeration + endpoints reused verbatim.
  - merge ONLY via merge.merge_and_write(path, tbl, mode="merge",
    dedup_keys=("idbank","obs_date")); never write parquet here.

INSEE BDM does NOT reliably honor ?updatedAfter (it returns the full series), so we do
not depend on it; the year-tail startPeriod is the cheap delta primitive.

THE CHANGED SET (2026-12-23). merge_and_write returns the rows of the whole FILE, not the rows it added. The loop read
it as "net-new rows" (`if n > 0`), so every series that INSEE returned was reported as changed on every pass: about
76,500 ids, of which the pass of 2026-12-23 found 96% of the 38,096 it derived already current, and it booked the
38,436 that its derive budget did not reach. Now Result.changed_keys holds only the idbanks whose stored value the
merge changed (a new series, a new period, another value inside the re-fetched years). series_cursors still names every
returned series, for the freshness figures. The changed idbanks stay on an owed mark (_owed_mark.py) until the
orchestrator has recorded the pass. Before each merge the mark takes ALL idbanks that this flow returned, so a kill at
any point leaves a mark that names at least every changed one. A structural break in one flow no longer loses the
changes of the others: the pass is `partial` as before and hands them over.
NOT changed by this: a value that INSEE removed stays stored (the merge never shrinks) and is not handed over. A full
answer shows how many there are, and the pass prints it.

HONEST-STATUS CONTRACT (Tally + finalize):
  Per dataflow sub-unit we record:
    added_unit(n)    rows merged for the flow (n>0 new, n==0 empty)
    empty_unit()     200 with a valid SDMX envelope but no new Obs in the tail window
                     (a legitimately-quiet flow), or no on-disk obs to anchor from
    transient_unit() timeout/5xx/429/network drop, OR a 200 whose body is not valid XML
                     (retried by a later pass) -> the WHOLE run returns 'partial'
    structural_unit()200 whose body parses as XML but is NOT an SDMX data message (the
                     expected StructureSpecificData/GenericData root is gone), i.e. a
                     real structural break -> DefinitiveError in finalize()
  finalize() => 'ok'/'no_change' only when no sub-unit transient/structural-failed;
  'partial' on any transient (orchestrator does NOT stamp success; a later pass selects the
  unit again, per base.Strategy.is_due);
  DefinitiveError on a structural break or a large all-empty/error window. merge always
  preserves existing data (never shrinks).
"""
from __future__ import annotations
import datetime as dt
import json
import os
import re
import time
import xml.etree.ElementTree as ET
from typing import NamedTuple

import pyarrow as pa
import pyarrow.compute as pc
import requests

from ... import config, blob, merge
from ...errors import TransientError, DefinitiveError
from ..base import Result
from ._common import Deadline, Tally, _named, finalize, TransientStreak
from ._owed_mark import ALL, OWED, OwedMark

UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com",
      "Accept": "application/xml"}
BASE = "https://api.insee.fr/series/BDM/V1"
SOURCE = "insee_bdm"
DEDUP = ("idbank", "obs_date")
TIMEOUT = 120
MAX_ATTEMPTS = 4
RATE = 0.3  # polite pause between flows
FREQUENCIES = "_frequencies.json"
FULL_HISTORY = "_full_history.json"   # {flow: the day of its last full answer that was merged}
FULL_DAYS = 25                        # below the monthly cadence, so that each regular pass asks in full
FULL_BUDGET_MIN = 25                  # no new full request after this many minutes of the pass
# INSEE's code list CL_PERIODICITE, read 2026-12-23.
FREQUENCY_WORDS = {"A": "annual", "S": "half-yearly", "T": "quarterly", "B": "two-monthly", "M": "monthly"}

# SDMX message roots that mean "this is a valid data document" (possibly with 0 Obs).
_SDMX_DATA_ROOTS = {"StructureSpecificData", "GenericData", "Data", "MessageGroup"}


# --------------------------------------------------------------------------- #
# parse helpers — mirror jobs/ingest_insee_bdm.py exactly
# --------------------------------------------------------------------------- #
def _parse_period(s):
    """SDMX TIME_PERIOD -> date. Identical mapping to the ingester."""
    s = (s or "").strip()
    try:
        if re.match(r'\d{4}-Q\d', s):
            y, q = s.split("-Q")
            return dt.date(int(y), (int(q) - 1) * 3 + 1, 1)
        # Semester/bimester, period-start like Q. Two flows (ENQ-CONJ-COM-GROS,
        # ENQ-CONJ-TRES-IND) publish ONLY these; without them every daily tail merge
        # parses to None and the flows silently freeze at their ingest snapshot.
        # A parity test pins this copy against jobs/ingest_insee_bdm.parse_period.
        if re.match(r'\d{4}-S[12]$', s):
            y, h = s.split("-S")
            return dt.date(int(y), (int(h) - 1) * 6 + 1, 1)
        if re.match(r'\d{4}-B[1-6]$', s):
            y, b = s.split("-B")
            return dt.date(int(y), (int(b) - 1) * 2 + 1, 1)
        if re.match(r'\d{4}-\d{2}$', s):
            return dt.date(int(s[:4]), int(s[5:7]), 1)
        if re.match(r'\d{4}$', s):
            return dt.date(int(s), 12, 31)
        if re.match(r'\d{4}-\d{2}-\d{2}', s):
            return dt.date.fromisoformat(s[:10])
    except (ValueError, KeyError):
        pass
    return None


def _local(tag: str) -> str:
    return tag.split("}")[-1] if "}" in tag else tag


# A 404 body containing any of these phrases means the BDM catalog no longer knows this
# dataflow/DSD — a permanent WITHDRAWAL/renumber (a real structural break for an on-disk
# flow), not a transient hiccup or an empty tail.
_WITHDRAWAL_404 = ("could not find dataflow", "could not find dsd",
                   "no dataflow", "no structure found", "unknown dataflow")


def _is_withdrawal_404(body: str) -> bool:
    """True if a 404 body indicates a catalog withdrawal (structural), not NoRecordsFound."""
    low = (body or "").lower()
    return any(phrase in low for phrase in _WITHDRAWAL_404)


def _get_xml(sess, url, attempts=MAX_ATTEMPTS):
    """GET an SDMX document.

    Returns:
      ET.Element                 -> a parsed SDMX data message (root in _SDMX_DATA_ROOTS)
      ("STRUCTURAL", root_tag)   -> 200, parsed as XML, but NOT an SDMX data message
                                    (expected structure is gone) — caller -> structural
      ("NOT_FOUND", body)        -> HTTP 404; the (truncated) response body is returned so
                                    the caller can distinguish a catalog WITHDRAWAL
                                    ("Could not find Dataflow"/"DSD") on a previously-
                                    populated flow (structural) from a transient/empty 404.
                                    A 404 is NOT raised here: an on-disk flow that 404s for
                                    a routine NSO renumber/withdrawal must not pin the whole
                                    source at 'partial' forever (transient-retried each run).
    Raises:
      TransientError  -> timeout/5xx/429/network drop after the retry budget, OR a 200
                         whose body is not valid XML (retried by a later pass)
      DefinitiveError -> hard 4xx other than 404/429
    """
    last = None
    for attempt in range(attempts):
        try:
            r = sess.get(url, headers=UA, timeout=TIMEOUT)
        # ChunkedEncodingError: an answer that breaks off (2 of 203 full answers on 2026-12-24). It is not a
        # ConnectionError in requests, and uncaught it would end the whole pass.
        except (requests.Timeout, requests.ConnectionError, requests.exceptions.ChunkedEncodingError,
                requests.exceptions.ContentDecodingError) as e:
            last = str(e)[:120]
            if attempt == attempts - 1:
                raise TransientError(f"insee_bdm GET {url[-70:]}: {last}")
            time.sleep(min(5 * (attempt + 1), 30))
            continue
        if r.status_code == 200:
            try:
                root = ET.fromstring(r.content)
            except ET.ParseError as e:
                # 200 but unparseable body — could be a transient gateway HTML page;
                # retry within budget, then surface as transient (not silent no_change).
                last = f"unparseable 200 body: {e}"
                if attempt == attempts - 1:
                    raise TransientError(f"insee_bdm GET {url[-70:]}: {last}")
                time.sleep(min(5 * (attempt + 1), 30))
                continue
            if _local(root.tag) in _SDMX_DATA_ROOTS:
                return root
            # Parsed as XML but the expected SDMX data envelope is gone -> structural.
            return ("STRUCTURAL", _local(root.tag))
        if r.status_code in (429, 500, 502, 503, 504):
            last = f"HTTP {r.status_code}"
            if attempt == attempts - 1:
                raise TransientError(f"insee_bdm GET {url[-70:]}: {last}")
            time.sleep(min(5 * (attempt + 1), 30))
            continue
        if r.status_code == 404:
            # Return the body (truncated) so the caller can classify the 404 instead of
            # blindly retrying forever. A permanent catalog withdrawal/renumber on an
            # on-disk flow ("Could not find Dataflow"/"DSD") is a structural break that
            # must surface for human attention; a NoRecordsFound 404 is a quiet/empty
            # tail. Either way existing data is left untouched (never data loss).
            try:
                body = (r.text or "")[:500]
            except Exception:
                body = ""
            return ("NOT_FOUND", body)
        raise DefinitiveError(f"insee_bdm GET {url[-70:]}: HTTP {r.status_code}")
    raise TransientError(f"insee_bdm GET {url[-70:]}: {last}")


def _parse_obs(root, flow_id):
    """Extract (idbank, obs_date, value) triples from an SDMX data message.
    Returns (idbanks, dates, values, n_series). Same field handling as the ingester."""
    idbanks, dates, values = [], [], []
    n_series = 0
    for elem in root.iter():
        if _local(elem.tag) == "Series":
            idbank = elem.get("IDBANK", "")
            if not idbank:
                continue
            n_series += 1
            for obs in elem:
                if _local(obs.tag) == "Obs":
                    d = _parse_period(obs.get("TIME_PERIOD", ""))
                    ov = obs.get("OBS_VALUE", "")
                    if d and ov not in ("", None):
                        try:
                            v = float(ov)
                        except (ValueError, TypeError):
                            continue
                        idbanks.append(idbank)
                        dates.append(d)
                        values.append(v)
    return idbanks, dates, values, n_series


def _full_days(out_dir) -> dict:
    """{flow: ISO day} of _full_history.json. Missing or unreadable: {}, so every flow is asked in full - too much, never
    too little."""
    try:
        raw = blob.read_bytes(os.path.join(out_dir, FULL_HISTORY))
        got = {} if raw is None else json.loads(raw.decode("utf-8"))
        return {k: str(v) for k, v in got.items()} if isinstance(got, dict) else {}
    except Exception as e:                       # noqa: BLE001
        print(f"[insee_bdm] {FULL_HISTORY} not read ({type(e).__name__}): every flow is asked in full", flush=True)
        return {}


def _full_is_due(day, today) -> bool:
    """A day that is missing, not a date, or in the future counts as due."""
    try:
        age = (today - dt.date.fromisoformat(str(day))).days
    except ValueError:
        return True
    return age < 0 or age >= FULL_DAYS


def _all_idbanks(out_dir, pfiles) -> dict:
    """{idbank: last obs_date} of every stored series: what a pass hands over when it cannot tell which are owed."""
    out = {}
    for fn in pfiles:
        t = blob.read_table(os.path.join(out_dir, fn), columns=["idbank", "obs_date"])
        g = t.group_by("idbank").aggregate([("obs_date", "max")])
        for k, d in zip(g.column("idbank").to_pylist(), g.column("obs_date_max").to_pylist()):
            iso = str(d) if d is not None else None
            if out.get(k) is None or (iso is not None and iso > out[k]):
                out[k] = iso
    return out


# --------------------------------------------------------------------------- #
# the frequency that INSEE states for each series
# --------------------------------------------------------------------------- #
def _series_frequencies(root) -> list[tuple[str, str]]:
    """(idbank, FREQ) of every <Series> with an IDBANK, with or without observations; "" when it is not stated."""
    return [(e.get("IDBANK"), e.get("FREQ", "")) for e in root.iter() if _local(e.tag) == "Series" and e.get("IDBANK")]


def add_stated(stated: dict[str, str], differ: dict[str, set], pairs) -> None:
    """Add one answer. A series for which two answers state different letters goes to ``differ``."""
    for idbank, freq in pairs:
        if freq and stated.setdefault(idbank, freq) != freq:
            differ.setdefault(idbank, {stated[idbank]}).add(freq)


class Kept(NamedTuple):
    total: int
    is_new: bool             # there was no list before
    added: int
    changed: int
    two_letters: int         # series in the list for which INSEE states two letters ("A/M")
    unknown: list            # letters that are not in FREQUENCY_WORDS

    def __str__(self):
        return (f"{FREQUENCIES}{' (NEW LIST: there was none)' if self.is_new else ''}: {self.total:,} series; "
                f"{self.added:,} added, {self.changed:,} changed; {self.two_letters:,} with two letters"
                + (f"; letters that are not in INSEE's code list: {self.unknown}" if self.unknown else ""))


def keep_frequencies(out_dir, stated: dict[str, str], differ: dict[str, set] | None = None, *, settle=False) -> Kept:
    """Add ``stated`` to the list beside the data; a series that is not in it keeps its entry. A series in ``differ``
    gets no letter but all that were stated ("A/M"), which is not in FREQUENCY_WORDS: nobody can say which is right.
    Such an entry stays when a later run hears only one of the flows. Only a run that heard all of them (``settle``)
    may put one letter in its place.
    A list that cannot be read raises: writing over it would turn a complete list into a short one."""
    path = os.path.join(out_dir, FREQUENCIES)
    raw = blob.read_bytes(path)
    kept = {} if raw is None else json.loads(raw.decode("utf-8"))
    if not isinstance(kept, dict):
        raise ValueError(f"{FREQUENCIES} is not a list of series")
    differ, new = differ or {}, {}
    for k, v in stated.items():
        before = set(kept[k].split("/")) if "/" in kept.get(k, "") and not settle else set()
        new[k] = "/".join(sorted({v} | differ.get(k, set()) | before))
    added = sum(k not in kept for k in new)
    changed = sum(k in kept and kept[k] != v for k, v in new.items())
    if added or changed:
        kept.update(new)
        blob.write_bytes_atomic(path, json.dumps(kept, sort_keys=True, separators=(",", ":")).encode("utf-8"))
    return Kept(len(kept), raw is None, added, changed, sum("/" in v for v in kept.values()),
                sorted({v for v in new.values() if "/" not in v} - set(FREQUENCY_WORDS)))


def differ_text(differ: dict[str, set]) -> str:
    return (f"{len(differ):,} series with two different letters, no single one kept:"
            + _named([f"{k} ({'/'.join(sorted(v))})" for k, v in sorted(differ.items())]))


# --------------------------------------------------------------------------- #
# contract entry point
# --------------------------------------------------------------------------- #
def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)

    # Sub-units = the dataflow parquet files we maintain (one per flow). This reuses the
    # ingester's enumeration result on disk; the 42 BDM flows that legitimately carry no
    # observations have no file and so nothing to refresh. Enumeration is blob-routed so
    # the flow set is visible under AQUEDUCT_BACKEND=r2.
    pfiles = blob.list_parquets(out_dir)
    if not pfiles:
        raise DefinitiveError(f"no insee_bdm parquet files under {out_dir}")

    # Before anything can return: what does an earlier pass still owe?
    mark = OwedMark(out_dir, SOURCE)
    owes, owed_keys, _prior = mark.debt(lambda: sum(blob.row_count(os.path.join(out_dir, f)) for f in pfiles))

    sess = requests.Session()
    tally = Tally()
    total = 0
    maxd = None
    frontier = None                # max on-disk boundary across flows (last_obs on a fully-quiet run)
    returned: dict[str, str] = {}  # IDBANK -> the flow's max obs_date, for every series INSEE returned (cursors).
    changed: dict = {}             # IDBANK -> last changed obs_date, ONLY where the merge changed a stored value.
    # Keyed by idbank, NOT flow_id: the catalog series_id is 'insee_bdm:<idbank>', so a flow-keyed
    # cursor never maps and the CSV-coherence gate demotes every run to partial (101,768 series >
    # the 5,000 derive-all cap, so derive-all can't rescue it). (verified: csv_coherence diag)

    # Stop early if INSEE is refusing everything. On 2026-07-31 all 201 flows
    # transient-failed and this loop ground through every one with its own retry budget:
    # 104.5 min to conclude the upstream was throttling, versus 11.1 min for a healthy run.
    # Probed afterwards the API answered 200 in 0.6s, so it was temporary — the case where
    # spending an hour proving it is worst, and where continuing to hammer a rate limit is
    # actively harmful.
    streak = TransientStreak()
    stated: dict[str, str] = {}    # IDBANK -> INSEE's FREQ, from every answer of this run
    differ: dict[str, set] = {}    # IDBANK -> the letters, when two flows do not state the same
    today = dt.date.today()
    full_days = _full_days(out_dir)
    n_full = kept_only_here = 0
    full_time = Deadline(FULL_BUDGET_MIN)

    for fn in pfiles:
        flow_id = fn[:-len(".parquet")]
        if streak.tripped:
            # Not attempted, not "failed on its own merits" — recorded transient so the run
            # is partial, the vintage does not advance, and it retries.
            tally.transient_unit(f"{flow_id} not attempted (upstream refusing)")
            total += blob.row_count(os.path.join(out_dir, fn))
            continue
        path = os.path.join(out_dir, fn)
        before = blob.row_count(path)

        # Learn this flow's frontier from its own parquet.
        existing_max = None
        try:
            od = blob.read_table(path, columns=["obs_date"]).column("obs_date")
            mx = pc.max(od).as_py() if od.length() else None
            if isinstance(mx, dt.datetime):
                mx = mx.date()
            existing_max = mx
        except Exception:
            existing_max = None
        if existing_max is not None:
            iso = existing_max.isoformat()
            if frontier is None or iso > frontier:
                frontier = iso

        # Year-tail startPeriod: re-fetch from January of the boundary year forward
        # (uniform across M/Q/A; merge dedups the overlap and captures revisions).
        if existing_max is not None:
            start_year = min(existing_max.year, today.year)     # not 2027 for a value dated 2027-12-31
        elif since:
            try:
                start_year = dt.date.fromisoformat(since).year
            except ValueError:
                start_year = None
        else:
            start_year = None  # no anchor -> request whole flow (first-time backfill)

        url = f"{BASE}/data/{flow_id}"
        tail = url if start_year is None else f"{url}?startPeriod={start_year}"
        full = _full_is_due(full_days.get(flow_id), today)
        if full and tail != url and full_time.spent():
            full = False
            tally.deferred_unit(f"{flow_id}: full history, newest year only in this pass")
        no_full = None                           # why the full answer did not come
        try:
            if full and tail != url:
                try:
                    root = _get_xml(sess, url, MAX_ATTEMPTS // 2)
                except TransientError as e:
                    full, no_full = False, str(e)[-70:]
                    root = _get_xml(sess, tail, MAX_ATTEMPTS // 2)      # both together: as many tries as before
            else:
                root = _get_xml(sess, tail)
        except TransientError as e:
            # Leave this flow's existing data untouched; record & keep going so one flaky
            # flow can't strand the other 200. -> run becomes 'partial'.
            #
            # NAME THE FLOW AND THE REASON. _get_xml already builds a usable message
            # ("insee_bdm GET <url>: <cause>") and this discarded it, so the state row read only
            # "201/201 sub-unit(s) transient-failed; will retry" — no flow, no status code, no
            # exception text. That is exactly how insee_bdm sat in production for four days:
            # failing totally and undiagnosably, and it took a live probe session to establish
            # only that the endpoint was up. _named() renders up to 20 of these.
            tally.transient_unit(f"{flow_id}: {str(e)[-70:]}")
            total += before
            if streak.fail():
                print(f"[insee_bdm] {streak.limit} flows transient-failed in a row — the "
                      f"upstream is refusing; not attempting the rest this run", flush=True)
            time.sleep(RATE)
            continue
        streak.ok()
        if no_full:
            # The newest year is merged below; the old years stay due. transient: the pass is `partial` and names the flow.
            tally.transient_unit(f"{flow_id}: full history not received, newest year only: {no_full}")

        if isinstance(root, tuple) and root[0] == "STRUCTURAL":
            # 200 parsed as XML but the SDMX data envelope is gone (root=<root[1]>).
            # Carry the flow AND the unexpected root element — a schema break is only
            # actionable if you know which flow broke and what came back instead.
            tally.structural_unit(f"{flow_id}: SDMX envelope gone, root=<{root[1]}>")
            total += before
            time.sleep(RATE)
            continue

        if isinstance(root, tuple) and root[0] == "NOT_FOUND":
            body = root[1]
            if existing_max is not None and _is_withdrawal_404(body):
                # A flow that previously carried data but is now WITHDRAWN/renumbered in
                # the BDM catalog ("Could not find Dataflow"/"DSD") is a real structural
                # break — surface it for human attention (finalize -> DefinitiveError),
                # not a transient retried forever. Existing on-disk data is kept.
                tally.structural_unit(f"{flow_id}: withdrawn/renumbered upstream (404)")
            else:
                # A NoRecordsFound 404 (or a 404 on a flow with no on-disk anchor) is a
                # quiet/empty tail, not a break: record empty so the source can still
                # resolve to ok/no_change. Never data loss (file is untouched).
                tally.empty_unit()
            total += before
            time.sleep(RATE)
            continue

        add_stated(stated, differ, _series_frequencies(root))
        idbanks, dates, values, n_series = _parse_obs(root, flow_id)

        if not idbanks:
            # No Obs parsed from the tail window. Distinguish two cases (pattern B2):
            #  - n_series > 0 on an ON-DISK flow: the 200 envelope CARRIED <Series>
            #    elements but they yielded 0 observations. startPeriod is INCLUSIVE, so a
            #    healthy active flow MUST re-return >=1 boundary Obs; 0 parsed from a
            #    non-empty envelope is a real parser/schema break -> structural.
            #  - otherwise (n_series == 0, or no on-disk anchor): a genuinely empty SDMX
            #    envelope — a legitimately quiet flow, not a break -> empty.
            if n_series > 0 and existing_max is not None:
                tally.structural_unit(f"{flow_id}: {n_series} <Series> parsed to 0 obs")
            else:
                tally.empty_unit()
            total += before
            time.sleep(RATE)
            continue

        new_tbl = pa.table({
            "idbank": pa.array(idbanks, pa.string()),
            "obs_date": pa.array(dates, pa.date32()),
            "value": pa.array(values, pa.float64()),
            "dataflow": pa.array([flow_id] * len(idbanks), pa.string()),
        })

        # The mark first (see THE CHANGED SET above); if it cannot be stored, this flow is not merged.
        if not mark.save(OWED, ALL if owed_keys is ALL else owed_keys | set(changed) | set(idbanks)):
            tally.transient_unit(f"{flow_id}: owed mark not stored - not merged")
            total += before
            time.sleep(RATE)
            continue
        n, md, chg = merge.merge_and_write(path, new_tbl, mode="merge", dedup_keys=DEDUP,
                                           report_changed_keys=True, changed_keys_cap=max(new_tbl.num_rows, 1))
        for ib, d in chg.items():
            if changed.get(ib) is None or (d is not None and d > changed[ib]):
                changed[ib] = d
        total += n
        if full:
            n_full += 1
            kept_only_here += max(n - new_tbl.num_rows, 0)
            full_days[flow_id] = today.isoformat()
            try:                                 # after the merge: a kill before this line only asks once more
                blob.write_bytes_atomic(os.path.join(out_dir, FULL_HISTORY),
                                        json.dumps(full_days, sort_keys=True).encode("utf-8"))
            except Exception as e:               # noqa: BLE001
                print(f"[insee_bdm] {FULL_HISTORY} not stored after {flow_id}: {type(e).__name__}", flush=True)
        # A flow that returned real Obs from a 200 is a SUCCESSFUL sub-unit (data
        # flowed), even when the year-tail overlaps fully and the merge nets zero new
        # rows. Mark it added_unit(len(rows)) so it does NOT feed the all-empty
        # structural floor — otherwise a healthy quiet day (every active flow re-returns
        # its boundary year, zero net-new) would have empty==attempted and wrongly raise
        # DefinitiveError. The real net-new delta is reflected in `obs` / the note.
        tally.added_unit(len(idbanks))
        if md:
            if maxd is None or md > maxd:
                maxd = md
            for ib in idbanks:
                returned[ib] = md
        time.sleep(RATE)

    print(f"[insee_bdm] {n_full} of {len(pfiles)} flows answered in full; {kept_only_here:,} stored rows are not in those "
          f"answers any more (kept)", flush=True)
    if maxd is None:
        # Fully-quiet run (no flow merged): report the max on-disk boundary as last_obs.
        maxd = frontier

    # The rows are safe by now. A failure here loses no data, so it is printed and does not change the status of the
    # run. The next run (the source is monthly) states the same again.
    if stated:
        try:
            print(f"[insee_bdm] {keep_frequencies(out_dir, stated, differ)}", flush=True)
            if differ:
                print(f"[insee_bdm] {differ_text(differ)}", flush=True)
        except Exception as e:
            print(f"[insee_bdm] {FREQUENCIES} NOT kept this run: {type(e).__name__}: {str(e)[:120]}", flush=True)

    # empty_window_floor = (#sub-units) - 1, per the contract: only a near-total
    # all-empty window trips the wholesale-break floor; precise structural breaks are
    # already caught per-flow via tally.structural_unit().
    if owes and owed_keys is ALL:
        hand = {**_all_idbanks(out_dir, pfiles), **changed}
    else:
        hand = {**dict.fromkeys(owed_keys), **changed}
    keys = ALL if owed_keys is ALL else set(hand)
    mark.save(OWED if hand else None, keys)          # a failed save leaves a wider mark: too much, never too little
    print(f"[insee_bdm] {len(changed):,} of {len(returned):,} returned series changed; {len(hand):,} handed to the CSV "
          f"step", flush=True)
    try:
        res = finalize(tally, total, maxd, source=SOURCE, series_cursors=returned,
                       empty_window_floor=len(pfiles) - 1)
    except DefinitiveError as e:
        if not hand:
            raise
        res = Result(status="partial", obs=total, last_obs_date=maxd, new_vintage="date-tail",
                     series_cursors=returned, error=str(e))
    res.changed_keys = hand
    if not hand:
        return res
    if res.status == "no_change":                    # nothing new, but keys are owed: the CSV step must run
        res.status = "ok"
    return mark.hand_over(res, keys)
