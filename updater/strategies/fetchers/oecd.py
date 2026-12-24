"""S4 fetcher — OECD (one of the four named giants, ~1,413 dataflows, ~6.0B obs, ~57GB).

Change-feed: re-enumerate the SDMX dataflow catalogue
  https://sdmx.oecd.org/public/rest/dataflow/all/all/latest
Each dataflow carries a VERSION (e.g. "1.4"), but that is the version of its STRUCTURE: new
data does not move it. The time of the last DATA LOAD is `validFrom` of the flow's actual content
constraint, and one request gives it for all flows:
  https://sdmx.oecd.org/public/rest/contentconstraint/all/all/latest?detail=allstubs
The vintage is the version and that time (2026-12-24; before, the version alone: 746 of 1,443
flows had been loaded at OECD after our file was written, and all 26 public GDP growth
series had other values than OECD, 3,141 of them before 2025).
Re-pull only flows whose vintage moved (plus new flows, plus any flow whose last
run was partial/failed/empty/absent — OECD's resume-skip would otherwise freeze a
flow that failed its REF_AREA/COUNTERPART split forever).

Per changed flow: the WHOLE flow, because OECD revises old years
  <root>/rest/data/<AGENCY>,<ID>,<VER>/all?dimensionAtObservation=AllDimensions
Only the newest year (&startPeriod=<last_obs year>) is asked when our file holds more than
FULL_MAX_ROWS rows, or when the whole flow does not come. Such a flow is written into
_old_years_due.json at once and stays there until it has come whole: in a later pass, or through
the desktop lane, which says so in _lane_whole.json.
Merged into clean_full/oecd/<AGENCY>__<ID>.parquet
(series_key, obs_date, value, obs_status, time_raw).

series_key is ALREADY STABLE: it is the dimension columns strictly between DATAFLOW
and TIME_PERIOD, joined with '.', exactly as the existing parquet stores it. OECD's
LAST_UPDATE column sits AFTER TIME_PERIOD (an attribute), so it never entered the
key — no re-key needed for OECD (unlike eurostat).

Rate: no key (CC BY 4.0) but Cloudflare + an app-level download quota: HTTP 429
"exceeded number of requests" -> long cooldown; default a polite global interval.
"""
from __future__ import annotations

import csv
import datetime as _dt
import io
import json
import os
import xml.etree.ElementTree as ET

import pyarrow as pa

from ..base import Result
from ... import blob
from ...errors import DefinitiveError, TransientError
from . import _giant
from ._giant import http_get

DATAFLOW_URL = "https://sdmx.oecd.org/public/rest/dataflow/all/all/latest"
LOAD_TIMES_URL = "https://sdmx.oecd.org/public/rest/contentconstraint/all/all/latest?detail=allstubs"
DEFAULT_ROOT = "https://sdmx.oecd.org/public"
# A flow that OECD last loaded before this day keeps its version alone as vintage, as its state row has it, so
# it is not asked again. Our first full load was later (the oldest store files are of 2026-06-30).
LOADED_BEFORE = "2026-04-01"
# A flow with more stored rows is not asked in full: the body and the parsed rows are held in memory.
FULL_MAX_ROWS = 10_000_000
# A whole answer with fewer rows than this share of ours does not count as whole: it may be cut.
WHOLE_SHARE = 0.80
DUE_FILE, LANE_FILE = "_old_years_due.json", "_lane_whole.json"     # {flow: {"vintage", ...}} next to the data
CSV_ACCEPT = "application/vnd.sdmx.data+csv; charset=utf-8"
XML_ACCEPT = "application/vnd.sdmx.structure+xml;version=2.1"
RATE = 4.0       # OECD_MIN_INTERVAL default; quota-friendly
TIMEOUT = 900

NS = {
    "m": "http://www.sdmx.org/resources/sdmxml/schemas/v2_1/message",
    "s": "http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure",
    "c": "http://www.sdmx.org/resources/sdmxml/schemas/v2_1/common",
}

# columns that are never part of the OECD series key (mirror jobs/ingest_oecd.py NON_KEY)
_NON_KEY = {"TIME_PERIOD", "OBS_VALUE", "OBS_STATUS", "UNIT_MULT", "DECIMALS",
            "BASE_PER", "DATAFLOW"}


def fetch_catalog() -> dict:
    """Return {flow_key: {"vintage": ver, "filename": <AGENCY>__<ID>.parquet,
    "agency","id","version","root"}}. flow_key == filename stem so it matches the
    on-disk parquet 1:1 (the change-feed identity)."""
    raw = http_get(DATAFLOW_URL, XML_ACCEPT, 180, rate=RATE)
    if raw is None:
        return {}
    try:
        root = ET.fromstring(raw)
    except ET.ParseError as e:
        raise DefinitiveError(f"oecd dataflow catalogue XML parse error: {e}")
    loaded = _load_times()
    out = {}
    for df in root.iter("{%s}Dataflow" % NS["s"]):
        fid = df.get("id", "")
        ag = df.get("agencyID", "")
        ver = df.get("version", "1.0")
        if not fid or not ag:
            continue
        stem = (ag + "__" + fid).replace("/", "_").replace(":", "_")
        at = loaded.get((ag, fid), "")
        out[stem] = {"vintage": f"{ver} {at}" if at >= LOADED_BEFORE else ver, "filename": stem + ".parquet",
                     "agency": ag, "id": fid, "version": ver, "root": DEFAULT_ROOT}
    print(f"[oecd] flows without a load time (only a new version is seen): {sum(' ' not in m['vintage'] and (m['agency'], m['id']) not in loaded for m in out.values()):,}", flush=True)
    # The flows behind the public series first: the pass is capped, and on the desktop a stop can end it.
    import core.derive_csv  # noqa: F401,PLC0415 - puts clients/python on sys.path
    from econdl._resolve import _OECD_TEMPLATES                      # noqa: PLC0415
    first = {v[0][:-len(".parquet")] for v in _OECD_TEMPLATES.values()}
    return dict(sorted(out.items(), key=lambda kv: kv[0] not in first))


def _load_times() -> dict:
    """{(agency, flow id): time of OECD's last data load}. Without the list the pass ends as transient: with the
    versions alone, every flow would look changed now and again in every later pass."""
    raw = http_get(LOAD_TIMES_URL, XML_ACCEPT, 180, rate=RATE)
    if raw is None:
        raise TransientError("oecd: the list of load times (contentconstraint) was refused")
    try:
        root = ET.fromstring(raw)
    except ET.ParseError as e:
        raise TransientError(f"oecd: the list of load times is not XML: {e}")
    out: dict = {}
    for cc in root.iter("{%s}ContentConstraint" % NS["s"]):
        cid, at = cc.get("id", ""), cc.get("validFrom", "")
        if cc.get("type") == "Actual" and cid.startswith("CR_A_") and at:
            k = (cc.get("agencyID", ""), cid[len("CR_A_"):])
            out[k] = max(out.get(k, ""), at[:19])
    if not out:
        raise TransientError("oecd: the list of load times names no flow")
    return out


def _read_json(source_dir, name) -> dict:
    """{} when the file is not there. A file that cannot be read raises: an empty list must never replace it."""
    raw = blob.read_bytes(os.path.join(source_dir, name))
    return json.loads(raw.decode("utf-8")) if raw else {}


def _mark_due(source_dir, flow_id, vintage, why) -> None:
    """Written before the newest year is merged, so a kill cannot lose it."""
    due = _read_json(source_dir, DUE_FILE)
    first = (due.get(flow_id) or {}).get("since") or _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    due[flow_id] = {"vintage": vintage, "why": why, "since": first}
    blob.write_bytes_atomic(os.path.join(source_dir, DUE_FILE), json.dumps(due, sort_keys=True).encode("utf-8"))


def _take_lane(source_dir, catalog: dict) -> dict:
    """A flow whose present load the lane has read in whole is done: its state row says so before the pass selects."""
    try:
        lane = _read_json(source_dir, LANE_FILE)
    except Exception as e:                                           # noqa: BLE001 - its flows are then asked once more
        print(f"[oecd] {LANE_FILE} not read ({type(e).__name__})", flush=True)
        return catalog
    if not lane:
        return catalog
    state = _giant.load_state(source_dir)
    done = [f for f, w in lane.items() if f in catalog and catalog[f]["vintage"] == w.get("vintage")
            and ((state.get(f) or {}).get("status") != "ok" or state[f].get("vintage") != w["vintage"])]
    for f in done:
        old = {k: v for k, v in (state.get(f) or {}).items() if k in ("last_obs_date", "obs_count", "csv_owed")}
        state[f] = {**old, "status": "ok", "vintage": lane[f]["vintage"],
                    **{k: lane[f][k] for k in ("last_obs_date", "obs_count") if lane[f].get(k)}}
    if done:
        _giant.save_state(source_dir, state)
        print(f"[oecd] read in whole by the desktop lane, not asked again: {len(done)} {sorted(done)[:10]}", flush=True)
    return catalog


def _settle_due(source_dir, whole: dict) -> dict:
    """Takes out the flows that came whole and were merged, here (whole: {flow: vintage}) or in the lane. Returns what is left."""
    due = _read_json(source_dir, DUE_FILE)
    if not due:
        return due
    state, lane = _giant.load_state(source_dir), _read_json(source_dir, LANE_FILE)
    done = [f for f, d in due.items()
            if (state.get(f) or {}).get("status") == "ok" and whole.get(f) == state[f].get("vintage")
            or (lane.get(f) or {}).get("vintage") == d["vintage"]]
    if done:
        due = {f: d for f, d in due.items() if f not in done}
        blob.write_bytes_atomic(os.path.join(source_dir, DUE_FILE), json.dumps(due, sort_keys=True).encode("utf-8"))
    return due


# TIME_PERIOD values that are PLACEHOLDERS, not periods. These come from OECD itself — we did
# not fabricate them — but materialising them as dates puts observations 973 years in the future
# into a time-series store, where every freshness and staleness instrument reads them as real.
# Measured 2026-08-04 on the only two files that carry them:
#
#     DSD_REICO_VIZ@DF_SP   139,930 rows, 13,355 at 2999
#     DSD_SBRD@DF_SBRD      369,167 rows, 11,805 at 2999
#
# Dropping them loses no SERIES: every one of those 13,355 and 11,805 keys ALSO carries real
# dated observations, so this removes an appendix row per series, never a series. That check is
# load-bearing — had they been disjoint (a series existing ONLY at 2999) dropping would silently
# retire it, and this guard would have to gate the whole table instead.
#
# Eurostat's equivalent is '9999' paired with freq='NAP', and it is NOT resolved by this guard:
# there, entire tables are 9999-only (ENV_WAT_LTAA, TEN00001 — genuinely time-invariant
# "long-term annual average" tables), so dropping the rows empties the table, and an `empty`
# table holds a whole source at `partial`. That is a hosting decision, not a parser one. Task #91.
_PLACEHOLDER_PERIODS = {"2999", "9999"}


def _parse_period(p: str):
    """OECD SDMX TIME_PERIOD -> date (annual YYYY -> Dec 31, matches existing parquet).

    Returns None for a placeholder period, which drops that observation.
    """
    p = (p or "").strip()
    if not p or p in _PLACEHOLDER_PERIODS:
        return None
    try:
        if len(p) == 4 and p.isdigit():
            return _dt.date(int(p), 12, 31)
        if len(p) == 7 and p[4] == "-":
            if p[5] == "Q":
                return _dt.date(int(p[:4]), (int(p[6]) - 1) * 3 + 1, 1)
            if p[5] == "S":
                return _dt.date(int(p[:4]), 1 if p[6] == "1" else 7, 1)
            if p[5:].isdigit():
                return _dt.date(int(p[:4]), int(p[5:]), 1)
        if len(p) == 8 and p[4] == "-" and p[6] == "W":
            return _dt.date.fromisocalendar(int(p[:4]), int(p[7:]), 1)
        if len(p) == 10 and p[4] == "-" and p[7] == "-":
            return _dt.date.fromisoformat(p)
    except Exception:
        return None
    return None


def _parse_csv(content: bytes):
    """Parse OECD SDMX-CSV (dimensionAtObservation=AllDimensions).
    series_key = columns strictly between DATAFLOW(0) and TIME_PERIOD, joined '.'.
    Returns (keys, dates, vals, statuses, raws) or (None,...) on a structural body."""
    text = content.decode("utf-8", errors="replace")
    reader = csv.reader(io.StringIO(text))
    try:
        header = next(reader)
    except StopIteration:
        return None, None, None, None, None
    # OECD HAS TWO FORMS OF THE SAME ANSWER (2026-12-24): a whole flow can come with labels, the header as
    # "FREQ: Frequency of observation" and the cells as "Q: Quarterly", for the same request headers. Only the codes
    # are read; without this the flow looked as if it had no TIME_PERIOD.
    if any(": " in h for h in header):
        header = [h.split(":", 1)[0].strip() for h in header]

        def code(cell):
            return cell.split(": ", 1)[0]
    else:
        def code(cell):
            return cell
    try:
        ti = header.index("TIME_PERIOD")
        vi = header.index("OBS_VALUE")
    except ValueError:
        return None, None, None, None, None
    si = header.index("OBS_STATUS") if "OBS_STATUS" in header else -1
    dim_idx = [i for i in range(1, ti)]  # between DATAFLOW(0) and TIME_PERIOD
    keys, dates, vals, statuses, raws = [], [], [], [], []
    for row in reader:
        if len(row) <= max(ti, vi):
            continue
        raw_v = row[vi].strip()
        if not raw_v or raw_v in ("NaN", "nan", "NA", "N/A", ".", "...", ":"):
            continue
        try:
            v = float(raw_v)
        except ValueError:
            continue
        praw = code(row[ti]).strip()
        d = _parse_period(praw)
        if d is None:
            continue
        keys.append(".".join(code(row[i]) for i in dim_idx))
        dates.append(d)
        vals.append(v)
        statuses.append(code(row[si]) if 0 <= si < len(row) else "")
        raws.append(praw)
    return keys, dates, vals, statuses, raws


def _since_param(since: str | None) -> str:
    if not since:
        return ""
    try:
        d = since if isinstance(since, _dt.date) else _dt.date.fromisoformat(str(since)[:10])
    except Exception:
        return ""
    return f"&startPeriod={d.year:04d}"


def _fetch(source_dir, tail_only: list, whole: dict):
    """fetch_flow for run_giant: the whole flow, or its newest year (see the module text)."""
    def fetch(flow_id, meta, since, session):
        rows = blob.row_count(os.path.join(source_dir, meta["filename"])) if since else 0
        if not since:
            return fetch_flow(flow_id, meta, None, session)
        if rows > FULL_MAX_ROWS:
            tail_only.append(f"{flow_id} ({rows:,} rows)")
            _mark_due(source_dir, flow_id, meta["vintage"], f"{rows:,} rows")
            return fetch_flow(flow_id, meta, since, session)
        try:
            table, status = fetch_flow(flow_id, {**meta, "retries": 2}, None, session)
            why = status
        except TransientError as e:
            status, why = "transient", str(e)[-60:]
        if status == "ok" and table.num_rows < WHOLE_SHARE * rows:
            tail_only.append(f"{flow_id} (the whole answer has {table.num_rows:,} rows, our file {rows:,})")
            _mark_due(source_dir, flow_id, meta["vintage"], f"the whole answer has {table.num_rows:,} rows, our file {rows:,}")
            return table, status
        if status == "ok":
            whole[flow_id] = meta["vintage"]
        if status != "transient":
            return table, status
        table, status = fetch_flow(flow_id, {**meta, "retries": 2}, since, session)
        if status in ("ok", "empty"):
            # The newest year is merged. The vintage that run_giant stores is not the one of the catalogue, so a
            # later pass selects the flow again and asks for the whole of it.
            _mark_due(source_dir, flow_id, meta["vintage"], f"whole flow not received: {why}")
            meta["vintage"] = f"{meta['vintage']} newest year only"
            tail_only.append(f"{flow_id} (whole flow not received: {why})")
        return table, status
    return fetch


def fetch_flow(flow_id, meta, since, session):
    url = (f"{meta['root']}/rest/data/"
           f"{meta['agency']},{meta['id']},{meta['version']}/all"
           f"?dimensionAtObservation=AllDimensions" + _since_param(since))
    seen: dict = {}
    content = http_get(url, CSV_ACCEPT, TIMEOUT, retries=meta.get("retries", 4), rate=RATE, session=session, seen=seen)
    if content is None:
        # Hard failure on /all. The full ingest falls back to REF_AREA/COUNTERPART
        # splitting for giant flows; here we mark transient so the flow is reselected
        # (a split-fetch path can be added without changing the contract).
        return {"why": f"HTTP {seen.get('status')} for version {meta['version']}"}, "transient"
    head = content[:64].lstrip()
    if head.startswith(b"<"):
        # XML body where CSV expected -> structural error doc.
        return None, "structural"
    keys, dates, vals, statuses, raws = _parse_csv(content)
    if keys is None:
        if len(content) <= 200:
            return None, "empty"
        # WHY did the parse refuse? A readable CSV header WITHOUT a TIME_PERIOD column is not
        # a break — it is a dataset whose DSD declares no SDMX TimeDimension (60 such flows,
        # verified against the publisher's own DSDs 2026-08-30, 18/18 with controls; R523).
        # Distinguishing here lets run_giant apply abs.py's predicate: never-had-rows =>
        # outside the series model; previously-had-rows => a genuine structural break.
        try:
            header = [h.split(": ", 1)[0].strip() for h in next(csv.reader(io.StringIO(
                content.decode("utf-8", errors="replace").split("\n", 1)[0])))]
        except (StopIteration, csv.Error):
            header = []
        # HARDENED (review finding 1): the body must PROVE it is an SDMX-CSV export before
        # the no-TimeDimension verdict applies — a 200 whose body is plain text or JSON
        # error prose also "parses" into a header without TIME_PERIOD, and on a storeless
        # flow that would park a transient outage until the publisher bumps the version,
        # possibly years, silently. Every genuine export starts DATAFLOW and carries
        # OBS_VALUE (verified on raw exports); anything else falls STRUCTURAL — loud, the
        # correct error direction.
        is_sdmx_csv = bool(header) and (header[0] == "DATAFLOW" or "OBS_VALUE" in header)
        if is_sdmx_csv and "TIME_PERIOD" not in header:
            return None, "no_time_dimension"
        return None, "structural"
    if not keys:
        return None, "empty"
    table = pa.table({
        "series_key": pa.array(keys, pa.string()),
        "obs_date": pa.array(dates, pa.date32()),
        "value": pa.array(vals, pa.float64()),
        "obs_status": pa.array(statuses, pa.string()),
        "time_raw": pa.array(raws, pa.string()),
    })
    return table, "ok"


# Save the per-flow sidecar after EVERY flow. eurostat saves every 10 of its ~400 short CI flows;
# oecd's flows are long (the largest 25-flow block in the desktop logs took 75.6 min) and the pass is
# ended by run_local_heavy.ps1's HARD STOP (taskkill), which skips every end-of-run save. With a
# save per flow a kill loses only the flow in flight.
CHECKPOINT_EVERY = 1

# The parser version the retry slice records on a row (_giant._too_big_rearmed reads it only for a
# `too_big` row). oecd has no row ceiling (`ceiling: None`), so fetch_flow never books `too_big`; the
# value is kept so a later ceiling has a version to compare. Bump it when _parse_csv changes.
PARSE_VERSION = "oecd-csv-1"


def update(unit, since) -> Result:
    """RESUMABLE (2026-10-29): eurostat's four run_giant opt-ins, plus owed_marks and per-flow timing lines.

      checkpoint_every  - the sidecar (_giant_state.json) is saved between flows, so a pass the HARD STOP
                          kills keeps every finished flow's vintage, and a later pass selects only the
                          flows it did not finish (R273: written where an interrupted run reaches it).
                          Before, save_state ran once after the loop and a kill lost all of it.
      bounded_merge     - each flow merges through merge.merge_and_write_bounded: the peak does not grow
                          with the stored file (OECD.STI.PIE__DSD_TIVA_FDVA@DF_FDVA holds 1,792,000,000
                          rows, >125 GB decoded; registry note). Requires checkpoint_every.
      report_changed_flows - the merge-measured changed flows ride on Result.changed_keys; the
                          orchestrator maps a changed flow to the catalogue ids the resolver serves from
                          that flow's file (orchestrate._oecd_index, the inverse of
                          econdl._resolve._OECD_TEMPLATES), and the registry declares
                          `catalog_scope: subset`. A capped pass that merged a change and left fresh
                          flows beyond the cap is due at the next run (_giant's capped rule); a
                          structural flow no longer drops the changed set.
      flow_log          - one start and one done line per flow, so a later replay can bound one flow's
                          time (before: only the 25-flow progress blocks; no line covered the 1.79B-row
                          flow, R244).
      retry_slice       - each flow's attempt is written into its row before the fetch and saved (also
                          before flow 1), so a flow that a kill ends in flight reads as FAILED to every
                          later pass and comes back only through the backed-off retry slice (12 h, 24 h, ... up
                          to 16 d), instead of heading every later pass (the R313 wedge). A pass never
                          reads ok while failed flows wait; their note names the flows that keep
                          outlasting the limit. Structural flows back off the same way.
      owed_marks        - a flow merged with a change and then lost to a kill (its checkpoint saved
                          the new vintage, the CSV step never ran) is carried into each later pass's
                          changed set from its sidecar mark, until a pass hands it to the CSV step.
    oecd is NOT on any clocked list: no unit clock exists on Windows, and no per-flow bound is measured."""
    tail_only, whole = [], {}
    source_dir = (unit.out_paths or [""])[0]
    try:
        return _run(source_dir, unit, tail_only, whole)
    finally:
        print(f"[oecd] flows asked for their newest year only, old years not renewed: {len(tail_only):,} "
              f"{tail_only[:30]}", flush=True)
        try:
            due = _settle_due(source_dir, whole)
            print(f"[oecd] old years due, all passes together ({DUE_FILE}): {len(due):,} {sorted(due)[:30]}", flush=True)
        except Exception as e:                                       # noqa: BLE001 - the marks stay; the next pass settles them
            print(f"[oecd] {DUE_FILE} not settled ({type(e).__name__}: {str(e)[:120]})", flush=True)


def _run(source_dir, unit, tail_only, whole) -> Result:
    return _giant.run_giant(
        unit, source="oecd",
        fetch_catalog=lambda: _take_lane(source_dir, fetch_catalog()), fetch_flow=_fetch(source_dir, tail_only, whole),
        csv_accept=CSV_ACCEPT, rate=RATE, timeout=TIMEOUT,
        report_changed_flows=True, bounded_merge=True,
        checkpoint_every=CHECKPOINT_EVERY, flow_log=True,
        retry_slice={"ceiling": None, "parser": PARSE_VERSION}, owed_marks=True)


def current_vintage(unit) -> str | None:
    cat = fetch_catalog()
    return _giant._catalog_token(cat) if cat else None
