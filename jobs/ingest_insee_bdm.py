#!/usr/bin/env python3
"""INSEE BDM (Banque de Donnees Macroeconomiques) full ingest.

150,000+ French macroeconomic time series. No API key required.
API: https://api.insee.fr/series/BDM/V1 (SDMX 2.1 StructureSpecific format)

Strategy:
1. Get all categorisations -> extract distinct Dataflow IDs (388 entries -> ~100 unique flows)
2. For each dataflow: fetch all observations using data/SERIES_BDM/{FLOW_ID}
3. Write one Parquet per dataflow to data/clean_full/insee_bdm/

License: Licence Ouverte / Open Licence 2.0 — commercial redistribution OK.
Attribution: Source: INSEE BDM (Licence Ouverte 2.0) www.insee.fr

Run: python jobs/ingest_insee_bdm.py [--dry]
     python jobs/ingest_insee_bdm.py --frequencies [--dry]
         keeps the frequency that INSEE states for each series in _frequencies.json beside the data. It asks for
         the keys of the series only (no observations), one request for each flow, and writes no parquet file.
         It writes only after the switch to the own server (core/cutover.py) and from the live checkout: a list that is
         made before goes to a store that is not copied by name. It takes the writer lock for the write at the end only, and
         waits for it up to 30 minutes; then the answers are lost. An update can hold the lock for hours, so start it
         when no update runs. With --dry it writes nothing and runs at any time.
"""
from __future__ import annotations
import datetime as dt, os, re, sys, time
import xml.etree.ElementTree as ET
import pyarrow as pa, pyarrow.parquet as pq
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # derived, never hardcoded
sys.path.insert(0, ROOT)

OUT = os.path.join(ROOT, "data", "clean_full", "insee_bdm")
BASE = "https://api.insee.fr/series/BDM/V1"
UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com", "Accept": "application/xml"}

SCHEMA = pa.schema([
    ("idbank", pa.string()), ("obs_date", pa.date32()),
    ("value", pa.float64()), ("dataflow", pa.string()),
])


def log(m): print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)


def get_xml(url, timeout=120):
    for attempt in range(4):
        try:
            r = requests.get(url, headers=UA, timeout=timeout)
            if r.status_code == 200: return ET.fromstring(r.content)
            if r.status_code == 429: time.sleep(30*(attempt+1)); continue
            log(f"  HTTP {r.status_code} {url[-60:]}"); return None
        except Exception as e:
            log(f"  ERR {e}"); time.sleep(5*(attempt+1))
    return None


def parse_period(s):
    s = (s or "").strip()
    try:
        if re.match(r'\d{4}-Q\d', s):
            y, q = s.split("-Q"); return dt.date(int(y), (int(q)-1)*3+1, 1)
        # SEMESTERS AND BIMESTERS, period-start like Q above. Measured 2026-08-08: the two BDM
        # flows absent from our store (ENQ-CONJ-COM-GROS, ENQ-CONJ-TRES-IND) publish ONLY these
        # frequencies — 199,558 '####-B#' obs and 11,388 '####-S#' obs, exhaustively enumerated
        # from the live payloads — so every observation parsed to None and both flows ingested
        # as "0 obs" while the API served them fine. S1->Jan, S2->Jul; B1->Jan .. B6->Nov.
        if re.match(r'\d{4}-S[12]$', s):
            y, h = s.split("-S"); return dt.date(int(y), (int(h)-1)*6+1, 1)
        if re.match(r'\d{4}-B[1-6]$', s):
            y, b = s.split("-B"); return dt.date(int(y), (int(b)-1)*2+1, 1)
        if re.match(r'\d{4}-\d{2}$', s): return dt.date(int(s[:4]), int(s[5:7]), 1)
        if re.match(r'\d{4}$', s): return dt.date(int(s), 12, 31)
        if re.match(r'\d{4}-\d{2}-\d{2}', s): return dt.date.fromisoformat(s[:10])
    except (ValueError, KeyError): pass
    return None


def get_dataflows():
    """Return list of (flow_id, flow_name) from the BDM dataflow endpoint.
    Correct URL: /dataflow/all/all/latest returns all 243 BDM dataflows.
    """
    root = get_xml(f"{BASE}/dataflow/all/all/latest", timeout=60)
    if root is None: return []
    flows = []
    seen = set()
    for e in root.iter():
        if e.tag.split("}")[-1] == "Dataflow":
            fid = e.get("id", "")
            if not fid or fid == "SERIES_BDM" or fid in seen:
                continue
            seen.add(fid)
            nm = ""
            for ch in e:
                local = ch.tag.split("}")[-1]
                lang = ch.get("{http://www.w3.org/XML/1998/namespace}lang", "")
                if local == "Name" and lang == "fr":
                    nm = ch.text or ""
                    break
            flows.append((fid, nm))
    return flows


def ingest_flow(flow_id, dry):
    out_path = os.path.join(OUT, f"{flow_id}.parquet")
    if os.path.exists(out_path):
        n = pq.read_metadata(out_path).num_rows
        log(f"  {flow_id}: skip ({n:,} rows)"); return n

    # BDM dataflows are accessed via /data/{FLOW_ID} (not /data/SERIES_BDM/{FLOW_ID})
    root = get_xml(f"{BASE}/data/{flow_id}")
    if root is None: return 0

    idbanks, obs_dates, values, flows = [], [], [], []
    n_series = 0
    for elem in root.iter():
        local = elem.tag.split("}")[-1] if "}" in elem.tag else elem.tag
        if local == "Series":
            idbank = elem.get("IDBANK", "")
            if not idbank: continue
            n_series += 1
            for obs in elem:
                ol = obs.tag.split("}")[-1] if "}" in obs.tag else obs.tag
                if ol == "Obs":
                    d = parse_period(obs.get("TIME_PERIOD", ""))
                    ov = obs.get("OBS_VALUE", "")
                    if d and ov:
                        try:
                            idbanks.append(idbank); obs_dates.append(d)
                            values.append(float(ov)); flows.append(flow_id)
                        except (ValueError, TypeError): pass

    if not idbanks:
        log(f"  {flow_id}: 0 obs"); return 0
    if dry:
        log(f"  {flow_id}: DRY {len(idbanks):,} obs / {n_series} series"); return len(idbanks)

    tbl = pa.table({"idbank": pa.array(idbanks, pa.string()),
                    "obs_date": pa.array(obs_dates, pa.date32()),
                    "value": pa.array(values, pa.float64()),
                    "dataflow": pa.array(flows, pa.string())})
    pq.write_table(tbl, out_path, compression="zstd")
    n = pq.read_metadata(out_path).num_rows
    log(f"  {flow_id}: {n:,} obs / {n_series} series"); return n


KEYS_PAUSE = 2.5     # seconds between two requests for keys
LOCK_TRIES, LOCK_PAUSE = 31, 60     # an update can hold the writer lock when the answers are ready


def keep_stated_frequencies(dry) -> int:
    """Returns 0 when every flow answered and no series has two letters. What went wrong is named, the rest is kept.

    Two kinds of flow hold none of our series and are only counted, unless we store a file for them:
      * "no IDBANK": the answer has series, but in a structure of the IMF or the OECD, without an IDBANK (CGD and
        STES_COLLECT on 2026-12-23);
      * "no records": 404 without the words that mean a withdrawn flow."""
    from core import cutover
    from updater import blob, config
    out_dir = config.source_dir("insee_bdm")
    backend = os.environ.get("AQUEDUCT_BACKEND", "local").strip().lower()
    log(f"backend {backend}, list {out_dir}")
    if dry:
        log("--dry: nothing is written")
        return _ask_for_frequencies(out_dir, dry)
    if not cutover.is_cut_over():
        log("REFUSED: the switch to the own server is not done on this machine. Run it after that; --dry works now.")
        return 2
    if backend == "r2":
        log("REFUSED: AQUEDUCT_BACKEND is r2, and nothing writes there after the switch.")
        return 2
    blob.refuse_unless_live_checkout("ingest_insee_bdm --frequencies")
    return _ask_for_frequencies(out_dir, dry)


def _write_under_the_lock(write):
    """Call ``write`` with the writer lock. The lock itself never waits, and an update can hold it: try again."""
    from core import catalog_path, cutover
    for n in range(1, LOCK_TRIES + 1):
        try:
            with catalog_path.write_session():
                return write()
        except cutover.WriterLockHeld as e:                   # any other refusal is final: raised at once
            if n == LOCK_TRIES:
                raise
            log(f"  try {n} of {LOCK_TRIES}: {e}")
            time.sleep(LOCK_PAUSE)


def _ask_for_frequencies(out_dir, dry) -> int:
    from updater import blob
    from updater.errors import DefinitiveError, TransientError
    from updater.strategies.fetchers import insee_bdm as F

    flows = get_dataflows()
    if not flows:
        log("no list of dataflows: nothing asked, nothing written"); return 1
    stated, differ, missing = {}, {}, []
    not_ours = {"no IDBANK": [], "no records": []}

    def none_of_ours(fid, kind):
        if blob.exists(os.path.join(out_dir, f"{fid}.parquet")):
            missing.append(f"{fid}: {kind}, but we store this flow")
        else:
            not_ours[kind].append(fid)

    streak = F.TransientStreak()
    with requests.Session() as sess:
        for i, (fid, _) in enumerate(flows, 1):
            if streak.tripped:
                missing.append(f"{fid}: not asked, INSEE is refusing"); continue
            time.sleep(KEYS_PAUSE)
            try:
                root = F._get_xml(sess, f"{BASE}/data/{fid}?detail=serieskeysonly")
            except TransientError as e:
                streak.fail(); missing.append(f"{fid}: {str(e)[-80:]}"); continue
            except DefinitiveError as e:
                missing.append(f"{fid}: {str(e)[-80:]}"); continue
            streak.ok()
            if isinstance(root, tuple):
                if root[0] == "NOT_FOUND" and not F._is_withdrawal_404(root[1]):
                    none_of_ours(fid, "no records")
                else:
                    missing.append(f"{fid}: {root[0]} {root[1][:60]}")
                continue
            pairs = F._series_frequencies(root)
            if not pairs:
                none_of_ours(fid, "no IDBANK"); continue
            silent = sum(not freq for _, freq in pairs)
            if silent:
                missing.append(f"{fid}: {silent:,} of {len(pairs):,} series state no frequency")
            F.add_stated(stated, differ, pairs)
            log(f"[{i}/{len(flows)}] {fid}: {len(pairs):,} series")
    count = {}
    for k, v in stated.items():
        if k not in differ:
            word = F.FREQUENCY_WORDS.get(v, f"unknown letter {v}")
            count[word] = count.get(word, 0) + 1
    log(f"{len(stated):,} series state a frequency: {count}")
    if differ: log(f"  {F.differ_text(differ)}")
    for kind, fids in not_ours.items(): log(f"  {len(fids)} flows with {kind}, not stored by us: {' '.join(fids)}")
    for m in missing: log(f"  NOT KEPT {m}")
    if stated and not dry:
        # keep_frequencies reads the list again, now under the lock: what an update added in the meantime stays.
        # Only when every flow answered can this run end an old disagreement.
        log(str(_write_under_the_lock(lambda: F.keep_frequencies(out_dir, stated, differ, settle=not missing))))
    return 1 if missing or differ or not stated else 0


def main():
    dry = "--dry" in sys.argv
    if "--frequencies" in sys.argv:
        return keep_stated_frequencies(dry)
    os.makedirs(OUT, exist_ok=True)
    log("Enumerating BDM dataflows via categorisation...")
    flows = get_dataflows()
    log(f"Found {len(flows)} unique dataflows")
    total = 0
    for i, (fid, fname) in enumerate(flows, 1):
        log(f"[{i}/{len(flows)}] {fid}: {fname[:40]}")
        total += ingest_flow(fid, dry)
        time.sleep(0.5)
    log(f"DONE: {total:,} BDM observations across {len(flows)} dataflows")


if __name__ == "__main__":
    sys.exit(main())
