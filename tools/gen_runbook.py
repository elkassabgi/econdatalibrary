"""Generate the per-source RUNBOOK — one file per database, from GROUND TRUTH only.

WHY THIS EXISTS. When a source stops updating, the next person (or the next Claude session)
needs to know, without re-deriving it: what this source is, where its data lives, how it fetches,
what its current state actually says, which failure modes it has ALREADY had, and the exact
commands to diagnose and repair it. That knowledge existed in three places that do not survive —
a session transcript, an in-session task list, and one engineer's head.

EVERY FACT HERE IS READ FROM THE SYSTEM, NEVER TYPED. That is the whole design constraint:

    identity / strategy / cadence / adapter notes  <- updater/registry.yaml
    live status, last error, last success          <- data/_aqueduct/state.db
    catalogued series                              <- data/catalog.db
    served?                                        <- api/worker/src/util.ts
    how it works                                   <- the fetcher module's own docstring
    licence                                        <- DATABASE_LICENSES_VERBATIM.md
    known failures + repairs                       <- .claude/MISTAKES.md (by source mention)

A hand-written runbook rots the moment someone changes a fetcher. A generated one is re-runnable:
`python tools/gen_runbook.py` and it is current again. Where a fact is genuinely unknown the file
says NOT ESTABLISHED rather than guessing — a runbook that invents a repair is worse than none.

    python tools/gen_runbook.py                 # write docs/runbook/*.md + index
    python tools/gen_runbook.py --source cso    # one source, to stdout
    python tools/gen_runbook.py --with-store    # also count store rows (SLOW: a GET per file)
"""
from __future__ import annotations
import argparse
import datetime as dt
import json
import os
import re
import sqlite3
import sys
import textwrap

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import yaml                                                    # noqa: E402
from updater import config                                     # noqa: E402
from updater.error_text import no_request_query                # noqa: E402

OUT_DIR = os.path.join(ROOT, "docs", "runbook")
LEDGER = r"D:\research\hfdatalibrary\.claude\MISTAKES.md"
UTIL_TS = os.path.join(ROOT, "api", "worker", "src", "util.ts")
LICENCES = os.path.join(ROOT, "DATABASE_LICENSES_VERBATIM.md")
# The ONLY sanctioned way for a person to run one cloud source: a manual dispatch THROUGH
# tools/econ_dispatch.py (rule M, its docstring): it waits for an empty concurrency group, a free
# lock and no desktop pass before it sends. A bare `gh workflow run` bypasses rule M, and a local
# `updater.run` writes outside CI's state lineage (R340, R406 failure class G).
DISPATCH_WORKFLOW = "updater-daily.yml"
DISPATCH_CMD = f"python tools/econ_dispatch.py manual --workflow {DISPATCH_WORKFLOW}"


def refresh_commands(sid, e):
    """Steps 2 and 3 of a runbook's diagnose block: the dry check and the forced run.

    A cloud source: a manual dispatch through tools/econ_dispatch.py (rule M). A `run_location: local` source: the desktop
    pass (tools/run_local_heavy.ps1), which pulls state, runs and pushes it back under the
    writer gate. A CI dispatch of a local-routed source is wrong: an explicit source overrides
    the routing (orchestrate.py), and these sources need more memory than a 16 GB runner has.
    Neither branch prints a bare local `updater.run`."""
    if (e or {}).get("run_location") == "local":
        return [
            "#    -WhatIf only confirms the desktop pass routes this source; it does not run the due-check.",
            f"powershell -File tools\\run_local_heavy.ps1 -Only {sid} -WhatIf",
            "",
            "# 3. Run it for real and READ THE REASON. Failures name themselves now.",
            "#    This source is run_location: local - the desktop pass, never a CI dispatch",
            "#    (too big for a 16 GB runner) and never a bare local updater run (R340, R406).",
            f"powershell -File tools\\run_local_heavy.ps1 -Only {sid} -Force",
        ]
    return [
        f"{DISPATCH_CMD} --source {sid} --manual-dry-run",
        "",
        "# 3. Run it for real and READ THE REASON. Failures name themselves now.",
        "#    A manual dispatch through econ_dispatch.py (rule M) - never a bare gh workflow run",
        "#    and never a local updater run, which writes outside CI's state lineage (R340, R406).",
        f"{DISPATCH_CMD} --source {sid} --force",
    ]


# ---------------------------------------------------------------- ground-truth readers
def load_registry():
    d = yaml.safe_load(open(os.path.join(ROOT, "updater", "registry.yaml"), encoding="utf-8"))
    es = d["sources"] if isinstance(d, dict) and "sources" in d else d
    es = es if isinstance(es, list) else list(es.values())
    return {(e.get("id") or e.get("source_id")): e for e in es}


def load_state():
    """{source_id: [row, ...]} from unit_state, plus the last few runs."""
    out, runs = {}, {}
    try:
        con = sqlite3.connect(f"file:{config.STATE_DB}?mode=ro", uri=True, timeout=120)  # plain-open: the updater's state.db, read-only
    except Exception:
        return out, runs
    try:
        for r in con.execute(
                "SELECT source_id, unit_id, status, last_success_utc, last_attempt_utc, "
                "obs_count, last_obs_date, last_error, upstream_vintage FROM unit_state"):
            out.setdefault(r[0], []).append(dict(
                unit=r[1], status=r[2], last_success=r[3], last_attempt=r[4],
                obs=r[5], last_obs=r[6], error=no_request_query(r[7]), vintage=r[8]))
        for r in con.execute(
                "SELECT source_id, ts_utc, status, obs, dur_s, note FROM runs "
                "ORDER BY ts_utc DESC"):
            runs.setdefault(r[0], [])
            if len(runs[r[0]]) < 5:
                runs[r[0]].append(dict(ts=r[1], status=r[2], obs=r[3], dur=r[4], note=no_request_query(r[5])))
    except Exception:
        pass
    con.close()
    return out, runs


def load_catalog_counts():
    """{source_id: catalogued series} — range scan per source, uses the PK index."""
    out = {}
    from core import catalog_path                                    # noqa: PLC0415 - plan step 1
    if not os.path.exists(catalog_path.catalog_path()):
        return out
    try:
        con = catalog_path.connect(timeout=300)                      # read-only
        for (sid,) in con.execute(
                "SELECT DISTINCT substr(series_id,1,instr(series_id,':')-1) FROM series"):
            if sid:
                out[sid] = con.execute(
                    "SELECT COUNT(*) FROM series WHERE series_id>=? AND series_id<?",
                    (sid + ":", sid + ";")).fetchone()[0]
        con.close()
    except Exception:
        pass
    return out


def load_served():
    """source ids listed in the worker's resolvable set.

    COPIED FROM tools/audit_schedule_coverage.supported_sources() — the production accessor
    (R276: copy the accessor that already reads the structure). The previous regex here,
    `^\\s*"id",\\s*$`, matched only lines holding EXACTLY ONE quoted id, so every source on a
    packed line ("imf_bop", "imf_cdis", "imf_cpis", "imf_dot",) read as NOT SERVED in its
    runbook page — the tool that anchors the per-source 5-reads was lying about served-ness
    (found 2026-08-05 when imf_dot's page contradicted the live /v1/sources). Two tools, one
    structure, two parsers is the R333 drift class; this keeps the logic identical by
    construction: scope to the SUPPORTED_SOURCES array, strip comments FIRST (R137 — the
    array is heavily commented and prose contains quoted-looking words), then harvest every
    quoted token.
    """
    try:
        ts = open(UTIL_TS, encoding="utf-8").read()
    except Exception:
        return set()
    m = re.search(r"SUPPORTED_SOURCES\s*:\s*readonly\s+string\[\]\s*=\s*\[(.*?)\]\s*;",
                  ts, re.S)
    if not m:
        return set()
    body = re.sub(r"//[^\n]*", "", m.group(1))
    body = re.sub(r"/\*.*?\*/", "", body, flags=re.S)
    return set(re.findall(r'"([^"]+)"', body))


def fetcher_doc(sid):
    """(path, docstring) for the source's fetcher module, or (None, None)."""
    p = os.path.join(ROOT, "updater", "strategies", "fetchers", f"{sid}.py")
    if not os.path.exists(p):
        return None, None
    src = open(p, encoding="utf-8").read()
    m = re.match(r'\s*(?:from __future__[^\n]*\n)?\s*"""(.*?)"""', src, re.S)
    return os.path.relpath(p, ROOT).replace(os.sep, "/"), (m.group(1).strip() if m else None)


def ledger_hits(sid):
    """Ledger entries whose body mentions this source. The repair history, in its own words."""
    try:
        txt = open(LEDGER, encoding="utf-8", errors="replace").read()
    except Exception:
        return []
    hits = []
    for m in re.finditer(r"^### (R\d+) — (.*?)$", txt, re.M):
        start = m.end()
        nxt = re.search(r"^### R\d+ — ", txt[start:], re.M)
        body = txt[start:start + (nxt.start() if nxt else 4000)]
        # CASE-INSENSITIVE, and that is not a nicety. Ledger entries name publishers the way
        # people write them — "SCB", "ONS", "BIS", "OECD" — while source ids are lowercase.
        # R331 is entirely about scb, mentions it five times as "SCB", and appeared on ZERO
        # runbook pages: the one page whose reader most needs it did not carry it. Same shape as
        # R328 (I wrote sixteen entries and updated the read-path zero times) — an entry nobody
        # can reach is an entry nobody wrote.
        if re.search(rf"\b{re.escape(sid)}\b", body, re.I):
            hits.append((m.group(1), m.group(2).strip()))
    return hits


def load_findings():
    """Per-source root causes from the 2026-08-04 unfetchable audit (29 agents, each finding
    adversarially challenged). Stored as JSON beside the runbook so it is regenerable and
    committed, rather than stranded in a workflow journal that does not survive the session."""
    p = os.path.join(OUT_DIR, "_findings.json")
    try:
        d = json.load(open(p, encoding="utf-8"))
    except Exception:                                         # noqa: BLE001
        return {}, ""
    raw = d.get("sources", {})
    out = {}
    for k, v in raw.items():
        # a key may name a GROUP ("abs-ecb-ssb", "small-batch: ember, idb, ...") - attach it to
        # every source it covers, so each page carries its own diagnosis
        ids = re.findall(r"[a-z][a-z0-9_]{2,}", k.split("(")[0])
        for sid in ids or [k]:
            if sid in ("small", "batch", "whole", "updater", "audit"):
                continue
            out.setdefault(sid, (k, v))
    return out, d.get("audit", "")


def licence_line(sid):
    try:
        txt = open(LICENCES, encoding="utf-8").read()
    except Exception:
        return None
    for line in txt.splitlines():
        if re.match(rf"^\|\s*\**{re.escape(sid)}\**\s*\|", line):
            return line.strip()
    return None


# ---------------------------------------------------------------- rendering
def _fmt(v, dash="—"):
    return dash if v in (None, "", [], {}) else v


def store_frontier(sid, reg):
    """(files, frontier, observed_max) from LOCAL parquet footers, or (None, None, None).

    Footer statistics only — one read per file, no rows — so this is affordable across every
    source. `frontier` is the furthest period held INCLUDING projections; `observed_max` is the
    furthest period that is not in the future. Showing both next to the state's claim is what
    turns a confusing number into a diagnosis: cso's state says last_obs_date 5630-12-31 while
    its store frontier is 2057-12-31, so the 5630 is a stale artifact and NOT in the data —
    a distinction that cost real time to work out by hand (R327).

    LOCAL, and that is a real limitation: under AQUEDUCT_BACKEND=r2 this directory is only a
    scratch mirror of the last run, so for a cloud source these numbers can UNDER-report. The
    file count is printed so the gap is visible rather than assumed (same caveat the
    impossible-dates audit carries).
    """
    import glob
    import pyarrow.parquet as pq
    d = os.path.join(ROOT, "data", "clean_full", (reg.get(sid, {}) or {}).get("out_dir") or sid)
    if not os.path.isdir(d):
        return None, None, None
    files = glob.glob(os.path.join(d, "**", "*.parquet"), recursive=True)
    files = [f for f in files if not os.path.basename(f).startswith("_")]
    if not files:
        return 0, None, None
    today = dt.date.today().isoformat()
    hi = obs = None
    for f in files:
        try:
            md = pq.read_metadata(f)
            names = md.schema.names
            if "obs_date" not in names:
                continue
            i = names.index("obs_date")
            for rg in range(md.num_row_groups):
                st = md.row_group(rg).column(i).statistics
                if st is None or st.max is None:
                    continue
                v = str(st.max)[:10]
                if hi is None or v > hi:
                    hi = v
                if v <= today and (obs is None or v > obs):
                    obs = v
        except Exception:                                     # noqa: BLE001
            continue
    return len(files), hi, obs


_DISCONTINUED = []


def discontinued_ids() -> set:
    """Source ids listed in updater/discontinued.yaml (archival copies, served frozen, no fetcher).

    WHY (AR-355, 2026-10-20). This generator never read that file, so a source with no registry entry fell to the
    `run_location` default and its page said "runs where: cloud (GitHub Actions)" - untrue for every archival
    source (unctad_trademerchgr's page said it after its registry entry and fetcher were removed). The SAME reader
    as the freshness sync (core.sync_state_d1._discontinued_ids), so the two never disagree; an unreadable file
    stops the run there too. Read once per process."""
    if not _DISCONTINUED:
        from core.sync_state_d1 import _discontinued_ids               # noqa: PLC0415
        _DISCONTINUED.append(_discontinued_ids())
    return _DISCONTINUED[0]


def render(sid, reg, st, runs, cat, served, with_store=False, findings=None):
    e = reg.get(sid, {})
    archival = sid.lower() in discontinued_ids()
    units = st.get(sid, [])
    L = []
    A = L.append

    A(f"# {sid}")
    A("")
    A(f"*Generated by `tools/gen_runbook.py` on {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC "
      f"— every fact below is read from the system. Re-run the tool to refresh; do not hand-edit.*")
    A("")

    # ---- 1. AT A GLANCE
    A("## 1. At a glance")
    A("")
    A("| | |")
    A("|---|---|")
    A(f"| in registry | {'yes' if e else '**NO** — not scheduled at all'} |")
    A(f"| live (scheduled) | {_fmt(e.get('live'), 'false/absent')} |")
    A(f"| served to users | {'yes' if sid in served else 'no — absent from api/worker/src/util.ts'} |")
    A(f"| catalogued series | {cat.get(sid, 0):,} |")
    A(f"| strategy | `{_fmt(e.get('strategy'))}` |")
    A(f"| check cadence | {_fmt(e.get('cadence'))} |")
    if e.get("data_cadence"):
        A(f"| **data** cadence (lateness clock) | {e['data_cadence']} |")
    if archival:
        A("| runs where | nowhere — an archival copy, not updated (listed in `updater/discontinued.yaml`) |")
    else:
        A(f"| runs where | {_fmt(e.get('run_location'), 'cloud (GitHub Actions)')} |")
    A(f"| refresh cost | {_fmt(e.get('refresh_cost'))} |")
    A(f"| store dir | `data/clean_full/{_fmt(e.get('out_dir'), sid)}/` |")
    if e.get("upstream_verified"):
        uv = e["upstream_verified"]
        A(f"| upstream declared COMPLETE | latest_obs `{uv.get('latest_obs')}`, checked "
          f"`{uv.get('checked')}` — lapses to ATTENTION after 180 days |")
    lic = licence_line(sid)
    if lic:
        A(f"| licence row | {lic[:200]} |")
    A("")

    # ---- 2. CURRENT STATE
    A("## 2. Current state (from `data/_aqueduct/state.db`)")
    A("")
    if not units:
        A("**No state rows.** This source has never produced state. If its adapter is built that is "
          "a real problem (the health gate calls it `RED-UNRUN`); if not, it is expected "
          "(`PENDING — no adapter built`).")
    for u in units:
        A(f"- **unit `{u['unit']}`** — status `{u['status']}`")
        A(f"  - last SUCCESS: `{_fmt(u['last_success'], 'NEVER')}`  ·  last attempt: "
          f"`{_fmt(u['last_attempt'], 'never')}`")
        A(f"  - obs_count: `{_fmt(u['obs'])}`  ·  last_obs_date: `{_fmt(u['last_obs'])}`  ·  "
          f"stored vintage: `{_fmt(u['vintage'])}`")
        if u["error"]:
            A(f"  - last error:")
            A(f"    ```")
            # BOUNDED, AND THE ELISION IS STATED. This used to be a bare [:12], which for
            # idb's note discarded 30 of 42 wrapped lines and stopped mid-sentence, leaving a
            # reader unable to tell a complete list from a truncated one. `_named()` bounds its
            # output the same way and its docstring gives the rule: the elision is stated rather
            # than silent.
            _wrapped = textwrap.wrap(u["error"], 96)
            for ln in _wrapped[:12]:
                A(f"    {ln}")
            if len(_wrapped) > 12:
                A(f"    … {len(_wrapped) - 12} more line(s) not shown "
                  f"(full text in unit_state.last_error)")
            A(f"    ```")
    A("")
    A("> `obs_count` is **not comparable across runs** — most fetchers report the STORE TOTAL, not rows merged this run (measured 2026-09-03: 3 of ~123 finalize call sites pass a real added count), "
      "thirteen fall back to the whole store when nothing was written. To ask how big this source "
      "is, count the store. See ledger R326 and the comment in `updater/state.py`.")
    A("")
    A("> A `partial` NEVER sets `last_success_utc` (R231). A source reading "
      "`last SUCCESS: NEVER` may be ingesting millions of rows perfectly well and failing one "
      "sub-unit. Check `obs_count` and the run history before concluding it is dead.")
    A("")
    A("> **A FUTURE `last_obs_date` IS USUALLY CORRECT, NOT A BUG.** Many publishers ship "
      "genuine PROJECTIONS: CSO Ireland's `18_Population_Projections` runs to 2057, Estonia's "
      "`rahvastik` to 2085, ABS to 2046/2071, UN WPP to 2101, IMF WEO to 2031. `health.py` "
      "already separates the two — `frontier` is the furthest period held INCLUDING projections "
      "(display only), `newest_obs` filters to periods <= today and is the recency signal — "
      "because 28 of 93 units legitimately reported a future frontier. Do NOT \"repair\" a "
      "future date until you have looked at the series key and the year sequence.")
    A(">")
    A("> What IS a defect: a SENTINEL (9999-12-31, 2999-12-31) or a COUNTER read as a year "
      "(years 1, 2, 3 ... contiguous from 1 — no projection starts at year 1). Tell them apart "
      "by the key and the sequence, never by the size of the number. See R320/R322 and "
      "`tools/audit_impossible_dates.py`, whose bounds (before 1500, after 2200) are "
      "deliberately far outside every real projection horizon.")
    A("")

    if with_store:
        nf, fr, ob = store_frontier(sid, reg)
        if nf is not None:
            A("### Store vs state — do they agree?")
            A("")
            A(f"- local parquet files: **{nf:,}**")
            A(f"- store FRONTIER (furthest period held, projections included): `{_fmt(fr)}`")
            A(f"- store newest OBSERVED (not in the future): `{_fmt(ob)}`")
            # WARN ONLY WHEN THE STATE VALUE IS IMPOSSIBLE, OR THE LOCAL STORE IS AUTHORITATIVE.
            #
            # "state is ahead of the local store" is NORMAL for a cloud source: under
            # AQUEDUCT_BACKEND=r2 this directory holds only what the last LOCAL run wrote, so bcb
            # reading 2026-07-31 against a local 2026-07-23 is mirror lag, not a defect. A first
            # cut of this warning fired on 18 sources, nearly all of them exactly that. A manual
            # that cries wolf on 18 pages teaches its reader to skip the warning - the failure
            # the health gate's own comments warn about, and the shape of R318.
            #
            # So it needs a reason the mirror cannot explain: the value is outside any real
            # horizon (a sentinel or a counter), or run_location: local, where this IS the store.
            claim = (units[0].get("last_obs") if units else None)
            c10 = str(claim)[:10] if claim else ""
            # ONE definition of "is this a real, orderable date", shared with the progress
            # probe: two tools asking the same question with two tests is the R483/R484 shape,
            # and each caught a value the other missed (R639).
            from updater.obs_date import is_orderable_obs_date
            impossible = bool(c10) and not is_orderable_obs_date(c10)
            local_auth = (e.get("run_location") == "local")
            if claim and fr and c10 > str(fr) and (impossible or local_auth):
                A("")
                if impossible:
                    A(f"> **state's `last_obs_date = {claim}` is not a real date.** The store's "
                      f"furthest period is `{fr}`, and that value is NOT in the data at all - a "
                      f"stale stamp from a run whose rows were later repaired or removed, or a "
                      f"sentinel/counter the parser accepted. It inflates `frontier` (display "
                      f"only); `newest_obs` filters to <= today, so RECENCY is unaffected and the "
                      f"health gate is NOT misled. Benign, but it will mislead a human - see "
                      f"R327, and R320/R322 for sentinel vs counter.")
                else:
                    A(f"> **state (`{claim}`) is ahead of the store (`{fr}`), and this source runs "
                      f"LOCALLY** - so this directory IS the real store and the gap is not mirror "
                      f"lag. Something was stamped that is not in the data. Investigate.")
                A("")
            elif claim and fr and c10 > str(fr):
                A("")
                A(f"> state (`{claim}`) is ahead of the local store (`{fr}`). For a CLOUD source "
                  f"that is NORMAL - this directory is a scratch mirror of the last local run, "
                  f"not the served store. Not a defect on its own; confirm against R2 if it "
                  f"matters.")
                A("")
            A("> Read LOCALLY. Under `AQUEDUCT_BACKEND=r2` this directory is a scratch mirror of "
              "the last run, so for a cloud source these can UNDER-report. Confirm anything you "
              "act on against R2.")
            A("")

    rr = runs.get(sid) or []
    if rr:
        A("### Recent runs")
        A("")
        A("| when (UTC) | status | obs | dur | note |")
        A("|---|---|---|---|---|")
        for r in rr:
            note = (r["note"] or "")[:110].replace("|", "\\|")
            A(f"| {str(r['ts'])[:19]} | {r['status']} | {_fmt(r['obs'])} | {_fmt(r['dur'])}s | {note} |")
        A("")

    # ---- 3. HOW IT WORKS
    A("## 3. How it works")
    A("")
    if e.get("strategy_reason"):
        A(f"**Why this strategy** (registry `strategy_reason`):")
        A("")
        A("> " + str(e["strategy_reason"]).replace("\n", "\n> "))
        A("")
    ad = e.get("adapter") or {}
    if ad:
        A("**Adapter contract** (registry `adapter`):")
        A("")
        for k in ("vintage_signal", "since_param", "out_paths_note", "last_editions", "rate_note"):
            if ad.get(k):
                A(f"- `{k}`: {ad[k]}")
        A("")
    for k in ("keys_or_blockers", "storage_layout", "supersession", "id_collision_warning",
              "refreshed_elsewhere", "license", "attribution"):
        if e.get(k):
            A(f"**{k}**: {e[k]}")
            A("")
    fp, doc = fetcher_doc(sid)
    if fp:
        A(f"**Fetcher module**: [`{fp}`]({os.path.relpath(os.path.join(ROOT, fp), OUT_DIR).replace(os.sep, '/')})")
        A("")
        if doc:
            A("<details><summary>Its own module docstring — the authoritative description, including "
              "every defect previously found and why the code looks the way it does</summary>")
            A("")
            A("```")
            A(doc)
            A("```")
            A("")
            A("</details>")
            A("")
    else:
        A("**No fetcher module** at `updater/strategies/fetchers/" + sid + ".py`. If this source is "
          "`live: true` the orchestrator will report `PENDING — no adapter built` and skip it "
          "forever, however it is scheduled.")
        A("")
    if e.get("scripts"):
        A(f"**Ingest script(s)**: {', '.join('`' + s + '`' for s in e['scripts'])}")
        A("")

    # ---- 4. DIAGNOSE
    A("## 4. If it stops updating — diagnose in this order")
    A("")
    A("Run everything from `E:\\research\\econfindatalibrary`.")
    A("")
    A("```bash")
    A("# 1. What does the system actually say? (not what you remember)")
    A(f"python -c \"import sys,sqlite3;sys.path.insert(0,'.');from updater import config;"
      f"con=sqlite3.connect(f'file:{{config.STATE_DB}}?mode=ro',uri=True);"
      f"print(*con.execute(\\\"SELECT unit_id,status,last_success_utc,last_attempt_utc,last_error "
      f"FROM unit_state WHERE source_id='{sid}'\\\"),sep=chr(10))\"")
    A("")
    A("# 2. Is it even being ATTEMPTED? 'scheduled' is not 'attempted' (R246).")
    A("#    A daily run reaches ~20 of ~106 cloud sources; most are skipped on cadence, which is normal.")
    #    NEVER print a bare local `updater.run` here (R340, R406 failure class G): it writes
    #    outside CI's state lineage. A cloud source goes through econ_dispatch.py manual; a run_location: local source
    #    goes through the desktop pass (it pulls and pushes state under the writer gate) - a CI
    #    dispatch of it overrides the routing and can exceed the 16 GB runner, which destroys
    #    the run and every source it already finished. tests/test_runbook_no_local_updater_run.py.
    for ln in refresh_commands(sid, e):
        A(ln)
    A("")
    A("# 4. Is the PUBLISHER healthy, or is it us? Probe upstream directly, never a relay.")
    A("#    (relay/aggregator mirrors are BANNED — every source must be reached at its own publisher.)")
    A("")
    A("# 5. Is the store intact? obs_count in state is NOT the answer.")
    A(f"AQUEDUCT_BACKEND=r2 python -c \"import sys,os;sys.path.insert(0,'.');"
      f"from updater import config,blob;d=config.source_dir('{sid}');"
      f"fs=[f for f in blob.list_parquets(d) if not os.path.basename(f).startswith('_')];"
      f"print(len(fs),'files',sum(blob.row_count(os.path.join(d,os.path.basename(f))) for f in fs),'rows')\"")
    A("")
    A("# 6. Are its dates real? A counter-as-year or a 9999 sentinel is silent (7 sources hit).")
    A("#    NOTE: a FUTURE date is usually a legitimate projection - check the key before repairing.")
    A(f"python tools/audit_impossible_dates.py --r2 --source {sid}")
    A("```")
    A("")
    A("**Read the failure class before fixing anything.** From the 2026-08-04 audit of every "
      "unfetchable source, the causes were: `budget_deferral` (NOT broken — ran out of its time "
      "slice), `code_bug`, `rate_limited`, `gated_by_design`. **Zero** were an expired credential "
      "or a dead endpoint, although that is the usual first guess.")
    A("")
    A("If the error names sub-units as `deferred (budget N min)` or `budget spent`, **nothing has "
      "failed** — the source ran out of its slice and the rest was not reached in this pass (R303). "
      "That is not proof the rest is ever reached: check that the deferred list MOVES from run to "
      "run (the first deferred id, or the deferred set, in consecutive runs). A list that repeats is "
      "a fetcher re-walking the same prefix, a real defect that still reads ROTATING (R190/R377).")
    A("")

    # ---- 4b. AUDIT FINDING
    fkey_v = (findings or {}).get(sid)
    if fkey_v:
        fkey, f = fkey_v
        A("## 4b. Root cause when this was last investigated (2026-08-04)")
        A("")
        A(f"*From the unfetchable-source audit — 29 agents, every finding challenged by a "
          f"skeptic before it was accepted. This source was covered by the target `{fkey}`.*")
        A("")
        A(f"- **root cause**: `{f.get('root_cause')}`  (confidence {f.get('confidence')})")
        if f.get("verdict") is True:
            A(f"- **the skeptic REFUTED it**: {f.get('verdict_reason')}")
            A(f"- corrected reading: {f.get('corrected_root_cause')}")
        elif f.get("verdict") is False:
            A("- the skeptic could not refute it (evidence reproduced independently)")
        if f.get("failing_units"):
            A(f"- **which units**: {f['failing_units']}")
        if f.get("blast_radius"):
            A(f"- **blast radius**: {f['blast_radius']}")
        A(f"- fixable by us: **{f.get('fixable_by_us')}**")
        if f.get("needs_from_ahmed"):
            A(f"- **needs Ahmed**: {f['needs_from_ahmed']}")
        A("")
        if f.get("recommended_fix"):
            A("**Recommended fix, in order:**")
            A("")
            for _ln in str(f["recommended_fix"]).splitlines():
                A("> " + _ln)
            A("")
        if f.get("evidence"):
            A("<details><summary>Evidence produced during that investigation — HTTP codes, "
              "file:line, measured counts. Re-verify before acting: it was true on "
              "2026-08-04.</summary>")
            A("")
            for ev in f["evidence"]:
                A(f"- {ev}")
            A("")
            A("</details>")
            A("")

    # ---- 5. HISTORY
    hits = ledger_hits(sid)
    A("## 5. Everything that has already gone wrong here")
    A("")
    if hits:
        A(f"{len(hits)} ledger entr{'y' if len(hits) == 1 else 'ies'} mention this source. "
          f"Read them in `D:\\research\\hfdatalibrary\\.claude\\MISTAKES.md` before changing "
          f"anything — several describe a fix that was tried and was WRONG.")
        A("")
        for rid, title in hits:
            A(f"- **{rid}** — {title}")
    else:
        A("No ledger entry mentions this source. That means no failure here has been diagnosed and "
          "written up yet — not that none has occurred.")
    A("")

    # ---- 6. RULES
    A("## 6. Rules that apply to every repair here")
    A("")
    A("- **A key/parser change is a RE-PULL, never a merge** (R22). Changing what `series_key` "
      "means leaves the old and new grains coexisting; dedup cannot collapse them because they no "
      "longer collide. Use `mode=\"replace\"`, or re-pull the table.")
    A("- **A withdrawn value stays visible.** A merge adds and corrects rows; it never deletes one. "
      "When the publisher withdraws an observation or a whole series, the store and the served CSV "
      "keep it, users go on seeing it, and no health check reports it. To remove it is a reviewed "
      "deletion, not a fetcher change.")
    A("- **Never patch dates — re-pull** (R288). A naive date repair on `cso` would have destroyed "
      "11 of 12 rows; only a negative control caught it. And 41,091 of `stat_slovenia`'s fabricated "
      "dates land in 1900–2200, indistinguishable from real data, so no date test can find them.")
    A("- **Verify against the store you are actually serving** (R296/R36). Under "
      "`AQUEDUCT_BACKEND=r2` the local directory is a scratch mirror of the last run only; a local "
      "check can under-report or give the opposite answer.")
    A("- **When a probe reports ABSENCE, run it against something known PRESENT** (R316). An "
      "absence looks identical whether the data is missing or the probe is broken.")
    A("- **Compare (key, date) pairs, not just keys** (R314). A re-key check that compares "
      "identifiers verifies the half you changed on purpose; the half you changed by accident is "
      "in the values.")
    A("- **A bound over a fixed order is a truncation, not a budget** (R190). If work is capped, "
      "check it ROTATES — and specifically that it rotates when the item at the head never "
      "completes (R313).")
    A("- **Read the job's ARGV, not its progress** (R323). A `--dry-run` and a real run print the "
      "same numbers.")
    if fp and "_csv_pending" in open(os.path.join(ROOT, fp), encoding="utf-8").read():
        A("- **`_csv_pending.json` beside the store names the parts whose new values are stored and whose CSVs are "
          "not known to be made.** Each pass reports them, or downloads them again, until `state.db` (table "
          "`build_receipt`) holds the receipt of a pass whose CSV step was not lost. Do not empty it by hand. If it "
          "is damaged, delete it together with the source's version file, so that everything is pulled again; a "
          "source without a version file (efw) needs all its CSVs made again instead.")
    A("")
    return "\n".join(L) + "\n"


def gated_ids() -> set:
    """Every source id the committed worker gate blocks, read from denylist.ts.

    The runbook set is registry UNION state UNION catalogue, and `state.db` keeps a row
    for every source that has EVER run -- including ones withdrawn from serving. Without
    this the generator writes a page (and an index row) for a source we are not allowed to
    publish, which is how hand-edited pages kept coming back. Read, never typed: one list,
    in the file the worker itself gates on, so the two can never drift.
    """
    p = os.path.join(ROOT, "api", "worker", "src", "denylist.ts")
    if not os.path.exists(p):
        return set()  # a checkout without the worker: nothing committed to read
    with open(p, encoding="utf-8") as fh:
        src = fh.read()
    if not src.strip():
        raise RuntimeError(
            f"{p} exists but is empty/whitespace-only. Refusing to generate runbooks: an "
            f"unreadable gate is not an empty gate, and generating anyway writes a page and "
            f"an index row for every source the worker blocks.")
    m = re.search(r"NON_REDISTRIBUTABLE[^=]*=\s*new\s+Set[^(]*\(\s*\[(.*?)\]\s*\)",
                  src, re.S)
    if not m:
        raise RuntimeError(
            f"{p} has no parseable `NON_REDISTRIBUTABLE = new Set([...])` literal. Refusing "
            f"to generate runbooks: fix the file or this parser, never publish blind.")
    inner = re.sub(r"//[^\n]*", "", m.group(1))
    # Both quote styles: a prettier `singleQuote` reformat used to yield zero ids here while
    # the literal still matched, and the generator then published every gated source.
    ids = set(re.findall(r"""["']([^"']+)["']""", inner))
    if not ids:
        raise RuntimeError(
            f"{p} carries a NON_REDISTRIBUTABLE literal with zero readable entries. That is a "
            f"parse failure, not an empty gate — refusing to generate runbooks.")
    return ids


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source")
    ap.add_argument("--with-store", action="store_true")
    a = ap.parse_args()

    reg = load_registry()
    findings, audit_name = load_findings()
    st, runs = load_state()
    cat = load_catalog_counts()
    served = load_served()

    # A state row is not permission to publish a page: subtract the worker's gate.
    ids = sorted((set(reg) | set(st) | set(cat)) - gated_ids())
    if a.source:
        print(render(a.source, reg, st, runs, cat, served, a.with_store, findings))
        return 0

    os.makedirs(OUT_DIR, exist_ok=True)
    written = 0
    for sid in ids:
        if not sid:
            continue
        with open(os.path.join(OUT_DIR, f"{sid}.md"), "w", encoding="utf-8", newline="") as f:
            f.write(render(sid, reg, st, runs, cat, served, a.with_store, findings))
        written += 1

    # A page this run did not write is a page for a source that is no longer in the set
    # (gated, de-registered, renamed). Leaving it makes a stale page look current, and it
    # is how withdrawn sources kept a public runbook. Every file here except the findings
    # input carries this generator's banner, so nothing hand-written can be caught.
    keep = {f"{sid}.md" for sid in ids if sid} | {"README.md", "_findings.json"}
    pruned = 0
    for fn in sorted(os.listdir(OUT_DIR)):
        if fn in keep or not fn.endswith(".md"):
            continue
        os.remove(os.path.join(OUT_DIR, fn))
        pruned += 1

    # ---- index
    idx = [
        "# Source runbook — one file per database",
        "",
        f"*Generated by `tools/gen_runbook.py` on {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} "
        f"UTC. Re-run it after any change; do not hand-edit these files.*",
        "",
        "**If a source has stopped updating, open its file below and work through §4.** Each file "
        "carries that source's real state, its adapter contract, its fetcher's own docstring "
        "(which records every defect previously found there), and the ledger entries about it.",
        "",
        "Before anything else, three facts that mislead people repeatedly:",
        "",
        "- A `partial` never sets `last_success_utc` (**R231**), so a source reading "
        "\"last SUCCESS: NEVER\" may be perfectly healthy and failing one sub-unit.",
        "- `obs_count` is **not** \"rows this run\": most fetchers pass the STORE TOTAL to "
        "`finalize` — measured 2026-09-03, 3 of ~123 call sites pass a real added count "
        "(**R326**, mechanism corrected). A healthy source can appear to lose 168M rows. "
        "Count the store instead.",
        "- A name with `stored rows kept`, `ANSWER REFUSED` or `NAME REFUSED` in the daily mail: "
        "who looks and what then stands in [NAMED_TABLES.md](../maintenance/NAMED_TABLES.md).",
        "",
        "| source | live | served | catalogued | status | last success |",
        "|---|---|---|---|---|---|",
    ]
    for sid in ids:
        if not sid:
            continue
        e, u = reg.get(sid, {}), (st.get(sid) or [{}])[0]
        idx.append(
            f"| [{sid}]({sid}.md) | {'yes' if e.get('live') else '—'} "
            f"| {'yes' if sid in served else '—'} | {cat.get(sid, 0):,} "
            f"| {_fmt(u.get('status'))} | {_fmt(u.get('last_success'), '**never**')} |")
    idx += ["", f"{len(ids)} sources.", ""]
    with open(os.path.join(OUT_DIR, "README.md"), "w", encoding="utf-8", newline="") as f:
        f.write("\n".join(idx))

    print(f"wrote {written} source files + README.md to {os.path.relpath(OUT_DIR, ROOT)}; pruned {pruned} stale page(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
