"""Clear csv_retry_queue rows whose served CSV a finished comparison has PROVEN equal to the store.

WHY (2026-12-23). The queue held 850,610 ids; 710,919 of them belong to nine cloud sources that are NOT DUE for weeks,
and no pass drains those (a runner holds only the files its own pass wrote). In December 2026 every one of those ids
was compared with the store, the CSVs that differed were rewritten, and the rewritten ones were read back - but
nothing removed the queue rows. For most sources the debt was paid. NOT for imf_gfssoo_direct (275,760 rows): its store
keys changed form, so file and store agreed on old rows (ledger R1725; review of PR 384). This tool removes a row ONLY
when the comparison still holds today AND the publisher still has the id's exact key. It derives nothing and writes
nothing but state rows.

  py tools/clear_proven_csv_retries.py --plan F:\\...\\plan.json --out F:\\...\\verdicts.tsv            # report only
  py tools/clear_proven_csv_retries.py --plan F:\\...\\plan.json --out F:\\...\\verdicts.tsv --apply    # pull, clear, push
  py tools/clear_proven_csv_retries.py --restore F:\\...\\verdicts.tsv.rows.jsonl                    # put rows back

THE PLAN is {"<source_id>": {"manifest": "<mirror_manifest.json>", "liveness": "<csv_key_liveness.py output>",
"evidence": ["<compare.tsv>", ...]}}. An evidence file is an owed_compare TSV (series_id, verdict, class, detail,
served_last_modified) with its <file>.result.json beside it, and the commit it ran under in <file minus .tsv>.meta.json
(before and after, with no tracked change) or in the "econ HEAD" line of <file minus .tsv>.log.
A source in NEVER is refused whatever the plan says.

THE PROOF, per source. Any failure makes the WHOLE source stand; the other sources go on:
  1. every evidence file is complete and about this mirror: result.json names the source, exit is 0 or 1, `compared`
     and `counts` equal the TSV's own rows, and `mirror_manifest_sha256` is the sha256 of the manifest given;
  2. the code that makes a CSV has not changed since ANY of the evidence runs: `git diff --quiet <commit> -- core
     clients/python/econdl` (working tree included), the commits read from the evidence, never from the plan. Code
     that derives other bytes makes the comparison about another CSV;
  3. the store has not changed: R2's listing under the manifest's prefix holds exactly the manifest's objects, each
     with the same ETag and size. One republished, new or missing object refuses the source;
  3a. the liveness file is whole, is about this source, was fetched after the last comparison ended, saw the same key
     dimensions as the store's, and carries a control run on imf_gfssoo_direct that asked for exactly the ids of its
     comparison and found 0 live.
Then per id:
  4. the id's LATEST verdict (by the result's utc_end) is IDENTICAL. A DIFFERENT id that was rewritten counts only
     through its later read-back; one with no later IDENTICAL stands;
  5. the served object is still the one that was compared: its LastModified equals the evidence's, to the second.
     A CSV written since (from any store) stands, as do a 404, a HEAD error and an evidence row with no time;
  6. the id is in the liveness file. If not, it stands as key_not_at_publisher.
Every id's verdict goes to --out.

WITH --apply (the lifecycle of tools/clear_fed_board_z1_retries.py): refused after T0; refused while
logs/local_heavy.lock exists UNDER THE ROOT THAT HOLDS THE STATE (updater.config.ROOT) or while a writer may start
inside the window; pull-state; step 3 is repeated after the pull and a source that moved is dropped; the pulled state is
copied to <out>.state_before.db and all columns of every row to delete go to <out>.rows.jsonl, which is read back and
compared; THEN the writer guard is asked again, because the copy of a large state takes time; ONLY rows of
csv_retry_queue with the exact id AND that source_id are deleted; one push (compare-and-swap).
ONE pull and ONE push for the whole plan. Without --apply nothing is pulled, cleared or pushed.

READ-ONLY ON R2: HeadObject and ListObjectsV2, nothing else (_ReadMetaClient refuses the rest). The client comes from
core.r2_util.client(write=False), in-process; no key file is read here and no credential is printed.
COST: one HeadObject per id with an IDENTICAL verdict, plus one listing per source (two with --apply).

Exit codes: 0 every evidence id is clearable (and, with --apply, cleared and pushed); 1 some stand; 2 refused (usage,
cutover, plan, output); 3 a writer guard refused; 4 pull-state failed; 5 with --apply, every clearable source moved;
6 push-state failed; 7 the rows or the state could not be saved and read back: nothing deleted.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "clients", "python")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

BUCKET = "econ-data"
EXIT_OK, EXIT_STAND, EXIT_REFUSED, EXIT_GUARD, EXIT_PULL, EXIT_MOVED, EXIT_PUSH, EXIT_SAVE = 0, 1, 2, 3, 4, 5, 6, 7
CONTROL_SOURCE = "imf_gfssoo_direct"
NEVER = {CONTROL_SOURCE: "its catalogue ids find store keys of a dead form (ledger R1725); repair the keys first",
         "imf_pip_direct": "its ids are tables; a table can hold old and new key forms and no check here sees it"}
HEAD_WORKERS = 16
DERIVE_CODE = ("core", "clients/python/econdl")      # the code an owed_compare run pins, too
_CLEAN = "d41d8cd98f00"                              # md5 of an empty `git diff HEAD`, as the runs record it


class EvidenceError(Exception):
    """A plan, an evidence file or the store does not prove what it must; the source stands."""


class _ReadMetaClient:
    """HeadObject and ListObjectsV2 and nothing else: this tool cannot read a body, write or delete."""

    def __init__(self, s3):
        self._s3 = s3

    def head_object(self, **kw):
        return self._s3.head_object(**kw)

    def list_objects_v2(self, **kw):
        return self._s3.list_objects_v2(**kw)

    def __getattr__(self, name):
        raise RuntimeError(f"clear_proven_csv_retries reads metadata only; {name} refused")


def _utc(s):
    """An ISO time as an aware UTC datetime cut to the second (R2's HEAD has whole seconds), or None."""
    if isinstance(s, datetime):
        t = s
    else:
        try:
            t = datetime.fromisoformat(str(s).strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    t = t if t.tzinfo is not None else t.replace(tzinfo=timezone.utc)
    return t.astimezone(timezone.utc).replace(microsecond=0)


def load_manifest(source: str, path: str) -> tuple:
    """(prefix, {key: (etag, size)}, sha256 of the file's bytes)."""
    with open(path, "rb") as fh:
        raw = fh.read()
    m = json.loads(raw.decode("utf-8"))
    prefix = f"clean_full/{source}/"
    objs = m.get("objects") or []
    if m.get("source") != source or m.get("bucket") != BUCKET or m.get("prefix") != prefix:
        raise EvidenceError(f"manifest is not about {prefix} in {BUCKET}")
    out = {o["key"]: (str(o["etag"]).strip('"').lower(), int(o["size"])) for o in objs}
    if not out or len(out) != len(objs) or len(objs) != m.get("n_objects"):
        raise EvidenceError(f"manifest lists {len(objs)} object(s), n_objects {m.get('n_objects')}: not complete")
    return prefix, out, hashlib.sha256(raw).hexdigest()


def load_evidence(source: str, path: str, manifest_sha: str) -> tuple:
    """(utc_end, {series_id: (verdict, served LastModified or None)}) of ONE complete owed_compare run."""
    with open(path + ".result.json", encoding="utf-8") as fh:
        res = json.load(fh)
    if res.get("source") != source:
        raise EvidenceError(f"{path}: result is about {res.get('source')!r}")
    if res.get("exit") not in (0, 1):
        raise EvidenceError(f"{path}: the comparison ended with exit {res.get('exit')!r}")
    if str(res.get("mirror_manifest_sha256") or "").lower() != manifest_sha:
        raise EvidenceError(f"{path}: compared against another mirror than the manifest given")
    end = _utc(res.get("utc_end") or "")
    if end is None:
        raise EvidenceError(f"{path}: result has no utc_end")
    rows, counts = {}, {}
    with open(path, encoding="utf-8", newline="") as fh:
        for r in csv.DictReader(fh, delimiter="\t", quoting=csv.QUOTE_NONE):
            sid, v = r.get("series_id") or "", r.get("verdict") or ""
            if not sid.startswith(source + ":"):
                raise EvidenceError(f"{path}: id {sid[:60]!r} is not of {source}")
            if sid in rows:
                raise EvidenceError(f"{path}: id {sid[:60]!r} is listed twice")
            rows[sid] = (v, _utc(r.get("served_last_modified") or ""))
            counts[v] = counts.get(v, 0) + 1
    said = {k: n for k, n in (res.get("counts") or {}).items() if n}
    if not rows or len(rows) != res.get("compared") or counts != said:
        raise EvidenceError(f"{path}: {len(rows)} row(s) {counts} but the result says {res.get('compared')} {said}")
    return end, rows


def evidence_commits(path: str) -> set:
    """The commit(s) an evidence run records for itself. Raises when it records none, or a tracked change."""
    base = path[:-len(".tsv")]
    if os.path.exists(base + ".meta.json"):
        with open(base + ".meta.json", encoding="utf-8") as fh:
            meta = fh.read()                    # two objects written by a shell printf: not valid JSON (Windows path)
        got = {}
        for when, commit, dirty in re.findall(r'"econ_(before|after)":"([0-9a-f]{40})\|[^"]*\|([0-9a-f]{12})"', meta):
            if dirty != _CLEAN:
                raise EvidenceError(f"{path}: ran with a tracked change under {', '.join(DERIVE_CODE)}")
            got[when] = commit
        if set(got) == {"before", "after"}:
            return set(got.values())
    elif os.path.exists(base + ".log"):
        with open(base + ".log", encoding="utf-8", errors="replace") as fh:
            got = set(re.findall(r"\becon HEAD ([0-9a-f]{40})\b", fh.read()))
        if got:
            return got
    raise EvidenceError(f"{path}: the run records no commit")


def load_liveness(source: str, path: str, after) -> set:
    """The publisher's live catalogue ids (tools/csv_key_liveness.py), or raise."""
    from tools import csv_key_liveness as L                              # noqa: PLC0415
    with open(path + ".result.json", encoding="utf-8") as fh:
        res = json.load(fh)
    c, me = res.get("control") or {}, L.instrument_sha256()
    got = _utc(res.get("fetched_utc") or "")
    for bad, why in (
            (res.get("source") != source, f"is about {res.get('source')!r}"),
            (res.get("instrument_sha256") != me, "was made by another version of the instrument"),
            (c.get("source") != CONTROL_SOURCE or c.get("instrument_sha256") != me
             or (c.get("asked"), c.get("asked_sha256")) != L.CONTROL_IDS or c.get("asked_live") != 0,
             f"has no control run that found 0 live of the {L.CONTROL_IDS[0]:,} ids of {CONTROL_SOURCE}"),
            (res.get("form_same") is not True, "saw another key form at the publisher than the store has"),
            (got is None or got <= after, "is not newer than the comparison"),
            (L.file_sha256(path) != res.get("sha256"), "does not match its result")):
        if bad:
            raise EvidenceError(f"the key-liveness file {why}")
    with open(path, encoding="utf-8") as fh:
        ids = {ln.rstrip("\n") for ln in fh}
    if not ids or len(ids) != res.get("live_ids"):
        raise EvidenceError("the key-liveness file is not complete")
    return ids


def latest_verdicts(files: list) -> dict:
    """{series_id: (verdict, served LastModified)} from [(utc_end, rows)]: the LATEST run wins. Two runs that end in
    the same second and disagree on an id leave it CONFLICT."""
    out, when = {}, {}
    for end, rows in files:
        for sid, val in rows.items():
            if sid not in when or end > when[sid]:
                out[sid], when[sid] = val, end
            elif end == when[sid] and out[sid] != val:
                out[sid] = ("CONFLICT", None)
    return out


def code_unchanged(commit: str, root: str = ROOT) -> bool:
    """True when nothing under DERIVE_CODE differs between `commit` and this working tree. Any git error is False."""
    if not commit or not all(c in "0123456789abcdef" for c in commit.lower()) or len(commit) < 7:
        return False
    p = subprocess.run(["git", "-C", root, "diff", "--quiet", commit, "--", *DERIVE_CODE], capture_output=True)
    if p.returncode != 0:
        return False
    q = subprocess.run(["git", "-C", root, "ls-files", "--others", "--exclude-standard", "--", *DERIVE_CODE],
                       capture_output=True, text=True)
    return q.returncode == 0 and not q.stdout.strip()        # an untracked module can change a derive too


def store_moved(s3, prefix: str, want: dict) -> str:
    """'' when R2's listing under `prefix` is exactly `want` ({key: (etag, size)}); else what differs."""
    have, token = {}, None
    while True:
        r = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, **({"ContinuationToken": token} if token else {}))
        for o in r.get("Contents") or []:
            have[o["Key"]] = (str(o["ETag"]).strip('"').lower(), int(o["Size"]))
        if not r.get("IsTruncated"):
            break
        token = r.get("NextContinuationToken")
        if not token:
            return "the listing was cut short with no continuation token"
    diff = sorted(k for k in set(have) | set(want) if have.get(k) != want.get(k))
    return f"{len(diff)} object(s) differ from the manifest, e.g. {diff[0]}" if diff else ""


def head_verdict(s3, source: str, sid: str, when) -> str:
    """'proven' when the served object still has the LastModified the comparison read, else why not."""
    from tools.derive_csv_bulk import csv_key                             # noqa: PLC0415
    if when is None:
        return "no_time_in_evidence"
    try:
        h = s3.head_object(Bucket=BUCKET, Key=csv_key("series", source, sid.split(":", 1)[1]))
    except Exception as e:                                               # noqa: BLE001 - judged, never raised
        code = (getattr(e, "response", None) or {}).get("ResponseMetadata", {}).get("HTTPStatusCode")
        return "served_404" if code == 404 else f"head_error:{type(e).__name__}"
    now = h.get("LastModified")
    return "proven" if now is not None and _utc(now) == when else "served_changed_since"


def judge_source(s3, source: str, spec: dict) -> tuple:
    """(prefix, manifest objects, {series_id: verdict}). Raises EvidenceError when the source as a whole stands."""
    if source in NEVER:
        raise EvidenceError(NEVER[source])
    prefix, want, sha = load_manifest(source, spec["manifest"])
    if not spec.get("evidence"):
        raise EvidenceError("no evidence file")
    if not spec.get("liveness"):
        raise EvidenceError("no key-liveness file: a served CSV that equals the store can still be old (R1725)")
    runs = [load_evidence(source, p, sha) for p in spec["evidence"]]
    last = latest_verdicts(runs)
    live = load_liveness(source, spec["liveness"], max(end for end, _r in runs))
    for commit in sorted(set().union(*(evidence_commits(p) for p in spec["evidence"]))):
        if not code_unchanged(commit):
            raise EvidenceError(f"code under {', '.join(DERIVE_CODE)} differs from {commit} (or git could not say)")
    moved = store_moved(s3, prefix, want)
    if moved:
        raise EvidenceError(f"store moved since the comparison: {moved}")
    same = [s for s, (v, _t) in last.items() if v == "IDENTICAL" and s in live]
    with ThreadPoolExecutor(HEAD_WORKERS) as ex:
        heads = dict(zip(same, ex.map(lambda s: head_verdict(s3, source, s, last[s][1]), same)))
    other = {"IDENTICAL": "key_not_at_publisher"}
    return prefix, want, {s: heads.get(s) or other.get(v, f"evidence_{v}") for s, (v, _t) in last.items()}


def run_state(*args) -> int:
    from tools.clear_fed_board_z1_retries import run_state as _rs         # noqa: PLC0415
    return _rs(*args)


def guards_ok(window_min=None) -> bool:
    """logs/local_heavy.lock absent AND derive_csv_bulk._writers_quiet (CI writer gate + desktop cadence), both read under
    the root whose state this process writes. clear_fed_board_z1_retries.guards_ok reads the lock under its own
    checkout, which is another folder when ECONDL_ROOT is set (review of PR 384, F5)."""
    from tools import derive_csv_bulk as dcb                             # noqa: PLC0415
    from updater import config                                           # noqa: PLC0415
    if os.path.normcase(os.path.abspath(dcb.ROOT)) != os.path.normcase(os.path.abspath(config.ROOT)):
        print(f"REFUSED: the writer check looks at {dcb.ROOT}, the state is under {config.ROOT}", flush=True)
        return False
    lock = os.path.join(config.ROOT, "logs", "local_heavy.lock")
    if os.path.exists(lock):
        print(f"REFUSED: {lock} is present - a heavy pass may be mid-run (R340/R529).", flush=True)
        return False
    manual = "py tools/clear_proven_csv_retries.py ... --apply"
    return bool(dcb._writers_quiet(manual) if window_min is None else dcb._writers_quiet(manual, window_min))


COLS = ("series_id", "source_id", "enqueued_utc", "attempts", "last_error")


def queue_rows(db) -> list:
    """Every csv_retry_queue row with ALL its columns; raises when the table has another shape than COLS."""
    have = tuple(r[1] for r in db.execute("PRAGMA table_info(csv_retry_queue)"))
    if have != COLS:
        raise RuntimeError(f"csv_retry_queue has columns {have}, not {COLS}")
    return [tuple(r) for r in db.execute(f"SELECT {', '.join(COLS)} FROM csv_retry_queue ORDER BY series_id")]


def read_saved(path: str) -> list:
    with open(path, encoding="utf-8") as fh:
        rows = [json.loads(ln) for ln in fh]
    if any(set(r) != set(COLS) for r in rows):
        raise RuntimeError("a saved row has other columns")
    return [tuple(r[c] for c in COLS) for r in rows]


def save_before_delete(db, rows: list, out: str) -> None:
    """The whole pulled state, then the rows about to go, to NEW files beside --out, each read back. Raises."""
    before = queue_rows(db)
    bak = sqlite3.connect(out + ".state_before.db")
    try:
        db.backup(bak)
        if queue_rows(bak) != before:
            raise RuntimeError("the state copy does not hold the same queue")
    finally:
        bak.close()
    with open(out + ".rows.jsonl", "x", encoding="utf-8", newline="\n") as fh:
        fh.writelines(json.dumps(dict(zip(COLS, r)), ensure_ascii=True) + "\n" for r in rows)
        fh.flush()
        os.fsync(fh.fileno())
    if read_saved(out + ".rows.jsonl") != rows:
        raise RuntimeError("the saved rows do not read back equal")


def restore(path: str, runner) -> int:
    """Put the saved rows back: pull, insert, push. An id that is queued again since then keeps its present row."""
    rows = read_saved(path)
    if not rows:
        print("REFUSED: no row in the file")
        return EXIT_REFUSED
    if not guards_ok():
        return EXIT_GUARD
    if runner("--pull-state") != 0:
        print("REFUSED: pull-state failed")
        return EXIT_PULL
    from tools.derive_csv_bulk import CLEAR_WINDOW_MIN                    # noqa: PLC0415
    if not guards_ok(CLEAR_WINDOW_MIN // 2):
        return EXIT_GUARD
    from updater.state import StateStore                                 # noqa: PLC0415
    st = StateStore()
    try:
        n0 = len(queue_rows(st.db))
        st.db.executemany(f"INSERT OR IGNORE INTO csv_retry_queue({', '.join(COLS)}) VALUES(?,?,?,?,?)", rows)
        st.db.commit()
        now = queue_rows(st.db)
    finally:
        st.db.close()
    if {r[0] for r in rows} - {r[0] for r in now}:
        print("REFUSED: not every saved id is queued after the insert - not pushing")
        return EXIT_PUSH
    if runner("--push-state") != 0:
        print("push-state failed: the restore is LOCAL ONLY and dies at the next pull. Run it again.")
        return EXIT_PUSH
    print(f"restored {len(now) - n0:,} of {len(rows):,} row(s); {len(rows) - (len(now) - n0):,} were queued already")
    return EXIT_OK


def main(argv=None, s3=None, state_runner=None) -> int:
    from core import cutover                                              # noqa: PLC0415
    try:
        cutover.refuse_if_cut_over("clear_proven_csv_retries - it clears state rows by what R2 holds")
    except Exception as e:                                               # noqa: BLE001
        print(str(e))
        return EXIT_REFUSED
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--plan", help="the plan JSON (see above)")
    ap.add_argument("--out", help="NEW verdict TSV (not on D: or E:)")
    ap.add_argument("--restore", metavar="ROWS_JSONL", help="put the rows an earlier --apply saved back, and push")
    ap.add_argument("--apply", action="store_true", help="pull state, clear the proven rows, push state")
    a = ap.parse_args(argv)
    runner = state_runner or run_state
    if a.restore:
        if a.plan or a.out or a.apply:
            ap.error("--restore stands alone")
        return restore(a.restore, runner)
    if not a.plan or not a.out:
        ap.error("--plan and --out are required")
    out = os.path.abspath(a.out)
    if out[:2].upper() in ("D:", "E:") or os.path.exists(out) or not os.path.isdir(os.path.dirname(out)):
        print(f"REFUSED: --out must be a new file in an existing folder, not on D: or E: ({out})")
        return EXIT_REFUSED
    try:
        with open(a.plan, encoding="utf-8") as fh:
            plan = json.load(fh)
        assert isinstance(plan, dict) and plan and all(isinstance(v, dict) for v in plan.values())
    except Exception as e:                                               # noqa: BLE001
        print(f"REFUSED: the plan cannot be read ({type(e).__name__})")
        return EXIT_REFUSED
    if s3 is None:
        from core import r2_util                                          # noqa: PLC0415
        s3 = r2_util.client(write=False)
    s3 = _ReadMetaClient(s3)

    judged, stand = {}, 0
    with open(out, "x", encoding="utf-8", newline="\n") as fh:
        fh.write("series_id\tverdict\n")
        for source, spec in plan.items():
            try:
                prefix, want, verdict = judge_source(s3, source, spec)
            except Exception as e:                                       # noqa: BLE001 - one source, never the plan
                why = str(e) if isinstance(e, (EvidenceError, OSError)) else type(e).__name__
                print(f"{source}: STANDS - {why}", flush=True)
                stand += 1
                continue
            tally = {}
            for sid, v in verdict.items():
                fh.write(f"{sid}\t{v}\n")
                tally[v] = tally.get(v, 0) + 1
            proven = {s for s, v in verdict.items() if v == "proven"}
            stand += len(verdict) - len(proven)
            print(f"{source}: {len(proven):,} of {len(verdict):,} id(s) proven current; {dict(sorted(tally.items()))}",
                  flush=True)
            if proven:
                judged[source] = (prefix, want, proven)
    n = sum(len(v[2]) for v in judged.values())
    if not a.apply:
        print(f"(report only: {n:,} id(s) clearable in {len(judged)} source(s) - pass --apply to pull, clear, push)")
        return EXIT_STAND if stand else EXIT_OK
    if not n:
        print("nothing clearable; state untouched, no pull, no push")
        return EXIT_STAND

    if not guards_ok():
        return EXIT_GUARD
    if runner("--pull-state") != 0:
        print("REFUSED: pull-state failed; a clear applied to a stale copy dies at the next pull")
        return EXIT_PULL
    for source, (prefix, want, _p) in list(judged.items()):
        try:
            moved = store_moved(s3, prefix, want)
        except Exception as e:                                           # noqa: BLE001 - cannot tell = moved
            moved = f"the listing failed ({type(e).__name__})"
        if moved:
            print(f"{source}: STANDS - store moved after the proof: {moved}", flush=True)
            stand += 1
            del judged[source]
    if not judged:
        print("every clearable source moved; nothing cleared, nothing pushed")
        return EXIT_MOVED
    from tools.derive_csv_bulk import CLEAR_WINDOW_MIN                    # noqa: PLC0415
    from updater.state import StateStore                                 # noqa: PLC0415
    st = StateStore()
    cleared = 0
    try:
        going = [r for r in queue_rows(st.db) if r[1] in judged and r[0] in judged[r[1]][2]]
        if going:
            try:
                save_before_delete(st.db, going, out)
            except Exception as e:                                       # noqa: BLE001 - no copy, no delete
                print(f"REFUSED: the rows or the state could not be saved ({type(e).__name__}: {e}). Nothing deleted.")
                return EXIT_SAVE
            print(f"saved {len(going):,} row(s) to {out}.rows.jsonl and the state to {out}.state_before.db", flush=True)
            if not guards_ok(CLEAR_WINDOW_MIN // 2):         # AFTER the copy: only the delete and the push follow
                print("REFUSED before the clear: a writer may start inside the push window. Nothing deleted.")
                return EXIT_GUARD
        for source, (_prefix, _want, proven) in judged.items():
            queued = [r["series_id"] for r in st.csv_retries(source)]
            rows = [s for s in queued if s in proven]
            st.clear_csv_retries(rows)
            left = [r["series_id"] for r in st.csv_retries(source)]
            if len(left) != len(queued) - len(rows) or set(left) & proven:
                print(f"REFUSED: {source} holds {len(left)} row(s) after the delete, not {len(queued) - len(rows)} - "
                      f"not pushing")
                return EXIT_PUSH
            cleared += len(rows)
            print(f"{source}: {len(queued):,} queued -> {len(rows):,} cleared, {len(left):,} left", flush=True)
    finally:
        st.db.close()
    if not cleared:
        print("no queued row to clear; nothing pushed")
        return EXIT_STAND if stand else EXIT_OK
    if runner("--push-state") != 0:
        print("push-state failed (a writer likely raced us): the clear is LOCAL ONLY and dies at the next pull. "
              "Run again when the store is quiet.")
        return EXIT_PUSH
    print(f"cleared {cleared:,} csv_retry_queue row(s) in {len(judged)} source(s) and pushed")
    return EXIT_STAND if stand else EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
