"""Clear csv_retry_queue rows whose served CSV a finished comparison has PROVEN equal to the store.

WHY (2026-12-23). The queue held 850,610 ids; 710,919 of them belong to nine cloud sources that are NOT DUE for weeks,
and no pass drains those (a runner holds only the files its own pass wrote). In December 2026 every one of those ids
was compared with the store, the CSVs that differed were rewritten, and the rewritten ones were read back - but
nothing removed the queue rows, so the queue reported a debt that had been paid. This tool removes a row ONLY when
that comparison still holds today. It derives nothing and writes nothing but state rows.

  py tools/clear_proven_csv_retries.py --plan F:\\...\\plan.json --out F:\\...\\verdicts.tsv            # report only
  py tools/clear_proven_csv_retries.py --plan F:\\...\\plan.json --out F:\\...\\verdicts.tsv --apply    # pull, clear, push

THE PLAN is {"<source_id>": {"manifest": "<mirror_manifest.json>", "code_commit": "<git sha>",
"evidence": ["<compare.tsv>", ...]}}. An evidence file is an owed_compare TSV (series_id, verdict, class, detail,
served_last_modified) with its <file>.result.json beside it.

THE PROOF, per source. Any failure makes the WHOLE source stand; the other sources go on:
  1. every evidence file is complete and about this mirror: result.json names the source, exit is 0 or 1, `compared`
     and `counts` equal the TSV's own rows, and `mirror_manifest_sha256` is the sha256 of the manifest given;
  2. the code that makes a CSV has not changed: `git diff --quiet <code_commit> -- core clients/python/econdl`
     (working tree included) - code that derives other bytes makes the comparison about another CSV;
  3. the store has not changed: R2's listing under the manifest's prefix holds exactly the manifest's objects, each
     with the same ETag and size. One republished, new or missing object refuses the source.
Then per id:
  4. the id's LATEST verdict (by the result's utc_end) is IDENTICAL. A DIFFERENT id that was rewritten counts only
     through its later read-back; one with no later IDENTICAL stands;
  5. the served object is still the one that was compared: its LastModified equals the evidence's, to the second.
     A CSV written since (from any store) stands, as do a 404, a HEAD error and an evidence row with no time.
Every id's verdict goes to --out.

WITH --apply (the lifecycle of tools/clear_fed_board_z1_retries.py): refused after T0; refused while
logs/local_heavy.lock exists or while a writer may start inside the window; pull-state; ONLY rows of
csv_retry_queue with the exact id AND that source_id are deleted; step 3 is repeated after the pull and a source that
moved is dropped; the writer guard is asked again; one push (compare-and-swap). ONE pull and ONE push for the whole
plan. Without --apply nothing is pulled, cleared or pushed.

READ-ONLY ON R2: HeadObject and ListObjectsV2, nothing else (_ReadMetaClient refuses the rest). The client comes from
core.r2_util.client(write=False), in-process; no key file is read here and no credential is printed.
COST: one HeadObject per id with an IDENTICAL verdict, plus one listing per source (two with --apply).

Exit codes: 0 every evidence id is clearable (and, with --apply, cleared and pushed); 1 some stand; 2 refused (usage,
cutover, plan, output); 3 a writer guard refused; 4 pull-state failed; 5 with --apply, every clearable source moved;
6 push-state failed.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "clients", "python")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

BUCKET = "econ-data"
EXIT_OK, EXIT_STAND, EXIT_REFUSED, EXIT_GUARD, EXIT_PULL, EXIT_MOVED, EXIT_PUSH = 0, 1, 2, 3, 4, 5, 6
HEAD_WORKERS = 16
DERIVE_CODE = ("core", "clients/python/econdl")      # the code an owed_compare run pins, too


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
    prefix, want, sha = load_manifest(source, spec["manifest"])
    if not spec.get("evidence"):
        raise EvidenceError("no evidence file")
    last = latest_verdicts([load_evidence(source, p, sha) for p in spec["evidence"]])
    if not code_unchanged(str(spec.get("code_commit") or "")):
        raise EvidenceError(f"code under {', '.join(DERIVE_CODE)} differs from {spec.get('code_commit')} "
                            f"(or git could not say)")
    moved = store_moved(s3, prefix, want)
    if moved:
        raise EvidenceError(f"store moved since the comparison: {moved}")
    same = [s for s, (v, _t) in last.items() if v == "IDENTICAL"]
    with ThreadPoolExecutor(HEAD_WORKERS) as ex:
        heads = dict(zip(same, ex.map(lambda s: head_verdict(s3, source, s, last[s][1]), same)))
    return prefix, want, {s: heads.get(s, f"evidence_{v}") for s, (v, _t) in last.items()}


def run_state(*args) -> int:
    from tools.clear_fed_board_z1_retries import run_state as _rs         # noqa: PLC0415
    return _rs(*args)


def guards_ok(window_min=None) -> bool:
    """logs/local_heavy.lock absent AND derive_csv_bulk._writers_quiet (CI writer gate + desktop cadence)."""
    from tools.clear_fed_board_z1_retries import guards_ok as _g          # noqa: PLC0415
    return _g(window_min)


def main(argv=None, s3=None, state_runner=None) -> int:
    from core import cutover                                              # noqa: PLC0415
    try:
        cutover.refuse_if_cut_over("clear_proven_csv_retries - it clears state rows by what R2 holds")
    except Exception as e:                                               # noqa: BLE001
        print(str(e))
        return EXIT_REFUSED
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--plan", required=True, help="the plan JSON (see above)")
    ap.add_argument("--out", required=True, help="NEW verdict TSV (not on D: or E:)")
    ap.add_argument("--apply", action="store_true", help="pull state, clear the proven rows, push state")
    a = ap.parse_args(argv)
    runner = state_runner or run_state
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
    if not guards_ok(CLEAR_WINDOW_MIN // 2):
        print("REFUSED before the clear: a writer may start inside the push window. Nothing cleared.")
        return EXIT_GUARD
    from updater.state import StateStore                                 # noqa: PLC0415
    st = StateStore()
    cleared = 0
    try:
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
