"""B25 (T0 plan, rules (b3), step S5(6)): are the local stores level with R2? One answer, from the lists.

It reads files only: B27's source list, a new scan (B20), the runs of footer_runs.py with their receipts, B20's signed
decision list, a reviewed list of reasons, and the sidecar copier's verify receipt. It never reads footer_diff's exit
code as an answer (exit 0 can stand beside R2-only rows and errors).

It goes FILE BY FILE from the scan, whose round began at or after --after, over every store and both roots. A store or
a file that no run compared is a failure, never a gap. PASS only if:
  * each store of the scan is in the source list, and each store of the list was listed;
  * a store with no local parquet has a reason of the kind `unchecked`;
  * each file on both sides has a FOOTER answer, for exactly its version, from a run that began at or after --after.
    Rule E1: footer_diff.py does not read the second root of eurostat and worldbank_wdi (evidence.EQUAL_BYTES). There
    an md5 that the present round read again (scan --md5 --read-again), and that gives R2's ETag, stands for it.
    These files are counted apart, by folder;
  * `behind` is empty;
  * `ahead` holds exactly B20's signed keep-local and merge rows, with the signed row counts (after a merge the
    local count may be larger); a signed row that is no longer ahead also fails: the kept file changed;
  * each `r2_only` row has a reason;
  * a store in the content set: each `local_only` row has a reason, and each file has a CONTENT answer: equal by md5,
    equal by the comparison, or exactly B20's signed `revised` row;
  * a store outside the content set has a reason; its `local_only` rows are counted; each file that is newer on R2 or
    that md5 cannot judge has a content answer as above (K4, K5, L2);
  * the four crawler stores (K6): `run_location: local` is not a reason, a signed `content_out` row is needed; each
    file that md5 does not prove equal has a content answer; each file that is only here has B20's signed row for
    exactly its version (a row of --reasons is not enough);
  * a content answer may be older than --after: rule U (evidence.py) says for which version and code it is good;
and the sidecar verify receipt is fresh, has 0 differences and an equal statcan lane;
and the receipt of prefix_check.py is fresh and names each top folder of R2: a folder that no list knows is a failure.
Whatever cannot be read or judged is a failure. An empty source list is a failure.

REASONS (--reasons, TSV): kind, store, name, reason, signed_by. kind = unchecked | r2_only | local_only | content_out
(name = * only for unchecked and content_out). A reason that no store used is printed and fails: the list is old.

    python tools/selfhost/level_proof.py --sources F:/.../sources.json --scan F:/.../b20 --econ-repo E:/... \\
        --runs F:/.../full --runs F:/.../hold --runs F:/.../baseline \\
        --decisions F:/.../decisions.tsv --reasons F:/.../reasons.tsv --sidecars F:/.../b19/verify.json \\
        --prefixes F:/.../prefixes.json \\
        --after 2026-12-30T04:00Z --out F:/.../level_proof.json
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ahead_list as A  # noqa: E402
import evidence as E  # noqa: E402
import levelkit as K  # noqa: E402
import prefix_check as F  # noqa: E402

KINDS = ("unchecked", "r2_only", "local_only", "content_out")


class Reasons:
    def __init__(self, rows):
        self.rows, self.used = {}, set()
        for r in rows:
            k = (r["kind"], r["store"], r["name"])
            if r["kind"] not in KINDS or not r["reason"] or not r["signed_by"]:
                raise K.Refused("a row of --reasons has a wrong kind, no reason or no name")
            if (r["name"] == "*") != (r["kind"] in ("unchecked", "content_out")):
                raise K.Refused("a row of --reasons must name one file (or * for unchecked and content_out)")
            if k in self.rows:
                raise K.Refused("--reasons holds one row two times")
            self.rows[k] = r["reason"]

    def has(self, kind, store, name="*") -> bool:
        k = (kind, store, name)
        if k in self.rows:
            self.used.add(k)
            return True
        return False

    def unused(self):
        return sorted(set(self.rows) - self.used)


def match_signed(found: dict, signed: dict, kind: str) -> list:
    """found: {name: (evidence, version)}; signed: {name: decision row}. Exactly the signed keep-local and merge
    rows. keep-local is for ONE version: equal row counts do not show that the file is the signed one."""
    bad = []
    for n, (ev, ver) in found.items():
        r = signed.get(n)
        if r is None or not A.is_signed(r):
            bad.append(f"{kind} {n}: no signed decision")
        elif r["decision"] == "take-r2":
            bad.append(f"{kind} {n}: the decision take-r2 is not done")
        elif r["decision"] == "keep-local" and (ev != tuple(r[k] for k in A.EVIDENCE)
                                                or ver != tuple(r[k] for k in A.VERSION)):
            bad.append(f"{kind} {n}: the file is not the one that was signed")
        elif r["decision"] == "merge" and not (ev[1] == r["r2_rows"] and ver[3] == r["r2_etag"]
                                               and int(ev[0]) >= int(r["local_rows"])):
            bad.append(f"{kind} {n}: the merged file has fewer rows than before, or R2's file changed")
    bad += [f"{kind} {n}: signed {r['decision']}, but the file is no longer {kind}" for n, r in signed.items()
            if n not in found and r["decision"] != "take-r2"]
    return bad


def sidecar_problems(path: str, after, withheld_ok=False) -> list:
    try:
        r = K.read_json(path)
        bad = []
        if r["mode"] != "verify":
            bad.append("the sidecar receipt is not from --verify")
        if K.parse_utc(r["listing_utc"]) < after:
            bad.append("the sidecar receipt is older than --after")
        if r["names_withheld"] is not False and not withheld_ok:
            bad.append("the sidecar receipt has withheld names (R888) that it did not judge")
        if r["differences"] or not r["copy"]:
            bad.append(f"sidecars: {len(r['differences'])} difference(s) in {len(r['copy'])} key(s)")
        if len(r["lane"]) != 3 or any(v != "equal" for v in r["lane"].values()):
            bad.append("the statcan lane files are not proven equal")
        return bad
    except Exception as e:                                                # noqa: BLE001
        return [f"the sidecar receipt cannot be read ({type(e).__name__})"]


def judge_store(s: dict, scan: E.Scan, runs: E.Runs, after: float, signed: dict, reasons: Reasons) -> tuple:
    st, bad, info = s["store"], [], {}
    in_set = s["content_set"] is True
    mine = st in E.CRAWLER
    if not in_set and (mine or not s.get("reason")) and not reasons.has("content_out", st):
        bad.append("outside the content set with no reason")
    why = scan.problem(st)
    if why:
        return bad + [why], info
    if not any(scan.listing(r, st)["local"] for r in scan.stores.get(st, [])):
        info["state"] = "unchecked"
        if not reasons.has("unchecked", st):
            bad.append("UNCHECKED (no local store) with no reason")
        if signed:
            bad.append("signed decisions, but there is no local store")
        return bad, info
    found, counts = {"ahead": {}, "revised": {}, **({"local_only": {}} if mine else {})}, {}
    alone = {}
    for f in E.files(scan, s, runs, after):
        k, n = f["kind"], f["label"]
        counts[k] = counts.get(k, 0) + 1
        if f["no_footer"]:
            alone[f["root"]] = alone.get(f["root"], 0) + 1
        if k == "open":
            bad.append(f"{n}: no {f['need']} answer: {f['why']}")
        elif k == "behind":
            bad.append(f"behind {n}")
        elif k == "r2_only" or (k == "local_only" and in_set and not mine):
            if not reasons.has(k, st, n):
                bad.append(f"{k} {n}: no reason")
        elif k in found:
            ev = (*f["ev"], "", "", "", "")[:4]
            found[k][n] = (tuple(str(x) for x in ev), (f["root"], *map(str, f["here"]), (f["version"] or [""] * 5)[3]))
    info.update(state="done", **counts, **({"equal_by_md5_no_footer": alone} if alone else {}))
    bad += [f"{k[0]} {k[1]}: a row that was not judged" for k in signed if k[0] not in found]
    for kind, x in found.items():
        bad += match_signed(x, {k[1]: r for k, r in signed.items() if k[0] == kind}, kind)
    return bad, info


def proof(src: dict, scan: E.Scan, runs: E.Runs, after, decisions: list, reasons: Reasons, withheld_ok=False) -> dict:
    stores = src["stores"]
    names = [s["store"] for s in stores]
    res = {"stores": {}, "general": []}
    if not names:
        res["general"].append("the source list is empty")
    if len(set(names)) != len(names):
        res["general"].append("the source list holds a store two times")
    if src.get("names_withheld") is not False and not withheld_ok:
        res["general"].append("the source list has withheld names (R888) that this check did not judge")
    by = {}
    for r in decisions:
        by.setdefault(r["source"], {})[(r["kind"], r["name"])] = r
    res["general"] += [f"a decision for a store that is not in the list: {s}" for s in sorted(set(by) - set(names))]
    res["general"] += [f"a store of the scan that is not in the source list: {s}"
                       for s in sorted(set(scan.stores) - set(names))]
    if scan.start < after.timestamp():
        res["general"].append("the scan's round is older than --after (scan --relist)")
    for s in stores:
        bad, info = judge_store(s, scan, runs, after.timestamp(), by.get(s["store"], {}), reasons)
        res["stores"][s["store"]] = {"pass": not bad, "problems": bad, **info}
    res["general"] += [f"a reason that nothing used: {' '.join(k)}" for k in reasons.unused()]
    return res


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="B25: the level proof")
    for x in ("--sources", "--scan", "--econ-repo", "--decisions", "--reasons", "--sidecars", "--prefixes", "--after",
              "--out"):
        ap.add_argument(x, required=True)
    ap.add_argument("--runs", action="append", required=True, metavar="FOLDER",
                    help="an --out folder of footer_runs.py; the newest first, then the baseline")
    ap.add_argument("--withheld-reviewed", action="store_true",
                    help="the coordinator judged the withheld names (R888) outside this tool")
    a = ap.parse_args(argv)
    try:
        K.out_dir(os.path.dirname(a.out))
        after = K.parse_utc(a.after)
        reasons = Reasons(K.read_tsv(a.reasons, ("kind", "store", "name", "reason", "signed_by")))
        src = K.read_json(a.sources)
        res = proof(src, A.open_scan(a.scan), E.Runs(a.runs, a.econ_repo, src["stores"]), after,
                    A.load_decisions(a.decisions), reasons, a.withheld_reviewed)
        res["general"] += sidecar_problems(a.sidecars, after, a.withheld_reviewed) + F.problems(a.prefixes, after)
    except K.Refused as e:
        print(f"REFUSED: {e}")
        return 2
    fail = {s: r["problems"] for s, r in res["stores"].items() if not r["pass"]}
    res.update(utc=K.utcnow(), after=a.after, level=not fail and not res["general"],
               inputs={k: K.sha256_file(getattr(a, k)) for k in ("sources", "decisions", "reasons", "sidecars", "prefixes")
                       if os.path.isfile(getattr(a, k))})
    res["carried_notes"] = F.carried(a.prefixes)
    K.write_json(a.out, res)
    for c in res["carried_notes"]:
        print(f"  CARRIED  {c['key']} ({c['source']}, {c['case']}), copy {c['copy']}, signed by {c['signed_by']}")
    for g in res["general"]:
        print(f"  FAIL  {g}")
    for s, bad in fail.items():
        for b in bad[:5]:
            print(f"  FAIL  {s}: {b}")
        if len(bad) > 5:
            print(f"  FAIL  {s}: and {len(bad) - 5} more (in {a.out})")
    for s, r in res["stores"].items():
        for root, n in r.get("equal_by_md5_no_footer", {}).items():
            print(f"equal by md5, no footer (rule E1): {root}/{s} {n}")
    print(f"{'LEVEL' if res['level'] else 'NOT LEVEL'}: {len(res['stores']) - len(fail)} of {len(res['stores'])} "
          f"store(s) pass; wrote {a.out}")
    return 0 if res["level"] else 1


if __name__ == "__main__":
    sys.exit(main())
