"""B25 (T0 plan, rules (b3), step S5(6)): are the local stores level with R2? One answer, from the lists.

It reads files only: B27's source list, the footer and content JSONs with their receipts, B20's signed decision list,
a reviewed list of reasons, and the sidecar copier's verify receipt. It never reads footer_diff's exit code as an
answer (exit 0 can stand beside R2-only rows and errors).

PASS only if, for EVERY store of the list:
  * it has a footer JSON whose receipt says `done`, names this JSON by sha256 and started after --after; or the
    receipt says `unchecked` (no local store) and a reason is listed;
  * `behind` and `errors` are empty;
  * `ahead` holds exactly B20's signed keep-local and merge rows, with the signed row counts (after a merge the
    local count may be larger); a signed row that is no longer ahead also fails: the kept file changed;
  * each `r2_only` row has a reason;
  * a store in the content set: each `local_only` row has a reason; its content JSON has the key `revised` (a
    missing key FAILS, it is never read as empty), and `revised` holds exactly B20's signed rows;
  * a store outside the content set has a reason; its `local_only` rows are counted;
and the sidecar verify receipt is fresh, has 0 differences and an equal statcan lane.
Whatever cannot be read or judged is a failure. An empty source list is a failure.

REASONS (--reasons, TSV): kind, store, name, reason, signed_by. kind = unchecked | r2_only | local_only | content_out
(name = * only for unchecked and content_out). A reason that no store used is printed and fails: the list is old.

    python tools/selfhost/level_proof.py --sources F:/.../sources.json --footer F:/.../footer --content F:/.../content \\
        --decisions F:/.../decisions.tsv --reasons F:/.../reasons.tsv --sidecars F:/.../b19/verify.json \\
        --after 2026-12-30T04:00Z --out F:/.../level_proof.json
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ahead_list as A  # noqa: E402
import levelkit as K  # noqa: E402

KINDS = ("unchecked", "r2_only", "local_only", "content_out")
LISTS = ("behind", "ahead", "r2_only", "local_only", "errors")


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


def load_run(folder: str, store: str, after, content: bool) -> tuple[str, dict | None]:
    """('done', json) | ('unchecked', None); raises ValueError with a safe text when neither is proven."""
    p, js = os.path.join(folder, store + ".receipt.json"), os.path.join(folder, store + ".json")
    if not os.path.exists(p):
        raise ValueError("no run receipt")
    r = K.read_json(p)
    if r.get("store") != store or r.get("content") is not content:
        raise ValueError("the receipt is for another run")
    if K.parse_utc(r["start_utc"]) < after:
        raise ValueError("the run is older than --after")
    if r["state"] == "unchecked":
        if os.path.exists(js):
            raise ValueError("the receipt says no local store, but a JSON is there")
        return "unchecked", None
    if r["state"] != "done":
        raise ValueError("the run did not end well")
    if K.sha256_file(js) != r["json_sha256"]:
        raise ValueError("the JSON is not the one the receipt names")
    d = K.read_json(js)
    if d.get("source") != store:
        raise ValueError("the JSON is for another store")
    lack = [k for k in LISTS if not isinstance(d.get(k), list)]
    if lack:
        raise ValueError(f"the JSON has no list {', '.join(lack)}")
    return "done", d


def match_signed(found: dict, signed: dict, kind: str) -> list:
    """found: {name: evidence}; signed: {name: decision row}. Exactly the signed keep-local and merge rows."""
    bad = []
    for n, ev in found.items():
        r = signed.get(n)
        if r is None or not A.is_signed(r):
            bad.append(f"{kind} {n}: no signed decision")
        elif r["decision"] == "take-r2":
            bad.append(f"{kind} {n}: the decision take-r2 is not done")
        elif r["decision"] == "keep-local" and ev != tuple(r[k] for k in A.EVIDENCE):
            bad.append(f"{kind} {n}: the file is not the one that was signed")
        elif r["decision"] == "merge" and not (ev[1] == r["r2_rows"] and int(ev[0]) >= int(r["local_rows"])):
            bad.append(f"{kind} {n}: the merged file has fewer rows than before, or R2's file changed")
    bad += [f"{kind} {n}: signed {r['decision']}, but the file is no longer {kind}" for n, r in signed.items()
            if n not in found and r["decision"] != "take-r2"]
    return bad


def judge_store(s: dict, footer: str, content: str, after, signed: dict, reasons: Reasons) -> tuple[list, dict]:
    st, bad, info = s["store"], [], {}
    in_set = s["content_set"] is True
    if not in_set and not s.get("reason") and not reasons.has("content_out", st):
        bad.append("outside the content set with no reason")
    try:
        state, d = load_run(footer, st, after, False)
    except Exception as e:                                                # noqa: BLE001 - not judged = failed
        return bad + [f"footer: {e if type(e) is ValueError else type(e).__name__}"], info
    info["state"] = state
    if state == "unchecked":
        if not reasons.has("unchecked", st):
            bad.append("UNCHECKED (no local store) with no reason")
        if signed:
            bad.append("signed decisions, but there is no local store")
        return bad, info
    info.update({k: len(d[k]) for k in LISTS}, same=d.get("same"))
    if d["behind"]:
        bad.append(f"behind: {len(d['behind'])}")
    if d["errors"]:
        bad.append(f"errors: {len(d['errors'])}")
    ahead = {n: (str(lr), str(rr), "", "") for n, lr, rr in d["ahead"]}
    bad += match_signed(ahead, {k[1]: r for k, r in signed.items() if k[0] == "ahead"}, "ahead")
    bad += [f"r2_only {n}: no reason" for n in d["r2_only"] if not reasons.has("r2_only", st, n)]
    rev = {k[1]: r for k, r in signed.items() if k[0] == "revised"}
    bad += [f"{k[0]} {k[1]}: a row that was not judged" for k in signed if k[0] not in ("ahead", "revised")]
    if not in_set:
        if rev:
            bad.append("signed `revised` rows for a store outside the content set")
        return bad, info
    bad += [f"local_only {n}: no reason" for n in d["local_only"] if not reasons.has("local_only", st, n)]
    try:
        cstate, c = load_run(content, st, after, True)
        if cstate != "done":
            raise ValueError("the content run says no local store")
        if not isinstance(c.get("revised"), list):
            raise ValueError("the content JSON has no key `revised`")
    except Exception as e:                                                # noqa: BLE001
        return bad + [f"content: {e if type(e) is ValueError else type(e).__name__}"], info
    info["revised"] = len(c["revised"])
    if c["errors"]:
        bad.append(f"content errors: {len(c['errors'])}")
    for k in ("behind", "ahead", "r2_only", "local_only"):
        if sorted(map(str, c[k])) != sorted(map(str, d[k])):
            bad.append(f"the footer run and the content run do not agree on `{k}`")
    found = {x[0]: (str(x[1]), str(x[2]), str(x[3]), str(x[4])) for x in c["revised"]}
    return bad + match_signed(found, rev, "revised"), info


def sidecar_problems(path: str, after) -> list:
    try:
        r = K.read_json(path)
        bad = []
        if r["mode"] != "verify":
            bad.append("the sidecar receipt is not from --verify")
        if K.parse_utc(r["listing_utc"]) < after:
            bad.append("the sidecar receipt is older than --after")
        if r["differences"] or not r["copy"]:
            bad.append(f"sidecars: {len(r['differences'])} difference(s) in {len(r['copy'])} key(s)")
        if len(r["lane"]) != 3 or any(v != "equal" for v in r["lane"].values()):
            bad.append("the statcan lane files are not proven equal")
        return bad
    except Exception as e:                                                # noqa: BLE001
        return [f"the sidecar receipt cannot be read ({type(e).__name__})"]


def proof(src: dict, footer, content, after, decisions: list, reasons: Reasons, withheld_ok=False) -> dict:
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
    for s in stores:
        bad, info = judge_store(s, footer, content, after, by.get(s["store"], {}), reasons)
        res["stores"][s["store"]] = {"pass": not bad, "problems": bad, **info}
    res["general"] += [f"a reason that nothing used: {' '.join(k)}" for k in reasons.unused()]
    return res


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="B25: the level proof")
    for x in ("--sources", "--footer", "--content", "--decisions", "--reasons", "--sidecars", "--after", "--out"):
        ap.add_argument(x, required=True)
    ap.add_argument("--withheld-reviewed", action="store_true",
                    help="the coordinator judged the withheld names (R888) outside this tool")
    a = ap.parse_args(argv)
    try:
        K.out_dir(os.path.dirname(a.out))
        after = K.parse_utc(a.after)
        reasons = Reasons(K.read_tsv(a.reasons, ("kind", "store", "name", "reason", "signed_by")))
        res = proof(K.read_json(a.sources), a.footer, a.content, after, A.load_decisions(a.decisions), reasons,
                    a.withheld_reviewed)
        res["general"] += sidecar_problems(a.sidecars, after)
    except K.Refused as e:
        print(f"REFUSED: {e}")
        return 2
    fail = {s: r["problems"] for s, r in res["stores"].items() if not r["pass"]}
    res.update(utc=K.utcnow(), after=a.after, level=not fail and not res["general"],
               inputs={k: K.sha256_file(getattr(a, k)) for k in ("sources", "decisions", "reasons", "sidecars")})
    K.write_json(a.out, res)
    for g in res["general"]:
        print(f"  FAIL  {g}")
    for s, bad in fail.items():
        for b in bad[:5]:
            print(f"  FAIL  {s}: {b}")
        if len(bad) > 5:
            print(f"  FAIL  {s}: and {len(bad) - 5} more (in {a.out})")
    print(f"{'LEVEL' if res['level'] else 'NOT LEVEL'}: {len(res['stores']) - len(fail)} of {len(res['stores'])} "
          f"store(s) pass; wrote {a.out}")
    return 0 if res["level"] else 1


if __name__ == "__main__":
    sys.exit(main())
