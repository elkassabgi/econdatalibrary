"""T26: one signature for a class of sidecar lines, on a list that names each file with its hash. It writes no store file.

sidecar_copy.py wants one signed line for each file that is not equal on both sides. For thousands of files that are
only here (the .done files of a crawler) one person cannot sign each line. So a person signs a LIST:

    make   one list for one class: each file with size, md5 and sha256, read from the disk now. The md5 must be the
           one of the dry run's <mode>.lines.tsv, else the file changed and it is not in the list (rc 1).
    fill   puts the signatures into the lines file for sidecar_copy.py --lines. SIGNED is a small TSV that a person
           writes: class, list, list_sha256, rows, limit, signed_by. A list counts only when its own sha256 and its
           number of rows are those of the signed row. A line is filled only when the file is exactly the listed one:
           md5 in the dry run, and md5 and sha256 of a new reading.
           Lines that no list answers for stay open, and sidecar_copy.py goes on to call them failures.
    hold   ONLY in the hold, for files that the four crawlers of this computer made after the signature. It makes the
           list HOLD from the new dry run (--lines with the signatures of `fill`), and stops at the first doubt:
             * the four programs stopped before that dry run began (--stopped), and the writers' hold stands;
             * only statcan, istat, cbs_nl, gus_dbw; a line of these that is also on R2 stops the step;
             * each name fits a pattern of the signed pattern file. One name outside stops the step;
             * not more names than the signed limit;
             * a name of a `single` pattern (a state file that a loader reads) is never in the list: it is printed,
               and a person signs it one by one.
           Then a person looks at the list and signs it as class HOLD, and `fill` runs again. `fill` makes these
           checks again for a list HOLD, from the same files.

PATTERNS: TSV source, pattern, kind (class | single), reason. `pattern` is a regular expression for the whole name
below clean_full/<source>/. One that fits any name is refused. The file is signed as class PATTERNS in SIGNED.
STOPPED: JSON {"stopped_utc": ..., "programs": {the four names: the evidence in words}}.

    python tools/selfhost/sign_class.py make --lines F:/.../plan.lines.tsv --keys F:/.../class_L.tsv --class L \\
        --decision keep-local --reason "..." --data E:/research/econfindatalibrary/data --out F:/.../L.list.tsv
    python tools/selfhost/sign_class.py fill --lines F:/.../plan.lines.tsv --signed F:/.../signed.tsv \\
        --data ... --out F:/.../lines_signed.tsv [--dry-run-receipt ... --stopped ...  for a list HOLD]
    python tools/selfhost/sign_class.py hold --lines F:/.../plan.lines.tsv --dry-run-receipt F:/.../plan.json \\
        --signed F:/.../signed.tsv --stopped F:/.../stopped.json --data ... --out F:/.../HOLD.list.tsv

rc 0 good; 1 something was left out or stays open; 2 refused.
"""
from __future__ import annotations

import argparse
import hashlib
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import levelkit as K  # noqa: E402
import sidecar_copy as S  # noqa: E402

CRAWLERS = ("statcan", "istat", "cbs_nl", "gus_dbw")
LIST = ("class", "key", "decision", "reason", "r2_etag", "local_size", "local_md5", "local_sha256")
SIGNED = ("class", "list", "list_sha256", "rows", "limit", "signed_by")
PATTERN = ("source", "pattern", "kind", "reason")
HOLD, PATTERNS = "HOLD", "PATTERNS"
PROBE = ("zzprobe/0/none", "zzprobe.none", "0", "a", "_a.json", "zz/zz.done")      # a pattern for all of these is no pattern


def hashes(path: str) -> tuple:
    """(size, md5, sha256) of one reading."""
    a, b, n = hashlib.md5(), hashlib.sha256(), 0
    with open(path, "rb") as f:
        for x in iter(lambda: f.read(8 * K.MIB), b""):
            a.update(x)
            b.update(x)
            n += len(x)
    return n, a.hexdigest(), b.hexdigest()


def read_lines(path: str) -> dict:
    rows = K.read_tsv(path, (*S.LINE, "state", "local_size"))
    out = {r["key"]: r for r in rows}
    if len(out) != len(rows):
        raise K.Refused("a key stands two times in --lines")
    return out


def rows_for(keys, lines: dict, data: str, cls: str, decision: str, reason: str) -> tuple[list, list]:
    """(rows of the list, [key, why] of the files that cannot be in it)."""
    rows, bad = [], []
    for k in sorted(keys):
        ln = lines.get(k)
        if ln is None:
            bad.append((k, "it has no line in this dry run"))
        elif ln["signed_by"]:
            bad.append((k, "it is signed already"))
        elif ln["state"] != S.LOCAL_ONLY or ln["r2_etag"]:
            bad.append((k, "it is not a file that is only here: sign it by itself"))
        else:
            try:
                n, md5, sha = hashes(S.local_path(data, k))
            except (OSError, K.Refused) as e:
                bad.append((k, f"it cannot be read ({type(e).__name__})"))
                continue
            if md5 != ln["local_md5"]:
                bad.append((k, "it changed after the dry run"))
            else:
                rows.append({"class": cls, "key": k, "decision": decision, "reason": reason, "r2_etag": "",
                             "local_size": n, "local_md5": md5, "local_sha256": sha})
    return rows, bad


def signed_rows(path: str) -> dict:
    """{class: row}, only rows that a person signed, with the list proven to be the signed one."""
    out, here = {}, os.path.dirname(os.path.abspath(path))
    for r in K.read_tsv(path, SIGNED):
        if r["class"] in out:
            raise K.Refused("a class stands two times in --signed")
        if not r["signed_by"]:
            raise K.Refused(f"class {r['class']}: nobody signed it")
        p = os.path.join(here, r["list"])
        if os.path.basename(r["list"]) != r["list"] or not os.path.isfile(p):
            raise K.Refused(f"class {r['class']}: the list must be a file beside --signed")
        body = K.read_tsv(p, PATTERN if r["class"] == PATTERNS else LIST)
        if K.sha256_file(p) != r["list_sha256"].lower():
            raise K.Refused(f"class {r['class']}: the list is not the signed one (sha256)")
        if str(len(body)) != r["rows"] or not body:
            raise K.Refused(f"class {r['class']}: the list has {len(body)} rows, not the signed number")
        out[r["class"]] = {**r, "body": body}
    return out


def load_patterns(signed: dict) -> tuple[list, int]:
    if PATTERNS not in signed:
        raise K.Refused("--signed has no signed pattern file (class PATTERNS)")
    s, out = signed[PATTERNS], []
    if not s["limit"].isdigit() or int(s["limit"]) < 1:
        raise K.Refused("the pattern file is signed without a limit for the count")
    for r in s["body"]:
        if r["source"] not in CRAWLERS:
            raise K.Refused("a pattern for a source that is none of the four crawlers")
        if r["kind"] not in ("class", "single") or not r["pattern"] or not r["reason"]:
            raise K.Refused("a pattern row with a wrong kind, no pattern or no reason")
        try:
            rx = re.compile(r["pattern"])
        except re.error:
            raise K.Refused("a pattern is not a regular expression") from None
        if sum(bool(rx.fullmatch(p)) for p in PROBE) > 1:
            raise K.Refused("a pattern that fits any name is no pattern")
        out.append((r["source"], rx, r["kind"]))
    return out, int(s["limit"])


def check_stopped(path: str, receipt: str, lines_path: str, data: str) -> None:
    """The four programs stopped before the dry run of these lines began, and the hold stands now."""
    st, plan = K.read_json(path), K.read_json(receipt)
    if set(st["programs"]) != set(CRAWLERS) or not all(isinstance(v, str) and v.strip() for v in st["programs"].values()):
        raise K.Refused("--stopped must say for each of the four programs how one knows that it stopped")
    want = os.path.splitext(os.path.abspath(receipt))[0] + ".lines.tsv"
    if os.path.normcase(want) != os.path.normcase(os.path.abspath(lines_path)):
        raise K.Refused("--dry-run-receipt is not the receipt of --lines")
    if not K.parse_utc(st["stopped_utc"]) < K.parse_utc(plan["listing_utc"]):
        raise K.Refused("the dry run began before the programs stopped: make a new one")
    h = S.holds(data)
    if h:
        raise K.Refused("; ".join(h))


def judge_hold(keys, lines: dict, patterns: list, limit: int) -> tuple[list, list]:
    """(names for the list, names to sign one by one). Any doubt stops the step."""
    group, single = [], []
    for k in sorted(keys):
        a = k.split("/", 2)
        if len(a) < 3 or a[0] != "clean_full" or a[1] not in CRAWLERS:
            raise K.Refused(f"STOP: not a file of the four crawlers: {k}")
        kinds = {kind for src, rx, kind in patterns if src == a[1] and rx.fullmatch(a[2])}
        if "single" in kinds:
            single.append(k)
        elif lines[k]["state"] != S.LOCAL_ONLY or lines[k]["r2_etag"]:
            raise K.Refused(f"STOP: this file is also on R2, or was not judged: {k}")
        elif "class" not in kinds:
            raise K.Refused(f"STOP: no signed pattern fits {k}")
        else:
            group.append(k)
    if len(group) > limit:
        raise K.Refused(f"STOP: {len(group)} files, more than the signed limit of {limit}: a person must look")
    return group, single


def make(a) -> int:
    lines = read_lines(a.lines)
    keys = [r["key"] for r in K.read_tsv(a.keys, ("key",))]
    if not keys or len(set(keys)) != len(keys):
        raise K.Refused("--keys is empty, or holds a key two times")
    if a.cls in (HOLD, PATTERNS):
        raise K.Refused(f"the class name {a.cls} has its own command")
    rows, bad = rows_for(keys, lines, a.data, a.cls, a.decision, a.reason)
    return finish(a.out, rows, bad)


def finish(out: str, rows: list, bad: list, single=()) -> int:
    K.write_tsv(out, LIST, rows)
    for k, why in bad:
        print(f"  NOT IN THE LIST  {k}: {why}")
    for k in single:
        print(f"  SIGN BY ITSELF  {k}")
    print(f"{len(rows)} file(s), {sum(r['local_size'] for r in rows):,} bytes, {len(bad)} left out, {len(single)} to "
          f"sign one by one; wrote {out}; sha256 {K.sha256_file(out)}")
    return 1 if bad or single or not rows else 0


def hold(a) -> int:
    signed = signed_rows(a.signed)
    patterns, limit = load_patterns(signed)
    check_stopped(a.stopped, a.dry_run_receipt, a.lines, a.data)
    lines = read_lines(a.lines)
    mine = [k for k, r in lines.items() if not r["signed_by"] and k.split("/")[1] in CRAWLERS]
    group, single = judge_hold(mine, lines, patterns, limit)
    rows, bad = rows_for(group, lines, a.data, HOLD, S.KEEP, "made by the crawler after the signature, before its stop")
    if bad:                                               # the programs stand still: no file may move now
        raise K.Refused(f"STOP: {len(bad)} file(s) changed after the dry run, for example {bad[0][0]}")
    return finish(a.out, rows, bad, single)


def now(data: str, key: str) -> tuple | None:
    try:
        n, md5, sha = hashes(S.local_path(data, key))
        return str(n), md5, sha
    except (OSError, K.Refused):
        return None


def fill(a) -> int:
    signed, lines = signed_rows(a.signed), read_lines(a.lines)
    if HOLD in signed:
        if not (a.stopped and a.dry_run_receipt):
            raise K.Refused("a list HOLD needs --stopped and --dry-run-receipt")
        check_stopped(a.stopped, a.dry_run_receipt, a.lines, a.data)
        patterns, limit = load_patterns(signed)
        keys = [r["key"] for r in signed[HOLD]["body"]]
        if set(keys) - set(lines):
            raise K.Refused("the list HOLD names a file that has no line in this dry run")
        _group, single = judge_hold(keys, lines, patterns, limit)
        if single:
            raise K.Refused(f"the list HOLD names a state file that is signed one by one: {single[0]}")
    n, void, seen = {}, [], set()
    for cls, s in signed.items():
        if cls == PATTERNS:
            continue
        for r in s["body"]:
            k = r["key"]
            if r["class"] != cls or r["decision"] not in S.DECISIONS or not r["reason"] or not r["local_sha256"]:
                raise K.Refused(f"class {cls}: a row with another class, no decision, no reason or no sha256")
            if k in seen:
                raise K.Refused(f"a key stands in two signed lists: {k}")
            seen.add(k)
            ln = lines.get(k)
            if ln is None:
                void.append((cls, k, "no line in this dry run"))
            elif ln["signed_by"]:
                raise K.Refused(f"a key is signed by itself and in the list of class {cls}: {k}")
            elif (r["r2_etag"], r["local_md5"], ln["state"]) != (ln["r2_etag"], ln["local_md5"], S.LOCAL_ONLY):
                void.append((cls, k, "another file than the listed one"))
            elif now(a.data, k) != (r["local_size"], r["local_md5"], r["local_sha256"]):
                void.append((cls, k, "the file on the disk is another one now"))
            else:
                ln.update(decision=r["decision"], reason=f"class {cls}: {r['reason']}", signed_by=s["signed_by"])
                n[cls] = n.get(cls, 0) + 1
    cols = (*S.LINE, "state", "local_size")
    K.write_tsv(a.out, cols, list(lines.values()))
    for cls, k, why in void[:20]:
        print(f"  VOID  {cls} {k}: {why}")
    left = sum(not r["signed_by"] for r in lines.values())
    print(f"filled {n}, void {len(void)}, lines still open {left}; wrote {a.out}")
    return 1 if void or left else 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="T26: one signature for a class of lines")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name, fn in (("make", make), ("fill", fill), ("hold", hold)):
        p = sub.add_parser(name)
        p.set_defaults(fn=fn)
        p.add_argument("--lines", required=True)
        p.add_argument("--out", required=True)
        p.add_argument("--data", required=True)
        if name == "make":
            p.add_argument("--keys", required=True, help="a TSV with a column `key`")
            p.add_argument("--class", dest="cls", required=True)
            p.add_argument("--decision", required=True, choices=(S.KEEP, S.MOVED))
            p.add_argument("--reason", required=True)
        else:
            p.add_argument("--signed", required=True)
            for x in ("--stopped", "--dry-run-receipt"):
                p.add_argument(x, required=name == "hold")
    a = ap.parse_args(argv)
    try:
        K.out_dir(os.path.dirname(os.path.abspath(a.out)))
        return a.fn(a)
    except K.Refused as e:
        print(f"REFUSED: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
