"""Rule U of the T0 plan: which comparison answers for which version of which file. Shared by B20, B25 and B27.

A comparison (footer_runs.py) writes, beside its JSON, the VERSION of each file that it compared: local size and
mtime_ns, R2 size, ETag and upload time. A version counts only when the listing before the comparison and the listing
after it are equal, and neither side was written after the comparison began. A later listing (ahead_list.py scan) says
which version is there now. The old answer is good for exactly that version, however old it is, while

  * the JSON and the versions are the ones that the receipt names by sha256, and
  * the comparing code is the same (M1): each file of the econ checkout that the comparison loaded, the files of
    FIXED, the tools here, the versions of python, duckdb and pyarrow, and the source list.

Age alone proves nothing and spoils nothing. LIMIT: a local write that keeps the size AND sets the old time back is not
seen. The file imports the standard library only: footer_runs.py uses it inside the guarded child process.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import platform
import re

ROOTS = ("clean_full", "clean_grouped")
# K6: programs on this computer write these stores, and equal counts there do not show a wrong value
CRAWLER = ("gus_dbw", "cbs_nl", "istat", "statcan")
# E1: footer_diff.py reads the first root of a store only. In these folders equal bytes may stand for the footer
EQUAL_BYTES = (("clean_grouped", "eurostat"), ("clean_grouped", "worldbank_wdi"))
# footer_diff.py takes the fingerprint from core/derive_csv.py; the registry decides the content set
FIXED = ("tools/footer_diff.py", "core/derive_csv.py", "core/duck_spill.py", "updater/registry.yaml")
TOOLS = ("evidence.py", "footer_runs.py", "ahead_list.py", "levelkit.py")
LIBS = ("duckdb", "pyarrow")
LISTS = ("behind", "ahead", "revised", "errors", "r2_only", "local_only")


def sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def read_json(path: str):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def utc(s: str) -> float:
    d = dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    if d.tzinfo is None:
        raise ValueError("a time with no zone")
    return d.timestamp()


# ---- versions ----------------------------------------------------------------------------------------------------

def listing(s3, bucket: str, data: str, root: str, store: str) -> dict:
    """{"local": {name: [size, mtime_ns]}, "r2": {name: [size, etag, upload time]}} of one store, parquets only."""
    from core import cutover                                             # noqa: PLC0415
    cutover.refuse_if_cut_over("evidence.listing - it lists R2, which is the old copy after T0")
    d, prefix, tok = os.path.join(data, root, store), f"{root}/{store}/", None
    out = {"local": {}, "r2": {}}
    while True:
        kw = {"Bucket": bucket, "Prefix": prefix, **({"ContinuationToken": tok} if tok else {})}
        r = s3.list_objects_v2(**kw)
        for o in r.get("Contents") or []:
            if o["Key"].endswith(".parquet"):
                out["r2"][o["Key"][len(prefix):-8]] = [o["Size"], str(o.get("ETag") or "").strip('"'),
                                                      o["LastModified"].timestamp()]
        if not r.get("IsTruncated"):
            break
        tok = r["NextContinuationToken"]
    for dp, _d, fs in os.walk(d):
        rel = os.path.relpath(dp, d).replace(os.sep, "/")
        for f in fs:
            if f.endswith(".parquet"):
                st = os.stat(os.path.join(dp, f))
                out["local"][f[:-8] if rel == "." else f"{rel}/{f[:-8]}"] = [st.st_size, st.st_mtime_ns]
    return out


def version(rec: dict, name: str):
    lo, r2 = rec["local"].get(name), rec["r2"].get(name)
    return None if not lo or not r2 or not r2[1] else [*lo, *r2]


def steady(before: dict, after: dict, began: float) -> tuple[dict, list]:
    """({name: version}, names with no version): the files on both sides that did not change during the comparison."""
    good, moved = {}, []
    for n in sorted((set(before["local"]) & set(before["r2"])) | (set(after["local"]) & set(after["r2"]))):
        v = version(after, n)
        if v and v == version(before, n) and v[1] / 1e9 < began and v[4] < began:
            good[n] = v
        else:
            moved.append(n)
    return good, moved


# ---- the comparing code (M1) -------------------------------------------------------------------------------------

def code_now(repo: str, stores: list, files=()) -> dict:
    from importlib import metadata                                       # noqa: PLC0415
    here = os.path.dirname(os.path.abspath(__file__))
    rows = sorted([s["store"], bool(s["content_set"])] for s in stores)
    return {"files": {p: sha256(os.path.join(repo, *p.split("/"))) for p in sorted({*FIXED, *files})},
            "tools": {p: sha256(os.path.join(here, p)) for p in TOOLS},
            "libs": {"python": platform.python_version(), **{p: metadata.version(p) for p in LIBS}},
            "sources": hashlib.sha256(json.dumps(rows).encode()).hexdigest()}


# ---- the answers -------------------------------------------------------------------------------------------------

class Runs:
    """The folders of footer_runs.py, the newest first. `repo`: the econ checkout that compares now."""

    def __init__(self, folders, repo: str, stores: list):
        self.folders, self.repo, self.stores = [f for f in folders if f], repo, stores
        self._runs, self._code = {}, {}

    def _same_code(self, code: dict) -> bool:
        key = json.dumps(code, sort_keys=True)
        if key not in self._code:
            try:
                self._code[key] = (set(FIXED) <= set(code["files"])
                                   and code == code_now(self.repo, self.stores, code["files"]))
            except (OSError, KeyError, TypeError):
                self._code[key] = False
        return self._code[key]

    def _read(self, folder: str, key: str, store: str):
        """The run as a dict, a text why it cannot be used, or None when there is no run."""
        base = os.path.join(folder, key)
        if not os.path.exists(base + ".receipt.json"):
            return None
        try:
            r = read_json(base + ".receipt.json")
            if r["state"] != "done":
                return f"the run is {r['state']}, not done"
            if r["store"] != store or r["json_sha256"] != sha256(base + ".json") or (
                    r["versions_sha256"] != sha256(base + ".versions.json")):
                return "the result is not the one that the receipt names"
            if not self._same_code(r["code"]):
                return "the comparing code or the source list is another one"
            d, v = read_json(base + ".json"), read_json(base + ".versions.json")
            asked = r["asked"]
            need = [k for k in LISTS if k != "revised" or r["content"] or asked]
            lack = [k for k in need if not isinstance(d.get(k), list)]
            if lack:
                return f"the JSON has no key `{'`, `'.join(lack)}`"
            if d["source"] != store or d["root"] != v["root"]:
                return "the JSON is for another store"
            by = {}
            for k in LISTS:
                for x in d.get(k) or []:
                    by.setdefault(x if isinstance(x, str) else x[0], (k, () if isinstance(x, str) else tuple(x[1:])))
            return {"root": d["root"], "asked": asked, "content": r["content"] is True, "start": utc(r["start_utc"]),
                    "by": by, "versions": v["versions"], "folder": folder}
        except Exception as e:                                            # noqa: BLE001 - not read = no answer
            return f"the run cannot be read ({type(e).__name__})"

    def _runs_of(self, root: str, store: str) -> list:
        if (root, store) not in self._runs:
            self._runs[root, store] = [r for f in self.folders for k in (store, f"{root}__{store}")
                                       if (r := self._read(f, k, store)) is not None]
        return self._runs[root, store]

    def answer(self, root, store, name, now, content: bool, after: float | None = None) -> tuple:
        """(kind, evidence) for the version `now`; kind = behind, ahead, revised, equal (by content) or same (by rows
        and last date). (None, why) when no run answers. `after`: only a run that began at or after this time."""
        why = "no run compared this file"
        for r in self._runs_of(root, store):
            if isinstance(r, str):
                why = r
                continue
            if r["root"] != root or (r["asked"] is not None and name not in r["asked"]):
                continue
            by_content = r["content"] if r["asked"] is None else r["asked"][name] == "content"
            if after is not None and r["start"] < after:
                why = "the run is older than --after"
            elif name not in r["versions"]:
                why = "a side was written during the comparison, or the file was not on both sides"
            elif r["versions"][name] != now:
                why = "another version of the file was compared"
            else:
                kind, ev = r["by"].get(name, ("equal" if by_content else "same", ()))
                if kind in ("errors", "r2_only", "local_only"):
                    why = f"the run has the file in `{kind}`"
                elif kind == "same" and content:
                    why = "only the footer was compared"
                else:
                    return kind, ev
        return None, why


class Scan:
    """The listings and md5 answers of `ahead_list.py scan`, for the present round only."""

    def __init__(self, folder: str, form: int):
        self.dir, self.form = folder, form
        s = read_json(os.path.join(folder, "summary.json"))
        self.not_listed = {*s["stores_not_listed"], *(name for name, _error in s["store_errors"])}
        self.start = utc(read_json(os.path.join(folder, "round.json"))["start_utc"])
        self.stores = {}
        for f in sorted(os.listdir(os.path.join(folder, "list"))):
            m = re.fullmatch(r"(clean_full|clean_grouped)__(.+)\.json", f)
            if m:
                self.stores.setdefault(m[2], []).append(m[1])

    def problem(self, store: str) -> str | None:
        """Why the listing of this store cannot be used, else None. A store with no listing holds nothing."""
        if any(f"{r}/{store}" in self.not_listed for r in ROOTS):
            return "the scan has no good listing of the store"
        for r in self.stores.get(store, []):
            rec = self.listing(r, store)
            if rec.get("v") != self.form or rec["error"] or utc(rec["utc"]) < self.start:
                return "the scan has no good listing of the store"
        return None

    def listing(self, root, store) -> dict:
        return read_json(os.path.join(self.dir, "list", f"{root}__{store}.json"))

    def md5(self, root, store) -> dict:
        p = os.path.join(self.dir, "md5", f"{root}__{store}.json")
        return read_json(p) if os.path.exists(p) else {}


def read_since(md5: list, start: float) -> bool:
    """Did the reading for this md5 record [size, mtime_ns, etag, verdict, time] begin at or after `start`?"""
    return len(md5) > 4 and isinstance(md5[4], (int, float)) and md5[4] >= start


def label(root: str, name: str, roots: list) -> str:
    """The name in the lists that a person signs. Two stores are in both roots, with equal file names."""
    return name if len(roots) == 1 or root == ROOTS[0] else f"{root}:{name}"


def files(scan: Scan, s: dict, runs: Runs, footer_after: float | None = None):
    """One dict for each parquet of the store `s` in the scan: root, name, label, kind, ev, why, version, bytes.
    kind: r2_only | local_only | behind | ahead | revised | level | open (no answer: `why`, and `need` = footer or
    content). `bytes`: True = md5 proves the two files equal; None = md5 cannot tell; False = other bytes.

    A file needs a CONTENT answer when its store is in the content set, or when it is not proven equal and not newer
    here (K4, K5): outside the content set a file that is newer here is this computer's own work. In a CRAWLER store
    that is no reason: each file that is not proven equal needs a content answer (K6).
    `footer_after`: each file also needs a FOOTER answer of a run that began at or after this time (S5 (6)). Rule E1:
    a file in a folder of EQUAL_BYTES needs none when its md5 was read again in the present round and gives R2's
    ETag; it then has `no_footer` = True."""
    roots = scan.stores.get(s["store"], [])
    for root in roots:
        rec, md5 = scan.listing(root, s["store"]), scan.md5(root, s["store"])
        for n in sorted({*rec["local"], *rec["r2"]}):
            f = {"root": root, "name": n, "label": label(root, n, roots), "ev": (), "why": "", "need": "",
                 "version": version(rec, n), "bytes": False, "here": rec["local"].get(n), "no_footer": False}
            v = f["version"]
            if v is None:
                if n in rec["local"] and n in rec["r2"]:
                    yield {**f, "kind": "open", "need": "footer", "why": "R2 gave no ETag"}
                else:
                    yield {**f, "kind": "local_only" if n in rec["local"] else "r2_only"}
                continue
            if v[0] == v[2]:
                m = md5.get(n)
                f["bytes"] = m[3] if m and m[:3] == [v[0], v[1], v[3]] else None
                if f["bytes"] is True and footer_after is not None and len(roots) > 1 and (
                        root, s["store"]) in EQUAL_BYTES and read_since(m, max(scan.start, footer_after)):
                    yield {**f, "kind": "level", "no_footer": True}
                    continue
            need = f["bytes"] is not True and (s["content_set"] is True or s["store"] in CRAWLER or f["bytes"] is None
                                               or v[1] / 1e9 < v[4])
            if footer_after is not None or not f["bytes"]:
                kind, ev = runs.answer(root, s["store"], n, v, False, footer_after)
                if kind is None:
                    yield {**f, "kind": "open", "need": "content" if need else "footer", "why": ev}
                    continue
                if kind in ("behind", "ahead"):
                    yield {**f, "kind": kind, "ev": ev}
                    continue
            if need:
                kind, ev = runs.answer(root, s["store"], n, v, True)
                if kind is None:
                    yield {**f, "kind": "open", "need": "content", "why": ev}
                    continue
                if kind != "equal":
                    yield {**f, "kind": kind, "ev": ev}
                    continue
            yield {**f, "kind": "level"}
