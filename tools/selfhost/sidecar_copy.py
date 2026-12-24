"""B19 (T0 plan, step S5(4)): copy the store sidecars that are not parquet files from R2 to the local store.

footer_diff and mirror_sync see only `.parquet`. The fetchers also keep small JSON files beside the stores: owed
marks, bookmarks, vintages, key shapes. If one is old or absent after T0, a fetcher repeats, skips or refuses work
(a missing imf_imts_direct dims file makes every imts pass refuse).

THE COPY LIST is exact keys (PLAN.md 6b): census, imf_imts_direct, wid and oecd by name, and for each unctad store
that R2 lists: `<store>.parquet.release.json`, `<store>.parquet.keyshape.json`, `_unctad_owed.json`.
THE KEY RECORDS are in the copy list too, for each store folder of the registry: `<store>.parquet.dims.json` (the
order of the key parts; its parquet must be on R2), `_key_tags.json` and `_key_form_hold.json` (which methodology tag
each series had, and "do not pull again yet"). Without them the updater does not see that the publisher changed a key,
and one series goes on as two: that split imf_gfssoo_direct. Each imf_*_direct store of the registry MUST have its
dims file, and the stores in TAGS_REQUIRED their tag file, on both sides, equal and readable: a missing one is a
failure here and in t0_ready.py (check key-records), also when both sides lack it. The receipt holds, for each key
record, size and hash on both sides, and the counts.
EVERY OTHER non-parquet object below the two roots is NAMED and compared, from the names on both sides (plan, T26). Each
one that is not equal is a failure until a person signs ONE LINE for it: --lines, TSV with the columns key, decision,
reason, r2_etag, local_md5, signed_by. Each run writes <mode>.lines.tsv, the lines to fill in, with size, time and hash
of both sides, and <mode>.table.tsv, every object. No store is excepted, also not one that this computer updates.
    take-r2       --apply copies R2's file, with the same protection as the copy list. Not for statcan (ruling t).
    keep-local    the local file is right.
    leave-on-r2   nobody reads it after T0; it is not here and need not come.
    moved-aside   a person moved the local file away; the line is a pass only when the file is gone.
A line is VOID when the file is another one than the signed one (r2_etag, local_md5): sign again. take-r2 is not void
when only R2's file changed: with the writers held R2 is right. A line for an object that is equal or gone is named as
OLD. A line with no decision, reason or name counts as no line. Nothing can be signed for a key record (above), nor for
an object that cannot be judged, but its copy from R2.

A SPLIT MAP (_split_map.json: the choice that cuts a table into its public ids) that is here is NEVER replaced, with a line,
with --take-r2 or as a part of the copy list (census): with another cut the same id gives other rows. When it differs, a
person compares the two maps and signs keep-local; if R2's map is the right one, he moves the local map aside first. A map
that is only on R2 is copied as before.

THE STATCAN LANE FILES (ruling t) are compared FIRST and never copied. Local is the writer. Unless all three are
proven equal, --apply stops before it copies anything.

    (default)  the dry run: list, compare, print, write plan.json. It writes no store file.
    --apply    copy. It needs the S1/S4 holds (logs/STOP_DISPATCH and logs/local_heavy.DONE present,
               local_heavy.lock and statcan_writer.lock absent), and for each source a footer JSON (--footer) not
               older than 6 h with no behind, ahead, R2-only or error row: A SIDECAR DESCRIBES ITS STORE. An
               unctad release record beside an older parquet makes the fetcher skip that release for ever. A source
               with kept-local AHEAD files needs --allow-ahead <source>, after a review.
               For each file: download, md5 == the ETag of the GET and of the listing, a second compare of the local
               file, a backup of the old local file (its md5 proven), the intent on disk, an atomic replace, then
               the file is read back and its md5 compared with the ETag, then the outcome on disk.
               Owed marks go first and release records last, so a stop in the middle leaves too much debt, never a
               release that is recorded with its debt lost.
    RESUME     run the same command again. State is measured, not remembered: a file that is already equal is
               skipped. A temporary file that a stopped run recorded in ledger.jsonl is removed.
    --verify   the proof after the copy, on a fresh listing. rc 0 only with 0 differences and 0 unjudged.

A local file that was written at or after R2's object is NOT replaced (a time is only a reason to refuse, R383):
it is a decision, and --take-r2 <key> records it. An object that is absent on R2 is listed as absent. Present only
locally is a difference. A multipart ETag that no part size gives is `unjudged` = a failure, never equal.

rc 0 all equal; 1 a difference, a failed copy or something not judged; 2 refused; 3 the lane files stop the step.
R2 is read only. After the CUTOVER flag the tool refuses (R2 is then the old copy), as mirror_sync does.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import levelkit as K  # noqa: E402

FIXED = {
    "census": ("_census_owed.json", "_split_map.json", "_rotation.json"),
    "imf_imts_direct": ("_imts_owed.json",),                  # its dims file is a key record, below
    "wid": ("_country_vintage.json",),
    "oecd": ("_giant_state.json",),
}
LANE_KEYS = tuple(f"clean_full/statcan/{n}" for n in ("_lane_state.json", "_lane_progress.json",
                                                      "_catalogue_debt.json"))
_RECORD = re.compile(r"^clean_full/([a-z0-9_]+)/(?:(.+\.parquet)\.dims\.json|_key_tags\.json|"
                     r"_key_form_hold\.json)$")
_IMF_DIRECT = re.compile(r"^imf_[a-z0-9]+_direct$")
TAGS_REQUIRED = ("imf_gfssoo_direct",)
# These two stores never had a dims record. It may be absent on BOTH sides only while the registry has the source
# paused (no fetcher reads it) and the parquet is on both sides. Each other case follows the normal rule.
MAY_LACK_DIMS = ("imf_fdi_direct", "imf_world_direct")
# The dims record after the key fold (T0 plan B38). The record before it has 175 bytes and is usable too, so only the
# bytes show that the fold was done.
PINNED = {"clean_full/imf_gfssoo_direct/imf_gfssoo_direct.parquet.dims.json": (158, "9e88e2f3c6a74799e9ca23343993c1e4")}
_SPLIT_MAP = re.compile(r"/_split_map\.json$")
_UNCTAD = re.compile(r"^clean_full/(unctad_[a-z0-9_]+)/([^/]+)\.parquet$")
# a state file that is in no store folder -> the stores that it describes (updater/strategies/fetchers/sec_edgar_13f.py)
ROOT_FILES = {"clean_full/_sec_edgar_incr_state.json": ("edgar_13f", "edgar_insider")}
# in place first ... in place last
_ORDER = (re.compile(r"_owed\.json$|_key_form_hold\.json$|_pending\.json$"),
          re.compile(r"\.(dims|keyshape)\.json$|_split_map\.json$|_key_tags\.json$|/_repull/"),
          re.compile(r"_rotation\.json$"))
MAX_AGE_H = 6.0
MAX_BYTES = 256 * K.MIB
EQUAL, DIFFERS, ABSENT_BOTH = "equal", "differs", "absent on both sides"
R2_ONLY, LOCAL_ONLY, UNJUDGED = "absent locally", "absent on R2, present locally", "unjudged"
MISSING, DAMAGED = "MISSING on both sides", "equal, but not a usable record"
ACCEPTED, NOT_PINNED = "absent on both sides, accepted while paused", "equal, but not the record after the key fold"
TAKE, KEEP, LEAVE, MOVED = DECISIONS = ("take-r2", "keep-local", "leave-on-r2", "moved-aside")
LINE = ("key", "decision", "reason", "r2_etag", "local_md5", "signed_by")
TABLE = ("key", "state", "route", "r2_size", "r2_utc", "r2_etag", "local_size", "local_utc", "local_md5")


def order(key: str) -> int:
    return next((i for i, rx in enumerate(_ORDER) if rx.search(key)), len(_ORDER))


def required_records(folders) -> list:
    """The key records that must exist, from the registry and not from a listing: a store that R2 lost is seen."""
    return ([f"clean_full/{d}/{d}.parquet.dims.json" for d in sorted(folders) if _IMF_DIRECT.match(d)]
            + [f"clean_full/{d}/_key_tags.json" for d in TAGS_REQUIRED if d in folders])


def record_keys(r2_keys, folders) -> list:
    """The key records R2 holds for the registry's stores. A dims file whose parquet is not on R2 (an old staging
    name) belongs to no store: it stays with the other objects, which are named."""
    out = []
    for k in r2_keys:
        m = _RECORD.match(k)
        if m and m.group(1) in folders and (m.group(2) is None or k[:-len(".dims.json")] in r2_keys):
            out.append(k)
    return out


def usable(path: str) -> bool:
    """Would a fetcher get an answer from this record? An empty or cut file is equal on both sides and still bad."""
    try:
        d = K.read_json(path)
    except (OSError, ValueError):
        return False
    if path.endswith(".dims.json"):
        v = d.get("key_dims") if isinstance(d, dict) else None
        return isinstance(v, list) and bool(v) and all(isinstance(x, str) and x for x in v)
    return isinstance(d, dict) and (not path.endswith("_key_tags.json") or isinstance(d.get("tags"), dict))


def copy_list(r2_keys, folders=()) -> list:
    keys = [f"clean_full/{s}/{n}" for s, names in FIXED.items() for n in names]
    keys += required_records(folders) + record_keys(r2_keys, folders)
    for k in r2_keys:
        m = _UNCTAD.match(k)
        if m:
            d = f"clean_full/{m.group(1)}/"
            keys += [f"{k}.release.json", f"{k}.keyshape.json", d + "_unctad_owed.json"]
    out = sorted(set(keys), key=lambda k: (order(k), k))
    if set(out) & set(LANE_KEYS) or any(k.startswith("clean_full/statcan/") for k in out):
        raise K.Refused("a statcan key is in the copy list (ruling t)")          # a second lock
    return out


def local_path(data: str, key: str) -> str:
    parts = key.split("/")
    if (parts[0] not in K.ROOTS or len(parts) < 2 or (len(parts) == 2 and "." not in parts[1])
            or key.endswith(".parquet")
            or any(p in ("", ".", "..") or "\\" in p or ":" in p for p in parts)):
        raise K.Refused("a key that is not a sidecar below a store root")
    return os.path.join(data, *parts)


def compare(data: str, key: str, obj) -> str:
    p = local_path(data, key)
    try:
        st = os.stat(p)
    except FileNotFoundError:
        return ABSENT_BOTH if obj is None else R2_ONLY
    except OSError:
        return UNJUDGED
    if obj is None:
        return LOCAL_ONLY
    if st.st_size != obj["Size"]:
        return DIFFERS
    try:
        same = K.file_matches_etag(p, obj.get("ETag"))
    except OSError:
        return UNJUDGED
    return {True: EQUAL, False: DIFFERS, None: UNJUDGED}[same]


def local_objects(data: str) -> set:
    """The keys of all local files below the two roots that are not parquets."""
    out = set()
    for root in K.ROOTS:
        for dp, _d, fs in os.walk(os.path.join(data, root)):
            rel = os.path.relpath(dp, data).replace(os.sep, "/")
            out.update(f"{rel}/{f}" for f in fs if not f.endswith(".parquet"))
    return out


def stores_of(key: str) -> tuple:
    """The store folders whose state this object holds; () = nobody knows, so R2's copy is never taken."""
    parts = key.split("/")
    return (parts[1],) if len(parts) > 2 else ROOT_FILES.get(key, ())


def side(data: str, key: str, obj, read=True) -> dict:
    """Size, time and hash of both sides. read=False: the local file is not opened."""
    r = {"r2_size": "", "r2_etag": "", "r2_utc": "", "local_size": "", "local_md5": "", "local_utc": ""}

    def iso(t):
        return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if obj is not None:
        r.update(r2_size=obj["Size"], r2_etag=K.norm_etag(obj.get("ETag")) or "",
                 r2_utc=iso(obj["LastModified"].timestamp()))
    try:
        p = local_path(data, key)
        st = os.stat(p)
        r.update(local_size=st.st_size, local_utc=iso(st.st_mtime), local_md5=_md5(p) if read else "")
    except FileNotFoundError:
        pass
    except (OSError, K.Refused):
        r["local_md5"] = "not read"
    return r


def route(key: str, reg: dict) -> str:
    out = []
    for d in stores_of(key):
        r = reg.get(d) if d in reg else {}
        out.append("not in the registry" if d not in reg else ("local" if (r or {}).get("local") else "cloud")
                   + (", paused" if (r or {}).get("paused") else ""))
    return "; ".join(sorted(set(out))) or "no store"


def survey(s3, data: str, hide: K.Withheld, no_read=()) -> dict:
    """The fresh listing of both roots, and the compare state of each sidecar, from the names on BOTH sides: a key
    record that is only here is a difference (after T0 a fetcher would obey an old hold). The other objects of a store
    in `no_read` are not opened (a program writes to it now, and Windows cannot replace a file that somebody reads):
    they stay unjudged."""
    objs = {}
    for root in K.ROOTS:
        if not os.path.isdir(os.path.join(data, root)):
            raise K.Refused(f"the local store root {root} is absent below --data")
        got, _s = K.list_prefix(s3, root + "/")
        if not any(o["Key"].endswith(".parquet") for o in got):
            raise K.Refused(f"R2 listed no parquet below {root}/ - an empty listing is not a result")
        objs.update({o["Key"]: o for o in got})
    reg = K.registry_sources()
    folders = {d for d in reg if not hide.source(d)} - {"statcan"}
    every = {**objs, **dict.fromkeys(local_objects(data) - set(objs))}
    names, must = copy_list(every, folders), required_records(folders)
    others = []
    for k in every:
        if k.endswith((".parquet", "/")) or k in names or k in LANE_KEYS:
            continue
        parts = k.split("/")
        if hide.source(parts[1]) if len(parts) > 2 else (k not in ROOT_FILES and hide.text(k)):
            continue
        others.append(k)
    res = {"utc": K.utcnow(), "r2": objs, "lane": {k: compare(data, k, objs.get(k)) for k in LANE_KEYS},
           "copy": {k: compare(data, k, objs.get(k)) for k in names}, "others": {}}
    for k in sorted(others):
        try:
            res["others"][k] = UNJUDGED if k in objs and k.split("/")[1] in no_read else compare(data, k, objs.get(k))
        except K.Refused:                                 # a name that is no file name here
            res["others"][k] = UNJUDGED
    res["records"], res["record_counts"] = prove_records(data, res["copy"], objs, must, paused(reg))
    res["sides"] = {k: {"state": v, "route": route(k, reg),
                        **side(data, k, objs.get(k), not set(stores_of(k)) & set(no_read))}
                    for part in ("lane", "copy", "others") for k, v in res[part].items()}
    return res


def paused(reg: dict) -> set:
    return {d for d, r in reg.items() if r and r.get("paused")}


def prove_records(data: str, states: dict, objs: dict, must: list, on_hold=()) -> tuple[dict, dict]:
    """Size and hash of each key record on both sides, and the counts. Sharpens the state in `states`: a required
    record that both sides lack is MISSING, an equal record that no fetcher could read is DAMAGED. `on_hold`: the
    stores whose source is paused."""
    rec = {}
    for k in [k for k in states if _RECORD.match(k)]:
        p, o = local_path(data, k), objs.get(k)
        if states[k] == ABSENT_BOTH and k in must:
            st, pq = k.split("/")[1], k[:-len(".dims.json")]
            states[k] = ACCEPTED if (st in MAY_LACK_DIMS and st in on_hold and k.endswith(".parquet.dims.json")
                                     and pq in objs and os.path.isfile(os.path.join(data, *pq.split("/")))) else MISSING
        elif states[k] == EQUAL and not usable(p):
            states[k] = DAMAGED
        elif states[k] == EQUAL and k in PINNED and (os.path.getsize(p), _md5(p)) != PINNED[k]:
            states[k] = NOT_PINNED
        here = os.path.isfile(p)
        rec[k] = {"state": states[k], "required": k in must, "r2_size": o["Size"] if o else None,
                  "r2_etag": K.norm_etag(o.get("ETag")) if o else None,
                  "local_size": os.path.getsize(p) if here else None, "local_md5": _md5(p) if here else None}
    n = {"required": len(must), "required_equal": sum(states[k] == EQUAL for k in must),
         "accepted_absent": sum(states[k] == ACCEPTED for k in must),
         "on_r2": sum(r["r2_size"] is not None for r in rec.values()),
         "local": sum(r["local_size"] is not None for r in rec.values()),
         "equal": sum(r["state"] == EQUAL for r in rec.values())}
    return rec, n


def ready_check(data: str, s3, gate=None, reg=None) -> tuple[bool, str]:
    """For t0_ready.py: each REQUIRED key record is on this machine, usable, and R2's own bytes. Only lists R2."""
    hide = K.Withheld(gate)
    reg = reg or K.registry_sources()
    folders = {d for d in reg if not hide.source(d)}
    must, objs = required_records(folders), {}
    if not must:
        return False, "the registry names no imf_*_direct store - nothing was checked"
    for d in sorted({k.split("/")[1] for k in must}):
        objs.update({o["Key"]: o for o in K.list_prefix(s3, f"clean_full/{d}/")[0]})
    states = {k: compare(data, k, objs.get(k)) for k in must}
    _rec, n = prove_records(data, states, objs, must, paused(reg))
    bad = [f"{k}: {v}" for k, v in states.items() if v not in (EQUAL, ACCEPTED)]
    if bad:
        return False, f"{len(bad)} of {len(must)} key records are not proven: {'; '.join(bad[:5])}"
    return True, (f"{n['equal']} key records, md5 equal to R2's ({n['on_r2']} on R2, {n['local']} local); "
                  f"{n['accepted_absent']} accepted as absent on both sides (paused source)")


def lane_ok(sv: dict) -> bool:
    return bool(sv["lane"]) and all(v == EQUAL for v in sv["lane"].values())


def load_lines(path: str | None) -> tuple[dict, list]:
    """({key: line}, keys whose line is not signed)."""
    lines, blank = {}, []
    for r in K.read_tsv(path, LINE) if path else []:
        k = r["key"]
        if k in lines or k in blank:
            raise K.Refused("a key stands in --lines two times")
        if r["decision"] and r["decision"] not in DECISIONS:
            raise K.Refused(f"a decision in --lines is none of {', '.join(DECISIONS)}")
        if r["decision"] == TAKE and k.startswith("clean_full/statcan/"):
            raise K.Refused("take-r2 for a statcan key: this computer is the writer (ruling t)")
        if r["decision"] and r["reason"] and r["signed_by"]:
            lines[k] = r
        else:
            blank.append(k)
    return lines, blank


def void(line: dict, now: dict) -> bool:
    """Is the file another one than the signed one?"""
    old = {"local_md5": line["local_md5"], "r2_etag": line["r2_etag"]}
    keys = {TAKE: ("local_md5",), MOVED: ("r2_etag",)}.get(line["decision"], ("local_md5", "r2_etag"))
    return any(old[k] != now[k] for k in keys)


def why_open(key: str, state: str, sv: dict, lines: dict) -> str | None:
    """None when the signed line answers for this difference, else why it does not."""
    ln, now = lines.get(key), sv["sides"][key]
    if ln is None:
        return "no signed line"
    d = ln["decision"]
    if void(ln, now):
        return f"VOID {d}: the file changed after the signature"
    if d == TAKE:
        return f"take-r2 is signed, but {'the copy is not done' if now['r2_etag'] else 'R2 has no such object'}"
    if key in sv["records"]:
        return f"{d} is not possible for a key record"
    if state == UNJUDGED:
        return f"{d} is not possible for an object that is not judged"
    if d == KEEP:
        return None if state in (DIFFERS, LOCAL_ONLY) else "keep-local is signed, but the file is not here"
    return None if state == R2_ONLY else f"{d} is signed, but the file is still here"


def is_level(part: str, state: str) -> bool:
    return state == EQUAL or (part == "copy" and state in (ABSENT_BOTH, ACCEPTED))


def problems(sv: dict, lines: dict) -> list:
    """(key, state, why) for each object that is not equal and has no good signed line."""
    return [(k, v, w) for part in ("copy", "others") for k, v in sv[part].items() if not is_level(part, v)
            and (w := why_open(k, v, sv, lines)) is not None]


def old_lines(sv: dict, lines: dict, hide: K.Withheld) -> list:
    """Lines for an object that is equal or gone: the list gets old. They stop nothing."""
    out = []
    for k in lines:
        part = next((p for p in ("copy", "others") if k in sv[p]), None)
        if part is None or is_level(part, sv[part][k]):
            hidden = hide.source(k.split("/")[1]) if len(k.split("/")) > 2 else k not in ROOT_FILES and hide.text(k)
            out.append("(a withheld name)" if hidden else k)
    return sorted(out)


def write_lists(out: str, mode: str, sv: dict, lines: dict) -> None:
    rows = [{"key": k, **s} for k, s in sorted(sv["sides"].items())]
    K.write_tsv(os.path.join(out, f"{mode}.table.tsv"), TABLE, rows)
    need = {k for part in ("copy", "others") for k, v in sv[part].items() if not is_level(part, v)}
    keep = {k: {c: lines[k][c] for c in ("decision", "reason", "signed_by")}
            for k in need if k in lines and not void(lines[k], sv["sides"][k])}
    K.write_tsv(os.path.join(out, f"{mode}.lines.tsv"), ("key", "decision", "reason", "signed_by", *TABLE[1:]),
                [{**r, **keep.get(r["key"], {})} for r in rows if r["key"] in need])


def holds(data: str, need=("STOP_DISPATCH", "local_heavy.DONE")) -> list:
    logs = os.path.join(os.path.dirname(os.path.abspath(data)), "logs")
    out = [f"logs/{n} is absent (the writers are not held, S1/S4)" for n in need
           if not os.path.exists(os.path.join(logs, n))]
    return out + [f"logs/{n} is present (a writer runs)" for n in ("local_heavy.lock", "statcan_writer.lock")
                  if os.path.lexists(os.path.join(logs, n))]


def store_level(footer: str | None, src: str, allow_ahead, max_age_h=MAX_AGE_H) -> str | None:
    """None when the footer JSON shows the source's parquets level, else why not."""
    p = os.path.join(footer or "", src + ".json")
    if not footer or not os.path.exists(p):
        return "no footer JSON for this source"
    try:
        rec, d = K.read_json(os.path.join(footer, src + ".receipt.json")), K.read_json(p)
        if rec["json_sha256"] != K.sha256_file(p):
            return "the footer JSON is not the one its receipt names"
        age = (dt.datetime.now(dt.timezone.utc) - K.parse_utc(rec["start_utc"])).total_seconds() / 3600
        bad = [k for k in ("behind", "r2_only", "errors") if d[k]]
        ahead = bool(d["ahead"])
        if d["source"] != src:
            return "the footer JSON is for another source"
    except Exception as e:                                                # noqa: BLE001
        return f"the footer JSON or its receipt cannot be read ({type(e).__name__})"
    if not 0 <= age <= max_age_h:
        return f"the footer JSON is {age:.1f} h old (limit {max_age_h:g} h)"
    if bad:
        return f"the store is not level: {', '.join(bad)} not empty"
    if ahead and src not in allow_ahead:
        return "the store holds AHEAD files that were kept local: R2's sidecar describes another store"
    return None


def _md5(path: str) -> str:
    h = hashlib.md5()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(K.MIB), b""):
            h.update(b)
    return h.hexdigest()


def copy_one(s3, data: str, out: str, key: str, obj: dict, take_r2, signed_md5=None) -> str:
    """'copied', or why the local file was left alone. signed_md5: the local file that the person saw ("" = none)."""
    from core.atomic import atomic_replace                               # noqa: PLC0415
    dest, ledger = local_path(data, key), os.path.join(out, "ledger.jsonl")
    before = None
    if os.path.exists(dest):
        if _SPLIT_MAP.search(key):
            return "KEPT: a split map is here and is never replaced (public ids hang on it): compare, sign keep-local"
        before = _md5(dest)
        if os.path.getmtime(dest) >= obj["LastModified"].timestamp() and key not in take_r2 and signed_md5 is None:
            return "KEPT: the local file was written at or after R2's object - a decision (--take-r2)"
    if signed_md5 is not None and (before or "") != signed_md5:
        return "KEPT: VOID, the local file is not the signed one"
    if obj["Size"] > MAX_BYTES:
        return "KEPT: the object is too large for a sidecar"
    r = s3.get_object(Bucket=K.BUCKET, Key=key)
    body, etag = r["Body"].read(), K.norm_etag(r["ETag"])
    if etag != K.norm_etag(obj["ETag"]):
        return "KEPT: the object changed on R2 after the listing"
    if not os.path.isdir(os.path.join(data, *key.split("/")[:2 if key.count("/") > 1 else 1])):
        return "KEPT: the local store folder is absent"
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    tmp = f"{dest}.b19-{os.getpid()}.tmp"
    K.append_line(ledger, {"utc": K.utcnow(), "event": "temp", "key": key, "tmp": tmp})
    try:
        with open(tmp, "wb") as f:
            f.write(body)
            f.flush()
            os.fsync(f.fileno())
        if K.file_matches_etag(tmp, etag) is not True:
            return "KEPT: the md5 of the download is not R2's ETag"
        backup = None
        if before is not None:
            backup = os.path.join(out, "backup", f"{K.utcnow().replace(':', '')}-{before[:8]}", *key.split("/"))
            os.makedirs(os.path.dirname(backup), exist_ok=True)
            with open(dest, "rb") as f, open(backup, "wb") as g:
                g.write(f.read())
                g.flush()
                os.fsync(g.fileno())
            if _md5(backup) != before:
                return "KEPT: the local file changed, or its backup is not equal to it"
        now = _md5(dest) if os.path.exists(dest) else None
        if now != before:
            return "KEPT: the local file changed while it was copied"
        K.append_line(ledger, {"utc": K.utcnow(), "event": "intent", "key": key, "etag": etag, "old_md5": before,
                               "backup": backup})
        atomic_replace(tmp, dest)
        ok = K.file_matches_etag(dest, etag) is True
        K.append_line(ledger, {"utc": K.utcnow(), "event": "outcome", "key": key, "etag": etag, "proven": ok})
        return "copied" if ok else "FAILED: the file on disk is not R2's object after the replace"
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def clear_temps(data: str, out: str) -> int:
    """Remove only the temporary files that a stopped run of this tool recorded for this store."""
    ledger, n = os.path.join(out, "ledger.jsonl"), 0
    if not os.path.exists(ledger):
        return 0
    import json                                                          # noqa: PLC0415
    base = os.path.abspath(data)
    with open(ledger, encoding="utf-8") as f:
        for ln in f:
            try:
                e = json.loads(ln)
            except ValueError:                            # the last line of a killed run
                continue
            t = e.get("tmp") if e.get("event") == "temp" else None
            if (t and re.search(r"\.b19-\d+\.tmp$", t) and os.path.abspath(t).startswith(base + os.sep)
                    and os.path.exists(t)):
                os.remove(t)
                n += 1
    return n


def show(sv: dict, lines: dict, hide: K.Withheld) -> None:
    print("STATCAN LANE (compared only):")
    for k, v in sv["lane"].items():
        print(f"  {v:32s} {k}")
    print("COPY LIST:")
    for k, v in sv["copy"].items():
        if v != ABSENT_BOTH:
            print(f"  {v:32s} {k}")
    n = sum(v == ABSENT_BOTH for v in sv["copy"].values())
    print(f"  {n} key(s) of the list are absent on both sides (named in the plan file)")
    c = sv["record_counts"]
    print(f"KEY RECORDS (.dims.json, _key_tags.json, _key_form_hold.json): on R2 {c['on_r2']}, local {c['local']}, "
          f"equal by hash {c['equal']}; required {c['required']}, of them equal {c['required_equal']}")
    print("OTHER NON-PARQUET OBJECTS (each one that is not equal needs a signed line):")
    for k, v in sv["others"].items():
        s = sv["sides"][k]
        print(f"  {v:32s} R2 {s['r2_size'] or '-':>12} local {s['local_size'] if s['local_size'] != '' else '-':>12} {k}"
              + (f"   signed: {lines[k]['decision']}" if k in lines else ""))
    print(f"names withheld (R888; not judged): {'YES' if hide.hit else 'NO'}")


def run(a, client=None, gate=None) -> int:
    from core import cutover                                             # noqa: PLC0415
    cutover.refuse_if_cut_over("sidecar_copy - it copies R2 objects into the local store, which is the live one "
                               "after T0")
    out = K.out_dir(a.out)
    data = os.path.abspath(a.data)
    hold = None
    if a.max_age_h != MAX_AGE_H:                          # the age guards a time with writers; a proven hold has none
        if not 0 < a.max_age_h <= 24 * 7 or not a.hold_receipt or not os.path.isfile(a.hold_receipt) or not (
                os.path.getsize(a.hold_receipt)):
            raise K.Refused("--max-age-h needs --hold-receipt, the file that proves the hold of the writers")
        hold = {"path": a.hold_receipt, "sha256": K.sha256_file(a.hold_receipt), "max_age_h": a.max_age_h}
    if a.apply:
        h = holds(data)
        if h:
            raise K.Refused("; ".join(h))
        print(f"temporary files of a stopped run removed: {clear_temps(data, out)}")
    lines, blank = load_lines(a.lines)
    s3 = client or K.open_client(("ListObjectsV2", "GetObject") if a.apply else ("ListObjectsV2",))
    hide = K.Withheld(gate)
    if a.no_read and (a.apply or a.verify):
        raise K.Refused("--no-read is for the dry run only: the copy and the proof judge every object")
    sv = survey(s3, data, hide, a.no_read)
    unknown = [k for k in a.take_r2 if k not in sv["copy"]]
    if unknown:
        raise K.Refused("--take-r2 names a key that is not in the copy list")
    states = {**sv["others"], **sv["copy"]}
    maps = [k for k in {*a.take_r2, *(k for k, ln in lines.items() if ln["decision"] == TAKE)}
            if _SPLIT_MAP.search(k) and states.get(k) == DIFFERS]
    if maps:
        raise K.Refused(f"take-r2 for a split map that is here and differs (public ids hang on it): {', '.join(sorted(maps))}")
    show(sv, lines, hide)
    failed = {}
    if a.apply and not lane_ok(sv):
        print("STOP (ruling t): the statcan lane files are not proven equal. Nothing was copied.")
        K.write_json(os.path.join(out, "stopped.json"), {k: sv[k] for k in ("utc", "lane")})
        return 3
    if a.apply:
        level = {}
        todo = [k for k, v in sv["copy"].items() if v in (R2_ONLY, DIFFERS)
                and lines.get(k, {"decision": TAKE})["decision"] == TAKE]
        todo += [k for k, v in sv["others"].items() if v in (R2_ONLY, DIFFERS, UNJUDGED) and k in sv["r2"]
                 and k in lines and lines[k]["decision"] == TAKE]
        for key in sorted(todo, key=lambda k: (order(k), k)):
            why = None if stores_of(key) else "KEPT: nobody knows which store this file describes"
            for src in stores_of(key):
                if src not in level:
                    level[src] = store_level(a.footer, src, a.allow_ahead, a.max_age_h)
                why = why or (level[src] and f"{src}: {level[src]}")
            if why is None:
                if holds(data):
                    raise K.Refused("a writer started during the copy: " + "; ".join(holds(data)))
                try:
                    why = copy_one(s3, data, out, key, sv["r2"][key], a.take_r2,
                                   lines[key]["local_md5"] if key in lines else None)
                except Exception as e:                                    # noqa: BLE001 - counted, the next key goes on
                    why = f"FAILED: {K.error_code(e)}"
            elif not why.startswith("KEPT"):
                why = "KEPT: " + why
            print(f"  {why:32s} {key}")
            if why != "copied":
                failed[key] = why
        print("PROOF on a fresh listing:")
        sv = survey(s3, data, hide)
    bad, old = problems(sv, lines), old_lines(sv, lines, hide)
    mode = "apply" if a.apply else "verify" if a.verify else "plan"
    res = {"utc": K.utcnow(), "mode": mode, "listing_utc": sv["utc"], "lane": sv["lane"], "copy": sv["copy"],
           "others": sv["others"], "records": sv["records"], "record_counts": sv["record_counts"],
           "not_copied": failed, "names_withheld": hide.hit, "hold": hold,
           "sides": sv["sides"], "lines": lines, "lines_not_signed": len(blank), "old_lines": old,
           "lines_sha256": K.sha256_file(a.lines) if a.lines else None,
           "differences": [list(b) for b in bad], "requests": dict(s3.counts)}
    path = os.path.join(out, f"{mode}.json")
    K.write_json(path, res)
    write_lists(out, mode, sv, lines)
    for k, v, w in bad:
        print(f"  NOT EQUAL  {v:32s} {k}   ({w})")
    for k in old:
        print(f"  OLD LINE  {k}")
    print(f"signed lines {len(lines)}, not signed {len(blank)}, old {len(old)}")
    good = not bad and lane_ok(sv) and not failed and not (hide.hit and not a.withheld_reviewed)
    print(f"{mode}: {len(bad)} difference(s), {len(failed)} not copied, lane equal: "
          f"{'YES' if lane_ok(sv) else 'NO'}; requests {s3.counts}; wrote {path}")
    return 0 if good else (3 if not lane_ok(sv) and not bad and not failed else 1)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="B19: copy the non-parquet sidecars from R2 to the local store")
    ap.add_argument("--data", default=os.path.join(K.ROOT, "data"))
    ap.add_argument("--out", required=True, help="receipts, ledger and backups: an absolute folder on F:")
    m = ap.add_mutually_exclusive_group()
    m.add_argument("--apply", action="store_true")
    m.add_argument("--verify", action="store_true")
    ap.add_argument("--footer", help="the folder of B27's fresh footer JSONs and receipts")
    ap.add_argument("--max-age-h", type=float, default=MAX_AGE_H,
                    help="accept older footer JSONs, only with --hold-receipt: in a proven hold age is no danger")
    ap.add_argument("--hold-receipt", help="the receipt that proves the hold; its sha256 goes into our receipt")
    ap.add_argument("--allow-ahead", action="append", default=[])
    ap.add_argument("--take-r2", action="append", default=[])
    ap.add_argument("--no-read", action="append", default=[], metavar="STORE",
                    help="dry run only: do not open the other objects of this store, a program writes to it now")
    ap.add_argument("--lines", help="the signed lines (see above), made from <mode>.lines.tsv of a dry run")
    ap.add_argument("--withheld-reviewed", action="store_true",
                    help="the coordinator looked at the withheld names (R888) outside this tool")
    a = ap.parse_args(argv)
    try:
        return run(a)
    except K.Refused as e:
        print(f"REFUSED: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
