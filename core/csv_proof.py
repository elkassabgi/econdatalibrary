"""The proof that one run wrote every catalogued CSV of a source again.

A `full_rederive_owed` row owes every CSV of its source and names none of them, so four things together pay it: each
catalogued id was WRITTEN (an object that exists proves nothing), none is missing, the row was booked before the run
looked at the store, and every file that the run read is the STORED file (a sample is no proof). The tools that write
CSVs check this and leave the proof file; `tools/derive_csv_bulk.py --clear-owed-only` asks for it, and compares its
start with the row that it pulled.

"Written" = the upload call returned. It compares first and does not send bytes that the store already holds.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re

ROOT = os.environ.get("ECONDL_ROOT") or os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROOF_DIR = os.path.join(ROOT, "logs")
MISSING_OK = "--missing-here-ok"


def proof_path(source: str) -> str:
    return os.path.join(PROOF_DIR, f"csv_complete_{source}.json")


def missing_path(source: str) -> str:
    return os.path.join(PROOF_DIR, f"csv_not_written_{source}.txt")


def eia_receipt_path() -> str:
    """The proof of tools/derive_eia_tables.py, which has its own form and its own --clear-only."""
    return os.path.join(PROOF_DIR, "eia_rewrite_receipt.json")


def begin() -> str:
    """The start of the run (state.now_utc). Call it BEFORE the run compares or reads the first store file: a row that
    is booked later owes changes that this run did not see."""
    from updater import state                                          # noqa: PLC0415
    now = state.now_utc()
    print(f"started {now}: this run can pay only a debt that was booked before", flush=True)
    return now


def began_at(cutoff: dt.datetime, started: str) -> str:
    """The start of a campaign that goes on (--skip-newer-than): its cutoff. One in the future skips nothing, and its
    proof would pay debts that are not booked yet."""
    if cutoff.tzinfo is None:
        cutoff = cutoff.replace(tzinfo=dt.timezone.utc)
    began = cutoff.astimezone(dt.timezone.utc).isoformat(timespec="seconds")
    if began > started:
        raise SystemExit(f"REFUSING: --skip-newer-than {began} is later than now ({started})")
    return began


def replaced_since(times, cutoff: dt.datetime) -> bool:
    """times: (path, st_mtime_ns). A campaign that goes on counts the CSVs that it wrote after the cutoff. When a file is
    younger than that, they can come from an older file than the one that is compared now."""
    if cutoff.tzinfo is None:
        cutoff = cutoff.replace(tzinfo=dt.timezone.utc)
    young = [p for p, ns in times if ns >= cutoff.timestamp() * 1e9]
    if young:
        print(f"NO PROOF WILL BE MADE, so no debt is cleared: {len(young):,} store file(s) came after the cutoff, e.g. "
              f"{os.path.basename(young[0])}. Start the campaign again without --skip-newer-than.", flush=True)
    return bool(young)


def _is_replaced(name: str, rel: str, folder: str) -> bool:
    """Is it a first single file that the readers leave out, because each file that replaced it is in `folder` here?
    econdl._resolve has the one rule (stats_nz.parquet). While one of the new files is missing here, the old one is read."""
    from core import derive_csv                                        # noqa: F401, PLC0415 - it puts econdl on the path
    from econdl import _resolve                                        # noqa: PLC0415
    if rel != _resolve._REPLACED_FILE.get(name, (None,))[0]:
        return False
    here = [f for f in os.listdir(folder) if f != rel] if os.path.isdir(folder) else []
    return rel not in _resolve.without_replaced_file(name, [rel, *here])


def _never_read(name: str, rel: str) -> bool:
    """Store files of the folder `name` that give no row to a catalogued CSV. Most are never opened (econdl._resolve, the
    derive tools). The generic resolver does open vdem's vparty.parquet when it is here, but no key of it is catalogued."""
    from tools.catalog_complete import SOURCE_FILE_EXCLUSIONS          # noqa: PLC0415
    from tools.catalog_eia_tables import SKIP                          # noqa: PLC0415
    named = {"wid": ("wid.parquet",),                                  # superseded by the files per country
             "fdic": ("institutions.parquet", "history.parquet", "failures.parquet", "summary.parquet"),
             "eia": tuple(f"{n}.parquet" for n in SKIP)}
    return (rel.endswith("__series.parquet") or rel in (*SOURCE_FILE_EXCLUSIONS.get(name, ()), *named.get(name, ()))
            or (name == "eia" and rel.startswith("_meta/")))


def _is_read(name: str, rel: str, folder: str) -> bool:
    """A loader's working file is not read: core.store_files has the one rule, which the readers use too."""
    from core.store_files import is_working_file                       # noqa: PLC0415
    return (f"/{rel}".endswith((".parquet", "/_split_map.json")) and not _never_read(name, rel)
            and not (rel.endswith(".parquet") and is_working_file(rel)) and not _is_replaced(name, rel, folder))


def _tops(data_root: str):
    root = os.path.abspath(data_root)
    return ("clean_full", root), ("clean_grouped", os.path.join(os.path.dirname(root), "clean_grouped"))


def _on_r2(s3, bucket: str, names, data_root: str):
    """(key, is it a store file that a reader opens, its path on this desktop, ETag) for each R2 object of these folders."""
    for name in sorted(names):
        for top, base in _tops(data_root):
            prefix, folder = f"{top}/{name}/", os.path.join(base, name)
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
                for o in page.get("Contents", ()):
                    rel = o["Key"][len(prefix):]
                    yield o["Key"], _is_read(name, rel, folder), os.path.join(folder, *rel.split("/")), o.get("ETag")


def _here(names, data_root: str):
    """The same store files, as they are on this desktop."""
    for name in names:
        for _top, base in _tops(data_root):
            folder = os.path.join(base, name)
            for d, _subs, files in os.walk(folder):
                for p in (os.path.join(d, f) for f in files):
                    if _is_read(name, os.path.relpath(p, folder).replace(os.sep, "/"), folder):
                        yield p


def refuse_missing(names, bucket: str, data_root: str, permitted=(), concerns=None, local: bool = False) -> list:
    """THE CHECK OF EVERY TOOL THAT WRITES THE CSVs OF A SOURCE, before its first upload. A store file that is on R2 and
    not on this desktop ends the run (exit 2): a CSV without its rows must never go out. A listing that fails ends it too,
    and so does one that shows no file for a folder that has some here.

    names: the store folders (tests/test_csv_tools_need_all_files.py finds a tool that does not call this).
    permitted: the keys that the operator named with --missing-here-ok, one by one. They are returned, and such a run
    makes no proof. concerns: for a run over a part of the source, says of a key whether that part needs the file.
    local: the registry says run_location: local and the operator said --allow-stale-mirror. The local files are the store
    then, so a folder that was never put on R2 does not end the run. A file that is only on R2 still does.
    After T0 the local files are the store, R2 is not asked, and nothing can be missing here."""
    from core import cutover, r2_util                                  # noqa: PLC0415
    if cutover.is_cut_over():
        return []
    count, gone = dict.fromkeys(names, 0), []
    try:
        for key, read, here, _etag in _on_r2(r2_util.client(), bucket, count, data_root):
            count[key.split("/")[1]] += read
            if read and not os.path.exists(here) and (concerns is None or concerns(key)):
                gone.append(key)
    except Exception as e:                                             # noqa: BLE001
        print(f"REFUSING: the store files on R2 could not be listed ({type(e).__name__}: {str(e)[:100]}), so nobody can say "
              f"that this desktop holds them all", flush=True)
        raise SystemExit(2) from e
    for name, n in sorted(count.items()):
        print(f"R2 lists {n:,} store file(s) for {name}", flush=True)
    empty = [n for n, c in sorted(count.items()) if not c and concerns is None and any(_here([n], data_root))]
    if empty and local:
        print(f"R2 lists no store file for {', '.join(empty)}: run_location: local, so the files here are the store", flush=True)
    elif empty:
        print(f"REFUSING: R2 lists no store file for {', '.join(empty)}, but this desktop holds some. So the listing does not "
              f"show what is missing here", flush=True)
        raise SystemExit(2)
    named = [k for k in gone if k in permitted]
    for k in named:
        print(f"PERMITTED by {MISSING_OK} {k}: it is on R2 and not here. The CSVs can lack its rows, and this run makes no "
              f"proof.", flush=True)
    rest = [k for k in gone if k not in permitted]
    if rest:
        print(f"REFUSING: {len(rest):,} store file(s) are on R2 and not on this desktop. If one is a current store file, a "
              f"CSV would lack its rows: copy only a current store file. A file that was retired must not come back here: "
              f"its old rows would go into the CSVs. Name such a file with {MISSING_OK} <key>, where the tool has that "
              f"option. To remove it from R2 is a delete, and the owner decides that:", flush=True)
        for k in rest[:50]:
            print(f"    {k}", flush=True)
        raise SystemExit(2)
    return named


def stems(want):
    """concerns= for a tool whose --only names store files: is the key one of them (its live half too), or the split map,
    which gives the ids of the parts?"""
    return lambda key: os.path.splitext(key.rsplit("/", 1)[1])[0] in want or key.endswith("/_split_map.json")


# Resolvers of their own that open a whole folder, or each file of it with this start (econdl._resolve).
READS_FOLDER = {"bea": "", "ecb": "", "usda": "", "defillama": "tvl_protocol_shard"}
# Resolvers that take another file, or another meaning of the id, when the file that it names is not here.
_FALLS_BACK = ("census", "eia", "fhfa", "sec_edgar", "worldbank")


def read_by(sid: str, keys, gone: str) -> bool:
    """concerns= for a list of ids: would the CSV of `sid`, which reads the files `keys` here, also need `gone`?

    Any other resolver opens one file by its name, and an id whose file is not here does not resolve: it is not written."""
    from core import derive_csv                                        # noqa: F401, PLC0415 - it puts econdl on the path
    from econdl import _resolve                                        # noqa: PLC0415
    folder, _, fn = gone.rpartition("/")
    live = folder.endswith(f"/{_resolve.LIVE_DIR}")
    if live and f"{folder.rpartition('/')[0]}/{fn}" in keys:
        return True
    src = sid.split(":", 1)[0]
    if gone.split("/")[1] != src:
        return False
    if fn == "_split_map.json":
        return "#" in sid
    if src == "fed_board" and sid.count(":") == 1:          # no flow in the id: a file that has the key too makes it ambiguous
        return not live
    if src in READS_FOLDER or src not in _resolve._RESOLVERS:
        return fn.startswith(READS_FOLDER.get(src, ""))
    if src in _FALLS_BACK and not live:
        named = rf"(?<![A-Za-z0-9]){re.escape(os.path.splitext(fn)[0])}(?![A-Za-z0-9])"
        return any(re.search(named, x) for x in (sid, sid.replace("/", "_").replace(":", "_")))
    return False


def refuse_missing_for(sid: str, bucket: str, permitted=()) -> list:
    """refuse_missing() for a tool that writes the CSV of ONE id: only a file that this id reads ends the run. An id that
    does not resolve here raises, as the derive itself does."""
    from core import cutover, derive_csv                               # noqa: PLC0415
    if cutover.is_cut_over():
        return []
    from econdl import _resolve                                        # noqa: PLC0415
    root = os.path.abspath(_resolve.default_data_root())
    keys = {derive_csv._store_key_for(f, root) for f in derive_csv._read_set(sid, _resolve.resolve(sid), root)}
    return refuse_missing([sid.split(":", 1)[0]], bucket, root, permitted, lambda key: read_by(sid, keys, key))


def stock(names, bucket: str, data_root: str, local: bool = False) -> tuple:
    """The store files of these folders at the start of a run, for arrived(): R2's keys and ETags, or the local files
    where they are the store. The last part is None when they could not be listed."""
    from core import cutover, r2_util                                  # noqa: PLC0415
    local, files = local or cutover.is_cut_over(), None
    try:
        files = dict.fromkeys(_here(names, data_root)) if local else {
            k: etag for k, read, _p, etag in _on_r2(r2_util.client(), bucket, names, data_root) if read}
    except Exception as e:                                             # noqa: BLE001 - arrived() then says no
        print(f"the store files could not be listed ({type(e).__name__}: {str(e)[:100]})", flush=True)
    return sorted(names), data_root, local, files


def arrived(before: tuple, bucket: str, known=()) -> list:
    """The store files that are new, or replaced, since stock(), without the `known` ones that moved() looks at. The run did
    not read them, so it makes no proof."""
    names, data_root, local, old = before
    now = None if old is None else stock(names, bucket, data_root, local)[3]
    if now is None:
        out = [f"the store files of {', '.join(names)}, which could not be listed"]
    else:
        out = sorted(k for k, etag in now.items() if k not in known and (k not in old or old[k] != etag))
    if out:
        print(f"NOT COMPLETE: {len(out):,} store file(s) are new or not known since the start of this run, so it makes no "
              f"proof: {', '.join(out[:20])}", flush=True)
    return out


class Checked(dict):
    """{path: its version}, and the stock() of the folders before the comparison."""
    stock: "tuple | None" = None


def add_missing_ok(ap) -> None:
    ap.add_argument(MISSING_OK, action="append", default=[], metavar="R2_KEY",
                    help="permit ONE store file that is on R2 and not here, by its full key (repeat it for another one). "
                         "Without it the run is refused; with it the run makes no proof")


def unseen(paths, bucket: str, data_root: str, sources=()) -> list:
    """[why] for each store file on R2 that this desktop does not hold as it is there. `paths` were compared already.

    A comparison that starts from the local files cannot see one that is missing here: a live half (econdl._resolve.
    with_live_half) that is only on R2 leaves its rows out of the CSV, and every local file is still equal. So the folders
    of `paths` and of `sources` are listed on R2. After T0 the local files are the store, and nothing is listed."""
    from core import cutover, derive_csv, r2_util                      # noqa: PLC0415
    if cutover.is_cut_over():
        return []
    bad = []
    try:
        s3 = r2_util.client()
        have = {derive_csv._store_key_for(p, data_root) for p in paths} - {None}
        listed = set()
        for key, read, here, _etag in _on_r2(s3, bucket, {k.split("/")[1] for k in have} | set(sources), data_root):
            listed.add(key)
            if key in have or not read:
                continue
            if not os.path.exists(here):
                bad.append(f"only on R2: {key}")
            elif (c := derive_csv._compare_one(s3, bucket, here, data_root))["verdict"] != "equal":
                bad.append(f"not read, and {c['verdict']}: {key}")
        bad += [f"compared, but not in the R2 listing: {k}" for k in sorted(have - listed)]
    except Exception as e:                                             # noqa: BLE001 - not listed is not proved
        bad.append(f"the R2 files could not be listed ({type(e).__name__}: {str(e)[:100]})")
    return bad


def say_unseen(bad: list) -> bool:
    if bad:
        print(f"NO PROOF WILL BE MADE, so no debt is cleared: this desktop does not hold {len(bad):,} store file(s) as R2 "
              f"does. A CSV can lack their rows:", flush=True)
        for b in bad[:20]:
            print(f"    {b}", flush=True)
    return bool(bad)


def checked(paths, bucket: str, data_root: str, local: bool = False) -> "dict | None":
    """{path: its version} when EVERY file is the stored one, else None: the run can write, but it leaves no proof.

    Each file is read once and compared with R2's object of the same key (core.derive_csv._compare_one). After T0, and
    with `local` (the registry says run_location: local, and the operator said --allow-stale-mirror), the local file IS
    the store: its size and time are its version."""
    from core import cutover, derive_csv, r2_util                      # noqa: PLC0415
    paths, got, bad = list(paths), Checked(), []
    try:
        local = local or cutover.is_cut_over()
        keys = {derive_csv._store_key_for(p, data_root) for p in paths} - {None}
        got.stock = stock({k.split("/")[1] for k in keys}, bucket, data_root, local)
        s3 = None if local else r2_util.client()
        for p in paths:
            if local:
                got[p] = (os.stat(p).st_size, os.stat(p).st_mtime_ns, None, None)
                continue
            c = derive_csv._compare_one(s3, bucket, p, data_root)
            if c["verdict"] == "equal":
                key, size, mtime, etag, _md5 = c["rec"]
                got[p] = (size, mtime, key, etag)
            else:
                bad.append(f"{c['verdict']}: {c['local']}; R2 {c['r2']}")
    except Exception as e:                                             # noqa: BLE001 - said below, and no proof is made
        bad.append(f"not compared ({type(e).__name__}: {str(e)[:100]})")
    if paths and not bad:
        if not local and say_unseen(unseen(paths, bucket, data_root)):
            return None
        print(f"store files: all {len(got):,} are the stored ones", flush=True)
        return got
    print(f"NO PROOF WILL BE MADE, so no debt is cleared: {len(paths) - len(got):,} of {len(paths):,} store files are "
          f"not shown to be the stored ones", flush=True)
    for b in bad[:20]:
        print(f"    {b}", flush=True)
    return None


def moved(got: "dict | None", bucket: str) -> list:
    """The files of checked() that a pass replaced during the run, here or on R2, and the store files that are new."""
    from core import r2_util                                           # noqa: PLC0415
    s3, out = None, []
    for p, (size, mtime, key, etag) in (got or {}).items():
        try:
            same = (os.stat(p).st_size, os.stat(p).st_mtime_ns) == (size, mtime)
            if same and key:
                s3 = s3 or r2_util.client()
                same = str(s3.head_object(Bucket=bucket, Key=key).get("ETag") or "").strip('"') == etag
        except Exception:                                              # noqa: BLE001 - not shown to be the same
            same = False
        if not same:
            out.append(p)
    if out:
        print(f"NOT COMPLETE: {', '.join(os.path.basename(p) for p in out[:20])} changed during the run. The CSVs that "
              f"were written from the older file can be OLDER THAN THE STORE: write them again.", flush=True)
    if getattr(got, "stock", None):
        out += arrived(got.stock, bucket, {key for _size, _mtime, key, _etag in got.values()})
    return out


def forget(source: str) -> None:
    """Call it just before the first upload. From here on the proof of an earlier run does not speak for the CSVs, and a
    run that is killed never reaches finish()."""
    for p in [proof_path(source)] + ([eia_receipt_path()] if source == "eia" else []):
        if os.path.exists(p):
            os.remove(p)


def finish(source: str, tool: str, started: str, owed, written, skipped=(), whole: bool = False, no_number=()) -> int:
    """Compare the ids that were owed with the ids that were written. 1: some are missing, and a file names them.

    skipped: ids that the operator told the run to leave alone (--skip-existing). They are not missing, but nothing is
    proved about them. whole: `owed` holds every catalogued id of the source, and each file that the run read
    is the stored one. Only a whole run without a missing or skipped id leaves the proof file. Any other run removes an
    earlier one: it wrote CSVs that the earlier run does not speak for.

    no_number: ids whose stored rows all have a mark in place of a number (econdl._resolve.NoNumbers). There is no CSV to
    write, so they are not missing. The proof names them, and the clear of the debt has the next pass look at them: only
    a pass can mark the catalogue row, and until then the API can serve an older CSV. A run that wrote nothing at all
    proves nothing."""
    from updater import state                                          # noqa: PLC0415
    owed, written = set(owed), set(written)
    left = owed - written
    none = left & set(no_number)
    missing = sorted(left - none - set(skipped))
    print(f"count {source}: owed {len(owed):,}, written {len(owed) - len(left):,}, left alone as told "
          f"{len(left) - len(none) - len(missing):,}, not written {len(missing):,}"
          + (f", without a published number {len(none):,} (e.g. {sorted(none)[:3]})" if none else ""), flush=True)
    os.makedirs(PROOF_DIR, exist_ok=True)
    proved = bool(whole and owed & written and left == none)
    if not proved:
        forget(source)
    if missing or not owed:
        with open(missing_path(source), "w", encoding="utf-8") as f:
            f.writelines(i + "\n" for i in missing)
        print(f"NOT COMPLETE: {source} keeps its debt. The ids are in {missing_path(source)}, e.g. {missing[:3]}",
              flush=True)
        return 1
    if whole and none and not owed & written:
        print(f"NO PROOF: no CSV of {source} was written, and no series has a number. A fault of the reader looks the same: "
              f"{source} keeps its debt", flush=True)
    if proved:
        tmp = f"{proof_path(source)}.{os.getpid()}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"source": source, "tool": tool, "started": started, "finished": state.now_utc(),
                       "owed": len(owed), "written": len(owed) - len(none),
                       **({"no_number": sorted(none)} if none else {})}, f)
        os.replace(tmp, proof_path(source))
        if os.path.exists(missing_path(source)):
            os.remove(missing_path(source))                            # of an earlier run; a list does not remove it
        print(f"every catalogued CSV of {source} that has a number is written from the stored files: {proof_path(source)}",
              flush=True)
    return 0


def started_of(source: str, path: "str | None" = None) -> "str | None":
    """The start of the run that the proof file shows, or None when it does not show a complete run of this source."""
    try:
        with open(path or proof_path(source), encoding="utf-8") as f:
            p = json.load(f)
        if (p["source"] == source and p["written"] > 0 and p["written"] + len(p.get("no_number") or ()) == p["owed"]
                and p["started"]):
            return str(p["started"])
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return None


def no_number_of(source: str, path: "str | None" = None) -> list:
    """The ids that the proof file names as without a published number. Ask started_of() first."""
    try:
        with open(path or proof_path(source), encoding="utf-8") as f:
            return list(json.load(f).get("no_number") or ())
    except FileNotFoundError:
        return []
