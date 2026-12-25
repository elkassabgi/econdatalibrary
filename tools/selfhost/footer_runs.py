"""B27 (T0 plan): the source list, and one guarded footer_diff run for each store, measured.

  sources  the list: `source_id` of the series table in a COPY of the catalogue (read-only, immutable; a path below
           the econ checkout is refused), compared with updater/registry.yaml. A source in one list and not in the
           other is named in the result. footer_diff takes a store FOLDER, so the list is by folder (out_dir). Each
           store also gets its place in or out of the content set ((b3) of the plan): in = the registry has it and
           no entry of it is `run_location: local`. A store with no registry entry gets no reason here: B25 fails
           until a person writes one.
  run      the econ checkout's OWN tools/footer_diff.py, by its path, one process for each store, never --all
           (--all opens the live catalogue). Never while logs/local_heavy.lock or the QUIET_PYTHON file exists, and
           never in the 30 minutes before --next-pass-utc; a run is stopped when the lock appears. Each store gets
           <store>.json, <store>.versions.json (the version of each file that was compared, see evidence.py),
           <store>.log and <store>.receipt.json: start and end UTC, seconds, peak RSS, exit code, requests, bytes
           received, sha256 of the two JSONs and of the comparing code, and its state:
             done       exit 0 or 1, with a whole JSON (read the lists, never the exit code)
             unchecked  exit 2 because there is no local store
             failed     anything else
           A guard refusal stops ALL the runs (ruling j'). --budget-s stops after a part; the same command
           continues. A store is not run again only when its good receipt began at or after --not-before (the start
           of this set of runs; in the hold: the last hold) and its code is the code of now. A younger result from
           before the hold is never taken again.
           --content makes the content runs of the content set, into another folder.
           --files LIST compares only the files of a list (columns store = root/store, name, need = footer | content),
           in ANY store and either root, as `ahead_list.py todo` writes it: K4, K5, and the difference to a baseline.
           footer_diff itself sees only the first root of a store that is in both. The functions are footer_diff's
           own. The result is <root>__<store>.json, in the same form.

THE GUARD of the child process (an audit hook, installed before any econ import) refuses: every write outside --out
and --spill; every open or listing below the checkout's data/ except clean_full and clean_grouped; every sqlite3
connect; every child process; each `.env` open except core/r2_util.load_env's own read of the checkout's file; each
DNS name that is not an R2 S3 endpoint; and, on the S3 client, each operation that is not list, head or get.
LIMIT: it sees Python events only. pyarrow's and DuckDB's own C++ file work sends none; for that the guarantee is
footer_diff's code. The child first proves that the guard refuses; if not, nothing is compared.

    python tools/selfhost/footer_runs.py sources --catalogue F:/.../catalog_copy.db --scan F:/.../b20 --out F:/.../s.json
    python tools/selfhost/footer_runs.py run --sources F:/.../sources.json --econ-repo E:/research/econfindatalibrary \\
        --out F:/work/econ_finish/t0/footer --spill F:/work/econ_finish/t0/spill --next-pass-utc 2026-12-24T19:00Z \\
        --not-before 2026-12-24T12:00Z [--content | --files F:/.../todo.tsv]
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import evidence as E  # noqa: E402 - it imports the standard library only: the child loads it before the hook

QUIET = "F:/work/econ_finish/QUIET_PYTHON"
JSON_KEYS = ("source", "root", "same", "behind", "ahead", "r2_only", "local_only", "errors")
NO_STORE_TEXT = "NO LOCAL PARQUETS"
BUCKET = "econ-data"                                                     # levelkit.BUCKET, pinned equal by a test
_W = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC


# ---- the guarded child (standard library only until the hook is in) ---------------------------------------------

class Guard:
    def __init__(self, repo: str, write_roots):
        self.repo = self.norm(repo)
        self.data = os.path.join(self.repo, "data")
        self.stores = tuple(os.path.join(self.data, r) for r in ("clean_full", "clean_grouped"))
        self.write_roots = tuple(self.norm(p) for p in write_roots)
        self.env_reader = os.path.join(self.repo, "core", "r2_util.py")
        self.refused, self.dns, self.ops, self.bytes = [], set(), {}, 0

    @staticmethod
    def norm(p):
        if p is None or isinstance(p, int):
            return None
        s = os.fsdecode(p)
        if s.startswith(("\\\\?\\", "//?/")):
            s = s[4:]
        return os.path.normcase(os.path.abspath(s))

    @staticmethod
    def below(p, root) -> bool:
        return p == root or p.startswith(root + os.sep)

    def no(self, what):
        self.refused.append(what)
        raise PermissionError("FOOTER GUARD refused " + what)

    def read(self, n, what):
        if n and self.below(n, self.data) and n != self.data and not any(self.below(n, s) for s in self.stores):
            self.no(f"{what} below data/ outside the two store roots")

    def write(self, n, what):
        if n and os.path.basename(n) not in ("nul", "null") and not any(self.below(n, r) for r in self.write_roots):
            self.no(f"{what} outside the output folders: {os.path.splitdrive(n)[0]} {os.path.basename(n)}")

    def hook(self, event, args):
        if event == "open":
            n, mode = self.norm(args[0]), args[1] if len(args) > 1 else None
            flags = args[2] if len(args) > 2 else 0
            if n is None:
                return
            if (isinstance(mode, str) and set(mode) & set("wax+")) or (isinstance(flags, int) and flags & _W):
                self.write(n, "write")
            base = os.path.basename(n)
            if base == ".env" or base == ".dev.vars" or base.startswith(".env."):
                f = sys._getframe(1)
                if not (n == os.path.join(self.repo, ".env") and f.f_code.co_name == "load_env"
                        and self.norm(f.f_code.co_filename) == self.env_reader):
                    self.no("open of a key file")
            self.read(n, "open")
        elif event in ("os.listdir", "os.scandir", "glob.glob", "glob.glob/2"):
            if args and isinstance(args[0], (str, bytes, os.PathLike)):
                self.read(self.norm(args[0]), event)
        elif event in ("os.mkdir", "os.remove", "os.rename", "os.rmdir", "os.chmod", "os.utime", "os.truncate",
                       "os.link", "os.symlink", "shutil.copyfile", "shutil.copytree", "shutil.move", "shutil.rmtree"):
            for x in args:
                if isinstance(x, (str, bytes, os.PathLike)) and x:
                    self.write(self.norm(x), event)
        elif event.startswith("sqlite3.connect"):
            if event == "sqlite3.connect":
                self.no("sqlite3.connect")
        elif event in ("subprocess.Popen", "os.system", "os.startfile", "os.startfile/2", "os.exec", "os.spawn",
                       "_winapi.CreateProcess"):
            self.no(event)
        elif event == "socket.getaddrinfo":
            host = str(args[0] or "").lower().rstrip(".")
            if not host.endswith(".r2.cloudflarestorage.com"):
                self.no("a DNS name that is not an R2 S3 endpoint")
            self.dns.add("an R2 S3 endpoint")

    def self_test(self):
        """Each planted fault must be refused. All refusals come before the operating system call."""
        import socket                                                    # noqa: PLC0415
        import sqlite3                                                   # noqa: PLC0415
        plants = {
            "data": lambda: open(os.path.join(self.data, "__probe__"), "rb"),
            "list": lambda: os.listdir(os.path.join(self.data, "_aqueduct")),
            "write": lambda: open(os.path.join(self.repo, "logs", "__probe__"), "w"),
            "store write": lambda: open(os.path.join(self.stores[0], "__probe__"), "w"),
            "key file": lambda: open(os.path.join(self.repo, ".env")),
            "sqlite": lambda: sqlite3.connect(os.path.join(self.repo, "__probe__")),
            "process": lambda: subprocess.Popen(["__probe__"]),
            "dns": lambda: socket.getaddrinfo("api.cloudflare.com", 443)}
        for name, act in plants.items():
            try:
                act()
            except PermissionError as e:
                if "FOOTER GUARD" in str(e):
                    continue
            except OSError:
                pass
            raise SystemExit(f"FOOTER GUARD self-test failed: {name} was not refused")
        self.refused.clear()

    def wrap_client(self, util):
        real = util._boto3_client

        def client(*a, **k):
            c = real(*a, **k)

            def before(model=None, **_kw):
                if model.name not in ("ListObjectsV2", "HeadObject", "GetObject"):
                    self.no("an S3 operation that is not a read")
                self.ops[model.name] = self.ops.get(model.name, 0) + 1

            def after(parsed=None, model=None, **_kw):
                if model.name == "GetObject" and parsed:
                    self.bytes += int(parsed.get("ContentLength") or 0)
            c.meta.events.register_first("before-call.s3", before, unique_id="footer-guard-ro")
            c.meta.events.register("after-call.s3", after, unique_id="footer-guard-count")
            return c
        util._boto3_client = client


def peak_rss() -> int:
    if os.name == "nt":
        import psutil                                                    # noqa: PLC0415
        return int(psutil.Process().memory_info().peak_wset)
    import resource                                                      # noqa: PLC0415
    return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) * 1024


def compare_named(m, s3, data: str, root: str, store: str, need: dict, seen: dict, workers: int = 24) -> dict:
    """footer_diff's comparison for the files of `need` {name: footer | content}. `seen`: the listing before it.
    The functions that read, judge and fingerprint are footer_diff's own (`m`); no file is left out silently."""
    d, prefix = os.path.join(data, root, store), f"{root}/{store}/"
    res = {"source": store, "root": root, "same": 0, "behind": [], "ahead": [], "revised": [], "r2_only": [],
           "local_only": [], "errors": []}
    both = []
    for n in sorted(need):
        here, there = n in seen["local"], n in seen["r2"]
        if here and there:
            both.append(n)
        elif here or there:
            res["local_only" if here else "r2_only"].append(n)
        else:
            res["errors"].append((n, "the file is on neither side"))

    def one_file(n):
        try:
            rr = m._meta(m._S3File(s3, m.BUCKET, prefix + n + ".parquet", seen["r2"][n][0]))
        except Exception as e:                                            # noqa: BLE001
            return n, None, f"R2 {type(e).__name__}"
        try:
            return n, (m._meta(os.path.join(d, *(n + ".parquet").split("/"))), rr), None
        except Exception as e:                                            # noqa: BLE001
            return n, None, f"local {type(e).__name__}"
    same = []
    with cf.ThreadPoolExecutor(max_workers=workers) as ex:
        for n, pair, err in ex.map(one_file, both):
            if err:
                res["errors"].append((n, err))
                continue
            row, verdict = (n, pair[0][0], pair[1][0]), m.classify(*pair)
            if verdict in ("behind", "ahead"):
                res[verdict].append(row)
            else:
                same.append(row)
    deep = [x for x in same if need[x[0]] == "content"]
    info = {n: (dt.datetime.fromtimestamp(seen["r2"][n][2], dt.timezone.utc), seen["r2"][n][1]) for n, _l, _r in deep}
    revised, errs = m._content_check(s3, d, prefix, deep, workers, info) if deep else ([], [])
    res["revised"], res["same"] = sorted(revised), len(same) - len(revised) - len(errs)
    res["errors"] += errs
    return res


def run_named(script: str, client, data: str, root: str, store: str, need: dict, seen: dict, js: str) -> int:
    import importlib.util                                                # noqa: PLC0415
    import json                                                          # noqa: PLC0415
    spec = importlib.util.spec_from_file_location("footer_diff_named", script)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    res = compare_named(m, client, data, root, store, need, seen)
    with open(js, "w", encoding="utf-8") as f:
        json.dump(res, f, indent=1)
    print({k: len(v) if isinstance(v, list) else v for k, v in res.items()})
    return 0 if not any(res[k] for k in E.LISTS) else 1


def child(argv) -> int:
    repo, store, js, spill, content = argv[0], argv[1], argv[2], argv[3], argv[4] == "content"
    asked = E.read_json(argv[5]) if len(argv) > 5 else None              # {"root":, "need": {name: footer | content}}
    g = Guard(repo, (os.path.dirname(js), spill))
    sys.addaudithook(g.hook)
    g.self_test()
    sys.path[:0] = [repo]
    import json                                                          # noqa: PLC0415
    import runpy                                                         # noqa: PLC0415
    from core import r2_util                                             # noqa: PLC0415
    if Guard.norm(r2_util.__file__) != g.env_reader:
        raise SystemExit("core.r2_util is not the econ checkout's")
    g.wrap_client(r2_util)
    script = os.path.join(repo, "tools", "footer_diff.py")
    sys.argv = [script, "--source", store, "--json", js] + (["--content"] if content else [])
    code, began, client = 99, time.time(), r2_util.client()              # it refuses after T0: S5 is before the flag
    roots = [asked["root"]] if asked else list(E.ROOTS)

    def look(which):
        return {r: E.listing(client, BUCKET, g.data, r, store) for r in which}
    before = look(roots)
    try:
        if asked:
            code = run_named(script, client, g.data, asked["root"], store, asked["need"], before[asked["root"]], js)
        else:
            runpy.run_path(script, run_name="__main__")
            code = 98                                    # footer_diff always ends with sys.exit
    except SystemExit as e:
        code = e.code if isinstance(e.code, int) else 97
    finally:
        if code in (0, 1) and os.path.exists(js):
            root = E.read_json(js)["root"]
            kept, moved = E.steady(before[root], look([root])[root], began)
            with open(js[:-5] + ".versions.json", "w", encoding="utf-8") as f:
                json.dump({"root": root, "versions": kept, "moved": moved}, f)
        loaded = {Guard.norm(getattr(x, "__file__", None)) for x in list(sys.modules.values())}
        with open(js + ".child", "w", encoding="utf-8") as f:
            json.dump({"exit": code, "peak_rss": peak_rss(), "refused": g.refused, "dns": sorted(g.dns),
                       "requests": g.ops, "bytes_received": g.bytes,
                       "loaded": sorted(os.path.relpath(p, g.repo).replace(os.sep, "/") for p in loaded
                                        if p and p.endswith(".py") and g.below(p, g.repo))}, f)
    return 0


# ---- the source list -------------------------------------------------------------------------------------------

def catalogue_sources(path: str) -> list:
    import sqlite3                                                       # noqa: PLC0415
    p = os.path.abspath(path)
    con = sqlite3.connect("file:" + p.replace(os.sep, "/") + "?mode=ro&immutable=1", uri=True)
    try:
        lead = [con.execute(f'PRAGMA index_info("{r[1]}")').fetchone()[2]
                for r in con.execute('PRAGMA index_list("series")').fetchall()]
        if "source_id" not in lead:
            return sorted(r[0] for r in con.execute("select distinct source_id from series"))
        out, cur = [], con.execute("select min(source_id) from series").fetchone()[0]   # one seek for each source
        while cur is not None:
            out.append(cur)
            cur = con.execute("select min(source_id) from series where source_id > ?", (cur,)).fetchone()[0]
        return out
    finally:
        con.close()


def make_sources(cat: list, reg: dict, hide, scanned=()) -> dict:
    """cat: source ids of the catalogue copy. reg: levelkit.registry_sources(). scanned: the store folders that a
    scan found on R2 or here; one that neither list knows is added, so that its files are judged too (K4)."""
    folder = {}
    for d, r in reg.items():
        for s in r["sources"]:
            folder.setdefault(s, d)                                      # out_dir comes before second_dirs
    cat = [s for s in cat if s is not None]
    stores = {}
    for d, r in reg.items():
        if hide.source(d) or any(hide.source(s) for s in r["sources"]):
            continue
        local = r["local"]
        stores[d] = {"store": d, "registry": sorted(r["sources"]), "catalogue": [], "content_set": not local,
                     "reason": "run_location: local (local is the writer, AR-464 C1)" if local else ""}
    for s in cat:
        d = folder.get(s, s)
        if hide.source(s) or hide.source(d):
            continue
        stores.setdefault(d, {"store": d, "registry": [], "catalogue": [], "content_set": False, "reason": ""})
        stores[d]["catalogue"].append(s)
    extra = sorted(d for d in set(scanned) - set(stores) if not hide.source(d))
    for d in extra:
        stores[d] = {"store": d, "registry": [], "catalogue": [], "content_set": False, "reason": ""}
    shown = [stores[k] for k in sorted(stores)]
    return {"stores": shown, "only_in_the_scan": extra,
            "only_in_catalogue": sorted(s for r in shown for s in r["catalogue"] if s not in folder),
            "only_in_registry": sorted(s for r in shown for s in r["registry"] if s not in set(cat)),
            "names_withheld": hide.hit}


def sources(a) -> int:
    import levelkit as K                                                 # noqa: PLC0415
    K.out_dir(os.path.dirname(a.out))
    p = os.path.normcase(os.path.realpath(a.catalogue))
    if os.path.splitdrive(p)[0] == "e:" or not os.path.isfile(p):
        raise K.Refused("--catalogue must be a copy, not a file on the live drive (R1940)")
    cat = catalogue_sources(a.catalogue)
    if not cat:
        raise K.Refused("the catalogue copy holds no source")
    s = K.read_json(os.path.join(a.scan, "summary.json"))
    if s["stores_not_listed"] or s["store_errors"]:
        raise K.Refused("the scan did not list every store")
    scanned = {r["store"].split("/")[1] for r in K.read_tsv(os.path.join(a.scan, "stores.tsv"), ("store",))}
    res = make_sources(cat, K.registry_sources(), K.Withheld(), scanned)
    st = os.stat(a.catalogue)
    res.update(utc=K.utcnow(), catalogue={"path": a.catalogue, "size": st.st_size, "mtime": st.st_mtime},
               registry_sha256=K.sha256_file(os.path.join(K.ROOT, "updater", "registry.yaml")))
    K.write_json(a.out, res)
    c = sum(s["content_set"] for s in res["stores"])
    print(f"{len(res['stores'])} store folder(s): {c} in the content set, {len(res['stores']) - c} outside")
    print(f"only in the catalogue copy ({len(res['only_in_catalogue'])}): {', '.join(res['only_in_catalogue'])}")
    print(f"only in the registry ({len(res['only_in_registry'])}): {', '.join(res['only_in_registry'])}")
    print(f"only in the scan ({len(res['only_in_the_scan'])}): {', '.join(res['only_in_the_scan'])}")
    print(f"names withheld (R888): {'YES' if res['names_withheld'] else 'NO'}\nwrote {a.out}")
    return 0


# ---- the runs --------------------------------------------------------------------------------------------------

def window(repo: str, next_pass, quiet: str = QUIET) -> str | None:
    """None when a run may start or go on."""
    if os.path.lexists(os.path.join(repo, "logs", "local_heavy.lock")):
        return "logs/local_heavy.lock exists"
    if os.path.lexists(quiet):
        return "QUIET_PYTHON exists"
    if dt.datetime.now(dt.timezone.utc) > next_pass - dt.timedelta(minutes=30):
        return "the next pass starts in less than 30 minutes"
    return None


def one(a, key: str, job: dict, stores: list, out: str, spill: str, may_go) -> dict:
    """One child process. Returns the receipt; state 'stopped' is never written as a result.
    job: {"store":, "asked": None or {"root":, "need":}}."""
    import levelkit as K                                                 # noqa: PLC0415
    store, asked = job["store"], job["asked"]
    work = os.path.join(out, "_work")
    os.makedirs(work, exist_ok=True)
    js, lst = os.path.join(work, key + ".json"), os.path.join(work, key + ".asked")
    for p in (js, js + ".child", js[:-5] + ".versions.json", lst):
        if os.path.exists(p):
            os.remove(p)
    if asked:
        K.write_json(lst, asked)
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("PYTHON")}
    env.update(PYTHONDONTWRITEBYTECODE="1", ECONDL_DUCKDB_TMP=spill, TMP=spill, TEMP=spill, TMPDIR=spill)
    log = os.path.join(out, key + ".log")
    code = E.code_now(a.econ_repo, stores)
    rec = {"store": store, "content": bool(a.content), "asked": asked and asked["need"], "start_utc": K.utcnow(),
           "state": "failed", "refused": []}
    t0 = time.monotonic()
    with open(log, "wb") as lf:
        # -E -P, not -I: -I also drops the user's site-packages, and boto3 and pyarrow are installed there
        p = subprocess.Popen([sys.executable, "-E", "-P", "-B", "-X", "utf8", os.path.abspath(__file__), "_child",
                              a.econ_repo, store, js, spill, "content" if a.content else "footer", *([lst] if asked else [])], stdout=lf,
                             stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, env=env, cwd=spill,
                             creationflags=getattr(subprocess, "BELOW_NORMAL_PRIORITY_CLASS", 0))
        while p.poll() is None:
            why = may_go()
            if why or time.monotonic() - t0 > a.timeout_s:
                p.kill()                                 # our own child; it only reads
                p.wait()
                rec.update(state="stopped" if why else "failed", why=why or "the time limit of one store ended")
                break
            time.sleep(0.2)
    rec.update(end_utc=K.utcnow(), seconds=round(time.monotonic() - t0, 1))
    if rec["state"] == "stopped" or "why" in rec:
        return rec
    if not os.path.exists(js + ".child"):
        rec["why"] = f"the child ended with code {p.returncode} and no result"
        return rec
    rec.update(K.read_json(js + ".child"))
    with open(log, encoding="utf-8", errors="replace") as f:
        no_store = NO_STORE_TEXT in f.read()
    if rec["refused"]:
        rec.update(state="refused", why="the guard refused something")
    elif rec["exit"] == 2 and no_store and not os.path.exists(js):
        rec["state"] = "unchecked"
    elif rec["exit"] in (0, 1) and os.path.exists(js):
        d = K.read_json(js)
        lack = [k for k in JSON_KEYS + (("revised",) if a.content or asked else ()) if k not in d]
        vs = js[:-5] + ".versions.json"
        rec["code"] = E.code_now(a.econ_repo, stores, rec.pop("loaded"))
        if lack or d["source"] != store:
            rec["why"] = "the JSON is not whole or is for another store"
        elif {**rec["code"], "files": {p: rec["code"]["files"][p] for p in code["files"]}} != code:
            rec["why"] = "the comparing code changed during the run"
        else:
            rec.update(state="done", json_sha256=K.sha256_file(js), versions_sha256=K.sha256_file(vs),
                       moved=len(K.read_json(vs)["moved"]),
                       lists={k: len(d[k]) for k in ("behind", "ahead", "r2_only", "local_only", "errors")}
                       | {"same": d["same"]} | ({"revised": len(d["revised"])} if "revised" in d else {}))
    else:
        rec["why"] = f"footer_diff ended with code {rec['exit']}"
    return rec


def good(out: str, key: str, job: dict, stores: list, repo: str, not_before, content: bool) -> dict | None:
    """The receipt of a store that need not run again, else None. A run that began before `not_before` is never used
    again, however young it is: a writer could still have changed the store (L1)."""
    import levelkit as K                                                 # noqa: PLC0415
    p, js = os.path.join(out, key + ".receipt.json"), os.path.join(out, key + ".json")
    try:
        r = K.read_json(p)
        began = K.parse_utc(r["start_utc"])
        if began < not_before or began > dt.datetime.now(dt.timezone.utc) or r["content"] != content or (
                r["asked"] != (job["asked"] and job["asked"]["need"])):
            return None
        if r["state"] == "done" and r["json_sha256"] == K.sha256_file(js) and (
                r["versions_sha256"] == K.sha256_file(js[:-5] + ".versions.json")) and (
                r["code"] == E.code_now(repo, stores, r["code"]["files"])):
            return r
        return r if r["state"] == "unchecked" and not os.path.exists(js) else None
    except Exception:                                                    # noqa: BLE001 - no good receipt: run it again
        return None


def named_jobs(path: str, known: set) -> dict:
    """{root__store: job} from a list of files."""
    import levelkit as K                                                 # noqa: PLC0415
    hide, jobs = K.Withheld(), {}
    for r in K.read_tsv(path, ("store", "name", "need")):
        root, _s, st = r["store"].partition("/")
        if hide.source(st):
            raise K.Refused("the file list holds a name that is withheld (R888)")
        if root not in E.ROOTS or st not in known or r["need"] not in ("footer", "content") or not r["name"]:
            raise K.Refused("a row of --files has a wrong root or need, or a store that is not in the source list")
        need = jobs.setdefault(f"{root}__{st}", {"store": st, "asked": {"root": root, "need": {}}})["asked"]["need"]
        if need.setdefault(r["name"], r["need"]) != r["need"]:
            raise K.Refused("--files names one file two times, with another need")
    return {k: jobs[k] for k in sorted(jobs)}


def run(a) -> int:
    import levelkit as K                                                 # noqa: PLC0415
    from core import cutover                                             # noqa: PLC0415
    cutover.refuse_if_cut_over("footer_runs run - it compares the local store with R2, which is the old copy after T0")
    out, spill = K.out_dir(a.out), K.out_dir(a.spill)
    if a.content and os.path.normcase(os.path.basename(os.path.normpath(out))) == "footer":
        raise K.Refused("the content runs need their own folder, not the footer folder")
    gone = [p for p in E.FIXED if not os.path.isfile(os.path.join(a.econ_repo, *p.split("/")))]
    if gone:
        raise K.Refused(f"--econ-repo has no {', '.join(gone)}")
    next_pass, not_before = K.parse_utc(a.next_pass_utc), K.parse_utc(a.not_before)
    lst = K.read_json(a.sources)["stores"]
    if a.files:
        if a.content or a.only:
            raise K.Refused("--files says itself which files need a content comparison: give it alone")
        jobs = named_jobs(a.files, {s["store"] for s in lst})
        if not jobs:
            print("the file list is empty: nothing to compare")
            return 0
    else:
        jobs = {s["store"]: {"store": s["store"], "asked": None} for s in lst if not a.content or s["content_set"]}
    if a.only:
        if set(a.only) - {s["store"] for s in lst}:
            raise K.Refused("--only names a store that is not in the list")
        jobs = {n: j for n, j in jobs.items() if n in a.only}
    names = list(jobs)
    if not names or any(not K.SOURCE_RE.match(j["store"]) for j in jobs.values()):
        raise K.Refused("the store list is empty or holds a strange name")

    def use(n):
        return good(out, n, jobs[n], lst, a.econ_repo, not_before, bool(a.content))

    def may_go():
        return window(a.econ_repo, next_pass)
    end, stop = time.monotonic() + a.budget_s, None
    for n in names:
        if use(n):
            continue
        stop = may_go() or ("the time budget ended" if time.monotonic() >= end else None)
        if stop:
            break
        for ext in (".receipt.json", ".json", ".versions.json"):    # an old result may not stand beside a new failure
            if os.path.exists(os.path.join(out, n + ext)):
                os.remove(os.path.join(out, n + ext))
        rec = one(a, n, jobs[n], lst, out, spill, may_go)
        if rec["state"] == "stopped":
            stop = rec["why"]
            break
        if rec["state"] == "done":
            for ext in (".json", ".versions.json"):
                os.replace(os.path.join(out, "_work", n + ext), os.path.join(out, n + ext))
        K.write_json(os.path.join(out, n + ".receipt.json"), rec)
        print(f"{rec['state']:9s} {n:40s} {rec['seconds']:>8.1f} s  {rec.get('peak_rss', 0) / 2**20:>8.0f} MiB  "
              f"exit {rec.get('exit')}  {rec.get('lists') or rec.get('why') or ''}", flush=True)
        if rec["state"] == "refused":
            print("STOP (ruling j'): the guard refused: " + "; ".join(rec["refused"][:3]))
            return 3
    recs = {n: use(n) for n in names}
    bad = [n for n, r in recs.items() if r is None]
    ok = [r for r in recs.values() if r]
    tot = {"utc": K.utcnow(), "stores": len(names), "done": sum(r["state"] == "done" for r in ok),
           "unchecked": sorted(r["store"] for r in ok if r["state"] == "unchecked"), "open": bad,
           "seconds": round(sum(r["seconds"] for r in ok), 1), "peak_rss": max((r["peak_rss"] for r in ok), default=0),
           "bytes_received": sum(r["bytes_received"] for r in ok), "content": bool(a.content), "stopped": stop,
           "not_before": a.not_before, "oldest_start_utc": min((r["start_utc"] for r in ok), default=None)}
    K.write_json(os.path.join(out, "_summary.json"), tot)
    print(f"stores {tot['stores']}: done {tot['done']}, unchecked {len(tot['unchecked'])}, open or failed {len(bad)}; "
          f"{tot['seconds']} s, peak {tot['peak_rss'] / 2**20:.0f} MiB, received {tot['bytes_received']:,} bytes")
    print(f"the oldest run began {tot['oldest_start_utc']}; none before {a.not_before} is used")
    if stop:
        print(f"STOPPED: {stop}. Run the same command again to continue.")
        return 4
    return 1 if bad else 0


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv[:1] == ["_child"]:
        return child(argv[1:])
    import levelkit as K                                                 # noqa: PLC0415
    ap = argparse.ArgumentParser(description="B27: the source list and the guarded footer runs")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("sources")
    p.add_argument("--catalogue", required=True)
    p.add_argument("--scan", required=True, help="the --out folder of ahead_list.py scan: the stores that exist")
    p.add_argument("--out", required=True)
    p = sub.add_parser("run")
    for x in ("--sources", "--econ-repo", "--out", "--spill"):
        p.add_argument(x, required=True)
    p.add_argument("--next-pass-utc", required=True, help="the earliest start of the next heavy pass (ISO, with zone)")
    p.add_argument("--budget-s", type=float, default=110.0)
    p.add_argument("--timeout-s", type=float, default=7200.0)
    p.add_argument("--not-before", required=True,
                   help="the start of this set of runs, or of the hold (ISO, with zone): older results are not used")
    p.add_argument("--files", help="compare only the files of this list (store = root/store, name, need)")
    p.add_argument("--content", action="store_true")
    p.add_argument("--only", action="append", default=[])
    a = ap.parse_args(argv)
    try:
        return sources(a) if a.cmd == "sources" else run(a)
    except K.Refused as e:
        print(f"REFUSED: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
