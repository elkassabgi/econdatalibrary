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
           <store>.json, <store>.log and <store>.receipt.json: start and end UTC, seconds, peak RSS, exit code,
           requests, bytes received, sha256 of the JSON, and its state:
             done       exit 0 or 1, with a whole JSON (read the lists, never the exit code)
             unchecked  exit 2 because there is no local store
             failed     anything else
           A guard refusal stops ALL the runs (ruling j'). --budget-s stops after a part; the same command
           continues. A store with a good receipt younger than --max-age-h is not run again.
           --content makes the content runs, into another folder; content needs --only or a store in the content set.

THE GUARD of the child process (an audit hook, installed before any econ import) refuses: every write outside --out
and --spill; every open or listing below the checkout's data/ except clean_full and clean_grouped; every sqlite3
connect; every child process; each `.env` open except core/r2_util.load_env's own read of the checkout's file; each
DNS name that is not an R2 S3 endpoint; and, on the S3 client, each operation that is not list, head or get.
LIMIT: it sees Python events only. pyarrow's and DuckDB's own C++ file work sends none; for that the guarantee is
footer_diff's code. The child first proves that the guard refuses; if not, nothing is compared.

    python tools/selfhost/footer_runs.py sources --catalogue F:/.../catalog_copy.db --out F:/.../sources.json
    python tools/selfhost/footer_runs.py run --sources F:/.../sources.json --econ-repo E:/research/econfindatalibrary \\
        --out F:/work/econ_finish/t0/footer --spill F:/work/econ_finish/t0/spill --next-pass-utc 2026-12-24T19:00Z
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

QUIET = "F:/work/econ_finish/QUIET_PYTHON"
JSON_KEYS = ("source", "root", "same", "behind", "ahead", "r2_only", "local_only", "errors")
NO_STORE_TEXT = "NO LOCAL PARQUETS"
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


def child(argv) -> int:
    repo, store, js, spill, content = argv[0], argv[1], argv[2], argv[3], argv[4] == "content"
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
    code = 99
    try:
        runpy.run_path(script, run_name="__main__")
        code = 98                                        # footer_diff always ends with sys.exit
    except SystemExit as e:
        code = e.code if isinstance(e.code, int) else 97
    finally:
        with open(js + ".child", "w", encoding="utf-8") as f:
            json.dump({"exit": code, "peak_rss": peak_rss(), "refused": g.refused, "dns": sorted(g.dns),
                       "requests": g.ops, "bytes_received": g.bytes}, f)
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


def make_sources(cat: list, reg: dict, hide) -> dict:
    """cat: source ids of the catalogue copy. reg: levelkit.registry_sources()."""
    folder = {s: d for d, r in reg.items() for s in r["sources"]}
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
    shown = [stores[k] for k in sorted(stores)]
    return {"stores": shown,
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
    res = make_sources(cat, K.registry_sources(), K.Withheld())
    st = os.stat(a.catalogue)
    res.update(utc=K.utcnow(), catalogue={"path": a.catalogue, "size": st.st_size, "mtime": st.st_mtime},
               registry_sha256=K.sha256_file(os.path.join(K.ROOT, "updater", "registry.yaml")))
    K.write_json(a.out, res)
    c = sum(s["content_set"] for s in res["stores"])
    print(f"{len(res['stores'])} store folder(s): {c} in the content set, {len(res['stores']) - c} outside")
    print(f"only in the catalogue copy ({len(res['only_in_catalogue'])}): {', '.join(res['only_in_catalogue'])}")
    print(f"only in the registry ({len(res['only_in_registry'])}): {', '.join(res['only_in_registry'])}")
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


def one(a, store: str, out: str, spill: str, may_go) -> dict:
    """One child process. Returns the receipt; state 'stopped' is never written as a result."""
    import levelkit as K                                                 # noqa: PLC0415
    work = os.path.join(out, "_work")
    os.makedirs(work, exist_ok=True)
    js = os.path.join(work, store + ".json")
    for p in (js, js + ".child"):
        if os.path.exists(p):
            os.remove(p)
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("PYTHON")}
    env.update(PYTHONDONTWRITEBYTECODE="1", ECONDL_DUCKDB_TMP=spill, TMP=spill, TEMP=spill, TMPDIR=spill)
    log = os.path.join(out, store + ".log")
    rec = {"store": store, "content": bool(a.content), "start_utc": K.utcnow(), "state": "failed", "refused": [],
           "script_sha256": K.sha256_file(os.path.join(a.econ_repo, "tools", "footer_diff.py"))}
    t0 = time.monotonic()
    with open(log, "wb") as lf:
        # -E -P, not -I: -I also drops the user's site-packages, and boto3 and pyarrow are installed there
        p = subprocess.Popen([sys.executable, "-E", "-P", "-B", "-X", "utf8", os.path.abspath(__file__), "_child",
                              a.econ_repo, store, js, spill, "content" if a.content else "footer"], stdout=lf,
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
        lack = [k for k in JSON_KEYS + (("revised",) if a.content else ()) if k not in d]
        if lack or d["source"] != store:
            rec["why"] = "the JSON is not whole or is for another store"
        else:
            rec.update(state="done", json_sha256=K.sha256_file(js),
                       lists={k: len(d[k]) for k in ("behind", "ahead", "r2_only", "local_only", "errors")}
                       | {"same": d["same"]} | ({"revised": len(d["revised"])} if a.content else {}))
    else:
        rec["why"] = f"footer_diff ended with code {rec['exit']}"
    return rec


def good(out: str, store: str, max_age_h: float, content: bool) -> dict | None:
    """The receipt of a store that need not run again, else None."""
    import levelkit as K                                                 # noqa: PLC0415
    p, js = os.path.join(out, store + ".receipt.json"), os.path.join(out, store + ".json")
    try:
        r = K.read_json(p)
        age = (dt.datetime.now(dt.timezone.utc) - K.parse_utc(r["start_utc"])).total_seconds() / 3600
        if not 0 <= age <= max_age_h or r["content"] != content:
            return None
        if r["state"] == "done" and r["json_sha256"] == K.sha256_file(js):
            return r
        return r if r["state"] == "unchecked" and not os.path.exists(js) else None
    except Exception:                                                    # noqa: BLE001 - no good receipt: run it again
        return None


def run(a) -> int:
    import levelkit as K                                                 # noqa: PLC0415
    out, spill = K.out_dir(a.out), K.out_dir(a.spill)
    if a.content and os.path.normcase(os.path.basename(os.path.normpath(out))) == "footer":
        raise K.Refused("the content runs need their own folder, not the footer folder")
    if not os.path.isfile(os.path.join(a.econ_repo, "tools", "footer_diff.py")):
        raise K.Refused("--econ-repo has no tools/footer_diff.py")
    next_pass = K.parse_utc(a.next_pass_utc)
    lst = K.read_json(a.sources)["stores"]
    names = [s["store"] for s in lst if not a.content or s["content_set"]]
    if a.only:
        if set(a.only) - {s["store"] for s in lst}:
            raise K.Refused("--only names a store that is not in the list")
        names = [n for n in names if n in a.only]
    if not names or any(not K.SOURCE_RE.match(n) for n in names):
        raise K.Refused("the store list is empty or holds a strange name")

    def may_go():
        return window(a.econ_repo, next_pass)
    end, stop = time.monotonic() + a.budget_s, None
    for n in names:
        if good(out, n, a.max_age_h, a.content):
            continue
        stop = may_go() or ("the time budget ended" if time.monotonic() >= end else None)
        if stop:
            break
        for ext in (".receipt.json", ".json"):           # an old result may not stand beside a new failure
            if os.path.exists(os.path.join(out, n + ext)):
                os.remove(os.path.join(out, n + ext))
        rec = one(a, n, out, spill, may_go)
        if rec["state"] == "stopped":
            stop = rec["why"]
            break
        if rec["state"] == "done":
            os.replace(os.path.join(out, "_work", n + ".json"), os.path.join(out, n + ".json"))
        K.write_json(os.path.join(out, n + ".receipt.json"), rec)
        print(f"{rec['state']:9s} {n:40s} {rec['seconds']:>8.1f} s  {rec.get('peak_rss', 0) / 2**20:>8.0f} MiB  "
              f"exit {rec.get('exit')}  {rec.get('lists') or rec.get('why') or ''}", flush=True)
        if rec["state"] == "refused":
            print("STOP (ruling j'): the guard refused: " + "; ".join(rec["refused"][:3]))
            return 3
    recs = {n: good(out, n, a.max_age_h, a.content) for n in names}
    bad = [n for n, r in recs.items() if r is None]
    ok = [r for r in recs.values() if r]
    tot = {"utc": K.utcnow(), "stores": len(names), "done": sum(r["state"] == "done" for r in ok),
           "unchecked": sorted(r["store"] for r in ok if r["state"] == "unchecked"), "open": bad,
           "seconds": round(sum(r["seconds"] for r in ok), 1), "peak_rss": max((r["peak_rss"] for r in ok), default=0),
           "bytes_received": sum(r["bytes_received"] for r in ok), "content": bool(a.content), "stopped": stop}
    K.write_json(os.path.join(out, "_summary.json"), tot)
    print(f"stores {tot['stores']}: done {tot['done']}, unchecked {len(tot['unchecked'])}, open or failed {len(bad)}; "
          f"{tot['seconds']} s, peak {tot['peak_rss'] / 2**20:.0f} MiB, received {tot['bytes_received']:,} bytes")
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
    p.add_argument("--out", required=True)
    p = sub.add_parser("run")
    for x in ("--sources", "--econ-repo", "--out", "--spill"):
        p.add_argument(x, required=True)
    p.add_argument("--next-pass-utc", required=True, help="the earliest start of the next heavy pass (ISO, with zone)")
    p.add_argument("--budget-s", type=float, default=110.0)
    p.add_argument("--timeout-s", type=float, default=7200.0)
    p.add_argument("--max-age-h", type=float, default=6.0)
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
