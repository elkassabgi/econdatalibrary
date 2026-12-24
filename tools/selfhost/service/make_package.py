"""Makes the one file that boot_task.ps1 installs: the program, its Python, the worker and its node_modules.

    python -I -B make_package.py --repo <checkout> --node-modules <api/worker/node_modules> --config <service.json> --out <file.zip>

The program and the worker come from COMMITTED files (`git archive` of --commit, default HEAD). The Python is a copy
of the one that runs this script, without site-packages: the service needs the standard library only. No secret goes
in: a file named like one stops the build. Prints the sha256 that the installer is given.

In the package:  code/  python/  service.json  PACKAGE.json {commit, made_utc}
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import io
import json
import os
import subprocess
import sys
import zipfile

PATHS = ("core", "tools/selfhost", "api/worker")
SECRET_NAMES = (".dev.vars", ".env")
SKIP_LIB = {"site-packages", "test", "idlelib", "tkinter", "turtledemo", "ensurepip", "__pycache__"}


def refuse_secret(name: str) -> None:
    base = name.replace("\\", "/").rsplit("/", 1)[-1].lower()
    if base in SECRET_NAMES or base.startswith(tuple(s + "." for s in SECRET_NAMES)):
        raise SystemExit(f"REFUSED: {name} looks like a secret file")


def add_tree(z: zipfile.ZipFile, folder: str, under: str, skip: set) -> None:
    for base, dirs, files in os.walk(folder):
        dirs[:] = sorted(d for d in dirs if d not in skip)
        for f in sorted(files):
            p = os.path.join(base, f)
            name = under + "/" + os.path.relpath(p, folder).replace(os.sep, "/")
            refuse_secret(name)
            z.write(p, name)


def build(repo: str, node_modules: str, config: str, out: str, *, commit: str = "HEAD", python: bool = True) -> dict:
    sha = subprocess.run(["git", "rev-parse", "--verify", commit + "^{commit}"], cwd=repo, capture_output=True, text=True,
                         check=True).stdout.strip()
    archive = subprocess.run(["git", "-c", "core.autocrlf=false", "archive", "--format=zip", sha, *PATHS], cwd=repo,
                             capture_output=True, check=True).stdout
    with open(config, encoding="utf-8-sig") as fh:
        cfg = json.load(fh)
    part = out + ".part"
    try:
        with zipfile.ZipFile(part, "w", zipfile.ZIP_DEFLATED, compresslevel=6, strict_timestamps=False) as z:
            with zipfile.ZipFile(io.BytesIO(archive)) as a:
                for i in a.infolist():
                    if not i.is_dir():
                        refuse_secret(i.filename)
                        z.writestr("code/" + i.filename, a.read(i))
            add_tree(z, node_modules, "code/api/worker/node_modules", {".cache", ".mf"})
            if python:
                home = sys.base_prefix
                for f in sorted(os.listdir(home)):
                    if f.lower() in ("python.exe", "license.txt") or f.lower().endswith(".dll"):
                        z.write(os.path.join(home, f), "python/" + f)
                add_tree(z, os.path.join(home, "DLLs"), "python/DLLs", {"__pycache__"})
                add_tree(z, os.path.join(home, "Lib"), "python/Lib", SKIP_LIB)
            z.writestr("service.json", json.dumps(cfg, indent=1))
            z.writestr("PACKAGE.json", json.dumps(
                {"commit": sha, "made_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}))
        os.replace(part, out)
    finally:
        if os.path.exists(part):
            os.remove(part)
    with open(out, "rb") as fh:
        digest = hashlib.file_digest(fh, "sha256").hexdigest()
    return {"zip": out, "sha256": digest, "commit": sha}


def main(argv: list | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    for name in ("--repo", "--node-modules", "--config", "--out"):
        ap.add_argument(name, required=True)
    ap.add_argument("--commit", default="HEAD")
    a = ap.parse_args(argv)
    print(json.dumps(build(a.repo, a.node_modules, a.config, a.out, commit=a.commit), indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
