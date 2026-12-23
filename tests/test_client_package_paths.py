"""The Python client as a user installs it: the BUILT package holds no path of the library's own machine, and it works
without one. In a checkout the same code still follows the cutover rule (tests/test_catalog_path.py)."""
import os
import re
import shutil
import subprocess
import sys
import tarfile

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLIENT = os.path.join(ROOT, "clients", "python")
# a drive letter that is not the end of a word (http://), then a backslash or one slash, then a name
DRIVE = re.compile(rb"(?<![A-Za-z])[A-Za-z]:(?:\\{1,2}|/(?!/))[\w.]")


def _with_drive_path(folder):
    seen, bad = [], []
    for d, _, names in os.walk(folder):
        for n in names:
            p = os.path.join(d, n)
            rel = os.path.relpath(p, folder).replace(os.sep, "/")
            seen.append(rel)
            with open(p, "rb") as fh:
                if DRIVE.search(fh.read()):
                    bad.append(rel)
    return seen, bad


def _build(src, out):
    """The files of the wheel (build_py) and of the source archive (sdist), with setuptools only: no network."""
    try:
        import setuptools  # noqa: F401
    except ImportError:
        assert not os.environ.get("CI"), "CI must have setuptools, or this proof is silently skipped there"
        pytest.skip("setuptools is not installed here")
    r = subprocess.run([sys.executable, "-c", "from setuptools import setup; setup()", "-q",
                        "build_py", "--build-lib", str(out / "lib"), "sdist", "-d", str(out / "sdist")],
                       cwd=src, capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, r.stderr[-2000:]
    (archive,) = (out / "sdist").glob("*.tar.gz")
    with tarfile.open(archive) as t:
        for m in t.getmembers():
            if m.isfile():
                p = out / "src" / m.name
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(t.extractfile(m).read())
    return out


def _copy(tmp_path):
    src = tmp_path / "client"
    shutil.copytree(CLIENT, src, ignore=shutil.ignore_patterns("__pycache__", "*.egg-info", "build", "dist", "_out"))
    return src


def test_the_pattern_sees_a_drive_path_and_not_an_address():
    for hit in (rb'r"C:\Data\x"', rb'"C:\\Data"', rb"E:/data/x", rb" d:\x"):
        assert DRIVE.search(hit), hit
    for miss in (b"https://example.org", b"dropped:\nmore", b"a: /b", rb"dropped:\n{msg}", b"bls:X"):
        assert not DRIVE.search(miss), miss


def test_the_built_package_holds_no_drive_path(tmp_path):
    src = _copy(tmp_path)
    assert (src / "econdl_workstation.py").exists(), "the file that must stay out is there to be left out"
    for part in ("lib", "src"):
        out = tmp_path / "out"
        if not out.exists():
            _build(src, out)
        seen, bad = _with_drive_path(out / part)
        assert any(s.endswith("econdl/_catalog.py") for s in seen), seen
        assert not any("econdl_workstation" in s for s in seen), seen
        assert bad == [], part


def test_the_proof_can_fail(tmp_path):
    src = _copy(tmp_path)
    with open(src / "econdl" / "_catalog.py", "a", encoding="utf-8") as fh:
        fh.write('\n_PLANTED = r"X:\\some\\folder"\n')
    out = _build(src, tmp_path / "out")
    assert _with_drive_path(out / "lib")[1] == ["econdl/_catalog.py"]
    assert len(_with_drive_path(out / "src")[1]) == 1


def test_the_package_without_a_checkout_has_no_cutover_and_names_the_api(tmp_path):
    lib = tmp_path / "site"
    shutil.copytree(os.path.join(CLIENT, "econdl"), lib / "econdl", ignore=shutil.ignore_patterns("__pycache__"))
    code = ("import sys; sys.path.insert(0, sys.argv[1])\n"
            "from econdl import _catalog as c\n"
            "assert c.__file__.startswith(sys.argv[1]), c.__file__\n"
            "assert (c._CUTOVER_FLAG, c._BUILD_DB, c._cut_over()) == (None, None, False)\n"
            "try:\n    c.connect()\n"
            "except FileNotFoundError as e:\n    assert 'api=' in str(e)\n"
            "else:\n    raise SystemExit('a catalogue was found')\n")
    env = {k: v for k, v in os.environ.items() if k != "ECONDL_CATALOG"}
    r = subprocess.run([sys.executable, "-c", code, str(lib)], env=env, cwd=tmp_path, capture_output=True, text=True,
                       timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]


def test_a_workstation_file_that_cannot_be_read_is_an_error(tmp_path):
    lib = tmp_path / "site"
    shutil.copytree(os.path.join(CLIENT, "econdl"), lib / "econdl", ignore=shutil.ignore_patterns("__pycache__"))
    (lib / "econdl_workstation.py").write_text("CUTOVER_FLAG = 'x'\n", encoding="utf-8")       # BUILD_DB is missing
    r = subprocess.run([sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv[1]); import econdl", str(lib)],
                       cwd=tmp_path, capture_output=True, text=True, timeout=120)
    assert r.returncode != 0 and "BUILD_DB" in r.stderr
