"""An R2 WRITE goes through a WRITE client. core.r2_util.client() with no `write=` (or write=False) builds a READ
client, and creds(write=False) takes R2_READ_* first. Once R2_READ_* is set (the desktop .env has it since
2026-11-29), that key is read-only at R2: a PUT, COPY or DELETE through it is refused (AccessDenied, HTTP 403).
Before this check, six tools wrote through a read client: probe_csv_freshness (its bookmark),
refresh_sec_edgar (--apply), sec_edgar_union_repair (--apply), upload_statcan_store,
_upload_clean_full_parquet and _upload_biotrademerch_store. On the desktop each of them would have failed at
its PUT, after any local and D1 steps before it had already run.

The rule, per module, read through the parser (tests/_repo_walk), so comments and docstrings do not count:
  * `r2_util.client(...).<write>(...)` chained is a violation unless the call passes `write=` with a value
    that is not the constant False;
  * a NAME bound to such a read client (`x = r2_util.client()`) anywhere in the module must not be the
    receiver of a write call anywhere in the module. This is module-wide on purpose: sec_edgar_union_repair
    built its client in main() and wrote through it in union_one(s3, ...). A name that is reused for a write
    client elsewhere in the same module is a false positive, and the fix is a distinct name.
`write=bool(a.apply)` is allowed: a dry run reads with the read key, --apply gets the write key."""
import ast
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tests"))
import _repo_walk  # noqa: E402
from test_object_writers_ratchet import WRITE_CALLS  # noqa: E402

THE_SIX = ("tools/probe_csv_freshness.py", "tools/refresh_sec_edgar.py", "tools/sec_edgar_union_repair.py",
           "tools/upload_statcan_store.py", "tools/_upload_clean_full_parquet.py",
           "tools/_upload_biotrademerch_store.py")


def _is_r2_client_call(n) -> bool:
    return (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "client"
            and isinstance(n.func.value, ast.Name) and n.func.value.id == "r2_util")


def _is_read_client(call: ast.Call) -> bool:
    for k in call.keywords:
        if k.arg == "write":
            return isinstance(k.value, ast.Constant) and k.value.value is False
    return not call.args or (isinstance(call.args[0], ast.Constant) and call.args[0].value is False)


def violations(tree) -> list[str]:
    read_names, out = set(), []
    for n in ast.walk(tree):
        if isinstance(n, ast.Assign) and _is_r2_client_call(n.value) and _is_read_client(n.value):
            read_names |= {t.id for t in n.targets if isinstance(t, ast.Name)}
    for n in ast.walk(tree):
        if not (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr in WRITE_CALLS):
            continue
        recv = n.func.value
        if _is_r2_client_call(recv) and _is_read_client(recv):
            out.append(f"line {n.lineno}: r2_util.client().{n.func.attr} (a read client)")
        elif isinstance(recv, ast.Name) and recv.id in read_names:
            out.append(f"line {n.lineno}: {recv.id}.{n.func.attr}, and {recv.id} is a read client")
    return out


def test_no_module_writes_r2_through_a_read_client():
    bad, scanned = {}, 0
    for rel, p in _repo_walk.code_files((".py",), ROOT):
        if rel.startswith("tests/"):
            continue
        scanned += 1
        v = violations(_repo_walk.parse_code(p))
        if v:
            bad[rel] = v
    assert scanned > 100, f"the walk saw only {scanned} files - the scan itself is broken"
    assert not bad, "R2 writes through a READ client (they 403 once R2_READ_* is set):\n" + "\n".join(
        f"  {k}: {v}" for k, v in sorted(bad.items()))


@pytest.mark.parametrize("rel", THE_SIX)
def test_the_six_still_exist_and_still_write(rel):
    """The ratchet above proves nothing about a file that moved or stopped writing: pin that each of the six
    is still scanned and still makes a write call, so a rename cannot turn this into a silent pass."""
    tree = _repo_walk.parse_code(os.path.join(ROOT, *rel.split("/")))
    assert any(isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr in WRITE_CALLS
               for n in ast.walk(tree)), f"{rel} no longer writes: drop it from THE_SIX"


@pytest.mark.parametrize("src, want", [
    # planted positives: each shape the six had before the fix
    ("from core import r2_util\nr2_util.client().put_object(Bucket='b', Key='k', Body=b'')\n", 1),
    ("from core import r2_util\nc = r2_util.client()\nc.upload_file('f', 'b', 'k')\n", 1),
    ("from core import r2_util\ndef w(s3):\n    s3.copy_object()\ndef main():\n    s3 = r2_util.client()\n"
     "    w(s3)\n", 1),
    ("from core import r2_util\nc = r2_util.client(write=False)\nc.delete_objects()\n", 1),
    # negatives: the fixed shapes, and plain reads
    ("from core import r2_util\nr2_util.client(write=True).put_object()\n", 0),
    ("from core import r2_util\nclient = r2_util.client(write=bool(a.apply))\nclient.put_object()\n", 0),
    ("from core import r2_util\nc = r2_util.client()\nc.get_object(Bucket='b', Key='k')\n", 0),
])
def test_the_detector_fires_on_planted_shapes(src, want):
    assert len(violations(ast.parse(src))) == want


def test_a_write_client_ignores_the_read_key(monkeypatch, tmp_path):
    """The runtime half: with BOTH pairs present (the desktop since 2026-11-29), the read client is the read
    key and the write client is the write key. Dummy values only."""
    from core import r2_util
    monkeypatch.setattr(r2_util, "ENV", str(tmp_path / "absent.env"))
    for k, v in {"R2_WRITE_ENDPOINT": "https://ep.example", "R2_WRITE_ACCESS_KEY_ID": "wkeyid",
                 "R2_WRITE_SECRET_ACCESS_KEY": "wsecret", "R2_READ_ACCESS_KEY_ID": "rkeyid",
                 "R2_READ_SECRET_ACCESS_KEY": "rsecret"}.items():
        monkeypatch.setenv(k, v)
    assert r2_util.creds(write=False)["key"] == "rkeyid"
    w = r2_util.creds(write=True)
    assert (w["key"], w["mode"]) == ("wkeyid", "write")


def test_probe_bookmark_save_asks_for_a_write_client(monkeypatch, tmp_path):
    """Runtime check on one of the six: _save_cursor before T0 must build client(write=True)."""
    from core import cutover, r2_util
    from tools import probe_csv_freshness as P
    seen = []

    class _C:
        def put_object(self, **k):
            seen.append("put")

    def fake_client(*a, **k):
        seen.append(("client", k.get("write", a[0] if a else False)))
        return _C()

    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)
    monkeypatch.setattr(r2_util, "client", fake_client)
    monkeypatch.setattr(P, "_cursor_local", lambda: str(tmp_path / "cursor.json"))
    P._save_cursor(None, "b")
    assert ("client", True) in seen and "put" in seen, seen
