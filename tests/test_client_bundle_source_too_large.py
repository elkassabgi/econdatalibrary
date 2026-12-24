"""econdl.bundle(source=..., api=...) for a source that the API refuses as too large (api/worker/src/bundle.ts): the error
must tell a Python user what to do, keep the server's machine reason, and leave every other error as it was."""
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

import econdl  # noqa: E402
from econdl import _http  # noqa: E402


def _refuse(monkeypatch, error):
    def manifest(self, ids=None, *, source=None, snapshot=None):
        raise _http.HttpResolveError(f"bundle manifest: server returned 400 {error}", status=400, error=error,
                                     payload={"error": error})
    monkeypatch.setattr(_http.HttpClient, "bundle_manifest", manifest)


def test_a_source_that_is_too_large_names_the_way_out(monkeypatch, tmp_path):
    _refuse(monkeypatch, "source_too_large")
    with pytest.raises(_http.HttpResolveError) as e:
        econdl.bundle(source="somesource", api="http://127.0.0.1:9", out=str(tmp_path / "b.zip"))
    assert "series_ids=[...]" in str(e.value) and "somesource" in str(e.value)
    assert (e.value.status, e.value.error) == (400, "source_too_large")
    assert not (tmp_path / "b.zip").exists()


def test_control_another_refusal_is_not_reworded(monkeypatch, tmp_path):
    _refuse(monkeypatch, "bad_request")
    with pytest.raises(_http.HttpResolveError) as e:
        econdl.bundle(source="somesource", api="http://127.0.0.1:9", out=str(tmp_path / "b.zip"))
    assert "series_ids" not in str(e.value) and e.value.error == "bad_request"


def test_the_page_and_the_client_name_the_limit_the_worker_enforces():
    def read(*p):
        with open(os.path.join(ROOT, *p), encoding="utf-8") as fh:
            return fh.read()
    assert "BUNDLE_SOURCE_MAX = 10_000;" in read("api", "worker", "src", "bundle.ts")
    for p in (("catalog", "gen_site.py"), ("catalog", "site", "api.html"), ("clients", "python", "README.md")):
        assert "a source of up to 10,000 series" in read(*p), "/".join(p)
