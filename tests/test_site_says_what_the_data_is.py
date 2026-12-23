"""The public pages say what a researcher gets, and nothing the system does not do (2026-12-23).

* The server keeps ONE version of a series: api/worker/src/bundle.ts echoes the `snapshot` parameter and links the
  current CSVs. The pages said "the same snapshot always resolves to the same data".
* The CSV columns are series_id, obs_date, value (api/worker/src/csvStream.ts CSV_HEADER). The pages said date,value.
* Every source page gave search engines a Hugging Face dataset and a Zenodo community that answer 404.
"""
from __future__ import annotations

import importlib.util
import os
import re

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FALSE_CLAIMS = re.compile(
    r"snapshot-pinned|same snapshot always|reproduces? the (?:same|exact) data|results reproduce exactly|"
    r"reproducible (?:snapshot|research bundles|bundles)|tidy (?:<code>)?date,value|retrieval date", re.I)


def _read(*p):
    return open(os.path.join(ROOT, *p), encoding="utf-8").read()


@pytest.fixture(scope="module")
def G():
    spec = importlib.util.spec_from_file_location("gen_site_truth", os.path.join(ROOT, "catalog", "gen_site.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _record(G):
    lic = {"cc-by-4.0": {"reservable": 1, "commercial_ok": 1, "attribution_required": 1}}
    return G.build_record("tso", {"name": "Test Office (TSO)", "license_id": "cc-by-4.0"}, lic, {"n_series": 5}, {})


@pytest.fixture(scope="module")
def pages(G):
    rec = _record(G)
    return {"index": G.render_index([rec], "2026-12-23"), "docs": G.render_docs([rec]), "api": G.render_api(),
            "cite": G.render_cite(), "source": G.render_dataset_page(rec)}


def test_no_page_makes_a_claim_the_system_does_not_keep(pages):
    for name, html in pages.items():
        assert not FALSE_CLAIMS.search(html), f"{name}: {FALSE_CLAIMS.search(html).group(0)!r}"


def test_control_the_pattern_sees_the_old_sentences():
    for old in ("Bundles are snapshot-pinned so your results reproduce exactly.",
                "the same snapshot always resolves to the same data.",
                "The series as tidy <code>date,value</code> CSV"):
        assert FALSE_CLAIMS.search(old), old


def test_the_server_still_keeps_one_version():
    """If a dated store is ever built, the text above can change: this test says where to look."""
    bundle = _read("api", "worker", "src", "bundle.ts")
    assert "snapshot" in bundle
    assert not re.search(r"SERIES_BUCKET\s*\.\s*(?:get|head)", bundle), "bundle.ts now reads objects: review the text"


def test_the_documented_columns_are_the_real_ones(pages):
    header = re.search(r'CSV_HEADER\s*=\s*"([^"]+)"', _read("api", "worker", "src", "csvStream.ts")).group(1)
    assert header == "series_id,obs_date,value"
    assert f"<code>{header}</code>" in pages["api"]
    for col in header.split(","):
        assert f"<code>{col}</code>" in pages["docs"]


def test_the_api_page_has_a_python_and_an_r_example_that_cannot_cut_a_row(pages):
    api = pages["api"]
    assert "library(httr)" in api and "import io, requests" in api
    # comment="#" also cuts a data row at a "#" (tests/test_python_client_csv_parse.py); raw=1 has no comment lines
    for name in ("api", "index"):
        assert 'comment="#"' not in pages[name], name
        assert '"raw": 1' in pages[name], name
    assert "raise_for_status" in api and "stop_for_status" in api
    assert 'id="clients"' in api


def test_structured_data_names_no_mirror(G, pages):
    rec = _record(G)
    assert "sameAs" not in G.dataset_jsonld(rec)
    assert "huggingface.co" not in pages["source"] and "zenodo.org/communities" not in pages["source"]
    assert "10.5281/zenodo.21405120" in pages["cite"], "control: the real DOI stays"


def test_the_pages_pass_the_public_text_guard(G, pages):
    for name, html in pages.items():
        G.public_text_guard.assert_public(name + ".html", html)
    s = _read("catalog", "site", "status.html")
    assert "operator" not in s and "no_change</code>" not in s
