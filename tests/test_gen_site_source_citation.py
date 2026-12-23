"""Every source page with data to download says how to cite it (142 of 334 pages did not, 2026-12-23)."""
from __future__ import annotations

import importlib.util
import os

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CREDIT = "Source: Statistics Netherlands (CBS), licensed under CC BY 4.0"


@pytest.fixture(scope="module")
def G():
    spec = importlib.util.spec_from_file_location("gen_site_cite", os.path.join(ROOT, "catalog", "gen_site.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _rec(G, reservable=1, s5=None, **src):
    lic = {"cc-by-4.0": {"reservable": reservable, "commercial_ok": 1, "attribution_required": 1}}
    base = {"name": "Statistics Netherlands (CBS)", "license_id": "cc-by-4.0", "homepage": "https://www.cbs.nl",
            "attribution": CREDIT}
    base.update(src)
    return G.build_record("tso", base, lic, {"n_series": 5}, {}, s5)


def test_a_source_without_a_stored_citation_gets_its_required_credit_word_for_word(G):
    html = G.render_dataset_page(_rec(G))
    assert "<h2>How to cite</h2>" in html
    assert (CREDIT + ". Retrieved from https://www.cbs.nl. Compiled and redistributed by the Elkassabgi "
            "Data Library.") in html
    assert "the date of your download" in html


def test_a_stored_citation_is_shown_as_it_is(G):
    stored = "European Central Bank, Statistical Data Warehouse."
    rec = _rec(G, s5={"citation_long": stored})
    assert G.source_citation(rec) == stored
    assert f"<p>{stored}</p>" in G.render_dataset_page(rec)


def test_missing_facts_are_left_out_not_invented(G):
    c = G.source_citation(_rec(G, homepage=None, attribution=None))
    assert c == "Statistics Netherlands (CBS). Compiled and redistributed by the Elkassabgi Data Library."


def test_control_a_page_with_no_download_gets_no_composed_citation(G):
    assert "<h2>How to cite</h2>" not in G.render_dataset_page(_rec(G, reservable=0))
