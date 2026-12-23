"""A source page says when the publisher prints a mark instead of a number.

The derives drop every row with an empty value, so the user's CSV is silent about a withheld cell. The page
must say it for the sources in catalog/value_marks.json, and must say nothing for any other source.
"""
from __future__ import annotations

import importlib.util
import json
import os

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MARKS = json.load(open(os.path.join(ROOT, "catalog", "value_marks.json"), encoding="utf-8"))


@pytest.fixture(scope="module")
def G():
    spec = importlib.util.spec_from_file_location("gen_site_marks", os.path.join(ROOT, "catalog", "gen_site.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _page(G, sid, reservable=1):
    src = {"name": "Test Statistical Office (TSO)", "license_id": "cc-by-4.0"}
    lic = {"cc-by-4.0": {"reservable": reservable, "commercial_ok": 1, "attribution_required": 1}}
    return G.render_dataset_page(G.build_record(sid, src, lic, {"n_series": 5}, {}))


@pytest.mark.parametrize("sid", sorted(MARKS))
def test_listed_source_says_it(G, sid):
    html = _page(G, sid)
    assert "<h2>Cells without a number</h2>" in html
    assert G.esc(MARKS[sid]["note"]) in html
    assert G.esc(MARKS[sid]["definitions_url"]) in html
    for m in MARKS[sid]["marks"]:
        assert f"<dt>{G.esc(m['mark'])}</dt><dd>{G.esc(m['meaning'])}</dd>" in html


def test_control_other_source_says_nothing(G):
    html = _page(G, "bls")
    assert "Licensing &amp; provenance" in html
    assert "Cells without a number" not in html


def test_text_passes_the_public_text_guard(G):
    for sid in MARKS:
        G.public_text_guard.assert_public(sid + ".html", _page(G, sid))
