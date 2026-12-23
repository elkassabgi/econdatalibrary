"""A source page prints the citation its publisher asks for (catalog/publisher_citations.json, 2026-12-23)."""
from __future__ import annotations

import html
import importlib.util
import json
import os

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LIC = {"x": {"reservable": 1, "commercial_ok": 1, "attribution_required": 1}}
STORED = {"citation_long": "The old text. Compiled and redistributed by the Elkassabgi Data Library."}


@pytest.fixture(scope="module")
def G():
    spec = importlib.util.spec_from_file_location("gen_site_pubcite", os.path.join(ROOT, "catalog", "gen_site.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _rec(G, sid, name="Old name"):
    src = {"name": name, "license_id": "x", "homepage": "https://example.org", "attribution": "Old credit",
           "terms_url": "https://example.org/terms"}
    return G.build_record(sid, src, LIC, {"n_series": 5}, {}, dict(STORED))


def test_the_table_wins_over_the_stored_text(G):
    for sid, e in G.PUBLISHER_CITATIONS.items():
        rec = _rec(G, sid)
        if e.get("citation"):
            assert rec["citation_long"] == e["citation"]
        assert rec["citation_note"] == e.get("note")
        assert rec["name"] == e.get("name", "Old name")
        assert rec["attribution"] == e.get("attribution", "Old credit")
        assert rec["terms_url"] == e.get("terms_url", "https://example.org/terms")


def test_the_date_of_the_last_update_comes_from_one_place(G):
    e = G.PUBLISHER_CITATIONS["cepii_baci"]
    raw = json.load(open(os.path.join(ROOT, "catalog", "publisher_citations.json"), encoding="utf-8"))["sources"]["cepii_baci"]
    for k in ("citation", "attribution"):
        assert raw[k].count("{last_update}") == 1 and raw["last_update"] not in raw[k]
        assert e[k] == raw[k].replace("{last_update}", raw["last_update"])


def test_the_page_prints_citation_and_note(G):
    e = G.PUBLISHER_CITATIONS["maddison"]
    # the registry's kind of name: a page whose description is under 50 characters is refused (PR #294), and
    # that floor is not lowered for a fixture. The next test pins the refusal.
    page = G.render_dataset_page(_rec(G, "maddison", "University of Groningen — Maddison Project Database"))
    assert f"<p>{html.escape(e['citation'])}</p></div>\n<p class=\"proc\">{html.escape(e['note'])}</p>" in page
    assert "The old text" not in page and "Old credit" not in page


def test_a_page_with_a_stub_description_is_still_refused(G):
    with pytest.raises(SystemExit, match="maddison schema.org Dataset description is under 50 characters"):
        G.render_dataset_page(_rec(G, "maddison"))


def test_control_a_source_without_an_entry_keeps_its_stored_text(G):
    rec = _rec(G, "no_such_source")
    assert (rec["name"], rec["attribution"], rec["citation_long"]) == ("Old name", "Old credit", STORED["citation_long"])
    assert rec["citation_note"] is None


@pytest.mark.parametrize("entry", [{"citation": "X"}, {"read_url": "https://e.org", "read_on": "2026-12-23"},
                                   {"citation": "X", "read_url": "https://e.org", "read_on": "2026-12-23", "titel": "typo"}])
def test_an_entry_without_its_page_is_refused(G, tmp_path, entry):
    p = tmp_path / "t.json"
    p.write_text(json.dumps({"sources": {"a": entry}}), encoding="utf-8")
    with pytest.raises(ValueError):
        G.load_publisher_citations(str(p))


def test_the_five_fao_pages_get_distinct_titles_with_their_dataset(G):
    sids = ["fao_ga", "fao_gb", "fao_ge", "fao_qp", "fao_rp"]
    seo = G.build_page_seo([_rec(G, s) for s in sids])
    want = {"fao_ga": "Crop Residues (domain GA)", "fao_gb": "Burning — Crop Residues (domain GB)",
            "fao_ge": "Enteric Fermentation (domain GE)", "fao_qp": "Livestock processed (domain QP)",
            "fao_rp": "Pesticides Use (domain RP)"}
    for s in sids:
        assert want[s] in seo[s][0]
        page = open(os.path.join(ROOT, "catalog", "site", f"{s}.html"), encoding="utf-8").read()
        assert f"<title>{html.escape(seo[s][0])}</title>" in page, "the committed page has the builder's title"
