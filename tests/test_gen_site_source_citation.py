"""Every source page with data to download says how to cite it, producer first and in public words.
129 of 321 pages had no citation, and about 60 stored ones described our own work (2026-12-23)."""
from __future__ import annotations

import html
import importlib.util
import os
import re

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CREDIT = "Source: Statistics Netherlands (CBS), licensed under CC BY 4.0"
LIB = "Compiled and redistributed by the Elkassabgi Data Library."


@pytest.fixture(scope="module")
def G():
    spec = importlib.util.spec_from_file_location("gen_site_cite", os.path.join(ROOT, "catalog", "gen_site.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _rec(G, sid="tso", reservable=1, s5=None, subtitle=None, **src):
    lic = {"cc-by-4.0": {"reservable": reservable, "commercial_ok": 1, "attribution_required": 1}}
    base = {"name": "Statistics Netherlands (CBS)", "license_id": "cc-by-4.0", "homepage": "https://www.cbs.nl",
            "attribution": CREDIT}
    base.update(src)
    return G.build_record(sid, base, lic, {"n_series": 5, "auto_subtitle": subtitle}, {}, s5)


def test_a_source_without_a_stored_citation_gets_its_required_credit_word_for_word(G):
    rec = _rec(G)
    page = G.render_dataset_page(rec)
    want = f"{CREDIT}. Retrieved from https://www.cbs.nl. {LIB}"
    assert f'<div class="citation-block"><p>{html.escape(want)}</p></div>' in page
    assert G.dataset_jsonld(rec)["citation"] == want, "search engines get the same citation"
    assert "Cite the publisher and this library." in page and "the date of your download" in page


def test_a_good_stored_citation_is_shown_as_it_is(G):
    stored = "European Central Bank, Statistical Data Warehouse. " + LIB
    assert _rec(G, s5={"citation_long": stored})["citation_long"] == stored


@pytest.mark.parametrize("stored,want", [
    ("International Monetary Fund - International Monetary Fund — Government Finance Statistics (GFS_BS). "
     "Retrieved directly from the IMF SDMX API (api.imf.org). " + LIB,
     "International Monetary Fund — Government Finance Statistics (GFS_BS). "
     "Retrieved from https://www.imf.org/en/data. " + LIB),
    ("International Monetary Fund - Labor Statistics (LS; direct from api.imf.org). " + LIB,
     "International Monetary Fund - Labor Statistics (LS). " + LIB),
    ("International Monetary Fund - Fiscal Monitor (IMF, direct). " + LIB,
     "International Monetary Fund - Fiscal Monitor. " + LIB),
    ("Data powered by the Gallup World Poll. Redistributed by the Elkassabgi Data Library under written permission "
     "granted 2026-07-09; non-commercial use, attribution required.",
     "Data powered by the Gallup World Poll. Non-commercial use, attribution required. " + LIB),
])
def test_words_about_our_own_work_are_removed(G, stored, want):
    assert _rec(G, s5={"citation_long": stored})["citation_long"] == want


def test_an_unctad_citation_names_its_dataset(G):
    credit = "Source: United Nations Trade and Development Data Hub (UNCTADstat)"
    a = _rec(G, "unctad_x1", subtitle="Merchandise: Trade balance, annual", attribution=credit,
             homepage="https://unctadstat.unctad.org/datacentre/dataviewer/US.TradeMerchBalance")["citation_long"]
    assert a.startswith("United Nations Trade and Development Data Hub (UNCTADstat). Merchandise: Trade balance, annual "
                        "(US.TradeMerchBalance). Retrieved from https://unctadstat.unctad.org/")
    b = _rec(G, "unctad_x2", subtitle="UNCTAD Commodity Price Index, annual (2015=100) - All food (Growth rate); Other")
    assert "annual (2015=100). Retrieved" in b["citation_long"] and "All food" not in b["citation_long"]


@pytest.mark.parametrize("name,want", [
    ("Food and Agriculture Organization of the United Nations (FAO) — FAOSTAT, Prices: Producer Prices (domain PP)",
     "Prices: Producer Prices (domain PP)"),
    ("FAOSTAT -- Agricultural Science and Technology Indicators (ASTI): Researchers (domain AF), Food and Agriculture "
     "Organization of the United Nations (FAO)", "Agricultural Science and Technology Indicators (ASTI): Researchers (domain AF)"),
    ("FAOSTAT (Food and Agriculture Organization of the United Nations) - domain QL (Livestock primary)",
     "Livestock primary (domain QL)"),
])
def test_a_faostat_citation_has_the_form_that_fao_asks_for(G, name, want):
    rec = _rec(G, "fao_zz", name=name, homepage="https://www.fao.org/faostat/en/")
    assert rec["citation_long"] == f"FAO. FAOSTAT: {want}. https://www.fao.org/faostat/en/ Licence: CC-BY-4.0. {LIB}"
    assert "the year of its last update" in rec["citation_note"]


def test_a_closed_fao_dataset_says_which_one_feeds_it(G):
    name = "FAOSTAT (Food and Agriculture Organization of the United Nations) - domain QL (Livestock primary)"
    assert 'from its dataset "Crops and livestock products"' in _rec(G, "fao_ql", name=name)["citation_note"]
    assert "closed" not in _rec(G, "fao_et", name=name)["citation_note"], "control"
    for sid in G.FAO_MOVED:
        assert sid not in G.DISCONTINUED and sid not in G.PUBLISHER_CITATIONS, sid


def test_the_oa_citation_does_not_say_cc_by_4(G):
    rec = _rec(G, "fao_oa", name="FAOSTAT (Food and Agriculture Organization of the United Nations) - domain OA (Annual population)",
               homepage="https://www.fao.org/faostat/en/")
    assert rec["citation_long"] == f"FAO. FAOSTAT: Annual population (domain OA). https://www.fao.org/faostat/en/ {LIB}"


def test_missing_facts_are_left_out_not_invented(G):
    assert _rec(G, homepage=None, attribution=None)["citation_long"] == f"Statistics Netherlands (CBS). {LIB}"


def test_control_a_page_with_no_download_gets_no_composed_citation(G):
    assert "<h2>How to cite</h2>" not in G.render_dataset_page(_rec(G, reservable=0))


def test_the_table_prints_no_note_of_our_own(G):
    ours = re.compile(r"written permission|not required for|re-?hosted|SDMX API|direct from", re.I)
    for sid, e in G.PUBLISHER_CITATIONS.items():
        for k in ("citation", "attribution", "note", "name"):
            assert not ours.search(e.get(k) or ""), f"{sid}.{k}"
    assert ours.search("Source: Statistics Sweden (recommended, not required for CC0 open data)"), "control"


def test_ggdc_names_both_databases_and_both_maddison_versions(G):
    rec = _rec(G, "ggdc")
    assert rec["name"].endswith("Maddison Project Database and Penn World Table")
    for t in ("version 2020. Bolt, Jutta and Jan Luiten van Zanden (2020)", "version 2023: Bolt, Jutta and Jan Luiten van Zanden (2024)",
              "Feenstra, Robert C."):
        assert t in rec["citation_long"], t
    for prefix in ("PWT10", "PWT11", "MADDISON is", "MADDISON23"):      # docs/runbook/ggdc.md
        assert prefix in rec["citation_note"], prefix


def test_the_authors_that_the_publishers_name_are_there(G):
    for sid, author in {"vdem": "Coppedge", "cepii_gravity": "Conte", "efw": "Gwartney", "pwt": "Feenstra",
                        "penn_world_table": "Feenstra", "ggdc": "Bolt", "gapminder": "free material"}.items():
        assert author in _rec(G, sid)["citation_long"], sid
