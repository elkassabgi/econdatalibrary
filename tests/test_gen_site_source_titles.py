"""A source page is headed by what the source is, not by one of its tables or by how we fetch it (2026-12-23)."""
from __future__ import annotations

import importlib.util
import os

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LARGE = ["statcan", "cbs_nl", "bfs", "dst", "ssb", "statfin", "hagstofa", "stat_estonia", "stat_latvia",
         "stat_slovenia", "istat", "ksh_stadat", "cso", "eia", "fed_board", "ecb", "boe", "noaa", "un_wpp", "unsdg"]


@pytest.fixture(scope="module")
def G():
    spec = importlib.util.spec_from_file_location("gen_site_titles", os.path.join(ROOT, "catalog", "gen_site.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _rec(G, sid, name, cats=()):
    lic = {"cc-by-4.0": {"reservable": 1, "commercial_ok": 1, "attribution_required": 1}}
    return G.build_record(sid, {"name": name, "license_id": "cc-by-4.0"}, lic,
                          {"n_series": 5, "auto_subtitle": "Verzorgingshuizen; per provincie, 1995",
                           "categories": list(cats)}, {})


def test_a_large_office_is_not_headed_by_one_of_its_tables(G):
    for sid in LARGE:
        rec = _rec(G, sid, "Test Office")
        assert rec["subtitle"] == G.SOURCE_SUBTITLES[sid]
        assert "Verzorgingshuizen" not in G.render_dataset_page(rec)


def test_the_lead_names_the_largest_parts_of_the_source(G):
    # catalogue, 2026-12-23: Z.1 is 39,882 of 52,322 fed_board series; 99,888 of the eia series are international;
    # ecb holds 18 exchange rates, 10 bond yields, 4 EURIBOR and 3 key rates.
    assert "Financial accounts (Z.1)" in G.SOURCE_SUBTITLES["fed_board"]
    assert "international" in G.SOURCE_SUBTITLES["eia"]
    assert "EURIBOR" in G.SOURCE_SUBTITLES["ecb"] and "bond yields" in G.SOURCE_SUBTITLES["ecb"]


def test_control_another_source_keeps_its_derived_subtitle(G):
    assert _rec(G, "tso", "Test Office")["subtitle"].startswith("Verzorgingshuizen")


def test_the_new_subtitles_are_unique(G):
    subs = [G.SOURCE_SUBTITLES[s] for s in LARGE]
    everything = list(G.SOURCE_SUBTITLES.values())
    assert all(everything.count(s) == 1 for s in subs)


@pytest.mark.parametrize("raw,want", [
    ("International Monetary Fund — IRFCL (direct from api.imf.org)", "International Monetary Fund — IRFCL"),
    ("International Monetary Fund — Labor Statistics (LS; direct from api.imf.org)",
     "International Monetary Fund — Labor Statistics (LS)"),
    ("International Monetary Fund — Fiscal Monitor (IMF, direct) (direct from api.imf.org)",
     "International Monetary Fund — Fiscal Monitor"),
    ("International Monetary Fund — International Monetary Fund — Prices (P)", "International Monetary Fund — Prices (P)"),
    ("Statistics Norway (Statistisk sentralbyrå, SSB)", "Statistics Norway (Statistisk sentralbyrå, SSB)"),
    ("KSH — Summary tables (STADAT)", "KSH — Summary tables (STADAT)"),
])
def test_a_name_does_not_say_how_we_fetch(G, raw, want):
    assert _rec(G, "tso", raw)["name"] == want


def test_the_topic_filter_has_one_group_for_one_topic(G):
    # a tag that is not in TOPIC_LABELS falls back to its own words; those duplicates are merged
    assert G.topic_labels(["agriculture", "Agriculture"]) == ["Agriculture & Food"]
    assert G.topic_labels(["sdg", "italy", "wellbeing"]) == ["Development Indicators", "Society & Well-Being"]
    assert G.topic_labels(["energy"]) == ["Energy"], "control"
