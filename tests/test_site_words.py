"""The pages say "verified" only where the repository holds the proof.

The refresh row of a source without a scheduled run says what the updater state shows: no run on a schedule yet. The one claim that may stay is the licence label "(provider terms verified)", and only for a
source whose own line stands in DATABASE_LICENSES_VERBATIM.md.
"""
from __future__ import annotations

import html
import importlib.util
import os
import re
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_site_header_truth import band_is_intact, band_lines   # noqa: E402
SITE = os.path.join(ROOT, "catalog", "site")
NOT_A_CLAIM = re.compile(r"still being verified|not yet verified|could not be (re-)?verified", re.I)
LICENCE = re.compile(r"\(provider terms verified\)", re.I)
CLAIM = re.compile(r"\b(re-)?verified\b", re.I)


def _read(*parts):
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as fh:
        return fh.read()


def without_band(page: str) -> str:
    """The page without the "Under Construction" band: that line is the owner's text and test_site_header_truth.py holds it. A changed band is not taken out."""
    return page.replace(band_lines(page)[0], "") if band_is_intact(page) else page


def visible(page: str) -> str:
    page = re.sub(r"<!--.*?-->|<(script|style)\b.*?</\1>", " ", page, flags=re.S | re.I)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", page)))


def for_machines(page: str) -> str:
    """What a search engine reads and a visitor does not see: the meta texts and the JSON-LD."""
    ld = re.findall(r"<script[^>]*application/ld\+json[^>]*>(.*?)</script>", page, flags=re.S | re.I)
    return html.unescape(" ".join(re.findall(r'<meta[^>]*\bcontent="([^"]*)"', page, flags=re.I) + ld))


def claims(page: str, source: str, proof: str) -> list[str]:
    """Each use of "verified" that nothing proves, with the words around it."""
    text = NOT_A_CLAIM.sub(" ", visible(page) + " " + for_machines(page))
    if f"| `{source}` |" in proof or f"| {source} |" in proof:
        text = LICENCE.sub(" ", text)
    return [text[max(0, m.start() - 60):m.end() + 40] for m in CLAIM.finditer(text)]


def test_no_page_says_verified_without_a_proof():
    proof, bad = _read("DATABASE_LICENSES_VERBATIM.md"), {}
    pages = sorted(f for f in os.listdir(SITE) if f.endswith(".html"))
    assert len(pages) > 300, "the committed pages are not here"
    for f in pages:
        got = claims(without_band(_read("catalog", "site", f)), f[:-5], proof)
        if got:
            bad[f] = got[:2]
    assert not bad, bad


def test_the_check_sees_a_claim_and_the_proof():
    proof = "| `fao_ae` | FAO | CONFIRMED |"
    assert claims("<p>the data here is the <b>verified</b> load</p>", "x", proof)
    assert claims("<p>Redistributable (provider terms verified)</p>", "x", proof), "a licence label without its line"
    assert not claims("<p>Redistributable (provider terms verified)</p>", "fao_ae", proof)
    assert claims("<p>(provider terms verified). The data are verified.</p>", "fao_ae", proof)
    assert claims('<meta name="description" content="verified data">', "x", proof)
    assert claims('<script type="application/ld+json">{"description": "verified data"}</script>', "x", proof)
    assert claims("<title>Verified data</title>", "x", proof)
    assert not claims("<script>// verified live</script><p>still being verified</p>", "x", proof)


@pytest.fixture(scope="module")
def G():
    spec = importlib.util.spec_from_file_location("gen_site_words_under_test", os.path.join(ROOT, "catalog", "gen_site.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_the_row_of_a_source_without_a_scheduled_run(G):
    """The two rows agree: the cadence is a target, and the refresh is not on a schedule."""
    state = {"attempted": set(), "last_success": {}}
    for meta in ({}, {"x": {"run_location": "local"}}):
        assert dict(G.refresh_rows("x", "monthly", wiring={"y": True}, meta=meta, disc={}, state=state)) == {
            "Update cadence": "monthly <em>(target &mdash; not yet automated)</em>",
            "Automated refresh": "not yet updated on a schedule." + G.BOARD}


def test_the_generator_has_no_such_word_in_its_page_text():
    text = _read("catalog", "gen_site.py")
    assert without_band(text) != text
    assert "verified initial load" not in without_band(text)
    changed = text.replace("the verified initial load, not", "the verified first load, not")
    assert changed != text and without_band(changed) == changed, "only the owner's own line is taken out"


def test_the_pages_say_what_the_status_board_shows():
    """The board has a row for each published database with a recorded update run, and no row for another one."""
    texts = {f: visible(without_band(_read("catalog", "site", f))) for f in ("index.html", "docs.html", "status.html")}
    texts["gen_site.py"] = without_band(_read("catalog", "gen_site.py"))
    texts["status.html source"] = board = _read("catalog", "site", "status.html")
    for name, text in texts.items():
        for old in ("never fabricated: a", "proven against the publisher", "papered over", "which is which", "phase by phase",
                    "in phases", "last run of each source"):
            assert old not in text, (name, old)
    assert "shows the latest state of each database that has a recorded update run." in texts["docs.html"]
    assert "The board lists each published database that has a recorded update run" in texts["status.html"]
    assert "not listed has no recorded update run" in texts["status.html"]
    legend = set(re.findall(r'class="dot (\w+)"', board.split('class="legend"')[1].split("</p>")[0]))
    assert legend == set(re.findall(r"cls==='(\w+)'", board)) |{"bad"}


def test_a_code_chip_in_a_dark_masthead_is_readable(G):
    """Each page with <code> in its navy masthead carries the rule for a dark chip, and the generator writes the rule."""
    rule = 'section[style*="background: var(--navy)"] code{background:rgba(255,255,255,.14);color:#fff}'
    assert rule in G._INFO_CSS
    band = re.compile(r'<section style="background: var\(--navy\)[^>]*>(.*?)</section>', re.S)
    dark = [f for f in sorted(os.listdir(SITE)) if f.endswith(".html")
            and any("<code" in b for b in band.findall(_read("catalog", "site", f)))]
    assert {"api.html", "status.html"} <= set(dark)
    assert [f for f in dark if rule not in _read("catalog", "site", f)] == []


def test_no_page_offers_a_parquet_file():
    """A user gets CSV. How the library stores the data may be said."""
    offer = re.compile(r"\b(served|available|downloads?|downloaded) (as|in) [^.<]{0,20}parquet", re.I)
    assert offer.search("This source is served as canonical Parquet under") and not offer.search("de-duplicated, and stored as zstd Parquet. Served at")
    texts = {f: visible(_read("catalog", "site", f)) for f in os.listdir(SITE) if f.endswith(".html")}
    assert [f for f, t in texts.items() if offer.search(t)] == []
    assert sum("This source is served as CSV under the license below" in t for t in texts.values()) > 300
    assert "as canonical Parquet" not in _read("catalog", "gen_site.py")
