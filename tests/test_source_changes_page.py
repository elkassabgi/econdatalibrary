"""catalog/source_changes.yaml -> source_changes.html: the public record of publisher changes.

Every rule of the file is planted with a breaking entry, so a rule that stops checking fails here."""
import os
import sys

import pytest
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "catalog"))
sys.path.insert(0, ROOT)
import gen_site as G  # noqa: E402

GOOD = {"date": "2026-11-02", "sources": ["fed_board"], "status": "announced", "until": "2027-03-31",
        "change": "The Federal Reserve Board said it will stop publishing several H.15 rates.",
        "effect": "Those series stop updating here; their history stays downloadable.",
        "link": "https://www.federalreserve.gov/feeds/DataDownload.html#1"}


def _load(tmp_path, entries, denylisted=frozenset()):
    p = tmp_path / "sc.yaml"
    p.write_text(yaml.safe_dump({"version": 1, "entries": entries}), encoding="utf-8")
    return G.load_source_changes(str(p), source_ids={"fed_board", "bls"}, denylisted=set(denylisted))


def test_the_committed_file_loads():
    G.load_source_changes()                       # raises on a bad committed entry


def test_a_good_entry_renders_with_its_link_and_sources(tmp_path):
    got = _load(tmp_path, [GOOD, dict(GOOD, date="2026-01-05", sources=["bls"], status="handled", until=None)])
    assert [e["date"] for e in got] == ["2026-11-02", "2026-01-05"], "newest first"
    html = G.render_source_changes(got)
    assert "takes effect 2027-03-31" in html and 'href="fed_board.html"' in html
    assert GOOD["link"] in html and "Publisher&rsquo;s notice" in html


def test_empty_says_so_and_is_noindex_until_it_has_an_entry():
    html = G.render_source_changes([])
    assert "No publisher change is listed yet" in html
    assert G._NOINDEX_RE.search(html), "a thin page stays out of the index and the sitemap (AR-437 A1)"
    assert not G._NOINDEX_RE.search(G.render_source_changes([GOOD]))


@pytest.mark.parametrize("quoted", [
    "'" + " ".join(["w"] * 16) + "'",
    "‘" + " ".join(["w"] * 16) + "’",
    "«" + " ".join(["w"] * 16) + "»",
    "„" + " ".join(["w"] * 16) + "“",
    '"' + " ".join(["a"] * 10) + '" and "' + " ".join(["b"] * 10) + '"',
    # AR-437 r2: an apostrophe inside the quotation, or no closing mark, hid each of these
    "'" + " ".join(["w"] * 7) + " O'Brien " + " ".join(["w"] * 8) + "'",
    "'" + " ".join(["w"] * 7) + " publisher's " + " ".join(["w"] * 8) + "'",
    "‘" + " ".join(["w"] * 7) + " publisher’s " + " ".join(["w"] * 8) + "’",
    '"' + " ".join(["w"] * 16),
    "“" + " ".join(["w"] * 16),
])
def test_every_quote_style_and_the_total_count(tmp_path, quoted):
    """AR-437 A2: each of these was accepted with more than 15 quoted words."""
    with pytest.raises(SystemExit, match="quotes"):
        _load(tmp_path, [dict(GOOD, change=f"The publisher wrote {quoted} today.")])


def test_apostrophes_are_not_quotes(tmp_path):
    text = "The publisher's API and the bank's feeds moved; users' scripts and the agency's old URL fail."
    _load(tmp_path, [dict(GOOD, change=text)])
    _load(tmp_path, [dict(GOOD, change="O'Brien's team said the 'old endpoint' closes and the publisher’s "
                                       "‘new API’ replaces it.")])


@pytest.mark.parametrize("patch,why", [
    ({"link": "http://x.org/n"}, "https"),
    ({"sources": ["nope"]}, "not registry sources"),
    ({"status": "maybe"}, "status must be"),
    ({"date": "2 Nov 2026"}, "YYYY-MM-DD"),
    ({"until": "soon"}, "YYYY-MM-DD"),
    ({"effect": ""}, "`effect` is required"),
    ({"change": "x" * 401}, "over 400"),
    ({"change": 'They wrote "one two three four five six seven eight nine ten eleven twelve thirteen fourteen '
                'fifteen sixteen" today.'}, "quotes 16 words"),
])
def test_each_rule_stops_the_build(tmp_path, patch, why):
    with pytest.raises(SystemExit, match=why):
        _load(tmp_path, [dict(GOOD, **patch)])


OWN = {"date": "2026-11-02", "sources": ["bls"], "status": "handled", "own": True,
       "change": "The dates of the yearly values stand on the first day of the year again.",
       "effect": "The CSV files were made again; the values did not change."}
SAYS_OURS = "This library made this change; the publisher did not."


def test_a_change_of_our_own_needs_no_link_and_says_that_it_is_ours(tmp_path):
    html = G.render_source_changes(_load(tmp_path, [OWN]))
    assert SAYS_OURS in html and "Publisher&rsquo;s notice" not in html and OWN["change"] in html
    both = G.render_source_changes(_load(tmp_path, [OWN, GOOD]))
    assert both.count(SAYS_OURS) == 1 and both.count("Publisher&rsquo;s notice") == 1
    assert SAYS_OURS not in G.render_source_changes(_load(tmp_path, [GOOD]))


@pytest.mark.parametrize("patch,why", [
    ({"own": "fault", "status": "handled"}, "until it is repaired"), ({"own": "fault", "link": "https://x.org/n"}, "no publisher's"),
    ({"own": "fault", "status": "announced"}, "until it is repaired"), ({"own": "Fault"}, "`own` is"), ({"own": False}, "`own` is"), ({"own": None}, "`own` is"), ({"own": "yes"}, "`own` is"),
    ({"link": "https://x.org/n"}, "no publisher's"), ({"link": ""}, "no publisher's"), ({"effect": ""}, "required"),
    ({"sources": ["nope"]}, "not registry sources"),
])
def test_the_rules_for_an_entry_of_our_own(tmp_path, patch, why):
    with pytest.raises(SystemExit, match=why):
        _load(tmp_path, [{**OWN, **patch}])


FAULT_IS_OURS = "The fault is in the copy of this library, not at the publisher."


def test_a_fault_of_our_copy_is_not_called_a_change_that_we_made(tmp_path):
    html = G.render_source_changes(_load(tmp_path, [{**OWN, "own": "fault", "status": "in_effect"}]))
    assert FAULT_IS_OURS in html and SAYS_OURS not in html and "Publisher&rsquo;s notice" not in html
    assert FAULT_IS_OURS not in G.render_source_changes(_load(tmp_path, [OWN, GOOD]))


def test_the_notice_on_the_27_tables_of_cso_says_what_the_owner_agreed_to():
    """Word for word. When the 27 tables are loaded again, this test goes with the entry."""
    import html as h
    e, = [x for x in G.load_source_changes() if x["sources"] == ["cso"] and x.get("own") == "fault"]
    text = f'{e["change"]} {e["effect"]}'
    assert text == (
        "27 older tables of the Irish statistics office (CSO) are not complete in this library. Rows are missing in 23 of them. "
        "The name of one column is missing in all 27, so a row does not say, for example, for which age or county it is. "
        "Five tables also have wrong dates: A0209, B0209, CD820, NQQ34 and NQQ38. We plan to load the 27 tables again from CSO. "
        "Until then, please use the tables on CSO's website. The tables: A0207, A0208, A0209, B0207, B0208, B0209, B0212, C0424, "
        "C0427, C0429, C0438, CD820, E1004, E1018, E1033, E1036, E1037, E1038, E1039, E1042, E1043, E7043, NAA02, NAA03, NAA04, "
        "NQQ34, NQQ38.")
    assert len(set(e["effect"].split("The tables: ")[1].rstrip(".").split(", "))) == 27
    page = h.unescape(G.render_source_changes())
    assert e["change"] in page and e["effect"] in page and page.count(FAULT_IS_OURS) == 1


def test_without_own_the_link_of_the_publisher_is_still_required(tmp_path):
    for e in (GOOD, OWN):
        with pytest.raises(SystemExit, match="`link` is required"):
            _load(tmp_path, [{k: v for k, v in e.items() if k not in ("link", "own")}])


def test_the_default_sources_are_the_registry_and_the_discontinued_file(tmp_path):
    p = tmp_path / "sc.yaml"

    def load(sid):
        p.write_text(yaml.safe_dump({"version": 1, "entries": [{**OWN, "sources": [sid]}]}), encoding="utf-8")
        return G.load_source_changes(str(p), denylisted=set())
    assert "unctad_ciocgeaia" in G.DISCONTINUED and len(load("unctad_ciocgeaia")) == 1 and len(load("fed_board")) == 1
    with pytest.raises(SystemExit, match="not registry sources"):
        load("not_a_source")


def test_a_source_the_worker_refuses_is_not_publishable_and_not_named(tmp_path):
    with pytest.raises(SystemExit) as e:
        _load(tmp_path, [GOOD], denylisted={"fed_board"})
    assert "fed_board" not in str(e.value), "the refusal does not name the gated source"


def test_the_page_is_in_the_sitemap_list_and_linked_from_docs():
    assert ("source_changes.html", "weekly") in G.SITEMAP_EXTRA
    assert 'href="source_changes.html"' in G.render_docs()
