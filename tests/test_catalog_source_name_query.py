"""A query that IS a source id must resolve to that source, not depend on the FTS index.

`api/worker/src/catalog.ts` decides whether FTS answered a query with:

    if (results.length > 0) { ...; ftsOk = true; }

which means "FTS returned something", not "FTS answered THIS query". Unscoped, the MATCH runs
against every source at once, so one unrelated hit anywhere suppresses the LIKE fallback for
the whole query.

Measured on live D1 before the fix:

    SELECT COUNT(*) FROM series_fts f JOIN series s ON s.series_id=f.series_id
     WHERE series_fts MATCH 'wid' AND s.source_id<>'wid';      -> 10   (all unctad_rfia)

    GET /v1/catalog?q=wid&limit=5  ->  total=7,395,601

7,395,601 = wid's 7,395,591 code-as-title rows + those 10. The query only looked correct
because wid's search index still held four copies of every series with the raw code stored in
the indexed `title` column. Deduplicating that index — which is wanted, it is 7.4M surplus rows
in a database at 8.35 GB against a hard 10 GB ceiling — would have left `MATCH 'wid'` returning
those 10 unctad_rfia rows, `results.length > 0`, `ftsOk = true`, the fallback never running, and
`q=wid` answering with total=10 and ZERO wid series.

That is not a property of wid. Every source's own name token is searchable precisely because its
code-as-title rows spell it, so the same trap sits under `q=cepii_gravity` and `q=imf_ifs`.

The fix resolves an exact source-id match to that source up front, before either search path.
It is also the cheapest branch — the PK-range browse rather than a leading-wildcard
`series_id LIKE '%...%'` scan over millions of rows.

These tests read the shipped source, because the defect is a property of the code path, not of
anything a unit under test can be handed. Same approach as
`test_sync_catalog_d1_fts_idempotent.py::test_the_shipped_source_deletes_before_inserting`.
"""
from __future__ import annotations

import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CATALOG_TS = os.path.join(ROOT, "api", "worker", "src", "catalog.ts")


def _src() -> str:
    with open(CATALOG_TS, encoding="utf-8") as fh:
        return fh.read()


# THE ANCHOR MOVED 2026-09-17, AND THE PROPERTY GREW.
#
# These tests used to pin the literal `supportedSources(env).has(cand)`. The promotion now reads
# `promotesToSourceBrowse(cand, supportedSources(env))`, a predicate in denylist.ts that answers
# the allowlist OR the denylist. The reason is in that function's own docstring: while the
# promotion tested the allowlist alone, a GATED id that is also absent from it never promoted,
# never reached the 451 a few lines below, and fell into the search path — where MATCH finds
# nothing, `ftsOk` stays false, and the `%token%` LIKE fallback scans both databases (~24.2M
# rows, 40-65 s) to return a 200 with an empty body, which the edge then caches for six hours.
#
# So every assertion below still tests what it always tested, against the new call form, and one
# of them now also tests the half that was missing.
_RESOLVE = "promotesToSourceBrowse(cand,"


def test_an_exact_source_id_query_is_resolved_to_that_source():
    s = _src()
    assert _RESOLVE in s, (
        "catalog.ts no longer resolves a q= that is a source id; q=wid will fall back to "
        "whatever the FTS index happens to contain")
    assert "supportedSources(env)" in s, (
        "the allowlist half of the promotion is gone; a supported source's own id would stop "
        "resolving to its browse")


def test_the_promotion_covers_gated_ids_too_so_they_reach_the_451():
    """The half added 2026-09-17: a gated id must PROMOTE, because only a promoted id reaches
    the redistribution gate. Tested where the predicate lives, so this cannot pass on a
    catalog.ts that calls something else of the same name."""
    deny_ts = os.path.join(ROOT, "api", "worker", "src", "denylist.ts")
    with open(deny_ts, encoding="utf-8") as fh:
        d = fh.read()
    m = re.search(r"export function promotesToSourceBrowse\([^)]*\)[^{]*\{(.*?)\n\}", d, re.S)
    assert m, "promotesToSourceBrowse is not defined in denylist.ts"
    # STRIP COMMENTS FIRST (R329/R347). Commenting the denylist half out leaves the literal
    # sitting in a `//` comment, where a bare substring test still finds it and reports a pass —
    # which is exactly how this check would have missed the change it exists to catch.
    body = re.sub(r"//.*", "", m.group(1))
    assert body.strip(), "the function body is empty after stripping comments — nothing to test"
    assert "NON_REDISTRIBUTABLE.has(cand)" in body, (
        "the promotion no longer consults the denylist, so `?q=<gated id>` stops reaching the "
        "451 and falls into the LIKE fallback: an expensive, cached 200 with an empty body "
        "where the honest answer is a free refusal")
    assert "supported.has(cand)" in body, (
        "the promotion no longer consults the allowlist passed in by the caller")


def test_the_resolution_happens_before_the_search_paths():
    """Order is the whole point — after the MATCH it would be dead code."""
    s = _src()
    i_resolve = s.index(_RESOLVE)
    i_fts = s.index("searchFtsSql")
    # the import line also mentions searchFtsSql, so measure against its USE
    i_fts_use = s.index("prepare(searchFtsSql(")
    assert i_resolve < i_fts_use, (
        "the source-id resolution must run BEFORE the FTS path, or the ftsOk gate wins first")
    assert i_fts > 0


def test_the_resolution_does_not_fire_when_source_was_given_explicitly():
    """?q=wid&source=bea must stay a real search inside bea, not become a wid browse."""
    s = _src()
    m = re.search(r"if \(q && q\.trim\(\) && !src\) \{", s)
    assert m, "the guard must require that no explicit ?source= was supplied (!src)"


def test_the_matched_query_is_cleared_so_it_is_a_browse_not_a_self_match():
    """Leaving q set would run MATCH 'wid' AND source_id='wid' — which the dedup empties."""
    s = _src()
    i = s.index(_RESOLVE)
    window = s[i:i + 400]
    assert re.search(r"\bq\s*=\s*null", window), (
        "q must be cleared once it has been resolved to a source, or the request still "
        "depends on the source's own name being present in the FTS index")


def test_the_denylist_gate_still_runs_after_resolution():
    """A gated source named in q= must get the honest 451, not a silent browse."""
    s = _src()
    i_resolve = s.index(_RESOLVE)
    i_deny = s.index("NON_REDISTRIBUTABLE.has(src)")
    assert i_resolve < i_deny, (
        "resolution must precede the redistribution gate so q=<gated source> is refused, "
        "not served")


def test_the_ftsok_gate_judges_the_sql_not_the_sliced_page():
    """R346/R414 control, REWRITTEN 2026-09-03 because the gate was tightened on purpose.

    It used to assert `results.length > 0` was still present, with a docstring saying a
    tightening would be "a prompt to re-read, not a defect". This is that re-read.

    `results` is the POST-SLICE page in the global branch and the LIMIT/OFFSET page in the
    source-scoped one. So paging past the last page of a SUCCESSFUL search made `ftsOk` false
    and re-ran the whole query through the LIKE fallback - a full scan of both databases
    (~24.2M rows, 40-65 s) that reports a DIFFERENT `total`, because LIKE and MATCH match
    different things. Reproduced live before the fix:

        /v1/catalog?source=bls&q=employment             -> total=2
        /v1/catalog?source=bls&q=employment&offset=99   -> total=4

    A crawler paging a search that WORKED triggered it on every query. The gate now reads the
    SQL's own answer, never the page.

    RE-READ 2026-12-23: the `ftsOk` flag and `merged.length > 0` are gone. The global branch
    reads the whole list of matches (as far as the walk goes), and tries its next step only when it is empty. An
    empty page of a search that has matches therefore keeps its engine and its total. What the
    service answers is tested in api/worker/test/catalogSearchBounded.test.ts ("a complete
    search answers an empty page with its total"); this test holds the form of the gate.
    """
    s = _src()
    i = s.index("const runFts = async")
    branch = s[i:s.index("} else if (src) {", i)]
    assert "total = all.length;" in branch and "const want = " in branch, (
        "the total of a global search no longer comes from the whole list of matches, before the page is cut")
    assert branch.count("if (total === 0) {") == 2, (
        "each later step of a global search must be gated on the list of matches being empty")
    assert not re.search(r"if \([^)\n]*(?:results|merged)\.length", branch), (
        "a step of a global search is gated on the page again; a zero-length PAGE of a "
        "successful search would change the engine and the total")
    # The CODE form, not the words. Three comments in catalog.ts still quote the old gate in
    # order to explain why it changed, and asserting on the bare string matched those - the
    # same grep-versus-code confusion R673 records, made while writing the test that records it.
    assert "if (results.length > 0)" not in s, (
        "the post-slice gate is back - paging past the last page will switch engines and "
        "report a different total for the same query")
