"""THE WITHHELD LIST (api/worker/src/withheld.ts; owner decision 2026-10-17, AR-339 Part 2) reaches every surface.

Pinned here, on the source text, so a new statement or route that forgets it fails CI:
  1. every statement exported by sql.ts is either WITHHELD-AWARE (it applies withheldExcl) or EXEMPT for a
     stated reason (finding 3: "a ratchet test should list every statement builder");
  2. catalog.ts and bundle.ts pass the withheld ids to every aware builder they call;
  3. index.ts gates .metadata.json and .csv with isWithheld BEFORE handleMetadata / auth, in route() AND in
     forwardRoute() (finding 1), and keys the /v1/catalog and /v1/stats caches with the list's tag (finding 6);
  4. the compiled-in floor is what api/worker/withheld.json gives (finding 5).
"""
from __future__ import annotations

import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "api", "worker", "src")

AWARE = {
    "searchFtsSql", "searchBareCodeSql", "browseAllSql", "browseAllIdsSql",
    "searchIdPrefixSql", "searchIdPrefixCountSql",
    "searchFtsSourceSql", "searchFtsSourceRangeSql", "searchSmallSourceSql", "searchPartsSourceSql", "searchRowsByIdsSql",
    "searchEndDatesSql",
    "browseSourceSql", "browseSourceVisibleCountSql", "seriesIdsForSourceSql",
}
EXEMPT = {
    "SELECT_SERIES": "one row by exact id: the routes gate the id before or after it (metadata/csv/bundle)",
    "SELECT_SOURCE": "a source row, names no series",
    "SELECT_LICENSE": "a licence row",
    "SELECT_SOURCES": "the source list; carries no series id and no per-series count",
    "SELECT_SOURCE_JOINED": "one source row",
    "BROWSE_SOURCE": "kept for callers/tests wanting the un-scoped shape; no handler prepares it",
    "BROWSE_SOURCE_COUNT_CACHED": "source_counts; the handler subtracts withheldPresentCountSql's count",
    "BROWSE_SOURCE_COUNT": "the live fallback count; the handler subtracts withheldPresentCountSql's count",
    "BROWSE_ALL_COUNT_CACHED": "source_counts; the handler subtracts withheldPresentCountSql's count (finding 3)",
    "SERVED_CARVEOUT_SOURCES": "a list of source ids, names no series",
    "SERIES_IDS_FOR_SOURCE": "kept for callers/tests; no handler prepares it",
    "LAST_UPDATES": "unit grain (state tables), no series id",
    "UNIT_STATE_FOR_SOURCE": "unit grain",
    "unitFreshnessSql": "unit grain (state tables), no series id",
    "FTS_LAYOUT": "where each source sits in the index; its ids stay inside the worker (catalog.ts sourceRuns)",
    "LAYOUT_PROBES": "a number",
    "FIRST_ID": "the first key of a database, compared inside the worker only",
    "carveoutExcl": "a fragment builder",
    "hasCarveouts": "a predicate",
    "withheldExcl": "THE fragment builder itself",
    "withheldPresentCountSql": "the count the handlers subtract (PK lookups of the withheld ids)",
}


def _code(path: str) -> str:
    src = open(path, encoding="utf-8").read()
    src = re.sub(r"/\*.*?\*/", "", src, flags=re.S)
    return re.sub(r"//.*", "", src)


def _fn_body(code: str, name: str) -> str:
    i = code.index(f"function {name}(")
    rest = code[i:]
    j = rest.find("\n}")
    return rest[: j if j > 0 else len(rest)]


def test_every_sql_export_is_classified():
    code = _code(os.path.join(SRC, "sql.ts"))
    exported = set(re.findall(r"^export (?:const|function) (\w+)", code, flags=re.M))
    unknown = exported - AWARE - set(EXEMPT)
    assert not unknown, (f"sql.ts exports {sorted(unknown)} that are neither withheld-aware nor exempt: add "
                         f"withheldExcl to the statement, or an EXEMPT entry saying why it cannot name a series")
    gone = (AWARE | set(EXEMPT)) - exported
    assert not gone, f"classified but no longer exported (update this guard): {sorted(gone)}"
    for name in AWARE:
        body = _fn_body(code, name)
        # the range form is the same statement with one more condition, so it may delegate to it
        delegates = name == "searchFtsSourceRangeSql" and "searchFtsSourceSql(source, withheld)" in body
        assert "withheldExcl(" in body or delegates, f"{name} is listed as aware but does not apply withheldExcl"


GLOBAL = ("searchFtsSql", "searchBareCodeSql", "browseAllSql", "browseAllIdsSql")
# What a call site must pass (AR-341 finding 6: "non-empty" let `[]` through - mutants M16, M17, M30 survived)
GLOBAL_ARG = re.compile(r"^whAll$")
SCOPED_ARG = re.compile(r"^(src|source)\s*,\s*(whSrc|forSource\(withheld,\s*(src|source)\))(\s*,\s*parts\.length)?$")


def test_handlers_pass_the_withheld_ids_to_every_aware_builder():
    calls = 0
    # ONE named exception: browseAllCounts counts each carve-out source WITH its withheld rows, because its caller
    # subtracts every withheld id (whAll) from the whole total. Passing them there too would subtract them twice.
    counts_fn = _fn_body(_code(os.path.join(SRC, "catalog.ts")), "browseAllCounts")
    assert counts_fn.count("browseSourceVisibleCountSql(src)") == 1 and counts_fn.count("Sql(") == 1, counts_fn
    for f in ("catalog.ts", "bundle.ts"):
        code = _code(os.path.join(SRC, f)).replace(counts_fn, "")
        for name in AWARE:
            for m in re.finditer(rf"\b{name}\(([^()]*(?:\([^()]*\)[^()]*)*)\)", code):
                args = " ".join(m.group(1).split())
                calls += 1
                rule = GLOBAL_ARG if name in GLOBAL else SCOPED_ARG
                assert rule.fullmatch(args), (f"{f}: {name}({args}) - a call site must pass the withheld ids it was "
                                              f"given (whAll globally; whSrc or forSource(withheld, src) scoped)")
    assert calls >= 17, f"only {calls} aware call sites found - the pattern no longer sees them"
    cat = _code(os.path.join(SRC, "catalog.ts"))
    # ...and the names mean what they say
    assert "const whAll = [...withheld.ids].sort();" in cat, "whAll must be every withheld id"
    assert "const whSrc = src ? forSource(withheld, src) : [];" in cat, "whSrc must be the source's withheld ids"
    sites = 0
    for m in re.finditer(r"(?<!function )\bpresentCount\(([^()]*(?:\([^()]*\)[^()]*)*)\)", cat):
        sites += 1
        a = [x.strip() for x in m.group(1).split(",")]
        assert len(a) == 4 and a[1] in ("whAll", "whSrc") and a[2] == "withheld", f"presentCount({m.group(1)})"
    assert sites == 4, f"{sites} presentCount call sites in catalog.ts (expected 4: cached, live fallback, 2 global)"
    assert "isWithheld(withheld" in cat, "catalog.ts dropped its belt-and-suspenders filter"
    for const in ("SEARCH_FTS", "SEARCH_LIKE", "BROWSE_ALL)"):
        assert f"prepare({const}" not in cat, f"catalog.ts prepares the removed unaware constant {const}"


def _between(code: str, start: str, end: str) -> str:
    i = code.index(start)
    return code[i: code.index(end, i)]


def test_index_gates_series_routes_before_metadata_and_auth_in_both_modes():
    idx = _code(os.path.join(SRC, "index.ts"))
    route = _between(idx, "async function route(", "async function forwardRoute(")
    meta = _between(route, 'tail.endsWith(".metadata.json")', 'tail.endsWith(".csv")')
    assert meta.index("isWithheld(") < meta.index("handleMetadata("), "metadata is described before the gate"
    csv = _between(route, 'if (tail.endsWith(".csv")) {', "return json(\n")
    assert csv.index("isWithheld(") < csv.index("requireDownloadAuth("), "the csv gate must run BEFORE auth"
    # the answer can be wrapped, for example by withDataWarning(...): what counts is that the gate comes first
    local = re.search(r"if \(local\) return (?:\w+\()?await handleSeriesCsv\(", csv)
    assert local, "the origin route is not where this test looks"
    assert csv.index("isWithheld(") < local.start(), "the origin too"
    fwd = idx[idx.index("async function forwardRoute("):]
    fwd = fwd[: fwd.index("\n}")]
    assert "isWithheld(await originWithheld(" in fwd, "the forwarding edge must read the ORIGIN's list"
    assert fwd.index("isWithheld(") < fwd.index("requireDownloadAuth("), "edge: withheld before auth (finding 1)"
    assert "keyWithWithheld(cacheKey(request)" in fwd, "edge cache key for catalog/stats lacks the list's tag"
    assert "keyWithWithheld(new Request(url.toString()" in route, "cloud cache keys lack the list's tag"
    assert route.count("keyWithWithheld(") == 2, "one for /v1/catalog, one for /v1/stats"


def test_the_floor_is_the_committed_list():
    r = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "gen_withheld_floor.py"), "--check"],
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr


def test_the_floor_check_can_fail(tmp_path, monkeypatch):
    """Planted positive: a floor that is NOT what the JSON gives must be reported stale."""
    sys.path.insert(0, os.path.join(ROOT, "tools"))
    import gen_withheld_floor as G
    ts = tmp_path / "withheldFloor.ts"
    ts.write_text(G.render(["insee_melodi:STALE"]), encoding="utf-8")
    monkeypatch.setattr(G, "TS_PATH", str(ts))
    assert G.main(["--check"]) == 1


def test_the_list_validates_with_the_workers_own_rule():
    sys.path.insert(0, os.path.join(ROOT, "tools"))
    import json
    import gen_withheld_floor as G
    ids = G.validate(json.load(open(G.JSON_PATH, encoding="utf-8")))
    assert ids and all(G.ID_RE.fullmatch(i) for i in ids)
    for bad in ({"version": 2, "ids": {}}, {"version": 1, "ids": {"x'y:z": {"until": "complete"}}},
                {"version": 1, "ids": {"insee_melodi:A": {"until": "later"}}}):
        try:
            G.validate(bad)
        except SystemExit:
            continue
        raise AssertionError(f"accepted {bad}")


def test_the_router_lets_the_edges_own_list_read_through():
    """The edge fetches /v1/withheld from the origin through the workstation's router; a router that refused it
    would leave the edge on its floor for ever after T0 (finding 1)."""
    sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
    import router
    assert router.forwardable("/v1/withheld")
    assert not router.forwardable("/v1/withheld/x") and not router.forwardable("/v1/withheldx")


def test_a_closed_source_is_closed_on_every_scoped_surface():
    """AR-341 finding 2: while the floor applies, its sources are withheld WHOLE (src/withheld.ts isWithheld checks
    `closed`); the scoped catalogue branch and the bundle enumeration must consult it before any SQL."""
    wh = _code(os.path.join(SRC, "withheld.ts"))
    assert "w.ids.has(id) || w.closed.has(sourceOfId(id))" in wh, "isWithheld must honour a closed source"
    assert "closed: new Set(WITHHELD_FLOOR.map(sourceOfId))" in wh, "the floor must close its sources"
    cat = _code(os.path.join(SRC, "catalog.ts"))
    assert cat.index("if (src && isSourceClosed(withheld, src))") < cat.index("= await scopedSearch("), "catalog"
    bun = _code(os.path.join(SRC, "bundle.ts"))
    assert bun.index("isSourceClosed(withheld, source)") < bun.index("seriesIdsForSourceSql("), "bundle"
    idx = _code(os.path.join(SRC, "index.ts"))
    assert idx.count("presentCount(env.CATALOG, ids, statsW,") == 1 and \
        idx.count("presentCount(env.CATALOG_CLIMATE, ids, statsW,") == 1, "stats: memoised on the list it loaded"
