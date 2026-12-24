"""Every tool that writes the CSVs of a source calls csv_proof.refuse_missing before it writes: a store file that is on R2 and
not on the desktop leaves its rows out of the CSV. This test finds a tool that does not call it.

A tool that needs no check is named here, with a text of its own file that shows why. The daily pass (updater/) is not a tool:
it writes the CSVs of the ids that it just fetched."""
import ast
import os

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WRITES = {"csv_store", "put_series_csv", "_put_with_retry", "_put_with_backoff", "_put_gzip_file_with_backoff",
          "derive_and_put", "put_atomic", "put_object", "put_file", "upload_file", "upload_fileobj"}
CHECK = {"refuse_missing", "refuse_missing_for"}                       # a source, or one id
JSON = "it writes a JSON object, no CSV"
NO_CHECK = {
    "jobs/statcan_lane.py": ("it writes the CSVs of the tables that it just downloaded and merged", "getFullTableDownloadCSV"),
    "jobs/statcan_selfhost_lane.py": ("it runs after T0: the local files are the store", "R2 and D1 are never asked for."),
    "tools/derive_noaa_missing.py": ("it writes only CSVs that do not exist, and names a shard that is not here",
                                     "shard file(s) absent"),
    "tools/flowgrain_insee_melodi.py": ("it lists and reads the parquets in the published store", "reader = _blob.store_reader()"),
    "tools/flowgrain_ons_uk.py": ("it lists and reads the parquets in the published store", "reader = _blob.store_reader()"),
    "tools/idb_total_population.py": ("it reads its one store file from R2, and that file must give the served CSVs byte for byte",
                                      'remade = derive(os.path.join(out, "root_old"), old_bytes, rec["series"])'),
    "tools/repair_cnb_history.py": ("it reads the one store file of the source from R2, and refuses when a served CSV is not what a known file gives",
                                    "if not any(text == csv_text(rows, series_of(key), last) for rows in known):"),
    "tools/refresh_sec_edgar.py": ("it asks the publisher", "https://data.sec.gov/api/xbrl/companyfacts/CIK"),
    "tools/catalog_table_grain.py": ("it only lists the CSVs and writes the catalogue", "blob.csv_store().list_keys(pre)"),
    "tools/publish_local_crawl.py": ("one CSV is one local file, which it publishes too, and the CSV is compared with that file first",
                                     'if not compare(con, snap, new_csv, new_csv=True)["same"]:'),
    "tools/stat_estonia_grain_repair.py": ("it writes a local parquet", "blob.LocalBlob().put_atomic(spath, body)"),
    "tools/gen_withheld_floor.py": (JSON, 'KEY = "_aqueduct/withheld.json"'),
    "tools/withheld_list.py": (JSON, "KEY = G.KEY"),
    "tools/series_census.py": (JSON, 'KEY = "_aqueduct/stats.json"'),
    "tools/probe_csv_freshness.py": (JSON, 'BOOKMARK = "_aqueduct/csv_freshness_cursor.json"'),
}


def _calls(tree) -> set:
    return {getattr(n.func, "attr", getattr(n.func, "id", None)) for n in ast.walk(tree) if isinstance(n, ast.Call)}


def _needs_check(source: str) -> bool:
    """It uploads something, it speaks of CSVs, and it does not call the check."""
    tree = ast.parse(source)
    calls, text = _calls(tree), ast.unparse(tree)
    return bool(calls & WRITES) and ("series/" in text or ".csv" in text) and not calls & CHECK


def _files():
    for top in ("core", "jobs", "tools", "connectors"):
        for d, _subs, files in os.walk(os.path.join(ROOT, top)):
            for f in files:
                if f.endswith(".py"):
                    with open(os.path.join(d, f), encoding="utf-8-sig") as fh:
                        yield os.path.relpath(os.path.join(d, f), ROOT).replace(os.sep, "/"), fh.read()


def test_every_tool_that_writes_csvs_checks_that_no_store_file_is_missing():
    found = {f: s for f, s in _files() if _needs_check(s)}
    assert sorted(set(found) - set(NO_CHECK)) == [], (
        "these write CSVs and do not call core.csv_proof.refuse_missing before the first upload")
    assert sorted(set(NO_CHECK) - set(found)) == [], "these are named here and need no name (any more)"
    for f, (_why, shows) in NO_CHECK.items():
        assert shows in found[f], f"{f} does not show any more why it needs no check"


@pytest.mark.parametrize("line,needs", [
    ("store.put_atomic('series/x.csv', b)", True), ("blob.csv_store(b); k = 'series/'", True),
    ("refuse_missing(['x'], b, r); store.put_atomic('series/x.csv', b)", False),
    ("refuse_missing_for('x:a', b); store.put_atomic('series/x.csv', b)", False),
    ("# refuse_missing()\nstore.put_atomic('series/x.csv', b)", True), ("store.put_atomic('x.parquet', b)", False),
    ("open('series/x.csv')", False)])
def test_the_search_sees_a_new_tool(line, needs):
    assert _needs_check(line) is needs
