"""EVERY catalogue writer's entry holds the single-writer lock when it writes - measured by RUNNING it (R1194).

R1192 and then R1194: two writer batches were committed with "tests pass" as the evidence while no test
executed a changed line; 9 of 12 mutants in the second batch survived (a lock on the wrong argv slice, a
dry run opening read-write, a lock moved into dead code, a script locking after its open ...). A static
ratchet only matches the shapes it was written for (R1194 finding 3). So this file RUNS each writer's
entry, after a simulated T0, with the parts that need data stubbed out:

  * a file with an `if __name__ == "__main__":` block: the module is imported (not as __main__), then that
    block's own code is executed with `main` replaced by a probe that records whether THIS process holds
    the lock. In a write mode the probe must see the lock; in a dry run it must not.
  * a top-level script (write_session_for_process): run as __main__ with catalog_path.connect replaced by a
    probe that records the lock and stops the script - the lock must already be held at its open.

What is RUN is the ENTRY: every writer's __main__ block (or top-level script) runs, with main() replaced by
the probe. main() itself runs only for the few writers in the open-mode tests below; the rest of main() is
covered by the structural rules (the lock first, around every main() call; no rebinding of catalog_path;
every plain open marked) - R1203 found "every writer is RUN" overstated.

The writer list is DISCOVERED (every file that opens the catalogue for write through core.catalog_path) and
then compared with EXPECTED_WRITERS: a new writer fails that test until it is added there (one line) and,
if it needs arguments, to ARGS."""
import ast
import os
import runpy
import sys

import pytest

from core import catalog_path as cp
from core import cutover

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tests"))
import _repo_walk  # noqa: E402

# argv (after the program name) for a WRITE run and, where the tool has one, a DRY run.
ARGS = {
    "tools/catalog_complete.py": {"write": ["some_source"]},
    "tools/catalog_penn_world_table.py": {"write": ["--apply"], "dry": ["--dry-run"]},
    "core/broaden_catalog.py": {"write": [], "dry": ["--dry-run"]},
    "tools/catalog_pxweb_flowgrain.py": {"write": [], "dry": ["--dry-run"]},
    "tools/catalog_who_api.py": {"write": ["who_sdg"], "dry": ["who_sdg", "--dry-run"]},
    "tools/clean_catalogue_titles.py": {"write": ["--apply"], "dry": []},
    "tools/statcan_new_cubes.py": {"write": ["--apply"], "dry": []},
    "tools/fix_statcan_frequency.py": {"write": ["--apply"], "dry": []},
    "tools/sync_source_rows_d1_to_local.py": {"write": ["--source", "zz", "--apply"], "dry": ["--source", "zz"]},
    "tools/flowgrain_insee_melodi.py": {"write": ["--catalog"], "dry": ["--dry-run"]},
    "tools/flowgrain_ons_uk.py": {"write": ["--catalog"], "dry": ["--dry-run"]},
    "tools/delist_timeless_tables.py": {"write": ["--apply"], "dry": []},
    "tools/apply_series_names.py": {"write": ["--apply"], "dry": ["--measure"]},
    "tools/repair_source_citations.py": {"write": ["--apply"], "dry": []},
    "tools/refresh_flowgrain_dates.py": {"write": ["--source", "zz", "--apply"], "dry": ["--source", "zz", "--dry-run"]},
    "core/coverage_dates.py": {"write": ["--apply"], "dry": ["--dry-run"]},
    "tools/repair_catalogue_dates.py": {"write": ["--plan", "p", "--apply"], "dry": ["--plan", "p"]},
    "tools/selfhost/reconcile_catalogue.py": {"write": ["apply", "--out", "o", "--plan", "p", "--plan-sha", "s",
                                                        "--fts-measure", "m"],
                                              "dry": ["classify", "--out", "o", "--snapshot-dir", "d"]},
}


def _is_write_open(n) -> bool:
    if not (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
            and n.func.attr in ("connect", "connect_path") and ast.unparse(n.func.value).endswith("catalog_path")):
        return False
    w = next((k.value for k in n.keywords if k.arg == "write"), None)
    return w is not None and not (isinstance(w, ast.Constant) and w.value is False)


def _writers():
    out = []
    for rel, p in _repo_walk.code_files((".py",), ROOT):
        if rel == "core/catalog_path.py":
            continue
        tree = _repo_walk.parse_code(p)              # utf-8-sig; a file that does not parse fails (R1209)
        if any(_is_write_open(n) for n in ast.walk(tree)):
            mains = [n for n in tree.body if isinstance(n, ast.If) and "__main__" in ast.unparse(n.test)]
            out.append((rel, p, mains[0] if mains else None))
    return sorted(out, key=lambda t: t[0])


WRITERS = _writers()


@pytest.fixture
def t0(tmp_path, monkeypatch):
    # a writer's main() may os.environ.setdefault("AQUEDUCT_BACKEND", "r2") before its open (catalog_complete
    # does); monkeypatch restores the variable afterwards, or every later test in the run sees the R2 backend
    # (setenv first: delenv of an ABSENT variable records nothing, so nothing would be restored)
    monkeypatch.setenv("AQUEDUCT_BACKEND", "unset-by-test")
    monkeypatch.delenv("AQUEDUCT_BACKEND")
    db = tmp_path / "catalog.db"
    db.write_bytes(b"")
    monkeypatch.setattr(cp, "CHECKOUT_PATH", str(db))
    monkeypatch.setattr(cp, "BUILD_PATH", str(db))
    monkeypatch.setattr(cp, "LOCK_PATH", str(tmp_path / "state" / "writer.lock"))
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    (tmp_path / "CUTOVER").write_text("")
    return tmp_path


def _load(rel, path):
    name = "_writer_under_test_" + rel.replace("/", "_").replace(".", "_")
    import importlib.util
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _run_main_block(rel, path, block, argv, monkeypatch):
    """Execute the file's __main__ block with main() replaced by a lock probe. Returns what the probe saw."""
    m = _load(rel, path)
    seen = []

    def probe(*a, **k):
        seen.append(cp._held is not None)
        return 0
    g = dict(vars(m))
    g["main"] = probe
    monkeypatch.setattr(sys, "argv", [path] + list(argv))
    code = compile(ast.Module(body=block.body, type_ignores=[]), path, "exec")
    try:
        exec(code, g)                                          # noqa: S102 - the file's own __main__ code
    except SystemExit:
        pass
    assert cp._held is None, f"{rel}: the lock is still held after its entry returned"
    return seen


# THE COMMITTED SET (R1199): a floor of ">= 49" stopped protecting the moment a 50th writer arrived, and a
# writer whose open turned read-only - or became a from-import - left discovery silently. Now the set is
# exact: a file that leaves it or joins it is a deliberate edit here.
EXPECTED_WRITERS = {
    "core/apply_title_wave.py", "core/broaden_catalog.py", "core/build_series_metadata.py",
    "tools/_cat_bea.py", "tools/_cat_biotrademerch.py", "tools/_cat_critmin.py", "tools/_cat_efw.py",
    "tools/_cat_nonplastic.py", "tools/_cat_tradefoodcatbyproc.py", "tools/_cat_tradefoodprocbycat.py",
    "tools/_cat_tradeservcatbypartner.py", "tools/apply_license_class.py", "tools/catalog_census_tables.py",
    "tools/catalog_cepii_baci.py", "tools/catalog_complete.py", "tools/catalog_dip_tables.py",
    "tools/clean_catalogue_titles.py",
    "tools/catalog_eia_tables.py", "tools/catalog_fdic.py", "tools/catalog_fed_board.py", "tools/catalog_fhfa.py",
    "tools/catalog_ilostat_indicators.py", "tools/catalog_imf_direct.py", "tools/catalog_imts_tables.py",
    "tools/catalog_istat_flows.py", "tools/catalog_mfs_tables.py", "tools/catalog_noaa.py",
    "tools/catalog_penn_world_table.py", "tools/catalog_pip_tables.py", "tools/catalog_pxweb_flowgrain.py",
    "tools/catalog_statcan_tables.py", "tools/catalog_table_grain.py", "tools/catalog_unsdg_flows.py",
    "tools/catalog_usda_tables.py", "tools/catalog_whr.py", "tools/catalog_who_api.py",
    "tools/catalog_worldbank_esg_gaps.py", "tools/enrich_sec_edgar_tickers.py",   # joined 2026-09-24 (plan step 1)
    "tools/statcan_new_cubes.py",                                                  # joined 2026-10-17
    "tools/fix_statcan_frequency.py",                                              # joined 2026-10-18 (R1615)
    "tools/rekey_fao_series.py", "tools/title_bea_from_api.py",
    "tools/title_damodaran_margins.py", "tools/title_eia_eba_all.py", "tools/title_eia_nuclear_status.py",
    "tools/title_idb_from_ckan.py", "tools/title_noaa_from_siblings.py", "tools/title_rba_from_csv.py",
    "tools/title_riksbank_fx.py", "tools/title_unctad_span_variants.py", "tools/title_unesco_dem_wb_codes.py",
    "tools/title_unhcr_from_siblings.py", "tools/title_vdem_from_codebook.py",
    "tools/refresh_sec_edgar.py",                                                  # joined 2026-11-16 (t0_ready)
    "tools/sync_source_rows_d1_to_local.py",                                       # joined 2026-11-17 (t0_ready)
    "core/catalog.py",                                       # joined 2026-11-17 (t0_ready): a LIBRARY writer, below
    "tools/flowgrain_insee_melodi.py", "tools/flowgrain_ons_uk.py",
    "tools/delist_timeless_tables.py",                                             # joined 2026-11-17 (t0_ready)
    "core/backfill_coverage.py", "pipeline/title_bea.py", "tools/apply_series_names.py",
    "tools/repair_source_citations.py",                                            # joined 2026-12-23 (T0 B41)
    "tools/refresh_flowgrain_dates.py",                                            # joined 2026-11-17 (t0_ready)
    "tools/selfhost/reconcile_catalogue.py",                                       # joined 2026-11-28 (T0 B24)
    "tools/selfhost/r888_licence_sweep.py",                                        # joined 2026-11-28 (B32)
    "tools/selfhost/r888_licence_rename.py",                                       # joined 2026-11-28 (B35)
    "core/coverage_dates.py",                                                      # joined 2026-12-23 (F7)
    "tools/repair_catalogue_dates.py",                                             # joined 2026-12-23 (F7)
    "updater/catalogue_marks.py",                            # joined 2026-12-24: the no_values mark of a derive
}

# Writers whose entry must NOT hold the lock for the whole run, each with the premise that makes it safe pinned
# by test_the_lock_inside_main_premise below. tools/refresh_sec_edgar.py: its daily run spends most of its time
# fetching SEC, and writer_lock() refuses at once rather than waiting - a lock around main() would refuse the
# updater for the whole fetch. So it WAITS for the lock and holds it only around its writes (_waiting_writer_lock
# in _refresh_local); after T0 its other write roads (--respan, and the pre-T0 R2 path) are refused before any
# open, and connect_path(write=True) refuses any write without the lock.
# tools/selfhost/r888_licence_sweep.py (B32): its live write (--apply / --vacuum --live) runs at the named step S4d,
# BEFORE the CUTOVER flag, where write_session() takes no lock - so it takes catalog_path.writer_lock() itself,
# around exactly those writes, before and after T0; its other modes only read (mode=ro), and its proof-copy
# writes are refused after T0 (resolve_target). A lock around main() would make that writer_lock() call fail
# ("already held") after T0. Premise pinned by test_the_b32_lock_inside_main_premise below.
# tools/selfhost/r888_licence_rename.py (B35): the same premise as B32 - its live write (--apply --live, S4d part 2,
# before the flag) takes catalog_path.writer_lock() itself around exactly that write; --list and --receipt only read a
# COPY (mode=ro&immutable=1); a proof-copy --apply is refused after T0 (B32's resolve_target). Pinned by
# test_the_b35_lock_inside_main_premise below.
LOCK_INSIDE_MAIN = {"tools/refresh_sec_edgar.py", "tools/selfhost/r888_licence_sweep.py",
                    "tools/selfhost/r888_licence_rename.py"}

# A writer that the updater IMPORTS: no __main__ block and no script body, so the two script tests below do not fit it. Its
# function takes write_session() itself, around its open, its write and its commit. It is no LIBRARY writer: those take no
# lock, and their importers refuse after T0. {writer: the only files that may import it}. The rules are pinned by the
# test_the_lock_inside_function_* tests below.
LOCK_INSIDE_FUNCTION = {"updater/catalogue_marks.py": {"updater/orchestrate.py", "tools/year_files.py"}}


# LIBRARY writers: a module (no __main__ block, no script body) whose FUNCTION opens the catalogue for write for
# whoever imports it. It cannot take the lock itself (a library holding the machine-wide lock until the process
# exits would block the updater; a lock inside connect() would be let go before the caller writes).
# core/catalog.py's importers are RETIRED legacy scripts (UPDATER_BUILD_PLAN D-1; nothing schedules them) whose
# writes would damage the live build after T0 - upsert_source drops terms_url, rebuild_fts rewrites the WHOLE
# series_fts (review AR-281 C281-3). So each importer REFUSES AT ENTRY after T0, before any read and before any
# lock, rather than becoming a lock-holding writer: the first statement of its __main__ block, or, for a
# top-level script, a top-level statement before anything but imports, path set-up and constants.
# DISCOVERY IS STATIC (C281-1): it sees `from core import catalog`, `import core.catalog`, `from core.catalog
# import ...`, a relative `from . import catalog` in core/ and a plain `import catalog` anywhere - not an
# importlib call or a transitive caller. Those are the early warning. THE GUARD is connect_path refusing an
# unlocked write to the build after T0, which test_the_library_writer_premise RUNS.
# core/apply_stage0b.py and core/build_registry.py left this set in B34: they refuse BEFORE and after T0 and no
# longer import the library at all (tests/test_legacy_seeders_refuse.py).
LIBRARY_WRITERS = {
    "core/catalog.py": {"jobs/ingest_eurostat.py", "jobs/ingest_sec_edgar.py", "jobs/run_connector.py"},
}


def _imports_core_catalog(rel, tree) -> bool:
    for n in ast.walk(tree):
        if isinstance(n, ast.ImportFrom) and n.module == "core" and not n.level \
                and any(a.name == "catalog" for a in n.names):
            return True
        if isinstance(n, ast.ImportFrom) and n.module == "core.catalog":
            return True
        if isinstance(n, ast.Import) and any(a.name in ("core.catalog", "catalog") for a in n.names):
            return True                                        # plain `import catalog` (core/ on the path)
        if isinstance(n, ast.ImportFrom) and n.module == "catalog" and not n.level:
            return True
        if rel.startswith("core/") and isinstance(n, ast.ImportFrom) and n.level == 1 \
                and (n.module == "catalog" or (n.module is None and any(a.name == "catalog" for a in n.names))):
            return True                                        # `from . import catalog` / `from .catalog import`
    return False


def _library_importers():
    out = set()
    for rel, p in _repo_walk.code_files((".py",), ROOT):
        if rel in LIBRARY_WRITERS:
            continue
        if _imports_core_catalog(rel, _repo_walk.parse_code(p)):
            out.add(rel)
    return out


def _is_refusal(stmt) -> bool:
    return (isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Call)
            and ast.unparse(stmt.value.func) == "cutover.refuse_if_cut_over")


def _quiet(stmt) -> bool:
    """A top-level statement that reads, writes or opens nothing: an import, the docstring, sys.path set-up, or an
    assignment whose only calls are os.path.*, re.compile or len (ROOT = os.path.dirname(...), a regex constant,
    OUT = sys.argv[1] if len(sys.argv) > 1 else ...)."""
    if isinstance(stmt, (ast.Import, ast.ImportFrom)):
        return True
    if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant):
        return True
    calls = [ast.unparse(c.func) for c in ast.walk(stmt) if isinstance(c, ast.Call)]
    if isinstance(stmt, ast.Expr) and calls and calls[0] == "sys.path.insert":
        return all(c == "sys.path.insert" or c.startswith("os.path.") for c in calls)
    return isinstance(stmt, ast.Assign) and all(c.startswith("os.path.") or c in ("re.compile", "len") for c in calls)


def _calls_are_pure(nodes) -> bool:
    return all(ast.unparse(c.func).startswith("os.path.") or ast.unparse(c.func) in ("re.compile", "len")
               for x in nodes if x is not None for c in ast.walk(x) if isinstance(c, ast.Call))


def _quiet_def(stmt) -> bool:
    """A def or class whose load-time parts do nothing: no call (other than the pure ones) in its decorators,
    default arguments or annotations; for a class also its bases and keywords, and every body statement quiet
    (or itself a quiet def, or `pass`)."""
    if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
        a = stmt.args
        anns = [x.annotation for x in a.posonlyargs + a.args + a.kwonlyargs + [a.vararg, a.kwarg] if x is not None]
        return _calls_are_pure(stmt.decorator_list + a.defaults + a.kw_defaults + anns + [stmt.returns])
    if isinstance(stmt, ast.ClassDef):
        return (_calls_are_pure(stmt.decorator_list + stmt.bases + [k.value for k in stmt.keywords])
                and all(isinstance(s, ast.Pass) or _quiet(s) or _quiet_def(s) for s in stmt.body))
    return False


def _entry_refuses_after_t0(tree) -> bool:
    mains = [n for n in tree.body if isinstance(n, ast.If) and "__main__" in ast.unparse(n.test)]
    if mains:
        # the refusal is the block's first statement, AND nothing above it does anything when the module is
        # loaded (review AR-281 C281-4: a module-level makedirs, logging file or touch ran before the refusal)
        # a def or class counts too: its decorators, default arguments and annotations, and a class's bases and
        # body, run when the module loads (review AR-284 C284-1, P1-P6)
        above = [s for s in tree.body if s is not mains[0]]
        return bool(mains[0].body) and _is_refusal(mains[0].body[0]) and all(_quiet(s) or _quiet_def(s) for s in above)
    for s in tree.body:
        if _is_refusal(s):
            return True
        if not _quiet(s):
            return False
    return False


def test_every_library_writer_s_importer_refuses_at_entry_after_t0():
    want = set().union(*LIBRARY_WRITERS.values())
    found = _library_importers()
    assert found == want, (f"importers of a library writer changed - joined: {sorted(found - want)}; left: "
                           f"{sorted(want - found)}. A new importer must refuse at entry after T0 (or be reviewed "
                           f"as a writer of the live build), then join here")
    bad = [rel for rel in sorted(found) if not _entry_refuses_after_t0(_repo_walk.parse_code(os.path.join(ROOT, rel)))]
    assert not bad, f"these importers of a library writer do not refuse at their entry after T0: {bad}"


def test_the_library_importer_rule_can_fail():
    R = 'cutover.refuse_if_cut_over("x")\n'
    for code in ('if __name__ == "__main__":\n    main()\n',
                 'if __name__ == "__main__":\n    main()\n    ' + R,
                 'if __name__ == "__main__":\n    with catalog_path.write_session():\n        main()\n',
                 'os.makedirs(OUT)\n' + R,
                 'ct = json.load(open(p))\n' + R,
                 'db = catalog.connect()\n' + R,
                 'os.makedirs(OUT)\nif __name__ == "__main__":\n    ' + R + '    main()\n',
                 'logging.basicConfig(filename="x.log")\nif __name__ == "__main__":\n    ' + R + '    main()\n',
                 'open("x", "a").close()\nif __name__ == "__main__":\n    ' + R + '    main()\n',
                 'X = json.load(open("x"))\nif __name__ == "__main__":\n    ' + R + '    main()\n',
                 '@(lambda f: (open("x", "a"), f)[1])\ndef g():\n    pass\nif __name__ == "__main__":\n    ' + R + '    main()\n',
                 'def g(x=os.open("x", 1)):\n    pass\nif __name__ == "__main__":\n    ' + R + '    main()\n',
                 'class C:\n    os.makedirs("x")\nif __name__ == "__main__":\n    ' + R + '    main()\n',
                 'class C(base(open("x", "w"))):\n    pass\nif __name__ == "__main__":\n    ' + R + '    main()\n',
                 'import os\nx = 1\n'):
        assert not _entry_refuses_after_t0(ast.parse(code)), code
    for code in ('if __name__ == "__main__":\n    ' + R + '    main()\n',
                 'import re\nRX = re.compile("a")\ndef f():\n    open("x", "w")\n'
                 'if __name__ == "__main__":\n    ' + R + '    main()\n',
                 '"""doc"""\nimport os, sys\nROOT = os.path.dirname(os.path.abspath(__file__))\n'
                 'sys.path.insert(0, ROOT)\nfrom core import catalog\n' + R + 'db = catalog.connect()\n'):
        assert _entry_refuses_after_t0(ast.parse(code)), code
    assert _imports_core_catalog("jobs/x.py", ast.parse("from core import catalog, storage"))
    assert _imports_core_catalog("core/x.py", ast.parse("import catalog as cat"))
    assert _imports_core_catalog("tools/x.py", ast.parse("import catalog"))
    assert _imports_core_catalog("core/x.py", ast.parse("from . import catalog"))
    assert _imports_core_catalog("core/x.py", ast.parse("from .catalog import connect"))
    assert not _imports_core_catalog("jobs/x.py", ast.parse("from core import catalog_path"))
    assert not _imports_core_catalog("tools/x.py", ast.parse("from catalog_tools import catalog"))


def _importer_entry(rel):
    path = os.path.join(ROOT, rel)
    tree = _repo_walk.parse_code(path)
    mains = [n for n in tree.body if isinstance(n, ast.If) and "__main__" in ast.unparse(n.test)]
    return path, (mains[0] if mains else None)


@pytest.mark.parametrize("rel", sorted(set().union(*LIBRARY_WRITERS.values())))
def test_a_library_importer_refuses_after_t0_before_anything_and_runs_before(t0, monkeypatch, rel, tmp_path):
    """RUN: after T0 the entry raises CutoverRefused before its work starts (main()/run() never called, no
    folder made, no file read, no catalogue opened); before T0 it reaches its work as before."""
    import builtins
    from core import catalog
    path, block = _importer_entry(rel)
    monkeypatch.syspath_prepend(os.path.join(ROOT, "core"))        # core/ scripts import `catalog` by its bare name
    called = []

    def trap(name):
        def f(*a, **k):
            called.append(name)
            raise _Stop()
        return f
    monkeypatch.setattr(catalog, "connect", trap("catalog.connect"))
    monkeypatch.setattr(cp, "connect_path", trap("connect_path"))
    monkeypatch.setattr(sys, "argv", [path])
    for before_t0 in (False, True):
        if before_t0:
            (t0 / "CUTOVER").unlink()
        called.clear()
        if block is not None:
            # C281-4: loading the module (everything above __main__) must make no folder and write no file
            # C284-1: also os.open with a creating or writing flag and io.open (pathlib's touch/write_text, and a
            # module the importer imports - P9)
            import io
            real_open, real_makedirs, real_mkdir = builtins.open, os.makedirs, os.mkdir
            real_os_open, real_io_open = os.open, io.open
            writing = os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_APPEND | os.O_TRUNC

            def opener(real):
                return lambda f, mode="r", *a, **k: trap("open for write at load")() \
                    if isinstance(mode, str) and any(c in mode for c in "wax+") else real(f, mode, *a, **k)
            monkeypatch.setattr(os, "makedirs", trap("os.makedirs at load"))
            monkeypatch.setattr(os, "mkdir", trap("os.mkdir at load"))
            monkeypatch.setattr(os, "open", lambda f, flags, *a, **k: trap("os.open for write at load")()
                                if flags & writing else real_os_open(f, flags, *a, **k))
            monkeypatch.setattr(builtins, "open", opener(real_open))
            monkeypatch.setattr(io, "open", opener(real_io_open))
            try:
                m = _load(rel, path)
            finally:
                monkeypatch.setattr(os, "makedirs", real_makedirs)
                monkeypatch.setattr(os, "mkdir", real_mkdir)
                monkeypatch.setattr(os, "open", real_os_open)
                monkeypatch.setattr(builtins, "open", real_open)
                monkeypatch.setattr(io, "open", real_io_open)
            g = dict(vars(m))
            g.update(main=trap("main"), run=trap("run"))
            code = compile(ast.Module(body=block.body, type_ignores=[]), path, "exec")
            run_it = lambda: exec(code, g)                         # noqa: E731,S102 - the file's own __main__ code
        else:
            real_open, real_makedirs = builtins.open, os.makedirs
            monkeypatch.setattr(os, "makedirs", trap("os.makedirs"))
            monkeypatch.setattr(builtins, "open", lambda f, *a, **k: real_open(f, *a, **k) if str(f).endswith(".py")
                                else trap("open")())
            run_it = lambda: runpy.run_path(path, run_name="__main__")  # noqa: E731
        try:
            if not before_t0:
                with pytest.raises(cutover.CutoverRefused, match="retired legacy"):
                    run_it()
                assert called == [], f"{rel}: after T0 it reached {called} before refusing"
            else:
                with pytest.raises(_Stop):
                    run_it()
                assert called, f"{rel}: before T0 it never reached its work"
        finally:
            if block is None:
                monkeypatch.setattr(os, "makedirs", real_makedirs)
                monkeypatch.setattr(builtins, "open", real_open)
    assert cp._held is None


def test_the_library_writer_premise(t0, monkeypatch):
    """core.catalog.connect() after T0: refused without the lock, read-write with it; never creates a missing
    file; before T0 its default is the checkout's data/ catalogue; 600 s, as before. The writer ratchets of
    tests/test_catalogue_writers_lock.py skip exactly these files."""
    assert set(LIBRARY_WRITERS) == {"core/catalog.py"}, "a new library writer needs its own premise test"
    assert set(LIBRARY_WRITERS) <= {r for r, _p, _b in WRITERS} and all(b is None for r, _p, b in WRITERS
                                                                          if r in LIBRARY_WRITERS)
    import test_catalogue_writers_lock as L
    assert L.LIBRARY_WRITERS == set(LIBRARY_WRITERS), "the two ratchet files exempt the same library writers"
    import sqlite3
    from core import catalog
    db = t0 / "catalog.db"                      # the fixture's build (BUILD_PATH), an empty file
    with pytest.raises(cutover.CutoverRefused, match="single-writer lock"):
        catalog.connect(str(db))
    with cp.write_session():
        con = catalog.connect(str(db))
        catalog.init(con)
        catalog.upsert_source(con, "zz", "ZZ", "cc0", "attr")
        assert con.execute("SELECT source_id FROM source").fetchall()[0]["source_id"] == "zz"
        con.close()
    missing = t0 / "data" / "catalog.db"
    missing.parent.mkdir()
    (t0 / "CUTOVER").unlink()
    with pytest.raises(FileNotFoundError):
        catalog.connect(str(missing))
    assert not missing.exists()
    seen = []
    monkeypatch.setattr(cp, "connect_path", lambda path, **kw: seen.append((path, kw)) or sqlite3.connect(":memory:"))
    catalog.connect().close()
    assert seen == [(cp.under(catalog._ROOT), {"write": True, "timeout": 600})]


def test_the_discovery_finds_exactly_the_committed_writers():
    names = {r for r, _p, _b in WRITERS}
    assert names == EXPECTED_WRITERS, (f"left the writer set: {sorted(EXPECTED_WRITERS - names)}; "
                                       f"joined it: {sorted(names - EXPECTED_WRITERS)} - a writer that stopped "
                                       "opening for write (or moved to a from-import) is suspect; a new one is added here")
    assert set(ARGS) <= names, f"ARGS names a file that is no longer a writer: {set(ARGS) - names}"


def test_a_writer_with_no_dry_mode_locks_its_whole_entry():
    """Structure, so the lock cannot depend on argv (R1199 M5: the runtime run used no arguments, and a lock
    taken only when no argument was given survived): the __main__ block's first statement is
    `with catalog_path.write_session():` and every call of main() is inside it."""
    bad = []
    for rel, _p, block in WRITERS:
        if block is None or "dry" in ARGS.get(rel, {}) or rel in LOCK_INSIDE_MAIN:
            continue
        first = block.body[0]
        ok = (isinstance(first, ast.With) and len(first.items) == 1
              and ast.unparse(first.items[0].context_expr) == "catalog_path.write_session()")
        outside = [n for s in block.body[1:] for n in ast.walk(s)
                   if isinstance(n, ast.Call) and getattr(n.func, "id", None) == "main"]
        if not ok or outside:
            bad.append(rel)
    assert not bad, f"these __main__ blocks do not start with the lock around main(): {bad}"


def test_a_script_takes_the_lock_unconditionally_at_top_level():
    """R1199 M1/M2: a lock on a branch never taken, or inside a function never called, passed the order check."""
    bad = []
    for rel, path, block in WRITERS:
        if block is not None or rel in LIBRARY_WRITERS or rel in LOCK_INSIDE_FUNCTION:
            continue
        tree = _repo_walk.parse_code(path)
        calls = [s for s in tree.body if isinstance(s, ast.Expr) and isinstance(s.value, ast.Call)
                 and ast.unparse(s.value.func) == "catalog_path.write_session_for_process"]
        if len(calls) != 1:
            bad.append(rel)
    assert not bad, f"these scripts do not call catalog_path.write_session_for_process() at top level: {bad}"


def test_a_writer_never_rebinds_catalog_path():
    """R1203 N4: the structural rules read `catalog_path.write_session...` as text, so a writer that rebinds the
    name (an assignment, a loop or with target, a def, or an attribute set on it) could make the lock a no-op."""
    bad = []
    for rel, path, _b in WRITERS:
        tree = _repo_walk.parse_code(path)
        for n in ast.walk(tree):
            targets = []
            if isinstance(n, (ast.Assign, ast.AugAssign, ast.AnnAssign)):
                targets = n.targets if isinstance(n, ast.Assign) else [n.target]
            elif isinstance(n, (ast.For, ast.AsyncFor)):
                targets = [n.target]
            elif isinstance(n, (ast.With, ast.AsyncWith)):
                targets = [i.optional_vars for i in n.items if i.optional_vars is not None]
            elif isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and n.name == "catalog_path":
                bad.append(f"{rel}:{n.lineno}")
            elif isinstance(n, ast.NamedExpr):
                targets = [n.target]
            for t in targets:
                for x in ast.walk(t):
                    if (isinstance(x, ast.Name) and x.id == "catalog_path") or \
                            (isinstance(x, ast.Attribute) and ast.unparse(x.value) == "catalog_path"):
                        bad.append(f"{rel}:{n.lineno}")
            if isinstance(n, (ast.Import, ast.ImportFrom)):
                for a in n.names:
                    bound = a.asname or a.name.split(".")[0]
                    if bound == "catalog_path" and not (
                            (isinstance(n, ast.ImportFrom) and n.module == "core" and a.name == "catalog_path")
                            or (isinstance(n, ast.Import) and a.name == "core.catalog_path")):
                        bad.append(f"{rel}:{n.lineno}")
    assert not bad, f"these writers rebind the name catalog_path (the lock could become a no-op): {bad}"


def test_the_rebinding_rule_can_fail(tmp_path, monkeypatch):
    for code in ("from core import catalog_path\ncatalog_path.write_session_for_process = lambda: None\n",
                 "from core import catalog_path\nimport types\ncatalog_path = types.SimpleNamespace()\n",
                 "from mylib import catalog_path\n",
                 "from core import catalog_path\nfor catalog_path in []:\n    pass\n"):
        p = tmp_path / "w.py"
        p.write_text(code + "c = catalog_path.connect(write=True)\n")
        monkeypatch.setattr(sys.modules[__name__], "WRITERS", [("w.py", str(p), None)])
        with pytest.raises(AssertionError, match="rebind"):
            test_a_writer_never_rebinds_catalog_path()


def test_a_dry_mode_writer_reads_its_flags_exactly():
    """R1203: the lock choice in __main__ reads the exact flag ("--apply" in sys.argv), while argparse also
    accepts a prefix ("--app"); the two disagree unless the parser refuses prefixes."""
    bad = []
    for rel in (r for r, a in ARGS.items() if "dry" in a):
        tree = _repo_walk.parse_code(os.path.join(ROOT, rel))
        parsers = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and ast.unparse(n.func).endswith("ArgumentParser")]
        if not parsers or not all(any(k.arg == "allow_abbrev" and isinstance(k.value, ast.Constant)
                                      and k.value.value is False for k in p.keywords) for p in parsers):
            bad.append(rel)
    assert not bad, f"these dry-mode writers' parsers accept flag prefixes: {bad}"


def test_a_writer_opens_nothing_with_plain_sqlite3_unless_it_says_why():
    """R1199 M7: `sqlite3.connect(variable)` in a writer's locked path escaped the plain-open ratchet (which
    only sees a resolver expression as the argument). In a writer file every plain open carries a reason."""
    bad = []
    for rel, path, _b in WRITERS:
        for i, line in enumerate(_repo_walk.read_code(path).splitlines(), 1):
            if "sqlite3.connect(" in line and "plain-open:" not in line and not line.lstrip().startswith("#"):
                bad.append(f"{rel}:{i}")
    assert not bad, f"plain sqlite3 opens in writers without a '# plain-open: <reason>': {bad}"


@pytest.mark.parametrize("rel,path,block", [w for w in WRITERS if w[2] is not None and w[0] not in LOCK_INSIDE_MAIN],
                         ids=lambda v: v if isinstance(v, str) and "/" in v and not os.path.isabs(v) else "")
def test_a_write_run_holds_the_lock(t0, monkeypatch, rel, path, block):
    seen = _run_main_block(rel, path, block, ARGS.get(rel, {}).get("write", []), monkeypatch)
    assert seen == [True], f"{rel}: its write run called main() with the lock held = {seen}"


@pytest.mark.parametrize("rel", sorted(r for r, a in ARGS.items() if "dry" in a))
def test_a_dry_run_takes_no_lock(t0, monkeypatch, rel):
    _r, path, block = next(w for w in WRITERS if w[0] == rel)
    seen = _run_main_block(rel, path, block, ARGS[rel]["dry"], monkeypatch)
    assert seen == [False], f"{rel}: its dry run called main() with the lock held = {seen}"


class _Stop(Exception):
    pass


# ---- the open MODE inside main(): a dry run opens read-only, a write run read-write -----------------------
def _open_mode(rel, argv, monkeypatch, prepare=None, call=None):
    _r, path, _b = next(w for w in WRITERS if w[0] == rel)
    m = _load(rel, path)
    seen = []

    def spy(*a, **k):
        seen.append(k.get("write"))
        raise _Stop()
    monkeypatch.setattr(cp, "connect", spy)
    monkeypatch.setattr(cp, "connect_path", spy)
    monkeypatch.setattr(sys, "argv", [path] + argv)
    if prepare:
        prepare(m, monkeypatch)
    with pytest.raises(_Stop):
        (call or (lambda mod: mod.main()))(m)
    return seen


def _no_store(m, monkeypatch):
    monkeypatch.setattr(m, "_require_store", lambda: None)


def _penn_inputs(m, monkeypatch):
    monkeypatch.setattr(m, "_country_names", lambda: {})
    monkeypatch.setattr(m, "_store_series", lambda: {})


@pytest.mark.parametrize("rel,argv,want,prepare", [
    ("tools/catalog_who_api.py", ["who_sdg", "--dry-run"], False, None),
    ("tools/catalog_who_api.py", ["who_sdg"], True, None),
    ("tools/catalog_pxweb_flowgrain.py", ["--dry-run"], False, _no_store),
    ("tools/catalog_pxweb_flowgrain.py", [], True, _no_store),
    ("tools/catalog_penn_world_table.py", ["--dry-run"], False, _penn_inputs),
    ("tools/catalog_penn_world_table.py", ["--apply"], True, _penn_inputs),
    ("core/broaden_catalog.py", ["--dry-run"], False, None),
    ("core/broaden_catalog.py", [], True, None),
])
def test_main_opens_in_the_right_mode(t0, monkeypatch, rel, argv, want, prepare):
    assert _open_mode(rel, argv, monkeypatch, prepare) == [want]


def test_catalog_complete_opens_read_write(t0, monkeypatch):
    assert _open_mode("tools/catalog_complete.py", [], monkeypatch, call=lambda m: m.main(["x"])) == [True]


def test_statcan_backup_reads_only_the_build_after_t0(t0, tmp_path):
    _r, path, _b = next(w for w in WRITERS if w[0] == "tools/catalog_statcan_tables.py")
    m = _load("tools/catalog_statcan_tables.py", path)
    import sqlite3
    other = tmp_path / "not_the_build.db"
    c = sqlite3.connect(other)
    c.execute("CREATE TABLE t (x)")
    c.close()
    with pytest.raises(cutover.CutoverRefused):
        m.backup_sqlite(str(other), str(tmp_path / "bak.db"))


@pytest.mark.parametrize("rel,path,block", [w for w in WRITERS if w[2] is None and w[0] not in LIBRARY_WRITERS
                                           and w[0] not in LOCK_INSIDE_FUNCTION], ids=lambda v: v if isinstance(v, str) and "/" in v and not os.path.isabs(v) else "")
def test_a_script_holds_the_lock_at_its_open(t0, monkeypatch, rel, path, block):
    seen = []

    def probe(*a, **k):
        seen.append((k.get("write"), cp._held is not None))
        raise _Stop()
    import atexit
    at_exit = []
    monkeypatch.setattr(atexit, "register", lambda fn, *a, **k: at_exit.append((fn, a, k)))
    # R1203 N4: the REAL lock function must be what the script calls - a name rebound to a no-op survived
    # the order check below, which reads text
    lock_calls = []
    real_lock = cp.write_session_for_process

    def lock_spy(*a, **k):
        lock_calls.append(1)
        return real_lock(*a, **k)
    monkeypatch.setattr(cp, "write_session_for_process", lock_spy)
    monkeypatch.setattr(cp, "connect", probe)
    monkeypatch.setattr(cp, "connect_path", probe)
    monkeypatch.setattr(sys, "argv", [path])
    stopped_early = None
    # R1209 S4: a script that rebinds these modules' functions through an alias (is_cut_over, say) must not
    # leak that into later tests - where it broke four other scripts' runs and hid its own
    snapshot = {m: dict(vars(m)) for m in (cp, cutover)}
    try:
        runpy.run_path(path, run_name="__main__")
    except _Stop:
        pass
    except (FileNotFoundError, OSError) as e:                 # its data store is not in a test checkout
        stopped_early = e
    finally:
        for fn, a, k in at_exit:                              # what interpreter exit would run
            fn(*a, **k)
        changed = []
        for mod, before in snapshot.items():
            for k in set(vars(mod)) - set(before):
                changed.append(f"{mod.__name__}.{k} added")
                delattr(mod, k)
            for k, v in before.items():
                if vars(mod).get(k) is not v:
                    changed.append(f"{mod.__name__}.{k} replaced")
                    setattr(mod, k, v)
    assert not changed, f"{rel}: the script rebound the lock modules - {changed}"
    assert cp._held is None, f"{rel}: its exit handler did not release the lock"
    if stopped_early is None:
        assert seen == [(True, True)], f"{rel}: its catalogue open saw (write, lock held) = {seen}"
        return
    # It read its store before its open, so the run could not reach the open. Then the ORDER is checked:
    # the lock is taken by a top-level statement BEFORE the first top-level statement that opens the
    # catalogue for write (R1194: a script that locked after its open survived every test).
    assert seen == [], f"{rel}: stopped early ({stopped_early!r}) yet reached an open: {seen}"
    assert lock_calls == [1], f"{rel}: stopped early without calling the real write_session_for_process once"
    tree = _repo_walk.parse_code(path)
    lock_at = next((i for i, s in enumerate(tree.body) if "write_session_for_process" in ast.unparse(s)), None)
    open_at = next((i for i, s in enumerate(tree.body) if any(_is_write_open(n) for n in ast.walk(s))), None)
    assert lock_at is not None and open_at is not None and lock_at < open_at, \
        f"{rel}: the lock (statement {lock_at}) must come before the first write open (statement {open_at})"

def test_the_lock_inside_main_premise(t0, monkeypatch):
    """LOCK_INSIDE_MAIN is exactly one file, and its premise holds when RUN after T0: a catalogue write
    without the lock is refused (the open itself refuses), and the daily refresh writes under the lock it
    waited for (tests/test_refresh_sec_edgar_selfhost.py::test_after_t0_a_refresh_commits_everything_under_the_lock
    runs that path end to end)."""
    assert LOCK_INSIDE_MAIN == {"tools/refresh_sec_edgar.py", "tools/selfhost/r888_licence_sweep.py",
                                "tools/selfhost/r888_licence_rename.py"}, \
        "a new exemption needs its own premise test"
    assert LOCK_INSIDE_MAIN <= {r for r, _p, _b in WRITERS}
    _r, path, _b = next(w for w in WRITERS if w[0] == "tools/refresh_sec_edgar.py")
    R = _load("tools/refresh_sec_edgar.py", path)
    root = t0 / "live"
    (root / "data").mkdir(parents=True)
    db = root / "data" / "catalog.db"
    monkeypatch.setattr(cp, "BUILD_PATH", str(db))
    db.write_bytes(b"")
    monkeypatch.setattr(R, "ROOT", str(root))
    with pytest.raises(cutover.CutoverRefused, match="single-writer lock"):
        R.update_catalog([("ACME", "2020-01-01", "2026-06-30", "Acme", 1)], apply_d1=False)
    src = _repo_walk.read_code(path)
    assert "with _waiting_writer_lock():" in src, "the daily refresh no longer waits for the lock around its writes"
    # the after-T0 refusal of --d1 / --audit / --respan is RUN (review C269-1): tests/test_sec_edgar_d1_chokepoint.py
    # ::test_after_t0_main_refuses_the_d1_audit_and_respan_roads_before_any_open


def test_the_b32_lock_inside_main_premise(t0, monkeypatch):
    """B32's premise, RUN after T0: a write to the build without the lock is refused by the open itself, and the
    tool's two live write roads take writer_lock() around their writes (the --live runs before and after T0 are RUN
    end to end by tests/test_r888_licence_sweep.py::test_live_apply_and_vacuum_take_the_writer_lock and
    ::test_live_after_t0_works_only_with_the_lock); a proof-copy run is refused after T0 (::test_refusal_paths)."""
    _r, path, _b = next(w for w in WRITERS if w[0] == "tools/selfhost/r888_licence_sweep.py")
    with pytest.raises(cutover.CutoverRefused, match="single-writer lock"):
        cp.connect_path(cp.BUILD_PATH, write=True)
    src = _repo_walk.read_code(path)
    assert src.count("lock = catalog_path.writer_lock() if live else contextlib.nullcontext()") == 2, \
        "--apply and --vacuum no longer take the writer lock around their live writes"


def test_the_b35_lock_inside_main_premise(t0, monkeypatch):
    """B35's premise, the same as B32's: a write to the build without the lock is refused by the open itself, and
    the tool's one live write road (--apply --live) takes writer_lock() around its write (RUN end to end by
    tests/test_r888_licence_rename.py::test_live_apply_takes_the_writer_lock); --list and --receipt open only a
    COPY read-only, and a proof-copy --apply is refused after T0 (B32's resolve_target)."""
    _r, path, _b = next(w for w in WRITERS if w[0] == "tools/selfhost/r888_licence_rename.py")
    with pytest.raises(cutover.CutoverRefused, match="single-writer lock"):
        cp.connect_path(cp.BUILD_PATH, write=True)
    src = _repo_walk.read_code(path)
    assert src.count("lock = catalog_path.writer_lock() if live else contextlib.nullcontext()") == 1, \
        "--apply no longer takes the writer lock around its live write"


# ---- LOCK_INSIDE_FUNCTION ------------------------------------------------------------------------------------
def _only_definitions(tree) -> bool:
    """At module level only the docstring, imports, constants without a call, and functions whose load does nothing."""
    return all(isinstance(s, (ast.Import, ast.ImportFrom))
               or (isinstance(s, ast.Expr) and isinstance(s.value, ast.Constant))
               or (isinstance(s, ast.Assign) and not any(isinstance(n, ast.Call) for n in ast.walk(s)))
               or (isinstance(s, ast.FunctionDef) and _quiet_def(s)) for s in tree.body)


def _unlocked_write_opens(tree) -> list:
    """Lines of the write opens that are not in the body of a `with catalog_path.write_session():` of the SAME function."""
    bad = []

    def walk(n, locked):
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda, ast.GeneratorExp)):
            locked = False                                     # its body can run after the lock is let go
        if isinstance(n, ast.With):
            for i in n.items:
                walk(i, locked)
            inside = locked or any(ast.unparse(i.context_expr) == "catalog_path.write_session()" for i in n.items)
            for s in n.body:
                walk(s, inside)
            return
        if _is_write_open(n) and not locked:
            bad.append(n.lineno)
        for c in ast.iter_child_nodes(n):
            walk(c, locked)
    walk(tree, False)
    return bad


PLAIN_IMPORTS = ("from __future__ import annotations", "from core import catalog_path, no_values")


def _unplain_catalogue_use(tree) -> list:
    """Lines where the file could open the catalogue in a form that the rules above do not read: an import other than
    PLAIN_IMPORTS at module level, a use of the name catalog_path other than a direct call of connect_path or write_session,
    or a connect_path call without a literal write=True or write=False, or with `**`."""
    top, called = {id(s) for s in tree.body}, set()
    bad = []
    for n in ast.walk(tree):
        if isinstance(n, (ast.Import, ast.ImportFrom)) and not (id(n) in top and ast.unparse(n) in PLAIN_IMPORTS):
            bad.append(n.lineno)
        if isinstance(n, ast.arg) and n.arg == "catalog_path":
            bad.append(n.lineno)
        if isinstance(n, ast.Call) and ast.unparse(n.func) == "catalog_path.write_session" and not (n.args or n.keywords):
            called.add(id(n.func.value))
        if isinstance(n, ast.Call) and ast.unparse(n.func) == "catalog_path.connect_path":
            called.add(id(n.func.value))
            write = [k.value for k in n.keywords if k.arg == "write"]
            if any(k.arg is None for k in n.keywords) or not (
                    len(write) == 1 and isinstance(write[0], ast.Constant) and isinstance(write[0].value, bool)):
                bad.append(n.lineno)
    bad += [n.lineno for n in ast.walk(tree) if isinstance(n, ast.Name) and n.id == "catalog_path" and id(n) not in called]
    return sorted(set(bad))


def _imports_module(tree, rel) -> bool:
    """Does the code import the module `rel`, in any static form? (Not an importlib call.)"""
    stem = rel.rsplit("/", 1)[1][:-len(".py")]
    for n in ast.walk(tree):
        if isinstance(n, ast.ImportFrom) and ((n.module or "").split(".")[-1] == stem or any(a.name == stem for a in n.names)):
            return True
        if isinstance(n, ast.Import) and any(a.name.split(".")[-1] == stem for a in n.names):
            return True
        if isinstance(n, ast.Attribute) and n.attr == stem:    # `import updater`, then updater.catalogue_marks
            return True
    return False


def test_the_lock_inside_function_set_and_its_form():
    assert set(LOCK_INSIDE_FUNCTION) == {"updater/catalogue_marks.py"}, "a new one needs its own run below"
    assert not set(LOCK_INSIDE_FUNCTION) & (set(LIBRARY_WRITERS) | LOCK_INSIDE_MAIN | set(ARGS))
    for rel in LOCK_INSIDE_FUNCTION:
        _r, path, block = next(w for w in WRITERS if w[0] == rel)
        tree = _repo_walk.parse_code(path)
        assert block is None and _only_definitions(tree), f"{rel} does something when it is loaded or run"
        assert any(_is_write_open(n) for n in ast.walk(tree)), f"{rel}: no write open found"
        assert _unlocked_write_opens(tree) == [], f"{rel}: a write open outside write_session()"
        assert _unplain_catalogue_use(tree) == [], f"{rel}: a form of open that these rules do not read"


def test_the_lock_inside_function_importers_are_the_permitted_ones():
    trees = [(rel, _repo_walk.parse_code(p)) for rel, p in _repo_walk.code_files((".py",), ROOT)]
    for writer, permitted in LOCK_INSIDE_FUNCTION.items():
        assert {rel for rel, tree in trees if rel != writer and _imports_module(tree, writer)} == permitted


def test_the_lock_inside_function_rules_can_fail():
    lock, op = "    with catalog_path.write_session():\n", "catalog_path.connect_path(p, write=True)\n"
    good = "def f(p):\n" + lock + "        c = " + op
    assert _unlocked_write_opens(ast.parse(good)) == []
    for code, line in ((good + "    d = " + op, 4), (good + "def g(p):\n    d = " + op, 5), ("c = " + op, 1),
                       ("def f(p):\n" + lock + "        def g():\n            return " + op, 4),
                       ("def f(p):\n" + lock + "        g = lambda: " + op, 3),
                       ("def f(p):\n" + lock + "        return (catalog_path.connect_path(x, write=True) for x in p)\n", 3),
                       ("def f(p):\n    with other():\n        c = " + op, 3),
                       ("def f(p):\n    with catalog_path.connect(write=True) as c, catalog_path.write_session():\n        pass\n", 2)):
        assert _unlocked_write_opens(ast.parse(code)) == [line], code
    head = "\n".join(PLAIN_IMPORTS) + "\n"                       # lines 1 and 2; the planted code starts at line 3
    assert _unplain_catalogue_use(ast.parse(head + good + "        r = catalog_path.connect_path(p, write=False)\n")) == []
    for code, lines in (("opener = catalog_path.connect_path\nopener(p, write=True)\n", [3]),
                        ("cp = catalog_path\ncp.connect_path(p, write=True)\n", [3]),
                        ("import core.catalog_path as cp\ncp.connect_path(p, write=True)\n", [3]),
                        ("from core import catalog_path as cp\ncp.connect_path(p, write=True)\n", [3]),
                        ("from core.catalog_path import connect_path\nconnect_path(p, write=True)\n", [3]),
                        ("run(catalog_path.connect_path, p)\n", [3]),
                        ("import functools\nfunctools.partial(catalog_path.connect_path, write=True)(p)\n", [3, 4]),
                        ("catalog_path.connect_path(p, **options)\n", [3]),
                        ("catalog_path.connect_path(p, write=False, **options)\n", [3]),
                        ("catalog_path.connect_path(p)\n", [3]),
                        ("catalog_path.connect_path(p, write=w)\n", [3]),
                        ("catalog_path.connect(write=True)\n", [3]),
                        ("import sqlite3\nsqlite3.connect(p)\n", [3]),
                        ("import sqlite3 as s\ns.connect(p)\n", [3]),
                        ("from sqlite3 import connect as c\nc(p)\n", [3]),
                        ("def f(p):\n    from core import catalog_path, no_values\n", [4]),
                        ("def f(catalog_path):\n    pass\n", [3])):
        assert _unplain_catalogue_use(ast.parse(head + code)) == lines, code
    assert _only_definitions(ast.parse('"""doc"""\nimport os\nN = 3\ndef f():\n    os.remove("x")\n'))
    for code in ("f()\n", "X = open('x')\n", "if __name__ == '__main__':\n    main()\n", "for i in ():\n    pass\n",
                 "def f(x=open('x')):\n    pass\n"):
        assert not _only_definitions(ast.parse(code)), code
    for code in ("from . import catalogue_marks", "from updater import catalogue_marks as c", "import updater.catalogue_marks",
                 "from updater.catalogue_marks import write_marks", "from .catalogue_marks import write_marks",
                 "import updater\nupdater.catalogue_marks.write_marks()"):
        assert _imports_module(ast.parse(code), "updater/catalogue_marks.py"), code
    assert not _imports_module(ast.parse("from core import catalog_path"), "updater/catalogue_marks.py")


def test_the_lock_inside_function_run(t0, monkeypatch):
    """updater/catalogue_marks.py RUN after T0: the lock is held at its open and free afterwards; a caller that holds it (a
    pass) keeps it; without it the write is refused and the row stays as it was."""
    import contextlib
    from updater import catalogue_marks
    with cp.writer_lock():
        con = cp.connect_path(cp.BUILD_PATH, write=True)
        con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, metadata TEXT, start_date TEXT, end_date TEXT)")
        con.executemany("INSERT INTO series VALUES (?, NULL, '2001-12-31', '2002-12-31')", [("zz:1",), ("zz:2",), ("zz:3",)])
        con.commit()
        con.close()
    seen, real = [], cp.connect_path

    def spy(path, **kw):
        seen.append((kw.get("write"), cp._held is not None))
        return real(path, **kw)
    monkeypatch.setattr(cp, "connect_path", spy)

    def write(sid):
        return catalogue_marks.write_marks(cp.BUILD_PATH, [
            {"series_id": sid, "word": "withheld", "first_date": None, "last_date": None}])["changed"]
    assert write("zz:1") == ["zz:1"]
    assert seen == [(True, True)] and cp._held is None
    with cp.writer_lock():
        assert write("zz:2") == ["zz:2"] and cp._held is not None, "the caller still holds its lock"
    assert seen == [(True, True)] * 2 and cp._held is None
    monkeypatch.setattr(cp, "write_session", contextlib.nullcontext)
    with pytest.raises(cutover.CutoverRefused, match="single-writer lock"):
        write("zz:3")
    assert seen[-1] == (True, False), "control: the spy sees a missing lock"
    con = real(cp.BUILD_PATH, write=False)
    try:
        got = con.execute("SELECT * FROM series ORDER BY series_id").fetchall()
    finally:
        con.close()
    mark = '{"no_values": "withheld"}'
    assert got == [("zz:1", mark, None, None), ("zz:2", mark, None, None), ("zz:3", None, "2001-12-31", "2002-12-31")]


def _year_rows():
    with cp.writer_lock():
        con = cp.connect_path(cp.BUILD_PATH, write=True)
        con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, metadata TEXT, start_date TEXT, end_date TEXT)")
        con.executemany("INSERT INTO series VALUES (?, '{\"a\": 1}', '2001-12-31', '2002-12-31')", [("zz:1",), ("zz:2",)])
        con.commit()
        con.close()


def _year_row(sid):
    con = cp.connect_path(cp.BUILD_PATH, write=False)
    try:
        return con.execute("SELECT metadata, start_date, end_date FROM series WHERE series_id=?", (sid,)).fetchone()
    finally:
        con.close()


YEAR_DOC = {"value_start": "2020-01-01", "value_end": "2021-01-01"}


def test_the_mark_of_the_year_files_holds_the_lock(t0, monkeypatch):
    """tools/year_files.py set_mark RUN after T0. It is no writer of the set above: it opens the catalogue read-only, and
    updater/catalogue_marks.py writes its row."""
    from tools import year_files
    assert "tools/year_files.py" not in {r for r, _p, _b in WRITERS}
    _year_rows()
    seen, real = [], cp.connect_path

    def spy(path, **kw):
        seen.append((kw.get("write"), cp._held is not None))
        return real(path, **kw)
    monkeypatch.setattr(cp, "connect_path", spy)
    assert year_files.set_mark(cp.BUILD_PATH, "zz:1", YEAR_DOC) is True
    assert seen == [(True, True)] and cp._held is None
    assert _year_row("zz:1") == ('{"a": 1, "year_files": true}', "2020-01-01", "2021-01-01")
    assert year_files.set_mark(cp.BUILD_PATH, "zz:1", YEAR_DOC) is False, "the row says it already"
    with cp.writer_lock():
        assert year_files.set_mark(cp.BUILD_PATH, "zz:2", YEAR_DOC) is True and cp._held is not None
    with pytest.raises(Exception, match="not in the catalogue"):
        year_files.set_mark(cp.BUILD_PATH, "zz:9", YEAR_DOC)
    assert cp._held is None


def test_planted_the_mark_of_the_year_files_without_the_lock_is_refused(t0, monkeypatch):
    import contextlib
    from tools import year_files
    _year_rows()
    monkeypatch.setattr(cp, "write_session", contextlib.nullcontext)       # the planted fault
    with pytest.raises(cutover.CutoverRefused, match="single-writer lock"):
        year_files.set_mark(cp.BUILD_PATH, "zz:1", YEAR_DOC)
    assert _year_row("zz:1") == ('{"a": 1}', "2001-12-31", "2002-12-31")
