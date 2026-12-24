"""Read-only access to the central metadata registry (catalog.db).

The registry is the single source of truth (ARCHITECTURE.md §3) for license,
attribution and the facts a citation is built from. This module never writes to
it -- the client only reads license / attribution / source metadata so a bundle
can carry honest provenance.

Locally the registry is SQLite; in production it is Cloudflare D1, which *is*
SQLite, so the same SQL runs unchanged.
"""
from __future__ import annotations

import importlib.util
import os
import sqlite3
from typing import Any

# Default location: <repo>/data/catalog.db, resolved relative to this file so the
# client works regardless of the caller's working directory.
_THIS = os.path.dirname(os.path.abspath(__file__))
_DEFAULT_DB = os.path.normpath(os.path.join(_THIS, "..", "..", "..", "data", "catalog.db"))


def _checkout_rule() -> tuple[str | None, str | None]:
    """(flag file, catalogue) that a checkout of the library's repository must follow: from econdl_checkout.py BESIDE this
    package. The installed package does not hold that file, so there both are None and nothing below refuses or
    redirects. Read by its place, not by its name, so no other module of that name counts. In a checkout a file that is
    missing or cannot be read is an error, never "no rule"."""
    path = os.path.join(os.path.dirname(_THIS), "econdl_checkout.py")
    if not os.path.lexists(path):
        if os.path.lexists(os.path.join(_THIS, "..", "..", "..", "core", "cutover.py")):
            raise RuntimeError(f"refused: this is a checkout of the library's repository and {path} is missing, so "
                               "econdl cannot know which catalogue is the right one. Restore the file.")
        return None, None
    spec = importlib.util.spec_from_file_location("econdl_checkout", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.CUTOVER_FLAG, module.BUILD_DB


_CUTOVER_FLAG, _BUILD_DB = _checkout_rule()


def _cut_over() -> bool:
    """The flag exists, OR its state cannot be read (fail closed)."""
    if _CUTOVER_FLAG is None:            # not a checkout of the repository: there is no cutover
        return False
    try:
        os.stat(_CUTOVER_FLAG)
    except (FileNotFoundError, NotADirectoryError):
        return False
    except Exception:  # noqa: BLE001 - cannot tell = cut over
        return True
    return True


def default_db() -> str:
    """Path to the bundled local registry, overridable via $ECONDL_CATALOG.

    In a checkout of the library's repository whose flag file is set, the catalogue is the one that
    econdl_checkout.py names and nothing else: an $ECONDL_CATALOG that names any other file is refused."""
    override = os.environ.get("ECONDL_CATALOG")
    if not _cut_over():
        return override or _DEFAULT_DB
    if override and os.path.normcase(os.path.realpath(override)) != os.path.normcase(os.path.realpath(_BUILD_DB)):
        raise RuntimeError(f"refused: after the econ cutover the catalogue is {_BUILD_DB}, not {override} "
                           "($ECONDL_CATALOG)")
    return _BUILD_DB


def is_expected() -> bool:
    """A local catalogue is there, or it was named, or the checkout's rule names it. One that is named and missing is
    an error of connect(), and no reason to ask the API."""
    return bool(os.environ.get("ECONDL_CATALOG")) or _cut_over() or os.path.exists(default_db())


def missing_in_checkout() -> str:
    """The message for a checkout of the library's repository that has no catalogue."""
    return (f"this checkout has no {default_db()}. Name a local catalogue with db= or $ECONDL_CATALOG to stay local.")


def connect(db: str | None = None) -> sqlite3.Connection:
    path = os.path.abspath(db or default_db())
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"catalog registry not found at {path!r}. "
            "Set $ECONDL_CATALOG or pass db=... to point at catalog.db. Without a local catalog, call "
            "bundle(series_ids=[...], api=...), which reads from the public API."
        )
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    # Source/series text was ingested as UTF-8; decode loosely so a stray byte
    # never crashes a read (registry is upstream-of-us, we only consume it).
    conn.text_factory = lambda b: b.decode("utf-8", "replace")
    conn.row_factory = sqlite3.Row
    return conn


def _row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    return dict(row) if row is not None else None


def search(query: str, *, limit: int = 20, db: str | None = None, source: str | None = None,
           api: str | None = None) -> list[dict[str, Any]]:
    """Find series in the catalogue; returns plain dict rows, at most ``limit``.

    Without a local catalogue (or with ``api=``) the API answers (``$ECONDL_API``,
    else the public one), and no key is needed. That list also has ``.total``,
    ``.total_is_lower_bound``, ``.suggested`` (the usual series for a common
    question) and ``.note``. ``source`` limits the search to one source.

    With a local catalogue this mirrors core/catalog.py::search (FTS5 with a LIKE
    fallback) over the LOCAL catalogue. The served /v1/catalog agrees only when it is given source=;
    without it the API has no LIKE fallback (it cannot be bounded on the hosted
    catalogue), so a global infix-only query can find rows here and none there
    (api/CONTRACT.md, GET /v1/catalog).
    """
    from . import _api
    from ._http import HttpClient
    address = _api.road(api, db)
    if address:
        return _api.search(HttpClient(address), query, source=source, limit=limit)
    only, its = (" AND s.source_id = ?", (source,)) if source else ("", ())
    conn = connect(db)
    try:
        try:
            rows = conn.execute(
                "SELECT s.* FROM series_fts f JOIN series s ON s.series_id = f.series_id "
                f"WHERE series_fts MATCH ?{only} LIMIT ?",
                (query, *its, limit),
            ).fetchall()
            if rows:
                return [dict(r) for r in rows]
        except sqlite3.OperationalError:
            pass  # no FTS table -> fall back to LIKE
        rows = conn.execute(
            f"SELECT s.* FROM series s WHERE (s.title LIKE ? OR s.series_id LIKE ?){only} LIMIT ?",
            (f"%{query}%", f"%{query}%", *its, limit),
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def get_series(series_id: str, *, db: str | None = None) -> dict[str, Any] | None:
    conn = connect(db)
    try:
        return _row_to_dict(
            conn.execute("SELECT * FROM series WHERE series_id = ?", (series_id,)).fetchone()
        )
    finally:
        conn.close()


def get_source(source_id: str, *, db: str | None = None) -> dict[str, Any] | None:
    conn = connect(db)
    try:
        return _row_to_dict(
            conn.execute("SELECT * FROM source WHERE source_id = ?", (source_id,)).fetchone()
        )
    finally:
        conn.close()


def get_license(license_id: str, *, db: str | None = None) -> dict[str, Any] | None:
    conn = connect(db)
    try:
        return _row_to_dict(
            conn.execute("SELECT * FROM license WHERE license_id = ?", (license_id,)).fetchone()
        )
    finally:
        conn.close()


def source_of(series_id: str) -> str:
    """The provider segment of a catalog id (the first ':'-delimited token)."""
    return series_id.split(":", 1)[0]
