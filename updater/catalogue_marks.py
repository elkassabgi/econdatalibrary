"""The one place in the updater that writes catalogue rows: the no_values mark of a series without a published number, and
the dates that go with it (core/no_values.py says what the mark is).

After T0 the write needs the catalogue's single-writer lock. A pass holds it already for its whole run, and
catalog_path.write_session then takes nothing; any other caller takes it here.

orchestrate._tell_catalogue calls write_marks(). It books the result in state.db and queues the rows for the catalogue sync.
config.NO_VALUES_MARKS decides if it calls at all."""
from __future__ import annotations

import pathlib
import sqlite3

from core import catalog_path, no_values
from core.cutover import is_cut_over
from updater import config


def write_marks(path: str, rows) -> dict:
    """Write the mark of each of `rows` (series_id, word, first_date, last_date: rows of state.db's csv_no_numbers) into the
    catalogue at `path`, in one transaction, under the writer lock. Returns no_values.set_marks's answer."""
    words = {r["series_id"]: r["word"] or None for r in rows}
    dates = {r["series_id"]: (r["first_date"], r["last_date"]) for r in rows if r["first_date"]}
    with catalog_path.write_session():
        con = catalog_path.connect_path(path, write=True, timeout=30.0)
        try:
            got = no_values.set_marks(con, words, dates)
            con.commit()
        finally:
            con.close()
    return got


def main() -> int:
    """By hand, after T0: write the marks that wait in state.db now, not at a later derive of their source. state.db is only
    read: a later derive finds these rows right, settles them and queues them for the catalogue sync."""
    if config.NO_VALUES_MARKS is not True or not is_cut_over():
        print("refused: NO_VALUES_MARKS is off in updater/config.py, or it is before T0")
        return 1
    uri = pathlib.Path(config.STATE_DB).resolve().as_uri() + "?mode=ro"
    con = sqlite3.connect(uri, uri=True, timeout=30.0)  # plain-open: the updater's state.db, read only
    try:
        con.row_factory = sqlite3.Row
        rows = con.execute("SELECT series_id, word, first_date, last_date FROM csv_no_numbers WHERE told=0").fetchall()
    finally:
        con.close()
    got = write_marks(catalog_path.catalog_path(), rows)
    print(f"{len(rows):,} row(s) waited: " + ", ".join(f"{k} {len(v):,}" for k, v in got.items()))
    return 0


if __name__ == "__main__":
    with catalog_path.write_session():
        code = main()
    raise SystemExit(code)
