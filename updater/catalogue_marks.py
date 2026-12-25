"""The one place in the updater that writes catalogue rows: the marks in series.metadata, and the dates that go with them.

write_marks(): no_values, of a series without a published number (core/no_values.py says what the mark is).
write_row(): the metadata and the dates of one row, for tools/year_files.py (a table that is given in one file for each year).

After T0 the write needs the catalogue's single-writer lock. A pass holds it already for its whole run, and
catalog_path.write_session then takes nothing; any other caller takes it here.

orchestrate._tell_catalogue calls write_marks(). It books the result in state.db and queues the rows for the catalogue sync.
config.NO_VALUES_MARKS decides if it calls at all."""
from __future__ import annotations

from core import catalog_path, no_values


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


def write_row(path: str, series_id: str, change) -> bool:
    """Read (metadata, start_date, end_date) of one row, ask change(row) for the new three, and write them, in one transaction
    under the writer lock. The row is None when the id is not in the catalogue; change() raises then. None from change() =
    nothing to write. True = the row was written."""
    with catalog_path.write_session():
        con = catalog_path.connect_path(path, write=True, timeout=30.0)
        try:
            con.execute("BEGIN IMMEDIATE")
            new = change(con.execute("SELECT metadata, start_date, end_date FROM series WHERE series_id=?", (series_id,)).fetchone())
            if new is not None:
                con.execute("UPDATE series SET metadata=?, start_date=?, end_date=? WHERE series_id=?", (*new, series_id))
                con.commit()
        finally:
            con.close()
    return new is not None
