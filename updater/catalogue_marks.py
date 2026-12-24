"""The one place in the updater that writes catalogue rows: the no_values mark of a series without a published number, and
the dates that go with it (core/no_values.py says what the mark is).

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
