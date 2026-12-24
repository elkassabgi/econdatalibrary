"""The lines about published values in the health report and in the daily mail: one text for both. It needs the standard
library and updater/config.py only, so the mail can say them also when the install of the packages failed."""
from datetime import timedelta

from . import config

# How long an accepted loss of published numbers stands in the health report and in the daily mail.
WITHDRAWN_SHOWN_DAYS = 14


def value_lines(db, now) -> list:
    """The lines of the health report and of the daily mail about published values, from an open state.db: the stored
    numbers, and the stored zeros, that became empty in the last WITHDRAWN_SHOWN_DAYS days because the publisher prints a
    mark, the new editions that wait for a person, the notes of the loaders (series that stand still), and the series that have no published number. [] when there is nothing to say. A state
    file without the tables RAISES (StateStore makes them): the caller says that it could not look."""
    why = "a later pass tries again" if config.NO_VALUES_MARKS is True else "NO_VALUES_MARKS is off"
    since = (now - timedelta(days=WITHDRAWN_SHOWN_DAYS)).strftime("%Y-%m-%dT%H:%M:%S")
    out = []
    for sid, unit, at, cells, covered, by, sample in db.execute(
            "SELECT source_id, unit_id, noted_utc, cells, covered, allowed_by, sample FROM values_withdrawn "
            "WHERE noted_utc >= ? AND cells > 0 ORDER BY noted_utc DESC, source_id, unit_id", (since,)):
        out.append(f"  {sid} {unit}: {cells:,} stored number(s) other than 0 (of {covered:,} in the answer) became empty, "
                   f"{str(at)[:10]}, {by}: the publisher's answer has a mark there; gone from the stored table, e.g. {sample}")
    for sid, day, zeros, groups in db.execute(
            "SELECT source_id, substr(noted_utc, 1, 10), sum(zeros), count(*) FROM values_withdrawn "
            "WHERE noted_utc >= ? AND zeros > 0 GROUP BY 1, 2 ORDER BY 2 DESC, 1", (since,)):
        out.append(f"  {sid}: {zeros:,} stored 0 in {groups:,} group(s) became empty, {day}: the publisher's answer has a mark "
                   f"there, so it may not have been a zero; no limit applies to these")
    for sid, unit, day, cells, covered, sample, name in db.execute(
            "SELECT source_id, unit_id, since_utc, cells, covered, sample, edition_id FROM editions_refused ORDER BY 3, 1, 2"):
        out.append(f"  {sid} {unit}: NOT RENEWED since {str(day)[:10]}, a person must decide. The publisher's new edition has no row for "
                   f"{cells:,} of {covered:,} stored numbers, e.g. {sample}. Until then our old numbers stay. After a look at the "
                   f"publisher's table: py tools/accept_edition.py {sid} {unit} {name} --by NAME")
    for sid, day, note in db.execute("SELECT source_id, substr(noted_utc, 1, 10), note FROM mail_notes WHERE noted_utc >= ? "
                                     "ORDER BY noted_utc DESC, source_id", (since,)):
        out.append(f"  {sid}, {day}: {note}")
    # an older CSV: each such id had stored numbers once, and only the mark in the catalogue makes the API refuse the file,
    # once PR 435 is live
    for sid, n, withheld, untold, older in db.execute(
            "SELECT source_id, sum(word<>''), sum(word='withheld'), sum(told=0), sum(word<>'' AND told=0) "
            "FROM csv_no_numbers GROUP BY source_id ORDER BY source_id"):
        out.append(f"  {sid}: {n:,} series without a published number ({withheld or 0:,} withheld in all periods); no new "
                   f"CSV was written"
                   + (f"; an older CSV can still be served, with the old numbers, for {older:,} of them" if older else "")
                   + (f"; the catalogue mark of {untold:,} is NOT WRITTEN YET ({why})" if untold else ""))
    return out
