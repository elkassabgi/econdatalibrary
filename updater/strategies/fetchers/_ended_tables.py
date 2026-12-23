"""Tables, files and indicators that the publisher ENDED while we still hold rows of them.

THE RULE. When the publisher answers a request for something of which we hold rows with a 404, a 403, another bad
status or an empty body, that is never "no data". Tally.missing_unit names it and the pass is `partial`. A thing that
the publisher ended for good would then keep its source partial for ever, so a person can write it here. After that a
missing answer for it is not an error: its stored rows stay, the note of the pass counts it and
the log names it.

WHAT THE LIST DOES NOT EXCUSE. A thing whose metadata comes, and whose data query is refused, is not ended: the
publisher still has it and we do not get it. Tally.missing_unit(refused=True) never asks this list.

EACH ENTRY ENDS. It has a date to look again, at most 400 days after the last look. From that date the name is
missing as every other one, the pass is partial and says that the entry is old, until a person looks and writes the
new dates.

A name is written here only in a reviewed change, with the date on which a person looked and what that person saw.
No program writes it. The list is asked only after a missing answer. So when the publisher serves the thing again, it
is read as every other one, whatever this list says.

    ENDED = {source_id: {name: (date looked, evidence, date to look again)}}

`name` is the name that the fetcher gives to Tally.missing_unit: the words before ": " in the note of the pass.
"""
from __future__ import annotations

import datetime as _dt

ENDED: dict[str, dict[str, tuple[str, str, str]]] = {}
MAX_DAYS = 400


def state(source: str, name: str) -> str | None:
    """"ended", "look again" for an entry whose date has come, or None for a name that is not in the list."""
    entry = ENDED.get(source, {}).get(name)
    if entry is None:
        return None
    return "look again" if _dt.date.today() >= _dt.date.fromisoformat(entry[2]) else "ended"


def check(ended: dict) -> None:
    """Raise ValueError and name each entry without a real date or without evidence. Called at import, so a list that
    cannot be read stops the fetchers and does not excuse anything."""
    bad = []
    for source, names in ended.items():
        for name, entry in names.items():
            try:
                looked, evidence, again = entry
                days = (_dt.date.fromisoformat(again) - _dt.date.fromisoformat(looked)).days
                if _dt.date.fromisoformat(looked) > _dt.date.today():
                    bad.append(f"{source} {name}: the date {looked} is in the future")
                if not 0 < days <= MAX_DAYS:
                    bad.append(f"{source} {name}: look again 1 to {MAX_DAYS} days after {looked}, not on {again}")
                if len(evidence.strip()) < 40:
                    bad.append(f"{source} {name}: say what was seen, and where")
            except (TypeError, ValueError, AttributeError):
                bad.append(f"{source} {name}: the entry must be (YYYY-MM-DD, evidence, YYYY-MM-DD)")
    if bad:
        raise ValueError("list of ended tables refused: " + "; ".join(bad))


check(ENDED)
