"""Tables, files and indicators that the publisher ENDED while we still hold rows of them.

THE RULE. When the publisher answers a request for something of which we hold rows with a 404, a 403, another bad
status or an empty body, that is never "no data". Tally.missing_unit names it and the pass is `partial`. A thing that
the publisher ended for good would then keep its source partial for ever, so a person can write it here. After that a
missing answer for it is not an error: its stored rows stay, the note of the pass counts it and
the log names it.

A name is written here only in a reviewed change, with the date on which a person looked and what that person saw.
No program writes it. The list is asked only after a missing answer. So when the publisher serves the thing again, it
is read as every other one, whatever this list says.

    ENDED = {source_id: {name: (date looked, evidence)}}

`name` is the name that the fetcher gives to Tally.missing_unit: the words before ": " in the note of the pass.
"""
from __future__ import annotations

import datetime as _dt

ENDED: dict[str, dict[str, tuple[str, str]]] = {}


def check(ended: dict) -> None:
    """Raise ValueError and name each entry without a real date or without evidence. Called at import, so a list that
    cannot be read stops the fetchers and does not excuse anything."""
    bad = []
    for source, names in ended.items():
        for name, entry in names.items():
            try:
                looked, evidence = entry
                if _dt.date.fromisoformat(looked) > _dt.date.today():
                    bad.append(f"{source} {name}: the date {looked} is in the future")
                if len(evidence.strip()) < 40:
                    bad.append(f"{source} {name}: say what was seen, and where")
            except (TypeError, ValueError, AttributeError):
                bad.append(f"{source} {name}: the entry must be (YYYY-MM-DD, evidence)")
    if bad:
        raise ValueError("list of ended tables refused: " + "; ".join(bad))


check(ENDED)
