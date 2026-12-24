"""The catalogue mark of a series whose publisher shows no number for any period.

THE MARK is the key `no_values` of the JSON in series.metadata:
    {"no_values": "withheld"}    every period has the mark "(D)": the publisher withholds the value
    {"no_values": "not_shown"}   every period has a mark in place of a number, and not all of them are "(D)"
Draft PR 435 makes the API read it and answer 404; until that is live, the mark only takes the dates of the
row away.

A marked row has no start_date and no end_date (NULL): there is no observation. The dates come back with a number.

RULES. All other metadata keys stay. The mark goes away in the same step in which a CSV with a number is published, or the
series stays at 404 once PR 435 is live. A writer that replaces the metadata of a row must keep this key.

This module opens nothing: the caller (updater/catalogue_marks.py) gives an open connection, under the catalogue's writer
lock, and commits.
"""
from __future__ import annotations

import json

KEY = "no_values"
WITHHELD, NOT_SHOWN = "withheld", "not_shown"
WORDS = (WITHHELD, NOT_SHOWN)


def word_of(marks) -> str:
    """The word that is true for the publisher's marks of all shown periods. A missing mark, or no period: the word that
    claims less."""
    marks = list(marks)
    return WITHHELD if marks and all(m == "(D)" for m in marks) else NOT_SHOWN


def with_mark(metadata: "str | None", word: "str | None") -> "str | None":
    """The metadata text with the mark set to `word`, or without the mark (word None). The same object when nothing
    changes. ValueError for a text that is not a JSON object: it is not replaced."""
    if word is not None and word not in WORDS:
        raise ValueError(f"not a word of the mark: {word!r}")
    meta = json.loads(metadata) if metadata else {}
    if not isinstance(meta, dict):
        raise ValueError("the metadata is not a JSON object")
    if meta.get(KEY) == word:                    # None: no key, nothing to take away
        return metadata
    if word is None:
        meta.pop(KEY)
    else:
        meta[KEY] = word
    return json.dumps(meta, ensure_ascii=False)


def marked(conn, ids) -> dict:
    """{series_id: word} of those of `ids` whose catalogue row has the mark now. By primary key."""
    out = {}
    for sid in ids:
        r = conn.execute("SELECT metadata FROM series WHERE series_id=?", (sid,)).fetchone()
        if r is None or not r[0] or f'"{KEY}"' not in r[0]:
            continue
        try:
            w = json.loads(r[0]).get(KEY)
        except (ValueError, AttributeError):
            continue
        if w is not None:
            out[sid] = w
    return out


def set_marks(conn, words: dict, dates: "dict | None" = None) -> dict:
    """Write {series_id: word, or None to take the mark away}, with the dates: NULL beside a mark, and, when the mark goes,
    dates[series_id] = (first, last) of the published CSV (not given: the dates stay as they are). Returns {"changed",
    "same", "absent", "unreadable"}, each a list of ids. `absent`: no catalogue row; `unreadable`: metadata that is not a
    JSON object, left as it is."""
    out: dict = {"changed": [], "same": [], "absent": [], "unreadable": []}
    for sid, word in words.items():
        r = conn.execute("SELECT metadata, start_date, end_date FROM series WHERE series_id=?", (sid,)).fetchone()
        if r is None:
            out["absent"].append(sid)
            continue
        try:
            new = with_mark(r[0], word)
        except ValueError:
            if word is not None and word not in WORDS:
                raise
            out["unreadable"].append(sid)
            continue
        span = tuple(r[1:])
        if word is not None:
            span = (None, None)
        elif new != r[0] and (dates or {}).get(sid):
            span = tuple(dates[sid])
        if (new, *span) == tuple(r):
            out["same"].append(sid)
            continue
        conn.execute("UPDATE series SET metadata=?, start_date=?, end_date=? WHERE series_id=?", (new, *span, sid))
        out["changed"].append(sid)
    return out
