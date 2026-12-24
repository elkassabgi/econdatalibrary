"""One rule for every error text: it holds no query of a request address.

The host and the path of an address say what failed; the query is not needed. Every error text passes this rule when it
is written and when it is read (updater/errors.py, updater/state.py, updater/health.read_runs, updater/send_digest.py,
tools/gen_runbook.py). Clean a text BEFORE it is cut. Standard library only and no import from this package, so jobs/,
tools/ and connectors/ use it too.

NOT covered by the patterns: a value in the path or in user:password@host, a "?" followed by text without "=", and a
parameter whose name was cut off at its start. A caller that holds the value gives it as `key`: it is then replaced
in every form.
"""
from __future__ import annotations

import contextlib
import re
import urllib.parse

REMOVED = "[query removed]"
# "?" (also percent-coded, once or twice) and the text up to the next SPACE. Not up to a quote or a bracket: those are
# legal in a query (`for=us:*`, `(a)`). Whether it is a query is decided in _query(), so one pass reads each character once.
_ADDRESS = re.compile(r"(?:\?|%(?:25)*3[Ff])\S*")
_EQUALS = re.compile(r"=|%(?:25)*3[Dd]")
_CLOSING = ";,)]}'\""             # after an address these belong to the text: notes are joined with "; " and split there

_NAME = (r"(?:api[_-]?key|registration[_-]?key|user[_-]?id|subscription[_-]?key|access[_-]?token|client[_-]?secret"
         r"|&(?:amp;)?key|%(?:25)*26key)")
_QUOTE = r"\\*['\"]"              # a quote in a repr of a repr, or in JSON inside JSON, has backslashes before it
_VALUE = r"[^\s,;)}\]&'\"\\]+"
_DONE = r"(?!\[query removed\])"
_PARAMETER = re.compile(                                              # name=value, 'name': 'value', ('name', 'value')
    rf"(?i)({_NAME}(?:{_QUOTE}\s*[:=,]|\s*(?:=|:|%(?:25)*3D))\s*(?:{_QUOTE})?){_DONE}{_VALUE}")
_NAME_VALUE = re.compile(                                             # 'ParameterName': 'USERID', 'ParameterValue': '...'
    rf"(?i)(ParameterName\W{{1,12}}{_NAME}\W{{1,12}}ParameterValue{_QUOTE}\s*[:=]\s*(?:{_QUOTE})?){_DONE}{_VALUE}")
_TOKEN = re.compile(r"(?i)(\bBearer\s+|\btoken\s*=\s*)[A-Za-z0-9._~+/=-]{16,}")


def _query(m) -> str:
    s = m.group(0)
    if not _EQUALS.search(s):
        return s
    return "?" + REMOVED + s[len(s.rstrip(_CLOSING)):]


def no_request_query(text, key=None):
    """`text` without the query of any address in it, and without `key` if the caller holds one. None stays None; any
    other object is read as its str(). A cleaned text stays the same when it is cleaned again."""
    if text is None:
        return None
    s = _ADDRESS.sub(_query, str(text))
    for p in (_NAME_VALUE, _PARAMETER, _TOKEN):
        s = p.sub(lambda m: m.group(1) + REMOVED, s)
    if key and len(str(key)) >= 8:                                    # a shorter text is no key and could be a word
        for form in {str(key), urllib.parse.quote(str(key), safe=""), urllib.parse.quote_plus(str(key))}:
            s = s.replace(form, REMOVED)
    return s


@contextlib.contextmanager
def clean_request_errors(key=None):
    """Around one request that has no handler of its own: its error leaves as a RuntimeError with the cleaned text, and
    the original is not chained."""
    try:
        yield
    except Exception as e:  # noqa: BLE001 - every error is raised again
        raise RuntimeError(no_request_query(f"{type(e).__name__}: {e}", key)) from None
