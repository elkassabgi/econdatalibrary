"""The public ids of bls and the period rule, in ONE place (resolver, bulk derive, cataloguer and fetcher use it).

ID FORMS (native part, after "bls:"). They never change:
  <BLS id>                one series, exactly as BLS writes it:      CUUR0000SA0
  table:<survey>          every series of a survey in one file:      table:nw
  table:<survey>:<head>   the series whose id starts with <head>; the length of <head> is fixed per survey
                          (tools/bls_grain.json). A head is upper case, so it is never the word "other". No "#" in a
                          public id: a link loses what follows it, and the withheld list refuses it.
  table:<survey>:other[:<head>]
                          for a survey published as single series: the rows that the period rule keeps out of them.

THE PERIOD RULE. The store keeps BLS's `period`; the served CSV (series_id,obs_date,value) has no column for it. BLS
puts averages beside the points: M13 (annual average of a monthly series), Q05, S03. ingest_bls.parse_obs_date dates
these 31 December, and S02 has the same date as Q03 (1 July). In one series they are false points or two values on one
date (282,931 such pairs in the store, NUMBERS.md line 163). So:
  * the MAIN period of a series is the finest that it has: M01-M12, else Q01-Q04, else S01/S02, else A01, M13, Q05, S03;
  * a single series holds its main period only;
  * every other row keeps its value and gets its own series_id in the CSV: "<BLS id>|period=<M13|Q05|S03|A01|Q|S>".
    It is served in the table of the survey, or in table:<survey>:other. No stored value is lost.
Rows without a value or a date are not served (the CSV would say "nan")."""
from __future__ import annotations

import re

SOURCE = "bls"
TABLE = "table:"
OTHER = ":other"
# rank -> (label in a CSV id, frequency in the catalogue); a smaller rank is finer
RANKS = {1: ("M", "M"), 2: ("Q", "Q"), 3: ("S", "S"), 4: ("A01", "A"), 5: ("M13", "A"), 6: ("Q05", "A"),
         7: ("S03", "A")}
_RANK_OF = {**{f"M{i:02d}": 1 for i in range(1, 13)}, **{f"Q{i:02d}": 2 for i in range(1, 5)},
            "S01": 3, "S02": 3, "A01": 4, "M13": 5, "Q05": 6, "S03": 7}
# the same map in SQL, for the bulk derive (tests/test_bls_publish.py holds the two equal)
RANK_SQL = "CASE period " + " ".join(f"WHEN '{p}' THEN {r}" for p, r in _RANK_OF.items()) + " END"


HEAD = "[A-Z0-9_.-]+"
_TABLE_RE = re.compile(rf"{TABLE}(?P<survey>[a-z0-9]{{2}})(?P<other>{OTHER})?(?::(?P<head>{HEAD}))?")


def rank(period: str) -> int:
    try:
        return _RANK_OF[period]
    except KeyError:
        raise ValueError(f"bls: unknown period code {period!r}") from None


def parse_table(native: str) -> tuple:
    """'table:...' -> (survey, head or None, is_other). Anything else raises: an id that is not understood must
    never be skipped."""
    if not native.startswith(TABLE):
        raise ValueError(f"not a bls table id: {native!r}")
    m = _TABLE_RE.fullmatch(native)
    if not m:
        raise ValueError(f"not a bls table id: {native!r}")
    return m["survey"], m["head"], bool(m["other"])


def survey_of(native: str) -> str:
    """'CUUR0000SA0' -> 'cu'; 'table:ca:CAU' -> 'ca'; 'table:cu:other' -> 'cu'."""
    return parse_table(native)[0] if native.startswith(TABLE) else native[:2].lower()


def table_id(survey: str, other: bool = False) -> str:
    """The id of a survey's only table. One of several has ":" and its head after it (tools/bls_publish.py unit_sql)."""
    return TABLE + survey + (OTHER if other else "")


class PublicKeys:
    """Which public ids does a changed store series touch? Built once from the catalogue's native ids.

    `of(series_id)` returns EVERY public id that serves a row of the series. table:<survey>:other is in it whenever it
    is public: whether the changed row is an average is not asked. Too much is safe, too little is not."""

    def __init__(self, natives):
        self.series: set = set()
        self._whole: dict = {}                     # survey -> [whole-survey ids]
        self._parts: dict = {}                     # survey -> {head: [ids]}
        for n in natives:
            if not n.startswith(TABLE):
                self.series.add(n)
                continue
            sv, head, _other = parse_table(n)      # raises on a form it does not know
            if head:
                self._parts.setdefault(sv, {}).setdefault(head, []).append(n)
            else:
                self._whole.setdefault(sv, []).append(n)
        self._lens = {sv: sorted({len(h) for h in p}) for sv, p in self._parts.items()}

    def surveys(self) -> set:
        return {survey_of(s) for s in self.series} | set(self._whole) | set(self._parts)

    def of(self, series_id: str) -> list:
        sv = survey_of(series_id)
        out = [series_id] if series_id in self.series else []
        out += self._whole.get(sv, ())
        parts = self._parts.get(sv, {})
        for n in self._lens.get(sv, ()):
            out += parts.get(series_id[:n], ())
        return out


def public_keys_for(series_id: str, public) -> list:
    """PublicKeys(public).of(series_id), for one question. For many series build PublicKeys once."""
    return PublicKeys(public).of(series_id)


def apply_period_rule(table, rule: str):
    """Rows of WHOLE series (series_id, obs_date, value, period) -> the rows to serve. rule: "main" (a single
    series), "other" (only the rows that "main" leaves out), "table" (all rows). Two values on one (id, date) raise:
    a file with two answers is not served."""
    import pandas as pd                                                  # noqa: PLC0415
    import pyarrow as pa                                                 # noqa: PLC0415
    if rule not in ("main", "other", "table"):
        raise ValueError(f"bls: unknown period rule {rule!r}")
    if "period" not in table.column_names:
        raise ValueError("the stored bls file has no column \"period\", so its annual averages (M13, Q05, S03) cannot be told "
                         "from its points: nothing is served from it")
    df = table.select(["series_id", "obs_date", "value", "period"]).to_pandas(date_as_object=True)
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df[df["value"].notna() & df["obs_date"].notna()]
    df = df.assign(series_id=df["series_id"].astype(str))
    ranks = df["period"].map({p: rank(p) for p in df["period"].unique()}).astype(int)
    is_main = ranks == ranks.groupby(df["series_id"]).transform("min")
    if rule == "main":
        df = df[is_main]
    else:
        tagged = df["series_id"] + "|period=" + ranks.map({r: v[0] for r, v in RANKS.items()}).astype(str)
        df = df.assign(series_id=df["series_id"].where(is_main, tagged))
        if rule == "other":
            df = df[~is_main]
    df = df[["series_id", "obs_date", "value", "period"]]
    df = df.drop_duplicates(["series_id", "obs_date", "value"])          # the legacy double rows are exact copies
    twice = df[df.duplicated(["series_id", "obs_date"], keep=False)]
    if len(twice):
        raise ValueError(f"bls: {len(twice)} rows give more than one value for a series and date, "
                         f"for example {twice.iloc[0]['series_id']} {twice.iloc[0]['obs_date']}")
    return pa.Table.from_pandas(df, preserve_index=False)
