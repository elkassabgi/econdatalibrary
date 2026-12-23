"""Which sources write new rows to keys that no catalogue id reaches, because the FORM of the key changed?

THE SILENT FAILURE (ledger R1725). A publisher adds or fills one slot of a key. The store then holds the
series twice: the old key, which the catalogue names and nobody writes any more, and the new key, which gets
every new row. Row counts grow, the run says `ok`, the newest date of the source moves, and each user gets the
old data. imf_gfssoo_direct was in this state from 2026-10-28. Only a comparison of the KEYS shows it.

READ-ONLY. It reads two databases (the series_cursor table of the state store and the ids of the catalogue) and,
with --keys, one column of a parquet file or a text list. No values, no D1, no network, no credentials.

    python tools/audit_key_form_drift.py --state COPY --catalog COPY --prefix imf_
    python tools/audit_key_form_drift.py --state COPY --catalog COPY --source X --keys X=keys.parquet

VERDICT PER SOURCE (first that applies)
  FORK        a catalogued key and an uncatalogued key are the same series in two forms. The catalogued one is
              what users get. `newer` counts the pairs whose uncatalogued key has the later date.
  BRIDGED     the catalogue id's own key is absent; only another form of it has rows. Served only if the source
              has its own resolver - look.
  MIXED       two slot counts inside one flow, but no pair found. The weak sign: a new slot that is FILLED on
              every series leaves no pair. Look.
  UNMEASURED  no cursors, no catalogue ids, or a cursor list that stopped at the cap. Not a pass.
  TABLE       no catalogue id is a key of its own (one id serves many keys), and no sign was found.
  CLEAN       catalogued keys found, no sign.

Exit 1 when a source is FORK. The counts of all verdicts are always printed.
"""
from __future__ import annotations

import argparse
import os
import sqlite3
import sys
from collections import defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import catalog_path                                          # noqa: E402
from updater import key_form                                           # noqa: E402

CURSOR_CAP = 50_000                 # updater/strategies/fetchers/_common.CURSOR_CAP (a test pins the two)
ORDER = ("FORK", "BRIDGED", "MIXED", "UNMEASURED", "TABLE", "CLEAN")


def judge(cursors: dict, natives: set, dims=None, capped: bool = False) -> dict:
    """The verdict for one source. `cursors` {store key: last date or None}; `natives` the catalogue ids
    without the `<source>:` prefix; `dims` the pinned slots when known."""
    r = {"keys": len(cursors), "ids": len(natives), "forks": 0, "newer": 0, "bridged": 0, "mixed_flows": 0,
         "example": ""}
    exact = natives & set(cursors)
    r["exact"] = len(exact)
    loose = [k for k in cursors if k not in natives]
    forms = [key_form.slot_form, key_form.punctuation_form]
    if dims:
        forms.append(lambda k: key_form.attribute_form(k, dims))
    pairs: dict = {}
    if natives and loose:
        for f in forms:
            by = key_form.single_owner(natives, f)
            for u in loose:
                form = f(u)
                c = by.get(form) if form is not None else None
                if c is not None:
                    pairs.setdefault(u, c)
    for u, c in sorted(pairs.items()):
        if c in exact:
            r["forks"] += 1
            du, dc = cursors[u], cursors[c]
            if du and dc and str(du) > str(dc):
                r["newer"] += 1
            r["example"] = r["example"] or f"{c} | {u}"
        else:
            r["bridged"] += 1
    if not r["example"] and pairs:
        u, c = min(pairs.items())
        r["example"] = f"{c} | {u}"
    shapes = defaultdict(set)
    for k in cursors:
        head, parts, qual = key_form.split_key(k)
        if not qual:
            shapes[head].add(len(parts))
    r["mixed_flows"] = sum(1 for s in shapes.values() if len(s) > 1)
    if r["forks"]:
        v = "FORK"
    elif r["bridged"]:
        v = "BRIDGED"
    elif r["mixed_flows"]:
        v = "MIXED"
    elif not cursors or not natives or capped:
        v = "UNMEASURED"
    elif not exact:
        v = "TABLE"
    else:
        v = "CLEAN"
    r["verdict"] = v
    return r


def _state(path: str) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{path}?mode=ro&immutable=1", uri=True)  # plain-open: a state.db copy, read-only


def _keys_file(path: str) -> dict:
    if path.endswith(".parquet"):
        import duckdb                                                  # noqa: PLC0415
        con = duckdb.connect()
        try:
            return {k: str(d) for k, d in con.execute(
                "SELECT series_key, max(obs_date) FROM read_parquet(?) GROUP BY 1", [path]).fetchall()}
        finally:
            con.close()
    with open(path, encoding="utf-8") as fh:
        return {ln.strip(): None for ln in fh if ln.strip()}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--state", required=True, help="a COPY of state.db that nothing writes (opened immutable)")
    ap.add_argument("--catalog", required=True, help="a copy of the catalogue, read-only (after T0 only the build itself)")
    ap.add_argument("--source", action="append", default=[])
    ap.add_argument("--prefix", default="")
    ap.add_argument("--keys", action="append", default=[], metavar="SOURCE=FILE",
                    help="read this source's keys from a parquet or a text list instead of its cursors")
    ap.add_argument("--out", help="also write the table as TSV")
    a = ap.parse_args(argv)
    from jobs import ingest_imf_direct as ing                          # noqa: PLC0415
    from updater import registry                                       # noqa: PLC0415
    files = dict(x.split("=", 1) for x in a.keys)
    names = [e["source_id"] for e in registry.load().get("sources", [])]
    names = [n for n in names if (not a.source or n in a.source) and n.startswith(a.prefix)]
    unknown = sorted((set(a.source) | set(files)) - set(names))
    if unknown:
        ap.error(f"not a selected registry source: {unknown}")
    sdb, cdb = _state(a.state), catalog_path.connect_path(a.catalog, write=False)
    cols = ("source", "verdict", "keys", "ids", "exact", "forks", "newer", "bridged", "mixed_flows", "example")
    lines, count = ["\t".join(cols)], defaultdict(int)
    print(lines[0], flush=True)
    for sid in names:
        if sid in files:
            cur = _keys_file(files[sid])
        else:
            cur = {k: d for k, d in sdb.execute(
                "SELECT series_key, last_obs_date FROM series_cursor WHERE source_id=?", (sid,))}
        # a key range, never `source_id = ?`: the catalogue has one index, the primary key
        ids = {i[len(sid) + 1:] for (i,) in cdb.execute(
            "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?", (sid + ":", sid + ";"))}
        # some stores keep the source prefix in the key itself
        cur = {(k[len(sid) + 1:] if k.startswith(sid + ":") else k): d for k, d in cur.items()}
        capped = sid not in files and len(cur) == CURSOR_CAP
        # A retired form that the fold has copied to the public keys is no fork any more. One key of it with later
        # data than its public key, and all of them count: the fold has not run, or something writes them again.
        pins, retired = ing.key_forms(sid)
        public, copies = key_form.split_retired(list(cur), pins, retired)
        if copies and not key_form.unfolded({k: str(d or "") for k, d in cur.items()}, copies):
            print(f"# {sid}: {len(copies):,} key(s) of the retired form, all folded into their public keys", flush=True)
            cur = {k: cur[k] for k in public}
        r = judge(cur, ids, pins, capped=capped)
        count[r["verdict"]] += 1
        lines.append("\t".join(str({**r, "source": sid}[c]) for c in cols))
        print(lines[-1], flush=True)
    sdb.close()
    cdb.close()
    print(f"\n{len(names)} source(s): " + ", ".join(f"{v} {count[v]}" for v in ORDER))
    if a.out:
        with open(a.out, "w", encoding="utf-8", newline="\n") as fh:
            fh.write("\n".join(lines) + "\n")
    return 1 if count["FORK"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
