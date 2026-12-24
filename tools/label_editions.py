"""Name the edition in the titles and the metadata of maddison and of the four data sets of ggdc.

WHY (2026-12-24, all 14,998 public ggdc titles read). 6,688 ggdc ids have a title that another ggdc id has too:
    ggdc:MADDISON:<var>:<ISO>     Maddison 2020   338 of 338
    ggdc:MADDISON23:<var>:<ISO>   Maddison 2023   338 of 338
    ggdc:PWT10:<var>:<ISO>        PWT 10.0        3,006 of 7,159
    ggdc:PWT11:<var>:<ISO>        PWT 11.0        3,006 of 7,163
With the edition before the country no title is shared any more: "Real GDP per capita in 2011$, Maddison 2020 - Italy".
maddison:<var>:<ISO> changes from edition 2020 to 2023 and gets the same label.
The metadata text comes from configs/series_metadata.yaml through core/build_series_metadata.managed(), so a later
full build writes the same text again. The name and the attribution of the source `maddison` come from
configs/sources.yaml. One terms link belongs to a whole source, so the release pages stand in the metadata.

WHEN. Only after T0 (before it the search index in the cloud would cost full scans) and only when the store of
maddison carries edition 2023 (its sidecar says so): a 2023 label on 2020 values would be a new fault.

    python tools/label_editions.py            # read only: counts and examples
    python tools/label_editions.py --apply    # writes the catalogue build in one transaction

THE WAY TO THE USER after T0 is the blue/green swap, tools/selfhost/swap.py: it copies the build and
makes the search index new from its series rows. There is no list of ids to lose: a run that stops writes nothing, and the next run finds the same rows.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import build_series_metadata as bsm  # noqa: E402
from core import catalog_path, cutover  # noqa: E402 - the one catalogue resolver, the one T0 flag

EDITIONS = (("maddison:", "Maddison 2023"), ("ggdc:MADDISON:", "Maddison 2020"), ("ggdc:MADDISON23:", "Maddison 2023"),
            ("ggdc:PWT10:", "PWT 10.0"), ("ggdc:PWT11:", "PWT 11.0"))


def stored_edition() -> str:
    """The edition that the store of maddison carries, from the sidecar that its fetcher writes."""
    from updater import blob                                 # noqa: PLC0415
    raw = blob.store_reader().get("clean_full/maddison/_workbook_vintage.json")
    return str(json.loads(raw).get("edition") or "2020") if raw else "none"


def label(sid: str) -> "str | None":
    return next((e for p, e in EDITIONS if sid.startswith(p)), None)


def new_title(title: str, edition: str) -> str:
    """The edition before the last ' - ' (the country). Raises on a title of another form; repeats itself."""
    head, sep, country = title.rpartition(" - ")
    if not sep or not head or not country:
        raise ValueError(f"no '<variable> - <country>' in {title!r}")
    return title if head.endswith(f", {edition}") else f"{head}, {edition} - {country}"


def plan(con, cfg) -> list:
    """[(series_id, title, metadata json)] for the rows that change."""
    sources = {r[0]: {"name": r[1], "homepage": r[2]} for r in con.execute("SELECT source_id, name, homepage FROM source")}
    out = []
    for sid, src, title, meta in con.execute(
            "SELECT series_id, source_id, title, metadata FROM series WHERE source_id IN ('maddison', 'ggdc')").fetchall():
        edition = label(sid)
        if edition is None:
            raise ValueError(f"{sid}: no edition is known for this id")
        old = json.loads(meta) if meta else {}
        t = new_title(title, edition)
        m = bsm.managed(cfg, sid, src, sources.get(src) or {}, old)
        if t != title or m != old:
            out.append((sid, t, json.dumps(m, ensure_ascii=False)))
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(allow_abbrev=False)
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    if a.apply:
        if not cutover.is_cut_over():
            raise SystemExit("refused: --apply runs only after T0; nothing written")
        if stored_edition() != "2023":
            raise SystemExit(f"refused: the store of maddison carries edition {stored_edition()}, not 2023; nothing written")
    with open(bsm.YAML, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    with open(os.path.join(ROOT, "configs", "sources.yaml"), encoding="utf-8") as f:
        src = yaml.safe_load(f)["sources"]["maddison"]
    con = catalog_path.connect(write=a.apply, timeout=600)
    try:
        if a.apply:                                          # first: the citation is made from the source's name
            con.execute("UPDATE source SET name=?, attribution=?, terms_url=? WHERE source_id='maddison'",
                        (src["name"], src["attribution"], src["terms_url"]))
        rows = plan(con, cfg)
        n = {p: sum(r[0].startswith(p) for r in rows) for p, _ in EDITIONS}
        print("rows that change:", n)
        for r in rows[:1] + rows[-1:]:
            print("  ", r[0], "|", r[1])
        if not a.apply:
            return 0
        shared = con.execute("SELECT COUNT(*) FROM series WHERE source_id='ggdc'").fetchone()[0]
        con.executemany("UPDATE series SET title=?, metadata=? WHERE series_id=?", [(t, m, s) for s, t, m in rows])
        if rows and con.execute("SELECT 1 FROM sqlite_master WHERE name='series_fts'").fetchone():
            ids = [r[0] for r in rows]                       # one statement each: the id column is not indexed
            con.execute("DELETE FROM series_fts WHERE series_id IN (SELECT value FROM json_each(?))", (json.dumps(ids),))
            con.execute("INSERT INTO series_fts(series_id, title, geography) SELECT series_id, title, geography "
                        "FROM series WHERE series_id IN (SELECT value FROM json_each(?))", (json.dumps(ids),))
        shared -= con.execute("SELECT COUNT(DISTINCT title) FROM series WHERE source_id='ggdc'").fetchone()[0]
        if shared:
            raise SystemExit(f"refused: {shared} ggdc titles would still be shared; nothing written")
        con.commit()
    finally:
        con.close()
    print(f"applied {len(rows):,} rows in the catalogue build")
    print(cutover.next_steps("NEXT: publish the catalogue."))
    return 0


if __name__ == "__main__":
    if "--apply" not in sys.argv[1:]:
        main()                               # reads only: no lock
    else:
        with catalog_path.write_session():   # after T0: the single-writer lock
            main()
