"""The plan for InputOutput, ITA, MNE and six yearly tables of GDPbyIndustry under their new ids. Offline; writes only --out.

    python tools/prepare_bea_four.py --read R --old O --out P [--lost FILE=N ...]

R is a complete reading of tools/read_bea_four.py, O the stored clean_full/bea. P is a plan folder for the steps store, csvs, rows, d1 and
old-out of tools/publish_bea_regional.py. In it:

    26 files with series     every id is new; what the key is, stands in core/bea_four.py
    10 MNE files             copies of the others: they get no row (the files stay, because the tree is read as a whole). Refused when
                             one of their stored rows is in none of the twelve real files
    GDPbyIndustry/all_freqA  the rows of the six tables go out, and nothing else changes; the other ids of this file stay

REFUSED, for the whole run: what core/bea_four.build refuses; two years and quarters in one file; a new id that the old store has; a stored
number other than 0 that has no number in the new file, unless --lost names the file with exactly this count (BEA withdraws figures).
Printed for a person: how many stored numbers are the same, changed, or marks now. In the plan folder, look_at.json has for each file all keys
whose name changed from year to year (renamed), and all series that end before another one of the same old key begins (go_on)."""
from __future__ import annotations

import argparse
import json
import os
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import bea_four as B                                                       # noqa: E402
from tools import publish_bea_regional as P                                          # noqa: E402
from tools import read_bea_four as RD                                                # noqa: E402
from tools.build_bea_regional import sha256                                          # noqa: E402

QUARTERS = {(1, 1), (4, 1), (7, 1), (10, 1)}
EMPTY = pa.schema([("series_key", pa.string()), ("obs_date", pa.date32()), ("value", pa.float64()), ("value_note", pa.string())])


def frequency(name: str, rows: pa.Table) -> str:
    days = {(d.month, d.day) for d in pc.unique(rows.column("obs_date")).to_pylist()}
    want = "Q" if name.startswith("ITA.Q") else "A"
    if not (days <= QUARTERS if want == "Q" else days == {(12, 31)}):
        raise P.Refused(f"{name}: the dates are not all {'quarters' if want == 'Q' else 'years'}: {sorted(days)[:5]}")
    return want


def catalogue_rows(name: str, built: dict, freq: str) -> pa.Table:
    """One row for each id, sorted. The dates are those of the first and the last NUMBER, not of an empty cell. last_updated stays
    empty, for the reason in publish_bea_regional.catalogue_rows."""
    r = built["rows"]
    num = r.filter(pc.is_valid(r.column("value"))).group_by("series_key").aggregate([("obs_date", "min"), ("obs_date", "max")])
    span = {k: (a, b) for k, a, b in zip(*(num.column(c).to_pylist() for c in ("series_key", "obs_date_min", "obs_date_max")))}
    out = [(f"bea:{k}", "bea", title, freq, unit, where, None, "us-public-domain", span[k][0].isoformat(), span[k][1].isoformat(), None,
            json.dumps({"dataset": name.split(".")[0], **meta}, ensure_ascii=False)) for k, title, unit, where, meta in built["names"]]
    return pa.table({c: pa.array([x[i] for x in sorted(out)], pa.string()) for i, c in enumerate(P.COLS)})


def equal(a: float, b: float) -> bool:
    return abs(a - b) <= 1e-7 * max(abs(a), abs(b))


def pair(old: list, new: list) -> tuple:
    """The numbers of one old key and date: (how many are equal, the stored ones that are left, the new ones that are left)."""
    old, new, same, i, j, left = sorted(old), sorted(new), 0, 0, 0, ([], [])
    while i < len(old) and j < len(new):
        if equal(old[i], new[j]):
            same, i, j = same + 1, i + 1, j + 1
        elif old[i] < new[j]:
            left[0].append(old[i])
            i += 1
        else:
            left[1].append(new[j])
            j += 1
    return same, left[0] + old[i:], left[1] + new[j:]


def compare(old: str, built: dict) -> dict:
    """The stored numbers of a file against the new ones, by the old key and the date. One stored key can have several new ones (the
    split), and then several numbers on one date: each stored number needs a new one of its own. The equal ones are taken away first.
    A stored number other than 0 is lost when fewer new numbers than such stored ones are left; else it is another number now."""
    import duckdb                                                                    # noqa: PLC0415
    con = duckdb.connect()
    try:
        con.register("n0", built["rows"])
        con.register("m", pa.table({"nk": list(built["old"]), "k": list(built["old"].values())}))
        got = con.execute("""WITH n AS (SELECT m.k, n0.obs_date d, coalesce(list(n0.value) FILTER (WHERE n0.value IS NOT NULL), []) vs
                                        FROM n0 JOIN m ON m.nk = n0.series_key GROUP BY ALL),
                                  o AS (SELECT series_key k, obs_date d, list(value) vs FROM read_parquet(?) WHERE value IS NOT NULL GROUP BY ALL)
            SELECT o.k, CAST(o.d AS VARCHAR), o.vs, n.vs FROM o LEFT JOIN n ON n.k = o.k AND n.d = o.d ORDER BY 1, 2""", [old])
        out = dict.fromkeys(("stored", "same", "other_number", "zero_is_a_mark_now", "zero_not_there_now", "number_lost"), 0)
        example = None
        while block := got.fetchmany(50_000):
            for k, d, was, now in block:
                same, was_left, now_left = pair(was, now or [])
                numbers = sum(1 for v in was_left if v)
                lost = max(0, numbers - len(now_left))
                changed = min(len(was_left), len(now_left))
                zeros = len(was_left) - changed - lost
                out["stored"] += len(was)
                out["same"] += same
                out["other_number"] += changed
                out["number_lost"] += lost
                out["zero_not_there_now" if now is None else "zero_is_a_mark_now"] += zeros
                if lost and example is None:
                    example = f"{k} {d}"
    finally:
        con.close()
    return {**out, "lost_example": example}


def go_on(built: dict) -> list:
    """[(old key, new key that ends, its last date, new key that begins later, its first date)]. The wording of BEA is in some ids:
    when BEA changes the words of a row, its series ends and another one begins. It can also be two different things: a person looks."""
    r = built["rows"].filter(pc.is_valid(built["rows"].column("value"))).group_by("series_key").aggregate([("obs_date", "min"), ("obs_date", "max")])
    span = {k: (a, b) for k, a, b in zip(*(r.column(c).to_pylist() for c in ("series_key", "obs_date_min", "obs_date_max")))}
    of: dict = {}
    for new, old in built["old"].items():
        of.setdefault(old, []).append(new)
    return [(old, a, span[a][1].isoformat(), b, span[b][0].isoformat()) for old in sorted(of) for a in sorted(of[old]) for b in sorted(of[old])
            if span[a][1] < span[b][0]]


def not_in(real: list, copies: list) -> list:
    """[(file, rows that no real file of its direction has)] for the copies; "parent" is judged with outward."""
    import duckdb                                                                    # noqa: PLC0415
    con = duckdb.connect()
    try:
        con.execute("CREATE TABLE r (way VARCHAR, k VARCHAR, d DATE, v DOUBLE)")
        for p in real:
            con.execute("INSERT INTO r SELECT DISTINCT ?, series_key, obs_date, value FROM read_parquet(?)", [os.path.basename(p).split("_")[0], p])
        out = []
        for p in copies:
            way = "inward" if os.path.basename(p).startswith("inward") else "outward"
            out.append((p, con.execute("SELECT count(*) FROM read_parquet(?) c WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.way = ? AND r.k = c.series_key "
                                       "AND r.d = c.obs_date AND r.v IS NOT DISTINCT FROM c.value)", [p, way]).fetchone()[0]))
        return out
    finally:
        con.close()


def keys_of(path: str) -> set:
    return set(pc.unique(pq.read_table(path, columns=["series_key"]).column("series_key")).to_pylist())


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter, allow_abbrev=False)
    for name in ("--read", "--old", "--out"):
        ap.add_argument(name, required=True)
    ap.add_argument("--lost", nargs="+", default=[], metavar="FILE=N")
    a = ap.parse_args(argv)
    if os.path.exists(a.out) and os.listdir(a.out):
        raise P.Refused(f"--out {a.out} is not empty")
    allowed = {f: int(n) for f, n in (x.split("=") for x in a.lost)}
    if set(allowed) - set(B.FILES):
        raise P.Refused(f"--lost: no such file: {sorted(set(allowed) - set(B.FILES))}")
    from jobs import ingest_bea_full as ing                                          # noqa: PLC0415 - cell() and pdate(); it asks nobody
    if not hasattr(ing, "cell"):
        raise P.Refused("jobs/ingest_bea_full.py has no cell(): without it a mark of BEA would become a 0")
    answers, words, day = RD.load(a.read)
    stored = lambda folder, stem: os.path.join(a.old, folder, stem + ".parquet")     # noqa: E731
    known = {(x.folder, x.stem) for x in B.FILES.values()} | {("MNE", c) for c in B.MNE_COPIES} | {("GDPbyIndustry", "all_freqA"), ("GDPbyIndustry", "all_freqQ")}
    strange = [f"{d}/{f}" for d in ("InputOutput", "ITA", "MNE", "GDPbyIndustry") for f in sorted(os.listdir(os.path.join(a.old, d)))
               if f.endswith(".parquet") and (d, f[:-8]) not in known]
    if strange:
        raise P.Refused(f"stored files that core/bea_four.py does not know: {strange}")
    for d in ("files", "rows"):
        os.makedirs(os.path.join(a.out, d))
    plan, old_ids, wrong = {"part": False, "set": "four", "files": "files", "tables": {}}, set(), []

    def put(name: str, folder: str, stem: str, rows: pa.Table, **more) -> None:
        path, old = os.path.join(a.out, "files", name + ".parquet"), stored(folder, stem)
        pq.write_table(rows, path, compression="zstd")
        plan["tables"][name] = {"folder": folder, "file": stem, "rows": rows.num_rows, "sha256": sha256(path),
                                "old_sha256": sha256(old) if os.path.exists(old) else None, **more}

    six = pc.is_in
    whole = pq.read_table(stored("GDPbyIndustry", "all_freqA"))
    table = pc.list_element(pc.split_pattern(whole.column("series_key").combine_chunks(), ":", max_splits=1), 0)
    out_of = six(table, value_set=pa.array([f"T{t}" for t in B.GDP_TABLES]))
    part = os.path.join(a.out, "_gdp_old.parquet")
    pq.write_table(whole.filter(out_of), part)
    seen: set = set()
    look_at: dict = {}
    for name, x in B.FILES.items():
        try:
            built = B.build(name, answers[name], ing.cell, ing.pdate, words)
        except B.BadTable as e:
            wrong.append(str(e))
            print(f"REFUSED {e}", flush=True)
            continue
        old = part if x.folder == "GDPbyIndustry" else stored(x.folder, x.stem)
        freq, diff = frequency(name, built["rows"]), compare(old, built)
        print(name, {"series": len(built["names"]), "rows": built["rows"].num_rows, "empty": built["rows"].column("value").null_count,
                     "only_marks": len(built["only_marks"]), "renamed": len(built["renamed"]), **diff}, flush=True)
        look = {"renamed": built["renamed"], "go_on": go_on(built)}
        if any(look.values()):
            look_at[name] = look
            print(f"   look_at.json: the name changed for {len(look['renamed'])} keys, for example {look['renamed'][:3]}; {len(look['go_on'])} times a "
                  f"series ends before another one of the same old key begins, for example {look['go_on'][:2]}", flush=True)
        if diff["number_lost"] != allowed.get(name, 0):
            wrong.append(f"{name}: {diff['number_lost']:,} stored numbers have no number now, --lost says {allowed.get(name, 0):,}; the first: {diff['lost_example']}")
            continue
        away = [k for k in built["old"] if B.file_of(k) != f"{x.folder}/{x.stem}"]
        if away or seen & set(built["old"]):
            wrong.append(f"{name}: keys that the resolver would look for in another file, or that two files have: {away[:3]}")
            continue
        seen |= set(built["old"])
        cat = catalogue_rows(name, built, freq)
        pq.write_table(cat, os.path.join(a.out, "rows", name + ".parquet"), compression="zstd")
        put(name, x.folder, x.stem, built["rows"], prefix=f"bea:{x.prefix}", frequency=freq, series=cat.num_rows, kept=False,
            empty=built["rows"].column("value").null_count, rows_sha256=sha256(os.path.join(a.out, "rows", name + ".parquet")), compared=diff)
        old_ids |= keys_of(old)
    real = [stored("MNE", f"{d}_{c}") for d, c in B.MNE_FILES]
    copies = [stored("MNE", c) for c in B.MNE_COPIES if os.path.exists(stored("MNE", c))]
    wrong += [f"{os.path.basename(p)}: {n:,} rows are in none of the twelve files" for p, n in not_in(real, copies) if n]
    for p in copies:
        stem = os.path.basename(p)[:-8]
        put(f"MNE.{stem}", "MNE", stem, EMPTY.empty_table(), store_only=True)             # its old ids are those of the twelve files
    put("GDPbyIndustry.all_freqA", "GDPbyIndustry", "all_freqA", whole.filter(pc.invert(out_of)), store_only=True)
    os.remove(part)
    with open(os.path.join(a.out, "look_at.json"), "w", encoding="utf-8", newline="\n") as f:
        json.dump(look_at, f, indent=1, ensure_ascii=False)
    stay = set(pc.unique(whole.filter(pc.invert(out_of)).column("series_key")).to_pylist())
    if os.path.exists(stored("GDPbyIndustry", "all_freqQ")):
        stay |= keys_of(stored("GDPbyIndustry", "all_freqQ"))
    if old_ids & (seen | stay):
        wrong.append(f"ids that are to go out and to stay: {sorted(old_ids & (seen | stay))[:3]}")
    if wrong:
        raise P.Refused("NO PLAN:\n  " + "\n  ".join(wrong))
    pq.write_table(pa.table({"series_id": pa.array(sorted("bea:" + k for k in old_ids), pa.string())}), os.path.join(a.out, "old_ids.parquet"))
    plan["old_ids"], plan["old_ids_sha256"] = len(old_ids), sha256(os.path.join(a.out, "old_ids.parquet"))
    with open(os.path.join(a.out, "plan.json"), "w", encoding="utf-8", newline="\n") as f:
        json.dump(plan, f, indent=1, sort_keys=True)
    print(f"files {len(plan['tables'])}, new ids {len(seen):,}, old ids {len(old_ids):,}, read {day}\nplan sha256 {sha256(os.path.join(a.out, 'plan.json'))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
