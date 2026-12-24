"""T0 plan, S5: is there a folder on R2 that no list of the switch names? Read-only (List only).

The copy and level tools each work below prefixes that they know (clean_full/, clean_grouped/, series/, exact keys of
_aqueduct/). A new prefix on R2 is seen by none of them, so it would stay behind without a word. This tool lists the TOP
of the bucket and compares it with a signed table, and level_proof.py wants its receipt.

ONE LEVEL DEEPER for _aqueduct/ (state, not data): each object and each folder directly below it needs its own row.

TABLE (--table, TSV): prefix, decision, how, signed_by.
    prefix     one top folder with its /, for example _backup/; or the name of an object that lies in no folder;
               or one name directly below _aqueduct/, for example _aqueduct/withheld.json or _aqueduct/backups/
    decision   copied    it is copied to the own store and compared: `how` names the tool or the step that proves it
               left-out  it is not copied: `how` says why, and where the bytes stay
               empty     nothing may be there in the hold: `how` says what a name there means and how it goes away

CARRIED (--carried, TSV: key, source, case, md5, copy, signed_by): the only names that may be below a row that says `empty`.
Each one is signed by its exact key; `case` says why no turn can clear it: after-s0 or paused-source. R2's ETag and the
md5 of the file `copy` must both be equal to `md5`. The copy must lie at the place where the first turn after the switch
looks for it: <--state-dir>/<the key without _aqueduct/>, as a full path. A row without its object, or an object without its row, is a FAIL.
Use it only when a test has shown that the first turn after the switch books a copied note.

FAIL (rc 1): a folder or an object at the top that the table does not name; a row that nobody signed; a name below a
row that says `empty`; an empty listing.
A row that R2 does not have (yet) is printed; it is no failure.

    python tools/selfhost/prefix_check.py --table F:/.../prefixes.tsv --out F:/.../prefixes.json [--count]

--count also lists each named prefix but series/ and writes its number of objects and bytes.
rc 0 each one is named and signed; 1 not; 2 refused.
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import levelkit as K  # noqa: E402

COLS = ("prefix", "decision", "how", "signed_by")
DECISIONS = ("copied", "left-out", "empty")
CARRIED = ("key", "source", "case", "md5", "copy", "signed_by")
CASES = ("after-s0", "paused-source")
DEEP = ("_aqueduct/",)                                   # each name directly below it needs a row too
BIG = ("series/",)                                       # millions of objects: import_from_r2.py counts them


def load_table(path: str) -> dict:
    out = {}
    for i, r in enumerate(K.read_tsv(path, COLS), 2):
        name = r["prefix"]
        for d in DEEP:
            name = name.removeprefix(d) or name
        if r["decision"] not in DECISIONS or not r["how"].strip() or not name or "/" in name[:-1]:
            raise K.Refused(f"row {i}: a wrong decision, no `how`, or not ONE name at a level that is judged")
        if r["prefix"] in out:
            raise K.Refused(f"row {i}: the prefix is in the table two times")
        out[r["prefix"]] = r
    if not out:
        raise K.Refused("the table is empty")
    return out


def place_of(key: str, state_dir: str) -> str:
    """Where a note must lie after the switch: _aqueduct/unrecorded/x.jsonl -> <state_dir>/unrecorded/x.jsonl."""
    rest = key.removeprefix(DEEP[0])
    if rest == key or any(p in ("", ".", "..") for p in rest.split("/")) or "\\" in rest or ":" in rest:
        raise K.Refused(f"--carried: {key} is not a name below {DEEP[0]}")
    return os.path.join(os.path.abspath(state_dir), *rest.split("/"))


def load_carried(path: str | None, state_dir: str | None) -> dict:
    out = {}
    if path and not (state_dir and os.path.isabs(state_dir) and os.path.isdir(state_dir)):
        raise K.Refused("--carried needs --state-dir, the full path of the state folder of the new store")
    for i, r in enumerate(K.read_tsv(path, CARRIED) if path else (), 2):
        if not all(r[c].strip() for c in CARRIED) or r["case"] not in CASES or r["key"].endswith("/") or r["key"] in out:
            raise K.Refused(f"--carried row {i} is not whole, not signed, has no known case, or is there two times")
        if not os.path.isabs(r["copy"]) or os.path.normcase(os.path.normpath(r["copy"])) != os.path.normcase(place_of(r["key"], state_dir)):
            raise K.Refused(f"--carried row {i}: the copy does not lie at its own place in the state folder")
        out[r["key"]] = r
    return out


def not_carried(objects: list, carried: dict) -> list:
    """What is wrong below the rows that say `empty`: each object without a true signed copy, each row without its object."""
    bad = []
    for o in objects:
        r = carried.get(o["Key"])
        try:
            if r is None or o["ETag"].strip('"') != r["md5"] or K.md5_file(r["copy"]) != r["md5"]:
                bad.append(o["Key"])
        except OSError:
            bad.append(o["Key"])
    return sorted({*bad, *(set(carried) - {o["Key"] for o in objects})})


def judge(objects: list, folders: list, table: dict) -> dict:
    top = sorted({*folders, *(o["Key"] for o in objects)})
    return {"top": top, "unknown": [p for p in top if p not in table],
            "unsigned": [p for p in top if p in table and not table[p]["signed_by"].strip()],
            "not_on_r2": sorted(set(table) - set(top))}


def problems(path: str, after) -> list:
    """For level_proof.py: why this receipt is no proof, or []."""
    try:
        r = K.read_json(path)
        when, bad = K.parse_utc(r["utc"]), [*r["unknown"], *r["unsigned"], *r["not_empty"]]
        good = r["pass"] is True and bool(r["top"]) and isinstance(r["carried"], dict)
    except Exception as e:                                                # noqa: BLE001
        return [f"the receipt of the prefixes cannot be read ({type(e).__name__})"]
    if when < after:
        return ["the receipt of the prefixes is older than --after"]
    return [] if good and not bad else ["prefixes on R2 that no signed row names, or that must be empty: "
                                        + (", ".join(bad) or "see the receipt")]


def carried(path: str) -> list:
    """For level_proof.py: the notes that a person signed, so that the one who signs the proof sees them."""
    try:
        return [K.read_json(path)["carried"][k] for k in sorted(K.read_json(path)["carried"])]
    except Exception:                                                     # noqa: BLE001 - problems() says why the receipt is no proof
        return []


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="is each top folder of R2 named in the signed table?")
    ap.add_argument("--table", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--carried", help="the signed names that may be below a row that says `empty`")
    ap.add_argument("--state-dir", help="with --carried: the state folder of the new store")
    ap.add_argument("--count", action="store_true")
    a = ap.parse_args(argv)
    try:
        K.below_normal()
        K.out_dir(os.path.dirname(os.path.abspath(a.out)))
        table, carried, start = load_table(a.table), load_carried(a.carried, a.state_dir), K.utcnow()
        s3 = K.open_client(("ListObjectsV2",))
        objects, folders = K.list_prefix(s3, "", delimiter="/")
        for d in DEEP:
            if d in folders:
                more, subs = K.list_prefix(s3, d, delimiter="/")
                objects, folders = objects + more, folders + subs
        res = judge(objects, folders, table)
        notes = [o for p in res["top"] if table.get(p, {}).get("decision") == "empty"
                 for o in (K.list_prefix(s3, p)[0] if p.endswith("/") else [x for x in objects if x["Key"] == p])]
        res["not_empty"] = not_carried(notes, carried)
        res["carried"] = {k: r for k, r in carried.items() if k not in res["not_empty"]}
        sizes = {}
        for p in res["top"] if a.count else ():
            if p.endswith("/") and p not in BIG:
                got = K.list_prefix(s3, p)[0]
                sizes[p] = {"objects": len(got), "bytes": sum(o["Size"] for o in got)}
    except K.Refused as e:
        print(f"REFUSED: {e}")
        return 2
    except Exception as e:                                                # noqa: BLE001
        print(f"FAIL: R2 could not be listed ({K.error_code(e)}): nothing is proven")
        return 1
    res["pass"] = bool(res["top"]) and not (res["unknown"] or res["unsigned"] or res["not_empty"])
    K.write_json(a.out, {"utc": start, "table_sha256": K.sha256_file(a.table),
                         "carried_sha256": K.sha256_file(a.carried) if a.carried else None, "sizes": sizes, **res,
                         "table": {p: [r["decision"], r["how"], r["signed_by"]] for p, r in table.items()}})
    for word, why in (("unknown", "NOT IN THE TABLE"), ("unsigned", "NOT SIGNED"), ("not_empty", "MUST BE EMPTY"),
                      ("not_on_r2", "not on R2 now")):
        for p in res[word]:
            print(f"  {why}  {p}")
    for p, n in sizes.items():
        print(f"  {p}  {n['objects']:,} object(s), {n['bytes']:,} bytes")
    print(f"{'PASS' if res['pass'] else 'FAIL'}: {len(res['top'])} name(s) judged; wrote {a.out}")
    return 0 if res["pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
