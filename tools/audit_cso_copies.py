"""Does a CSO table stand two times in our store: in two subject files, or with two forms of its key?

A reader of such a table gets each period two times, and the two can differ (986,783 cells and 11,860 with two
values on 2026-12-24). updater/strategies/fetchers/_cso_copies.py says how it came and what takes it out.

READ-ONLY. One column of each parquet of one folder. With no --dir it reads the store that the updater uses
(AQUEDUCT_BACKEND says which); with --dir a folder of copies.

    python tools/audit_cso_copies.py [--dir FOLDER] [--out LIST.tsv]

Exit 0: each table stands one time. Exit 1: some do not, each is named. Exit 2: NOT MEASURED (no file, a file that
cannot be read, or fewer tables than --least). Not measured is not a pass.
"""
from __future__ import annotations

import argparse
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import blob, config                                       # noqa: E402
from updater.strategies.fetchers import _cso_copies as copies          # noqa: E402

LEAST = 7_000          # the catalogue had 7,896 cso tables on 2026-12-24: a small part of the store is no answer


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dir", help="a folder of cso parquets; default: the store")
    ap.add_argument("--out", help="write the list here (tab-separated)")
    ap.add_argument("--least", type=int, default=LEAST, help="fewer tables than this is NOT MEASURED")
    a = ap.parse_args(argv)
    d = a.dir or config.source_dir("cso")
    files, bad = {}, []
    try:
        names = blob.list_parquets(d)
    except Exception as e:                                             # noqa: BLE001
        names, bad = [], [f"the folder ({type(e).__name__}: {str(e)[:120]})"]
    for name in names:
        try:
            files[name] = copies.forms(os.path.join(d, name))
        except Exception as e:                                         # noqa: BLE001
            bad.append(f"{name} ({type(e).__name__}: {str(e)[:120]})")
    tables = {t for f in files.values() for t in f}
    two = copies.two_times(files)
    in_files = [t for t, at in two.items() if len({f for f, _ in at}) > 1]
    print(f"cso: {len(names)} files, {len(tables):,} tables; {len(in_files)} stand in two or more files, "
          f"{len(two) - len(in_files)} have two forms of the key in one file")
    for t, at in two.items():
        print(f"  {t}: " + "; ".join(f"{f} {form}" for f, form in at))
    if a.out:
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            f.write("table\tfile\tform\n")
            f.writelines(f"{t}\t{n}\t{form}\n" for t, at in two.items() for n, form in at)
    if bad or len(tables) < a.least:
        print(f"NOT MEASURED: {len(bad)} not read: {'; '.join(bad)}" if bad else
              f"NOT MEASURED: {len(tables):,} tables, fewer than {a.least:,}")
        return 2
    print("RED: a reader of these tables gets a period two times" if two else "GREEN: each table stands one time")
    return 1 if two else 0


if __name__ == "__main__":
    sys.exit(main())
