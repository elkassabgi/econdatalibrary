"""Accept a publisher's new edition that does not have some of the numbers that we store.

    python tools/accept_edition.py bea                                      which editions wait
    python tools/accept_edition.py bea Regional/CAGDP2.parquet ID --by NAME accept this one

The updater refuses such an edition when more than a few numbers are gone (updater/strategies/fetchers/bea.py), keeps the old
numbers, and names the file, the count, the first day and the ID in the daily mail. LOOK AT THE PUBLISHER'S OWN TABLE FIRST: an area
code that changed, or a table with another base, is no loss; a file that is not whole is one.

The ID is good for exactly these numbers of this file. When BEA changes the edition again, other numbers are gone, and the updater
asks again. After the acceptance the next pass takes the new edition; the numbers that it does not have stay as last
published, nothing is deleted. Only on the computer that serves the data. Exit 0 done, 1 refused."""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import cutover                                                             # noqa: E402
from updater import blob, config                                                     # noqa: E402
from updater.strategies.fetchers.bea import ACCEPTED, GROUP_STATE                    # noqa: E402


def _read(path: str) -> dict:
    raw = blob.read_bytes(path)
    return json.loads(raw.decode("utf-8")) if raw else {}


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("source", choices=["bea"])
    p.add_argument("file", nargs="?")
    p.add_argument("id", nargs="?")
    p.add_argument("--by", default="")
    a = p.parse_args(argv)
    folder = config.source_dir(a.source)
    waits = {k: g["refused"] for k, g in _read(os.path.join(folder, GROUP_STATE)).items() if isinstance(g, dict) and g.get("refused")}
    if not a.file:
        for k, r in sorted(waits.items()):
            print(f"{k} {r['id']}: {r['n']:,} of {r['of']:,} stored numbers are not in the new edition, since {r['since']}, e.g. {r['sample']}")
        print(f"{len(waits)} edition(s) wait")
        return 0
    if not cutover.mark_is_here():
        print("refused: the data are not served from this computer (no switch mark)")
        return 1
    if a.file not in waits or waits[a.file]["id"] != a.id:
        print(f"refused: {a.file} does not wait with the id {a.id}. Start the command without a file to see what waits")
        return 1
    if not a.by.strip():
        print("refused: --by must name the person who looked")
        return 1
    path = os.path.join(folder, ACCEPTED)
    blob.write_bytes_atomic(path, json.dumps({**_read(path), a.file: {
        "id": a.id, "by": a.by.strip(), "at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}}, indent=1).encode("utf-8"))
    print(f"accepted: the next pass takes the new edition of {a.file}; {waits[a.file]['n']:,} numbers stay as last published")
    return 0


if __name__ == "__main__":
    sys.exit(main())
