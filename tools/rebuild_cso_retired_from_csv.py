"""REFUSES ALWAYS since 2026-12-24. It built clean_full/cso/999_Retired_Upstream.parquet once, on 2026-08-07.

WHAT IT DID. 27 catalogued cso tables were in no list of the publisher that our loader read (ReadCollection), so this
tool took them for withdrawn ("no fetch can ever restore them") and made store rows from the CSVs that we served.

WHY IT WAS WRONG. CSO still publishes the 27 tables: its Search and its ReadDataset have them. And the served CSVs had
faults of an old loader, which went into the store with them: 71,395 rows of CSO's 130,377 were missing, and 5,084 rows
had a wrong date (a class code was read as the year).

WHAT STANDS NOW. On 2026-12-24 the 27 tables were loaded from CSO in full, into the files of their own subjects, and the
999 file was taken out of the store. A new run would put the old rows beside the right ones. The refusal is the first
statement of main(): before any read, before the local write, and before any upload, because after the switch to our own
server the local folder is the one that users are served from. The old code: git show 4b6405f95:tools/rebuild_cso_retired_from_csv.py
"""
from __future__ import annotations

import sys

WHY = ("refused: this tool does not run any more. CSO publishes the 27 tables, and since 2026-12-24 they stand in full in "
       "the files of their subjects. Load a cso table again with CSO_ONLY_MATRICES=<table> and the normal cso loader.")


def main() -> int:
    raise SystemExit(WHY)


if __name__ == "__main__":
    sys.exit(main())
