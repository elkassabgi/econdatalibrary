"""RETIRED - core/apply_stage0b.py refuses to run, before and after T0 (T0 plan ruling w5, build item B34).

It was the Stage 0b applier: it read a one-off workflow result file and INSERTed licence rows and UPDATEd
source rows (name, homepage, licence, attribution, terms) and _provider.json sidecars from it. Run again today it
would re-insert licence rows that were removed on purpose and overwrite reviewed source rows with a stale
2026-07 answer (T0 plan ruling w5; ledger R20: the catalogue is not reproducible from these inputs).

What is left: main() refuses with a clear message and a non-zero exit, before it reads anything - not its
argument, not the catalogue, not a sidecar. The write code is gone; licence rows change only through a reviewed
tool that names the rows it writes.

Run: python core/apply_stage0b.py [anything]   ->  refused, exit status 3.
"""
from __future__ import annotations
import sys

EXIT_REFUSED = 3
REFUSAL = (
    "REFUSED: core/apply_stage0b.py is a RETIRED legacy seeder and never runs (T0 plan ruling w5). It inserted "
    "licence rows and overwrote source rows from a one-off 2026-07 result file; a run would restore licence rows "
    "that were removed on purpose and overwrite reviewed rows (ledger R20). Nothing was read or written. Change "
    "licence rows only through a reviewed tool that names the rows it writes.")


def main(argv: list[str] | None = None) -> int:
    """Refuse. Prints the reason to stderr and returns EXIT_REFUSED; reads and writes nothing."""
    print(REFUSAL, file=sys.stderr)
    return EXIT_REFUSED


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
