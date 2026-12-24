"""The worker's copy of the citations in configs/series_metadata.yaml: api/worker/src/citationsData.ts.

  python tools/sync_citations.py           write the copy
  python tools/sync_citations.py --check   write nothing; exit 1 when the copy is old

The service cannot read the YAML. For a series without a citation in its row it uses this copy first, and then the name
and homepage of the source (api/worker/src/citation.ts). tests/test_citation_words.py is red when the copy is old."""
import json
import os
import sys

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
from core import gen_denylist  # noqa: E402
from core.build_series_metadata import YAML  # noqa: E402

OUT = os.path.join(ROOT, "api", "worker", "src", "citationsData.ts")
KEYS = ("citation_short", "citation_long")
HEAD = ("// Written by `python tools/sync_citations.py` from configs/series_metadata.yaml. Do not change it by hand.\n"
        "export const OWN_CITATIONS: Record<string, { citation_short: string; citation_long: string }> = ")


def render(sources: dict, closed: set) -> str:
    """The text of the copy. `closed` = the sources that are not public; the copy is public, so they are left out."""
    if not closed:
        raise SystemExit("STOP: the list of the sources that are not public is empty")
    out = {}
    for s, v in sorted(sources.items()):
        has = [bool(v.get(k)) for k in KEYS]
        if s in closed or not any(has):
            continue
        if not all(has):
            raise SystemExit(f"STOP: {s} needs both {KEYS[0]} and {KEYS[1]}")
        out[s] = {k: v[k] for k in KEYS}
    return HEAD + json.dumps(out, ensure_ascii=False, indent=2) + ";\n"


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if argv not in ([], ["--check"]):
        raise SystemExit(__doc__)
    with open(YAML, encoding="utf-8") as f:
        text = render(yaml.safe_load(f)["sources"], gen_denylist.committed_gate())
    if argv:
        with open(OUT, encoding="utf-8") as f:      # a Windows checkout may have CRLF; this read makes it LF
            same = f.read() == text
        print("the copy is good" if same else "the copy is OLD: run python tools/sync_citations.py")
        return int(not same)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
