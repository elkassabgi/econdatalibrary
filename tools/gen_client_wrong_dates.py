"""Write the list of tables with wrong dates into the Python client and the R client.

One list, two readers. The clients refuse to make a period of a date that is known to be wrong. They read:

  tools/cbs_x_code_tables.json              cbs_nl: the tables that are wrong when their file was made before "rule"
  tools/flowgrain_known_store_defects.txt   every other source: the tables whose stored dates are wrong

Run this after a change of one of the two files, and release the clients. `--check` writes nothing and fails when a
client file is not what the lists give; tests/test_python_client_time_standard.py does the same in CI.

A cbs_nl table never has to be taken off the list. The list says "wrong when made before the rule", and a download that
says it was made by that rule or a later one is accepted by the clients (see CONTRACT below). So an old client reads a
repaired table without an update, and a new client still refuses a file that was downloaded before the repair.

CONTRACT: the response header `x-econdl-date-rule` of /v1/series/{id}.csv = the `date-rule` that
tools/publish_local_crawl.py writes into the metadata of the CSV object. Without the header the table stays refused.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import textwrap

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CBS = os.path.join("tools", "cbs_x_code_tables.json")
DEFECTS = os.path.join("tools", "flowgrain_known_store_defects.txt")
PY = os.path.join("clients", "python", "econdl", "_wrongdates.py")
R = os.path.join("clients", "r", "econdatalibrary", "R", "known_wrong_dates.R")


def read_lists(root: str = ROOT) -> tuple[str, dict[str, list[str]]]:
    """(the date rule that repairs cbs_nl, {source: names of the tables}). A damaged list stops the run."""
    with open(os.path.join(root, CBS), encoding="utf-8") as fh:
        doc = json.load(fh)
    rule, cbs = doc.get("rule") or "", set(doc.get("tables") or {})
    if not re.fullmatch(r"\d{4}-\d\d-\d\d[a-z]?", rule) or not cbs:
        raise SystemExit(f"REFUSING: {CBS} has no date rule or no tables")
    out: dict[str, set[str]] = {"cbs_nl": cbs}
    with open(os.path.join(root, DEFECTS), encoding="utf-8") as fh:
        ids = [ln.split("\t", 1)[0].strip() for ln in fh if ln.strip() and not ln.startswith("#")]
    for sid in ids:
        source, _, rest = sid.partition(":")
        table = rest.rsplit(":", 1)[-1]
        if not table:
            raise SystemExit(f"REFUSING: {DEFECTS} has a line without a table: {sid!r}")
        if source == "cbs_nl" and table not in cbs:
            raise SystemExit(f"REFUSING: {sid} is in {DEFECTS} and not in {CBS}; the two lists must agree")
        out.setdefault(source, set()).add(table)
    names = [n for t in out.values() for n in t]
    if any(not re.fullmatch(r"[A-Za-z0-9_.]+", n) for n in names):
        raise SystemExit("REFUSING: a table name with a character that the client files cannot hold")
    return rule, {s: sorted(out[s]) for s in sorted(out)}


def _lines(names: list[str], indent: str) -> str:
    return textwrap.fill(" ".join(names), 116, initial_indent=indent, subsequent_indent=indent,
                         break_long_words=False, break_on_hyphens=False)


def render(root: str = ROOT) -> dict[str, str]:
    """{path of the client file: its text}."""
    rule, lists = read_lists(root)
    py = ['"""Tables whose stored date is known to be wrong. Made by tools/gen_client_wrong_dates.py; do not edit."""',
          "from __future__ import annotations", "",
          "# A cbs_nl table of this list is right again when its file was made by this date rule or a later one.",
          f'DATE_RULE = "{rule}"', "", "WRONG_DATES: dict[str, frozenset[str]] = {"]
    r = ["# Tables whose stored date is known to be wrong. Made by tools/gen_client_wrong_dates.py; do not edit.",
         "# A cbs_nl table of this list is right again when its file was made by this date rule or a later one.",
         f'.EDL_DATE_RULE <- "{rule}"', ".EDL_WRONG <- list("]
    last = list(lists)[-1]
    for source, names in lists.items():
        py += [f'    "{source}": frozenset("""', _lines(names, " " * 8), '    """.split()),']
        r += [f'  {source} = "', _lines(names, "    ") + '"' + ("" if source == last else ",")]
    return {PY: "\n".join([*py, "}", ""]), R: "\n".join([*r, ")", ""])}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    ap.add_argument("--check", action="store_true", help="write nothing; fail when a client file is out of date")
    a = ap.parse_args(argv)
    old = 0
    for path, text in render().items():
        full = os.path.join(ROOT, path)
        have = ""
        if os.path.exists(full):
            with open(full, encoding="utf-8") as fh:
                have = fh.read()
        if have == text:
            continue
        old += 1
        print(f"{'out of date' if a.check else 'written'}: {path}")
        if not a.check:
            with open(full, "w", encoding="utf-8", newline="\n") as fh:
                fh.write(text)
    return 1 if a.check and old else 0


if __name__ == "__main__":
    sys.exit(main())
