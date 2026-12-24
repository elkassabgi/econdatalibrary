"""After T0: is the count that visitors see for each source true? (T0 plan B39, C10; the question of R709.)

  python tools/selfhost/check_served_counts.py [--work F:/econ_origin/work] [--router http://127.0.0.1:8787]

tools/audit_d1_source_counts.py asks this of D1: does the cached row in `source_counts` agree with the rows in `series`?
After T0 D1 is frozen and serves nobody, so the same question goes to the copy that users see now: the two databases of
the generation the router points at (tools/selfhost/served_generation.py). Each cached count is compared with the rows
BESIDE it, counted by primary-key range.

IT NEVER OPENS THE LIVE CATALOGUE (review round 7, W5: a count there without the writer lock can block a writer). How
far the served copy is behind the live catalogue is another question, with another answer: the "wait for the next swap"
line of the daily mail. Read-only; no D1 statement runs and nothing is written.

Exit 0 = every count agrees; 1 = visitors see a wrong count; 2 = could not look, which is never a pass.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)
import served_generation  # noqa: E402


def compare(gen: str) -> tuple:
    """(sources compared, [(file, source, cached, true)]) over the primary and the climate database of `gen`."""
    n, bad = 0, []
    with served_generation.databases(gen) as dbs:
        for path, con in dbs:
            cached = dict(con.execute("SELECT source_id, n FROM source_counts"))
            ids = set(cached) | {r[0] for r in con.execute("SELECT source_id FROM source")}   # a source with no cached row too
            for sid in sorted(ids):
                true = con.execute("SELECT COUNT(*) FROM series WHERE series_id >= ? AND series_id < ?",
                                   (sid + ":", sid + ";")).fetchone()[0]
                n += 1 if true or cached.get(sid) else 0
                if (cached.get(sid) or 0) != true:        # absent and zero are the same thing (diff_counts' rule)
                    bad.append((os.path.basename(path)[:8], sid, cached.get(sid), true))
    if not n:
        raise RuntimeError("the served copy holds no source")
    return n, bad


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--work", default=served_generation.WORK)
    ap.add_argument("--router", default=served_generation.ROUTER)
    a = ap.parse_args(argv)
    try:
        act = served_generation.active(a.work, a.router)
        n, bad = compare(act["gen"])
    except Exception as e:                                            # noqa: BLE001 - said, exit 2, never a pass
        print(f"COULD NOT LOOK: {type(e).__name__}: {str(e)[:200]}")
        return 2
    age = (dt.datetime.now(dt.timezone.utc) - act["copied"]).total_seconds() / 3600
    print(f"generation {os.path.basename(act['gen'])}, copied {act['copied']:%Y-%m-%d %H:%M}Z ({age:.1f} h ago): "
          f"{n} source counts compared, {len(bad)} wrong")
    for home, src, cached, true in bad:
        print(f"  {src} ({home}): visitors see {cached}, the copy holds {true}")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
