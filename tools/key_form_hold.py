"""Show or accept the key-form hold of an imf_*_direct source (updater/strategies/fetchers/_key_hold.py).

A pass that finds a key-form fault writes a hold, and the next passes send no request to IMF until it ends. A person
reads the fault here and decides:
  * the methodology of a series changed, or one series now comes in two variants, and that is right: --accept. The new
    tags become the record, and the next pass pulls as usual;
  * the stored keys have another form: repair them first (tools/fold_imf_key_form.py, or a new pin). --accept alone
    only ends the hold, and the next pull finds the same fault again.

    python tools/key_form_hold.py --source imf_gfssoo_direct              # read only
    python tools/key_form_hold.py --source imf_gfssoo_direct --accept
"""
from __future__ import annotations

import argparse
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--source", required=True)
    ap.add_argument("--accept", action="store_true")
    a = ap.parse_args(argv)
    from updater import config                                         # noqa: PLC0415
    from updater.strategies.fetchers._key_hold import KeyHold          # noqa: PLC0415
    out_dir = config.source_dir(a.source)
    hold = KeyHold(out_dir, a.source)
    m = hold.hold()
    print(f"{out_dir} (backend {os.environ.get('AQUEDUCT_BACKEND', 'local')})")
    print(json.dumps(m, indent=1) if m else "no hold")
    if not a.accept or not m:
        return 0
    from core import catalog_path                                      # noqa: PLC0415
    from tools.prune_series_cursors import runs_in_flight              # noqa: PLC0415
    from updater import blob                                           # noqa: PLC0415
    busy = runs_in_flight()
    if busy:
        print(f"REFUSED: an update runs: {busy}")
        return 1
    blob.refuse_unless_live_checkout("key_form_hold --accept")
    with catalog_path.write_session():
        hold.accept()
    print("ACCEPTED: the hold is gone; the next pass that is due pulls again")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
