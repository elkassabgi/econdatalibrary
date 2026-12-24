"""Which catalogue ids of an imf_*_direct source still name a series IMF publishes, in the STORE's present key form?

WHY (2026-12-23, review of PR 384 finding F1, ledger R1725). A served CSV can equal the store and still be old: when the
publisher's key form moves, the store keeps the old rows under the old keys, the catalogue ids go on finding them, and
file and store agree on old data. imf_gfssoo_direct: 275,760 of 275,760 ids IDENTICAL, all with August rows.
tools/clear_proven_csv_retries.py clears no id that is not in a file written by this tool.

  py tools/csv_key_liveness.py --source imf_gfssoo_direct --mirror <mirror> --ids <its 275,760 ids> \\
     --out F:\\...\\soo.tsv
  py tools/csv_key_liveness.py --source imf_bop_direct --mirror <mirror> --ids <ids> --out F:\\...\\bop.tsv \\
     --control F:\\...\\soo.tsv.result.json

THE INSTRUMENT. One GET per source: the whole flow with detail=nodata (series and their attributes, no observation).
Each key is formed as the ingester forms it, over the dimensions recorded beside the STORE file (key_dims in
<source>.parquet.dims.json, checked against the mirror's manifest). NOT over the dimensions seen in the reply: IMF still
publishes every soo series, and a key formed from the reply of 2026-12-23 for one country has the old six parts, so
that check would call the dead ids live. The dimensions seen in the reply are recorded, and `form_same` says if they
agree; the clear tool refuses a source where they do not.
detail=serieskeysonly must not be used: it leaves the attributes out, and METHODOLOGY is one.

THE CONTROL. The run on imf_gfssoo_direct must ask for exactly the ids that the December comparison called IDENTICAL
(CONTROL_IDS: their count and hash) and find 0 of them live. One id of any text would also give 0 and prove nothing.
Every other source carries that result (--control), and the clear tool refuses a file without it.

NOT FOR imf_pip_direct. Its ids are tables (three of seven key parts). A table can hold rows under an old and a new key
form at the same time and its id is still at the publisher, so a check of the id would miss the soo fault.

OUTPUT: --out has one live catalogue id per line (all of the publisher's, not only the asked ones); <out>.result.json
says what was asked and found. Reads the publisher and local files only. Exit 0 written; 2 refused.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

CONTROL_SOURCE = "imf_gfssoo_direct"            # its store keys changed form on 2026-10-28 (ledger R1725)
# (count, ids_sha256) of its ids in the comparison of 2026-12-03, phaseA/imf_gfssoo_direct/out_c000..c027.tsv
CONTROL_IDS = (275760, "448bdc4d5f493568600445eb38dac129b272fa3627e275e7d14869614c1d998f")
# sources whose catalogue id is the WHOLE store key
SOURCES = ("imf_bop_direct", "imf_gfsbs_direct", "imf_gfscofog_direct", "imf_gfssoo_direct", "imf_irfcl_direct")


def file_sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def ids_sha256(ids) -> str:
    """The hash of a set of ids: sorted, one per line."""
    return hashlib.sha256("".join(s + "\n" for s in sorted(set(ids))).encode("utf-8")).hexdigest()


def instrument_sha256() -> str:
    """This file's identity, the same in a CRLF and an LF checkout."""
    with open(os.path.abspath(__file__), "rb") as fh:
        return hashlib.sha256(fh.read().replace(b"\r\n", b"\n")).hexdigest()


def store_dims(source: str, mirror: str) -> tuple:
    """(flow, agency, key_dims) recorded beside the store file, from bytes the manifest vouches for."""
    with open(os.path.join(mirror, "mirror_manifest.json"), encoding="utf-8") as fh:
        man = json.load(fh)
    key = f"clean_full/{source}/{source}.parquet.dims.json"
    etag = {o["key"]: str(o["etag"]).strip('"').lower() for o in man["objects"]}[key]
    with open(os.path.join(mirror, "data", *key.split("/")), "rb") as fh:
        raw = fh.read()
    if hashlib.md5(raw).hexdigest() != etag:                             # noqa: S324 - R2's single-part ETag
        raise ValueError(f"{key} in the mirror is not the object in the manifest")
    d = json.loads(raw.decode("utf-8"))
    return d["flow"], d["agency"], list(d["key_dims"])


def live_ids(xml_path: str, source: str, flow: str, dims: list) -> tuple:
    """({catalogue id}, number of series, sorted identity dimensions the reply carries)."""
    from jobs.ingest_imf_direct import NON_IDENTITY, iter_series         # noqa: PLC0415
    out, seen, n = set(), set(), 0
    for el in iter_series(xml_path):
        n += 1
        seen |= set(el.attrib)
        parts = [(el.attrib.get(d) or "").replace(".", "_") for d in dims]
        out.add(f"{source}:{flow}:" + ".".join(parts))
    return out, n, sorted(seen - NON_IDENTITY)


def main(argv=None, fetch=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", required=True, choices=SOURCES)
    ap.add_argument("--mirror", required=True, help="the mirror folder the comparison used")
    ap.add_argument("--ids", required=True, help="the ids to look for, one per line")
    ap.add_argument("--out", required=True, help="NEW file (not on D: or E:)")
    ap.add_argument("--control", help=f"the .result.json of this tool's run on {CONTROL_SOURCE}")
    a = ap.parse_args(argv)
    out = os.path.abspath(a.out)
    if out[:2].upper() in ("D:", "E:") or os.path.exists(out) or not os.path.isdir(os.path.dirname(out)):
        print(f"REFUSED: --out must be a new file in an existing folder, not on D: or E: ({out})")
        return 2
    me, control = instrument_sha256(), None
    if a.source != CONTROL_SOURCE:
        if not a.control:
            print(f"REFUSED: run on {CONTROL_SOURCE} first and give its result with --control")
            return 2
        with open(a.control, encoding="utf-8") as fh:
            c = json.load(fh)
        control = {k: c.get(k) for k in ("source", "instrument_sha256", "asked", "asked_sha256", "asked_live",
                                         "fetched_utc")}
        if (control["source"], control["instrument_sha256"], control["asked_live"]) != (CONTROL_SOURCE, me, 0) \
                or (control["asked"], control["asked_sha256"]) != CONTROL_IDS:
            print(f"REFUSED: the control does not show 0 live of the {CONTROL_IDS[0]:,} ids by this instrument: "
                  f"{control}")
            return 2
    with open(a.ids, encoding="utf-8") as fh:
        asked = {ln.strip() for ln in fh if ln.strip()}
    if not asked or any(not s.startswith(a.source + ":") for s in asked):
        print(f"REFUSED: --ids must hold {a.source}:* ids only ({len(asked)} read)")
        return 2
    if a.source == CONTROL_SOURCE and (len(asked), ids_sha256(asked)) != CONTROL_IDS:
        print(f"REFUSED: the control asks for exactly the {CONTROL_IDS[0]:,} ids of the comparison, "
              f"not for {len(asked):,} other ids")
        return 2
    from jobs import ingest_imf_direct as J                              # noqa: PLC0415
    flow, agency, dims = store_dims(a.source, a.mirror)
    url = f"{J.BASE}/data/{agency},{flow}/all?detail=nodata"
    xml = out + ".xml.tmp"
    fetched = datetime.now(timezone.utc).isoformat(timespec="seconds")   # BEFORE the request
    try:
        n_bytes = (fetch or J.http_get_to_file)(url, xml)
        live, n_series, seen = live_ids(xml, a.source, flow, dims)
    finally:
        if os.path.exists(xml):
            os.remove(xml)
    if not n_series:
        print(f"REFUSED: {url} gave no series ({n_bytes} bytes)")
        return 2
    with open(out, "x", encoding="utf-8", newline="\n") as fh:
        fh.writelines(s + "\n" for s in sorted(live))
    res = {"source": a.source, "url": url, "fetched_utc": fetched, "bytes": n_bytes, "series": n_series,
           "live_ids": len(live), "sha256": file_sha256(out), "store_dims": dims, "seen_dims": seen,
           "form_same": seen == sorted(dims), "asked": len(asked), "asked_sha256": ids_sha256(asked),
           "asked_live": len(asked & live),
           "instrument_sha256": me, "control": control}
    with open(out + ".result.json", "x", encoding="utf-8", newline="\n") as fh:
        json.dump(res, fh, indent=1)
    print(f"{a.source}: {len(asked & live):,} of {len(asked):,} asked id(s) live; {n_series:,} series published; "
          f"key form {'as in the store' if res['form_same'] else f'NOT as in the store: {seen} against {dims}'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
