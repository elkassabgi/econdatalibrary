"""S5 bulk fetcher — Ember (electricity/energy transition data, CC BY 4.0, no key).

Ember publishes ~90 current CSVs to a public GCS bucket; the ingester splits them into one parquet
per source CSV under clean_full/ember/ (58 on R2 today), schema (series_key, obs_date, value, + the
dataset's own dimension columns). series_key is a pipe-joined dimension tuple built by
jobs.ingest_ember.route() — vintage-free, so a re-merge dedups rather than duplicating.

There is no server-side date filter, but the GCS JSON listing gives a per-OBJECT machine vintage:
every object carries `updated` + `size` (+ md5Hash/generation). That is a faostat-style per-dataset
vintage, so this is the manifest-vintage template: list the bucket once, and re-download ONLY the
objects whose (updated|size) moved since the stored sidecar. Unchanged objects cost nothing.

Everything that determines a series_key is REUSED from jobs.ingest_ember (enumerate_catalog,
current_csvs, dataset_id, download_bytes, read_csv_bytes, route) so the fetcher and the first-pass
ingest agree byte-for-byte. Store I/O via blob (R36); sidecar lives on the STORE, not the runner.

THE PUBLIC SERIES (2026-12-24). All 60 resolve from two stored files, yearly_ and
monthly_full_release_long_format. On 2026-11-02 Ember replaced those files by a one-row notice with a new
address; this fetcher called the notice "empty", stored its stamp and said ok, and the series stood still.
Now the global release files feed the two stored files (ig.RELEASE_FEEDS) under the old series_key values, with a
stamp of their own in the sidecar ("feed:<dataset id>"). A notice is good when it names the file that we read
instead. When it stands in the place of a file that we never took, it is one line in the log. Every other notice, a file without a data row, and a held file that parses to 0 rows are
named errors, with the new address, on each pass until somebody acts.

What the two stored files hold now: every measure that Ember still gives under the same name follows the new
edition (61 of 66 yearly, 47 of 51 monthly). "Gas and Other Fossil", demand per capita and the day-ahead price have no
successor column; their rows stay at the edition of 2026-07-24 and the log counts them. No public series reads them.
The release files are also stored as wide files of their own: the same data twice, do not count both. The
europe_ and us_ long-format files stopped on the same day; no public series reads them, nor the India and price files.

HONEST-STATUS: listing failure -> TransientError (partial, retried, data kept). A per-object download/
parse failure -> transient_unit for that object (others still publish). A changed object that parses
to ZERO rows -> the same, and its vintage is NOT advanced (a break re-surfaces instead of
being sealed in). Not structural_unit: finalize raises on it, and the CSVs of the merged files would not be made. Cursors are emitted for every merged series (R41).
"""
from __future__ import annotations
import hashlib
import json
import os

import pyarrow as pa
import requests

from ... import config, blob, merge
from ...errors import TransientError, DefinitiveError
from ..base import Result
from ._common import Deadline, Tally, finalize
from jobs import ingest_ember as ig   # reuse the production enumerate/parse/route

# Wall-clock cap for one ember run: it walks every CSV in the published dataset list,
# and sources run strictly serially, so a slow upstream here delays the whole fleet.
# Datasets not reached keep their existing rows and are re-tried by a later pass.
BUDGET_MIN = 20

SOURCE = "ember"
DEDUP = ("series_key", "obs_date")
SIDECAR = "_bulk_vintages.json"      # {dataset_id: "updated|size"} — blob-routed
FEED_RULE = "feed1"                  # part of the probe text: a new rule here makes the next check read the files again
FEED = "feed:"                       # sidecar key of a feed: FEED + dataset id of the release file
# An object this small is read on each pass, also when its stamp did not move: Ember's notices have 320 to 325
# bytes, and six of them were stored as "seen" before this fetcher could read a notice.
NOTICE_BYTES = 1_000
# Places of the public monthly series (the yearly ones have all places of the resolver).
_PUBLIC_MONTHLY_GEO = ("WORLD", "EU", "USA")
# A stored row of a public series that the new edition does not have is an error until a person looked:
# {(file stem, series_key, "YYYY-MM-DD"): "the proof"}. Empty: 0 such rows on 2026-12-24.
_ONLY_OURS_PROVEN: dict = {}
# the dimension columns write_parquet may emit, in its exact order
_DIM_COLS = ("geography", "area", "state", "category", "subcategory",
             "variable", "unit", "dimension", "series")


def _session():
    s = requests.Session()
    s.headers.update({"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"})
    return s


def _vintage(obj) -> str:
    """Per-object vintage token: the GCS (updated|size) pair."""
    return f"{obj.get('updated', '')}|{obj.get('size', '')}"


def _catalog(sess, raise_transient: bool):
    try:
        items = ig.enumerate_catalog(sess)
    except Exception as e:
        if raise_transient:
            raise TransientError(f"ember: catalog listing failed: {e}")
        return None
    if not items:
        if raise_transient:
            raise TransientError("ember: catalog listing returned nothing")
        return None
    return ig.current_csvs(items)


def current_vintage(unit) -> str | None:
    """Cheap probe: a hash over every current CSV's (name, updated, size). Changes iff any moved."""
    csvs = _catalog(_session(), raise_transient=False)
    if not csvs:
        return None
    h = hashlib.sha256()
    for o in sorted(csvs, key=lambda x: x.get("name", "")):
        h.update(f"{o.get('name','')}={_vintage(o)};".encode())
    return f"ember:{FEED_RULE}:{h.hexdigest()[:16]}"


def _load_sidecar(out_dir) -> dict:
    raw = blob.read_bytes(os.path.join(out_dir, SIDECAR))
    if not raw:
        return {}
    try:
        return json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return {}


def _save_sidecar(out_dir, data) -> None:
    blob.write_bytes_atomic(os.path.join(out_dir, SIDECAR),
                            json.dumps(data, indent=2, sort_keys=True).encode("utf-8"))


def _rows_to_table(rows):
    """Build the table exactly as ig.write_parquet does, so the schema matches what is on disk."""
    cols = {k: [r.get(k) for r in rows] for k in _DIM_COLS if any(k in r for r in rows)}
    return pa.table({
        "series_key": pa.array([str(r["series_key"]) for r in rows], pa.string()),
        "obs_date": pa.array([r["obs_date"] for r in rows], pa.date32()),
        "value": pa.array([float(r["value"]) for r in rows], pa.float64()),
        **{k: pa.array([None if v is None else str(v) for v in cols[k]], pa.string())
           for k in cols},
    })


def _series_maxes(tbl):
    out = {}
    for k, d in zip(tbl.column("series_key").to_pylist(), tbl.column("obs_date").to_pylist()):
        if d is None:
            continue
        if k not in out or d > out[k]:
            out[k] = d
    return {k: v.isoformat() for k, v in out.items()}


def public_keys(stem: str) -> set:
    """The series_key values of the public series that the resolver reads from this file, from ITS tables."""
    import core.derive_csv  # noqa: F401,PLC0415 - puts clients/python on sys.path
    from econdl import _resolve as _r                                   # noqa: PLC0415
    out = set()
    for freq, fname in _r._EMBER_FILE.items():
        if fname != stem + ".parquet":
            continue
        for geo, native in _r._EMBER_GEO.items():
            if freq == "M" and geo not in _PUBLIC_MONTHLY_GEO:
                continue
            out |= {"|".join((native, *dims)) for dims in _r._EMBER_METRICS[freq].values()}
    return out


def _held(path: str) -> list:
    """[(series_key, "YYYY-MM-DD")] of the stored file."""
    if not blob.exists(path):
        return []
    old = blob.read_table(path, columns=["series_key", "obs_date"])
    return [(k, str(d)) for k, d in zip(old.column("series_key").to_pylist(), old.column("obs_date").to_pylist())]


def _only_ours(held: list, stem: str, rows: list) -> tuple[list, dict]:
    """The stored rows that the new edition does not have: (those of public series, without the proven ones;
    {measure: [number, newest date]} of the others)."""
    new = {(r["series_key"], str(r["obs_date"])) for r in rows}
    public = public_keys(stem)
    lost, other = [], {}
    for k, d in held:
        if (k, d) in new:
            continue
        if k in public:
            if (stem, k, d) not in _ONLY_OURS_PROVEN:
                lost.append((k, d))
        else:
            n = other.setdefault(k.split("|", 1)[-1], [0, ""])
            n[0], n[1] = n[0] + 1, max(n[1], d)
    return sorted(lost), other


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    sess = _session()

    csvs = _catalog(sess, raise_transient=True)      # listing outage -> TransientError
    sidecar = _load_sidecar(out_dir)
    tally = Tally()
    cursors: dict[str, str] = {}
    # MERGE-MEASURED CHANGED KEYS, in the form '<file stem>:<series_key>'. The cursor set named every
    # key in every merged file (90,422-167,041 per pass) and none can map: ember's 60 catalogue ids
    # are ember:<A|M>:<metric>:<GEO>, which the resolver serves from ONE native key in ONE of two files
    # (econdl._resolve._resolve_ember). The same native key can sit in other files that serve
    # nothing, so the FILE is part of the changed key, and the orchestrator maps it back
    # (_catalog_ids_for's ember block). Past merge.CHANGED_KEYS_CAP run-wide the set is dropped to None
    # with cursor_cap_hit, as abs does (R1115): an unbounded dict on a 16 GB runner is not an option.
    changed: dict | None = {}
    maxd = None
    published = 0
    dl = Deadline(minutes=BUDGET_MIN)
    objects = {o["name"] for o in csvs if o.get("name")}
    listed = {ig.dataset_id(n) for n in objects}
    fed_by = {stem: ds for ds, stem in ig.RELEASE_FEEDS.items()}       # our file -> the release file that feeds it
    data_again: set = set()                                            # listed old files that are data, not a notice

    def _publish(label: str, path: str, rows: list, always=frozenset()) -> bool:
        """Merge one file and book it. False: refused by a merge guard, stored rows kept. `always`: keys to report as
        changed whatever the merge found."""
        nonlocal published, maxd, changed
        tbl = _rows_to_table(rows)
        before = blob.row_count(path) if blob.exists(path) else 0
        try:
            n, md, ch = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=DEDUP,
                                              report_changed_keys=True,
                                              changed_keys_cap=max(tbl.num_rows, 1))
        except DefinitiveError as e:
            # a never-shrink/guard trip on ONE dataset must not abort the whole source —
            # but say WHICH dataset and WHICH guard, or the survival is untraceable
            tally.transient_unit(f"{label}: merge guard — {str(e)[-60:]}")
            return False
        last = _series_maxes(tbl)
        ch = {**{k: last[k] for k in always if k in last}, **ch}
        published += n
        if n - before > 0:
            tally.added_unit(n - before)
        elif ch:
            # REVISED, NOT EMPTY (review R1125): no row was added, but the merge changed served
            # values. Booked empty, the pass read `no_change`, the CSV phase never ran, and the
            # sidecar (advanced by the caller) made the next pass skip the file - the old value stayed served.
            tally.revised_unit(label)
        else:
            tally.added_unit(0)
        cursors.update(last)
        if changed is not None:
            stem = os.path.basename(path)[:-len(".parquet")]
            changed.update((f"{stem}:{k}", v) for k, v in ch.items())
            if len(changed) > merge.CHANGED_KEYS_CAP:
                print(f"[ember] changed keys passed {merge.CHANGED_KEYS_CAP:,} this run (at {label}) - "
                      f"reporting the changed set as UNKNOWN (cursor_cap_hit); a full re-derive is "
                      f"owed", flush=True)
                changed = None
        if md and (maxd is None or str(md) > str(maxd)):
            maxd = md
        return True

    def _feed(ds_id: str, df, cur_v: str) -> None:
        """Carry on the stored long-format file, and with it the public series, from the new release file."""
        stem = ig.RELEASE_FEEDS[ds_id]
        path = os.path.join(out_dir, stem + ".parquet")
        held = _held(path)
        try:
            measures = ig.release_measures(df, {k.split("|", 1)[-1] for k, _d in held})
            rows = ig.release_to_long(df, measures)
        except Exception as e:                                   # noqa: BLE001
            tally.transient_unit(f"{stem} from {ds_id}: {type(e).__name__} {str(e)[:90]}")
            return
        have = {r["series_key"] for r in rows}
        absent = sorted(public_keys(stem) - have)
        lost, other = _only_ours(held, stem, rows)
        for m, (n, newest) in sorted(other.items()):
            print(f"[ember] {stem}: {n} stored row(s) of series that are not public are not in the new edition, "
                  f"kept: {m}, newest {newest}", flush=True)
        for k, d in lost:
            print(f"[ember] {stem}: only ours, kept: {k} {d}", flush=True)
        # A pass can stop between this merge and the stamps, which are saved at its end. Then the next merge finds
        # nothing new, and the CSVs would stay old. So a feed without its stamp reports all its public series.
        ok = bool(rows) and _publish(f"{stem} from {ds_id}", path, rows, always=public_keys(stem))
        if absent or lost:
            tally.transient_unit(f"{stem}: the new edition lacks {len(absent)} public series and {len(lost)} stored "
                                 f"row(s) of public series, stored rows kept; first: "
                                 f"{(absent + [f'{k} {d}' for k, d in lost])[0]}")
        elif ok:
            sidecar[FEED + ds_id] = cur_v      # advance ONLY after a clean publish that lost nothing

    def _notice(ds_id: str, addr: str, cur_v: str) -> None:
        """Ember replaced this file by a notice. A file of ours that moved is good only when we read the file that the
        notice names. A file that we never took (no stored file, no public series) is a line in the log: nothing of
        ours stands still, and its successor is an addition that a person can decide on."""
        name = ig.notice_object(addr)
        new_ds = ig.dataset_id(name) if name in objects else ""
        want = fed_by.get(ds_id)
        if new_ds and (want is None or new_ds == want):
            print(f"[ember] {ds_id}: ended by Ember, we read {new_ds} instead", flush=True)
            sidecar[ds_id] = cur_v
            return
        if want is None and not blob.exists(os.path.join(out_dir, ds_id.replace("/", "__") + ".parquet")):
            print(f"[ember] {ds_id}: a file that we never took, ended by Ember, new address {addr or 'not given'}",
                  flush=True)
            sidecar[ds_id] = cur_v
            return
        tally.transient_unit(f"{ds_id}: Ember replaced this file, new address {addr or 'not given'}; "
                             f"we do not read it, stored rows kept")

    # The files that feed the public series come first, so the budget cannot stop before them.
    for obj in sorted(csvs, key=lambda o: ig.dataset_id(o.get("name") or "") not in ig.RELEASE_FEEDS):
        key = obj.get("name")
        if not key:
            continue
        ds_id = ig.dataset_id(key)
        path = os.path.join(out_dir, ds_id.replace("/", "__") + ".parquet")
        cur_v = _vintage(obj)
        unchanged = sidecar.get(ds_id) == cur_v and blob.exists(path)
        feed_due = ds_id in ig.RELEASE_FEEDS and not (
            sidecar.get(FEED + ds_id) == cur_v
            and blob.exists(os.path.join(out_dir, ig.RELEASE_FEEDS[ds_id] + ".parquet")))
        # unchanged AND already held -> skip entirely (not counted; it is up to date), but look
        # into a file that is small enough to be a notice
        if unchanged and not feed_due:
            if int(obj.get("size") or 0) <= NOTICE_BYTES:
                try:
                    addr = ig.notice_address(ig.read_csv_bytes(ig.download_bytes(sess, key)))
                except Exception as e:                           # noqa: BLE001
                    tally.transient_unit(f"{ds_id}: {type(e).__name__} {str(e)[:60]}")
                    continue
                if addr is not None:
                    _notice(ds_id, addr, cur_v)
                    continue
            if ds_id in fed_by:
                data_again.add(ds_id)
            continue

        # Budget checked AFTER the unchanged-skip: an already-current dataset costs no
        # upstream call, so it must not consume the budget or count as deferred work.
        if dl.spent():
            print(f"[ember] budget {BUDGET_MIN} min spent — {ds_id} not pulled this run; "
                  f"a later pass retries it", flush=True)
            tally.deferred_unit(ds_id)
            continue

        try:
            raw = ig.download_bytes(sess, key)
            df = ig.read_csv_bytes(raw)
            addr = ig.notice_address(df)
            if addr is not None:
                _notice(ds_id, addr, cur_v)
                continue
            if feed_due:
                _feed(ds_id, df, cur_v)
            if unchanged:
                continue
            if ds_id in fed_by:
                data_again.add(ds_id)
                if fed_by[ds_id] in listed:
                    # Two files for the same public series: a merge of both would mix two editions.
                    tally.transient_unit(f"{ds_id}: is a data file again, while {fed_by[ds_id]} feeds its series; "
                                         f"not merged, a person must choose")
                    continue
            family, rows = ig.route(ds_id, df)
        except Exception as e:                                   # noqa: BLE001
            # This catch spans download, CSV parse AND routing, so the exception TYPE is the
            # only thing that says which of the three broke. Unlabelled it collapsed to
            # "4/48 sub-unit(s) transient-failed" — the same row whether ember's CDN was down
            # or our router rejected a renamed column.
            tally.transient_unit(f"{ds_id}: {type(e).__name__} {str(e)[:60]}")
            continue

        if not rows:
            no_data = not len(df)
            if no_data or blob.exists(path):
                tally.transient_unit(f"{ds_id}: {'no data row in the file' if no_data else 'parsed to 0 rows'}"
                                     f"{', stored rows kept' if blob.exists(path) else ''}")
            elif family == "unparsed":
                # route() matched NO parser family: this object is not one of Ember's data CSVs
                # (the first-pass ingest skips these too — it produced 58 parquets from 90 CSVs).
                # That is a legitimate empty, NOT a break. Advance the vintage so we don't
                # re-download it every tick; if Ember ever changes the file its (updated|size)
                # moves and we re-examine it then.
                tally.empty_unit()
                sidecar[ds_id] = cur_v
            else:
                # A KNOWN parser family produced zero rows — suspicious, but NOT structural:
                # finalize() RAISES DefinitiveError on any structural unit, which aborts the
                # whole source so none of the other datasets publish (run 30133686534: 11/32
                # such files -> nothing merged at all). Count it empty and deliberately do NOT
                # advance the vintage, so the file is re-examined every tick until it yields
                # rows — a persistent break stays visible instead of being silently sealed in.
                tally.answered_empty(ds_id, blob.exists(path))
            continue

        if _publish(ds_id, path, rows):
            sidecar[ds_id] = cur_v          # advance ONLY after a clean publish

    for ds_id, stem in ig.RELEASE_FEEDS.items():
        # Nobody writes a file with public series: the release file left the list and the old one is no data file.
        if ds_id not in listed and stem not in data_again and blob.exists(os.path.join(out_dir, stem + ".parquet")):
            tally.transient_unit(f"{stem}: {ds_id} is not in Ember's list, nothing feeds its public series, "
                                 f"stored rows kept")

    _save_sidecar(out_dir, sidecar)

    if published == 0:
        published = sum(blob.row_count(os.path.join(out_dir, f))
                        for f in blob.list_parquets(out_dir))

    res = finalize(tally, published, maxd or (since or None), source=SOURCE,
                   series_cursors=cursors)
    res.changed_keys = changed
    if changed is None:
        res.cursor_cap_hit = True
    return res
