"""Shared fetcher for the fao_* sources, DIRECT from FAOSTAT's bulk distribution.

WHY. All 25 fao_* sources (136,754 series) arrive via the relay aggregator, whose index for the
FAO provider was last refreshed 2022-04-05 — over four years ago. FAOSTAT publishes
a bulk API listing 69 datasets each carrying its own DateUpdate, many refreshed
within the last month. The data is current at the publisher and four years stale in
our copy, and nothing on our side could tell, because the change signal we watched
belonged to the relay (ledger R73).

WHAT MAKES THIS A REPAIR RATHER THAN A RE-KEY. The relay-era keys turn out to BE
FAOSTAT's own codes: `FAO_QCL:5111.1.1016` is element 5111 (Stocks), area 1
(Armenia), item 1016 (Goats) — which is exactly what its title says. So the ids
reconstruct from the bulk CSV's own code columns with no translation table at all.
Measured on QCL: 19,869 of 20,238 published ids reproduced exactly (98.2%), and on
the 988,719 shared (key, year) points the values agree 92.22% — the remainder being
FAO's routine revisions, the same profile the IMF migration showed. Upstream also
carries 78,944 series against our 20,238 and runs two years further.

THE COLUMN ORDER IS DISCOVERED, NOT ASSUMED. Different FAOSTAT datasets expose
different code columns (QCL has Element/Area/Item; AE has Indicator/Cost Category/
Institution/Area), and which order our ids used is a fact about the the relay aggregator vintage,
not something to guess. tools/prove_faostat_repair.py tries the orderings, scores
each by how many PUBLISHED ids it reproduces, and emits the winner — so a wrong
guess cannot quietly mint a parallel id space.

The runtime self-check is the same one the IMF repairs use, for the same reason: a
wrong template does not raise, it invents ids beside the real ones and reports
success.
"""
from __future__ import annotations

import csv
import datetime as dt
import io
import json
import os
import time
import urllib.request
import zipfile

import pyarrow as pa

from ... import blob, config, merge, standing
from ...errors import TransientError, raise_if_unit_timeout
from ..base import NO_STAMP, Result, stamped
from ._common import Tally, finalize

DEDUP = ("series_key", "obs_date")
CONF_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_faostat_maps")
BULK_INDEX = "https://bulks-faostat.fao.org/production/datasets_E.json"
UA = {"User-Agent": "Econ-Fin Data Library admin@econdatalibrary.com"}
ID_FLOOR = 0.95
# Most rows for which the merge reports its changed keys. QCL, the largest FAO file here, holds 4,209,110 rows and FO
# 2,527,270 (FileRows, index read 2026-12-23), both above merge.CHANGED_KEYS_CAP. Above this cap the pass merges
# without the report, as before.
CHANGED_KEYS_CAP = 6_000_000


def load(source_id: str) -> dict:
    return json.load(io.open(os.path.join(CONF_DIR, f"{source_id}.json"),
                             encoding="utf-8"))


def _get(url, timeout=900):
    return urllib.request.urlopen(urllib.request.Request(url, headers=UA),
                                  timeout=timeout).read()


def _index():
    return json.loads(_get(BULK_INDEX, timeout=180).decode("utf-8-sig"))


def _entry(code: str):
    for x in _index()["Datasets"]["Dataset"]:
        if (x.get("DatasetCode") or "").upper() == code.upper():
            return x
    return None


def _token(code: str, e: dict | None):
    """The release an index entry names: "<code>:<DateUpdate>:<FileSize>". None when either field is missing (no
    release token may be built from a blank)."""
    e = e or {}
    if not e.get("DateUpdate") or not e.get("FileSize"):
        return None
    return f"{code}:{e['DateUpdate']}:{e['FileSize']}"


def _is_the_listed_file(e: dict, n_bytes: int) -> bool:
    """Is a body of `n_bytes` the file this index entry describes? FileSize is the byte count / 1,024, rounded UP, + "KB":
    12 of 12 datasets matched their Content-Length on 2026-12-23 (FO 18,696,646 B = "18259KB"; GLE 58,182,659 B =
    "56820KB"). A false answer costs one more download; a wrong true would hide a release."""
    return str(e.get("FileSize") or "").strip().upper() == f"{-(-n_bytes // 1024)}KB"


def vintage(source_id: str):
    """FAOSTAT's own DateUpdate for this dataset — it moves iff FAO republishes.

    Deliberately the PUBLISHER's field and not a relay's hash: the entire reason
    these sources sat four years stale is that the previous signal certified
    the relay's index rather than FAO's release.
    """
    try:
        code = load(source_id)["code"].upper()
        return _token(load(source_id)["code"], next(
            (x for x in _probe_index()["Datasets"]["Dataset"] if (x.get("DatasetCode") or "").upper() == code), None))
    except Exception:                                         # noqa: BLE001
        return None


_PROBE_INDEX = {"at": None, "index": None}
PROBE_INDEX_MAX_AGE_S = 900


def _probe_index():
    """The bulk index for the PROBES only, read at most once per 15 minutes in a process: 19 fao_* units ask in one
    pass. run() never uses it: it reads the index itself, so the token it stores is the one that named its file."""
    now = time.monotonic()
    if _PROBE_INDEX["index"] is None or now - _PROBE_INDEX["at"] > PROBE_INDEX_MAX_AGE_S:
        _PROBE_INDEX.update(index=_index(), at=now)
    return _PROBE_INDEX["index"]


def _catalog_ids(source_id: str) -> set:
    """The ids this source publishes. EMPTY = a readable catalogue with no rows for it. A catalogue that
    cannot be read RAISES: an empty set there would skip restrict_to_published and the id self-check and
    merge the whole superset unchecked (fao_qa: 75,786 duplicate series)."""
    from core import catalog_path                                  # noqa: PLC0415 - plan step 1
    try:
        con = catalog_path.connect_path(catalog_path.under(config.ROOT), write=False)
        # Strip ONLY the source prefix. A catalog id is
        # `fao_qcl:FAO_QCL:5111.1.1016` and the key this fetcher builds is
        # `FAO_QCL:5111.1.1016`, so the comparison must keep the middle segment.
        # Splitting twice compared `5111.1.1016` against `FAO_QCL:5111.1.1016` and
        # scored 0.0% — the self-check then refused a template the prover had just
        # measured at 98.2%. The guard was right to refuse; the two sides simply
        # were not speaking about the same string.
        try:
            return {r[0].split(":", 1)[1] for r in con.execute(
                "SELECT series_id FROM series WHERE source_id=?", (source_id,))
                if ":" in r[0]}
        finally:
            con.close()
    except catalog_path.CutoverRefused:
        raise                                                 # a wrong checkout after T0: not transient
    except Exception as e:                                    # noqa: BLE001
        raise TransientError(f"{source_id}: catalogue unreadable, the id self-check cannot run: {e!r}") from e


def label_faults(seen: dict, labels: dict, cols: list, built: set, known: set) -> list:
    """What a person must look at before the row filter may be used on this file. Only for what we publish.

    1. An element+item has a label that known_labels does not have: FAO renamed or split a label, or added a method.
    2. An element is in the file, but the filter kept no row of it: its label is gone.
    Never use another label in its place: it can be another method (fao_gf 72332, release of 2026-11-06)."""
    e, i = cols.index("Element Code"), cols.index("Item Code")

    def pairs(ids):
        return {(p[e], p[i]) for p in (k.split(":", 1)[-1].split(".") for k in ids) if len(p) == len(cols)}
    public, have = pairs(known) if known else set(seen), {p[0] for p in pairs(built)}
    out = [f"new label for {p[0]}.{p[1]}: {sorted(new)}" for p in sorted(seen.keys() & public)
           if (new := seen[p] - set(labels.get(p[0], labels.get("*", ()))))]
    return out + [f"the filter kept no row of element {x}" for x in sorted({p[0] for p in seen.keys() & public} - have)]


def _by_series(keys, years, vals, wanted) -> dict:
    """{key: {year: number}} for the wanted keys."""
    out: dict = {}
    for k, y, v in zip(keys, years, vals):
        if k in wanted:
            out.setdefault(k, {})[y] = v
    return out


def _stored(path: str, keys: set) -> dict:
    """The same from our store."""
    import pyarrow.compute as pc                                   # noqa: PLC0415
    t = blob.read_table(path, columns=["series_key", "obs_date", "value"])
    t = t.filter(pc.and_(pc.is_in(t.column("series_key"), pa.array(sorted(keys), pa.string())), pc.is_valid(t.column("value"))))
    return _by_series(t.column("series_key").to_pylist(), pc.year(t.column("obs_date")).to_pylist(), t.column("value").to_pylist(), keys)


def _parts(key: str, cols: list) -> dict:
    return dict(zip(cols, key.split(":", 1)[1].split(".")))


def _goes_on(cfg: dict, source_id: str, known: set, path: str, file_rows: tuple):
    """ids -> {id: (the public id of the series in which its numbers go on, times)}. The pairs of codes stand in the map ("successors",
    from FAO's own code lists, a person puts them there); the numbers must prove each series (standing.proved), and the new series
    must be public."""
    cols, prefix = cfg["key_columns"], cfg["key_prefix"]

    def look(gone) -> dict:
        want = []                                                   # (old id, the new one as a key of this file, its public id, times)
        for rule in cfg.get("successors") or []:
            other = rule.get("source")
            to, there = (load(other), _catalog_ids(other)) if other else (cfg, known)
            for k in gone:
                p = _parts(k, cols)
                if len(p) == len(cols) and all(p[c] == a for c, a in rule["from"].items()):
                    p.update(rule["to"])
                    public = f"{to['key_prefix']}:" + ".".join(p[c] for c in to["key_columns"])
                    if public in there:
                        want.append((k, f"{prefix}:" + ".".join(p[c] for c in cols), f"{other or source_id}:{public}", rule.get("times", 1)))
        if not want:
            return {}
        old, new = _stored(path, {w[0] for w in want}), _by_series(*file_rows, {w[1] for w in want})
        return {k: (public, times) for k, key, public, times in want if standing.proved(old.get(k, {}), new.get(key, {}), times)}
    return look


def _could_follow(cfg: dict, path: str, file_rows: tuple):
    """ids -> {id: "<codes> -> <codes>"}: another series of the same area in FAO's file with the same numbers, or with our numbers times one
    constant. A candidate for a person, never a public text."""
    cols = cfg["key_columns"]

    def look(ids) -> dict:
        if not ids:
            return {}
        areas = {_parts(k, cols).get("Area Code") for k in ids}
        near = {k for k in set(file_rows[0]) if _parts(k, cols).get("Area Code") in areas}
        old, new, out = _stored(path, set(ids)), _by_series(*file_rows, near), {}
        by_area: dict = {}
        for k, x in new.items():
            by_area.setdefault(_parts(k, cols)["Area Code"], []).append((k, x))
        for k in ids:
            a, best = _parts(k, cols), None
            for key, x in by_area.get(a.get("Area Code"), ()):
                r = standing.ratio(old.get(k, {}), x)
                b = _parts(key, cols)
                rank = (r != 1, sum(a[c] != b[c] for c in cols))    # the same numbers first, then the fewest other codes
                if r is not None and (best is None or rank < best[0]):
                    best = (rank, ", ".join(f"{c.removesuffix(' Code')} {a[c]} -> {b[c]}" for c in cols if a[c] != b[c])
                            + ("" if r == 1 else f", our number times {r:.4g}"))
            if best:
                out[k] = best[1]
        return out
    return look


def run(source_id: str) -> Result:
    cfg = load(source_id)
    code, cols = cfg["code"], cfg["key_columns"]
    prefix, conv = cfg["key_prefix"], cfg.get("date_convention", "start")
    tally = Tally()
    out_dir = config.source_dir(source_id)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"{source_id}.parquet")
    before = blob.row_count(path) if blob.exists(path) else 0

    try:
        e = _entry(code)
        if not e:
            tally.structural_unit(f"{code}: absent from the FAOSTAT bulk index")
            return finalize(tally, before, None, source=source_id)
        raw = _get(e["FileLocation"])
    except Exception as ex:                                   # noqa: BLE001
        raise TransientError(f"{code}: {ex!r}") from ex

    try:
        z = zipfile.ZipFile(io.BytesIO(raw))
        member = next((n for n in z.namelist()
                       if n.lower().endswith("(normalized).csv")), None)
        if member is None:
            tally.structural_unit(f"{code}: zip has no normalized CSV")
            return finalize(tally, before, None, source=source_id)
        text = z.read(member).decode("utf-8-sig", errors="replace")
    except zipfile.BadZipFile as ex:
        raise TransientError(f"{code}: bad zip ({len(raw):,} B): {ex}") from ex

    rd = csv.DictReader(io.StringIO(text))
    present = set(rd.fieldnames or [])
    missing = [c for c in cols if c not in present]
    if missing:
        # FAO renamed or dropped a code column. Building keys without it would
        # silently collapse distinct series onto one id, so refuse.
        tally.structural_unit(f"{code}: key column(s) gone: {missing}")
        return finalize(tally, before, None, source=source_id)

    # ROW FILTERS. Some datasets carry a methodology dimension OUTSIDE the key
    # (GCE/GLE have Source = 'FAO TIER 1' vs 'UNFCCC', with 14k+ colliding
    # (key, year) points between them). Building keys without filtering would let
    # dedup pick between two methodologies non-deterministically, so a map may pin
    # {"column": "required value"} pairs; non-matching rows are skipped.
    # known_labels: {element code, or "*" for all others: the labels that a person has seen for it}. FAO can split a label:
    # in the GF release of 2026-11-06 our series went on as "FAO TIER 1 (biomass)" and the old label "FAO TIER 1" stayed,
    # with other values. So a label that is not in this list stops the file (label_faults below).
    row_filters, labels = cfg.get("row_filters") or {}, cfg.get("known_labels") or {}
    for c in row_filters:
        if c not in present:
            tally.structural_unit(f"{code}: row_filters column gone: {c}")
            return finalize(tally, before, None, source=source_id)

    keys, dates, vals = [], [], []
    n_bad = 0
    edition = str(e.get("DateUpdate") or "")[:10]
    later: set = set()                  # the flags of the numbers for years after the edition: FAO marks a forecast with "F"
    seen: dict = {}                     # (element, item) -> the labels of its rows in FAO's file
    other: set = set()                  # the series of the rows that the filter leaves out
    for row in rd:
        if row_filters:
            seen.setdefault(((row.get("Element Code") or "").strip(), (row.get("Item Code") or "").strip()), set()).add(
                " / ".join((row.get(c) or "").strip() for c in row_filters))
            if any((row.get(c) or "").strip() != w for c, w in row_filters.items()):
                other.add(f"{prefix}:" + ".".join((row.get(c) or "").strip() for c in cols))
                continue
        v = (row.get("Value") or "").strip()
        y = (row.get("Year Code") or row.get("Year") or "").strip()
        if not v or not y[:4].isdigit():
            continue
        try:
            fv = float(v.replace(",", ""))
        except ValueError:
            n_bad += 1
            continue
        yr = int(y[:4])
        if edition[:4].isdigit() and yr > int(edition[:4]):
            later.add((row.get("Flag") or "").strip())
        keys.append(f"{prefix}:" + ".".join((row.get(c) or "").strip() for c in cols))
        dates.append(dt.date(yr, 1, 1) if conv == "start" else dt.date(yr, 12, 31))
        vals.append(fv)

    if not keys:
        tally.structural_unit(f"{code}: CSV parsed but no usable observations")
        return finalize(tally, before, None, source=source_id)

    known = _catalog_ids(source_id)
    built = set(keys)
    file_rows, in_file = (keys, [d.year for d in dates], vals), built       # all of FAO's file, before the restriction below

    # RESTRICT a source that was MERGED INTO the dataset it is now served by.
    # FAOSTAT folded QL, QP and QA into QCL, so reading QCL for fao_qa returns the
    # whole merged dataset — 78,968 series where fao_qa published 3,182. Publishing
    # that verbatim mints 75,786 series that duplicate fao_qcl's content under a
    # second prefix: the same observations served twice under different ids, which
    # inflates every count and gives users two answers to one question. The repair
    # these sources need is to keep their OWN series updating, not to absorb the
    # superset they were merged into — the superset already has a source of its own.
    if cfg.get("restrict_to_published") and known:
        keep = [i for i, k in enumerate(keys) if k in known]
        if keep:
            dropped = len(built) - len(set(keys[i] for i in keep))
            keys = [keys[i] for i in keep]
            dates = [dates[i] for i in keep]
            vals = [vals[i] for i in keep]
            built = set(keys)
            print(f"[faostat] {source_id}: restricted to its published id set — "
                  f"{dropped:,} series belonging to the merged superset were NOT "
                  f"republished under this prefix", flush=True)

    if row_filters:
        faults = label_faults(seen, labels, cols, built, known)
        if faults:
            print(f"[faostat] FAIL {source_id}: {'; '.join(faults)}. Compare the values of each label with our stored series, "
                  f"then change row_filters and known_labels in _faostat_maps/{source_id}.json. Refusing.", flush=True)
            tally.structural_unit(f"{code}: the labels of the row filter changed at FAO: {'; '.join(faults)}")
            return finalize(tally, before, None, source=source_id)
    # A published series that FAO gives under other labels only (fao_gf: 7 areas of 72332) keeps its stored rows and gets
    # no new ones. The note of the pass says so; it is no reason to stop the others.
    kept = sorted((other & known) - built)
    if kept:
        print(f"[faostat] {source_id}: not renewed, stored rows kept, FAO has only other labels for these {len(kept)} "
              f"series: {', '.join(kept)}", flush=True)
        tally.kept = f"{len(kept)} series not renewed: FAO has only other labels for them"

    if known:
        # EXPANSION CEILING. The id check below confirms we still cover what we
        # publish; it says nothing about how much we ADD. fao_qa passed that check at
        # 99.2% while quietly minting 75,786 duplicate series. Growth is normal — QCL
        # legitimately went 20,238 -> 79,315 — but growth of this shape on a source
        # served by ANOTHER source's dataset is the signature of absorbing a superset.
        if len(built) > 5 * len(known):
            print(f"[faostat] WARNING {source_id}: {len(built):,} series built from "
                  f"{len(known):,} published — a {len(built)/len(known):.0f}x "
                  f"expansion. If this source was merged into {code}, it should set "
                  f"restrict_to_published; otherwise confirm the growth is real.",
                  flush=True)
        hit = len(built & known) / len(known)
        # A source whose gap is a MEASURED upstream restructure (not a wrong
        # template) may carry its own floor in the map JSON, with the
        # decomposition documented there (fao_ql: 84.3%, gap = 4 re-coded
        # elements + 2 re-coded items, value-verified — #19/R91). A wrong
        # template still scores near zero and is refused either way.
        floor = float(cfg.get("id_floor", ID_FLOOR))
        if hit < floor:
            print(f"[faostat] FAIL {source_id}: rebuilt keys match only "
                  f"{100 * hit:.1f}% of the {len(known):,} published ids "
                  f"(floor {100 * floor:.0f}%). The key template is wrong or "
                  f"FAOSTAT restructured — merging would MINT NEW IDS beside the "
                  f"live ones and leave every published series frozen. Refusing.",
                  flush=True)
            tally.structural_unit(f"{code}: id match {100 * hit:.1f}%")
            return finalize(tally, before, None, source=source_id)
        print(f"[faostat] {source_id}: {len(keys):,} obs / {len(built):,} series, "
              f"{100 * hit:.1f}% of published ids reproduced"
              + (f", {n_bad:,} unreadable values" if n_bad else ""), flush=True)

    tbl = pa.table({"series_key": pa.array(keys, pa.string()),
                    "obs_date": pa.array(dates, pa.date32()),
                    "value": pa.array(vals, pa.float64())})
    # A RELEASE THAT ONLY REVISES OLD VALUES IS A CHANGE. Counting added rows alone booked it `no_change`, and
    # no_change derives no CSV: the store took FAO's new values and the served files kept the old ones. The merge
    # compares the values, so ask it. The changed set also limits the CSV phase to the series that changed.
    changed = None
    if tbl.num_rows <= CHANGED_KEYS_CAP:
        n, md, changed = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=DEDUP,
                                               report_changed_keys=True, changed_keys_cap=CHANGED_KEYS_CAP)
    else:
        n, md = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=DEDUP)
    if changed and n <= before:
        tally.revised_unit(code)
    else:
        tally.added_unit(max(0, n - before), code)
    cursors = {}
    for k, d in zip(tbl.column("series_key").to_pylist(),
                    tbl.column("obs_date").to_pylist()):
        if d is not None and (k not in cursors or d > cursors[k]):
            cursors[k] = d
    res = finalize(tally, n, md, source=source_id,
                   series_cursors={k: v.isoformat() for k, v in cursors.items()})
    res.changed_keys = changed
    # THE RELEASE TOKEN, NOT finalize's "date-tail" (the _unctad.py fix, R1154): the weekly release check
    # (strategies/base.py RELEASE_CHECK) compares it with FAO's index, 107 KB, and downloads only after a release.
    # It is safe to store (R1960) because it comes from the SAME index read that named the file, read BEFORE the
    # download (a release that lands during the pull reads as changed at the next check), and only when the body has
    # the size that entry lists. An index that moves before its file would otherwise seal the old file: NO_STAMP
    # stores no token at all, where the placeholder would be filled with the pre-run probe (Strategy._carry_probe).
    tok = _token(code, e)
    if res.status in ("ok", "no_change") and tok is not None:
        if _is_the_listed_file(e, len(raw)):
            res.new_vintage = stamped(tok)
        else:
            res.new_vintage = NO_STAMP
            print(f"[faostat] {source_id}: the file has {len(raw):,} B, the index lists {e.get('FileSize')}; no "
                  f"release token stored, so the next release check reads the file again", flush=True)
    if known and edition and res.status in ("ok", "no_change"):
        # published series that FAO's file has no numbers for. Those under another label (kept above) are in it.
        # The numbers are merged. A fault in the list must not make this a failed pass, because then its CSVs wait for the next one.
        try:
            res.mail_note = standing.renew(
                source_id, "FAO", edition, known, in_file | other, int(edition[:4]) if later == {"F"} else None,
                _goes_on(cfg, source_id, known, path, file_rows), _could_follow(cfg, path, file_rows))
        except Exception as x:                                      # noqa: BLE001
            raise_if_unit_timeout(x)
            res.mail_note = (f"the list of the series that stand still could not be made ({type(x).__name__}: {str(x)[:120]}). The numbers of this "
                             f"pass are in the store; the list of the last pass stays")
            print(f"[faostat] {source_id}: {res.mail_note}", flush=True)
    return res
