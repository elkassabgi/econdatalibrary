"""The guard for a store file that is written WHOLE (no merge): the new file is judged before it replaces the old one.

WHY (2026-12-24). A fetcher that downloads a complete table and replaces our file compares the new file with its own
download, never with the file that we hold. A download without its value column then replaces good numbers by empty
cells, and the pass is `ok`. blob.publish_file is too late for this question: the local file is replaced before it.

REFUSED from the first day (FileRefused; the caller has replaced nothing, the old file stays):
  - the value column is missing;
  - the new file has rows but not one number, or it has no rows where the old one had some;
  - the download is shorter than its stated length.
ONLY REPORTED, no limit yet: fewer rows, fewer numbers or more zeros for a date. report() prints one line for each
file that lost something, with a fixed form (REPORT_WORD), and totals() one line for the pass. Limits come after these
numbers are measured on real updates. A refusal for a loss by date is NOT built.

NUMBER means: not empty, not NaN, not infinite. LIMIT of the report: it counts for a date, not for a series. When one
series loses its value and another one gets a value on the same date, nothing is seen.
"""
from __future__ import annotations

import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .errors import DefinitiveError

REPORT_WORD = "WHOLE-FILE-REPORT"
REPORT_MAX_S = 360.0                       # reading of old files for the report, in all, in one process
_BATCH = 1 << 19


class FileRefused(DefinitiveError):
    """The new file was not written. The text starts with VALUES REFUSED, for the note and the mail."""

    def __init__(self, name, why):
        super().__init__(f"VALUES REFUSED: {name}: {why}; the old file is kept")


def stated_length(headers, body) -> "str | None":
    """Why a downloaded body is short, or None. A compressed body is not judged: its length is the length on the wire
    (and a cut gzip body fails when it is unpacked)."""
    if (headers.get("Content-Encoding") or "identity").strip().lower() != "identity":
        return None
    said = str(headers.get("Content-Length") or "").strip()
    if said.isdigit() and int(said) > 0 and len(body) < int(said):
        return f"the download has {len(body):,} of {int(said):,} stated bytes"
    return None


def _sums(t) -> pa.Table:
    g = t.group_by("d").aggregate([("rows", "sum"), ("numbers", "sum"), ("zeros", "sum")])
    return g.select(["d", "rows_sum", "numbers_sum", "zeros_sum"]).rename_columns(["d", "rows", "numbers", "zeros"])


def _by_date(files) -> pa.Table:
    """obs_date -> rows, numbers, zeros over all `files`. Reads two columns, batch by batch."""
    parts = []
    for f in files:
        with pq.ParquetFile(f) as pf:
            for b in pf.iter_batches(batch_size=_BATCH, columns=["obs_date", "value"]):
                v = pc.cast(b.column(b.schema.get_field_index("value")), pa.float64(), safe=False)
                ok = pc.fill_null(pc.is_finite(v), False)
                zero = pc.fill_null(pc.equal(v, 0.0), False)
                parts.append(_sums(pa.table({"d": b.column(b.schema.get_field_index("obs_date")),
                                             "rows": pc.cast(pc.is_valid(ok), pa.int64()),
                                             "numbers": pc.cast(ok, pa.int64()), "zeros": pc.cast(zero, pa.int64())})))
    if not parts:
        return pa.table({"d": pa.array([], pa.date32()), "rows": pa.array([], pa.int64()),
                         "numbers": pa.array([], pa.int64()), "zeros": pa.array([], pa.int64())})
    return _sums(pa.concat_tables(parts))


def _dict(t) -> dict:
    return {d: (r, n, z) for d, r, n, z in zip(*(t.column(c).to_pylist() for c in ("d", "rows", "numbers", "zeros")))}


def numbers_in(files) -> int:
    """Usable numbers over all `files`."""
    n = 0
    for f in files:
        with pq.ParquetFile(f) as pf:
            for b in pf.iter_batches(batch_size=_BATCH, columns=["value"]):
                n += pc.sum(pc.is_finite(pc.cast(b.column(0), pa.float64(), safe=False))).as_py() or 0
    return n


def refuse_if_unusable(name, new_files, old_rows=0) -> int:
    """The rows of `new_files`. Raises FileRefused for no rows where the old file had some, for a missing value column,
    and for rows without one number."""
    rows = 0
    for f in new_files:
        with pq.ParquetFile(f) as pf:
            rows += pf.metadata.num_rows
            if "value" not in pf.schema_arrow.names:
                raise FileRefused(name, "the new file has no value column")
    if not rows:
        if old_rows:
            raise FileRefused(name, f"the new file has no rows, the old one has {old_rows:,}")
        return 0
    if not numbers_in(new_files):
        raise FileRefused(name, f"the new file has {rows:,} rows and not one number")
    return rows


# ------------------------------------------------------------------------------------------- the report, no refusal
_done = {"files": 0, "with_loss": 0, "not_measured": 0, "seconds": 0.0, "max_s": REPORT_MAX_S}


def begin(max_s=REPORT_MAX_S) -> None:
    """A new pass: the totals start again. `max_s`: the time that the report may use in it."""
    _done.update(files=0, with_loss=0, not_measured=0, seconds=0.0, max_s=max_s)


def compare(old_files, new_files) -> dict:
    """What the new files take away, summed over the dates that the old files have."""
    old, new = _dict(_by_date(old_files)), _dict(_by_date(new_files))
    out = {"old_rows": sum(v[0] for v in old.values()), "new_rows": sum(v[0] for v in new.values()),
           "old_numbers": sum(v[1] for v in old.values()), "new_numbers": sum(v[1] for v in new.values()),
           "lost_rows": 0, "lost_numbers": 0, "more_zeros": 0, "worst_date": None, "worst": 0}
    for d, (r, n, z) in old.items():
        r2, n2, z2 = new.get(d, (0, 0, 0))
        out["lost_rows"] += max(0, r - r2)
        out["lost_numbers"] += max(0, n - n2)
        out["more_zeros"] += max(0, min(z2 - z, n - z))              # not more than there were other numbers
        if n - n2 > out["worst"]:
            out["worst"], out["worst_date"] = n - n2, str(d)
    out["empty_new_dates"] = sum(1 for d, (r, n, _z) in new.items() if d not in old and r and not n)
    return out


def report(name, old_files, new_files) -> "dict | None":
    """Measure and print. NEVER stops a write: a report that fails is counted as not measured, and said."""
    if not old_files:
        return None
    if spent():
        skipped()
        return None
    t = time.monotonic()
    try:
        c = compare(old_files, new_files)
    except Exception as e:                                                # noqa: BLE001 - only a report
        _done["not_measured"] += 1
        print(f"{REPORT_WORD} {name} NOT MEASURED ({type(e).__name__})", flush=True)
        return None
    finally:
        _done["seconds"] += time.monotonic() - t
    _done["files"] += 1
    if c["lost_rows"] or c["lost_numbers"] or c["more_zeros"] or c["empty_new_dates"]:
        _done["with_loss"] += 1
        print(f"{REPORT_WORD} {name} " + " ".join(f"{k}={v}" for k, v in c.items()), flush=True)
    return c


def spent() -> bool:
    """True when the time for the report is used up: the caller need not fetch an old file for it."""
    return _done["seconds"] >= _done["max_s"]


def skipped() -> None:
    """A file that the report did not look at."""
    _done["not_measured"] += 1


def took(seconds) -> None:
    """Time that the caller used to fetch an old file for the report."""
    _done["seconds"] += seconds


def totals(source) -> None:
    print(f"{REPORT_WORD} {source} TOTAL files={_done['files']} with_loss={_done['with_loss']} "
          f"not_measured={_done['not_measured']} seconds={_done['seconds']:.0f}", flush=True)
