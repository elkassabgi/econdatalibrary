"""Which parquet files of a store folder are DATA, and which are a loader's working files.

ONE RULE. The readers of `<root>/<source>/**/*.parquet` (econdl._resolve, core/derive_csv.py,
core/broaden_catalog.py, core/backfill_coverage.py, core/upload_r2.py and the bulk tools) take every file of the
folder. A loader that stops half way leaves a file there that holds the same series a second time, with older or
fewer rows, and the reader would then give double or contradictory rows. So each of them asks this module.
It uses the standard library only.

THE WORKING NAMES, each with the loader that writes it:
  _staging_*                        IMF direct sources, until 2026-12 (the stage is outside the store now)
  *.sliceNN.parquet                 IMF direct sources, the period slices of a pull that is too large, until 2026-12
  *.part.parquet, *.partN.parquet   cbs_nl, the parts of a table that is not complete
  *ckpt*                            worldbank_extra, `_<name>_ckpt.parquet`
  parts/ _parts/ _cache/ _tmp/      gus_dbw, treasury, statcan

NOT WORKING NAMES, on purpose: `_live/` (the live half of a frozen store), `_catalog_*.parquet` (defillama tables),
`part_NNN.parquet` (usda, the final files). So "starts with an underscore" is not the rule.
"""
from __future__ import annotations

import glob
import os
import re

WORKING_DIRS = frozenset({"parts", "_parts", "_cache", "_tmp"})
_WORKING_NAME = re.compile(r"^_staging_|\.part\d*\.parquet$|\.slice\d+\.parquet$|ckpt", re.I)


def is_working_file(path, folder=None) -> bool:
    """True when `path` is a loader's working file. With `folder`, only what is below it is judged: the folders above
    the store do not count. Without it, `path` is already relative to the store folder."""
    rel = os.path.relpath(str(path), str(folder)) if folder is not None else str(path)
    segs = rel.replace("\\", "/").split("/")
    return bool(WORKING_DIRS.intersection(segs[:-1]) or _WORKING_NAME.search(segs[-1]))


def data_files(folder) -> list:
    """Every parquet file below `folder` that is data, sorted. The `__series.parquet` sidecars are included: some
    readers use them, and each of the others leaves them out itself."""
    return sorted(f for f in glob.glob(os.path.join(glob.escape(str(folder)), "**", "*.parquet"), recursive=True)
                  if not is_working_file(f, folder))
