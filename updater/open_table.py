"""One store file, opened once, for many series of it (updater/derive.py).

WHY. The derive reads each series with a filter over its whole file. For a file with one table of a publisher that is a scan of
up to 11 million rows for one CSV: about 9 CSVs in a second (bea CAGDP2, 2026-12-24). A new edition can change 1.3 million of
these series, so the public CSVs would stay old for weeks. Here the file is read once and each series takes its own rows.

THE SAME BYTES. Only the read is replaced: the rows of a series come in the order of the file, with all its columns, as the
filter gives them. Everything after it is the normal way (econdl._resolve.read_native and core.derive_csv).

A file is opened when AFTER series of it were asked for, so a pass with few changes reads no whole file. The last KEEP files stay
open: the ids come sorted, so the threads work on one file or on two. One object lives for one call of the derive, which runs
after the merge, under the writer's lock: a file does not change while it is open. When size or time of the file say otherwise,
it is read again."""
from __future__ import annotations

import collections
import os
import threading

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

SOURCES = frozenset({"bea"})             # one id = the rows with one key in ONE file; many ids in one file
AFTER = 50
KEEP = 2


class _File:
    def __init__(self, path: str, key_col: str):
        self.table = pq.read_table(path)
        runs = pc.run_end_encode(self.table.column(key_col).combine_chunks())
        self.at, start = {}, 0
        for k, end in zip(runs.values.to_pylist(), runs.run_ends.to_pylist()):
            self.at.setdefault(k, []).append((start, end - start))
            start = end

    def rows(self, key: str) -> pa.Table:
        parts = [self.table.slice(a, n) for a, n in self.at.get(key, ())]
        return pa.concat_tables(parts) if parts else self.table.slice(0, 0)


class OpenTables:
    def __init__(self):
        self._lock = threading.Lock()
        self._asked, self._open = collections.Counter(), collections.OrderedDict()

    def rows(self, res) -> "pa.Table | None":
        """The rows of res (an econdl Resolution); None: read them in the normal way."""
        path = res.parquet_path
        if res.source not in SOURCES or not isinstance(path, str) or not path.endswith(".parquet"):
            return None
        with self._lock:                                     # a second thread waits for the file instead of reading it too
            self._asked[path] += 1
            if self._asked[path] <= AFTER:
                return None
            st = os.stat(path)
            stamp = (st.st_size, st.st_mtime_ns)
            got = self._open.get(path)
            if got is None or got[0] != stamp:
                self._open.pop(path, None)
                while len(self._open) >= KEEP:
                    self._open.popitem(last=False)
                got = self._open[path] = (stamp, _File(path, res.key_col))
            self._open.move_to_end(path)
        return got[1].rows(res.series_id.split(":", 1)[1])
