"""A loader that asks for a whole file and gets less than 1 % of the rows that we hold: an error, no stamp (2026-12-24)."""
import datetime as dt
import pathlib
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from updater import merge
from updater.errors import DefinitiveError

KEYS = ("series_key", "obs_date")
FETCHERS = pathlib.Path(__file__).resolve().parents[1] / "updater" / "strategies" / "fetchers"
# Loaders of ONE whole file for each stored file. The _ names serve many sources (_imf_direct 47, _unctad 96, _faostat 19, _iep 3).
WHOLE = set("barro_lee edgar_jrc ei_statreview gcb ggdc gpi gppd harvard_atlas imf_commodity maddison nasa_giss oxcgrt pwt swiid "
            "transparency_ti ucdp un_wpp wgi whr yale_epi _iep _faostat _unctad _imf_direct".split())


def _t(n, value=1.0):
    return pa.table({"series_key": [f"K{i}" for i in range(n)], "obs_date": pa.array([dt.date(2024, 1, 1)] * n), "value": [value] * n})


@pytest.mark.parametrize("held,came,whole,refused", [
    (2000, 19, True, True), (2000, 20, True, False), (2000, 19, False, False), (999, 1, True, False), (0, 1, True, False)])
def test_the_limit(tmp_path, monkeypatch, held, came, whole, refused):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    p = tmp_path / "x.parquet"
    if held:
        pq.write_table(_t(held), p)
    if refused:
        with pytest.raises(DefinitiveError, match="ANSWER REFUSED: x.parquet: the publisher's whole file has 19 rows, we hold 2,000"):
            merge.merge_and_write(str(p), _t(came, 2.0), dedup_keys=KEYS, whole=whole)
        assert pq.read_table(p).equals(_t(held))
    else:
        assert merge.merge_and_write(str(p), _t(came, 2.0), dedup_keys=KEYS, whole=whole)[0] == max(held, came)


def test_the_loaders_that_say_whole():
    """A new name here needs a look: does it really ask for the whole file each time? A date tail or a list of parts does not."""
    assert {f.stem for f in FETCHERS.glob("*.py") if re.search(r"whole=(True|came)", f.read_text(encoding="utf-8"))} == WHOLE
