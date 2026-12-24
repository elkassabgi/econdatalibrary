"""The 13F fetcher must not drop a row that differs from every other row of SEC's file.

THE FAULT (found 2026-12-24). OTHERMANAGER2 was merged on (ACCESSION_NUMBER, SEQUENCENUMBER). The filer
chooses SEQUENCENUMBER, and some filers give one number to several managers, so the merge kept one manager
per number. In the 7 periods 2013q3 to 2015q1 the R2 files hold 18,574 rows and the older full files 18,709:
135 real rows were lost, without an error.

Every test drives the real _fetch_key on a zip in SEC's layout and reads the parquet that it wrote.
"""
import io
import zipfile

import pytest

from updater import blob, config
from updater.strategies.fetchers import sec_edgar_13f as S
from updater.strategies.fetchers._common import Tally

CFG = S.PRODUCTS["edgar_13f"]
KEY = "2013q3"
OM2 = ["ACCESSION_NUMBER", "SEQUENCENUMBER", "CIK", "FORM13FFILENUMBER", "CRDNUMBER", "SECFILENUMBER", "NAME"]
INFO = ["ACCESSION_NUMBER", "INFOTABLE_SK", "NAMEOFISSUER", "VALUE"]
A, B = "0000072971-13-000507", "0001018674-13-000004"
# CRDNUMBER and SECFILENUMBER are empty in every row, as in the stored 2013 examples.
MANAGERS = [
    [A, "5", "", "", "", "", "Manager five, first"],
    [A, "5", "", "", "", "", "Manager five, second"],
    [A, "6", "0001327354", "028-11406", "", "", "Manager six"],
    [B, "5", "", "", "", "", "Manager five, first"],
]


def _tsv(columns, rows):
    return "\n".join("\t".join(r) for r in [columns] + rows) + "\n"


@pytest.fixture
def fetch(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path / "data" / "clean_full"))

    def run(table, columns, rows):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr(f"{table}.tsv", _tsv(columns, rows))
        monkeypatch.setattr(S, "_http_get", lambda *a, **k: buf.getvalue())
        S._fetch_key(CFG, KEY, None, Tally(), url="https://www.sec.gov/unused.zip")
        return stored(table, columns)

    def stored(table, columns):
        t = blob.read_table(S._out_path(CFG, table, KEY)).to_pylist()
        return sorted(tuple("" if r[c] is None else str(r[c]) for c in columns) for r in t)

    return run


def _want(rows):
    return sorted(tuple(r) for r in rows)


def test_managers_that_share_a_sequence_number_are_all_kept(fetch):
    assert fetch("OTHERMANAGER2", OM2, MANAGERS) == _want(MANAGERS)


def test_a_byte_identical_repeat_is_still_removed_and_a_second_fetch_adds_nothing(fetch):
    assert fetch("OTHERMANAGER2", OM2, MANAGERS + [MANAGERS[1]]) == _want(MANAGERS)
    assert fetch("OTHERMANAGER2", OM2, MANAGERS) == _want(MANAGERS)


def test_a_new_fetch_puts_the_lost_row_back_into_a_stored_period(fetch):
    assert len(fetch("OTHERMANAGER2", OM2, MANAGERS[1:])) == 3
    assert fetch("OTHERMANAGER2", OM2, MANAGERS) == _want(MANAGERS)


def test_a_column_that_is_empty_only_in_the_new_file_still_tells_stored_rows_apart(fetch):
    """CRDNUMBER is all empty in the new file (Arrow type null) but holds the only difference in the stored one."""
    stored = [[A, "5", "", "", "111", "", "Same name"], [A, "5", "", "", "222", "", "Same name"]]
    new = [[A, "7", "", "", "", "", "Manager seven"]]
    fetch("OTHERMANAGER2", OM2, stored)
    assert fetch("OTHERMANAGER2", OM2, new) == _want(stored + new)


def test_the_stored_file_has_no_column_from_its_folder_name(fetch):
    fetch("OTHERMANAGER2", OM2, MANAGERS)
    assert "period" not in blob.read_table(S._out_path(CFG, "OTHERMANAGER2", KEY)).column_names


def test_a_surrogate_key_that_repeats_does_not_drop_a_row(fetch, capsys):
    """INFOTABLE_SK looks unique; nothing promises it. The configured key must be checked, not trusted."""
    rows = [[A, "1", "ISSUER ONE", "10"], [A, "1", "ISSUER TWO", "20"], [A, "2", "ISSUER THREE", "30"]]
    assert fetch("INFOTABLE", INFO, rows) == _want(rows)
    assert "NOT unique in SEC's file" in capsys.readouterr().out


def test_a_stored_file_that_repeats_the_key_keeps_its_rows(fetch, capsys):
    stored = [[A, "1", "ISSUER ONE", "10"], [A, "1", "ISSUER TWO", "20"]]
    new = [[A, "1", "ISSUER ONE", "10"], [A, "2", "ISSUER THREE", "30"]]
    fetch("INFOTABLE", INFO, stored)
    capsys.readouterr()
    assert fetch("INFOTABLE", INFO, new) == _want(stored + new[1:])
    assert "NOT unique in the stored file" in capsys.readouterr().out


def test_with_a_unique_key_a_revised_row_replaces_the_old_one(fetch, capsys):
    """The control: the full row as the key everywhere would keep both versions."""
    fetch("INFOTABLE", INFO, [[A, "1", "ISSUER ONE", "10"], [A, "2", "ISSUER TWO", "20"]])
    new = [[A, "1", "ISSUER ONE", "11"], [A, "2", "ISSUER TWO", "20"]]
    assert fetch("INFOTABLE", INFO, new) == _want(new)
    assert "NOT unique" not in capsys.readouterr().out


def test_a_repeat_of_a_whole_row_alone_does_not_switch_the_key(fetch, capsys):
    rows = [[A, "1", "ISSUER ONE", "10"], [A, "2", "ISSUER TWO", "20"]]
    assert fetch("INFOTABLE", INFO, rows + rows[:1]) == _want(rows)
    assert "NOT unique" not in capsys.readouterr().out
