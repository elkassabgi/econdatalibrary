"""etr reads the national rows of the 2025 edition (years 2019-2024) under OUR published names.

Hermetic: requests is faked (an unplanned URL fails), the workbook is built here, the store is a temp directory.
The publisher's names are written out as literals, never taken from the module's own maps."""
from __future__ import annotations

import datetime as dt
import io
import os
import sys

import pytest

openpyxl = pytest.importorskip("openpyxl")
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater.errors import DefinitiveError  # noqa: E402
from updater.strategies.fetchers import _iep, etr  # noqa: E402

NEW = "https://www.economicsandpeace.org/wp-content/uploads/2026/07/ETR-2025-Public-Release-Data.xlsx"
OLD = "https://www.economicsandpeace.org/wp-content/uploads/2025/08/ETR-2024-Public-Release-Data.xlsx"
NEXT = "https://www.economicsandpeace.org/wp-content/uploads/2027/07/ETR-2026-Public-Release-Data.xlsx"
# (IEP's name in the 2025 file, the name in our ids) - read from both files on 2026-12-23
RENAMED = [("Bosnia & Herzegovina", "Bosnia and Herzegovina"), ("Côte d’Ivoire", "Côte d'Ivoire"),
           ("Congo - Kinshasa", "Democratic Republic of the Congo"), ("Congo - Brazzaville", "Republic of the Congo"),
           ("Myanmar (Burma)", "Myanmar"), ("Palestinian Territories", "Palestine"),
           ("Trinidad & Tobago", "Trinidad and Tobago"), ("Turkey", "Türkiye")]
PUB_OF = {ours: pub for pub, ours in RENAMED}
IND_PUB = {"Overall_Score": "ETR Score", "Food_Insecurity": "Food Security",
           "Impact_of_Natural_Events": "Impact of Natural Events",
           "Demographic_Pressure": "Demographic Presssure", "Water_Risk": "Water Risk"}


def _rows(years=(2023, 2024), drop=None):
    out = []
    for j, c in enumerate(sorted(etr.COUNTRIES)):
        if c == drop:
            continue
        geo, pub = f"G{j:03d}", PUB_OF.get(c, c)
        for i, (_, ind) in enumerate(sorted(IND_PUB.items())):
            for y in years:
                out.append((geo, geo, pub, None, ind, y, 1.0 + (i * 172 + j + y) % 400 / 100))
                out.append((geo, f"{geo}.1_1", pub, "A province", ind, y, 77.0))
    return out


def _book(rows, header=("geocode", "sub_geocode", "country", "geoname", "indicator", "year", "value"), sheet="ETR"):
    wb = openpyxl.Workbook()
    wb.active.title = "Content"
    ws = wb.create_sheet(sheet)
    ws.append(list(header))
    for r in rows:
        ws.append(list(r))
    b = io.BytesIO()
    wb.save(b)
    return b.getvalue()


class Resp:
    def __init__(self, status=200, content=b"", js=None, headers=None):
        self.status_code, self.content, self._js, self.headers = status, content, js, headers or {}

    def json(self):
        if self._js is None:
            raise ValueError("not JSON")
        return self._js


@pytest.fixture
def net(monkeypatch, tmp_path):
    plan, calls = {}, []

    def go(url, **kw):
        calls.append(url)
        if url not in plan:
            raise AssertionError(f"unplanned request: {url}")
        return plan[url]
    monkeypatch.setattr(_iep.requests, "get", go)
    monkeypatch.setattr(_iep.requests, "head", go)
    monkeypatch.setattr(_iep.config, "source_dir", lambda s: str(tmp_path / s))
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    plan[_iep.MEDIA_LIST] = Resp(js=[{"date": "2025-08-26", "source_url": OLD}, {"date": "2026-07-23", "source_url": NEW}])
    return plan, calls, tmp_path / "etr" / "etr.parquet"


def _seed(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                             "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                             "value": pa.array([r[2] for r in rows], pa.float64())}), path)


def _store(path):
    t = pq.read_table(path).to_pydict()
    return dict(zip(zip(t["series_key"], t["obs_date"]), t["value"]))


def test_national_rows_only_under_our_ids_with_the_year_of_the_file():
    k, d, v = etr.parse(_book(_rows()))
    assert set(k) == {f"ETR:{i}:{c}" for i in IND_PUB for c in etr.COUNTRIES}
    assert len(k) == 5 * 172 * 2 and 77.0 not in v, "a province's value must never become a country's"
    assert set(d) == {dt.date(2023, 12, 31), dt.date(2024, 12, 31)}


@pytest.mark.parametrize("pub,ours", RENAMED)
def test_a_renamed_country_keeps_our_id(pub, ours):
    k, _, _ = etr.parse(_book(_rows(years=(2024,))))
    assert f"ETR:Overall_Score:{ours}" in k and f"ETR:Overall_Score:{pub}" not in k


@pytest.mark.parametrize("ours,pub", sorted(IND_PUB.items()))
def test_each_indicator_goes_to_its_own_series(ours, pub):
    rows = [r[:6] + ((9.5,) if r[4] == pub and r[2] == "Turkey" and r[0] == r[1] else (r[6],))
            for r in _rows(years=(2024,))]
    k, _, v = etr.parse(_book(rows))
    assert [x for x, y in zip(k, v) if y == 9.5] == [f"ETR:{ours}:Türkiye"]


@pytest.mark.parametrize("rows,why", [
    (lambda: _rows(years=(2024,), drop="Niger"), "countries not in the file.*Niger"),
    (lambda: _rows(years=(2024,)) + [("ZZZ", "ZZZ", "Atlantis", None, "Water Risk", 2024, 2.0)],
     "countries not known.*Atlantis"),
    (lambda: [r for r in _rows(years=(2024,)) if r[4] != "Water Risk"], "indicators not in the file.*Water_Risk"),
    (lambda: _rows(years=(2024,)) + _rows(years=(2024,))[:1], "twice"),
], ids=["country-gone", "country-new", "indicator-gone", "repeated"])
def test_unknown_names_refuse_the_edition(rows, why):
    with pytest.raises(ValueError, match=why):
        etr.parse(_book(rows()))


def test_a_file_without_the_sheet_or_its_columns_refuses():
    with pytest.raises(ValueError, match="no 'ETR' sheet"):
        etr.parse(_book(_rows(years=(2024,)), sheet="Data"))
    with pytest.raises(ValueError, match="no header row"):
        etr.parse(_book(_rows(years=(2024,)), header=("a", "b", "c", "d", "e", "f", "g")))


def test_the_pass_replaces_2024_adds_the_years_and_keeps_the_countries_that_ended(net):
    plan, calls, path = net
    y24 = dt.date(2024, 12, 31)
    _seed(path, [("ETR:Overall_Score:Türkiye", y24, 99.0), ("ETR:Overall_Score:Tuvalu", y24, 2.5)])
    plan[NEW] = Resp(content=_book(_rows(years=(2019, 2024))))
    res = etr.update(None, None)
    s = _store(path)
    assert res.status == "ok" and res.last_obs_date == "2024-12-31"
    assert s[("ETR:Overall_Score:Türkiye", y24)] != 99.0
    assert ("ETR:Overall_Score:Türkiye", dt.date(2019, 12, 31)) in s
    assert s[("ETR:Overall_Score:Tuvalu", y24)] == 2.5, "not in the new edition: its one value stays"
    assert OLD not in calls


def test_a_refused_edition_changes_nothing(net):
    plan, calls, path = net
    row = ("ETR:Overall_Score:Niger", dt.date(2024, 12, 31), 5.0)
    _seed(path, [row])
    plan[NEW] = Resp(content=_book(_rows(years=(2024,), drop="Niger")))
    with pytest.raises(DefinitiveError, match="countries not in the file"):
        etr.update(None, None)
    assert _store(path) == {(row[0], row[1]): row[2]} and OLD not in calls


def test_an_unread_list_fetches_no_file_and_changes_nothing(net):
    plan, calls, path = net
    row = ("ETR:Overall_Score:Niger", dt.date(2024, 12, 31), 3.7)
    _seed(path, [row])
    plan[_iep.MEDIA_LIST] = Resp(status=403)
    assert etr.current_vintage(None) is None
    assert etr.update(None, None).status == "partial"
    assert set(calls) == {_iep.MEDIA_LIST} and _store(path) == {(row[0], row[1]): row[2]}


def test_the_users_note_names_exactly_the_countries_that_the_edition_lacks():
    import re
    with open(os.path.join(ROOT, "api", "worker", "src", "seriesHeader.ts"), encoding="utf-8") as f:
        block = re.search(r"ETR_2024_EDITION_ONLY[^=]*= new Set\(\[(.*?)\]\)", f.read(), re.S).group(1)
    ended = re.findall(r'"([^"]+)"', block)
    assert len(ended) == len(set(ended)) == 35                  # 207 published countries - 172 in the edition
    assert not set(ended) & etr.COUNTRIES


def test_the_newest_edition_is_found_in_the_upload_list(net):
    plan, _, _ = net
    assert _iep.newest_release(etr.EDITION, etr.PINNED) == NEW
    plan[_iep.MEDIA_LIST] = Resp(js=[{"date": "2027-07-20", "source_url": NEXT}, {"date": "2026-07-23", "source_url": NEW}])
    assert _iep.newest_release(etr.EDITION, etr.PINNED) == NEXT
