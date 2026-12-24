"""ppi reads the 2026 edition under OUR published names, and refuses an edition whose names it does not know.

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

from updater.errors import DefinitiveError, TransientError  # noqa: E402
from updater.strategies.fetchers import _iep, ppi  # noqa: E402

NEW = "https://www.economicsandpeace.org/wp-content/uploads/2026/09/PPI-Public-Release-Data-2026.xlsx"
NEXT = "https://www.economicsandpeace.org/wp-content/uploads/2027/09/PPI-Public-Release-Data-2027.xlsx"
OLD = "https://www.economicsandpeace.org/wp-content/uploads/2025/08/PPI-Public-Release-Data-2023.xlsx"
# (IEP's name in the 2026 file, the name in our ids) - read from both files on 2026-12-23
RENAMED = [("Bosnia and Herzegovina", "Bosnia & Herzegovina"), ("Cote d' Ivoire", "Côte d’Ivoire"),
           ("Czech Republic", "Czechia"), ("Democratic Republic of the Congo", "Congo - Kinshasa"),
           ("Kyrgyz Republic", "Kyrgyzstan"), ("Myanmar", "Myanmar (Burma)"),
           ("Palestine", "Palestinian Territories"), ("Republic of the Congo", "Congo - Brazzaville"),
           ("The Gambia", "Gambia"), ("Trinidad and Tobago", "Trinidad & Tobago"), ("Turkiye", "Turkey"),
           ("United States of America", "United States")]
PUB_OF = {ours: pub for pub, ours in RENAMED}
IND_PUB = {"PPI_Overall_Score": "Positive Peace Index",
           "Freedom_to_Trade_Internationally": "Freedom to trade internationally",
           "Researchers_in_R_D": "Researchers in R&D",
           "Healthy_life_expectancy_HALE": "Healthy life expectancy (HALE)"}


def _rows(years=(2023, 2024), drop_country=None, extra=()):
    out = []
    for y in years:
        for i, ind in enumerate(sorted(ppi.INDICATORS)):
            for j, c in enumerate(sorted(ppi.COUNTRIES)):
                if c == drop_country:
                    continue
                out.append(("XXX", PUB_OF.get(c, c), "Region", y, None, IND_PUB.get(ind, ind.replace("_", " ")),
                            1.0 + (i * 163 + j + y) % 400 / 100))
    return out + list(extra)


def _book(rows, header=("geocode", "geoname", "region", "year", "pillar", "variablename", "value"), sheet="Data"):
    wb = openpyxl.Workbook()
    wb.active.title = "Overview"
    ws = wb.create_sheet(sheet)
    for _ in range(4):
        ws.append([None, "(c) The Institute for Economics and Peace Limited 2026"])
    ws.append([None, *header])
    for r in rows:
        ws.append([None, *r])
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
    """plan[url] -> Resp or an exception; the calls are recorded; the store is tmp_path."""
    plan, calls = {}, []

    def go(url, **kw):
        calls.append(url)
        if url not in plan:
            raise AssertionError(f"unplanned request: {url}")
        r = plan[url]
        if isinstance(r, Exception):
            raise r
        return r
    monkeypatch.setattr(_iep.requests, "get", go)
    monkeypatch.setattr(_iep.requests, "head", go)
    monkeypatch.setattr(_iep.config, "source_dir", lambda s: str(tmp_path / s))
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    return plan, calls, tmp_path / "ppi" / "ppi.parquet"


def _seed(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                             "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                             "value": pa.array([r[2] for r in rows], pa.float64())}), path)


def _store(path):
    t = pq.read_table(path).to_pydict()
    return dict(zip(zip(t["series_key"], t["obs_date"]), t["value"]))


def _media(*urls):
    return Resp(js=[{"date": f"2026-0{i + 1}-01T00:00:00", "source_url": u} for i, u in enumerate(urls)])


# ------------------------------------------------------------------ names

def test_every_published_series_gets_the_new_years_and_no_other_id_appears():
    k, d, v = ppi.parse(_book(_rows()))
    assert len(set(k)) == 33 * 163 and len(k) == len(d) == len(v) == 2 * 33 * 163
    assert set(k) == {f"PPI:{i}:{c}" for i in ppi.INDICATORS for c in ppi.COUNTRIES}
    assert set(d) == {dt.date(2023, 12, 31), dt.date(2024, 12, 31)}


@pytest.mark.parametrize("pub,ours", RENAMED)
def test_a_renamed_country_keeps_our_id(pub, ours):
    k, _, _ = ppi.parse(_book(_rows(years=(2024,))))
    assert f"PPI:PPI_Overall_Score:{ours}" in k
    assert f"PPI:PPI_Overall_Score:{pub}" not in k


def test_a_value_goes_to_its_own_series():
    rows = [r[:6] + ((9.5,) if r[1] == "Turkiye" and r[5] == "Positive Peace Index" else (r[6],))
            for r in _rows(years=(2024,))]
    k, _, v = ppi.parse(_book(rows))
    assert [x for x, y in zip(k, v) if y == 9.5] == ["PPI:PPI_Overall_Score:Turkey"]


def test_html_entity_in_an_indicator_name_is_read_as_the_character():
    rows = [r[:5] + (("Researchers in R&amp;D",) if r[5] == "Researchers in R&D" else (r[5],)) + r[6:]
            for r in _rows(years=(2024,))]
    k, _, _ = ppi.parse(_book(rows))
    assert "PPI:Researchers_in_R_D:Germany" in k


def test_a_new_indicator_is_left_out_and_said(capsys):
    k, _, _ = ppi.parse(_book(_rows(years=(2024,), extra=[("DEU", "Germany", "R", 2024, None, "Attitudes", 2.0)])))
    assert not [x for x in k if "Attitudes" in x]
    assert "left out" in capsys.readouterr().out


# ------------------------------------------------------------------ refusals

@pytest.mark.parametrize("rows,why", [
    (lambda: _rows(years=(2024,), drop_country="Turkey"), "countries not in the file.*Turkey"),
    (lambda: _rows(years=(2024,), extra=[("ABC", "Atlantis", "R", 2024, None, "Rule of law", 2.0)]),
     "countries we do not publish.*Atlantis"),
    (lambda: [r for r in _rows(years=(2024,)) if r[5] != "Rule of law"], "indicators not in the file.*Rule_of_law"),
    (lambda: _rows(years=(2024,)) + _rows(years=(2024,))[:1], "twice"),
], ids=["country-gone", "country-new", "indicator-gone", "repeated"])
def test_unknown_names_refuse_the_edition(rows, why):
    with pytest.raises(ValueError, match=why):
        ppi.parse(_book(rows()))


def test_a_file_without_the_data_sheet_or_its_columns_refuses():
    with pytest.raises(ValueError, match="no 'Data' sheet"):
        ppi.parse(_book(_rows(years=(2024,)), sheet="Other"))
    with pytest.raises(ValueError, match="no header row"):
        ppi.parse(_book(_rows(years=(2024,)), header=("a", "b", "c", "d", "e", "f", "g")))


# ------------------------------------------------------------------ the pass

def test_the_new_edition_replaces_the_history_and_adds_the_years(net):
    plan, calls, path = net
    key = "PPI:PPI_Overall_Score:Turkey"
    _seed(path, [(key, dt.date(2022, 12, 31), 3.29), (key, dt.date(2023, 12, 31), 99.0)])
    plan[_iep.MEDIA_LIST] = _media(OLD, NEW)
    plan[NEW] = Resp(content=_book(_rows()))
    res = ppi.update(None, None)
    s = _store(path)
    assert res.status == "ok" and res.last_obs_date == "2024-12-31"
    assert s[(key, dt.date(2022, 12, 31))] == 3.29, "a year the file does not carry is kept"
    assert s[(key, dt.date(2023, 12, 31))] != 99.0, "the new edition wins"
    assert OLD not in calls


def test_an_unreadable_new_edition_changes_nothing_and_never_falls_back_to_the_old_one(net):
    plan, calls, path = net
    row = ("PPI:PPI_Overall_Score:Turkey", dt.date(2022, 12, 31), 3.29)
    _seed(path, [row])
    plan[_iep.MEDIA_LIST] = _media(OLD, NEW)
    plan[NEW] = Resp(content=_book(_rows(years=(2024,), drop_country="Turkey")))
    with pytest.raises(DefinitiveError, match="countries not in the file"):
        ppi.update(None, None)
    assert _store(path) == {(row[0], row[1]): row[2]} and OLD not in calls


# ------------------------------------------------------------------ finding the edition

@pytest.mark.parametrize("answer,want", [
    (_media(NEW, NEXT), NEXT),
    (_media(NEXT, NEW), NEXT),
    (_media(OLD), NEW),
    (Resp(js=[{"date": "2027", "source_url": NEXT.replace("www.economicsandpeace.org", "example.org")},
              {"date": "2027", "source_url": NEXT.replace("PPI-", "GPI-")}, None, {"source_url": 5},
              {"date": "2025", "source_url": OLD}]), NEW),
    (Resp(js=[{"date": "2026-11-01", "source_url": NEW.replace(".xlsx", "-1.xlsx")},
              {"date": "2026-09-22", "source_url": NEW}]), NEW.replace(".xlsx", "-1.xlsx")),
], ids=["newer", "newer-first", "only-old", "foreign-entries", "re-upload"])
def test_newest_release(net, answer, want):
    plan, _, _ = net
    plan[_iep.MEDIA_LIST] = answer
    assert _iep.newest_release(ppi.EDITION, ppi.PINNED) == want


UNREAD = {"403-block-page": Resp(status=403), "503": Resp(status=503), "not-a-list": Resp(js={"code": "rest_error"}),
          "not-json": Resp(js=None), "down": _iep.requests.ConnectionError("down"), "empty": Resp(js=[]),
          "other-index-only": Resp(js=[{"date": "2027", "source_url": NEXT.replace("PPI-", "GPI-")}])}


@pytest.mark.parametrize("answer", UNREAD.values(), ids=UNREAD)
def test_an_unread_list_fetches_no_file_and_leaves_the_newer_edition_in_the_store(net, answer):
    plan, calls, path = net
    row = ("PPI:PPI_Overall_Score:Turkey", dt.date(2025, 12, 31), 3.0)         # a 2027 edition was taken before
    _seed(path, [row])
    plan[_iep.MEDIA_LIST] = answer
    with pytest.raises(TransientError):
        _iep.newest_release(ppi.EDITION, ppi.PINNED)
    assert ppi.current_vintage(None) is None
    res = ppi.update(None, None)
    assert res.status == "partial" and "upload list" in res.error
    assert set(calls) == {_iep.MEDIA_LIST}, "the pinned file was asked for"
    assert _store(path) == {(row[0], row[1]): row[2]}


def test_a_file_that_ends_before_the_store_is_an_older_edition_and_is_refused(net):
    plan, _, path = net
    row = ("PPI:PPI_Overall_Score:Turkey", dt.date(2025, 12, 31), 3.0)
    _seed(path, [row])
    plan[_iep.MEDIA_LIST] = _media(OLD, NEW)                    # the list lost its 2027 entry
    plan[NEW] = Resp(content=_book(_rows()))                    # ends 2024
    with pytest.raises(DefinitiveError, match="older edition"):
        ppi.update(None, None)
    assert _store(path) == {(row[0], row[1]): row[2]}


def test_the_probe_reads_the_newest_edition_not_the_pinned_one(net):
    plan, _, _ = net
    plan[_iep.MEDIA_LIST] = _media(NEW, NEXT)
    plan[NEXT] = Resp(headers={"ETag": '"next"'})
    assert ppi.current_vintage(None) == '"next"'


def test_the_registry_no_longer_claims_that_2022_is_the_newest_year():
    from updater import registry
    e = next(x for x in registry.load()["sources"] if x["source_id"] == "ppi")
    assert "upstream_verified" not in e
