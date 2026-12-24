"""stats_nz takes the addresses from the publisher's download page, opens zip files, and names a dataset without a file.

Until 2026-12-24 retail trade stood still at the December 2024 quarter (its file became a zip) and every pass was green.
"""
import datetime as dt
import html
import io
import json
import zipfile

import pytest

from updater import blob, config
from updater.errors import TransientError
from updater.strategies.fetchers import stats_nz as nz

UP = "/assets/Uploads/"
GDP, RET = "gross-domestic-product", "retail-trade-survey"


def _path(name, q="September-2026", ext="csv", tail=""):
    folder = {GDP: "Gross-domestic-product", RET: "Retail-trade-survey"}[name]
    return f"{UP}{folder}/{folder}-{q}-quarter/Download-data/{name}-{q.lower()}-quarter{tail}.{ext}"


def _page(*paths):
    """As the real page: JSON with escaped slashes, inside an HTML attribute."""
    docs = json.dumps([{"ID": i, "DocumentLink": p, "DocumentSize": "1 MB"} for i, p in enumerate(paths)])
    return '<div data-value="' + html.escape(docs.replace("/", "\\/")) + '"></div>'


def _csv(ids, last="2026.09", value=5.0):
    rows = [f"{i},{p},{value},,F,Dollars,6,S,G,T" for i in ids for p in ("2024.12", last)]
    return ("Series_reference,Period,Data_value,Suppressed,STATUS,UNITS,Magnitude,Subject,Group,Series_title_1\n"
            + "\n".join(rows) + "\n").encode()


def _zip(**files):
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        for n, data in files.items():
            z.writestr(n + ".csv", data)
    return b.getvalue()


IDS = [f"SNEQ.S{i:03d}" for i in range(40)]
RIDS = [f"RTTQ.S{i:03d}" for i in range(40)]


class R:
    def __init__(self, status, content=b""):
        self.status_code, self.content, self.text = status, content, content.decode("latin-1")


@pytest.fixture
def site(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path / s))
    state = {"page": (200, ""), "files": {}, "asked": []}

    class S:
        def get(self, url, **_k):
            state["asked"].append(url)
            return R(state["page"][0], state["page"][1].encode())
    monkeypatch.setattr(nz.requests, "Session", S)
    monkeypatch.setattr(nz, "http_vintage", lambda url, session=None: f"v{len(state['files'].get(url, b''))}")
    monkeypatch.setattr(nz.ig, "try_download", lambda url, **_k: state["files"].get(url))

    class D(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 24, 9, tzinfo=tz)
    monkeypatch.setattr(nz.dt, "datetime", D)

    def use(files, page=None):
        state["files"] = {nz.HOST + p: d for p, d in files.items()}
        state["page"] = (200, _page(*files)) if page is None else page
        return state
    return use


def _store(tmp_path, prefix):
    t = blob.read_table(str(tmp_path / "stats_nz" / f"{prefix}.parquet"))
    return {(k, str(d)): v for k, d, v in zip(*(t.column(c).to_pylist() for c in ("series_key", "obs_date", "value")))}


def _both(**kw):
    return {_path(GDP): _csv(IDS, **kw), _path(RET, ext="zip"): _zip(**{f"{RET}-september-2026-quarter": _csv(RIDS, **kw)})}


def test_a_csv_and_a_zip_come_in_with_the_same_ids_as_before(site, tmp_path):
    site(_both())
    r = nz.update(None, None)
    assert r.status == "ok" and str(r.last_obs_date) == "2026-09-01"
    assert _store(tmp_path, "retail")[("retail:RTTQ.S000", "2026-09-01")] == 5.0
    assert len(_store(tmp_path, "gdp_quarterly")) == 80
    assert r.series_cursors["retail:RTTQ.S000"] == "2026-09-01"
    assert nz.update(None, None).status == "no_change"


def test_the_newest_quarter_wins_and_the_file_beside_it_is_not_taken(site):
    site({_path(GDP, "December-2025"): b"", _path(GDP, "March-2026"): b"", _path(GDP, "June-2026", tail="-visualisation"): b"",
          _path(RET, "December-2025", "zip"): b"", _path(RET, "December-2025", "csv"): b""})
    found, missing, behind = nz._discover(nz.requests.Session())
    assert not missing
    assert behind == ["gdp_quarterly: the page shows 2026-06-01, but the file with the known name is of 2026-03-01",
                      "retail: the newest file on the page is of 2025-12-01, 388 days old; has it another name now?"]
    assert found == [(nz.HOST + _path(GDP, "March-2026"), "gdp_quarterly", dt.date(2026, 3, 1)),
                     (nz.HOST + _path(RET, "December-2025", "csv"), "retail", dt.date(2025, 12, 1))]


@pytest.mark.parametrize("gone, prefix, other", [(RET, "retail", "gdp_quarterly"), (GDP, "gdp_quarterly", "retail")])
def test_a_held_dataset_without_a_file_is_an_error_with_its_name_and_the_other_goes_on(site, tmp_path, gone, prefix, other):
    site(_both())
    nz.update(None, None)
    before = _store(tmp_path, prefix)
    site({p: d for p, d in _both().items() if gone not in p})
    r = nz.update(None, None)
    assert r.status == "partial" and prefix in r.error and "download page" in r.error and other not in r.error
    assert _store(tmp_path, prefix) == before
    assert nz.current_vintage(None) is None, "a pass with a lost dataset must not be sealed"
    site({p: d for p, d in _both(value=16.0).items() if gone not in p})
    r = nz.update(None, None)
    assert r.status == "partial" and 16.0 in _store(tmp_path, other).values()
    assert any(k.startswith(other) for k in r.series_cursors), "the CSVs of the other dataset are made"


@pytest.mark.parametrize("body, why", [
    (_zip(**{f"{RET}-a": _csv(RIDS), f"{RET}-b": _csv(RIDS)}), "holds 2 tables"),
    (_zip(readme=b"x" * 700), "holds 0 tables"),
    (b"PK\x03\x04 broken" + b"x" * 600, "cannot be read"),
    (_csv(RIDS, last="2026.06"), "ends at 2026-06-01"),
    (_csv([i + "X" for i in RIDS]), "40 of 40 stored series"),
    (_csv(RIDS[:37]), "3 of 40 stored series"),
    (b"<html>" * 200, "0 rows"),
], ids=["two tables", "no table", "broken", "old quarter", "new names", "a part lost", "a page"])
def test_a_file_that_is_not_what_it_says_is_not_merged(site, tmp_path, body, why):
    site(_both())
    nz.update(None, None)
    before = _store(tmp_path, "retail")
    bad = _both()
    bad[_path(RET, ext="zip")] = body
    site(bad)
    r = nz.update(None, None)
    assert r.status == "partial" and why in r.error and "retail" in r.error
    assert _store(tmp_path, "retail") == before
    assert nz.update(None, None).status == "partial", "the bad file is not sealed"


def test_two_series_of_forty_may_end(site, tmp_path):
    site(_both())
    nz.update(None, None)
    files = _both(value=7.25)
    files[_path(RET, ext="zip")] = _zip(**{f"{RET}-september-2026-quarter": _csv(RIDS[:38], value=7.25)})
    site(files)
    r = nz.update(None, None)
    assert r.status in ("ok", "no_change")
    assert "2 stored series not in the new file (retail:RTTQ.S038, retail:RTTQ.S039)" in r.error
    s = _store(tmp_path, "retail")
    assert s[("retail:RTTQ.S000", "2026-09-01")] == 7.25 and s[("retail:RTTQ.S039", "2026-09-01")] == 5.0


def test_an_old_file_that_the_page_keeps_is_named(site):
    """The new file has another name: the page still shows the old one, which is equal to the last pass."""
    files = {_path(GDP): _csv(IDS), _path(RET, "March-2026"): _csv(RIDS, last="2026.03")}
    site(files)
    r = nz.update(None, None)
    assert r.status == "partial" and "retail: the newest file on the page is of 2026-03-01, 298 days old" in r.error
    assert "gdp_quarterly" not in r.error and r.series_cursors
    assert nz.update(None, None).status == "partial", "also when nothing changed"
    assert nz.current_vintage(None) is None


def test_a_new_file_with_another_name_beside_the_old_one_is_named(site):
    """The page shows September 2026 for retail, under a name that we do not know."""
    files = {_path(GDP): _csv(IDS), _path(RET, "June-2026"): _csv(RIDS, last="2026.06"),
             _path(RET).replace("retail-trade-survey-sep", "retail-sales-sep"): b"x"}
    site(files)
    r = nz.update(None, None)
    assert r.status == "partial" and "retail: the page shows 2026-09-01, but the file with the known name is of 2026-06-01" in r.error
    assert nz.current_vintage(None) is None


@pytest.mark.parametrize("today, says", [(dt.date(2027, 3, 25), 0), (dt.date(2027, 5, 1), 2)])
def test_the_file_before_a_late_release_is_not_old(site, monkeypatch, today, says):
    site(_both())

    class D(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(today.year, today.month, today.day, 9, tzinfo=tz)
    monkeypatch.setattr(nz.dt, "datetime", D)
    assert len(nz._discover(nz.requests.Session())[2]) == says


@pytest.mark.parametrize("status", [403, 503])
def test_no_page_is_no_answer(site, status):
    site(_both(), page=(status, "sorry"))
    with pytest.raises(TransientError):
        nz.update(None, None)
    assert nz.current_vintage(None) is None


def test_a_page_without_links_names_both(site, tmp_path):
    site(_both())
    nz.update(None, None)
    site(_both(), page=(200, "<html>a new design</html>"))
    r = nz.update(None, None)
    assert r.status == "partial" and "gdp_quarterly" in r.error and "retail" in r.error


def test_the_vintage_moves_with_a_new_file(site):
    site(_both())
    a = nz.current_vintage(None)
    files = _both()
    files[_path(GDP)] += b"x"
    site(files)
    assert a and nz.current_vintage(None) not in (None, a)
