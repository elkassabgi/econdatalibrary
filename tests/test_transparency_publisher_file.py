"""transparency_ti reads the publisher's own table at the Humanitarian Data Exchange beside the copy at Our World in Data.

On 2026-12-24 the copy ended in 2024 while CPI 2025 was out since 10 February. The fetcher read the copy only, so
every pass was green and nothing could arrive.
"""
import json

import pytest

from updater import blob, config
from updater.errors import DefinitiveError
from updater.strategies.fetchers import transparency_ti as ti

FILE = "https://data.humdata.org/dataset/x/resource/y/download/global_cpi_all.csv"


def _codes(n):
    return [a + b + "Q" for a in "ABCDEFGHIJ" for b in "ABCDEFGHIJKLMNOPQRSTUVWXYZ"][:n]


def _table(years=(2025, 2024), n=180, extra=(), score=None, header="country,iso3,region,year,score,rank"):
    rows = [f"{c.title()},{c},AP,{y},{score or 50 + y % 10},7" for c in _codes(n) for y in years] + list(extra)
    return "\n".join([header, *rows, ""]).encode()


def _record(licence="cc-by", at="2026-05-21T18:55:40", name="global_cpi_all.csv", url=FILE):
    return json.dumps({"success": True, "result": {"license_id": licence, "resources": [
        {"name": "global_cpi_2025.csv", "url": "https://data.humdata.org/other", "last_modified": at}, {"name": name, "url": url, "last_modified": at}]}}).encode()


def _owid(rows):
    body = "Entity,Code,Year,Corruption Perceptions Index,World region\n"
    return (body + "".join(f"{e},{c},{y},{v},X\n" for e, c, y, v in rows)).encode()


COPY = _owid([("Kosovo", "OWID_KOS", 2024, 44), ("Puerto Rico", "PRI", 2014, 63), ("Aaq", "AAQ", 2024, 11),
              ("Someland far away from here", "SOM", 2013, 8), ("Someland far away from here", "SOM", 2014, 8)] * 2)


class R:
    def __init__(self, status, content=b""):
        self.status_code, self.content = status, content

    def json(self):
        return json.loads(self.content)


@pytest.fixture
def net(monkeypatch, tmp_path):
    """use(table, record, copy): bytes = the answer, a number = its HTTP status, an exception = raised."""
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path / s))
    seen = []

    def use(table=_table(), record=_record(), copy=COPY):
        answers = {ti.URL: copy, ti.HDX: record, FILE: table}

        def get(url, **_k):
            seen.append(url)
            got = answers[url]
            if isinstance(got, Exception):
                raise got
            return R(got) if isinstance(got, int) else R(200, got)
        monkeypatch.setattr(ti.requests, "get", get)
        monkeypatch.setattr(ti.requests, "head", None)
        return seen
    return use


def _store(tmp_path):
    t = blob.read_table(str(tmp_path / "transparency_ti" / "transparency_ti.parquet"))
    return {(k.rsplit(":", 1)[1], d.year): v for k, d, v in zip(*(t.column(c).to_pylist() for c in ("series_key", "obs_date", "value")))}


def test_the_new_year_comes_from_the_publisher_and_the_old_ids_stay(net, tmp_path):
    seen = net(_table(extra=["Kosovo,KSV,ECA,2025,43,76", "Kosovo,KSV,ECA,2024,44,73", "Nowhere,NOW,AP,2025,,", "Nowhere,NOW,AP,2024,20,9"]))
    r = ti.update(None, None)
    s = _store(tmp_path)
    assert r.status == "ok" and str(r.last_obs_date) == "2025-12-31"
    assert s[("OWID_KOS", 2025)] == 43 and s[("OWID_KOS", 2024)] == 44 and not any(c == "KSV" for c, _y in s)
    assert s[("PRI", 2014)] == 63, "a value that only the copy has stays"
    assert s[("AAQ", 2024)] == 54, "the publisher wins over the copy (11)"
    assert ("NOW", 2025) not in s and s[("NOW", 2024)] == 20, "an empty cell is no value"
    assert len(s) == 180 * 2 + 2 + 1 + 1 + 2
    assert r.series_cursors["TI_CPI:cpi_score:OWID_KOS"] == "2025-12-31"
    assert not any("transparency" in u for u in seen), "the web host of the publisher is not asked"


@pytest.mark.parametrize("hdx, says", [
    ({"record": 503}, "HDX: HTTP 503"), ({"table": 403}, "HDX: HTTP 403"), ({"record": "down"}, "HDX: no answer"), ({"table": "down"}, "HDX: no answer"),
    ({"record": _record(licence="cc-by-nd")}, "its licence is now 'cc-by-nd'"), ({"record": _record(name="cpi.csv")}, "its record has another form"),
    ({"record": _record(url="https://elsewhere.example/global_cpi_all.csv")}, "its record has another form"), ({"record": b"<html>"}, "its record has another form"),
    ({"record": _record(at=None)}, "its record has another form")])
def test_without_the_publishers_table_the_copy_goes_in_and_the_run_is_not_clean(net, tmp_path, hdx, says):
    net(**{k: ti.requests.ConnectionError() if v == "down" else v for k, v in hdx.items()})
    r = ti.update(None, None)
    assert r.status == "partial" and says in str(r.error)
    assert _store(tmp_path)[("AAQ", 2024)] == 11 and not any(y == 2025 for _c, y in _store(tmp_path))
    if "record" in hdx:
        assert ti.current_vintage(None) is None, "nothing is sealed"


@pytest.mark.parametrize("body", [
    _table(n=100), _table(years=(2024, 2023)), _table(score=101), _table(score="see note"), _table(header="country,code,region,year,score,rank"),
    _table(extra=["Again,AAQ,AP,2025,9,1"]), _table(extra=["World,OWID_WRL,,2025,43,"]), _table(extra=["Old,OLD,AP,1995,43,1"]), _table(extra=["Small,abc,AP,2025,43,1"]), b"<html>sorry</html>" * 50],
    ids=["few", "year missing", "over 100", "text", "header", "twice", "no country", "old index", "small letters", "html"])
def test_another_form_is_named_and_never_data(net, tmp_path, body):
    net(body)
    r = ti.update(None, None)
    assert r.status == "partial" and "global_cpi_all.csv has another form" in str(r.error)
    assert _store(tmp_path)[("AAQ", 2024)] == 11 and not any(y == 2025 for _c, y in _store(tmp_path)), "the copy went in, nothing of the other"
    net(body, copy=b"Entity,Code\n" * 40)
    before = _store(tmp_path)
    with pytest.raises(DefinitiveError, match="global_cpi_all.csv has another form"):
        ti.update(None, None)
    assert _store(tmp_path) == before, "neither read gave a value: nothing is written"


@pytest.mark.parametrize("copy", [b"Entity,Code\n" * 40, 404, 403])
def test_a_new_year_reaches_the_csvs_when_the_copy_is_broken(net, tmp_path, copy):
    from updater.orchestrate import _should_derive_csvs
    net(_table(years=(2025,)))
    ti.update(None, None)
    net(_table(years=(2026, 2025)), copy=copy)
    r = ti.update(None, None)
    assert r.status == "partial" and "copy" in str(r.error) and _store(tmp_path)[("AAQ", 2026)] == 56
    assert _should_derive_csvs(r.status, r.changed_keys) and set(r.changed_keys) == {f"TI_CPI:cpi_score:{c}" for c in _codes(180)}


def test_a_corrected_old_score_is_a_change(net, tmp_path):
    from updater.orchestrate import _should_derive_csvs
    net()
    assert ti.update(None, None).status == "ok"
    assert ti.update(None, None).status == "no_change"
    net(_table().replace(b"Aaq,AAQ,AP,2024,54", b"Aaq,AAQ,AP,2024,53"))
    r = ti.update(None, None)
    assert r.status == "ok" and set(r.changed_keys) == {"TI_CPI:cpi_score:AAQ"} and _store(tmp_path)[("AAQ", 2024)] == 53
    assert _should_derive_csvs(r.status, r.changed_keys)


def test_the_copy_down_does_not_stop_the_publisher(net, tmp_path):
    net(copy=503)
    r = ti.update(None, None)
    assert r.status == "partial" and _store(tmp_path)[("AAQ", 2025)] == 55


def test_the_vintage_moves_with_each_of_the_two(net):
    net()
    a = ti.current_vintage(None)
    net(record=_record(at="2027-02-11T09:00:00"))
    b = ti.current_vintage(None)
    net(copy=_owid([("Aaq", "AAQ", 2025, 11)] * 9))
    c = ti.current_vintage(None)
    assert a and len({a, b, c}) == 3 and "maxyear:2024" in a
