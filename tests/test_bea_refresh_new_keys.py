"""The refresh of the BEA files whose keys name the table (updater/strategies/fetchers/_bea_rekeyed.py), through the real bea.update()."""
import datetime as dt
import gc
import io
import json
import os
import re
import sys
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core import bea_four as B  # noqa: E402
from core import bea_regional as R  # noqa: E402
from core import cutover  # noqa: E402
from tests import test_prepare_bea_four as F  # noqa: E402
from tests.test_bea_sound_refresh import D, _rows, _write, store  # noqa: E402, F401 - store is a fixture
from tests.test_prepare_bea_four import bea, place  # noqa: E402, F401 - fixtures
from updater.orchestrate import UnitTimeout  # noqa: E402
from updater.strategies.fetchers import _bea_rekeyed as K  # noqa: E402
from updater.strategies.fetchers import bea as fetcher  # noqa: E402

Y = dt.date.today().year - 1
DAY1, DAY2 = "Wed, 02 Dec 2026 13:30:00 GMT", "Thu, 03 Dec 2026 13:30:00 GMT"
SECRET = F.SECRET


def _csv(table, lines, years=(Y - 1, Y), day="December 2, 2026"):
    """One table as BEA writes it. lines: {(line code, area): [values]}"""
    head = "GeoFIPS,GeoName,Region,TableName,LineCode,IndustryClassification,Description,Unit," + ",".join(map(str, years))
    body = [f'"{a}","Area {a}",5,{table},{c},"...","Line {c}","Dollars",' + ",".join(map(str, v))
            for (c, a), v in sorted(lines.items(), key=lambda x: (x[0][1], int(x[0][0])))]
    return "\r\n".join([head, *body, f'"{table}: A table 1."', f'"Last updated: {day}-- new statistics."', ""]).encode("latin-1")


def _zip(tables):
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        for t, text in tables.items():
            z.writestr(f"{t}__ALL_AREAS_{Y - 1}_{Y}.csv", text)
    return b.getvalue()


class Web:
    """BEA's file server. zips: {name: (change date, content)}; a name that it does not have gives a web page with 200."""

    def __init__(self):
        self.zips, self.log, self.cut, self.after_head = {}, [], None, None

    def _answer(self, how, url, allow_redirects):
        assert allow_redirects is False
        name = url.rsplit("/", 1)[1][:-4]
        self.log.append((how, name))
        day, body = self.zips.get(name, (None, b"<html>"))
        head = {"Last-Modified": day, "ETag": f'"{len(body)}"', "Content-Length": str(len(body)),
                "Content-Type": "application/x-zip-compressed"} if day else {"Last-Modified": DAY1, "Content-Type": "text/html", "Content-Length": "6"}
        if how == "HEAD" and self.after_head:
            self.zips.update(self.after_head)
        cut = self.cut

        class Answer:
            status_code, headers = 200, head

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return None

            def iter_content(self, n):
                return iter([body[:cut]])
        return Answer()

    def head(self, url, headers, timeout, allow_redirects):
        return self._answer("HEAD", url, allow_redirects)

    def get(self, url, headers, timeout, stream, allow_redirects):
        return self._answer("GET", url, allow_redirects)

    def close(self):
        pass

    def take(self, how):
        """The names asked for in this way since the last call."""
        n = [x for h, x in self.log if h == how]
        self.log = [x for x in self.log if x[0] != how]
        return n


@pytest.fixture(autouse=True)
def mark(monkeypatch, tmp_path_factory):
    """The mark of the switch, on a computer of its own."""
    m = tmp_path_factory.mktemp("mark") / "CUTOVER"
    m.write_text("")
    monkeypatch.setattr(cutover, "FLAG_PATH", str(m))
    return m


@pytest.fixture
def web(store, monkeypatch, tmp_path_factory):  # noqa: F811
    import requests
    w = Web()
    w.dir = store[0]
    w.temp = tmp_path_factory.mktemp("zips")
    monkeypatch.setattr(requests, "Session", lambda: w)
    monkeypatch.setattr(K.tempfile, "tempdir", str(w.temp))
    (w.dir / "Regional" / "CAGDP2.parquet").unlink()
    return w


def _file(web, rel, rows):
    _write(str(web.dir / rel), rows)


def _state(web, rel):
    return json.loads((web.dir / fetcher.GROUP_STATE).read_text()).get(rel) or {}


def _go():
    return fetcher.update(None, None)


CA = "Regional/CAGDP2.parquet"
STORED = [("CAGDP2:1:00000", D(Y - 1), 1.0), ("CAGDP2:1:00000", D(Y), 2.0), ("CAGDP2:3:01001", D(Y - 1), 5.0), ("CAGDP2:3:01001", D(Y), 6.0)]
SAME = {("1", "00000"): [1, 2], ("3", "01001"): [5, 6]}


def test_each_table_has_its_zip():
    zips = {}
    for t in R.EXPECTED:
        zips.setdefault(K.zip_of(t), set()).add(t)
    ca = {t for t in R.EXPECTED if t.startswith("CA")}
    assert set(zips) == ca | {"MARPP", "PARPP", "PRGDP", "SAGDP", "SAINC", "SAOR", "SAPCE", "SARPP", "SASUMMARY", "SQGDP", "SQINC", "TASUMMARY"}
    assert zips["SARPP"] == {"SAIRPD", "SARPI", "SARPP"} and zips["PARPP"] == {"PARPP", "PAIRPD"}
    assert len(zips["SAINC"]) == 19 and len(zips["SAOR"]) == 4
    assert K.zip_of("SAACArtsVA") is None
    with pytest.raises(R.BadTable, match="not a Regional table"):
        K.zip_of("XY1")


def test_a_file_with_old_keys_is_not_asked_for_and_is_named(web, capsys):
    files = {CA: [("1:00000", D(Y), 2.0)],
             "Regional/SAINC1.parquet": [("SAINC1:1:01000", D(Y), 2.0), ("1:01000", D(Y), 2.0)],      # one old key is enough
             "GDPbyIndustry/all_freqA.parquet": [("T1:11:A", D(Y), 1.0)],                             # its components have no file yet
             "ITA/all_freqA.parquet": [("BalGds:China", D(Y), 1.0)]}
    for rel, rows in files.items():
        _file(web, rel, rows)
    was = {rel: (web.dir / rel).read_bytes() for rel in files}
    assert _go().status == "ok"
    assert web.log == [] and all((web.dir / r).read_bytes() == b for r, b in was.items())
    assert "still have the old form (old keys collide across tables, R1104): Regional 2 file(s), ITA 1 file(s), GDPbyIndustry 1 file(s)" in capsys.readouterr().out


@pytest.mark.parametrize("state", ["no mark", "cannot be read"])
def test_before_the_switch_no_file_of_the_five_sets_is_refreshed_and_the_others_are(web, mark, monkeypatch, capsys, state):
    if state == "no mark":
        mark.unlink()
    else:
        monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
        monkeypatch.setattr(cutover, "FLAG_PATH", str(mark) + "_not_seen")
    _file(web, CA, STORED)                                                  # even with new keys and a new edition at BEA
    web.zips["CAGDP2"] = (DAY1, _zip({"CAGDP2": _csv("CAGDP2", {**SAME, ("3", "01001"): [5, 7]})}))
    was = {p: p.read_bytes() for p in web.dir.rglob("*") if p.is_file()}
    r = _go()
    assert r.status == "ok" and web.log == [], "BEA's file server is not asked"
    assert (web.dir / CA).read_bytes() == was[web.dir / CA] and not _state(web, CA)
    assert r.changed_keys and not [k for k in r.changed_keys if k.startswith("CAGDP2")], "the old sets go on, and no new CSV is owed"
    assert {str(p.relative_to(web.dir).parts[0]) for p, b in was.items() if p.suffix == ".parquet" and p.read_bytes() != b} <= set(fetcher.SOUND)
    assert "they wait for the switch to our own server (old keys collide across tables, R1104): Regional 1 file(s)" in capsys.readouterr().out


def test_a_zip_is_loaded_when_it_changes_and_only_then(web, capsys):
    _file(web, CA, STORED)
    web.zips["CAGDP2"] = (DAY1, _zip({"CAGDP2": _csv("CAGDP2", SAME)}))
    r = _go()
    assert web.take("GET") == ["CAGDP2"] and not [k for k in r.changed_keys if k.startswith("CAGDP2")], "the first look: the same numbers"
    assert _state(web, CA)["zip"].startswith(f"{K.READER} {DAY1}|")
    capsys.readouterr()
    _go()
    assert web.take("GET") == [] and web.take("HEAD") == ["CAGDP2", "CAGDP2"], "a quiet pass asks for the state and loads nothing"
    assert "NOT refreshed" not in capsys.readouterr().out
    # a new edition: one number revised, one series new
    web.zips["CAGDP2"] = (DAY2, _zip({"CAGDP2": _csv("CAGDP2", {**SAME, ("3", "01001"): [5, 7], ("3", "01003"): [8, "(D)"]})}))
    r = _go()
    assert web.take("GET") == ["CAGDP2"] and {k for k in r.changed_keys if k.startswith("CAGDP2")} == {"CAGDP2:3:01001", "CAGDP2:3:01003"}
    assert _rows(str(web.dir / CA)) == [*STORED[:3], ("CAGDP2:3:01001", D(Y), 7.0), ("CAGDP2:3:01003", D(Y - 1), 8.0), ("CAGDP2:3:01003", D(Y), None)]
    assert r.status == "ok" and _state(web, CA)["zip"].startswith(f"{K.READER} {DAY2}|")
    assert os.listdir(web.temp) == [], "the temp folders are gone"


def test_another_reader_reads_the_same_zip_again(web, monkeypatch):
    _file(web, CA, STORED)
    web.zips["CAGDP2"] = (DAY1, _zip({"CAGDP2": _csv("CAGDP2", SAME)}))
    _go()
    monkeypatch.setattr(K, "READER", K.READER + 1)
    web.log.clear()
    _go()
    assert web.take("GET") == ["CAGDP2"]


def test_tables_of_one_zip_come_with_one_load(web):
    for t in ("SAINC1", "SAINC4"):
        _file(web, f"Regional/{t}.parquet", [(f"{t}:1:01000", D(Y - 1), 1.0), (f"{t}:1:01000", D(Y), 1.0)])
    web.zips["SAINC"] = (DAY1, _zip({t: _csv(t, {("1", "01000"): [1, v]}) for t, v in (("SAINC1", 5), ("SAINC4", 6))}))
    _go()
    assert web.log == [("HEAD", "SAINC"), ("GET", "SAINC")]
    assert [_rows(str(web.dir / "Regional" / f"{t}.parquet"))[1][2] for t in ("SAINC1", "SAINC4")] == [5.0, 6.0]


@pytest.mark.parametrize("day", ["December 1, 2026", "soon"])
def test_an_older_edition_is_refused(web, day):
    _file(web, CA, STORED)
    web.zips["CAGDP2"] = (DAY1, _zip({"CAGDP2": _csv("CAGDP2", SAME)}))
    _go()
    before = (web.dir / CA).read_bytes()
    web.zips["CAGDP2"] = (DAY2, _zip({"CAGDP2": _csv("CAGDP2", {**SAME, ("1", "00000"): [1, 9]}, day=day)}))
    r = _go()
    assert r.status == "partial" and "older than the stored edition" in r.error
    assert (web.dir / CA).read_bytes() == before and _state(web, CA)["zip"].startswith(f"{K.READER} {DAY1}|"), "asked again in the next pass"


def test_the_two_zips_that_are_older_than_our_tables(web):
    rel = "Regional/PRGDP1-1.parquet"
    _file(web, rel, [("PRGDP1-1:1:72000", D(Y - 1), 1.0), ("PRGDP1-1:1:72000", D(Y), 2.0)])
    body = _zip({"PRGDP1-1": _csv("PRGDP1-1", {("1", "72000"): [1, 3]})})
    web.zips["PRGDP"] = (K.OLDER["PRGDP"], body)
    _go()
    assert web.take("GET") == [] and _rows(str(web.dir / rel))[1][2] == 2.0
    web.zips["PRGDP"] = (DAY1, body)
    _go()
    assert web.take("GET") == ["PRGDP"] and _rows(str(web.dir / rel))[1][2] == 3.0


@pytest.mark.parametrize("fault, says", [("no file", "no zip file"), ("cut", "bytes came, not"), ("damaged", "damaged|BadZipFile"),
                                         ("changed", "changed while it was read"), ("table gone", "has no table CAGDP2 any more")])
def test_a_zip_that_is_not_whole_changes_nothing(web, fault, says):
    _file(web, CA, STORED)
    before = (web.dir / CA).read_bytes()
    good = _zip({"CAGDP2": _csv("CAGDP2", {**SAME, ("1", "00000"): [1, 9]})})
    if fault == "damaged":
        good = good[:80] + b"\x00\x01\x02" + good[83:]
    if fault == "table gone":
        good = _zip({"CAGDP9": _csv("CAGDP9", {("1", "00000"): [1, 9]})})
    if fault != "no file":
        web.zips["CAGDP2"] = (DAY1, good)
    if fault == "cut":
        web.cut = 100
    if fault == "changed":
        web.after_head = {"CAGDP2": (DAY2, good)}
    r = _go()
    assert r.status == "partial" and re.search(says, r.error), r.error
    assert (web.dir / CA).read_bytes() == before and "zip" not in _state(web, CA)
    assert os.listdir(web.temp) == []


def test_a_cut_pass_leaves_no_folder(web, monkeypatch):
    _file(web, CA, STORED)
    web.zips["CAGDP2"] = (DAY1, _zip({"CAGDP2": _csv("CAGDP2", SAME)}))

    def cut(*a):
        raise UnitTimeout("the hard limit")
    monkeypatch.setattr(K.R, "read_table", cut)
    with pytest.raises(UnitTimeout):
        _go()
    gc.collect()
    assert os.listdir(web.temp) == []


def test_stored_numbers_that_the_new_edition_does_not_have(web, capsys):
    many = {("3", f"{a:05d}"): [a, a] for a in range(1001, 1021)}
    _file(web, CA, [(f"CAGDP2:{c}:{a}", D(y), float(v[0])) for (c, a), v in many.items() for y in (Y - 1, Y)])
    lost = list(many)[:3]                                                      # 6 of 40 numbers: more than 5 and more than 1 %
    web.zips["CAGDP2"] = (DAY1, _zip({"CAGDP2": _csv("CAGDP2", {k: v for k, v in many.items() if k not in lost})}))
    before = (web.dir / CA).read_bytes()
    r = _go()
    assert r.status == "partial" and "has no row for 6 of 40 stored numbers, e.g. CAGDP2:3:01001" in r.error and "a person must look" in r.error
    assert (web.dir / CA).read_bytes() == before and "zip" not in _state(web, CA)
    capsys.readouterr()
    less = {**{k: v for k, v in many.items() if k not in lost[:2]}, ("3", "01020"): [1020, 9]}
    web.zips["CAGDP2"] = (DAY2, _zip({"CAGDP2": _csv("CAGDP2", less)}))
    r = _go()
    rows = _rows(str(web.dir / CA))
    assert r.status == "ok" and len(rows) == 40 and rows[-1][2] == 9.0, "4 numbers: kept as last published, the rest is merged"
    assert "1 file(s) hold numbers that BEA's new edition does not have" in capsys.readouterr().out


def test_a_person_accepts_an_edition_that_dropped_many_numbers(web, mark, tmp_path, capsys):
    from tools import accept_edition as A
    from updater import state as S
    from updater.published_values import value_lines
    many = {("3", f"{a:05d}"): [a, a] for a in range(1001, 1021)}
    _file(web, CA, [(f"CAGDP2:{c}:{a}", D(y), float(v[0])) for (c, a), v in many.items() for y in (Y - 1, Y)])
    lost = list(many)[:3]
    new = {**{k: v for k, v in many.items() if k not in lost}, ("3", "01020"): [1020, 9], ("3", "01099"): [7, 7]}
    web.zips["CAGDP2"] = (DAY1, _zip({"CAGDP2": _csv("CAGDP2", new)}))
    db = S.StateStore(str(tmp_path / "state.db"))
    try:
        wait, = _go().refused_editions
        assert (wait["group"], wait["n"], wait["of"], wait["since"]) == (CA, 6, 40, dt.date.today().isoformat())
        db.put_editions_refused("bea", [{**wait, "group": "Regional/OLD.parquet"}])
        db.put_editions_refused("bea", [{**wait, "since": "2026-12-02"}])
        line, = value_lines(db.db, dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=400))
        assert f"bea {CA}: NOT RENEWED since 2026-12-02" in line and "no row for 6 of 40 stored numbers, e.g. CAGDP2:3:01001" in line
        assert f"py tools/accept_edition.py bea {CA} {wait['id']} --by NAME" in line
        # the next pass: the same edition is not loaded again, and it still waits since the first day
        st = json.loads((web.dir / fetcher.GROUP_STATE).read_text())
        st[CA]["refused"]["since"] = "2026-12-02"
        (web.dir / fetcher.GROUP_STATE).write_text(json.dumps(st))
        web.log.clear()
        r = _go()
        assert web.take("GET") == [] and r.status == "partial" and "a person must look" in r.error
        assert r.refused_editions == [{**wait, "since": "2026-12-02"}]
        # another edition with the same loss: loaded, refused, the same day
        web.zips["CAGDP2"] = (DAY2, _zip({"CAGDP2": _csv("CAGDP2", new)}))
        r = _go()
        assert web.take("GET") == ["CAGDP2"] and r.refused_editions[0]["since"] == "2026-12-02" and r.refused_editions[0]["id"] == wait["id"]
        # the command
        capsys.readouterr()
        assert A.main(["bea"]) == 0 and "1 edition(s) wait" in capsys.readouterr().out
        for args in (["bea", CA, "0" * 32, "--by", "A. Reader"], ["bea", CA, wait["id"]], ["bea", "Regional/X.parquet", wait["id"], "--by", "A"]):
            assert A.main(args) == 1 and "refused:" in capsys.readouterr().out
        mark.unlink()
        assert A.main(["bea", CA, wait["id"], "--by", "A. Reader"]) == 1 and "no switch mark" in capsys.readouterr().out
        assert not (web.dir / fetcher.ACCEPTED).exists()
        mark.write_text("")
        assert A.main(["bea", CA, wait["id"], "--by", "A. Reader"]) == 0
        capsys.readouterr()
        r = _go()
        rows, out = _rows(str(web.dir / CA)), capsys.readouterr().out
        assert r.status == "ok" and r.refused_editions == [] and not _state(web, CA).get("refused")
        assert len(rows) == 42 and ("CAGDP2:3:01001", D(Y), 1001.0) in [x[:3] for x in rows], "the dropped numbers stay as last published"
        assert ("CAGDP2:3:01020", D(Y), 9.0) in [x[:3] for x in rows] and "accepted by A. Reader" in out
        assert "1 series of 1 file(s) are new at BEA" in out and "CAGDP2.parquet': 1" in out
        db.put_editions_refused("bea", r.refused_editions)
        assert value_lines(db.db, dt.datetime.now(dt.timezone.utc)) == []
        # these numbers are not asked about again: the next edition is without them too, and without 4 others (a few are kept)
        web.zips["CAGDP2"] = ("Fri, 04 Dec 2026 13:30:00 GMT", _zip({"CAGDP2": _csv("CAGDP2", {k: v for k, v in new.items() if k not in list(many)[3:5]})}))
        r = _go()
        assert r.status == "no_change" and r.refused_editions == [] and len(_rows(str(web.dir / CA))) == 42
        # the yes was for these numbers only
        web.zips["CAGDP2"] = ("Mon, 07 Dec 2026 13:30:00 GMT", _zip({"CAGDP2": _csv("CAGDP2", {k: v for k, v in list(many.items())[6:]})}))
        assert _go().refused_editions[0]["n"] == 8                               # 14 are gone, 6 of them were accepted
    finally:
        db.close()


def test_a_table_without_a_zip_is_asked_once_a_month(web, monkeypatch):
    import pipeline
    import tools.fetch_bea_regional_api as api
    rel, seen = "Regional/SAACArtsVA.parquet", []
    _file(web, rel, [("SAACArtsVA:1:01000", D(Y), 1.0)])
    monkeypatch.setitem(sys.modules, "pipeline.title_bea", object())
    monkeypatch.setattr(pipeline, "title_bea", object(), raising=False)

    def fetch(table, ig, T, title):
        seen.append(table)
        return pa.table({"series_key": [f"{table}:1:01000"], "obs_date": pa.array([D(Y)], pa.date32()), "value": [2.0],
                         "value_note": pa.array([None], pa.string())}), {}
    monkeypatch.setattr(api, "fetch", fetch)
    _go()
    assert seen == ["SAACArtsVA"] and _rows(str(web.dir / rel))[0][2] == 2.0
    _go()
    assert len(seen) == 1 and web.log == []
    st = json.loads((web.dir / fetcher.GROUP_STATE).read_text())
    st[rel]["last_full"] = (dt.date.today() - dt.timedelta(days=K.SERVICE_DAYS)).isoformat()
    (web.dir / fetcher.GROUP_STATE).write_text(json.dumps(st))
    _go()
    assert len(seen) == 2


# -- the four sets that come from the service

@pytest.fixture
def service(place, bea):  # noqa: F811
    """BEA's service with its lists, and the new files that tools/prepare_bea_four.py made from the same answers."""
    lists = {("ITA", "AreaOrCountry"): [{"Key": "China"}], ("MNE", "Year"): [{"Key": str(y)} for y in (2022, 2023, "All")],
             ("GDPbyIndustry", "Industry"): [{"Key": "11", "Desc": "Agriculture"}]}
    fake = bea
    old_get = fake.get
    fake.API, fake.asked, fake.lists, fake._rate_limit_acquire = "https://bea", [], lists, lambda: None

    def get(url, params, timeout, allow_redirects=False):
        p = {k: v for k, v in params.items() if k != "UserID"}
        if p.get("method") != "GetParameterValues":
            fake.asked.append(p)
            return old_get(url, params, timeout, allow_redirects)
        got = lists[p["datasetname"], p["ParameterName"]]
        return type("A", (), {"status_code": 200, "json": lambda s: {"BEAAPI": {"Results": {"ParamValue": got}}}})()
    fake.get = get
    fake._session = lambda: fake                       # RD.main put its own counter around it
    assert F._prepare(place) == 0
    fake.asked.clear()
    plan = json.loads((place / "p" / "plan.json").read_text(encoding="utf-8"))
    fake.made = place / "p" / plan.get("files", "Regional")
    return fake


def _pass(ig, pv=F.PV):
    return K.Pass(ig, {"param_values": pv}, dt.date(2026, 12, 24))


def _list(t):
    return sorted(((r["series_key"], r["obs_date"], r["value"], r["value_note"]) for r in t.to_pylist()), key=lambda x: x[:2])


def test_each_file_of_the_four_sets_comes_as_the_repair_made_it(service):
    p = _pass(service)
    for name, x in B.FILES.items():
        want = _list(pq.read_table(service.made / f"{name}.parquet"))
        assert want and _list(p.fetch(f"{x.folder}/{x.stem}.parquet", "ALL", {})) == want, name
        assert all(k.startswith(x.prefix + ":") for k, *_ in want)


def test_mne_is_asked_for_the_years_of_the_window_that_BEA_has(service):
    p = _pass(service)
    service.lists["MNE", "Year"] = [{"Key": y} for y in ("2021", "2023", "All")]
    assert p.whole("ITA/all_freqA.parquet") and not p.whole("MNE/inward_Country.parquet")
    got = p.fetch("MNE/inward_Country.parquet", "2022,2023,2024,2025", {})
    assert [q["Year"] for q in service.asked] == ["2023"] and {str(d) for d in got.column("obs_date").to_pylist()} == {"2023-12-31"}


def test_an_industry_without_a_name_is_refused(service):
    other = [{"Key": "21", "Desc": "Mining"}]
    service.lists["GDPbyIndustry", "Industry"] = other
    with pytest.raises(R.BadTable, match="no name for the industries .'11'."):
        _pass(service, {**F.PV, "GDPbyIndustry": {**F.PV["GDPbyIndustry"], "Industry": other}}).fetch("GDPbyIndustry/components_freqA.parquet", "ALL", {})


def test_a_list_that_does_not_come_is_no_answer(service):
    service.lists["ITA", "AreaOrCountry"] = []
    with pytest.raises(K.NoAnswer, match="no list of ITA AreaOrCountry"):
        _pass(service).fetch("ITA/all_freqA.parquet", "ALL", {})


def test_the_text_of_an_error_does_not_have_the_key(service):
    def get(url, params, timeout, allow_redirects=False):
        raise OSError(f"Max retries exceeded with url: /api/data?UserID={SECRET}&method=GetData {SECRET}")
    service.get = get
    for rel in ("ITA/all_freqA.parquet", "InputOutput/T56.parquet", "GDPbyIndustry/all_freqQ.parquet"):
        with pytest.raises(K.NoAnswer, match="OSError") as e:
            _pass(service).fetch(rel, "ALL", {})
        assert SECRET not in str(e.value), rel


def test_the_other_tables_of_gdp_by_industry(service):
    rows = [{"TableID": "1", "Industry": "11", "Year": "2023", "Quarter": q, "DataValue": v} for q, v in (("I", "5"), ("II", "(D)"))]
    component = {"TableID": next(iter(B.GDP_TABLES)), "Industry": "11", "Year": "2023", "Quarter": "2023", "DataValue": "7"}
    service._gdp_date = lambda y, q, f: dt.date(int(y), {"I": 1, "II": 4}.get(q, 12), 1)
    service.call = lambda strict, **p: [*rows, *rows, component]
    p = _pass(service)
    quarters = _list(p.fetch("GDPbyIndustry/all_freqQ.parquet", "ALL", {}))
    assert [x for x in quarters if x[0] == "T1:11:Q"] == [("T1:11:Q", dt.date(2023, 1, 1), 5.0, None), ("T1:11:Q", dt.date(2023, 4, 1), None, "(D)")]
    years = _list(p.fetch("GDPbyIndustry/all_freqA.parquet", "ALL", {}))
    assert {x[0] for x in years} == {"T1:11:A"}, "the components have a file of their own"
    service.call = lambda strict, **p: [rows[0], {**rows[0], "DataValue": "6"}]
    with pytest.raises(R.BadTable, match="more than one row for an industry"):
        p.fetch("GDPbyIndustry/all_freqQ.parquet", "ALL", {})


def test_the_files_after_the_repair_are_all_units(place):  # noqa: F811
    assert F._prepare(place) == 0 and F._step(place, "store") == 0
    ready, waiting = K.units(str(place / "copy" / "clean_full" / "bea"))
    assert waiting == [] and set(ready) == {f"{x.folder}/{x.stem}.parquet" for x in B.FILES.values()} | {
        "GDPbyIndustry/all_freqA.parquet", "GDPbyIndustry/all_freqQ.parquet"}, "the empty copy of MNE is no unit"
