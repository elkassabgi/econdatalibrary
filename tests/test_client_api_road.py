"""econdl.search() and econdl.fetch() for a user with no local catalogue: through the API, with a stand-in server's answers.
No connection is made: HttpClient._get_once is replaced."""
import json
import os
import sys
import warnings

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

import econdl  # noqa: E402
from econdl import _api, _catalog, _http  # noqa: E402


class Api:
    """The answers of a small API; every request is kept in .asked."""

    def __init__(self, monkeypatch, tmp_path):
        self.rows = [self.row(f"wb:GDP:{c}", c) for c in ("DEU", "FRA", "ITA")] + [self.row("wb:GDP.PC:DEU", "DEU")]
        self.asked, self.slept, self.first, self.csv, self.suggested = [], [], [], {}, []
        monkeypatch.setattr(_http.time, "sleep", self.slept.append)
        for name in ("ECONDL_API", "ECONDL_CATALOG", "ECONDL_API_KEY", "HFDL_API_KEY"):
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setattr(_catalog, "_CUTOVER_FLAG", None)                       # as in the installed package
        monkeypatch.setattr(_catalog, "_DEFAULT_DB", str(tmp_path / "none.db"))    # and no local catalogue
        monkeypatch.setattr(_api, "_told", False)
        outer = self

        def get(client, path, params=None):
            return outer.answer(client, path, params or {})
        monkeypatch.setattr(_http.HttpClient, "_get_once", get)

    @staticmethod
    def row(sid, geo):
        return {"series_id": sid, "source": sid.split(":")[0], "title": f"{sid} title", "frequency": "A", "unit": None,
                "geography": geo}

    def answer(self, client, path, params):
        self.asked.append((client.base, client.api_key, path, params))
        if self.first:
            return self.first.pop(0)
        if path == "/v1/catalog":
            q = params.get("q")
            rows = [r for r in self.rows if q is None or ":" not in q or r["series_id"].startswith(q)]
            if q == "nothing":
                rows = []
            at, n = params["offset"], params["limit"]
            body = {"total": len(rows), "results": rows[at:at + n]}
            if self.suggested:
                body["suggested"] = self.suggested
            return 200, json.dumps(body).encode(), "application/json", {}
        if path == "/v1/bundle":
            return error(503, "not here")                    # bundle() goes on without the provenance
        sid = path[len("/v1/series/"):-len(".csv")].replace("%3A", ":")
        if sid in self.csv:
            return self.csv[sid]
        raw = f"# citation\nseries_id,obs_date,value\n{sid},2020-12-31,1\n".encode()
        return 200, raw, "text/csv", {"content-length": str(len(raw))}


def error(status, name, headers=None):
    return status, json.dumps({"error": name, "detail": "why"}).encode(), "application/json", headers or {}


@pytest.fixture
def api(monkeypatch, tmp_path):
    return Api(monkeypatch, tmp_path)


def test_search_works_without_a_local_catalogue_and_without_a_key(api):
    got = econdl.search("gdp", limit=2, source="wb")
    assert [r["series_id"] for r in got] == ["wb:GDP:DEU", "wb:GDP:FRA"] and got[0]["source_id"] == "wb"
    assert (got.total, got.total_is_lower_bound) == (4, False)
    base, key, path, params = api.asked[0]
    assert (base, key, path) == (_api.PUBLIC_API, None, "/v1/catalog")
    assert (params["q"], params["source"], params["limit"]) == ("gdp", "wb", 2)


def test_a_search_larger_than_one_page_is_put_together(api):
    api.rows = [api.row(f"wb:X:{i:04}", "DEU") for i in range(1203)]
    got = econdl.search("x", limit=1100)
    assert len(got) == 1100 == len({r["series_id"] for r in got})
    assert [p["offset"] for _, _, _, p in api.asked] == [0, 500, 1000]


def test_no_match_with_a_suggestion_says_so(api):
    api.suggested = [api.row("bls:PAY", "US")]
    with pytest.warns(UserWarning, match="bls:PAY"):
        got = econdl.search("nothing")
    assert got == [] and got.total == 0 and got.suggested[0]["series_id"] == "bls:PAY"


def test_fetch_finds_the_ids_and_downloads_with_the_users_key(api):
    df = econdl.fetch("wb", "GDP", geo=["DEU", "FRA"], api_key="k")
    assert sorted(df["series_id"]) == ["wb:GDP:DEU", "wb:GDP:FRA"], "not GDP.PC, and not ITA"
    assert list(df.columns) == ["series_id", "source", "obs_date", "value"]
    assert df.attrs["econdl_unresolved"] == [] and len(df.attrs["econdl_resolved_ids"]) == 2
    assert all(key == "k" for _, key, _, _ in api.asked)
    assert api.asked[0][3]["q"] == "wb:GDP"


def test_a_series_that_the_api_cannot_give_is_listed_not_lost(api):
    api.csv = {"wb:GDP:DEU": error(501, "not_migrated"), "wb:GDP:FRA": error(451, "not_redistributable")}
    with pytest.warns(UserWarning) as got:
        df = econdl.fetch("wb", "GDP", api_key="k")
    assert df["series_id"].tolist() == ["wb:GDP:ITA"]
    assert df.attrs["econdl_unresolved"] == ["wb:GDP:DEU"] and df.attrs["econdl_proxied"] == ["wb:GDP:FRA"]
    assert any("wb:GDP:DEU" in str(w.message) and "from the API" in str(w.message) for w in got)


def test_without_a_key_the_error_says_what_to_do(api):
    api.csv = {"wb:GDP:DEU": error(401, "key_required")}
    with pytest.raises(econdl.HttpResolveError, match="ECONDL_API_KEY") as e:
        econdl.fetch("wb", "GDP")
    assert e.value.status == 401


def test_too_many_series_are_refused_before_the_first_download(api):
    with pytest.raises(ValueError, match="3 series match.*max_series=3"):
        econdl.fetch("wb", "GDP", api_key="k", max_series=2)
    assert not [a for a in api.asked if a[2].endswith(".csv")]
    assert len(econdl.fetch("wb", "GDP", api_key="k", max_series=3)) == 3


def test_a_mask_that_the_api_cannot_answer_is_an_error(api):
    with pytest.raises(ValueError, match="category"):
        econdl.fetch("wb", "GDP", category="macro")
    with pytest.raises(ValueError, match="code in the series id"):
        econdl.fetch("wb", "gross domestic product")
    api.rows = [api.row(f"wb:X:{i:05}", "DEU") for i in range(_api.MAX_LISTED + 1)]
    with pytest.raises(ValueError, match="Name a dataset"):
        econdl.fetch("wb")


@pytest.mark.parametrize("status,words", [(429, "too many requests"), (503, "the service is busy")])
def test_one_more_try_after_retry_after_then_a_plain_sentence(api, status, words):
    api.first = [error(status, "e", {"retry-after": "7"})]
    assert len(econdl.search("gdp")) == 4 and api.slept == [7.0] and len(api.asked) == 2
    api.first = [error(status, "e", {"retry-after": "7"}), error(status, "e", {"retry-after": "9"})]
    api.asked.clear()
    with pytest.raises(econdl.HttpResolveError, match=f"{words}. Wait 9 seconds and ask again") as e:
        econdl.search("gdp")
    assert e.value.status == status and len(api.asked) == 2, "one retry, not more"


def test_a_long_wait_is_told_and_not_slept(api):
    api.first = [error(429, "daily_limit", {"retry-after": "3600"})]
    with pytest.raises(econdl.HttpResolveError, match="Wait 3600 seconds"):
        econdl.search("gdp")
    assert api.slept == [] and len(api.asked) == 1


def test_a_busy_service_ends_a_fetch_instead_of_asking_for_every_series(api):
    api.csv = {"wb:GDP:DEU": error(503, "busy", {"retry-after": "1"})}
    with pytest.raises(econdl.HttpResolveError, match="busy"):
        econdl.fetch("wb", "GDP", api_key="k")
    assert len([a for a in api.asked if a[2].endswith(".csv")]) == 2


@pytest.mark.parametrize("status", [429, 503])
def test_bundle_and_pull_stop_at_the_first_busy_answer(api, tmp_path, status):
    ids = [f"wb:GDP:{c}" for c in ("DEU", "FRA", "ITA")]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        econdl.bundle(series_ids=ids, api="http://x", out=str(tmp_path / "b.zip"))
    package = str(tmp_path / "b" / "datapackage.json")
    api.csv = {"wb:GDP:DEU": error(status, "busy", {"retry-after": "1"})}
    for call in (lambda: econdl.bundle(series_ids=ids, api="http://x", out=str(tmp_path / "c.zip")),
                 lambda: econdl.pull(package, latest=True, api="http://x")):
        api.asked.clear()
        with pytest.raises(econdl.HttpResolveError) as e, warnings.catch_warnings():
            warnings.simplefilter("ignore")
            call()
        assert e.value.status == status
        assert len([a for a in api.asked if a[2].endswith(".csv")]) == 2, "one series, asked twice"
    # the control: an answer that is about one series does not stop the others
    api.csv = {"wb:GDP:DEU": error(501, "not_migrated")}
    with pytest.warns(UserWarning, match="wb:GDP:DEU"):
        df = econdl.pull(package, latest=True, api="http://x")
    assert sorted(df["series_id"]) == ids[1:]


def test_a_checkout_without_a_catalogue_says_once_where_it_asks(api, monkeypatch, tmp_path):
    monkeypatch.setattr(_catalog, "_CUTOVER_FLAG", str(tmp_path / "no.flag"))
    with pytest.warns(UserWarning, match="this checkout has no .*none.db"):
        econdl.search("gdp")
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        econdl.search("gdp")


def test_which_road(api, monkeypatch, tmp_path):
    assert _api.road() == _api.PUBLIC_API
    assert _api.road("http://x") == "http://x"
    assert _api.road(db="a.db") is None and _api.road(data_root="d") is None
    monkeypatch.setenv("ECONDL_API", "http://y")
    assert _api.road() == "http://y" and _api.road(db="a.db") is None
    (tmp_path / "none.db").write_bytes(b"")
    assert _api.road() is None, "a local catalogue wins over $ECONDL_API"
    assert _api.road("http://x") == "http://x"
    monkeypatch.setenv("ECONDL_CATALOG", str(tmp_path / "gone.db"))
    with pytest.raises(FileNotFoundError):
        econdl.search("gdp")
    assert api.asked == [], "a catalogue that was named and is missing is an error, not another road"
