"""hagstofa FROZEN list + the MOVED identity rule (PLAN_v2 3(b); reviews VERDICT F8 and VERDICT 2 K5).

Pinned here:
  1. admission at import (check_admission): a quarantined entry, an unadmitted reason, no evidence or a key that is
     not a full table prefix refuses the list; the shipped list passes and holds old LIF01131 and SJA04901;
  2. admission at run time (_frozen_admitted): an entry whose stored rows hold a second key scheme is refused -
     booked structural and named, never frozen;
  3. a listed table is not fetched, is logged "frozen: <evidence>", and is never structural, transient or deferred;
     the SAME table unlisted is fetched (planted LIF01131: 400 at its path, its leaf elsewhere under another title ->
     structural "leaf reused?");
  4. rotation: a frozen table stays in the work order, so a bookmark that names it resumes right after it (K5), and
     a pass that stops before it does not count it deferred;
  5. MOVED needs identity: LIF01151 and FYR02103 (same title once the year range is stripped) stay MOVED; a title
     mismatch or an unknown identity is "MOVED? leaf reused?"; with no title, the dimension names decide;
  6. a cached "moved" verdict made under the old rule is re-checked (also in test_hagstofa_withdrawn.py).
The real update(), merge, _missing_verdict, _table_tree and _listing run; only HTTP (or _fetch_table) is faked.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sys
import types

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater.strategies.fetchers import hagstofa as H  # noqa: E402
from updater.strategies.fetchers import _hagstofa_frozen as F  # noqa: E402
from updater.strategies.fetchers._hagstofa_quarantine import QUARANTINE  # noqa: E402

EN, IS = H.BASE, H.BASE_IS
B = dt.date(2025, 12, 31)
LIF31 = "ICE:Samfelag:lifskjor:3_fjarhagsstada:1_einstaklingar:LIF01131.px"
SJA01 = "ICE:Atvinnuvegir:sjavarutvegur:utf:SJA04901.px"
EV = "a measured evidence line, long enough to be read"


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(H.time, "sleep", lambda s: None)


# ---- 1. admission at import ------------------------------------------------------------------------------------
def test_the_shipped_list_is_admitted_and_names_the_two_tables():
    F.check_admission(F.FROZEN, QUARANTINE)
    assert set(F.FROZEN) == {LIF31, SJA01}
    assert F.FROZEN[LIF31][0] == "LEAF_REUSED" and F.FROZEN[SJA01][0] == "DROPPED_EN"
    for p in F.FROZEN:
        assert H._table_of(p) == p, p
    assert H.FROZEN is F.FROZEN, "the fetcher reads the reviewed list itself"


@pytest.mark.parametrize("entry,why", [
    ({next(iter(QUARANTINE)): ("WITHDRAWN", EV)}, "on the QUARANTINE list"),
    ({LIF31: ("MIXED_SCHEME", EV)}, "is not admitted"),
    ({LIF31: ("RESTRUCTURED", EV)}, "is not admitted"),
    ({LIF31: ("LEAF_REUSED", "")}, "no evidence line"),
    ({LIF31: ("LEAF_REUSED", "short")}, "no evidence line"),
    ({LIF31: "LEAF_REUSED"}, "(reason, evidence)"),
    ({"ICE:Samfelag:lifskjor": ("WITHDRAWN", EV)}, "not a full table prefix"),
    ({LIF31 + ":Kyn=0": ("WITHDRAWN", EV)}, "not a full table prefix"),
    ({"Samfelag/lifskjor/LIF01131.px": ("WITHDRAWN", EV)}, "not a full table prefix"),
])
def test_an_inadmissible_entry_refuses_the_whole_list(entry, why):
    with pytest.raises(ValueError) as e:
        F.check_admission(entry, QUARANTINE)
    assert why in str(e.value), str(e.value)


def test_the_fetcher_does_not_load_with_an_inadmissible_list(monkeypatch):
    """Fail closed: the check runs at import of hagstofa.py, so a bad list stops the fetcher (not a warning)."""
    import importlib
    q = next(iter(QUARANTINE))
    monkeypatch.setitem(F.FROZEN, q, ("WITHDRAWN", EV))
    spec = importlib.util.spec_from_file_location(f"{H.__package__}._hagstofa_reload_probe", H.__file__)
    mod = importlib.util.module_from_spec(spec)
    with pytest.raises(ValueError, match="QUARANTINE"):
        spec.loader.exec_module(mod)


# ---- harness: the real update() over a faked catalogue ------------------------------------------------------------
class _DL:
    def __init__(self, after=None):
        self.after, self.calls, self.budget_min = after, 0, 30.0

    def spent(self):
        self.calls += 1
        return self.after is not None and self.calls > self.after

    def elapsed_min(self):
        return 0.0


def _setup(tmp_path, monkeypatch, cat, frozen, dl=None, store=()):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(H.config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(H, "_load_catalog", lambda: [dict(c) for c in cat])
    monkeypatch.setattr(H, "FROZEN", frozen)
    fetched = []

    def fake_fetch(sess, db, path, prefix, since, **k):
        fetched.append(f"{db}/{path}")
        return [(f"{prefix}:Dim=0", B, 1.0)], "data"
    monkeypatch.setattr(H, "_fetch_table", fake_fetch)
    box = {"dl": dl}
    monkeypatch.setattr(H, "Deadline", lambda minutes: box["dl"] or _DL())
    if store:
        by_db = {}
        for k, d, v in store:
            by_db.setdefault(k.split(":")[1], []).append((k, d, v))
        for db, rows in by_db.items():
            pq.write_table(pa.table({"series_key": [r[0] for r in rows], "obs_date": pa.array([r[1] for r in rows]),
                                     "value": [r[2] for r in rows]}), str(tmp_path / f"{db}.parquet"))

    def run(new_dl=None):
        if new_dl is not None:
            box["dl"] = new_dl
        try:
            return H.update(types.SimpleNamespace(config={}, key="hagstofa/_all"), None)
        except H.DefinitiveError as e:
            return types.SimpleNamespace(status="structural", error=str(e))
    return run, fetched


def _cat(*paths, db="S"):
    return [{"db": db, "path": p, "id": p.rsplit("/", 1)[-1], "text": "x"} for p in paths]


def _bookmark(tmp_path):
    p = tmp_path / "_rotation.json"
    return json.loads(p.read_text())["after"] if p.exists() else None


# ---- 3. a listed table is not fetched, never structural / deferred ------------------------------------------------
def test_a_frozen_table_is_not_fetched_and_the_pass_reads_ok(tmp_path, monkeypatch, capsys):
    run, fetched = _setup(tmp_path, monkeypatch, _cat("f/A.px", "f/Z.px", "f/C.px"),
                          {"ICE:S:f:Z.px": ("LEAF_REUSED", EV)})
    res = run()
    assert fetched == ["S/f/A.px", "S/f/C.px"], fetched
    assert res.status in ("ok", "no_change"), res.error
    assert "f/Z.px: frozen: LEAF_REUSED: a measured evidence" in capsys.readouterr().out


def test_the_same_table_unlisted_is_fetched_negative_control(tmp_path, monkeypatch):
    run, fetched = _setup(tmp_path, monkeypatch, _cat("f/A.px", "f/Z.px", "f/C.px"), {})
    run()
    assert fetched == ["S/f/A.px", "S/f/Z.px", "S/f/C.px"]


# ---- 2. run-time admission: a mixed-scheme entry is refused ------------------------------------------------------
def test_a_frozen_entry_whose_store_holds_two_schemes_is_refused_and_structural(tmp_path, monkeypatch, capsys):
    store = [("ICE:S:f:Z.px:Kyn=0", B, 1.0), ("ICE:S:f:Z.px:Sex=Total", B, 1.0), ("ICE:S:f:A.px:Dim=0", B, 1.0)]
    run, fetched = _setup(tmp_path, monkeypatch, _cat("f/A.px", "f/Z.px"),
                          {"ICE:S:f:Z.px": ("WITHDRAWN", EV)}, store=store)
    res = run()
    assert fetched == ["S/f/A.px"], "a refused entry is not fetched either"
    assert res.status == "structural" and "FROZEN entry refused" in res.error, res.error
    assert "2 dimension-name schemes" in capsys.readouterr().out


def test_frozen_admitted_unit():
    codes = {"S": {"ICE:S:f:Z.px": H._scheme_profile([("ICE:S:f:Z.px:Kyn=0", B), ("ICE:S:f:Z.px:Sex=0", B)],
                                                      "ICE:S:f:Z.px"),
                   "ICE:S:f:Y.px": H._scheme_profile([("ICE:S:f:Y.px:Kyn=0", B)], "ICE:S:f:Y.px")}}
    ok, bad = H._frozen_admitted(codes, {"ICE:S:f:Z.px": ("WITHDRAWN", EV), "ICE:S:f:Y.px": ("WITHDRAWN", EV),
                                         "ICE:S:f:X.px": ("WITHDRAWN", EV)})
    assert set(bad) == {"ICE:S:f:Z.px"} and set(ok) == {"ICE:S:f:Y.px", "ICE:S:f:X.px"}


# ---- 4. rotation (K5) ----------------------------------------------------------------------------------------------
def test_a_bookmark_naming_a_frozen_table_resumes_right_after_it(tmp_path, monkeypatch):
    """K5: removed from `work` before rotation, a bookmark naming a newly frozen table would restart at the top."""
    run, fetched = _setup(tmp_path, monkeypatch, _cat("f/A.px", "f/Z.px", "f/C.px", "f/D.px"),
                          {"ICE:S:f:Z.px": ("LEAF_REUSED", EV)})
    (tmp_path / "_rotation.json").write_text(json.dumps({"after": "S/f/Z.px"}))
    run(_DL(after=1))                                          # budget for one table
    assert fetched == ["S/f/C.px"], fetched                     # not A (the top)


def test_the_bookmark_moves_past_a_frozen_table(tmp_path, monkeypatch):
    run, fetched = _setup(tmp_path, monkeypatch, _cat("f/A.px", "f/Z.px", "f/C.px"),
                          {"ICE:S:f:Z.px": ("LEAF_REUSED", EV)})
    run(_DL(after=2))                                          # A fetched, Z visited (frozen), then the stop
    assert fetched == ["S/f/A.px"]
    assert _bookmark(tmp_path) == "S/f/Z.px", "the frozen table is a finished table for the bookmark"


def test_a_stopped_pass_does_not_count_a_frozen_table_deferred(tmp_path, monkeypatch):
    run, fetched = _setup(tmp_path, monkeypatch, _cat("f/A.px", "f/B.px", "f/Z.px", "f/C.px"),
                          {"ICE:S:f:Z.px": ("LEAF_REUSED", EV)})
    res = run(_DL(after=1))
    assert fetched == ["S/f/A.px"]
    assert res.status == "partial" and "2 deferred by budget" in res.error, res.error   # B, C - not Z
    assert "Z.px" not in res.error


def test_a_full_rotation_visits_the_frozen_table_and_owes_nothing(tmp_path, monkeypatch):
    """The cycle count: over two passes that together cover every table, nothing is deferred at the end and the
    frozen table is never in a deferred or structural list."""
    run, fetched = _setup(tmp_path, monkeypatch, _cat("f/A.px", "f/Z.px", "f/C.px"),
                          {"ICE:S:f:Z.px": ("LEAF_REUSED", EV)})
    r1 = run(_DL(after=1))
    assert r1.status == "partial" and "Z.px" not in r1.error and "1 deferred by budget" in r1.error, r1.error
    r2 = run(_DL())
    assert r2.status in ("ok", "no_change") and not (r2.error or "").count("deferred"), r2.error
    assert fetched == ["S/f/A.px", "S/f/C.px", "S/f/A.px"], fetched


# ---- 5. MOVED needs identity (planted trees) -----------------------------------------------------------------------
class _R:
    def __init__(self, status, body=None):
        self.status_code, self._body = status, body

    def json(self):
        return self._body


def _t(i, text):
    return {"id": i, "type": "t", "text": text, "updated": "2026-12-01T09:00:00"}


def _l(i):
    return {"id": i, "type": "l", "text": i}


def _lif_tree(base, texts):
    """Samfelag/lifskjor/3_fjarhagsstada/{1_einstaklingar, 2_heimili, 3_annad} as the probe of 2026-12-03 saw it."""
    return {
        f"{base}/": [{"dbid": "Samfelag", "text": "Samfelag"}],
        f"{base}/Samfelag/": [_l("lifskjor")],
        f"{base}/Samfelag/lifskjor/": [_l("3_fjarhagsstada")],
        f"{base}/Samfelag/lifskjor/3_fjarhagsstada/": [_l("1_einstaklingar"), _l("2_heimili")],
        f"{base}/Samfelag/lifskjor/3_fjarhagsstada/1_einstaklingar/": [_t("LIF01130.px", "x")],
        f"{base}/Samfelag/lifskjor/3_fjarhagsstada/2_heimili/": [_t(k, v) for k, v in texts.items()],
    }


HH = "Number, size and type of Icelandic households 2004-2026"                      # probe g1 / g4
POV = "At-risk-of-poverty rate among individuals 25 years and older by sex and education 2004-2023"
THR_OLD = "At-risk-of-poverty threshold and median equivalised disposable income 2004-2023"
THR_NEW = "At-risk-of-poverty threshold and median equivalised disposable income 2004-2026"   # probe g1 / g6


class _Sess:
    def __init__(self, tree, metas=None):
        self.tree, self.metas, self.asked = tree, dict(metas or {}), []

    def get(self, url, timeout=None):
        self.asked.append(url)
        if url in self.tree:
            return _R(200, self.tree[url])
        if url in self.metas:
            return _R(200, self.metas[url])
        return _R(400, {"error": "Bad request"})


def _sess(texts, metas=None):
    return _Sess({**_lif_tree(EN, texts), **_lif_tree(IS, {k: "is" for k in texts})}, metas)


def _missing(sess, path, title=None, dims=None):
    db = "Samfelag"
    sess._hagstofa_withdrawn = {}
    sess._hagstofa_ident = {f"{db}/{path}": {"title": title, "dims": dims}}
    return H._missing_verdict(sess, db, path, B), sess._hagstofa_withdrawn.get(f"{db}/{path}")


def test_lif01131_leaf_reused_is_structural_leaf_reused(capsys):
    """Planted LIF01131: its old path 400s, its leaf names the households table under 2_heimili."""
    out, v = _missing(_sess({"LIF01131.px": HH}), "lifskjor/3_fjarhagsstada/1_einstaklingar/LIF01131.px", POV)
    assert out == ([], "structural")
    assert v["verdict"] == "moved" and v["rule"] == H.MOVED_RULE and v["identity"].startswith("differs: "), v
    assert "MOVED? leaf reused?" in capsys.readouterr().out


def test_lif01151_stays_moved_same_title_after_the_year_range_is_stripped(capsys):
    out, v = _missing(_sess({"LIF01151.px": THR_NEW}), "lifskjor/3_fjarhagsstada/3_annad/LIF01151.px", THR_OLD)
    assert out == ([], "structural")
    assert v["identity"].startswith("same: title"), v
    printed = capsys.readouterr().out
    assert ": MOVED by the publisher to Samfelag/lifskjor/3_fjarhagsstada/2_heimili/LIF01151.px" in printed
    assert "leaf reused" not in printed


def test_fyr02103_stays_moved():
    texts = {"FYR02103.px": "New registrations of limited liability companies by field of activity and region "
                            "2008-2023"}                                   # probe g7 (9_eldraefni listing)
    out, v = _missing(_sess(texts), "lifskjor/3_fjarhagsstada/9_x/FYR02103.px",
                      "New registrations of limited liability companies by field of activity and region 2008-2023")
    assert out == ([], "structural") and v["identity"].startswith("same: title"), v


def test_no_title_and_no_dimension_names_is_unknown_and_reads_leaf_reused():
    out, v = _missing(_sess({"LIF01131.px": HH}), "lifskjor/3_fjarhagsstada/1_einstaklingar/LIF01131.px")
    assert out == ([], "structural") and v["identity"].startswith("unknown"), v
    assert H._moved_words(v["identity"]).startswith("MOVED? leaf reused?")


@pytest.mark.parametrize("live_dims,want", [(["Kyn", "Menntun"], "same"), (["Viðmið", "Eining"], "differs")])
def test_without_a_title_the_dimension_names_decide(live_dims, want):
    meta = {"variables": [{"code": c, "values": ["0"], "valueTexts": ["x"]} for c in live_dims]
            + [{"code": "Ár", "values": ["2024"], "valueTexts": ["2024"], "time": True}]}
    url = f"{EN}/Samfelag/lifskjor/3_fjarhagsstada/2_heimili/LIF01131.px/"
    sess = _sess({"LIF01131.px": ""}, metas={url: meta})
    out, v = _missing(sess, "lifskjor/3_fjarhagsstada/1_einstaklingar/LIF01131.px", None, ["Kyn", "Menntun"])
    assert out == ([], "structural") and v["identity"].startswith(want), v
    assert url in sess.asked


def test_a_cached_old_rule_moved_verdict_for_lif01131_is_rechecked_to_leaf_reused():
    me = "Samfelag/lifskjor/3_fjarhagsstada/1_einstaklingar/LIF01131.px"
    sess = _sess({"LIF01131.px": HH})
    sess._hagstofa_withdrawn = {me: {"verdict": "moved", "to": ["Samfelag/lifskjor/3_fjarhagsstada/2_heimili/"
                                                                "LIF01131.px"], "date": dt.date.today().isoformat()}}
    sess._hagstofa_ident = {me: {"title": POV, "dims": None}}
    assert H._missing_verdict(sess, "Samfelag", me.split("/", 1)[1], B) == ([], "structural")
    v = sess._hagstofa_withdrawn[me]
    assert v["rule"] == H.MOVED_RULE and v["identity"].startswith("differs"), v


def test_update_passes_the_catalogue_title_to_the_identity_check(tmp_path, monkeypatch, capsys):
    """End to end through update(): LIF01131 NOT frozen -> fetched -> 400 -> tree search -> 'leaf reused?'."""
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(H.config, "source_dir", lambda s: str(tmp_path))
    monkeypatch.setattr(H, "FROZEN", {})
    path = "lifskjor/3_fjarhagsstada/1_einstaklingar/LIF01131.px"
    monkeypatch.setattr(H, "_load_catalog", lambda: [{"db": "Samfelag", "path": path, "id": "LIF01131.px",
                                                     "text": POV}])
    pq.write_table(pa.table({"series_key": [f"ICE:Samfelag:{path.replace('/', ':')}:Kyn=0"],
                             "obs_date": pa.array([dt.date(2023, 12, 31)]), "value": [1.0]}),
                   str(tmp_path / "Samfelag.parquet"))
    monkeypatch.setattr(H, "_session", lambda: _sess({"LIF01131.px": HH}))
    with pytest.raises(H.DefinitiveError):
        H.update(types.SimpleNamespace(config={}, key="hagstofa/_all"), None)
    saved = json.loads((tmp_path / H.WITHDRAWN_FILE).read_text())
    v = saved[f"Samfelag/{path}"]
    assert v["identity"].startswith("differs: catalogue title 'At-risk-of-poverty"), v
    assert "leaf reused?" in capsys.readouterr().out


def test_with_the_shipped_list_lif01131_is_frozen_and_never_asked(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(H.config, "source_dir", lambda s: str(tmp_path))
    path = "lifskjor/3_fjarhagsstada/1_einstaklingar/LIF01131.px"
    monkeypatch.setattr(H, "_load_catalog", lambda: [{"db": "Samfelag", "path": path, "id": "LIF01131.px",
                                                     "text": POV}])
    pq.write_table(pa.table({"series_key": [f"ICE:Samfelag:{path.replace('/', ':')}:Kyn=0"],
                             "obs_date": pa.array([dt.date(2023, 12, 31)]), "value": [1.0]}),
                   str(tmp_path / "Samfelag.parquet"))
    sess = _sess({"LIF01131.px": HH})
    monkeypatch.setattr(H, "_session", lambda: sess)
    res = H.update(types.SimpleNamespace(config={}, key="hagstofa/_all"), None)
    assert res.status in ("ok", "no_change") and sess.asked == [], (res.status, res.error, sess.asked)
    assert f"{path}: frozen: LEAF_REUSED" in capsys.readouterr().out


# ---- the title normaliser -------------------------------------------------------------------------------------------
@pytest.mark.parametrize("a,b,eq", [
    (THR_OLD, THR_NEW, True),
    ("Gini coefficient and quintile share ratio 2004-2022", "Gini coefficient and quintile share ratio 2004-2026",
     True),
    ("Meat production by months from 2012", "Meat production by months from 2012", True),
    ("Catch by species, January 2010 - October 2026", "Catch by species, January 2010 - November 2026", True),
    ("Catch by species", "Catch by vessel", False),
    (POV, HH, False),
    ("", "", True),
])
def test_norm_title(a, b, eq):
    assert (H._norm_title(a) == H._norm_title(b)) is eq


def test_norm_title_empty_is_empty():
    assert H._norm_title(None) == "" and H._norm_title("  ") == "" and H._norm_title("2004-2026") == ""
