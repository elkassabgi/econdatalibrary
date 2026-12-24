"""B25 (T0 plan, (b3)): tools/selfhost/level_proof.py. The seven planted controls of the plan, then more faults."""
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tools", "selfhost")]
import ahead_list as A  # noqa: E402
import level_proof as P  # noqa: E402
import levelkit as K  # noqa: E402

AFTER, RUN = "2026-12-10T00:00:00Z", "2026-12-10T01:00:00Z"
REV = ["r", 3, 3, "fl", "fr", "2026-12-01T00:00:00Z"]


class Env:
    """cc = in the content set; ll = run_location local."""
    def __init__(self, tmp):
        self.t = tmp
        self.f, self.c = str(tmp / "footer"), str(tmp / "content")
        os.makedirs(self.f)
        os.makedirs(self.c)
        self.stores = [{"store": "cc", "content_set": True, "reason": ""},
                       {"store": "ll", "content_set": False, "reason": "run_location: local"}]
        self.withheld, self.decided, self.why = False, [], []
        self.side = {"mode": "verify", "listing_utc": RUN, "differences": [], "copy": {"k": "equal"},
                     "lane": {"1": "equal", "2": "equal", "3": "equal"}}
        self.run("cc")
        self.run("ll")
        self.run("cc", content=True, revised=[])

    def run(self, store, content=False, state="done", start=RUN, drop=None, **lists):
        folder = self.c if content else self.f
        js = os.path.join(folder, store + ".json")
        r = {"store": store, "content": content, "state": state, "start_utc": start}
        if state == "done":
            d = {"source": store, "root": "clean_full", "same": 4, "behind": [], "ahead": [], "r2_only": [],
                 "local_only": [], "errors": [], **lists}
            d.pop(drop, None)
            K.write_json(js, d)
            r["json_sha256"] = K.sha256_file(js)
        elif os.path.exists(js):
            os.remove(js)
        K.write_json(os.path.join(folder, store + ".receipt.json"), r)

    def both(self, store, revised=(), **lists):
        self.run(store, **lists)
        self.run(store, content=True, revised=list(revised), **lists)

    def decide(self, kind, row, decision="keep-local", store="cc"):
        self.decided.append({**A._row(store, kind, *row), "decision": decision, "reason": "why", "signed_by": "me",
                             "signed_utc": AFTER})

    def reason(self, kind, store, name="*"):
        self.why.append({"kind": kind, "store": store, "name": name, "reason": "why", "signed_by": "me"})

    def proof(self, *extra):
        p = {n: str(self.t / n) for n in ("sources.json", "decisions.tsv", "reasons.tsv", "verify.json", "proof.json")}
        K.write_json(p["sources.json"], {"stores": self.stores, "names_withheld": self.withheld})
        K.write_tsv(p["decisions.tsv"], A.COLS, self.decided)
        K.write_json(p["decisions.tsv"] + ".receipt.json", {"evidence": A.evidence(self.decided)})
        K.write_tsv(p["reasons.tsv"], ("kind", "store", "name", "reason", "signed_by"), self.why)
        K.write_json(p["verify.json"], self.side)
        return P.main(["--sources", p["sources.json"], "--footer", self.f, "--content", self.c, "--decisions",
                       p["decisions.tsv"], "--reasons", p["reasons.tsv"], "--sidecars", p["verify.json"], "--after",
                       AFTER, "--out", p["proof.json"], *extra])


@pytest.fixture
def env(tmp_path):
    return Env(tmp_path)


# ---- the seven planted controls of (b3) ------------------------------------------------------------------------

def test_1_a_clean_store_passes(env, capsys):
    assert env.proof() == 0 and "LEVEL: 2 of 2" in capsys.readouterr().out


def test_2_a_store_with_exactly_the_signed_rows_passes(env):
    env.both("cc", ahead=[["a/x", 10, 8]], revised=[REV])
    env.decide("ahead", ("a/x", 10, 8))
    env.decide("revised", REV[:5])
    assert env.proof() == 0


def test_3_an_unsigned_ahead_row_fails(env):
    env.both("cc", ahead=[["a/x", 10, 8]])
    assert env.proof() == 1


def test_4_an_unsigned_revised_row_fails(env):
    env.both("cc", revised=[REV])
    assert env.proof() == 1


def test_5_a_content_JSON_with_no_revised_key_fails(env, capsys):
    env.run("cc", content=True, drop="revised")
    assert env.proof() == 1 and "no key `revised`" in capsys.readouterr().out


def test_6_an_unchecked_store_with_no_reason_fails(env):
    env.run("ll", state="unchecked")
    assert env.proof() == 1
    env.reason("unchecked", "ll")
    assert env.proof() == 0


def test_7_an_unexplained_local_only_row_of_a_content_set_store_fails(env):
    env.both("cc", local_only=["gone"])
    env.run("ll", local_only=["mine"])                           # counted only: local is the writer
    assert env.proof() == 1
    env.reason("local_only", "cc", "gone")
    assert env.proof() == 0
    assert K.read_json(str(env.t / "proof.json"))["stores"]["ll"]["local_only"] == 1


# ---- more faults -----------------------------------------------------------------------------------------------

@pytest.mark.parametrize("lists", [{"behind": [["x", 1, 2]]}, {"errors": [["x", "R2 E"]]}, {"r2_only": ["x"]}])
@pytest.mark.parametrize("store", ["cc", "ll"])
def test_behind_errors_and_unexplained_r2_only(env, store, lists):
    env.both(store, **lists) if store == "cc" else env.run(store, **lists)
    assert env.proof() == 1
    if "r2_only" in lists:
        env.reason("r2_only", store, "x")
        assert env.proof() == 0


@pytest.mark.parametrize("decision,found,ok", [
    ("keep-local", ["a", 10, 8], True), ("keep-local", ["a", 11, 8], False), ("keep-local", ["a", 10, 9], False),
    ("merge", ["a", 12, 8], True), ("merge", ["a", 9, 8], False), ("merge", ["a", 12, 9], False),
    ("take-r2", ["a", 10, 8], False), ("keep-local", None, False), ("merge", None, False), ("take-r2", None, True)])
def test_ahead_must_be_exactly_the_signed_rows(env, decision, found, ok):
    env.run("ll", ahead=[found] if found else [])
    env.decide("ahead", ("a", 10, 8), decision, store="ll")
    assert env.proof() == (0 if ok else 1)


def test_a_revised_file_with_another_fingerprint_is_not_the_signed_one(env):
    env.both("cc", revised=[REV])
    env.decide("revised", (*REV[:3], "fl", "another"))
    assert env.proof() == 1


def test_an_unjudged_decision_row_fails(env):
    env.decided.append(A._row("ll", "unjudged", "*"))
    assert env.proof() == 1


@pytest.mark.parametrize("store,content", [("cc", False), ("ll", False), ("cc", True)])
@pytest.mark.parametrize("fault", ["absent", "old", "failed", "failed with a JSON", "edited", "cut", "other", "unchecked with a JSON"])
def test_a_run_that_is_not_proven_fails(env, store, content, fault):
    folder = env.c if content else env.f
    js, rc = (os.path.join(folder, store + e) for e in (".json", ".receipt.json"))
    lists = {"revised": []} if content else {}
    if fault == "absent":
        os.remove(rc)
    elif fault == "old":
        env.run(store, content, start="2026-12-09T23:59:59Z", **lists)
    elif fault == "failed":
        env.run(store, content, state="failed")
    elif fault == "failed with a JSON":
        K.write_json(rc, {**K.read_json(rc), "state": "failed"})
    elif fault == "edited":
        with open(js, "a") as f:
            f.write(" ")
    elif fault == "cut":
        env.run(store, content, drop="local_only", **lists)
    elif fault == "other":
        env.run(store, content, source="zz", **lists)
    else:
        K.write_json(rc, {**K.read_json(rc), "state": "unchecked"})
    assert env.proof() == 1


def test_a_content_run_in_the_footer_place_is_not_accepted(env):
    r = os.path.join(env.c, "cc.receipt.json")
    K.write_json(r, {**K.read_json(r), "content": False})
    assert env.proof() == 1


def test_the_two_runs_must_agree(env):
    env.run("cc", ahead=[["a", 10, 8]])
    env.decide("ahead", ("a", 10, 8))
    assert env.proof() == 1


def test_a_store_outside_the_content_set_needs_a_reason(env):
    env.stores[1]["reason"] = ""
    assert env.proof() == 1
    env.reason("content_out", "ll")
    assert env.proof() == 0


@pytest.mark.parametrize("change", [
    {"mode": "apply"}, {"listing_utc": "2026-12-09T00:00:00Z"}, {"differences": [["k", "differs"]]}, {"copy": {}},
    {"lane": {}}, {"lane": {"1": "equal", "2": "equal", "3": "differs"}}, {"listing_utc": None}])
def test_the_sidecar_receipt(env, change):
    env.side.update(change)
    assert env.proof() == 1


def test_general_faults(env):
    env.reason("r2_only", "ll", "never")                                         # nothing used it
    assert env.proof() == 1
    env.why.clear()
    env.decide("ahead", ("a", 1, 0), "take-r2", store="nobody")
    assert env.proof() == 1
    env.decided.clear()
    env.withheld = True
    assert env.proof() == 1 and env.proof("--withheld-reviewed") == 0
    env.stores.append(env.stores[0])
    assert env.proof("--withheld-reviewed") == 1
    env.stores.clear()
    assert env.proof("--withheld-reviewed") == 1


@pytest.mark.parametrize("change", [{"kind": "zz"}, {"reason": ""}, {"signed_by": ""}, {"name": "*"}])
def test_a_reason_must_be_whole(env, change):
    env.run("ll", r2_only=["x"])
    env.reason("r2_only", "ll", "x")
    env.why[0].update(change)
    assert env.proof() == 2
