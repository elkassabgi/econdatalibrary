"""B25 (T0 plan, (b3)): tools/selfhost/level_proof.py. The seven planted controls of the plan, then L2, rule U and more."""
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools", "selfhost")]
import _level_fake as F  # noqa: E402
import ahead_list as A  # noqa: E402
import level_proof as P  # noqa: E402
import levelkit as K  # noqa: E402

AFTER, RUN, BEFORE = "2026-12-10T00:00:00Z", "2026-12-10T01:00:00Z", "2026-12-09T01:00:00Z"
REV = ["r", 3, 3, "fl", "fr", "2026-12-01T00:00:00Z"]
LM = int(F.T0.timestamp()) * 10**9


class Env(F.World):
    """cc = in the content set; ll = run_location local. Each has one file, base."""

    def __init__(self, tmp):
        super().__init__(tmp, [{"store": "cc", "content_set": True, "reason": ""},
                               {"store": "ll", "content_set": False, "reason": "run_location: local"}])
        self.decided, self.why, self.folders = [], [], ["footer", "content"]
        self.side = {"mode": "verify", "listing_utc": RUN, "differences": [], "copy": {"k": "equal"},
                     "names_withheld": False, "lane": {"1": "equal", "2": "equal", "3": "equal"}}
        self.top = {"utc": RUN, "top": ["clean_full/"], "unknown": [], "unsigned": [], "not_empty": [], "carried": {}, "pass": True}
        self.put("cc", "base")
        self.put("ll", "base")
        self.runs()

    def runs(self, store=None, revised=(), names=(), **lists):
        """New runs of both stores for the files that are there now; the lists are for `store`. The files of `names`
        and of the lists are made first."""
        for n in [*names, *(x[0] for k in lists.values() for x in k if not isinstance(x, str)),
                  *(x[0] for x in revised)]:
            if n not in self.files["clean_full", store]["local"]:
                self.put(store, n)
        for st in ("cc", "ll"):
            self.run("footer", st, **(lists if st == store else {}))
        x = store == "cc"
        self.run("content", "cc", content=True, revised=list(revised) if x else [], **(lists if x else {}))

    def decide(self, kind, row, decision="keep-local", store="cc", root="clean_full"):
        f = self.files.get((root, store), {"local": {}, "r2": {}})
        n = row[0]
        v = (root, *f["local"][n], f["r2"][n][1]) if n in f["local"] and n in f["r2"] else (root, 1, 1, "e1")
        self.decided.append({**A._row(store, kind, *row, version=v), "decision": decision, "reason": "why",
                             "signed_by": "me", "signed_utc": AFTER})

    def reason(self, kind, store, name="*"):
        self.why.append({"kind": kind, "store": store, "name": name, "reason": "why", "signed_by": "me"})

    def proof(self, *extra, start="2026-12-10T02:00:00Z"):
        p = {n: str(self.t / n) for n in ("decisions.tsv", "reasons.tsv", "verify.json", "proof.json", "top.json")}
        self.save()
        self.listed(start=start, utc=start)
        K.write_tsv(p["decisions.tsv"], A.COLS, self.decided)
        K.write_json(p["decisions.tsv"] + ".receipt.json", {"evidence": A.evidence(self.decided)})
        K.write_tsv(p["reasons.tsv"], ("kind", "store", "name", "reason", "signed_by"), self.why)
        K.write_json(p["verify.json"], self.side)
        if self.top:
            K.write_json(p["top.json"], self.top)
        runs = [x for f in self.folders for x in ("--runs", str(self.t / f))]
        return P.main(["--sources", self.src, "--scan", self.scan, "--econ-repo", self.repo, *runs, "--decisions",
                       p["decisions.tsv"], "--reasons", p["reasons.tsv"], "--sidecars", p["verify.json"],
                       "--prefixes", p["top.json"], "--after",
                       AFTER, "--out", p["proof.json"], *extra])

    def problems(self, store):
        return " | ".join(K.read_json(str(self.t / "proof.json"))["stores"][store]["problems"])


@pytest.fixture
def env(tmp_path):
    return Env(tmp_path)


@pytest.mark.parametrize("top", [None, {"unknown": ["_superseded/"], "pass": False}, {"unsigned": ["_backup/"]},
                                 {"utc": "2026-01-01T00:00:00Z"}, {"pass": False}])
def test_a_folder_of_R2_that_no_list_names_is_not_level(env, top):
    env.top = top and {**env.top, **top}
    assert env.proof() == 1
    assert any("prefixes" in g for g in K.read_json(str(env.t / "proof.json"))["general"])


# ---- the seven planted controls of (b3) ------------------------------------------------------------------------

def test_1_a_clean_store_passes(env, capsys):
    assert env.proof() == 0 and "LEVEL: 2 of 2" in capsys.readouterr().out


def test_2_a_store_with_exactly_the_signed_rows_passes(env):
    env.runs("cc", ahead=[["a/x", 10, 8]], revised=[REV])
    env.decide("ahead", ("a/x", 10, 8))
    env.decide("revised", REV[:5])
    assert env.proof() == 0


def test_3_an_unsigned_ahead_row_fails(env):
    env.runs("cc", ahead=[["a/x", 10, 8]])
    assert env.proof() == 1


def test_4_an_unsigned_revised_row_fails(env):
    env.runs("cc", revised=[REV])
    assert env.proof() == 1


def test_5_a_content_JSON_with_no_revised_key_fails(env):
    env.run("content", "cc", content=True, drop="revised")
    assert env.proof() == 1 and "no key `revised`" in env.problems("cc")


def test_6_an_unchecked_store_with_no_reason_fails(env):
    del env.files["clean_full", "ll"]
    os.remove(os.path.join(env.data, "clean_full", "ll", "base.parquet"))
    assert env.proof() == 1
    env.reason("unchecked", "ll")
    assert env.proof() == 0
    env.put("ll", "cloud", local=None)
    assert env.proof() == 0                                                      # on R2 only: the same reason
    env.decide("ahead", ("a", 1, 0), store="ll")
    assert env.proof() == 1


def test_7_an_unexplained_local_only_row_of_a_content_set_store_fails(env):
    env.put("cc", "gone", r2=None)
    env.put("ll", "mine", r2=None)                                               # counted only: local is the writer
    assert env.proof() == 1
    env.reason("local_only", "cc", "gone")
    assert env.proof() == 0
    assert K.read_json(str(env.t / "proof.json"))["stores"]["ll"]["local_only"] == 1


# ---- K6: the crawler stores -------------------------------------------------------------------------------------------

@pytest.fixture
def crawl(env):
    """istat: base is newer here (as each file of put), its footer answer is `same`."""
    env.stores.append({"store": "istat", "content_set": False, "reason": "run_location: local"})
    env.runs()                                                                   # the source list is another one now
    env.put("istat", "base")
    env.run("footer", "istat")
    env.folders.append("named")
    env.run("named", "istat", asked={"base": "content"})
    env.reason("content_out", "istat")
    return env


def test_K6_run_location_local_is_no_reason_for_a_crawler_store(crawl):
    assert crawl.proof() == 0
    crawl.why.clear()
    assert crawl.proof() == 1 and "no reason" in crawl.problems("istat") and not crawl.problems("ll")


def test_K6_equal_counts_and_dates_do_not_pass_a_file_that_is_newer_here(crawl):
    crawl.run("named", "istat", asked={"base": "footer"})
    assert crawl.proof() == 1 and "only the footer was compared" in crawl.problems("istat")
    crawl.run("named", "istat", asked={"base": "content"}, revised=[["base", *REV[1:]]])
    assert crawl.proof() == 1 and "no signed decision" in crawl.problems("istat")
    crawl.decide("revised", ["base", *REV[1:5]], store="istat")
    assert crawl.proof() == 0


def test_K6_a_file_that_is_only_here_needs_the_signed_row_of_its_version(crawl):
    crawl.put("istat", "new", r2=None)
    assert crawl.proof() == 1 and "local_only new: no signed decision" in crawl.problems("istat")
    crawl.reason("local_only", "istat", "new")
    assert crawl.proof() == 1 and "no signed decision" in crawl.problems("istat")
    crawl.why.pop()
    v = ("clean_full", *crawl.files["clean_full", "istat"]["local"]["new"], "")
    for decision, ver, rc in (("keep-local", v, 0), ("take-r2", v, 1), ("keep-local", (*v[:2], v[2] + 1, ""), 1),
                              ("keep-local", (v[0], 1, v[2], ""), 1)):
        crawl.decided = [{**A._row("istat", "local_only", "new", version=ver), "decision": decision, "reason": "why",
                          "signed_by": "me", "signed_utc": AFTER}]
        assert crawl.proof() == rc, (decision, ver)
    crawl.decided = [{**A._row("istat", "local_only", "gone", version=v), "decision": "keep-local", "reason": "why",
                      "signed_by": "me", "signed_utc": AFTER}]
    assert crawl.proof() == 1 and "no longer local_only" in crawl.problems("istat")


def test_K6_a_crawler_store_of_the_content_set_needs_the_signed_row_too(crawl):
    crawl.stores[-1].update(content_set=True, reason="")
    crawl.runs()
    crawl.run("footer", "istat")
    crawl.run("named", "istat", asked={"base": "content"})
    crawl.put("istat", "new", r2=None)
    crawl.reason("local_only", "istat", "new")                                   # a reason is enough only in another store
    assert crawl.proof() == 1 and "local_only new: no signed decision" in crawl.problems("istat")


def test_K6_a_local_only_decision_in_another_store_is_not_accepted(env):
    env.put("ll", "mine", r2=None)
    env.decided = [{**A._row("ll", "local_only", "mine", version=("clean_full", 5, LM, "")), "decision": "keep-local",
                    "reason": "why", "signed_by": "me", "signed_utc": AFTER}]
    assert env.proof() == 1 and "not judged" in env.problems("ll")


# ---- L2, K4 and K5: a file of a store outside the content set -----------------------------------------------------

def test_L2_a_newer_file_on_r2_in_a_local_store(env):
    env.put("ll", "r", r2_dt=60.0)
    env.runs()
    assert env.proof() == 1 and "only the footer was compared" in env.problems("ll")
    env.folders.append("named")
    env.run("named", "ll", asked={"r": "content"})
    assert env.proof() == 0                                                      # the content is equal
    env.run("named", "ll", asked={"r": "content"}, revised=[REV])
    assert env.proof() == 1 and "no signed decision" in env.problems("ll")
    env.decide("revised", REV[:5], store="ll")
    assert env.proof() == 0
    env.decided.clear()
    env.decide("revised", REV[:5], "take-r2", store="ll")
    assert env.proof() == 1


def test_K5_a_file_that_md5_cannot_judge(env):
    env.put("ll", "big", local=b"local", r2=5)
    env.md5("ll", "big", None)
    env.runs()
    assert env.proof() == 1
    env.folders.append("named")
    env.run("named", "ll", asked={"big": "content"}, errors=[["big", "content R2 X"]])
    assert env.proof() == 1
    env.run("named", "ll", asked={"big": "content"})
    assert env.proof() == 0


def test_the_second_root_of_a_store_is_judged_too(env):
    env.put("cc", "base", root="clean_grouped")
    env.runs()
    assert env.proof() == 1 and "clean_grouped:base: no content answer" in env.problems("cc")
    env.folders.insert(0, "named")
    env.run("named", "cc", root="clean_grouped", asked={"base": "content"})
    assert env.proof() == 0


# ---- rule E1: equal bytes stand for the footer in the second root -----------------------------------------------

IN_ROUND = (K.parse_utc("2026-12-10T02:00:01Z").timestamp(),)


@pytest.fixture
def two(env):
    """eurostat has one file in each root; the first root has its footer answer."""
    env.stores.append({"store": "eurostat", "content_set": False, "reason": "why"})
    env.save()
    env.put("eurostat", "a")
    env.put("eurostat", "g", root="clean_grouped", r2=5)
    env.runs()
    env.run("footer", "eurostat")
    return env


def test_E1_an_equal_file_of_the_second_root_that_was_read_in_the_round_needs_no_footer(two, capsys):
    assert two.proof() == 1 and "clean_grouped:g: no " in two.problems("eurostat")
    two.md5("eurostat", "g", True, "clean_grouped", IN_ROUND)
    assert two.proof() == 0
    assert "no footer (rule E1): clean_grouped/eurostat 1" in capsys.readouterr().out
    s = K.read_json(str(two.t / "proof.json"))["stores"]["eurostat"]
    assert s["equal_by_md5_no_footer"] == {"clean_grouped": 1} and s["level"] == 2


@pytest.mark.parametrize("says,read", [
    (True, ()), (True, (K.parse_utc("2026-12-10T01:59:59Z").timestamp(),)), (True, (None,)),
    (False, IN_ROUND), (None, IN_ROUND)])
def test_E1_an_older_reading_other_bytes_and_no_part_size_all_fail(two, says, read):
    two.md5("eurostat", "g", says, "clean_grouped", read)
    assert two.proof() == 1 and "clean_grouped:g: no " in two.problems("eurostat")


def test_E1_the_reading_must_be_for_this_version(two):
    two.md5("eurostat", "g", True, "clean_grouped", IN_ROUND)
    two.md5s["clean_grouped", "eurostat"]["g"][1] += 1
    assert two.proof() == 1


def test_E1_is_only_for_the_named_folders(two):
    two.put("eurostat", "b", r2=5)                                               # the first root: the footer is a must
    two.md5("eurostat", "g", True, "clean_grouped", IN_ROUND)
    two.md5("eurostat", "b", True, read=IN_ROUND)
    assert two.proof() == 1 and " b: no footer answer" in " " + two.problems("eurostat")
    two.run("footer", "eurostat")
    assert two.proof() == 0
    two.put("cc", "x", root="clean_grouped", r2=5)                               # a second root that is not named
    two.md5("cc", "x", True, "clean_grouped", IN_ROUND)
    assert two.proof() == 1 and "clean_grouped:x: no footer answer" in two.problems("cc")


# ---- rule U: baseline + unchanged ---------------------------------------------------------------------------------

def test_U_an_old_content_answer_is_good_and_an_old_footer_answer_is_not(env):
    env.run("content", "cc", content=True, start=BEFORE)
    assert env.proof() == 0
    env.run("footer", "cc", start=BEFORE)
    assert env.proof() == 1 and "older than --after" in env.problems("cc")


@pytest.mark.parametrize("change", ["size", "time", "etag", "code", "during"])
def test_U_the_baseline_is_not_good_for_another_version_or_other_code(env, change):
    env.run("content", "cc", content=True, start=BEFORE, versions={} if change == "during" else None)
    if change == "code":
        with open(os.path.join(env.repo, "core", "derive_csv.py"), "a") as f:
            f.write("#")
    elif change != "during":
        env.put("cc", "base", **{"size": {"local": b"another size"}, "time": {"ns": LM + 100}, "etag": {"etag": "e2"}}[change])
    env.run("footer", "cc")
    env.run("footer", "ll")
    assert env.proof() == 1
    why = {"code": "comparing code", "during": "written during"}.get(change, "another version")
    assert f"base: no content answer: " in env.problems("cc") and why in env.problems("cc")
    env.run("hold", "cc", asked={"base": "content"})
    env.folders.insert(0, "hold")
    assert env.proof() == 0


def test_a_file_that_was_pulled_is_level_by_its_md5(env):
    env.put("cc", "base", local=b"local", r2=5)
    env.md5("cc", "base", True)
    env.run("footer", "cc")
    assert env.proof() == 0
    env.md5s["clean_full", "cc"]["base"][3] = False
    assert env.proof() == 1


# ---- more faults -----------------------------------------------------------------------------------------------

@pytest.mark.parametrize("fault", ["behind", "errors", "r2_only"])
@pytest.mark.parametrize("store", ["cc", "ll"])
def test_behind_errors_and_unexplained_r2_only(env, store, fault):
    if fault == "r2_only":
        env.put(store, "x", local=None)
    else:
        env.runs(store, **{fault: [["x", 1, 2] if fault == "behind" else ["x", "R2 E"]]})
    assert env.proof() == 1 and "x" in env.problems(store)
    if fault == "r2_only":
        env.reason("r2_only", store, "x")
        assert env.proof() == 0


@pytest.mark.parametrize("decision,found,ok", [
    ("keep-local", ["a", 10, 8], True), ("keep-local", ["a", 11, 8], False), ("keep-local", ["a", 10, 9], False),
    ("merge", ["a", 12, 8], True), ("merge", ["a", 9, 8], False), ("merge", ["a", 12, 9], False),
    ("take-r2", ["a", 10, 8], False), ("keep-local", None, False), ("merge", None, False), ("take-r2", None, True)])
def test_ahead_must_be_exactly_the_signed_rows(env, decision, found, ok):
    env.runs("ll", names=["a"], ahead=[found] if found else [])
    env.decide("ahead", ("a", 10, 8), decision, store="ll")
    assert env.proof() == (0 if ok else 1)


@pytest.mark.parametrize("decision,change,ok", [
    ("keep-local", {"ns": LM + 100}, False), ("keep-local", {"local": b"other"}, True), ("keep-local", {"etag": "e2"}, False),
    ("merge", {"local": b"merged file"}, True), ("merge", {"etag": "e2"}, False)])
def test_N3_a_signature_is_for_one_version_also_with_equal_row_counts(env, decision, change, ok):
    env.runs("ll", ahead=[["a", 10, 8]])
    env.decide("ahead", ("a", 10, 8), decision, store="ll")
    env.put("ll", "a", **change)
    env.run("footer", "ll", ahead=[["a", 10, 8]])
    assert env.proof() == (0 if ok else 1)          # five other bytes with the old time: the named limit of rule U


def test_a_revised_file_with_another_fingerprint_is_not_the_signed_one(env):
    env.runs("cc", revised=[REV])
    env.decide("revised", (*REV[:3], "fl", "another"))
    assert env.proof() == 1


def test_an_unjudged_decision_row_fails(env):
    env.decided.append(A._row("ll", "unjudged", "*"))
    assert env.proof() == 1


@pytest.mark.parametrize("store,folder", [("cc", "footer"), ("ll", "footer"), ("cc", "content")])
@pytest.mark.parametrize("fault", ["absent", "failed", "edited", "cut", "other", "unchecked", "other root"])
def test_a_run_that_is_not_proven_fails(env, store, folder, fault):
    if (store, folder) == ("cc", "footer"):
        env.run("content", "cc", content=True, start=BEFORE)     # else the new content run is a footer answer too
    base, kw = str(env.t / folder / store), {"content": folder == "content"}
    if fault == "absent":
        os.remove(base + ".receipt.json")
    elif fault in ("failed", "unchecked"):
        env.run(folder, store, state=fault, **kw)
    elif fault == "edited":
        with open(base + ".json", "a") as f:
            f.write(" ")
    elif fault == "cut":
        env.run(folder, store, drop="local_only", **kw)
    elif fault == "other root":
        env.run(folder, store, **kw)
        K.write_json(base + ".json", {**K.read_json(base + ".json"), "root": "clean_grouped"})
        K.write_json(base + ".receipt.json", {**K.read_json(base + ".receipt.json"),
                                              "json_sha256": K.sha256_file(base + ".json")})
    else:
        env.run(folder, store, source="zz", **kw)
    assert env.proof() == 1


def test_a_footer_run_in_the_content_folder_is_not_a_content_run(env):
    env.run("content", "cc", content=False)
    assert env.proof() == 1


def test_the_scan_must_be_new_and_whole(env):
    assert env.proof(start="2026-12-09T23:59:59Z") == 1
    assert env.proof() == 0
    env.put("nobody", "z")                                                       # a store that the source list lacks
    assert env.proof() == 1


@pytest.mark.parametrize("how", ["bad", "errors"])
def test_a_store_that_the_scan_did_not_list_fails(env, how):
    real = env.listed
    env.listed = lambda **kw: real(**{how: ["clean_full/ll"]}, **kw)
    assert env.proof() == 1 and "no good listing" in env.problems("ll")


def test_the_signer_sees_the_carried_notes(env, capsys):
    note = {"key": "_aqueduct/unrecorded/x__y.jsonl", "source": "x", "case": "after-s0", "md5": "0", "copy": "F:/s/x", "signed_by": "me"}
    env.top["carried"] = {note["key"]: note}
    env.proof()
    assert "CARRIED  _aqueduct/unrecorded/x__y.jsonl (x, after-s0)" in capsys.readouterr().out
    assert K.read_json(str(env.t / "proof.json"))["carried_notes"] == [note]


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


def test_N2_withheld_names_in_the_sidecar_receipt_need_the_review(env):
    env.side["names_withheld"] = True
    assert env.proof() == 1 and env.proof("--withheld-reviewed") == 0
    del env.side["names_withheld"]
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
    env.put("ll", "x", local=None)
    env.reason("r2_only", "ll", "x")
    env.why[0].update(change)
    assert env.proof() == 2
