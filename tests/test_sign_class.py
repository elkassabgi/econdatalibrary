"""T26: tools/selfhost/sign_class.py. The seven controls of the plan (round 59) must each stop the step."""
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools", "selfhost")]
import levelkit as K  # noqa: E402
import sidecar_copy as S  # noqa: E402
import sign_class as C  # noqa: E402

STOP, LISTED = "2026-12-30T04:00:00Z", "2026-12-30T05:00:00Z"
GOOD = [("statcan", r"\d+\.done", "class"), ("statcan", r"_.*\.json", "single"),
        ("gus_dbw", r"_cache/meta_\d+\.json", "class")]


class Env:
    def __init__(self, tmp):
        self.t, self.data = tmp, str(tmp / "data")
        os.makedirs(tmp / "logs")
        for n in ("STOP_DISPATCH", "local_heavy.DONE"):
            (tmp / "logs" / n).write_text("")
        self.keys, self.extra, self.signed = {}, {}, []
        for k in ("clean_full/statcan/1.done", "clean_full/statcan/2.done", "clean_full/boe/a.done"):
            self.put(k)
        self.stopped()

    def p(self, n):
        return str(self.t / n)

    def put(self, key, body=b"x", **side):
        p = os.path.join(self.data, *key.split("/"))
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(body)
        self.keys[key] = p
        self.extra[key] = side

    def dry(self, name="plan", signed=None, listed=LISTED):
        """What the dry run of sidecar_copy.py leaves behind."""
        old = {r["key"]: r for r in K.read_tsv(self.p(signed), S.LINE)} if signed else {}
        rows = []
        for k, p in self.keys.items():
            r = {"key": k, "state": S.LOCAL_ONLY, "r2_etag": "", "local_md5": K.md5_file(p), "decision": "",
                 "local_size": os.path.getsize(p), "reason": "", "signed_by": "", **self.extra[k]}
            o = old.get(k)
            if o and o["local_md5"] == r["local_md5"] and o["signed_by"]:
                r.update({c: o[c] for c in ("decision", "reason", "signed_by")})
            rows.append(r)
        K.write_tsv(self.p(f"{name}.lines.tsv"), (*S.LINE, "state", "local_size"), rows)
        K.write_json(self.p(f"{name}.json"), {"listing_utc": listed})

    def make(self, keys, cls="L", decision="keep-local", name="plan"):
        K.write_tsv(self.p("keys.tsv"), ("key",), [{"key": k} for k in keys])
        return C.main(["make", "--lines", self.p(f"{name}.lines.tsv"), "--keys", self.p("keys.tsv"), "--class", cls,
                       "--decision", decision, "--reason", "why", "--data", self.data, "--out",
                       self.p(f"{cls}.list.tsv")])

    def sign(self, cls, file=None, cols=C.LIST, **kw):
        f = file or f"{cls}.list.tsv"
        self.signed = [r for r in self.signed if r["class"] != cls]
        self.signed.append({"class": cls, "list": f, "list_sha256": K.sha256_file(self.p(f)),
                            "rows": len(K.read_tsv(self.p(f), cols)), "limit": "", "signed_by": "me", **kw})
        K.write_tsv(self.p("signed.tsv"), C.SIGNED, self.signed)

    def patterns(self, rows=GOOD, limit=5):
        K.write_tsv(self.p("patterns.tsv"), C.PATTERN,
                    [dict(zip(C.PATTERN, (*r, "why"))) for r in rows])
        self.sign("PATTERNS", "patterns.tsv", C.PATTERN, limit=limit)

    def stopped(self, utc=STOP, names=C.CRAWLERS):
        K.write_json(self.p("stopped.json"), {"stopped_utc": utc, "programs": dict.fromkeys(names, "no process")})

    def args(self, name):
        return ["--stopped", self.p("stopped.json"), "--dry-run-receipt", self.p(f"{name}.json"), "--data", self.data]

    def fill(self, name="plan", out="signed_lines.tsv", hold=False):
        return C.main(["fill", "--lines", self.p(f"{name}.lines.tsv"), "--signed", self.p("signed.tsv"), "--out",
                       self.p(out), *(self.args(name) if hold else ["--data", self.data])])

    def hold(self, name="hold"):
        return C.main(["hold", "--lines", self.p(f"{name}.lines.tsv"), "--signed", self.p("signed.tsv"), "--out",
                       self.p("HOLD.list.tsv"), *self.args(name)])

    def lines(self, f="signed_lines.tsv"):
        return S.load_lines(self.p(f))


@pytest.fixture
def env(tmp_path):
    return Env(tmp_path)


@pytest.fixture
def held(env):
    """All old files are signed by class; then the crawler made two more files and changed one."""
    env.dry()
    env.make(list(env.keys))
    env.sign("L")
    env.patterns()
    assert env.fill() == 0
    env.put("clean_full/statcan/3.done")
    env.put("clean_full/gus_dbw/_cache/meta_7.json")
    env.put("clean_full/statcan/1.done", b"new")
    env.dry("hold", signed="signed_lines.tsv")
    return env


def refused(capsys, text):
    out = capsys.readouterr().out
    return "REFUSED" in out and text in out


# ---- make and fill ----------------------------------------------------------------------------------------------

def test_a_signed_list_fills_the_lines_that_the_copier_reads(env):
    env.dry()
    assert env.make(list(env.keys)) == 0
    r = K.read_tsv(env.p("L.list.tsv"), C.LIST)[0]
    assert r["local_sha256"] == K.sha256_file(env.keys[r["key"]]) and r["local_size"] == "1"
    env.sign("L")
    assert env.fill() == 0
    lines, blank = env.lines()
    assert set(lines) == set(env.keys) and not blank
    assert all(x["decision"] == "keep-local" and x["signed_by"] == "me" for x in lines.values())


@pytest.mark.parametrize("change", ["list", "count", "name", "folder"])
def test_a_list_that_is_not_the_signed_one_is_refused(env, change, capsys):
    env.dry()
    env.make(list(env.keys))
    env.sign("L", **{"count": {"rows": 99}, "name": {"signed_by": ""}, "folder": {"list": "x/L.list.tsv"}}.get(change, {}))
    if change == "list":
        with open(env.p("L.list.tsv"), "a", encoding="utf-8") as f:
            f.write("L\tclean_full/boe/b.done\tkeep-local\twhy\t\t1\tx\tx\n")
    assert env.fill() == 2 and not os.path.exists(env.p("signed_lines.tsv"))


def test_a_file_that_changed_after_the_dry_run_is_not_in_the_list(env, capsys):
    env.dry()
    env.put("clean_full/statcan/1.done", b"y")
    assert env.make(list(env.keys)) == 1
    assert "changed after the dry run" in capsys.readouterr().out
    assert len(K.read_tsv(env.p("L.list.tsv"), C.LIST)) == 2


def test_a_file_that_is_also_on_R2_is_never_signed_by_class(env, capsys):
    env.put("clean_full/boe/a.done", state=S.DIFFERS, r2_etag="e1")
    env.dry()
    assert env.make(list(env.keys)) == 1 and "sign it by itself" in capsys.readouterr().out
    assert all("boe" not in r["key"] for r in K.read_tsv(env.p("L.list.tsv"), C.LIST))


@pytest.mark.parametrize("decision", ["keep-local", "moved-aside"])
def test_a_void_row_stays_open(env, decision, capsys):
    env.dry()
    env.make(list(env.keys), decision=decision)
    env.sign("L")
    env.put("clean_full/statcan/1.done", b"y")
    env.dry("later")
    assert env.fill("later") == 1
    lines, blank = env.lines()
    assert blank == ["clean_full/statcan/1.done"] and len(lines) == 2


@pytest.mark.parametrize("fault", ["disk", "sha256", "gone"])
def test_fill_reads_each_file_again(env, fault, capsys):
    env.dry()
    env.make(list(env.keys))
    if fault == "sha256":                                                        # a list with a wrong sha256, signed
        rows = K.read_tsv(env.p("L.list.tsv"), C.LIST)
        rows[0]["local_sha256"] = "0" * 64
        K.write_tsv(env.p("L.list.tsv"), C.LIST, rows)
    elif fault == "disk":
        env.put("clean_full/statcan/1.done", b"y")
    else:
        os.remove(env.keys["clean_full/statcan/1.done"])
    env.sign("L")
    assert env.fill() == 1 and "is another one now" in capsys.readouterr().out
    assert len(env.lines()[1]) == 1


def test_a_key_in_two_lists_or_signed_twice_is_refused(env, capsys):
    env.dry()
    env.make(list(env.keys))
    env.make(["clean_full/boe/a.done"], cls="N")
    env.sign("L")
    env.sign("N")
    assert env.fill() == 2 and refused(capsys, "two signed lists")
    env.signed = []
    env.sign("L")
    env.put("clean_full/boe/a.done", signed_by="you", decision="keep-local", reason="r")
    env.dry()
    assert env.fill() == 2 and refused(capsys, "signed by itself")


# ---- hold: the good case ----------------------------------------------------------------------------------------

def test_the_hold_list_holds_exactly_the_new_and_void_files(held, capsys):
    assert held.hold() == 0
    got = {r["key"] for r in K.read_tsv(held.p("HOLD.list.tsv"), C.LIST)}
    assert got == {"clean_full/statcan/3.done", "clean_full/gus_dbw/_cache/meta_7.json", "clean_full/statcan/1.done"}
    held.signed = [r for r in held.signed if r["class"] == "PATTERNS"]
    held.sign("HOLD")
    assert held.fill("hold", "final.tsv") == 2 and refused(capsys, "needs --stopped")
    assert held.fill("hold", "final.tsv", hold=True) == 0
    assert set(held.lines("final.tsv")[0]) == set(held.keys)


# ---- hold: the seven controls -----------------------------------------------------------------------------------

def test_1_a_dry_run_from_before_the_stop(held, capsys):
    held.dry("hold", signed="signed_lines.tsv", listed="2026-12-30T03:59:59Z")
    assert held.hold() == 2 and refused(capsys, "before the programs stopped")


def test_2_a_new_file_of_a_fifth_source_is_not_taken(held, capsys):
    held.put("clean_full/boe/b.done")
    held.dry("hold", signed="signed_lines.tsv")
    assert held.hold() == 0 and "boe" not in open(held.p("HOLD.list.tsv")).read()
    p = held.p("HOLD.list.tsv")                                                  # nor when a person adds it
    rows = K.read_tsv(p, C.LIST)
    K.write_tsv(p, C.LIST, [*rows, {**rows[0], "key": "clean_full/boe/b.done"}])
    held.signed = [r for r in held.signed if r["class"] == "PATTERNS"]
    held.sign("HOLD")
    assert held.fill("hold", "final.tsv", hold=True) == 2 and refused(capsys, "not a file of the four")
    held.patterns([*GOOD, ("boe", r"\w+\.done", "class")])
    assert held.hold() == 2 and refused(capsys, "none of the four crawlers")


@pytest.mark.parametrize("side", [dict(state=S.DIFFERS, r2_etag="e1"), dict(state=S.UNJUDGED)])
def test_3_a_file_that_is_also_on_R2(held, side, capsys):
    held.put("clean_full/statcan/4.done", **side)
    held.dry("hold", signed="signed_lines.tsv")
    assert held.hold() == 2 and refused(capsys, "also on R2")


def test_4_a_name_outside_the_patterns(held, capsys):
    held.put("clean_full/statcan/4.done.tmp")
    held.dry("hold", signed="signed_lines.tsv")
    assert held.hold() == 2 and refused(capsys, "no signed pattern fits")


def test_5_one_file_more_than_the_limit(held, capsys):
    held.patterns(limit=3)
    assert held.hold() == 0
    held.patterns(limit=2)
    assert held.hold() == 2 and refused(capsys, "more than the signed limit")


def test_6_a_state_file_is_named_and_never_in_the_list(held, capsys):
    held.put("clean_full/statcan/_state.json")
    held.patterns([*GOOD, ("statcan", r"_\w+\.json", "class")])                  # single wins over class
    held.dry("hold", signed="signed_lines.tsv")
    assert held.hold() == 1 and "SIGN BY ITSELF  clean_full/statcan/_state.json" in capsys.readouterr().out
    p = held.p("HOLD.list.tsv")
    rows = K.read_tsv(p, C.LIST)
    assert all("_state" not in r["key"] for r in rows)
    K.write_tsv(p, C.LIST, [*rows, {**rows[0], "key": "clean_full/statcan/_state.json"}])
    held.signed = [r for r in held.signed if r["class"] == "PATTERNS"]
    held.sign("HOLD")
    assert held.fill("hold", "final.tsv", hold=True) == 2 and refused(capsys, "signed one by one")


def test_7_a_pattern_file_that_changed_after_the_signature(held, capsys):
    with open(held.p("patterns.tsv"), "a", encoding="utf-8") as f:
        f.write("istat\t\\d+\\.done\tclass\twhy\n")
    assert held.hold() == 2 and refused(capsys, "not the signed one")


# ---- hold: more doubts ------------------------------------------------------------------------------------------

@pytest.mark.parametrize("pattern", [".*", r".*\..*", ".+", "[^/]*", "("])
def test_a_pattern_for_any_name_is_refused(held, pattern, capsys):
    held.patterns([("statcan", pattern, "class")])
    assert held.hold() == 2 and refused(capsys, "not a regular expression" if pattern == "(" else "that fits any name")


def test_the_hold_and_the_four_stops_are_needed(held, capsys):
    held.stopped(names=C.CRAWLERS[:3])
    assert held.hold() == 2 and refused(capsys, "each of the four")
    held.stopped()
    (held.t / "logs" / "local_heavy.lock").write_text("")
    assert held.hold() == 2 and refused(capsys, "a writer runs")


def test_the_limit_must_be_signed_and_the_receipt_must_belong_to_the_lines(held, capsys):
    held.patterns(limit="")
    assert held.hold() == 2 and refused(capsys, "without a limit")
    held.patterns()
    r = C.main(["hold", "--lines", held.p("hold.lines.tsv"), "--signed", held.p("signed.tsv"), "--out",
                held.p("HOLD.list.tsv"), *held.args("plan")])
    assert r == 2 and refused(capsys, "not the receipt of --lines")


def test_a_file_that_moves_in_the_hold_stops_the_step(held, capsys):
    with open(held.keys["clean_full/statcan/3.done"], "wb") as f:
        f.write(b"again")
    assert held.hold() == 2 and refused(capsys, "changed after the dry run")


def test_it_writes_only_the_list(held):
    before = {p: K.sha256_file(p) for p in held.keys.values()}
    assert held.hold() == 0
    assert {p: K.sha256_file(p) for p in held.keys.values()} == before
    assert json.loads((held.t / "stopped.json").read_text())["stopped_utc"] == STOP
