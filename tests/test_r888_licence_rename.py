"""B35 (tools/selfhost/r888_licence_rename.py): the rename list and its apply, on FAKE members only (R888: a test never
holds a real member; the gate, its history and the keep set are monkeypatched), on throwaway catalogues and on a FAKE
D1 (a local SQLite file behind a stand-in for core.d1_remote.query). Nothing here reaches D1, R2 or the network."""
import contextlib
import hashlib
import io
import json
import os
import re
import sqlite3
import subprocess
import sys

import pytest

from core import catalog as core_catalog
from core import catalog_path as cp
from core import cutover
from core import d1_remote
from tools.selfhost import r888_licence_rename as R
from tools.selfhost import r888_licence_sweep as T

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FAKE = {"qqfakegate_alpha", "qqzzfakegateb"}            # the "members" (artificial strings)
KEPT = {"qqfakekept_c"}                                  # a member the keep set keeps (R908 rule 2)
SA_URL = "https://creativecommons.org/licenses/by-sa/4.0/"

BASE_LIC = [
    # the class: referenced, carries an EDIT member in id and name
    ("qqfakegate_alpha-terms", "qqfakegate_alpha CC-BY-SA-4.0 terms", 1, 1, 1, 0, SA_URL),
    ("qqzzfakegateb-lic", "qqzzfakegateb cc-by-sa-4.0", 1, 1, 1, 0, "https://data.examplepub.org/terms"),
    # non-class conventions: '<source>-<suffix>' with the same flags and SHARE-ALIKE, a family name
    ("srcone-attrib-sa", "Creative Commons Attribution-ShareAlike 4.0 International", 1, 1, 1, 0,
     SA_URL + "legalcode"),
    ("cc-by-4.0", "CC BY 4.0", 1, 1, 1, 0, "https://creativecommons.org/licenses/by/4.0/"),
    # carries only a KEPT member: never edited
    ("qqfakekept_c-licence", "qqfakekept_c terms", 1, 1, 1, 0, "https://kept.example.org/"),
    # unreferenced and member-carrying: B32's class, not B35's
    ("qqfakegate_alpha-old", "old", 1, 1, 1, 0, "https://x.example.org/"),
]
BASE_SRC = [("hostedx", "Hosted X", None, "qqfakegate_alpha-terms", "attr", None),
            ("qqzzfakegateb_data", "B data", None, "qqzzfakegateb-lic", "attr", None),
            ("srcone", "Source one", None, "srcone-attrib-sa", "attr", None),
            ("srctwo", "Source two", None, "cc-by-4.0", "attr", None),
            ("srcthree", "Source three", None, "qqfakekept_c-licence", "attr", None)]


def _ser(sid, src, lic):
    return (sid, src, "t", "A", None, None, None, lic, None, None, None, "{}")


BASE_SER = ([_ser(f"hostedx:{i:03d}", "hostedx", "qqfakegate_alpha-terms") for i in range(7)]
            + [_ser("qqzzfakegateb_data:1", "qqzzfakegateb_data", "qqzzfakegateb-lic"),
               _ser("srcone:1", "srcone", "srcone-attrib-sa"), _ser("srctwo:1", "srctwo", "cc-by-4.0"),
               _ser("srcthree:1", "srcthree", "qqfakekept_c-licence")])
# The default fixture: BASE plus a '<url host label>-<suffix>' row, so EVERY class row gets a proposal (the second
# class row's source id carries a member, so its stem is its url host label). An apply on it can then PASS; the
# BASE set (one row HELD by the rule) shows the DONE-WHEN check failing (code review H1).
HOST_ROW = ("otherpub-attrib-sa", "Creative Commons Attribution-ShareAlike 4.0 International", 1, 1, 1, 0,
            "https://www.otherpub.org/terms")
LIC = BASE_LIC + [HOST_ROW]
SRC = BASE_SRC + [("srcfour", "Four", None, "otherpub-attrib-sa", "a", None)]
SER = BASE_SER + [_ser("srcfour:1", "srcfour", "otherpub-attrib-sa")]


def base_db(path):
    if os.path.exists(path):
        os.remove(path)
    make_db(path, lic=BASE_LIC, src=BASE_SRC, ser=BASE_SER)


def make_db(path, lic=LIC, src=SRC, ser=SER):
    c = sqlite3.connect(str(path))
    c.executescript(core_catalog.SCHEMA)
    c.executemany("INSERT INTO license VALUES (?,?,?,?,?,?,?)", lic)
    c.executemany("INSERT INTO source VALUES (?,?,?,?,?,?)", src)
    c.executemany("INSERT INTO series VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", ser)
    c.commit()
    c.close()


def rows(db, sql, params=()):
    c = sqlite3.connect(str(db))
    try:
        return c.execute(sql, params).fetchall()
    finally:
        c.close()


@pytest.fixture
def env(tmp_path, monkeypatch):
    proof, priv = tmp_path / "proof", tmp_path / "private"
    proof.mkdir()
    monkeypatch.setattr(R, "PRIVATE_DIR", str(priv))
    monkeypatch.setattr(R, "PROOF_ROOTS", (str(proof),))
    monkeypatch.setattr(R, "READ_COPIES", ())
    monkeypatch.setattr(T, "LIVE_AREAS", (str(tmp_path / "econ_live"),))
    live = tmp_path / "live"
    (live / "data").mkdir(parents=True)
    monkeypatch.setattr(cp, "LIVE_STORE_ROOT", str(live))
    monkeypatch.setattr(cp, "BUILD_PATH", str(live / "data" / "build.db"))
    monkeypatch.setattr(cp, "CHECKOUT_PATH", str(live / "data" / "build.db"))
    monkeypatch.setattr(cp, "LOCK_PATH", str(tmp_path / "econ_live" / "state" / "writer.lock"))
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    cand, edit = T.Gate(FAKE | KEPT), T.Gate(FAKE)
    monkeypatch.setattr(R, "edit_gates", lambda hosted: (T.Gate(FAKE | KEPT), cand, edit, set(KEPT)))
    monkeypatch.setattr(R, "tool_shas", lambda: {"b35": "5" * 40, "b32": "3" * 40})
    monkeypatch.setattr(R, "inputs_clean", lambda: True)
    monkeypatch.setattr(R, "code_paths", lambda ids: {i: [] for i in ids})
    monkeypatch.setattr(R, "code_known_ids", lambda: {"cc-by-4.0", "srcone-attrib-sa"})
    monkeypatch.setattr(R, "backblaze_excludes_private", lambda: False)
    monkeypatch.setattr(T, "head_sha", lambda: "0" * 40)
    monkeypatch.delenv("CLOUDFLARE_API_TOKEN", raising=False)
    db = proof / "copy.db"
    make_db(db)
    return {"tmp": tmp_path, "proof": proof, "priv": priv, "db": str(db), "live": live}


def run(argv):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = R.main(argv)
    return rc, buf.getvalue()


def leaks(text: str) -> bool:
    """True when the output names a fake member, a class licence id, or a source the class selects (a pointer)."""
    low = text.lower()
    return (any(T.Gate(FAKE | KEPT).cell(line) for line in text.splitlines())
            or any(x in low for x in ("hostedx", "examplepub", "-terms", "attrib-sa")))


def do_list(e, extra=()):
    rc, out = run(["--list", "--db", e["db"]] + list(extra))
    path = next((x.split(": ", 1)[1] for x in out.splitlines() if x.startswith("private file: ")), None)
    sha = next((x.split(": ", 1)[1] for x in out.splitlines() if x.startswith("sha256: ")), None)
    return rc, out, path, sha


def entries(path):
    with open(path, encoding="utf-8") as f:
        return R.parse(f.read())["entries"]


def approve(sha):
    return f"approve {sha[:12]}"


# ------------------------------------------------------------------------------------------- derived properties
def test_share_alike_is_the_workers_rule_verbatim():
    with open(os.path.join(ROOT, "api", "worker", "src", "series.ts"), encoding="utf-8") as f:
        ts = f.read()
    assert 'const lname = String(L.name || L.id || "").toLowerCase();' in ts
    assert "if (/(^|[-_])sa([-_.]|\\d|$)/.test(lname) || lname.includes(\"sharealike\")) {" in ts
    assert R.SA_RX.pattern == r"(^|[-_])sa([-_.]|\d|$)"
    assert R.share_alike("CC-BY-SA-4.0", None) and R.share_alike("Creative Commons Attribution-ShareAlike 4.0", None)
    assert not R.share_alike("CC BY-SA 4.0", None)      # the worker's own quirk, which is why names are not invented
    assert R.share_alike("", "x_sa1") and not R.share_alike("usa data", None)


def test_family_reads_only_the_vocabulary():
    assert R.family({"url": SA_URL}) == ("cc", "by-sa", "4.0", False)
    assert R.family({"license_id": "zz-cc-by-nc-sa-3.0-igo"}) == ("cc", "by-nc-sa", "3.0", True)
    assert R.family({"name": "Creative Commons Attribution-NonCommercial 4.0 International"}) == \
        ("cc", "by-nc", "4.0", False)
    assert R.family({"name": "Open Government Licence v3.0"}) == ("ogl",)
    assert R.family({"name": "our own terms"}) is None
    nc_flags_wrong = {"url": "https://creativecommons.org/licenses/by-nc/4.0/", "commercial_ok": 1, "no_modify": 0,
                      "name": "x", "license_id": "y"}
    assert R.family_conflict(R.family(nc_flags_wrong), nc_flags_wrong)


def test_a_flag_tighter_than_the_family_is_allowed_a_looser_one_is_not():
    """Code review M1: R86/R95 let flags be tighter than the licence; the worker prints NC / ND from the flags."""
    by = {"url": "https://creativecommons.org/licenses/by/4.0/", "name": "CC BY 4.0", "license_id": "x",
          "commercial_ok": 1, "no_modify": 0}
    assert not R.family_conflict(R.family(by), by)
    for tighter in ({"no_modify": 1}, {"commercial_ok": 0}, {"no_modify": 1, "commercial_ok": 0}):
        row = dict(by, **tighter)
        assert not R.family_conflict(R.family(row), row) and R.family_parts(R.family(row), row)["tighter"]
    nd = dict(by, url="https://creativecommons.org/licenses/by-nd/4.0/")
    nc = dict(by, url="https://creativecommons.org/licenses/by-nc/4.0/")
    assert R.family_conflict(R.family(nd), nd) and R.family_conflict(R.family(nc), nc)          # looser: held
    sa_name_lost = dict(by, url=SA_URL)                         # a BY-SA licence whose name the worker reads as not SA
    assert R.family_conflict(R.family(sa_name_lost), sa_name_lost)


def test_never_repoint_to_a_looser_licence(env):
    """Coordinator: a re-point never drops a restriction. The old row carries no_modify = 1; a non-class row with the
    same url and family but no_modify = 0 is NOT a re-point target (and no other value check lets it through)."""
    lic = [r if r[0] != "srcone-attrib-sa" else r[:6] + (SA_URL,) for r in LIC]
    lic = [r if r[0] != "qqfakegate_alpha-terms" else r[:5] + (1, SA_URL) for r in lic]
    os.remove(env["db"])
    make_db(env["db"], lic=lic)
    _rc, _o, path, _s = do_list(env)
    x = next(e for e in entries(path) if e["source"] == "hostedx")
    assert x["mode"] != "repoint"
    old = {"license_id": "o", "name": "n CC-BY-SA-4.0", "reservable": 1, "commercial_ok": 0,
           "attribution_required": 1, "no_modify": 1, "url": SA_URL}
    same = dict(old, license_id="t")                            # the control: an equal target IS accepted
    assert R.check_value("t", "n CC-BY-SA-4.0", old, T.Gate(FAKE), set(), set(), "repoint", same) is None
    for looser in ({"no_modify": 0}, {"commercial_ok": 1}, {"reservable": 0}):
        target = dict(old, license_id="t", **looser)
        assert R.check_value("t", "n CC-BY-SA-4.0", old, T.Gate(FAKE), set(), set(), "repoint", target) is not None


def test_a_name_is_borrowed_across_flags_but_an_id_suffix_is_not(env):
    """Code review M1: with no_modify = 1 under a BY-SA licence (tighter: allowed) the row is no longer held by a
    'family conflict' and a family name exists - it is held only because no id of its flag signature exists."""
    lic = [r if r[0] != "qqfakegate_alpha-terms" else r[:5] + (1, SA_URL) for r in LIC]
    os.remove(env["db"])
    make_db(env["db"], lic=lic)
    _rc, _o, path, _s = do_list(env)
    x = next(e for e in entries(path) if e["source"] == "hostedx")
    notes = " ".join(x["notes"])
    assert x["mode"] is None and "no conventional member-free id shape" in notes
    assert "tighter than the licence family" in notes and "contradicts" not in notes and "no member-free name" not in notes


# ------------------------------------------------------------------------------------------------------ --list
def test_list_prints_only_yes_no_the_path_and_the_sha(env):
    rc, out, path, sha = do_list(env)
    assert rc == 0 and path and sha and not leaks(out)
    with open(path, "rb") as f:
        assert hashlib.sha256(f.read()).hexdigest() == sha
    assert os.path.dirname(os.path.normcase(os.path.realpath(path))) == R._norm(str(env["priv"]))
    assert sorted(os.listdir(env["priv"])) == sorted([".ignore", ".rgignore", os.path.basename(path)])
    tags = re.compile(r"\b(B3[245]|R\d+|M\d|L\d|H\d|SUB5|SEP5B)\b")
    for x in out.splitlines():
        if not x.startswith(("private file: ", "sha256: ", "list wall time")) and "rows_read" not in x:
            assert not re.search(r"\d", tags.sub("", x)), "a console line carries a number (a count?)"


def test_the_rule_reuses_existing_forms_and_holds_what_it_cannot_name(env):
    base_db(env["db"])                                          # no '<host label>-<suffix>' row: the second is HELD
    _rc, _o, path, _s = do_list(env)
    es = {e["source"]: e for e in entries(path)}
    assert set(es) == {"hostedx", "qqzzfakegateb_data"}          # kept-only and unreferenced rows are not the class
    x = es["hostedx"]
    assert (x["mode"], x["new_id"], x["new_name"]) == \
        ("new", "hostedx-attrib-sa", "Creative Commons Attribution-ShareAlike 4.0 International")
    assert R.share_alike(x["new_name"], x["new_id"]) == R.share_alike(x["old_name"], x["old_id"])
    assert es["qqzzfakegateb_data"]["mode"] is None                # its source id carries a member: no shape exists
    assert x["sides"] == {"local": {"series": 7, "source": True}}


def test_a_url_host_stem_only_when_that_shape_already_exists(env):
    _rc, _o, path, _s = do_list(env)                             # the default fixture carries HOST_ROW
    b = next(e for e in entries(path) if e["source"] == "qqzzfakegateb_data")
    assert (b["mode"], b["new_id"]) == ("new", "examplepub-attrib-sa")     # without HOST_ROW: HELD (test above)


def test_repoint_to_an_existing_row_with_the_same_url_and_flags(env):
    lic = [r if r[0] != "srcone-attrib-sa" else r[:6] + (SA_URL,) for r in LIC]
    os.remove(env["db"])
    make_db(env["db"], lic=lic)
    _rc, _o, path, _s = do_list(env)
    x = next(e for e in entries(path) if e["source"] == "hostedx")
    assert (x["mode"], x["new_id"]) == ("repoint", "srcone-attrib-sa")


@pytest.mark.parametrize("change", ["collision", "flags", "sharealike", "member"])
def test_no_proposal_when_a_check_fails(env, monkeypatch, change):
    lic = list(LIC)
    if change == "collision":
        monkeypatch.setattr(R, "code_known_ids", lambda: {"hostedx-attrib-sa"})
    elif change == "flags":            # an NC url with commercial use allowed: the family contradicts the flags
        lic[0] = lic[0][:6] + ("https://creativecommons.org/licenses/by-nc-sa/4.0/",)
    elif change == "sharealike":       # the old name does not fire the worker's SA rule: no SA name may replace it
        lic[0] = (lic[0][0], "qqfakegate_alpha terms") + lic[0][2:]
    else:                              # every conventional name carries a member (then nothing gets a proposal)
        lic[2] = (lic[2][0], "Creative Commons Attribution-ShareAlike 4.0 qqfakegate_alpha") + lic[2][2:]
        lic[-1] = (lic[-1][0], "Creative Commons Attribution-ShareAlike 4.0 qqfakegate_alpha") + lic[-1][2:]
    os.remove(env["db"])
    make_db(env["db"], lic=lic)
    rc, out, path, _s = do_list(env)
    assert "a class row gets no proposal (HELD for the owner): YES" in out
    if change == "member":
        assert rc == R.NOTHING and path is None and "LIST NOTHING-TO-RENAME" in out
    else:
        x = next(e for e in entries(path) if e["source"] == "hostedx")
        assert rc == 0 and x["mode"] is None


def test_list_refuses_the_live_build_and_e(env):
    make_db(env["live"] / "data" / "build.db")
    rc, out = run(["--list", "--db", str(env["live"] / "data" / "build.db")])
    rc2, _ = run(["--list", "--db", str(env["tmp"] / "elsewhere.db")])
    assert rc == 2 and "R1940" in out and rc2 == 2


def test_the_file_is_written_once_and_its_sections_are_bound(env):
    _rc, _o, path, sha = do_list(env)
    with open(path, encoding="utf-8") as f:
        text = f.read()
    data = R.parse(text)
    data["entries"][0]["new_name"] = "CC BY 4.0"                      # the JSON edited, the table not
    bad = text.split(R.MARK["json"])[0] + R.MARK["json"] + "\n" + json.dumps(data, sort_keys=True, indent=1) + \
        "\n" + R.MARK["end"] + "\n"
    with pytest.raises(R.Refused):
        R.parse(bad)
    with pytest.raises(R.Refused):
        R.parse(text.replace("Creative Commons", "Creative  Commons", 1))     # the table edited


# ------------------------------------------------------------------------------------------- --apply (local)
def proof_copy(e, name="target.db"):
    p = e["proof"] / name
    make_db(p)
    return str(p)


def test_apply_local_renames_repoints_and_leaves_no_old_row(env, monkeypatch):
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    seen = []
    real = R.catalog_path.connect_path

    def spy(p, **kw):
        con = real(p, **kw)
        if kw.get("write"):
            seen.append(con)
        return con
    monkeypatch.setattr(R.catalog_path, "connect_path", spy)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == 0 and "APPLY PASS" in out and not leaks(out)
    lic = {r[0]: r for r in rows(tgt, "SELECT * FROM license")}
    assert "qqfakegate_alpha-terms" not in lic                          # no old-id row left (B32 verify N10)
    new = lic["hostedx-attrib-sa"]
    assert new[1] == "Creative Commons Attribution-ShareAlike 4.0 International" and new[2:] == (1, 1, 1, 0, SA_URL)
    assert rows(tgt, "SELECT DISTINCT license_id FROM series WHERE source_id='hostedx'") == [("hostedx-attrib-sa",)]
    assert rows(tgt, "SELECT license_id FROM source WHERE source_id='hostedx'") == [("hostedx-attrib-sa",)]
    assert "qqzzfakegateb-lic" not in lic and lic["examplepub-attrib-sa"][2:] == \
        (1, 1, 1, 0, "https://data.examplepub.org/terms")                # the url host stem, its own old url
    assert rows(tgt, "SELECT DISTINCT license_id FROM series WHERE source_id='qqzzfakegateb_data'") == \
        [("examplepub-attrib-sa",)]
    assert "qqfakekept_c-licence" in lic and "qqfakegate_alpha-old" in lic     # kept-only, unreferenced: untouched
    assert "PASS  DONE-WHEN local: no referenced licence row carries an edit member" in out
    assert not os.path.exists(tgt + "-journal")
    rc2, out2 = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])   # idempotent re-run
    assert rc2 == 0 and "an entry was already applied (re-run): YES" in out2


def test_apply_asserts_secure_delete_before_its_writes(env, monkeypatch):
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    log = []
    real = R.catalog_path.connect_path

    class Spy:
        def __init__(self, con):
            self.con, self.isolation_level = con, None

        def execute(self, sql, params=()):
            log.append(sql.split()[0].upper() + " " + (sql.split()[1] if len(sql.split()) > 1 else ""))
            return self.con.execute(sql, params)

        def close(self):
            self.con.close()

        def __setattr__(self, k, v):
            if k == "isolation_level" and "con" in self.__dict__:
                self.con.isolation_level = v
            object.__setattr__(self, k, v)
    monkeypatch.setattr(R.catalog_path, "connect_path",
                        lambda p, **kw: Spy(real(p, **kw)) if kw.get("write") else real(p, **kw))
    rc, _out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    first_write = next(i for i, x in enumerate(log) if x.split()[0] in ("INSERT", "UPDATE", "DELETE"))
    assert rc == 0 and "PRAGMA secure_delete=ON" in log[:first_write] and "BEGIN IMMEDIATE" in log[:first_write]


def test_apply_refusals(env, monkeypatch):
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    before = rows(tgt, "SELECT * FROM license ORDER BY 1")
    assert run(["--apply", "--file", path, "--approve", "approve 000000000000", "--db", tgt])[0] == 2
    assert run(["--apply", "--file", path, "--approve", "yes", "--db", tgt])[0] == 2
    monkeypatch.setattr(R, "tool_shas", lambda: {"b35": "6" * 40, "b32": "3" * 40})
    assert run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])[0] == 2
    monkeypatch.setattr(R, "tool_shas", lambda: {"b35": "5" * 40, "b32": "3" * 40})
    monkeypatch.setattr(R, "code_paths", lambda ids: {i: ["tools/_cat_fake.py"] for i in ids})   # a writer names it
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == 2 and "no override" in out and not leaks(out)
    monkeypatch.setattr(R, "code_paths", lambda ids: {i: ["catalog/site/x.html", "tests/test_x.py"] for i in ids})
    assert run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])[0] == 0
    assert before != rows(tgt, "SELECT * FROM license ORDER BY 1")
    other = env["tmp"] / "notproof.db"
    make_db(other)
    assert run(["--apply", "--file", path, "--approve", approve(sha), "--db", str(other)])[0] == 2


def test_apply_holds_a_row_with_an_unlisted_referencing_source(env):
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    c = sqlite3.connect(tgt)
    c.execute("INSERT INTO series VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", _ser("newsrc:1", "newsrc", "qqfakegate_alpha-terms"))
    c.commit()
    c.close()
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    # the done-when is not met (the old row stays) ONLY for the row the run held: PARTIAL, not FAIL (re-review N2)
    assert rc == R.PARTIAL and "APPLY PARTIAL" in out
    assert "a referencing source the file does not list (old row kept on every side): YES" in out
    assert "FAIL  DONE-WHEN local" in out
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(1,)]
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='hostedx-attrib-sa'") == [(0,)]
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='examplepub-attrib-sa'") == [(1,)]   # the other


def test_apply_rolls_back_when_a_series_lies_outside_its_source_prefix(env):
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    c = sqlite3.connect(tgt)
    c.execute("INSERT INTO series VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", _ser("zz:odd", "hostedx", "qqfakegate_alpha-terms"))
    c.commit()
    c.close()
    before = rows(tgt, "SELECT * FROM license ORDER BY 1")
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == 2 and before == rows(tgt, "SELECT * FROM license ORDER BY 1") and not leaks(out)
    assert rows(tgt, "SELECT COUNT(*) FROM series WHERE license_id='hostedx-attrib-sa'") == [(0,)]


def test_live_apply_takes_the_writer_lock(env, monkeypatch):
    _rc, _o, path, sha = do_list(env)
    build = env["live"] / "data" / "build.db"
    make_db(build)
    monkeypatch.setattr(T, "ROOT", str(env["live"]))
    monkeypatch.setattr(T, "held_writers_problems", lambda *a, **k: [])
    seen = []
    real = cp.writer_lock

    @contextlib.contextmanager
    def spy():
        with real():
            seen.append(cp._held is not None)
            yield
    monkeypatch.setattr(cp, "writer_lock", spy)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", str(build), "--live"])
    assert rc == 0 and seen == [True]
    assert run(["--apply", "--file", path, "--approve", approve(sha), "--db", str(build)])[0] == 2   # no --live


# ---------------------------------------------------------------------------------------------- the fake D1
class FakeD1:
    """core.d1_remote.query over local SQLite files, one per database: bound parameters only; it records every
    SQL text so a test can prove no id was ever put in one."""

    def __init__(self, files):
        self.files, self.sql, self.fail, self.big_first_chunk = files, [], None, False

    def __call__(self, database, sql, params=None, *, timeout=120):
        if self.fail:
            raise RuntimeError(f"D1 {database}: HTTP 400 b'{self.fail}'")
        self.sql.append(sql)
        c = sqlite3.connect(self.files[database])
        c.row_factory = sqlite3.Row
        try:
            cur = c.execute(sql, params or [])
            res = [dict(r) for r in cur.fetchall()] if cur.description else []
            changes = c.total_changes
            c.commit()
        finally:
            c.close()
        scan = "GROUP BY" in sql.upper()
        rr = 10 ** 7 if scan else len(res) + changes
        if self.big_first_chunk and sql.startswith("UPDATE series"):
            rr = 10 ** 6
        return {"results": res, "meta": {"rows_read": rr, "changes": changes, "rows_written": changes}}


@pytest.fixture
def d1(env, monkeypatch):
    f1, f2 = env["tmp"] / "d1a.db", env["tmp"] / "d1b.db"
    make_db(f1)
    make_db(f2, lic=[r for r in LIC if r[0] in ("srcone-attrib-sa", "cc-by-4.0")], src=SRC[2:4], ser=SER[8:10])
    fake = FakeD1({"econ-catalog": str(f1), "econ-catalog-climate": str(f2)})
    monkeypatch.setattr(d1_remote, "query", fake)
    monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "test-not-a-token")
    return fake, str(f1), str(f2)


def test_list_and_apply_on_a_fake_d1_bind_every_id(env, d1, monkeypatch):
    fake, f1, _f2 = d1
    monkeypatch.setattr(R, "CHUNK", 3)                                    # 7 series -> 3 chunks
    rc, out, path, sha = do_list(env, ["--d1"])
    assert rc == 0 and not leaks(out) and "rows_read 10,000,000" in out
    x = next(e for e in entries(path) if e["source"] == "hostedx")
    assert set(x["sides"]) == {"local", "econ-catalog"}
    tgt = proof_copy(env)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])
    assert rc == 0 and "APPLY PASS" in out and not leaks(out)
    assert "D1 first chunk measured: rows_read and changes within their bound: YES" in out
    assert rows(f1, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(0,)]
    assert rows(f1, "SELECT DISTINCT license_id FROM series WHERE source_id='hostedx'") == [("hostedx-attrib-sa",)]
    assert rows(f1, "SELECT license_id FROM source WHERE source_id='hostedx'") == [("hostedx-attrib-sa",)]
    for s in fake.sql:
        assert not T.Gate(FAKE | KEPT).cell(s) and "hostedx" not in s, "an id reached a SQL text"
    assert not any("source_id = ?" in s and s.startswith("UPDATE series") for s in fake.sql)        # M3
    n = len(fake.sql)
    rc2, out2 = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])     # re-run (M3)
    assert rc2 == 0 and "APPLY PASS" in out2 and "econ-catalog: an entry was already applied (re-run): YES" in out2
    assert "local: an entry was already applied (re-run): YES" in out2
    assert not any(s.startswith(("UPDATE", "INSERT", "DELETE")) for s in fake.sql[n:])
    rc3, out3 = run(["--receipt", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])
    assert rc3 == 0 and "RECEIPT PASS" in out3 and not leaks(out3)
    assert "PASS  DONE-WHEN econ-catalog-climate" in out3            # the receipt covers EVERY database (H1)


def test_d1_first_chunk_over_its_bound_stops_everything_else(env, d1, monkeypatch):
    fake, f1, _f2 = d1
    monkeypatch.setattr(R, "CHUNK", 3)
    _rc, _o, path, sha = do_list(env, ["--d1"])
    fake.big_first_chunk = True
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", proof_copy(env), "--d1"])
    # the local half had committed: FAIL that says so, not REFUSED (re-review N4)
    assert rc == R.FAIL and "R492" in out and "The local half is COMMITTED" in out and not leaks(out)
    assert rows(f1, "SELECT COUNT(*) FROM series WHERE license_id='hostedx-attrib-sa'") == [(3,)]  # one chunk only


def test_a_d1_error_body_is_withheld(env, d1):
    fake, _f1, _f2 = d1
    fake.fail = "error near qqfakegate_alpha-terms"
    rc, out, _p, _s = do_list(env, ["--d1"])
    assert rc == 2 and "withheld" in out and not leaks(out)


def test_d1_needs_the_token_and_refuses_after_the_flag(env, d1, monkeypatch):
    monkeypatch.delenv("CLOUDFLARE_API_TOKEN")
    rc, out, _p, _s = do_list(env, ["--d1"])
    assert rc == 2 and "token present in this process's environment (value never printed): NO" in out
    monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "test-not-a-token")
    (env["tmp"] / "CUTOVER").write_text("")
    assert run(["--list", "--db", env["db"], "--d1"])[0] == 2


# ------------------------------------------------------------------------------- receipt, site, dispose, output
DONE_LIVE = "DONE-WHEN live: no served body or site page shows an old id or old name of the list (HELD rows included)"


def test_http_receipt_classifies_bodies_in_process(env):
    _rc, _o, path, sha = do_list(env)
    data = R.parse(open(path, encoding="utf-8").read())
    key = DONE_LIVE
    core = "live: no served body or site page shows an old id or old name of an entry the apply renamed"
    stale = b'{"license_id": "qqfakegate_alpha-terms"}'
    fresh = b'{"license": "hostedx-attrib-sa", "l2": "examplepub-attrib-sa"}'
    json_escaped = b'{"name": "qqfakegate\\u005falpha CC-BY-SA-4.0 terms", "l": "hostedx-attrib-sa"}'   # L2
    html_escaped = b"<td>QQFAKEGATE_ALPHA CC&#45;BY&#x2d;SA-4.0 terms</td>"                                # L2
    old = R.http_receipt(data, env["db"], False, getter=lambda u: stale)
    new = R.http_receipt(data, env["db"], False, getter=lambda u: fresh)
    cut = R.http_receipt(data, env["db"], True, getter=lambda u: None)
    assert dict(old)[key] is False and dict(new)[key] is True
    assert dict(old)[core] is False and dict(new)[core] is True        # every class row has a proposal here
    held = R.http_receipt(data, env["db"], False, getter=lambda u: stale,
                          exclude={"qqfakegate_alpha-terms"})            # held this run: DONE-WHEN only (N2)
    assert dict(held)[core] is True and dict(held)[key] is False
    assert dict(new)["live: every renamed source's page shows its new licence"] is True
    assert dict(cut)["live: every read could be measured (HTTP 200)"] is False
    for body in (json_escaped, html_escaped):
        assert dict(R.http_receipt(data, env["db"], False, getter=lambda u, b=body: b))[key] is False


def test_site_regen_runs_gen_site_per_renamed_source_and_discards_its_output(env):
    _rc, _o, path, sha = do_list(env)
    calls = []
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = R.do_site_regen(path, approve(sha), runner=lambda a: calls.append(a) or True)
    assert rc == 0 and not leaks(buf.getvalue())
    assert calls == [["--only", "hostedx"], ["--only", "qqzzfakegateb_data"], ["--hub-rows", "hostedx,qqzzfakegateb_data"]]


def test_a_failed_gen_site_keeps_its_output_privately_and_dispose_removes_it(env, monkeypatch):
    """L8: the output of a failed gen_site run goes to a private log (never the console); --dispose removes it."""
    _rc, _o, path, sha = do_list(env)

    class Done:
        returncode, stdout, stderr = 1, b"qqfakegate_alpha-terms -> hostedx-attrib-sa", b"Traceback"
    monkeypatch.setattr(R.subprocess, "run", lambda *a, **k: Done())
    rc, out = run(["--site-regen", "--file", path, "--approve", approve(sha)])
    logs = [n for n in os.listdir(env["priv"]) if n.startswith(R.SITE_LOG_PREFIX)]
    assert rc == 1 and "SITE-REGEN FAIL" in out and not leaks(out) and len(logs) == 1
    rc2, out2 = run(["--dispose", "--file", path, "--approve", approve(sha)])
    assert rc2 == 0 and "DISPOSE PASS" in out2
    assert not [n for n in os.listdir(env["priv"]) if n.startswith(R.SITE_LOG_PREFIX)]


def test_dispose_removes_the_private_file(env):
    _rc, _o, path, sha = do_list(env)
    rc, out = run(["--dispose", "--file", path, "--approve", approve(sha)])
    assert rc == 0 and not os.path.exists(path) and "DISPOSE PASS" in out
    assert run(["--dispose", "--file", path, "--approve", approve(sha)])[0] == 2


def test_the_private_file_must_be_in_the_private_folder(env):
    _rc, _o, path, sha = do_list(env)
    other = env["proof"] / "moved.txt"
    other.write_bytes(open(path, "rb").read())
    assert run(["--dispose", "--file", str(other), "--approve", approve(sha)])[0] == 2


def test_an_exception_prints_its_type_and_lines_only(capsys):
    try:
        raise KeyError("qqfakegate_alpha-terms")
    except KeyError as e:
        R._hook(type(e), e, e.__traceback__)
    out = capsys.readouterr().out
    assert "KeyError" in out and "qqfakegate_alpha" not in out


def test_dry_list_writes_nothing(env):
    rc, out = run(["--list", "--db", env["db"], "--dry"])
    assert rc == 0 and "NO file was written" in out and not leaks(out)
    assert not os.path.exists(env["priv"]) or os.listdir(env["priv"]) == []


# ------------------------------------------------------------- the code review's findings (H1, M1-M5, mutants)
def write_private(e, data) -> tuple:
    """A file in the private folder made from `data` by the tool's own compose(), and its sha256."""
    os.makedirs(e["priv"], exist_ok=True)
    p = e["priv"] / "crafted.txt"
    p.write_bytes(R.compose(data).encode("utf-8"))
    return str(p), hashlib.sha256(p.read_bytes()).hexdigest()


def test_h1_an_all_held_list_is_nothing_to_rename_and_never_pass(env, monkeypatch):
    """Code review rv1 / H1: no proposal -> --list writes no file; a file with no proposal -> --apply, --receipt and
    --site-regen end NOTHING-TO-RENAME (exit 3), never PASS, and change nothing."""
    monkeypatch.setattr(R, "code_known_ids", lambda: {"hostedx-attrib-sa", "examplepub-attrib-sa"})
    rc, out, path, _s = do_list(env)
    # "LIST PASS", not "PASS": the B32 matcher self-test prints its own PASS lines (CI run 46182611577)
    assert rc == R.NOTHING and path is None and "LIST NOTHING-TO-RENAME" in out and "LIST PASS" not in out
    assert not os.path.exists(env["priv"]) and not leaks(out)
    monkeypatch.setattr(R, "code_known_ids", lambda: {"cc-by-4.0"})
    _rc, _o, good, _s2 = do_list(env)
    data = R.parse(open(good, encoding="utf-8").read())
    for e in data["entries"]:
        e["mode"], e["new_id"], e["new_name"] = None, None, None
    p, sha = write_private(env, data)
    tgt = proof_copy(env)
    before = rows(tgt, "SELECT * FROM license ORDER BY 1")
    for argv in (["--apply", "--db", tgt], ["--receipt", "--db", tgt], ["--site-regen"]):
        rc2, out2 = run(argv[:1] + ["--file", p, "--approve", approve(sha)] + argv[1:])
        assert rc2 == R.NOTHING and "NOTHING-TO-RENAME" in out2 and " PASS" not in out2, argv[0]
    assert rows(tgt, "SELECT * FROM license ORDER BY 1") == before


def test_h1_an_apply_that_renames_nothing_is_nothing_to_rename(env, monkeypatch):
    """H1: every listed row is skipped at apply time (no longer an edit member) -> nothing is renamed -> the verdict
    is NOTHING-TO-RENAME, not PASS, even though no check fails."""
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    monkeypatch.setattr(R, "edit_gates", lambda hosted: (T.Gate(FAKE | KEPT), T.Gate(FAKE | KEPT),
                                                         T.Gate({"qqnotamember"}), set(KEPT)))
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.NOTHING and "APPLY NOTHING-TO-RENAME" in out and "APPLY PASS" not in out
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(1,)]


def test_h1_the_done_when_fails_while_a_held_row_remains(env):
    """H1: with one row HELD by the rule (BASE fixture) the other row is renamed, and the DONE-WHEN check FAILS on
    the apply and on the receipt - the HELD row still references a member-carrying licence. Re-review N2: that is
    PARTIAL (exit 4), not FAIL, because the only class row left is one the run did not try to rename."""
    base_db(env["db"])
    _rc, _o, path, sha = do_list(env)
    tgt = str(env["proof"] / "target.db")
    base_db(tgt)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.PARTIAL and "APPLY PARTIAL" in out and "FAIL  DONE-WHEN local" in out and not leaks(out)
    assert "APPLY PASS" not in out and "APPLY FAIL" not in out
    assert "the file has rows HELD by the rule (no proposal; owner item 40): YES" in out
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='hostedx-attrib-sa'") == [(1,)]
    rc2, out2 = run(["--receipt", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc2 == R.PARTIAL and "RECEIPT PARTIAL" in out2 and "FAIL  DONE-WHEN local" in out2


def test_h1_a_receipt_with_no_side_is_refused(env):
    """Code review rv4: a receipt that measures nothing is refused, never all([]) = PASS."""
    _rc, _o, path, sha = do_list(env)
    rc, out = run(["--receipt", "--file", path, "--approve", approve(sha)])
    assert rc == 2 and "RECEIPT PASS" not in out


def test_m3_apply_d1_without_the_local_half_is_refused(env, d1, monkeypatch):
    """Code review rv2 / M3: --apply --d1 with no --db is refused before any write."""
    fake, f1, _f2 = d1
    _rc, _o, path, sha = do_list(env, ["--d1"])
    n = len(fake.sql)
    rc, _out = run(["--apply", "--file", path, "--approve", approve(sha), "--d1"])
    assert rc == 2 and fake.sql[n:] == []
    assert rows(f1, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(1,)]
    rc2, _o2 = run(["--receipt", "--file", path, "--approve", approve(sha), "--d1"])          # M5: --d1 needs --db
    assert rc2 == 2


def test_m4_a_repoint_after_the_old_row_was_tightened_is_held(env):
    """Code review rv3 / M4: the list proposes a RE-POINT; after the list the old row is TIGHTENED (no_modify 0 -> 1).
    The apply holds that row (its live row differs from the file's) - the served source keeps NO DERIVATIVES."""
    lic = [r if r[0] != "srcone-attrib-sa" else r[:6] + (SA_URL,) for r in LIC]
    os.remove(env["db"])
    make_db(env["db"], lic=lic)
    _rc, _o, path, sha = do_list(env)
    assert next(e for e in entries(path) if e["source"] == "hostedx")["mode"] == "repoint"
    tgt = str(env["proof"] / "target.db")
    make_db(tgt, lic=lic)
    c = sqlite3.connect(tgt)
    c.execute("UPDATE license SET no_modify = 1 WHERE license_id = 'qqfakegate_alpha-terms'")
    c.commit()
    c.close()
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    served = rows(tgt, "SELECT l.no_modify FROM source s JOIN license l ON l.license_id = s.license_id "
                       "WHERE s.source_id = 'hostedx'")
    assert served == [(1,)] and "changed since the list (held on every side, code review M4): YES" in out
    assert rc == R.PARTIAL                       # the other row is renamed; only the held one is left (N2)


def test_m2_a_row_held_on_d1_is_held_locally_too(env, d1, monkeypatch):
    """Code review M2: a referencing source the file does not list appears on D1 only -> the row is held on EVERY
    side (local keeps it too), the other row is renamed on both, and the done-when fails."""
    fake, f1, _f2 = d1
    _rc, _o, path, sha = do_list(env, ["--d1"])
    c = sqlite3.connect(f1)
    c.execute("INSERT INTO series VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", _ser("newsrc:1", "newsrc", "qqfakegate_alpha-terms"))
    c.commit()
    c.close()
    tgt = proof_copy(env)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])
    assert rc == R.PARTIAL and not leaks(out)               # only the row held on every side is left (N2)
    for db in (tgt, f1):
        assert rows(db, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(1,)]
        assert rows(db, "SELECT COUNT(*) FROM license WHERE license_id='hostedx-attrib-sa'") == [(0,)]
        assert rows(db, "SELECT COUNT(*) FROM license WHERE license_id='examplepub-attrib-sa'") == [(1,)]
    assert "econ-catalog: a class row is HELD - a referencing source the file does not list" in out


def test_m2_the_d1_half_does_not_start_after_a_local_check_fails(env, d1):
    """Code review M2: a local check fails (a dangling licence reference) -> the D1 half is NOT started."""
    fake, f1, _f2 = d1
    _rc, _o, path, sha = do_list(env, ["--d1"])
    tgt = proof_copy(env)
    c = sqlite3.connect(tgt)
    c.execute("INSERT INTO series VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", _ser("srcx:1", "srcx", "nolicence-row"))
    c.commit()
    c.close()
    n = len(fake.sql)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])
    assert rc == 1 and "it was NOT started" in out
    assert not any(s.startswith(("UPDATE", "INSERT", "DELETE")) for s in fake.sql[n:])
    assert rows(f1, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(1,)]


def test_m5_every_side_uses_one_gate_from_the_local_source_list(env, d1, monkeypatch):
    """Code review M5: the keep set comes from the LOCAL source list - a D1-only source row never feeds the gate."""
    fake, f1, _f2 = d1
    c = sqlite3.connect(f1)
    c.execute("INSERT INTO source VALUES (?,?,?,?,?,?)", ("d1onlysrc", "D", None, "cc-by-4.0", "a", None))
    c.commit()
    c.close()
    _rc, _o, path, sha = do_list(env, ["--d1"])
    calls, real = [], R.edit_gates
    monkeypatch.setattr(R, "edit_gates", lambda hosted: (calls.append(sorted(hosted)), real(hosted))[1])
    tgt = proof_copy(env)
    rc, _out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])
    local = sorted(r[0] for r in rows(tgt, "SELECT source_id FROM source"))
    assert rc == 0 and calls and all(c2 == local for c2 in calls) and "d1onlysrc" not in local


def test_m03_the_apply_binds_the_table_to_the_json(env):
    """Mutant m03: a file whose JSON was edited but whose table was not is refused even when approved by ITS sha. The
    edit is one every value check accepts (a member-free SHARE-ALIKE name), so only the table binding stops it."""
    _rc, _o, path, _sha = do_list(env)
    text = open(path, encoding="utf-8").read()
    data = R.parse(text)
    assert data["entries"][0]["source"] == "hostedx"
    data["entries"][0]["new_name"] = "CC-BY-SA-4.0 International"
    assert R.share_alike(data["entries"][0]["new_name"], None)
    bad = text.split(R.MARK["json"])[0] + R.MARK["json"] + "\n" + \
        json.dumps(data, sort_keys=True, indent=1, ensure_ascii=False) + "\n" + R.MARK["end"] + "\n"
    p = env["priv"] / "edited.txt"
    p.write_bytes(bad.encode("utf-8"))
    tgt = proof_copy(env)
    before = rows(tgt, "SELECT * FROM license ORDER BY 1")
    rc, out = run(["--apply", "--file", str(p), "--approve", approve(hashlib.sha256(p.read_bytes()).hexdigest()),
                   "--db", tgt])
    assert rc == 2 and "edited" in out and rows(tgt, "SELECT * FROM license ORDER BY 1") == before


def test_m14_a_row_no_longer_a_member_is_skipped_on_every_side(env, monkeypatch):
    """Mutant m14 (R908 rule 2 at apply): one listed row no longer carries an edit member -> it is skipped (its old
    row and references stay); the other row is renamed; the done-when holds -> PASS."""
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    monkeypatch.setattr(R, "edit_gates", lambda hosted: (T.Gate(FAKE | KEPT), T.Gate(FAKE | KEPT),
                                                         T.Gate({"qqzzfakegateb"}), set(KEPT)))
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == 0 and "APPLY PASS" in out
    assert "no longer carries an edit member (skipped on every side, R908 rule 2): YES" in out
    assert rows(tgt, "SELECT DISTINCT license_id FROM series WHERE source_id='hostedx'") == [("qqfakegate_alpha-terms",)]
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='examplepub-attrib-sa'") == [(1,)]


def test_m16_the_apply_rechecks_every_value_before_a_write(env, monkeypatch):
    """Mutant m16 (design M2): a proposed id that became code-known after the list refuses the apply, unchanged."""
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    before = rows(tgt, "SELECT * FROM license ORDER BY 1")
    monkeypatch.setattr(R, "code_known_ids", lambda: {"cc-by-4.0", "srcone-attrib-sa", "hostedx-attrib-sa"})
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == 2 and "value check" in out and rows(tgt, "SELECT * FROM license ORDER BY 1") == before


def test_m09_d1_keeps_an_old_row_that_is_still_referenced(env, d1, monkeypatch):
    """Mutants m09 / L7: a D1 series outside its source's prefix keeps the old id -> the GROUP BY gate keeps the old
    row (no dangling reference), the per-entry count check and the done-when FAIL."""
    fake, f1, _f2 = d1
    monkeypatch.setattr(R, "CHUNK", 3)
    _rc, _o, path, sha = do_list(env, ["--d1"])
    c = sqlite3.connect(f1)
    c.execute("INSERT INTO series VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", _ser("zz:odd", "hostedx", "qqfakegate_alpha-terms"))
    c.commit()
    c.close()
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", proof_copy(env), "--d1"])
    assert rc == 1 and "FAIL  econ-catalog: no listed old id is still referenced after its re-points" in out
    assert "FAIL  econ-catalog: every series re-point moved exactly the rows the GROUP BY counted (L7)" in out
    assert rows(f1, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(1,)]


def test_m15_apply_d1_after_the_flag_is_refused_before_any_write(env, d1):
    """Mutant m15: after the CUTOVER flag --apply --d1 is refused before the local half and before any D1 call."""
    fake, f1, _f2 = d1
    _rc, _o, path, sha = do_list(env, ["--d1"])
    tgt = proof_copy(env)
    before = rows(tgt, "SELECT * FROM license ORDER BY 1")
    (env["tmp"] / "CUTOVER").write_text("")
    n = len(fake.sql)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])
    assert rc == 2 and "CUTOVER" in out and fake.sql[n:] == [] and rows(tgt, "SELECT * FROM license ORDER BY 1") == before


# ------------------------------------------------------------------ the stage-3 re-review's findings (N1-N6)
@pytest.mark.parametrize("core, done, renamed, explained, want", [
    (False, True, False, True, R.FAIL), (False, False, False, True, R.FAIL), (False, True, True, True, R.FAIL),
    (True, False, False, True, R.NOTHING), (True, True, False, True, R.NOTHING), (True, False, False, False, R.NOTHING),
    (True, True, True, False, R.OK), (True, False, True, True, R.PARTIAL), (True, False, True, False, R.FAIL)])
def test_n1_n2_the_verdict_table(core, done, renamed, explained, want, capsys):
    """Re-review N1 and N2, _finish alone: a failed core check is FAIL whatever else is true; NOTHING-TO-RENAME
    only when every core check passed; PARTIAL only when a rename is in place and the class rows left are explained."""
    checks = [("local: a core check", core), ("DONE-WHEN local: the done-when", done), ("(info) a note: NO", True)]
    assert R._finish("APPLY", checks, renamed=renamed, explained=explained) == want
    word = {R.OK: "APPLY PASS", R.FAIL: "APPLY FAIL", R.NOTHING: "APPLY NOTHING-TO-RENAME",
            R.PARTIAL: "APPLY PARTIAL"}[want]
    out = capsys.readouterr().out
    assert word in out and sum(w in out for w in ("APPLY PASS", "APPLY FAIL", "NOTHING-TO-RENAME", "APPLY PARTIAL")) == 1


def test_n1_a_failed_check_is_never_reported_as_nothing_to_rename(env):
    """Re-review N1 (its rv5): every listed old row is ABSENT on the target (renamed away by someone else, not by this
    list). Nothing is renamed, but the tool's own check FAILS: the verdict is FAIL (exit 1), never NOTHING (exit 3)."""
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    c = sqlite3.connect(tgt)
    for i, old in enumerate(("qqfakegate_alpha-terms", "qqzzfakegateb-lic")):
        new = f"zzother{i}"
        c.execute("INSERT INTO license SELECT ?, name, reservable, commercial_ok, attribution_required, no_modify, url "
                  "FROM license WHERE license_id = ?", (new, old))
        for t in ("series", "source"):
            c.execute(f"UPDATE {t} SET license_id = ? WHERE license_id = ?", (new, old))
        c.execute("DELETE FROM license WHERE license_id = ?", (old,))
    c.commit()
    c.close()
    before = rows(tgt, "SELECT * FROM license ORDER BY 1")
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.FAIL and "APPLY FAIL" in out and "NOTHING-TO-RENAME" not in out and not leaks(out)
    assert "FAIL  local: no listed old id is absent for a reason other than a finished rename" in out
    assert rows(tgt, "SELECT * FROM license ORDER BY 1") == before


def test_n2_p4_a_row_whose_url_carries_a_member_gets_no_proposal(env):
    """Re-review N2 + P4: the url is never changed (R908 rule 3), so a renamed copy would keep the member and its
    apply could only FAIL. Now the row gets NO proposal (HELD: the owner's licence decision) and the other row is
    renamed (PARTIAL). A file that still proposes it (an older tool, a hand edit with its own approval) is refused
    by the apply's value recheck before any write. A KEPT member in the url is a served value: not held (R908 rule 2)."""
    url = "https://qqfakegate_alpha.example.org/terms"
    lic = [r if r[0] != "qqfakegate_alpha-terms" else r[:6] + (url,) for r in LIC]
    os.remove(env["db"])
    make_db(env["db"], lic=lic)
    _rc, _o, path, sha = do_list(env)
    data = R.parse(open(path, encoding="utf-8").read())
    x = next(e for e in data["entries"] if e["source"] == "hostedx")
    assert x["mode"] is None and "the url carries a member and is never changed" in " ".join(x["notes"])
    tgt = str(env["proof"] / "target.db")
    make_db(tgt, lic=lic)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.PARTIAL and "APPLY PARTIAL" in out and not leaks(out)
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(1,)]
    x["mode"], x["new_id"], x["new_name"] = ("new", "hostedx-attrib-sa",
                                             "Creative Commons Attribution-ShareAlike 4.0 International")
    p, sha2 = write_private(env, data)
    tgt2 = str(env["proof"] / "target2.db")
    make_db(tgt2, lic=lic)
    before = rows(tgt2, "SELECT * FROM license ORDER BY 1")
    rc2, out2 = run(["--apply", "--file", p, "--approve", approve(sha2), "--db", tgt2])
    assert rc2 == R.ERR and "value check" in out2 and rows(tgt2, "SELECT * FROM license ORDER BY 1") == before
    kept = [r if r[0] != "qqfakegate_alpha-terms" else r[:6] + ("https://qqfakekept_c.example.org/terms",)
            for r in LIC]
    os.remove(env["db"])
    make_db(env["db"], lic=kept)
    _rc3, _o3, path3, _s3 = do_list(env)
    assert next(e for e in entries(path3) if e["source"] == "hostedx")["mode"] == "new"


def test_n3_dispose_removes_every_private_list_and_names_never_collide(env):
    """Re-review N3 (its rv6, without the sleep): two --list runs in the same second get two names (a random tail),
    the second says an older list is there, and --dispose of the approved one leaves NO rename list (R1492 rule 4)."""
    rc1, out1, p1, _s1 = do_list(env)
    rc2, out2, p2, s2 = do_list(env)
    flag = "an older private rename list is in the private folder (--dispose removes every one): "
    assert rc1 == rc2 == 0 and p1 and p2 and p1 != p2
    assert flag + "NO" in out1 and flag + "YES" in out2 and not leaks(out2)
    rc, out = run(["--dispose", "--file", p2, "--approve", approve(s2)])
    assert rc == 0 and "DISPOSE PASS" in out and "PASS  no OLDER private rename list is left" in out
    assert not [n for n in os.listdir(env["priv"]) if n.startswith(R.LIST_PREFIX)]


def test_n4_a_d1_failure_after_the_local_commit_is_fail_and_says_so(env, d1, monkeypatch):
    """Re-review N4 (its rv7): the D1 half fails on its first series UPDATE, AFTER the local half committed. The run
    is FAIL (exit 1) and says the local half is committed - never REFUSED (exit 2, 'nothing was changed')."""
    fake, f1, _f2 = d1
    _rc, _o, path, sha = do_list(env, ["--d1"])

    def flaky(database, sql, params=None, *, timeout=120):
        if sql.startswith("UPDATE series"):
            raise OSError("network down near qqfakegate_alpha-terms")
        return fake(database, sql, params, timeout=timeout)
    monkeypatch.setattr(d1_remote, "query", flaky)
    tgt = proof_copy(env)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])
    assert rc == R.FAIL and "APPLY FAIL" in out and "The local half is COMMITTED" in out and not leaks(out)
    assert "REFUSED" not in out
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(0,)]
    assert rows(f1, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(1,)]


def test_n5_a_proposed_name_or_id_never_spells_another_or_a_looser_licence():
    """Re-review N5: the NEW row is checked against its own copied flags and the old row's family."""
    old = {"license_id": "o", "name": "n CC-BY-SA-4.0", "reservable": 1, "commercial_ok": 1,
           "attribution_required": 1, "no_modify": 0, "url": "https://data.example.org/terms"}
    g = T.Gate(FAKE)
    good = "Creative Commons Attribution-ShareAlike 4.0 International"

    def chk(nid, name):
        return R.check_value(nid, name, old, g, set(), set(), "new", None)
    assert chk("x-attrib-sa", good) is None                                                   # the control
    assert "contradict" in chk("x-attrib-sa", "Creative Commons Attribution-NonCommercial-ShareAlike 4.0")  # NC name
    assert "contradict" in chk("x-cc-by-nc-sa-4.0", good)                                    # the id spells NC
    assert "another licence family" in chk("x-attrib-sa", "CC-BY-SA-3.0")                    # another version
    assert R.licence_words_only(good) and R.licence_words_only("Open Government Licence v3.0")
    assert not R.licence_words_only("Otherpub " + good) and not R.licence_words_only("")


def test_n5_a_family_name_with_a_publisher_word_is_never_borrowed(env):
    """Re-review N5: the most used family-matched name carries a publisher's word - it is not borrowed by FAMILY; the
    licence-words-only name is (without the rule the publisher's name would win, 2 uses to 1)."""
    pub = "Otherpub Creative Commons Attribution-ShareAlike 4.0"
    lic = [r if r[0] != "otherpub-attrib-sa" else (r[0], pub) + r[2:] for r in LIC] + \
        [("otherpubb-attrib-sa", pub, 1, 1, 1, 0, "https://www.otherpubb.org/terms")]
    os.remove(env["db"])
    make_db(env["db"], lic=lic, src=SRC + [("srcfive", "Five", None, "otherpubb-attrib-sa", "a", None)],
            ser=SER + [_ser("srcfive:1", "srcfive", "otherpubb-attrib-sa")])
    _rc, _o, path, _s = do_list(env)
    es = entries(path)
    assert all(e["new_name"] != pub for e in es)
    x = next(e for e in es if e["source"] == "hostedx")
    assert (x["mode"], x["new_name"]) == ("new", "Creative Commons Attribution-ShareAlike 4.0 International")


def test_n6_a_json_string_inside_a_page_is_decoded(env):
    """Re-review N6: the hub page keeps JSON escapes inside its `const IDX=` script; an old id written there with an
    escape is still found (it was not before: the page is not JSON and HTML-unescaping leaves the escapes)."""
    _rc, _o, path, _sha = do_list(env)
    data = R.parse(open(path, encoding="utf-8").read())
    hub = b'<html><script>const IDX=[{"l":"qqfakegate\\u005falpha-terms","n":"x \\"y\\""}];</script></html>'
    assert "qqfakegate_alpha-terms" in R.body_text(hub) and 'x "y"' in R.body_text(hub)
    assert dict(R.http_receipt(data, env["db"], False, getter=lambda u: hub))[DONE_LIVE] is False
    plain = b"<html><p>nothing old here</p></html>"
    assert dict(R.http_receipt(data, env["db"], False, getter=lambda u: plain))[DONE_LIVE] is True


# ------------------------------------------------------------------ the stage-4 re-review's findings (P1-P7)
# P1: the exit code a REAL process gives. The driver re-applies the env fixture's patches in a child process (fake
# members only) and injects one fault; the test reads the process's own exit status, not main()'s return value.
DRIVER = r'''
import json, os, sqlite3, sys
cfg = json.load(open(sys.argv[1], encoding="utf-8"))
sys.path.insert(0, cfg["root"])
from core import catalog_path as cp
from core import cutover
from tools.selfhost import r888_licence_rename as R
from tools.selfhost import r888_licence_sweep as T
FAKE, KEPT = set(cfg["fake"]), set(cfg["kept"])
R.PRIVATE_DIR, R.PROOF_ROOTS, R.READ_COPIES = cfg["priv"], (cfg["proof"],), ()
T.LIVE_AREAS = (cfg["econ_live"],)
cp.LIVE_STORE_ROOT = cfg["live"]
cp.BUILD_PATH = cp.CHECKOUT_PATH = os.path.join(cfg["live"], "data", "build.db")
cp.LOCK_PATH = os.path.join(cfg["econ_live"], "state", "writer.lock")
cutover.FLAG_PATH = cfg["flag"]
cand, edit = T.Gate(FAKE | KEPT), T.Gate(FAKE)
R.edit_gates = lambda hosted: (T.Gate(FAKE | KEPT), cand, edit, set(KEPT))
R.tool_shas = lambda: {"b35": "5" * 40, "b32": "3" * 40}
R.inputs_clean = lambda: True
R.code_paths = lambda ids: {i: [] for i in ids}
R.code_known_ids = lambda: {"cc-by-4.0", "srcone-attrib-sa"}
R.backblaze_excludes_private = lambda: False
T.head_sha = lambda: "0" * 40
os.environ.pop("CLOUDFLARE_API_TOKEN", None)
fault = cfg["fault"]
if fault == "locked":                       # the planning read, before any write
    def locked(_con):
        raise sqlite3.OperationalError("database is locked near qqfakegate_alpha-terms")
    R.local_side = locked
elif fault == "after_commit":               # just after the local COMMIT, outside every inner catch
    real_say = R.say
    def say(text):
        real_say(text)
        if text.startswith("local transaction committed"):
            raise OSError("disk gone near qqfakegate_alpha-terms")
    R.say = say
elif fault in ("ctrl_c", "ctrl_c_twice"):   # Ctrl-C inside the transaction, after its first writes
    n = {"k": 0}
    real_exp = R._expected_row
    def expected(*a):
        n["k"] += 1
        if n["k"] == 2:
            raise KeyboardInterrupt
        return real_exp(*a)
    R._expected_row = expected
    if fault == "ctrl_c_twice":             # a second Ctrl-C inside the ROLLBACK, and no close(): a hot journal
        real_connect = cp.connect_path
        held = []
        class Con:
            def __init__(self, con):
                self.__dict__["con"] = con
            def execute(self, sql, params=()):
                if sql == "ROLLBACK":
                    raise KeyboardInterrupt
                return self.con.execute(sql, params)
            def close(self):
                held.append(self.con)
            def __getattr__(self, k):
                return getattr(self.con, k)
            def __setattr__(self, k, v):
                setattr(self.con, k, v)
        cp.connect_path = lambda p, **kw: Con(real_connect(p, **kw)) if kw.get("write") else real_connect(p, **kw)
sys.exit(R.main(cfg["argv"]))
'''


def run_child(e, argv, fault):
    cfg = {"root": ROOT, "fake": sorted(FAKE), "kept": sorted(KEPT), "priv": str(e["priv"]),
           "proof": str(e["proof"]), "econ_live": str(e["tmp"] / "econ_live"), "live": str(e["live"]),
           "flag": str(e["tmp"] / "CUTOVER"), "fault": fault, "argv": argv}
    drv, cf = e["tmp"] / "b35_driver.py", e["tmp"] / "b35_driver.json"
    drv.write_text(DRIVER, encoding="utf-8")
    cf.write_text(json.dumps(cfg), encoding="utf-8")
    envv = {k: v for k, v in os.environ.items() if k != "CLOUDFLARE_API_TOKEN"}
    envv["PYTHONDONTWRITEBYTECODE"] = "1"
    r = subprocess.run([sys.executable, str(drv), str(cf)], cwd=ROOT, capture_output=True, timeout=300, env=envv)
    return r.returncode, r.stdout.decode("utf-8", "replace") + r.stderr.decode("utf-8", "replace")


@pytest.mark.parametrize("fault, want, changed", [("locked", R.ERR, False), ("ctrl_c", R.ERR, False),
                                                  ("after_commit", R.FAIL, True), ("ctrl_c_twice", R.FAIL, False)])
def test_p1_every_stop_gets_the_exit_code_of_what_it_changed(env, fault, want, changed):
    """Re-review P1 (its rv13) and stage-5 plan review 2, in a real process: an error before any write, or a Ctrl-C
    inside the transaction (rolled back), is exit 2 with "Nothing was changed"; an error just after the COMMIT is exit
    1 with "COMMITTED"; a second Ctrl-C inside the ROLLBACK (a hot -journal left) is exit 1 naming B32 --recover -
    the rows are still unchanged (SQLite rolls the journal back on the next open)."""
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    before = rows(tgt, "SELECT * FROM license ORDER BY 1")
    code, out = run_child(env, ["--apply", "--file", path, "--approve", approve(sha), "--db", tgt], fault)
    assert code == want, (code, out[-2000:])
    assert not leaks(out) and "Traceback" not in out
    if want == R.ERR:
        assert "Nothing was changed" in out and "COMMITTED" not in out
    if changed:
        assert "APPLY FAIL: the run stopped" in out and "The local half is COMMITTED" in out
        assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(0,)]
    else:
        assert rows(tgt, "SELECT * FROM license ORDER BY 1") == before
    if fault == "ctrl_c_twice":
        assert "B32 --recover" in out and "Nothing was changed" not in out
    if fault == "ctrl_c":
        assert not os.path.exists(tgt + "-journal")


def test_p1_a_refusal_after_a_change_is_fail_not_refused(env, monkeypatch):
    """Re-review P1: a Refused that reaches main() after the run's first change is FAIL (exit 1), never exit 2."""
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    real = R.apply_local

    def then_refuse(*a, **k):
        real(*a, **k)
        raise R.Refused("a refusal after the commit")
    monkeypatch.setattr(R, "apply_local", then_refuse)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.FAIL and "The local half is COMMITTED" in out and "\nREFUSED" not in "\n" + out


def test_p2_a_listed_row_whose_source_was_withdrawn_is_not_a_fail(env):
    """Re-review P2 (its rv8): between the list and S4d one listed row's source is withdrawn (item 16 / B31) and B32's
    step (1) deletes the then unreferenced licence row. Its exposure is gone: the apply renames the other row and
    passes; the receipt agrees. test_n1 keeps the FAIL when the source still has rows."""
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    c = sqlite3.connect(tgt)
    c.execute("DELETE FROM series WHERE source_id = 'hostedx'")
    c.execute("DELETE FROM source WHERE source_id = 'hostedx'")
    c.execute("DELETE FROM license WHERE license_id = 'qqfakegate_alpha-terms'")
    c.commit()
    c.close()
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.OK and "APPLY PASS" in out and not leaks(out)
    assert "withdrawn since the list; skipped here, and a row with no source left is held on every side " \
           "(re-review P2): YES" in out
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='examplepub-attrib-sa'") == [(1,)]
    rc2, out2 = run(["--receipt", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc2 == R.OK and "RECEIPT PASS" in out2


def test_p2_a_withdrawn_source_whose_prefix_still_references_the_row_is_held_not_gone(env):
    """Stage-5 plan review 4: the source row and its series are gone, but a series under its prefix with a NULL
    source_id still references the old row. That is not "gone": it is a reference the file does not list - held (M1),
    and the gone line says NO."""
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    c = sqlite3.connect(tgt)
    c.execute("DELETE FROM series WHERE source_id = 'hostedx'")
    c.execute("DELETE FROM source WHERE source_id = 'hostedx'")
    c.execute("INSERT INTO series VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", _ser("hostedx:zz", None, "qqfakegate_alpha-terms"))
    c.commit()
    c.close()
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.PARTIAL and not leaks(out)
    assert "a referencing source the file does not list (old row kept on every side): YES" in out
    assert "(re-review P2): NO" in out
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(1,)]


def test_p2_a_withdrawal_that_reached_one_side_only_refuses_unless_item_16_says_so(env, d1):
    """Stage-5 plan review 5: the source is withdrawn locally but still has rows on D1. Under item 16 = 'delete before
    T0' that means B31 did not reach D1 - the apply refuses before any write, the receipt FAILs. With
    --withdrawals-local-only ('leave D1 frozen') the row is held on every side and the rest is renamed: PARTIAL."""
    fake, f1, _f2 = d1
    _rc, _o, path, sha = do_list(env, ["--d1"])
    tgt = proof_copy(env)
    c = sqlite3.connect(tgt)
    c.execute("DELETE FROM series WHERE source_id = 'hostedx'")
    c.execute("DELETE FROM source WHERE source_id = 'hostedx'")
    c.execute("DELETE FROM license WHERE license_id = 'qqfakegate_alpha-terms'")
    c.commit()
    c.close()
    before_l, before_d = rows(tgt, "SELECT * FROM license ORDER BY 1"), rows(f1, "SELECT * FROM license ORDER BY 1")
    n = len(fake.sql)
    argv = ["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"]
    rc, out = run(argv)
    assert rc == R.ERR and "--withdrawals-local-only" in out and not leaks(out)
    assert not any(s.startswith(("UPDATE", "INSERT", "DELETE")) for s in fake.sql[n:])
    assert rows(tgt, "SELECT * FROM license ORDER BY 1") == before_l and rows(f1, "SELECT * FROM license ORDER BY 1") == before_d
    rc2, out2 = run(argv + ["--withdrawals-local-only"])
    assert rc2 == R.PARTIAL and not leaks(out2)
    assert rows(f1, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(1,)]
    assert rows(f1, "SELECT COUNT(*) FROM license WHERE license_id='examplepub-attrib-sa'") == [(1,)]
    rec = ["--receipt", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"]
    assert run(rec)[0] == R.FAIL
    assert run(rec + ["--withdrawals-local-only"])[0] == R.PARTIAL


def test_p3_a_receipt_reads_every_side_the_file_names(env, d1):
    """Re-review P3 (its rv9): the apply held a row because of a D1-only source and ended PARTIAL; a receipt that
    does not read D1 is refused (it cannot see that hold), and --http needs --db."""
    _fake, f1, _f2 = d1
    _rc, _o, path, sha = do_list(env, ["--d1"])
    c = sqlite3.connect(f1)
    c.execute("INSERT INTO series VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", _ser("newsrc:1", "newsrc", "qqfakegate_alpha-terms"))
    c.commit()
    c.close()
    tgt = proof_copy(env)
    assert run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])[0] == R.PARTIAL
    rc, out = run(["--receipt", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.ERR and "--receipt needs --d1" in out
    rc2, out2 = run(["--receipt", "--file", path, "--approve", approve(sha), "--http"])
    assert rc2 == R.ERR and "--receipt needs --db" in out2
    rc3, out3 = run(["--receipt", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])
    assert rc3 == R.PARTIAL and "RECEIPT PARTIAL" in out3 and not leaks(out3)


@pytest.mark.parametrize("label", ["UK Open Government Licence v3.0",
                                   "Norwegian Licence for Open Government Data (NLOD) 2.0",
                                   "U.S. Government Work (public domain)"])
def test_p5_gen_sites_canonical_labels_are_licence_words(label):
    """Re-review P5 (its rv12): gen_site's own labels for OGL, NLOD and US public domain; a publisher word still fails."""
    assert R.licence_words_only(label) and not R.licence_words_only("Examplepub " + label)


def test_p6_an_escaped_id_after_a_stray_quote_is_still_decoded():
    """Re-review P6 (its rv11): one unbalanced quote earlier in the page no longer shifts the literal pairing."""
    lit = b'<script>const IDX=[{"license":"qqfakeg\\u0061te_alpha-terms"}];</script>'
    assert R._shows_id(R.body_text(b"<p>a b</p>" + lit), "qqfakegate_alpha-terms")              # the control
    assert R._shows_id(R.body_text(b'<p>a 5" b</p>' + lit), "qqfakegate_alpha-terms")
    assert R._shows_id(R.body_text(b'<p>"a" 5" "b"</p>' + lit), "qqfakegate_alpha-terms")


def test_p7_dispose_keeps_a_newer_list_and_never_deletes_a_foreign_file(env):
    """Re-review P7 and stage-5 plan review 9: --dispose of the OLDER list keeps the NEWER one (it waits for its own
    approval) and says so; an older list of another format (the B35 header, a name stamp) is deleted; a
    rename_list_* file that is not a B35 list is never deleted and FAILs with what to do."""
    _rc, _o, p1, s1 = do_list(env)
    _rc, _o, p2, _s2 = do_list(env)
    old_fmt = env["priv"] / "rename_list_20200101T000000Z_abcdef.txt"
    old_fmt.write_text(R.HEADER.split("\n", 1)[0] + "\nan older format\n", encoding="utf-8")
    rc, out = run(["--dispose", "--file", p1, "--approve", approve(s1)])
    assert rc == 0 and "DISPOSE PASS" in out and not leaks(out)
    assert "a NEWER rename list (written after the approved one, not approved) was kept for its own approval and " \
           "--dispose: YES" in out
    assert not os.path.exists(p1) and os.path.exists(p2) and not old_fmt.exists()
    foreign = env["priv"] / "rename_list_notes.txt"
    foreign.write_text("not a list", encoding="utf-8")
    _rc, _o, p3, s3 = do_list(env)
    rc2, out2 = run(["--dispose", "--file", p3, "--approve", approve(s3)])
    assert rc2 == R.FAIL and "the owner checks it, then removes it by hand" in out2 and foreign.exists()
    assert not os.path.exists(p3) and not os.path.exists(p2)          # p2 is older than p3: deleted


def test_m10_a_d1_collision_at_the_insert_is_caught_by_the_read_back(env, d1, monkeypatch):
    """Mutant m10: a colliding new row appears on D1 between the planning read and the INSERT OR IGNORE (a race the
    pre-write recheck cannot see). The read-back refuses: FAIL after the local commit, saying so."""
    fake, f1, _f2 = d1
    _rc, _o, path, sha = do_list(env, ["--d1"])
    done = []

    def racing(database, sql, params=None, *, timeout=120):
        if sql.startswith("INSERT OR IGNORE") and not done:
            done.append(1)
            c = sqlite3.connect(f1)
            c.execute("INSERT INTO license VALUES (?,?,?,?,?,?,?)", (params[0], "zz other", 1, 1, 1, 0, SA_URL))
            c.commit()
            c.close()
        return fake(database, sql, params, timeout=timeout)
    monkeypatch.setattr(d1_remote, "query", racing)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", proof_copy(env), "--d1"])
    assert rc == R.FAIL and "does not read back as expected" in out and "The local half is COMMITTED" in out
    assert not leaks(out)
    assert rows(f1, "SELECT COUNT(*) FROM series WHERE license_id='qqfakegate_alpha-terms'") == [(7,)]


def test_m45_a_local_receipt_failure_after_the_commit_is_fail_and_says_so(env, monkeypatch):
    """Mutant m45: the local receipt raises after the COMMIT -> the INNER catch makes it a FAIL line that says the
    local half is committed (not main()'s backstop)."""
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)

    def broken(*a, **k):
        raise OSError("disk gone near qqfakegate_alpha-terms")
    monkeypatch.setattr(R, "local_receipt", broken)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.FAIL and "the local receipt after the commit stopped (OSError" in out
    assert "The local half is COMMITTED" in out and "APPLY FAIL: the run stopped" not in out and not leaks(out)
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(0,)]


def test_m52_a_receipt_with_nothing_renamed_is_nothing_to_rename(env, monkeypatch):
    """Mutant m52: no listed row carries an edit member any more and nothing was applied - the receipt is
    NOTHING-TO-RENAME (exit 3), never PASS."""
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    monkeypatch.setattr(R, "edit_gates", lambda hosted: (T.Gate(FAKE | KEPT), T.Gate(FAKE | KEPT),
                                                         T.Gate({"qqnotamember"}), set(KEPT)))
    rc, out = run(["--receipt", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.NOTHING and "RECEIPT NOTHING-TO-RENAME" in out and "RECEIPT PASS" not in out


# ----------------------------------------------- the stage-5 verdict: its killing tests (k06-k20) and F1-F4
# k06, k16a, k17b and k20 are the stage-5 reviewer's (review_code/test_review_b35_s5k.py), unchanged in substance:
# each kills one stage-4 / stage-5 survivor (m06, m16a, m17, n20).
SRC_Y = SRC + [("hostedy", "Hosted Y", None, "qqfakegate_alpha-terms", "attr", None)]


def test_k06_a_prefix_series_of_another_listed_source_refuses_the_commit(env):
    """m06 alone: two LISTED sources share one class row, and a series under hostedx's prefix carries
    source_id = hostedy. hostedx's prefix re-point moves it; only the prefix COUNT check sees that, because both
    sources are listed (no M1 hold) and nothing is left referencing the old row afterwards (m18 cannot fire)."""
    ser = SER + [_ser("hostedy:1", "hostedy", "qqfakegate_alpha-terms"),
                 _ser("hostedx:zz", "hostedy", "qqfakegate_alpha-terms")]
    os.remove(env["db"])
    make_db(env["db"], src=SRC_Y, ser=ser)
    _rc, _o, path, sha = do_list(env)
    es = [e for e in entries(path) if e["old_id"] == "qqfakegate_alpha-terms"]
    assert {e["source"] for e in es} == {"hostedx", "hostedy"} and all(e["mode"] for e in es)   # the control
    tgt = str(env["proof"] / "t6.db")
    make_db(tgt, src=SRC_Y, ser=ser)
    before = rows(tgt, "SELECT series_id, license_id FROM series ORDER BY 1")
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rows(tgt, "SELECT series_id, license_id FROM series ORDER BY 1") == before
    assert rc == R.ERR and "did not move exactly the rows the GROUP BY counted" in out and not leaks(out), rc


def test_k16a_a_value_check_that_fails_only_on_d1_refuses_before_the_local_write(env, d1):
    """m16a alone: the proposed new id exists on D1 only, with other values, before the apply. The pre-write recheck
    over EVERY side refuses with nothing changed; the in-transaction recheck reads the local side only, so without
    the pre-write one the local half commits and the D1 half then refuses (FAIL, one side renamed)."""
    _fake, f1, _f2 = d1
    _rc, _o, path, sha = do_list(env, ["--d1"])
    new = next(e for e in entries(path) if e["source"] == "hostedx")["new_id"]
    c = sqlite3.connect(f1)
    c.execute("INSERT INTO license VALUES (?,?,?,?,?,?,?)", (new, "zz other", 1, 1, 1, 0, SA_URL))
    c.commit()
    c.close()
    tgt = proof_copy(env)
    before = rows(tgt, "SELECT * FROM license ORDER BY 1")
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])
    assert rows(tgt, "SELECT * FROM license ORDER BY 1") == before
    assert rc == R.ERR and not leaks(out), rc


def test_k17b_a_hand_edit_that_drops_share_alike_on_a_row_whose_url_names_no_licence(env):
    """m17 alone: the qqzz class row's url (data.examplepub.org/terms) spells no licence family, so for a hand-edited
    name and id with no family and no 'sa' no family check runs at all; only the SHARE-ALIKE equality can refuse it
    (the stage-5 reviewer's k17, on hostedx, is masked by the url's CC family check)."""
    _rc, _o, path, _sha = do_list(env)
    data = R.parse(open(path, encoding="utf-8").read())
    x = next(e for e in data["entries"] if e["old_id"] == "qqzzfakegateb-lic")
    assert x["mode"] == "new"                                                   # the control
    x["new_id"], x["new_name"] = "examplepub-terms", "Examplepub terms"
    p, sha2 = write_private(env, data)
    tgt = proof_copy(env)
    before = rows(tgt, "SELECT * FROM license ORDER BY 1")
    rc, out = run(["--apply", "--file", p, "--approve", approve(sha2), "--db", tgt])
    assert rows(tgt, "SELECT * FROM license ORDER BY 1") == before
    assert rc == R.ERR and "value check" in out, rc


def test_k20_one_of_two_listed_sources_of_a_row_withdrawn_renames_the_other_and_the_receipt_passes(env):
    """n20 (the local receipt's live-source filter) and the apply's PARTLY-gone branch: one class row is shared by two
    listed sources; one is withdrawn after the list. The row is not held (one source is still live), so only the live
    filter keeps the withdrawn entry's never-created new id out of the receipt."""
    ser = SER + [_ser("hostedy:1", "hostedy", "qqfakegate_alpha-terms")]
    os.remove(env["db"])
    make_db(env["db"], src=SRC_Y, ser=ser)
    _rc, _o, path, sha = do_list(env)
    es = [e for e in entries(path) if e["old_id"] == "qqfakegate_alpha-terms"]
    assert {e["source"] for e in es} == {"hostedx", "hostedy"} and all(e["mode"] for e in es)   # the control
    tgt = str(env["proof"] / "t20.db")
    make_db(tgt, src=SRC_Y, ser=ser)
    _withdraw(tgt, "hostedy")
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.OK and "withdrawn since the list; skipped here" in out and "(re-review P2): YES" in out, rc
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(0,)]
    rc2, _out2 = run(["--receipt", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc2 == R.OK, rc2


def _withdraw(db, source):
    c = sqlite3.connect(db)
    c.execute("DELETE FROM series WHERE source_id = ?", (source,))
    c.execute("DELETE FROM source WHERE source_id = ?", (source,))
    c.commit()
    c.close()


def _d1_failing(fake, rule):
    """The fake D1, raising a transient error on every statement `rule(sql, params)` selects."""
    def q(database, sql, params=None, *, timeout=120):
        if rule(sql, params or []):
            raise OSError("transient near qqfakegate_alpha-terms")
        return fake(database, sql, params, timeout=timeout)
    return q


def _fail_lines(out):
    return [ln for ln in out.splitlines() if ln.lstrip().startswith(("FAIL ", "APPLY FAIL"))]


def test_f1_a_rerun_whose_d1_half_fails_after_a_write_says_re_run(env, d1, monkeypatch):
    """Stage-5 F1 (its rv1) and F4 (n01, the marker on the FIRST D1 write): run 1 commits the local half and fails on
    D1; run 2 is the re-run - the local half is already applied (this run commits nothing) and D1 fails again after
    its first write. Its line says D1 may be partly done and "re-run --apply" (S4d's rule (b)), never the abort path."""
    fake, _f1, _f2 = d1
    _rc, _o, path, sha = do_list(env, ["--d1"])
    tgt = proof_copy(env)
    monkeypatch.setattr(d1_remote, "query", _d1_failing(fake, lambda s, p: s.startswith("UPDATE series")))
    argv = ["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"]
    rc1, out1 = run(argv)
    assert rc1 == R.FAIL and "The local half is COMMITTED" in out1
    rc2, out2 = run(argv)
    assert rc2 == R.FAIL and any("re-run --apply" in ln for ln in _fail_lines(out2)), _fail_lines(out2)
    assert "D1 may be partly done (a D1 write was sent)" in out2
    assert "this run committed a local change: NO; it sent a D1 write: YES" in out2 and not leaks(out2)


def test_f1_a_rerun_whose_first_d1_statement_is_a_read_never_says_no_row_was_left(env, d1, monkeypatch):
    """Stage-5 F1 (its rv2): hostedx is a RE-POINT. Run 1 re-points its SOURCE row on D1, then fails on its series.
    Run 2: local is applied, the D1 source row is re-pointed already, so the entry's first D1 statement is a READ, and
    it fails. D1 series still carry the old id: the line must not say "no row was left to change"."""
    fake, f1, f2 = d1
    lic = [r if r[0] != "srcone-attrib-sa" else r[:6] + (SA_URL,) for r in LIC]
    for p, kw in ((env["db"], {}), (f1, {}),
                  (f2, {"lic": [r for r in lic if r[0] in ("srcone-attrib-sa", "cc-by-4.0")], "src": SRC[2:4],
                        "ser": SER[8:10]})):
        os.remove(p)
        make_db(p, **({"lic": lic} | kw))
    _rc, _o, path, sha = do_list(env, ["--d1"])
    x = next(e for e in entries(path) if e["source"] == "hostedx")
    assert (x["mode"], x["new_id"]) == ("repoint", "srcone-attrib-sa")      # the control: the fixture is a re-point
    tgt = str(env["proof"] / "t2.db")
    make_db(tgt, lic=lic)
    argv = ["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"]
    monkeypatch.setattr(d1_remote, "query", _d1_failing(fake, lambda s, p: s.startswith("UPDATE series")
                                                        and p and p[0] == "srcone-attrib-sa"))
    rc1, out1 = run(argv)
    assert rc1 == R.FAIL and "The local half is COMMITTED" in out1
    assert rows(f1, "SELECT license_id FROM source WHERE source_id='hostedx'") == [("srcone-attrib-sa",)]
    monkeypatch.setattr(d1_remote, "query", _d1_failing(fake, lambda s, p: s.startswith("SELECT MAX(series_id)")
                                                        and len(p) > 2 and p[2] == "qqfakegate_alpha-terms"))
    rc2, out2 = run(argv)
    assert rc2 == R.FAIL
    assert rows(f1, "SELECT COUNT(*) FROM series WHERE license_id='qqfakegate_alpha-terms'")[0][0] > 0   # the control
    assert "no row was left to change" not in out2
    assert "This run sent no write before it stopped, but an earlier run may have left the rename partly done" in out2
    assert any("re-run --apply" in ln for ln in _fail_lines(out2)) and "it sent a D1 write: NO" in out2
    assert not leaks(out2)


def test_f1_only_the_lines_of_a_stopped_run_say_re_run_apply():
    """Stage-5 F1: S4d reads exit 1 by the text "re-run --apply" (module docstring, "How S4d reads an --apply"), so
    that text may appear only in the lines of a run that stopped part-way, never in a CHECK's text (the abort path)."""
    import ast
    with open(os.path.join(ROOT, *R.TOOL_REL.split("/")), encoding="utf-8") as f:
        tree = ast.parse(f.read())
    found = set()
    for stmt in tree.body[1:]:                                 # body[0] is the module docstring
        texts = [n.value for n in ast.walk(stmt) if isinstance(n, ast.Constant) and isinstance(n.value, str)]
        if any("re-run --apply" in t for t in texts):
            found.add(stmt.name if hasattr(stmt, "name") else stmt.targets[0].id)
    assert found == {"RERUN", "after_commit", "stopped_with_journal"}, found
    assert "re-run --apply" in R.RERUN["APPLY"] and not any("re-run --apply" in v for k, v in R.RERUN.items()
                                                            if k != "APPLY")


def test_f2_another_writers_journal_is_exit_2_never_recover(env, monkeypatch):
    """Stage-5 F2 (its rv3): another connection takes a write transaction (its live -journal) AFTER resolve_target and
    before the apply's BEGIN IMMEDIATE. The apply changes nothing (BEGIN IMMEDIATE times out): exit 2, "Nothing was
    changed" - not "run B32 --recover", which is for THIS run's cut-off ROLLBACK (test_p1 [ctrl_c_twice])."""
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    before = rows(tgt, "SELECT * FROM license ORDER BY 1")
    held, real, real_connect = [], R._resolve_apply_target, cp.connect_path

    def resolve_then_block(db, live):
        p = real(db, live)
        c = sqlite3.connect(p, timeout=0, isolation_level=None)
        c.execute("PRAGMA journal_mode=DELETE")
        c.execute("BEGIN IMMEDIATE")
        c.execute("CREATE TABLE zz_block(x)")
        held.append(c)
        return p
    monkeypatch.setattr(R, "_resolve_apply_target", resolve_then_block)
    monkeypatch.setattr(cp, "connect_path", lambda p, *, write, timeout=60.0, **kw:          # a short busy wait
                        real_connect(p, write=write, timeout=min(timeout, 1.0), **kw))
    try:
        rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
        journal = os.path.exists(tgt + "-journal")
    finally:
        for c in held:
            c.execute("ROLLBACK")
            c.close()
    assert journal                                          # the control: the other writer's journal was there
    assert rc == R.ERR and "Nothing was changed" in out and "B32 --recover" not in out and not leaks(out), rc
    assert rows(tgt, "SELECT * FROM license ORDER BY 1") == before


def test_f3_a_literal_with_many_escaped_quotes_is_decoded_in_linear_size():
    """Stage-5 F3 (its out_s5_jsbench.txt): a candidate literal never starts at an ESCAPED quote. ONE double-encoded
    JSON literal with 2,000 inner keys (a ~39 KB page) gave 504.4M decoded chars and 11.53 s with the stage-5
    lookahead; the decoded text must stay a small multiple of the page, and the enclosing literal is still decoded."""
    inner = json.dumps({"rows": [{"k": f"v{i}"} for i in range(2000)]})
    page = ("<html><script>const D=" + json.dumps(inner) + ";</script></html>").encode("utf-8")
    text = R.body_text(page)
    assert '"k": "v1999"' in text                     # the control: decoded (the raw page has \"k\": \"v1999\")
    assert len(text) < 20 * len(page), len(text)


def test_f7_the_stated_limit_a_single_quoted_js_literal_is_not_decoded_a_json_dumps_literal_is():
    """Stage-6 F7: the limit the comment above _JS_STR states. The SAME text with the SAME \\u escapes: written as
    json.dumps writes it (double-quoted) it is decoded and the old name is seen; written as a single-quoted JS
    literal whose only double quotes are escaped it is NOT decoded (no candidate starts at an escaped quote). gen_site
    writes data into its script blocks only through json.dumps, so today's pages hold only the first shape. If the
    second half fails because that shape is now decoded, correct the comment above _JS_STR, then this test."""
    old = "Old été"                                   # a non-ASCII old name: json.dumps writes \u escapes
    dumped = json.dumps('He said "' + old + '" today')        # "He said \"Old été\" today"
    single = "'" + dumped[1:-1] + "'"                         # 'He said \"Old été\" today'
    assert "\\u00e9" in dumped and '\\"' in single and old not in single     # the control: the escapes are there

    def page(lit):
        return ("<html><script>var s = " + lit + '; var t = "x";</script></html>').encode("utf-8")
    assert R._shows_name(R.body_text(page(dumped)), old)           # the json.dumps shape IS decoded
    assert not R._shows_name(R.body_text(page(single)), old)       # the stated limit: this shape is NOT decoded


class _FailAt:
    """A write connection whose execute() raises at one SQL text (stage-5 F4); everything else passes through."""

    def __init__(self, con, at):
        self.__dict__["con"], self.__dict__["at"] = con, at

    def execute(self, sql, params=()):
        if sql == self.at:
            raise sqlite3.OperationalError("disk I/O error near qqfakegate_alpha-terms")
        return self.con.execute(sql, params)

    def __getattr__(self, k):
        return getattr(self.con, k)

    def __setattr__(self, k, v):
        setattr(self.con, k, v)


def test_f4_a_commit_that_fails_is_may_be_committed_never_nothing_changed(env, monkeypatch):
    """Stage-5 F4 (n02): the local COMMIT itself fails. The run cannot know whether it landed, so it is FAIL with
    "may be COMMITTED" and "re-run --apply" - never exit 2 "Nothing was changed"."""
    _rc, _o, path, sha = do_list(env)
    tgt = proof_copy(env)
    before = rows(tgt, "SELECT * FROM license ORDER BY 1")
    real = cp.connect_path
    monkeypatch.setattr(cp, "connect_path", lambda p, **kw: _FailAt(real(p, **kw), "COMMIT") if kw.get("write")
                        else real(p, **kw))
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.FAIL and "The local half may be COMMITTED" in out and "re-run --apply" in out, rc
    assert "Nothing was changed" not in out and not leaks(out)
    assert rows(tgt, "SELECT * FROM license ORDER BY 1") == before       # this COMMIT never ran: rolled back
    assert not os.path.exists(tgt + "-journal")


def test_f4_list_removes_its_part_written_file_and_says_when_it_cannot(env, monkeypatch):
    """Stage-5 F4 (n09): a stop during --list's write removes the part-written list (it holds members in clear): exit
    2, no file left. When that removal fails too, the run is exit 1 and says the owner removes the file by hand."""
    real_remove = os.remove

    def cut(_fd):
        raise KeyboardInterrupt
    monkeypatch.setattr(R.os, "fsync", cut)
    rc, out = run(["--list", "--db", env["db"]])
    assert rc == R.ERR and "Nothing was changed" in out and not leaks(out), rc
    assert not [n for n in os.listdir(env["priv"]) if n.startswith(R.LIST_PREFIX)]

    def no_list_remove(p, *a, **k):
        if os.path.basename(str(p)).startswith(R.LIST_PREFIX):
            raise PermissionError("held")
        return real_remove(p, *a, **k)
    monkeypatch.setattr(R.os, "remove", no_list_remove)
    rc2, out2 = run(["--list", "--db", env["db"]])
    left = [n for n in os.listdir(env["priv"]) if n.startswith(R.LIST_PREFIX)]
    monkeypatch.setattr(R.os, "remove", real_remove)
    assert rc2 == R.FAIL and "could not be removed" in out2 and "the owner removes that file by hand" in out2, rc2
    assert len(left) == 1 and not leaks(out2)


def test_f4_a_stop_inside_dispose_after_a_delete_is_fail_and_a_rerun_finishes(env, monkeypatch):
    """Stage-5 F4 (n29): --dispose stops (Ctrl-C) after it deleted the older list and before the approved file: FAIL
    "may be deleted already", "re-run --dispose"; the approved file is still there, so the re-run finishes."""
    _rc, _o, p1, _s1 = do_list(env)
    _rc, _o, p2, s2 = do_list(env)                     # p2 is the approved one; p1 is older and goes first
    real_remove, n = os.remove, {"k": 0}

    def remove(p, *a, **k):
        n["k"] += 1
        if n["k"] == 2:
            raise KeyboardInterrupt
        return real_remove(p, *a, **k)
    monkeypatch.setattr(R.os, "remove", remove)
    rc, out = run(["--dispose", "--file", p2, "--approve", approve(s2)])
    monkeypatch.setattr(R.os, "remove", real_remove)
    assert rc == R.FAIL and "may be deleted already" in out and "re-run --dispose" in out and not leaks(out), rc
    assert not os.path.exists(p1) and os.path.exists(p2)
    rc2, out2 = run(["--dispose", "--file", p2, "--approve", approve(s2)])
    assert rc2 == R.OK and "DISPOSE PASS" in out2 and not os.path.exists(p2)


def test_f4_a_stop_inside_site_regen_after_its_first_page_is_fail(env, monkeypatch):
    """Stage-5 F4 (n30): --site-regen stops (Ctrl-C) after its first gen_site run: FAIL "may be partly regenerated",
    "re-run --site-regen" - never exit 2."""
    _rc, _o, path, sha = do_list(env)
    n = {"k": 0}

    class Done:
        returncode, stdout, stderr = 0, b"", b""

    def gen_site(*a, **k):
        n["k"] += 1
        if n["k"] == 2:
            raise KeyboardInterrupt
        return Done()
    monkeypatch.setattr(R.subprocess, "run", gen_site)
    rc, out = run(["--site-regen", "--file", path, "--approve", approve(sha)])
    assert rc == R.FAIL and "may be partly regenerated" in out and "re-run --site-regen" in out and not leaks(out), rc
    assert n["k"] == 2


def test_f4_http_receipt_reads_no_page_of_a_withdrawn_source(env):
    """Stage-5 F4 (n22): a source with no row left locally (P2 "gone") gets no page of its own read - only the shared
    pages - and an old value on those counts for the DONE-WHEN line only, not the core check."""
    _rc, _o, path, _sha = do_list(env)
    data = R.parse(open(path, encoding="utf-8").read())
    stale = b'{"license_id": "qqfakegate_alpha-terms"}'
    core = "live: no served body or site page shows an old id or old name of an entry the apply renamed"
    urls = []

    def getter(u):
        urls.append(u)
        return stale if ("/catalog.html" in u or "/v1/sources" in u) else b"{}"
    res = dict(R.http_receipt(data, env["db"], False, getter=getter, gone=frozenset({"hostedx"})))
    assert not any("hostedx" in u for u in urls)
    assert any("qqzzfakegateb_data" in u for u in urls)             # the control: a live source's pages are read
    assert res[core] is True and res[DONE_LIVE] is False


def test_f4_a_d1_receipt_leaves_out_an_entry_whose_source_left_d1(env, d1):
    """Stage-5 F4 (n21, side_checks' live-source filter): k20 on D1. One class row is shared by two listed sources;
    one is withdrawn on EVERY side after the list (no split withdrawal). The D1 receipt must not ask for the withdrawn
    entry's new id, which no run created."""
    _fake, f1, _f2 = d1
    ser = SER + [_ser("hostedy:1", "hostedy", "qqfakegate_alpha-terms")]
    for p in (env["db"], f1):
        os.remove(p)
        make_db(p, src=SRC_Y, ser=ser)
    _rc, _o, path, sha = do_list(env, ["--d1"])
    es = [e for e in entries(path) if e["old_id"] == "qqfakegate_alpha-terms"]
    assert {e["source"] for e in es} == {"hostedx", "hostedy"}                                  # the control
    assert all(e["mode"] and "econ-catalog" in e["sides"] for e in es)
    tgt = str(env["proof"] / "t21.db")
    make_db(tgt, src=SRC_Y, ser=ser)
    for p in (tgt, f1):
        _withdraw(p, "hostedy")
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])
    assert rc == R.OK and not leaks(out), rc
    assert rows(f1, "SELECT COUNT(*) FROM license WHERE license_id='qqfakegate_alpha-terms'") == [(0,)]
    rc2, out2 = run(["--receipt", "--file", path, "--approve", approve(sha), "--db", tgt, "--d1"])
    assert rc2 == R.OK and "RECEIPT PASS" in out2, rc2
