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


def test_n2_a_renamed_row_that_still_carries_a_member_is_fail_not_partial(env):
    """Re-review N2: PARTIAL only when every class row left is one the run did NOT try to rename. A class row whose
    URL carries a member is renamed in id and name, but its url is never changed (R908 rule 3): the NEW row still
    carries the member, so the DONE-WHEN fails for a row the run did rename -> FAIL, not PARTIAL."""
    lic = [r if r[0] != "qqfakegate_alpha-terms" else r[:6] + ("https://qqfakegate_alpha.example.org/terms",)
           for r in LIC]
    os.remove(env["db"])
    make_db(env["db"], lic=lic)
    _rc, _o, path, sha = do_list(env)
    x = next(e for e in entries(path) if e["source"] == "hostedx")
    assert x["mode"] == "new" and "the url carries a member" in " ".join(x["notes"])
    tgt = str(env["proof"] / "target.db")
    make_db(tgt, lic=lic)
    rc, out = run(["--apply", "--file", path, "--approve", approve(sha), "--db", tgt])
    assert rc == R.FAIL and "APPLY FAIL" in out and "FAIL  DONE-WHEN local" in out and not leaks(out)
    assert "APPLY PARTIAL" not in out
    assert rows(tgt, "SELECT COUNT(*) FROM license WHERE license_id='hostedx-attrib-sa'") == [(1,)]


def test_n3_dispose_removes_every_private_list_and_names_never_collide(env):
    """Re-review N3 (its rv6, without the sleep): two --list runs in the same second get two names (a random tail),
    the second says an older list is there, and --dispose of the approved one leaves NO rename list (R1492 rule 4)."""
    rc1, out1, p1, _s1 = do_list(env)
    rc2, out2, p2, s2 = do_list(env)
    flag = "an older private rename list is in the private folder (--dispose removes every one): "
    assert rc1 == rc2 == 0 and p1 and p2 and p1 != p2
    assert flag + "NO" in out1 and flag + "YES" in out2 and not leaks(out2)
    rc, out = run(["--dispose", "--file", p2, "--approve", approve(s2)])
    assert rc == 0 and "DISPOSE PASS" in out and "PASS  no other private rename list is left" in out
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
