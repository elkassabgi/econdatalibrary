"""B35 (T0 plan rows B35 and S4d part 2; rulings v6, v8, w6; delta review VERDICT_b35.md H1, M1-M3, L1-L4; the B35
design review review_design/VERDICT_design.md H1-H2, M1-M8, L1-L12): the RENAME LIST and its APPLY for licence rows
that hosted sources or series reference and that carry a member of the withheld (gated) set.

R888 (ledger rules 1-4). This tool never prints, logs or returns a member, a licence id or name, a referencing source,
a path that names a class id, a row, or ANY count of class items (rows, sources, series, chunks, rows written). A list
of items SELECTED by the class is itself a pointer to a member (ledger draft M-20261128-B35b1), so even member-free
items are not printed. The console gets YES/NO lines, PASS/FAIL, wall times, the rows_read of whole-table scans of
`series` (never of the licence or source tables: a before/after difference there would count class rows), and for
--list the private file's path and sha256 (ruling w6). Exceptions print their TYPE and line numbers only (L5); a D1
error is re-raised by type only (core/d1_remote.query puts the HTTP body into its message, :356). Only the PRIVATE
FILE holds members; the coordinator never opens it; tests use fake members.

MATCHER (R2290 rule 3: ONE matcher). B32's tools/selfhost/r888_licence_sweep.py (Gate, history_members,
selected_members, names_token, code reading by `git cat-file`). TODAY = core.gen_denylist.committed_gate();
CANDIDATES = TODAY plus every committed version of api/worker/src/denylist.ts (a full clone is required);
EDIT SET = CANDIDATES minus B32's keep set (CLEARED/REVIEW verdict, served, hosted, carve-out anchor, written grant)
- R908 rule 2, R2257, R2289 rule 1. New values are checked against CANDIDATES with nothing subtracted, every sense,
SUBALL included.

THE CLASS. A licence row that any source or series row references (the only tables with a license_id column; any
other referencing table is refused for review) and whose text cells carry an EDIT member in any B32 sense. A row that
carries only a keep-set member is never edited (R908 rule 2); a SUBALL-only row is in the class and marked privately
(R2253). One ENTRY per (class row, referencing source).

THE RULE (the rule is reviewed, not the names). Nothing is ever substituted inside an old id, name, url or
attribution (R908 rules 1, 3); every proposed value already exists in the catalogue as a FORM that non-class rows use,
so the renamed rows are not a pattern (design review H2):
  (R) RE-POINT: an existing NON-class referenced row with EQUAL flags (reservable, commercial_ok,
      attribution_required, no_modify), the same non-empty url and the same derived properties, present so on EVERY
      side of the old row, is the target; no new row is made. Never a looser target: a re-point that drops
      no_modify would drop NO DERIVATIVES from the served source (coordinator; a test pins it).
  (N) NEW ROW, a copy of the old row's flags and url on ITS OWN side (L2) with:
      name = the name of a non-class referenced row with the same derived SHARE-ALIKE and either the same url or the
             same licence FAMILY (a fixed vocabulary read from url, then id, then name: CC codes and versions, CC0,
             ODbL, ODC-BY, PDDL, OGL, Etalab, NLOD) - the most used such name, then the first. A name borrowed by
             FAMILY (not by url) must be made of licence words only (LICENCE_WORDS and version numbers), so no
             other publisher's own licence name is copied (re-review N5). Flags are not part of the name test (code
             review M1): the worker prints NC and ND from the copied flags, not from the name;
      id   = "<S>-<suffix>": S = the referencing source id; suffix = a suffix that non-class rows of the convention
             "<their own referencing source id>-<suffix>" use with the same flags and derived properties - the most
             used, then the first (the site shows the raw id as a label, gen_site.py:467-468, so the suffix keeps
             the flag signature). When S itself carries a CANDIDATE member, the stem is the url host's registrable
             label, and only if a non-class row already has the shape "<its url host label>-<suffix>".
  DERIVED PROPERTIES (design review H1): every property the serving code reads from the licence name or id must be
  EQUAL on the old and new values. Today: SHARE-ALIKE, api/worker/src/series.ts:134-137 (copied verbatim below; a
  test pins it to the TS source). A CC family must not be contradicted (code review M1): a SHARE-ALIKE that differs
  from the family, or a flag LOOSER than it (an NC licence with commercial_ok, an ND licence without no_modify), is
  a licence defect - the row is held. A flag TIGHTER than the family is allowed (R86/R95) and noted privately.
  CHECKS on every proposed value, at --list AND again at --apply on the values read from the file (M2): the id matches
  ID_RX; neither id nor name carries a CANDIDATE member in any sense; the url, which is copied unchanged, carries no
  EDIT member (re-review P4: a row whose url does is HELD - the owner's licence decision; a kept member there is an
  allowed, served value, R908 rule 2); a licence family that the new id, the new name
  or the url spells is not contradicted by the copied flags, and the id's or name's family is the old row's (a
  version may be absent on one side; re-review N5); the id equals (case-folded) no existing licence
  id on any side, no other proposal, and no id the code already knows (gen_site.py LICENSE_LABEL and
  LICENSE_URL_FALLBACK keys, core/licenses.py RESERVABLE, EXCLUDED and is_non_commercial, L11). A row with no
  proposal is listed privately as HELD (the owner decides; owner item 40).

MODES
  --list     read-only. Local: --db = a catalogue copy under READ_COPIES or PROOF_ROOTS, opened mode=ro&immutable=1
             (BUILDER_RULES, R1940; the live build and E: are refused). D1 (--d1): over REST in process
             (core.d1_remote.query; CLOUDFLARE_API_TOKEN from the environment, never a file - M5), per database ONE
             `PRAGMA table_info(license)`, ONE licence read, ONE source read and ONE `GROUP BY source_id, license_id`
             over series (no paged walk, L4); a scan over --max-rows-read stops the run (self-metering, L3). Code
             coupling: every tracked blob at HEAD (B32's reader) for the old ids. Writes ONE private file under
             PRIVATE_DIR (open 'x'; .rgignore/.ignore placed beside it so ripgrep-based agent searches skip it, M6)
             and prints its path and sha256. When NO class row gets a proposal it writes NO file and ends
             NOTHING-TO-RENAME (exit 3, code review H1): there is nothing to approve.
  --apply    needs --file, --approve "approve <sha12>" (the first 12 hex of the file's sha256; the full file is
             re-hashed) and --db (code review M3: the local half runs on every run; --d1 alone is refused).
             REFUSES, before any write, on: a sha mismatch; the table or cost section not equal to the one re-rendered
             from the file's JSON (M2); a file with no proposal (NOTHING-TO-RENAME); --d1 after the CUTOVER flag;
             this tool's or B32's blob sha at HEAD differing from the file's (HEAD, the copy and the D1 snapshots are
             RECORDED, not bound - M1); a tracked file outside catalog/site/ and tests/ that still names an old id
             (M8: no override; B34 (1) removes the literal first); any value check on any side, the copied url's
             edit-member check included (re-review P4); a listed entry's source gone on one side while it still has
             rows on another (stage-5 plan review 5: owner item 16 = "delete before T0" deletes on both sides, B31;
             under "leave D1 frozen" pass --withdrawals-local-only). PLANNING (code review M2, M4, M5): the local side
             and every D1 database the file names are read FIRST, with ONE gate from the LOCAL source list; an old
             row is HELD ON EVERY SIDE when on any side a referencing source is not listed, it no longer carries an
             edit member, its live row differs from the file's, it is absent (a core FAIL while its source still has
             rows), or every listed source of it has no row left there (withdrawn since the list: "gone", re-review
             P2 - an entry gone on one side is skipped there).
             (1) LOCAL first (L1): --db a proof copy under PROOF_ROOTS, or --live (the build, the writers held as at
             S4, core.catalog_path.writer_lock() taken). Sidecars refused before BEGIN (B32 resolve_target);
             journal_mode=DELETE, locking_mode=NORMAL, secure_delete=ON, temp_store=MEMORY read back; BEGIN IMMEDIATE;
             ONE GROUP BY (source_id, license_id) over series and the source table inside the transaction; a class
             row with a referencing source the file does not list is HELD whole (M1); per entry: the new row
             INSERT ... SELECT from the old row (or the re-point target checked), the source row by primary key, the
             series by the PRIMARY-KEY PREFIX ['<S>:', '<S>;') AND license_id = old (M3) with its row count checked
             against the GROUP BY; then ONE DISTINCT read decides every old-row DELETE (no old-id row left, B32 verify
             N10); COMMIT. No VACUUM: S4d step 3 (B32 --vacuum) follows (H1, R2274).
             (2) then D1 with --d1, ONLY when the local half's checks passed (code review M2): per database, from
             the side read in the planning (no second scan), per entry INSERT OR IGNORE ... SELECT from D1's own old
             row and a read-back by primary key that must equal the expected row (L2); the source row by primary
             key; the series in keyset CHUNKS inside the prefix ['<S>:', '<S>;') with license_id = old in every
             predicate (no source_id predicate, M3), the rows moved per entry checked against the GROUP BY count
             (L7); the FIRST chunk's rows_read and changes are checked against their bound (4 * CHUNK + slack + 2 *
             the source's rows on other ids, L1) before any other (R492); then ONE `GROUP BY license_id` (held to
             --max-rows-read, L10) decides every old-row DELETE by primary key. Idempotent: an entry whose old row is
             gone and whose new row is present is "already applied"; a half-done run leaves D1 on the old ids for the
             rest until the re-run (before S9).
             A stop AFTER the run's first change (from just before a local COMMIT that changes rows, or the first D1
             write) is never a refusal: the run ends FAIL and its line says what is changed ("The local half is
             COMMITTED", "may be COMMITTED", "D1 may be partly done") and ends "re-run --apply (idempotent) before
             S9" (re-review N4, P1). A stop after the local half when THIS run changed nothing (a re-run) says that an
             earlier run may have left the rename partly done, and ends the same way (stage-5 F1). An error before
             that, or inside a transaction that rolled back, ends exit 2 - unless THIS run's transaction did not end
             (its ROLLBACK was cut off) and a -journal is left beside the target: then FAIL, run B32 --recover first.
             A -journal of ANOTHER writer (this run's BEGIN IMMEDIATE never succeeded) is not this run's: exit 2
             (stage-5 F2).
             VERDICT (_finish): see VERDICTS below.
  --list --dry  builds and checks the list in memory, prints the same YES/NO lines, writes NO file.
  --receipt  read-only YES/NO over EVERY side the file's proposals name (re-review P3: a receipt that reads fewer
             sides than the apply cannot find a row held on a side it skips): local (--db, always - the keep set and
             the held rows come from it, M5); D1 (--d1 when the file names a D1 database: d1_side on EVERY database,
             one metered GROUP BY source_id, license_id each; after the CUTOVER flag with D1_READ_TOKEN; after the
             cloud deletion, plan step 7, no B35 receipt can be taken - take every one before it); live reads
             (--http, with --db) of /v1/sources, /v1/catalog?source=<S>,
             one /v1/series/<id>.metadata.json, <S>.html and catalog.html, each cache-busted (or --plain, for the
             after-TTL read users get), decoded, un-escaped and case-folded in process (L2), HELD rows included in the
             old-value check (a DONE-WHEN line); aggregated over sources, never naming one (L12). No side named =
             refused (H1). The rows an apply HELD are found again the apply's way (_plan_side on every side the
             receipt reads, one gate from the local list): they are left out of the "no old id is left" checks and
             counted as explained (re-review N2). A source withdrawn locally since the list (P2) gets no page read:
             only the shared pages, for the DONE-WHEN line. A receipt after a PARTIAL apply ends PARTIAL too (exit 4).
  --site-regen  from the approved file: `catalog/gen_site.py --only <S>` per renamed source and ONE `--hub-rows`,
             their output kept from the console (gen_site prints old -> new labels, M7) - on a failure in a PRIVATE
             log beside the private file (L8); YES/NO.
  --dispose  after the receipts: deletes every OLDER rename list in PRIVATE_DIR (each --list writes one, with the
             same members in clear - re-review N3), any private gen_site log and, LAST, the approved private file
             (same --approve), and checks their absence, YES/NO (M3, R1492 rule 4). A NEWER list (waiting for its own
             approval) is kept and reported; a rename_list_* file that is not a B35 list is never deleted - a FAIL line
             says the owner checks and removes it (re-review P7). It does not check that the receipts passed (L6:
             the order is the coordinator's).
  VERDICTS (--apply and --receipt; "core" = every real check except the DONE-WHEN lines; "(info)" lines never count):
    PASS               exit 0  a rename of the list is in place, every core check and every DONE-WHEN check passes.
    FAIL               exit 1  any core check fails - whatever else is true (re-review N1: NOTHING never hides a
                               FAIL), or a DONE-WHEN check fails for a row this run DID try to rename; or the run
                               STOPPED (an error, Ctrl-C or a refusal) after its first change - its line says what is
                               changed (re-review P1); or it stopped inside ITS OWN transaction, the ROLLBACK was
                               cut off and a -journal is left (run B32 --recover first).
    REFUSED / ERROR    exit 2  a refusal or ANY error (Ctrl-C included) before the run's first change, or inside a
                               transaction that rolled back cleanly: nothing was changed (re-review N4, P1) - also
                               when ANOTHER writer's -journal is beside the target (stage-5 F2).
    NOTHING-TO-RENAME  exit 3  every core check passes and no rename of the list is in place on any side (the rule
                               found nothing, or every listed row was held): nothing to do; owner item 40.
    PARTIAL            exit 4  a rename is in place, every core check passes, and the DONE-WHEN fails ONLY for rows
                               the run did not try to rename: rows with no proposal, rows held this run, rows not on
                               the list (re-review N2). The renames are done; the rest is owner item 40.
  --list ends 0 (a file was written, or --dry), 1 (only when it could not remove its own part-written file), 2 or 3;
  --site-regen and --dispose end 0, 1, 2 (or 3: no proposal).
  How S4d reads an --apply: 0 = this step passed; 4 = passed for what was renamed, the held rows go to owner item 40
  (the receipt after it also ends 4, and reads the same sides: --db and --d1); 3 = nothing to rename, nothing changed
  (owner item 40); 2 = nothing changed: read the REFUSED / ERROR line, fix the cause, re-run; 1 = read the FAIL lines
  in this order (stage-5 F1): (a) a line naming a -journal = run B32 --recover on the same target first, then re-run
  --apply; (b) else ANY line that says "re-run --apply" = the run stopped part-way (it, or an earlier run, may have
  left a side partly done) - re-run --apply (idempotent) before S9, then read the re-run's own verdict; (c) otherwise
  a CHECK failed - the abort path, and the (info) line "this run committed a local change: YES/NO; it sent a D1
  write: YES/NO" says what that run left changed. Only (a) and (b) lines carry the text "re-run --apply".

Run from the repo root:  python tools/selfhost/r888_licence_rename.py --list --db <copy> [--d1]
"""
from __future__ import annotations

import argparse
import collections
import contextlib
import hashlib
import html
import json
import os
import pathlib
import re
import secrets
import sqlite3
import subprocess
import sys
import time
import traceback
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from core import catalog_path  # noqa: E402
from core import cutover  # noqa: E402
from core import d1_remote  # noqa: E402
from tools.selfhost import r888_licence_sweep as b32  # noqa: E402

PRIVATE_DIR = r"F:\work\econ_finish\b35_private"           # the owner's private folder (plan B35 (1)); tests patch
PROOF_ROOTS = (r"F:\work\econ_finish\b35_rename",)           # proof copies for --apply without --live; tests patch
READ_COPIES = (r"F:\work\owed_pay\20261116\catalog_copy.db",)  # --list's local input, mode=ro&immutable=1 only
TOOL_REL = "tools/selfhost/r888_licence_rename.py"
INPUTS = (TOOL_REL, b32.TOOL_REL, b32.GATE_FILE, "api/worker/src/series.ts", "catalog/gen_site.py",
          "core/licenses.py", "core/gen_denylist.py", "core/d1_remote.py", "DATABASE_LICENSES_VERBATIM.md",
          "tools/audit_license_coverage.py", "tools/audit_schedule_coverage.py")
LIC_COLS = ("license_id", "name", "reservable", "commercial_ok", "attribution_required", "no_modify", "url")
FLAG_COLS = ("reservable", "commercial_ok", "attribution_required", "no_modify")
D1_DATABASES = tuple(d1_remote.DATABASES)
CHUNK = 5000                       # series rows re-pointed per D1 statement
MAX_ROWS_READ = 40_000_000         # per whole-table scan of series (econ-catalog measured 21,633,894; L3)
FIRST_CHUNK_SLACK = 1000          # the first chunk's bound: 4 * CHUNK + this + 2 * the source's rows on OTHER ids (L1)
API_ORIGIN = "https://econdl-api.elkassabgi.workers.dev"
SITE_ORIGIN = "https://econdatalibrary.com"
ID_RX = re.compile(r"^[a-z0-9][a-z0-9._-]*$")
SKIP_CODE_PREFIXES = ("catalog/site/", "tests/")     # regenerated by --site-regen / not a writer (M8)
MARK = {"table": "=== TABLE ===", "cost": "=== COST ===", "json": "=== JSON ===", "end": "=== END ==="}
OK, FAIL, ERR, NOTHING, PARTIAL = 0, 1, 2, 3, 4   # VERDICTS in the module docstring (H1; re-review N1, N2)
LIST_PREFIX = "rename_list_"          # every --list output; --dispose removes each one (re-review N3)
# Words a licence NAME may be made of when it is borrowed by FAMILY rather than by url (re-review N5): no publisher's
# own name may be copied onto another source's licence. Version tokens ("4.0", "v3.0") are allowed besides these.
LICENCE_WORDS = frozenset({
    "creative", "commons", "attribution", "sharealike", "share", "alike", "noncommercial", "non", "commercial",
    "noderivatives", "noderivs", "no", "derivatives", "international", "license", "licence", "cc", "by", "sa", "nc",
    "nd", "igo", "unported", "generic", "public", "domain", "zero", "dedication", "universal", "cc0", "open",
    "database", "government", "data", "odbl", "odc", "pddl", "ogl", "etalab", "nlod", "ouverte", "v", "version",
    "and", "for", "of", "the",
    # re-review P5: the country words of gen_site's own canonical labels ("UK Open Government Licence v3.0",
    # "Norwegian Licence for Open Government Data (NLOD) 2.0", "U.S. Government Work (public domain)")
    "uk", "norwegian", "u.s", "work"})
_VERSION_TOKEN = re.compile(r"v?\d+(?:\.\d+)*")

Refused = b32.Refused
say, yn = b32.say, b32.yn


def _tb_lines(tb) -> list:
    return [f.lineno for f in traceback.extract_tb(tb)][-4:] if tb else []


def _hook(t, v, tb):                                   # L5: type and line numbers only, never a message
    print(f"ERROR {t.__name__} (lines {_tb_lines(tb)}); its message is withheld (R888)", flush=True)


# What THIS run has changed so far (re-review P1). main() resets it; the writers set it just before their first
# change. An error or a refusal after it is set is a FAIL that says what was changed (exit 1), never "nothing was
# changed" (exit 2). Keys: "local" (None, "maybe" = at or after the COMMIT, "done"), "d1" (a D1 write was sent),
# "other" (a sentence: --site-regen, --dispose, --list).
_RUN: dict = {}


def changed_text() -> str:
    parts = []
    if _RUN.get("local") == "done":
        parts.append("The local half is COMMITTED")
    elif _RUN.get("local") == "maybe":
        parts.append("The local half may be COMMITTED (the stop came at or after its COMMIT)")
    if _RUN.get("d1"):
        parts.append("D1 may be partly done (a D1 write was sent)")
    if _RUN.get("other"):
        parts.append(_RUN["other"])
    return "; ".join(parts)


RERUN = {"APPLY": "re-run --apply (idempotent) before S9", "SITE-REGEN": "re-run --site-regen",
         "DISPOSE": "re-run --dispose (the approved file is deleted last: while it is there a re-run finishes)",
         "LIST": "the owner removes that file by hand", "RECEIPT": "re-run --receipt"}


def stopped_after_change(mode: str, why: str) -> int:
    """re-review P1: the run stopped (an error, Ctrl-C or a refusal) AFTER it changed something: FAIL, exit 1."""
    say(f"{mode} FAIL: the run stopped ({why}) after it changed something. {changed_text()} - this is NOT "
        f"'nothing was changed': {RERUN.get(mode, 're-run it')}")
    return FAIL


# ------------------------------------------------------------------------------------------- derived properties
# api/worker/src/series.ts:134-137, verbatim in meaning (tests/test_r888_licence_rename.py pins it to the TS text):
#   const lname = String(L.name || L.id || "").toLowerCase();
#   if (/(^|[-_])sa([-_.]|\d|$)/.test(lname) || lname.includes("sharealike")) { ...SHARE-ALIKE... }
SA_RX = re.compile(r"(^|[-_])sa([-_.]|\d|$)")


def share_alike(name, lid) -> bool:
    s = str(name or lid or "").lower()
    return bool(SA_RX.search(s)) or "sharealike" in s


def signature(row: dict) -> tuple:
    return tuple(row.get(c) for c in FLAG_COLS) + (share_alike(row.get("name"), row.get("license_id")),)


_CC_URL = re.compile(r"creativecommons\.org/licenses/([a-z-]+)/(\d\.\d)(/igo)?")
_CC0_URL = re.compile(r"creativecommons\.org/publicdomain/zero/")
_CC_TXT = re.compile(r"(?<![a-z0-9])cc[-_ ]?(by(?:[-_ ](?:nc|sa|nd))*)(?:[-_ ]?(\d\.\d))?(?:[-_ ]?(igo))?(?![a-z])")
_CC_WORDS = re.compile(r"attribution((?:[- ](?:noncommercial|sharealike|noderivatives|noderivs))*)\s*(\d\.\d)?"
                       r"(\s*igo)?")
_OTHER = (("odbl", r"(?<![a-z0-9])odbl(?![a-z0-9])|open database licen[cs]e"),
          ("odc-by", r"(?<![a-z0-9])odc[-_ ]?by(?![a-z0-9])"), ("pddl", r"(?<![a-z0-9])pddl(?![a-z0-9])"),
          ("cc0", r"(?<![a-z0-9])cc0(?![a-z0-9])|cc[-_ ]zero"),
          ("ogl", r"(?<![a-z0-9])ogl(?![a-z0-9])|open government licen[cs]e"),
          ("etalab", r"etalab|licence ouverte"), ("nlod", r"(?<![a-z0-9])nlod(?![a-z0-9])"))
_WORD_CODE = {"noncommercial": "nc", "sharealike": "sa", "noderivatives": "nd", "noderivs": "nd"}


def _cc_code(raw: str) -> str:
    parts = {p for p in re.split(r"[-_ ]+", raw) if p}
    return "-".join(p for p in ("by", "nc", "nd", "sa") if p in parts)


def family(row: dict):
    """The licence family from a fixed vocabulary (url first, then id, then name). Only vocabulary is read - never a
    substring of the row is kept. None when nothing matches."""
    url = str(row.get("url") or "").lower()
    m = _CC_URL.search(url)
    if m:
        return ("cc", _cc_code(m.group(1)), m.group(2), bool(m.group(3)))
    if _CC0_URL.search(url):
        return ("cc0",)
    for text in (str(row.get("license_id") or "").lower(), str(row.get("name") or "").lower()):
        m = _CC_TXT.search(text)
        if m:
            return ("cc", _cc_code(m.group(1)), m.group(2) or "", bool(m.group(3)))
        if "creative commons" in text or text.startswith("attribution"):
            w = _CC_WORDS.search(text)
            if w:
                codes = ["by"] + [_WORD_CODE[x] for x in re.split(r"[- ]+", w.group(1)) if x in _WORD_CODE]
                return ("cc", _cc_code("-".join(codes)), w.group(2) or "", bool(w.group(3)))
        for fam, rx in _OTHER:
            if re.search(rx, text):
                return (fam,)
    return None


def family_parts(fam, row: dict) -> dict:
    """How a row's flags and derived SHARE-ALIKE relate to its CC family (code review M1). Flags may be TIGHTER than
    the licence (R86/R95: flags only tighten; the worker prints NON-COMMERCIAL and NO DERIVATIVES from the flags,
    series.ts:123 and :140) - allowed, noted privately. A flag LOOSER than the family (an NC licence with
    commercial_ok, an ND licence without no_modify) or a SHARE-ALIKE that differs from the family is a licence
    defect for the owner - the row is held."""
    out = {"sa_mismatch": False, "looser": False, "tighter": False}
    if not fam or fam[0] != "cc":
        return out
    code = set(fam[1].split("-"))
    nc_flag, nd_flag = row.get("commercial_ok") == 0, bool(row.get("no_modify"))
    out["sa_mismatch"] = ("sa" in code) != share_alike(row.get("name"), row.get("license_id"))
    out["looser"] = ("nc" in code and not nc_flag) or ("nd" in code and not nd_flag)
    out["tighter"] = ("nc" not in code and nc_flag) or ("nd" not in code and nd_flag)
    return out


def family_conflict(fam, row: dict) -> bool:
    p = family_parts(fam, row)
    return p["sa_mismatch"] or p["looser"]


def same_family(a, b) -> bool:
    """Two families name the same licence: the same kind; for CC the same code and IGO mark, and the same version
    when both carry one (a name without a version does not contradict one with it)."""
    if a[0] != b[0]:
        return False
    if a[0] != "cc":
        return True
    return a[1] == b[1] and a[3] == b[3] and (not a[2] or not b[2] or a[2] == b[2])


def licence_words_only(name) -> bool:
    """re-review N5: the name is made only of licence vocabulary and version tokens (no publisher's own name)."""
    words = [w.strip(".") for w in re.split(r"[^a-z0-9.]+", str(name or "").lower())]
    words = [w for w in words if w]
    return bool(words) and all(w in LICENCE_WORDS or _VERSION_TOKEN.fullmatch(w) for w in words)


def host_label(url) -> str | None:
    try:
        host = (urllib.parse.urlsplit(str(url or "")).hostname or "").lower()
    except ValueError:
        return None
    labels = [x for x in host.split(".") if x]
    if labels[:1] == ["www"]:
        labels = labels[1:]
    if len(labels) >= 3 and len(labels[-1]) == 2 and labels[-2] in ("co", "gov", "org", "ac", "com", "net", "edu"):
        lab = labels[-3]
    elif len(labels) >= 2:
        lab = labels[-2]
    else:
        return None
    return lab if re.fullmatch(r"[a-z0-9][a-z0-9-]*", lab) else None


# ------------------------------------------------------------------------------------------------- gates + code
def edit_gates(hosted_ids) -> tuple:
    """(today, candidates, edit gate, keep set) - bound in memory, never printed (module docstring)."""
    today = b32.load_gate()
    cand = b32.Gate(set(today.ms) | b32.history_members())
    edit, _why, keep = b32.selected_members(cand, hosted_ids)
    if not edit:
        raise Refused("the edit set is empty - refusing (an empty set is not a clean set, R900)")
    return today, cand, edit, keep


def carries(gate, row: dict) -> set:
    hit = set()
    for c in LIC_COLS:
        v = row.get(c)
        if isinstance(v, str):
            hit |= gate.cell(v)
    return hit


def tool_shas() -> dict:
    return {"b35": b32._git(["rev-parse", f"HEAD:{TOOL_REL}"]).decode().strip(),        # noqa: SLF001
            "b32": b32.tool_sha()}


def inputs_clean() -> bool:
    return b32.tree_clean(INPUTS)


def code_paths(ids) -> dict:
    """{old id: [tracked paths at HEAD that name it as a token]} - every blob read in process (B32's reader). The
    paths go only into the private file (a path list selected by the class is a pointer to a member)."""
    want = {i.lower().encode("utf-8"): i for i in ids}
    out = {i: [] for i in ids}
    if not want:
        return out
    tree = b32._git(["ls-tree", "-r", "-z", "--full-tree", "HEAD"])                     # noqa: SLF001
    ents = [e for e in tree.split(b"\x00") if e and b" blob " in e.split(b"\t")[0]]
    shas = [e.split(b"\t", 1)[0].split()[2] for e in ents]
    paths = [e.split(b"\t", 1)[1].decode("utf-8", "replace") for e in ents]
    for p, blob in zip(paths, b32._cat_blobs(shas)):                                      # noqa: SLF001
        low = blob.lower()
        for k, i in want.items():
            if k in low and b32.names_token(low, k):
                out[i].append(p)
    return out


def writer_paths(paths) -> list:
    return [p for p in paths if not p.startswith(SKIP_CODE_PREFIXES)]


def code_known_ids() -> set:
    """Licence ids the code already gives a meaning (L11), case-folded."""
    out = set()
    with open(os.path.join(ROOT, "catalog", "gen_site.py"), encoding="utf-8") as f:
        src = f.read()
    for name in ("LICENSE_LABEL", "LICENSE_URL_FALLBACK"):
        m = re.search(rf"^{name}\s*=\s*\{{(.*?)^\}}", src, re.S | re.M)
        if not m:
            raise Refused(f"gen_site.py has no readable {name} block - refusing (R900)")
        out |= {k.casefold() for k in re.findall(r"""^\s*["']([^"']+)["']\s*:""", m.group(1), re.M)}
    from core import licenses                                                           # noqa: PLC0415
    out |= {str(x).casefold() for x in set(licenses.RESERVABLE) | set(licenses.EXCLUDED)}
    with open(os.path.join(ROOT, "core", "licenses.py"), encoding="utf-8") as f:
        m = re.search(r"def is_non_commercial.*?return license_id in \{([^}]*)\}", f.read(), re.S)
    if m:
        out |= {k.casefold() for k in re.findall(r"""["']([^"']+)["']""", m.group(1))}
    return out


# ------------------------------------------------------------------------------------------------ reading sides
def _norm(p: str) -> str:
    return os.path.normcase(os.path.realpath(p))


def _under(p: str, root: str) -> bool:
    r = _norm(root).rstrip("\\/")
    return p == r or p.startswith(r + os.sep)


def open_copy_ro(db: str):
    """--list / --receipt input: a catalogue COPY, read with mode=ro&immutable=1 (BUILDER_RULES). The build, the
    live checkout and E:\\econ_live are refused (R1940)."""
    if not db or db.startswith(("\\\\", "//")):
        raise Refused("--db must name a catalogue copy file")
    # own names (copy_path, copy_uri): the plain-open guard (tests/test_catalogue_writers_lock.py) taints a NAME
    # module-wide, and `p` / `uri` take catalog_path values elsewhere in this file. This path never does: the
    # build and the live areas are refused just below, and only READ_COPIES / PROOF_ROOTS pass.
    copy_path = _norm(db)
    if not os.path.isfile(copy_path):
        raise Refused("--db names no existing file")
    live = (b32._samefile(copy_path, catalog_path.BUILD_PATH)                                     # noqa: SLF001
            or _under(copy_path, catalog_path.LIVE_STORE_ROOT) or any(_under(copy_path, a) for a in b32.LIVE_AREAS))
    if live:
        raise Refused("the live build / live checkout / E:\\econ_live is never read by --list or --receipt (R1940)")
    if not any(_under(copy_path, _norm(r)) or copy_path == _norm(r) for r in READ_COPIES + PROOF_ROOTS):
        raise Refused("--db must be a copy named in READ_COPIES or under PROOF_ROOTS")
    copy_uri = pathlib.Path(copy_path).as_uri() + "?mode=ro&immutable=1"
    con = sqlite3.connect(copy_uri, uri=True)  # plain-open: a COPY, read-only immutable (BUILDER_RULES); never the build
    con.execute("PRAGMA query_only=1")
    con.execute("PRAGMA temp_store=MEMORY")
    return con


def _lic_rows(rows) -> dict:
    out = {}
    for r in rows:
        d = dict(zip(LIC_COLS, r))
        if not isinstance(d["license_id"], str) or not d["license_id"]:
            raise Refused("a licence row has a non-text or empty license_id - review needed")
        out[d["license_id"]] = d
    return out


def check_columns(cols) -> None:
    if set(cols) != set(LIC_COLS):
        raise Refused("the license table's columns differ from the seven this tool copies - review needed (L2)")


def local_side(con) -> dict:
    """The local side: licence rows, references, nothing printed. One GROUP BY over series."""
    check_columns([str(c[1]) for c in con.execute("PRAGMA table_xinfo(license)").fetchall()])
    refs = b32.ref_columns(con, b32.schema(con))
    if {t for t, _c in refs} - {"series", "source"}:
        raise Refused("a table other than series and source has a license_id column - review needed")
    lic = _lic_rows(con.execute(f"SELECT {', '.join(LIC_COLS)} FROM license").fetchall())
    groups = [(s, l, n) for s, l, n in con.execute(
        "SELECT source_id, license_id, COUNT(*) FROM series GROUP BY source_id, license_id")]
    srcrefs = [(s, l) for s, l in con.execute("SELECT source_id, license_id FROM source")]
    return {"lic": lic, "groups": groups, "srcrefs": srcrefs, "rows_read": None}


def d1q(db: str, sql: str, params=None) -> dict:
    """ONE statement over REST (core.d1_remote.query, the D1 chokepoint). Any failure is re-raised by TYPE: the
    library's message carries the HTTP body, which can hold a row (L7)."""
    try:
        return d1_remote.query(db, sql, list(params or []))
    except Exception as e:  # noqa: BLE001
        raise Refused(f"a D1 call on one database failed ({type(e).__name__}); its message and body are withheld") \
            from None


def d1w(db: str, sql: str, params=None) -> dict:
    """A D1 WRITE statement: marks the run as changed BEFORE it is sent (re-review P1), then d1q."""
    _RUN["d1"] = True
    return d1q(db, sql, params)


def _meta(r: dict, k: str) -> int:
    return int((r.get("meta") or {}).get(k) or 0)


def token_name() -> str:
    """The token core.d1_remote.query will use (L5): D1_READ_TOKEN after the CUTOVER flag (reads only), else
    CLOUDFLARE_API_TOKEN."""
    return "D1_READ_TOKEN" if cutover.is_cut_over() else "CLOUDFLARE_API_TOKEN"


def token_present() -> bool:
    return bool(os.environ.get(token_name(), "").strip())


def d1_side(db: str, max_rows_read: int) -> dict:
    cols = [str(r.get("name")) for r in d1q(db, "PRAGMA table_info(license)").get("results") or []]
    check_columns(cols)
    lic = _lic_rows([tuple(r.get(c) for c in LIC_COLS) for r in
                     d1q(db, f"SELECT {', '.join(LIC_COLS)} FROM license").get("results") or []])
    srcrefs = [(r.get("source_id"), r.get("license_id")) for r in
               d1q(db, "SELECT source_id, license_id FROM source").get("results") or []]
    g = d1q(db, "SELECT source_id, license_id, COUNT(*) AS n FROM series GROUP BY source_id, license_id")
    rr = _meta(g, "rows_read")
    if rr > max_rows_read:
        raise Refused("a whole-table scan of series read more rows than --max-rows-read allows - stopping (L3)")
    groups = [(r.get("source_id"), r.get("license_id"), int(r.get("n") or 0)) for r in g.get("results") or []]
    return {"lic": lic, "groups": groups, "srcrefs": srcrefs, "rows_read": rr}


def references(side: dict) -> dict:
    """{licence id: {referencing source id: {"series": n, "source": bool}}}"""
    out = collections.defaultdict(lambda: collections.defaultdict(lambda: {"series": 0, "source": False}))
    for s, l, n in side["groups"]:
        if l is not None:
            out[l][s]["series"] += n
    for s, l in side["srcrefs"]:
        if l is not None:
            out[l][s]["source"] = True
    return out


# --------------------------------------------------------------------------------------------- the rule
def classify(sides: dict, edit, cand) -> dict:
    """{"class": {old id: {side: row}}, "others": [non-class referenced rows, every side], "refs": {side: refs}}"""
    refs = {k: references(v) for k, v in sides.items()}
    cls, others = {}, []
    for k, v in sides.items():
        for lid, row in v["lic"].items():
            if lid not in refs[k]:
                continue
            if carries(edit, row):
                cls.setdefault(lid, {})[k] = row
            elif not carries(cand, row):
                others.append(row)
    return {"class": cls, "others": others, "refs": refs}


def _others_index(others: list, refs: dict) -> dict:
    srcs = collections.defaultdict(set)
    for r in refs.values():
        for lid, by in r.items():
            srcs[lid] |= {s for s in by if s}
    return srcs


def check_value(new_id: str, new_name: str, old: dict, cand, taken: set, code_ids: set, mode: str,
                target: dict | None) -> str | None:
    """None when the proposal passes every check (module docstring); else the reason (private file only)."""
    if not isinstance(new_id, str) or not ID_RX.match(new_id):
        return "the new id does not match ID_RX"
    if not isinstance(new_name, str) or not new_name.strip():
        return "the new name is empty"
    if cand.cell(new_id) or cand.cell(new_name):
        return "a proposed value carries a candidate member"
    if share_alike(new_name, new_id) != share_alike(old.get("name"), old.get("license_id")):
        return "SHARE-ALIKE as the worker derives it would change (series.ts:134-137)"
    fo = family(old)
    if family_conflict(fo, old):
        return "the old row's licence family contradicts its flags"
    # re-review N5: the NEW row (its id and name, the copied url and flags) must not contradict itself, and the id
    # or name must not spell another licence than the old row's - a borrowed name is not trusted for its family
    new_row = dict(old, license_id=new_id, name=new_name)
    for f in (family({"url": old.get("url")}), family({"license_id": new_id}), family({"name": new_name})):
        if f is None:
            continue
        if family_conflict(f, new_row):
            return "a proposed id or name, or the url, spells a licence family the copied flags contradict"
        if fo is not None and not same_family(f, fo):
            return "a proposed id or name spells another licence family than the old row's"
    if mode == "new":
        if new_id.casefold() in taken or new_id.casefold() in code_ids:
            return "the new id collides with an existing, proposed or code-known licence id"
    elif mode == "repoint":
        if target is None or any(target.get(c) != old.get(c) for c in FLAG_COLS + ("url",)) \
                or signature(target) != signature(old):
            return "the re-point target is absent or differs in flags, url or derived properties"
    else:
        return "unknown mode"
    return None


def propose(S, old: dict, others: list, srcs: dict, cand, taken: set, code_ids: set) -> dict:
    sig, fam = signature(old), family(old)
    if family_conflict(fam, old):
        return {"mode": None, "why": "the old row's licence family contradicts its flags"}
    for e in sorted(others, key=lambda r: r["license_id"]):
        # a re-point needs EQUAL flags: never a target that is looser (or tighter) on any flag - a re-point to a
        # row without no_modify would drop NO DERIVATIVES from the served source (coordinator, code review M4)
        if old.get("url") and all(e.get(c) == old.get(c) for c in FLAG_COLS + ("url",)) and signature(e) == sig:
            if check_value(e["license_id"], e.get("name") or "", old, cand, taken, code_ids, "repoint", e) is None:
                return {"mode": "repoint", "new_id": e["license_id"], "new_name": e.get("name")}
    # the NAME: a name that non-class rows of the same licence use - the same url or the same family - with the
    # same SHARE-ALIKE as the worker derives it. Flags do not belong in the name test (code review M1): the worker
    # prints NC and ND from the copied flags, only SHARE-ALIKE comes from the name.
    sa = share_alike(old.get("name"), old.get("license_id"))
    names = collections.Counter()
    for e in others:
        if not e.get("name") or share_alike(e.get("name"), e.get("license_id")) != sa:
            continue
        by_url = bool(old.get("url")) and e.get("url") == old.get("url")
        # re-review N5: borrowed by FAMILY only when the name is licence words only - never a publisher's own name
        by_family = fam is not None and family(e) == fam and licence_words_only(e["name"])
        if by_url or by_family:
            names[e["name"]] += 1
    name = next((n for n, _ in sorted(names.items(), key=lambda kv: (-kv[1], kv[0])) if not cand.cell(n)), None)
    if name is None:
        return {"mode": None, "why": "no member-free name that a non-class row of the same licence uses"}
    suffixes, host_shapes = collections.Counter(), set()
    for e in others:
        if signature(e) != sig:
            continue
        lid = e["license_id"]
        for s2 in srcs.get(lid, ()):
            if lid.startswith(s2 + "-") and len(lid) > len(s2) + 1:
                suffixes[lid[len(s2) + 1:]] += 1
        h = host_label(e.get("url"))
        if h and lid.startswith(h + "-") and not any(lid.startswith(s2 + "-") for s2 in srcs.get(lid, ())):
            host_shapes.add(lid[len(h) + 1:])
    stems = []
    if isinstance(S, str) and S and not cand.cell(S):
        stems.append((S, None))
    else:
        h = host_label(old.get("url"))
        if h and not cand.cell(h):
            stems.append((h, host_shapes))
    for stem, allowed in stems:
        for sx, _n in sorted(suffixes.items(), key=lambda kv: (-kv[1], kv[0])):
            if allowed is not None and sx not in allowed:
                continue
            nid = f"{stem}-{sx}"
            if check_value(nid, name, old, cand, taken, code_ids, "new", None) is None:
                return {"mode": "new", "new_id": nid, "new_name": name}
    return {"mode": None, "why": "no conventional member-free id shape is free for this source"}


# ------------------------------------------------------------------------------------------- the private file
def _cell(v) -> str:
    return str(v).replace("|", "/").replace("\n", " ")


def render(data: dict) -> tuple:
    t = ["#  | old licence id | old name | sides | referencing source | series rows per side | source row per side | "
         "proposal | new id | new name | notes"]
    for n, e in enumerate(data["entries"], 1):
        sides = ", ".join(sorted(e["sides"]))
        ser = ", ".join(f"{k}: {e['sides'][k]['series']}" for k in sorted(e["sides"]))
        src = ", ".join(f"{k}: {'yes' if e['sides'][k]['source'] else 'no'}" for k in sorted(e["sides"]))
        notes = "; ".join(e["notes"]) or "-"
        t.append(" | ".join(_cell(x) for x in (n, e["old_id"], e["old_name"], sides, e["source"], ser, src,
                                                e["mode"] or "HELD (no proposal)", e.get("new_id") or "-",
                                                e.get("new_name") or "-", notes)))
    c = []
    for k in sorted(data["cost"]):
        v = data["cost"][k]
        c.append(f"{k}: series rows to re-point {v['series_rows']}; source rows {v['source_rows']}; licence rows "
                 f"inserted {v['inserts']} and deleted {v['deletes']}; statements about {v['statements']}; rows read "
                 f"about {v['rows_read']}")
    return "\n".join(t) + "\n", "\n".join(c) + "\n"


HEADER = """B35 RENAME LIST - PRIVATE. For the owner only (ruling w6). The coordinator never opens this file.
It holds licence ids and names that carry a withheld name, in clear. View it with a viewer that keeps no session copy
(NOT the Windows 11 Notepad app, which keeps open tabs under %LOCALAPPDATA%\\Packages\\Microsoft.WindowsNotepad_*\\
LocalState\\TabState). This folder is backed up by Backblaze unless excluded (owner item 37 covers its versions).
To approve every proposal below, reply:  approve <first 12 hex of this file's sha256>   (the coordinator gives you
the sha256). Rows marked HELD get no change (owner item 40). The apply refuses if one byte of this file changes.
"""


def compose(data: dict) -> str:
    table, cost = render(data)
    return (HEADER + MARK["table"] + "\n" + table + MARK["cost"] + "\n" + cost + MARK["json"] + "\n"
            + json.dumps(data, sort_keys=True, indent=1, ensure_ascii=False) + "\n" + MARK["end"] + "\n")


def parse(text: str) -> dict:
    """The JSON of a private file, after proving the table and cost sections are the ones it renders (M2)."""
    try:
        head, rest = text.split(MARK["table"] + "\n", 1)
        table, rest = rest.split(MARK["cost"] + "\n", 1)
        cost, rest = rest.split(MARK["json"] + "\n", 1)
        js, tail = rest.split("\n" + MARK["end"] + "\n", 1)
        data = json.loads(js)
    except Exception:  # noqa: BLE001
        raise Refused("the private file cannot be parsed") from None
    if head != HEADER or tail != "" or (table, cost) != render(data) or compose(data) != text:
        raise Refused("the private file's table or cost section is not the one its JSON renders - it was edited")
    if data.get("kind") != "b35-rename-list":
        raise Refused("the file is not a B35 rename list")
    return data


def has_proposal(data: dict) -> bool:
    return any(e.get("mode") for e in data.get("entries") or [])


def nothing(name: str, why: str) -> int:
    """H1: a run that renames nothing has its own verdict, never PASS (exit code NOTHING, not 0)."""
    say(f"{name} NOTHING-TO-RENAME: {why}")
    return NOTHING


def sha256_file(path: str) -> str:
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def _private_path(path: str, must_exist: bool) -> str:
    if not path or path.startswith(("\\\\", "//")):
        raise Refused("the private file must lie in PRIVATE_DIR")
    p = _norm(path)
    if os.path.dirname(p) != _norm(PRIVATE_DIR):
        raise Refused("the private file must lie directly in PRIVATE_DIR")
    if must_exist and not os.path.isfile(p):
        raise Refused("the private file does not exist")
    return p


def check_approval(path: str, approve: str) -> tuple:
    p = _private_path(path, must_exist=True)
    m = re.fullmatch(r"\s*approve\s+([0-9a-f]{12})\s*", approve or "")
    if not m:
        raise Refused('--approve must be the owner\'s reply: "approve <first 12 hex of the sha256>"')
    with open(p, "rb") as f:
        raw = f.read()
    sha = hashlib.sha256(raw).hexdigest()
    if sha[:12] != m.group(1):
        raise Refused("the owner's approval does not match this file's sha256 - nothing is applied")
    return p, sha, parse(raw.decode("utf-8"))


def _private_files(prefix: str) -> list:
    """Paths in PRIVATE_DIR whose name starts with `prefix` (never printed: a path list is not a count, but the names
    stay private anyway)."""
    try:
        names = os.listdir(PRIVATE_DIR)
    except FileNotFoundError:
        return []
    return [os.path.join(PRIVATE_DIR, n) for n in names if n.startswith(prefix)]


def _place_ignores() -> None:
    os.makedirs(PRIVATE_DIR, exist_ok=True)
    for n in (".rgignore", ".ignore"):
        q = os.path.join(PRIVATE_DIR, n)
        if not os.path.exists(q):
            with open(q, "w", encoding="ascii") as f:
                f.write("*\n")


def backblaze_excludes_private() -> bool | None:
    """YES/NO whether Backblaze's config MENTIONS the private folder's name (None = could not read it). A mention is
    not proof of an exclusion - an include rule mentions it too (L4) - so the line says "mentions" only."""
    try:
        with open(r"C:\ProgramData\Backblaze\bzdata\bzinfo.xml", encoding="utf-8", errors="replace") as f:
            txt = f.read().lower()
    except OSError:
        return None
    return os.path.basename(PRIVATE_DIR).lower() in txt


# ---------------------------------------------------------------------------------------------------- --list
def do_list(db: str, with_d1: bool, max_rows_read: int, dry: bool = False) -> int:
    t0 = time.time()
    if not inputs_clean():
        raise Refused("an input this tool reads from the checkout differs from HEAD or is untracked")
    con = open_copy_ro(db)
    try:
        con.execute("BEGIN")
        sides = {"local": local_side(con)}
        hosted = [r[0] for r in con.execute("SELECT source_id FROM source") if isinstance(r[0], str)]
        con.execute("COMMIT")
    finally:
        con.close()
    today, cand, edit, keep = edit_gates(hosted)
    if not b32.matcher_self_test(today):
        say("LIST FAIL: the matcher self-test failed")
        return ERR
    if with_d1:
        if cutover.is_cut_over():
            raise Refused("after the CUTOVER flag D1 is frozen - run --list without --d1 (owner item 40)")
        say(f"D1 token present in this process's environment (value never printed): {yn(token_present())}")
        if not token_present():
            raise Refused("--d1 needs CLOUDFLARE_API_TOKEN in the environment (M5); never a key file (R1685)")
        for dbn in D1_DATABASES:
            sides[dbn] = d1_side(dbn, max_rows_read)
            say(f"D1 whole-table scan of series (GROUP BY source_id, license_id): rows_read "
                f"{sides[dbn]['rows_read']:,} (one database)")
    data = build_list(sides, cand, edit, keep)
    held = any(e["mode"] is None for e in data["entries"])
    named = any(writer_paths(e["code_paths"]) for e in data["entries"])
    say(f"the class (referenced licence rows carrying an edit member) is non-empty: {yn(bool(data['entries']))}")
    say(f"a class row gets no proposal (HELD for the owner): {yn(held)}")
    say(f"a class row is matched only as a plain substring (marked in the file): "
        f"{yn(any('plain-substring hit only' in ' '.join(e['notes']) for e in data['entries']))}")
    say(f"the two sides' copies of a class row differ (marked in the file): "
        f"{yn(any('sides differ' in ' '.join(e['notes']) for e in data['entries']))}")
    say(f"a tracked file outside catalog/site/ and tests/ names an old id (--apply refuses until B34's code PR "
        f"removes it): {yn(named)}")
    bz = backblaze_excludes_private()
    say(f"Backblaze's config mentions the private folder (an exclusion is NOT proven by this): "
        f"{'UNREADABLE' if bz is None else yn(bz)}")
    say(f"an older private rename list is in the private folder (--dispose removes every one): "
        f"{yn(bool(_private_files(LIST_PREFIX)))}")
    if not has_proposal(data):
        say("LIST NOTHING-TO-RENAME: no class row gets a proposal - NO file was written (there is nothing to "
            "approve; the HELD rows are owner item 40)")
        say(f"list wall time: {time.time() - t0:.1f} s")
        return NOTHING
    text = compose(data)
    parse(text)                                            # the file must parse and re-render before it is written
    if dry:
        say("--dry: the list was built and checked in memory; NO file was written (nothing to approve)")
        say(f"list wall time: {time.time() - t0:.1f} s")
        return OK
    _place_ignores()
    # a random tail: two --list runs in the same UTC second no longer collide on the name (re-review N3)
    name = time.strftime(LIST_PREFIX + "%Y%m%dT%H%M%SZ_", time.gmtime()) + secrets.token_hex(3) + ".txt"
    p = os.path.join(PRIVATE_DIR, name)
    f = open(p, "x", encoding="utf-8", newline="\n")       # FileExistsError here: no file of THIS run to remove
    try:
        with f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        sha = sha256_file(p)
    except BaseException:
        # re-review P1: a stop during the write leaves no part-written list (members in clear) behind
        with contextlib.suppress(OSError):
            os.remove(p)
        if os.path.lexists(p):
            _RUN["other"] = ("a part-written private rename list could not be removed from the private folder (it "
                             "holds members in clear)")
        raise
    say(f"private file: {p}")
    say(f"sha256: {sha}")
    say(f"list wall time: {time.time() - t0:.1f} s")
    return OK


def build_list(sides: dict, cand, edit, keep) -> dict:
    cl = classify(sides, edit, cand)
    srcs = _others_index(cl["others"], cl["refs"])
    taken = {lid.casefold() for v in sides.values() for lid in v["lic"]}
    code_ids = code_known_ids()
    cpaths = code_paths(sorted(cl["class"]))
    entries = []
    for old_id in sorted(cl["class"]):
        rows = cl["class"][old_id]
        base_row = rows.get("local") or rows[sorted(rows)[0]]
        notes = []
        if len({json.dumps(r, sort_keys=True) for r in rows.values()}) > 1:
            notes.append("sides differ: each side copies its OWN old row's flags and url")
        hits = set().union(*(carries(edit, r) for r in rows.values()))
        if hits == {"SUBALL"}:
            notes.append("plain-substring hit only - check it is not a collision (R2253)")
        if any(isinstance(r.get("url"), str) and edit.cell(r["url"]) for r in rows.values()):
            notes.append("the url carries a member: not changed (R908 rule 3) - a licence decision for the owner")
        if writer_paths(cpaths.get(old_id, [])):
            notes.append("a tracked writer names this id: " + ", ".join(writer_paths(cpaths[old_id])))
        others_paths = [p for p in cpaths.get(old_id, []) if p.startswith(SKIP_CODE_PREFIXES)]
        if others_paths:
            notes.append("named also in generated pages or tests: " + ", ".join(others_paths))
        if family_parts(family(base_row), base_row)["tighter"]:
            notes.append("a flag is tighter than the licence family (allowed: flags only tighten, R86/R95)")
        srcset = sorted({s for k in rows for s in cl["refs"][k].get(old_id, {})}, key=lambda s: (s is None, s or ""))
        url_hit = any(url_carries(edit, r) for r in rows.values())
        for S in srcset:
            # re-review P4: a renamed copy would keep the member in its url (never changed, R908 rule 3) and its
            # apply could only FAIL - no proposal; the url is the owner's licence decision (item 40)
            pr = ({"mode": None, "why": "the url carries a member and is never changed (R908 rule 3): no proposal - "
                                       "the owner's licence decision (item 40)"} if url_hit
                  else propose(S, base_row, cl["others"], srcs, cand, taken, code_ids))
            if pr["mode"] is not None and any(signature(r) != signature(base_row) for r in rows.values()):
                pr = {"mode": None, "why": "the sides' old rows differ in flags or derived properties"}
            if pr["mode"] == "repoint":
                for k, r in rows.items():          # the target must be on EVERY side of the row, equal in flags+url
                    t = sides[k]["lic"].get(pr["new_id"])
                    if t is None or any(t.get(c) != r.get(c) for c in FLAG_COLS + ("url",)) \
                            or signature(t) != signature(r):
                        pr = {"mode": None, "why": "the re-point target is not on every side with equal flags and url"}
                        break
            if pr["mode"] == "new":
                taken.add(pr["new_id"].casefold())
            sd = {k: dict(cl["refs"][k][old_id][S]) for k in rows if S in cl["refs"][k].get(old_id, {})}
            entries.append({"old_id": old_id, "old_name": base_row.get("name"), "old_rows": rows, "source": S,
                            "sides": sd, "mode": pr["mode"], "new_id": pr.get("new_id"),
                            "new_name": pr.get("new_name"),
                            "notes": notes + ([pr["why"]] if pr["mode"] is None else []),
                            "code_paths": cpaths.get(old_id, [])})
    cost = {}
    for k, v in sides.items():
        es = [e for e in entries if k in e["sides"] and e["mode"]]
        ser = sum(e["sides"][k]["series"] for e in es)
        chunks = sum(-(-e["sides"][k]["series"] // CHUNK) for e in es)
        cost[k] = {"series_rows": ser, "source_rows": sum(1 for e in es if e["sides"][k]["source"]),
                   "inserts": sum(1 for e in es if e["mode"] == "new"),
                   "deletes": len({e["old_id"] for e in es}),
                   "statements": (0 if k == "local" else 6) + 3 * len(es) + 2 * chunks,
                   "rows_read": (2 * (v["rows_read"] or 0)) + 2 * ser + 2 * CHUNK * len(es)}
    shas = tool_shas()
    return {"kind": "b35-rename-list", "version": 1, "created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                                                                   time.gmtime()),
            "tool_sha": shas["b35"], "b32_sha": shas["b32"],
            "recorded": {"head": b32.head_sha(), "sides": sorted(sides)},
            "cand_hash": b32.set_hash(cand.ms), "keep_hash": b32.set_hash(keep),
            "entries": entries, "cost": cost}


# --------------------------------------------------------------------------------------------------- --apply
def url_carries(edit, row: dict) -> bool:
    """re-review P4: the url is COPIED unchanged (R908 rule 3), so an EDIT member in it would stay on the new row.
    The EDIT gate, not CANDIDATES (stage-5 plan review 7): a kept member in a copied url is a served, allowed value
    (R908 rule 2); CANDIDATES stay the test for the id and name, which the rule CHOOSES."""
    return isinstance(row.get("url"), str) and bool(edit.cell(row["url"]))


def recheck_entries(data: dict, sides: dict, cand, exclude=frozenset(), edit=None) -> None:
    """Design M2: every value check again, on the values read from the file, against EVERY side as it is now - per
    side, with that side's own old row and its own re-point target (code review M4). An entry held on some side
    (`exclude`) is applied nowhere and is not checked. Any failure refuses before a write. `edit`: the url check
    (re-review P4); every caller passes it."""
    if edit is None:
        raise Refused("recheck_entries needs the edit gate (re-review P4) - review needed")
    code_ids = code_known_ids()
    taken = {lid.casefold() for v in sides.values() for lid in v["lic"]}
    news = [e["new_id"].casefold() for e in data["entries"] if e["mode"] == "new"]
    if len(news) != len(set(news)):
        raise Refused("two entries of the file propose the same new id")
    for e in data["entries"]:
        if e["mode"] is None or e["old_id"] in exclude:
            continue
        own = {e["new_id"].casefold()} if any(e["new_id"] in v["lic"] for v in sides.values()) else set()
        for k in sorted(set(e["sides"]) & set(sides)):
            old = e["old_rows"].get(k)
            if old is None:
                raise Refused("an entry of the approved file has no old row for one of its sides - make a new list")
            target = sides[k]["lic"].get(e["new_id"]) if e["mode"] == "repoint" else None
            if check_value(e["new_id"], e["new_name"], old, cand, taken - own, code_ids, e["mode"], target) \
                    is not None or url_carries(edit, old):
                raise Refused("an entry of the approved file fails a value check now - make a new list")
            if e["mode"] == "new" and e["new_id"] in sides[k]["lic"] and \
                    sides[k]["lic"][e["new_id"]] != _expected_row(old, e["new_id"], e["new_name"]):
                raise Refused("a new id exists on a side with other values (a collision) - nothing is applied")


def _expected_row(old: dict, new_id: str, new_name: str) -> dict:
    r = dict(old)
    r["license_id"], r["name"] = new_id, new_name
    return r


def live_sources(side: dict) -> set:
    """Sources that still have a row on this side (re-review P2): a series row under ANY licence (NULL included) or a
    source row. An entry whose source is not here was withdrawn after the list (item 16 / B31)."""
    return {s for s, _l, _n in side["groups"]} | {s for s, _l in side["srcrefs"]}


def _state(e: dict, lic: dict, refs: dict, live: set) -> str:
    old, new = e["old_id"], e["new_id"]
    if e["source"] not in live:
        return "gone"                  # P2: its exposure left with its source - nothing to rename for it here
    if old in lic:
        return "todo"
    if new in lic and refs.get(new, {}).get(e["source"]) and not refs.get(old):
        return "done"
    return "absent"


FACTS = ("done", "absent", "gone", "held", "no_longer_member", "changed", "unlisted")


def _plan_side(data: dict, side_name: str, side: dict, edit, exclude=frozenset()) -> tuple:
    """(entries to apply on this side, old ids to HOLD ON EVERY SIDE, YES/NO facts). An entry whose source has no row
    left on this side is "gone" (re-review P2): skipped here, and when EVERY entry of an old row is gone the row is
    held on every side (owner item 40) - its exposure on this side left with its sources. An old row is held when a
    live referencing source is not listed (design M1), when it no longer carries an edit member (R908 rule 2), when
    the live old row differs from the file's (code review M4: its copy or re-point was chosen for other values), or
    when it is absent for a reason other than a finished rename while its source still has rows (a core FAIL).
    `exclude` = old ids another side holds (code review M2): skipped here too."""
    lic, refs, live = side["lic"], references(side), live_sources(side)
    by_old = collections.defaultdict(list)
    for e in data["entries"]:
        if e["mode"] and side_name in e["sides"]:
            by_old[e["old_id"]].append(e)
    todo, hold, facts = [], set(), {k: False for k in FACTS}
    for old, es_all in sorted(by_old.items()):
        states = [_state(e, lic, refs, live) for e in es_all]
        es = [e for e, s in zip(es_all, states) if s != "gone"]
        st = {s for s in states if s != "gone"}
        if not es:
            # every listed source of this row left the side. "gone" only when NOTHING here still references the old
            # id (stage-5 plan review 4: a "<S>:" series with a NULL or other source_id can) - else it is a row with
            # a referencing source the file does not list: held, as design M1
            facts["held" if refs.get(old) else "gone"] = True
            hold.add(old)
            continue
        if len(es) != len(es_all):
            facts["gone"] = True
        if st == {"done"}:
            facts["done"] = True
            continue
        if "absent" in st:
            facts["absent"] = True
            hold.add(old)
            continue
        if old in exclude:
            continue
        if not carries(edit, lic[old]):
            facts["no_longer_member"] = True
            hold.add(old)
            continue
        if any(lic[old] != e["old_rows"].get(side_name) for e in es):
            facts["changed"] = True
            hold.add(old)
            continue
        if set(refs.get(old, {})) - {e["source"] for e in es}:
            facts["held"] = True
            hold.add(old)
            continue
        todo.append((old, es))
    listed = {e["old_id"] for e in data["entries"]}            # HELD-by-the-rule rows are listed, not "unlisted"
    facts["unlisted"] = any(lid not in listed and lid in refs and carries(edit, row) for lid, row in lic.items())
    return todo, hold, facts


def apply_local(p: str, data: dict, cand, edit, exclude=frozenset()) -> tuple:
    """The local half, in ONE transaction (module docstring). `exclude` = old ids some side holds (code review M2).
    Returns (a rename of the list is in place here after the run, old ids newly held inside the transaction,
    facts) - the caller holds those on D1 too."""
    con = catalog_path.connect_path(p, write=True, timeout=30.0)
    con.isolation_level = None
    try:
        for pragma, want in (("journal_mode=DELETE", "delete"), ("locking_mode=NORMAL", "normal"),
                             ("secure_delete=ON", 1)):
            r = con.execute(f"PRAGMA {pragma}").fetchone()
            if r is None or r[0] != want:
                raise Refused(f"PRAGMA {pragma.split('=')[0]} did not read back as required")
        con.execute("PRAGMA temp_store=MEMORY")
        if con.execute("PRAGMA secure_delete").fetchone()[0] != 1 or \
                con.execute("PRAGMA temp_store").fetchone()[0] != 2:
            raise Refused("secure_delete / temp_store do not read back 1 / MEMORY")
        t_tx = time.time()
        con.execute("BEGIN IMMEDIATE")
        _RUN["tx_open"] = True        # stage-5 F2: from here a -journal beside the target is THIS run's (hot_journal)
        ok = False
        try:
            side = local_side(con)
            refs = references(side)
            todo, hold, facts = _plan_side(data, "local", side, edit, exclude)
            recheck_entries(data, {"local": side}, cand, set(exclude) | hold, edit=edit)
            cols = ", ".join(LIC_COLS[2:])
            for old, es in todo:
                for e in es:
                    S, new = e["source"], e["new_id"]
                    if e["mode"] == "new":
                        cur = con.execute(f"SELECT {', '.join(LIC_COLS)} FROM license WHERE license_id = ?",
                                          (new,)).fetchone()
                        exp = _expected_row(side["lic"][old], new, e["new_name"])
                        if cur is not None:
                            if dict(zip(LIC_COLS, cur)) != exp:
                                raise Refused("a new id exists locally with other values - a collision")
                        else:
                            con.execute(f"INSERT INTO license ({', '.join(LIC_COLS)}) SELECT ?, ?, {cols} "
                                        f"FROM license WHERE license_id = ?", (new, e["new_name"], old))
                    elif new not in side["lic"]:
                        raise Refused("a re-point target is absent locally")
                    n_src = con.execute("UPDATE source SET license_id = ? WHERE source_id IS ? AND license_id = ?",
                                        (new, S, old)).rowcount
                    if n_src != (1 if refs[old][S]["source"] else 0):
                        raise Refused("a source re-point did not change exactly the expected row")
                    n_ser = 0
                    if isinstance(S, str) and S:
                        n_ser = con.execute("UPDATE series SET license_id = ? WHERE series_id >= ? AND series_id < ? "
                                            "AND license_id = ?", (new, S + ":", S + ";", old)).rowcount
                    if n_ser != refs[old][S]["series"]:
                        raise Refused("the series re-point by primary-key prefix did not move exactly the rows the "
                                      "GROUP BY counted (a series id outside '<source>:'?) - nothing committed")
            left = {r[0] for r in con.execute("SELECT DISTINCT license_id FROM series")} | \
                {r[0] for r in con.execute("SELECT DISTINCT license_id FROM source")}
            for old, _es in todo:
                if old in left:
                    raise Refused("an old id is still referenced after its re-points - nothing committed")
                if con.execute("DELETE FROM license WHERE license_id = ?", (old,)).rowcount != 1:
                    raise Refused("an old-id licence delete did not remove exactly one row")
            if todo:                   # re-review P1: from here a stop is "may be COMMITTED", never "nothing changed"
                _RUN["local"] = "maybe"
            con.execute("COMMIT")
            _RUN["tx_open"] = False
            if todo:
                _RUN["local"] = "done"
            ok = True
        finally:
            if not ok:
                with contextlib.suppress(Exception):
                    con.execute("ROLLBACK")
                    _RUN["tx_open"] = False       # only a ROLLBACK that RETURNED ends it (a cut-off one leaves it set)
        say(f"local transaction committed; it changed a row: {yn(bool(todo))} ({time.time() - t_tx:.1f} s, "
            f"BEGIN IMMEDIATE to COMMIT)")
    finally:
        con.close()
    return bool(todo) or facts["done"], hold - set(exclude), facts


def fact_lines(side: str, f: dict) -> list:
    """Receipt lines from one side's facts: one real check (absent) and the reasons a row was held (info)."""
    return [(f"{side}: no listed old id is absent for a reason other than a finished rename (or its source left)",
             not f["absent"]),
            (f"(info) {side}: an entry was already applied (re-run): {yn(f['done'])}", True),
            (f"(info) {side}: a listed entry's source has no row left on this side - withdrawn since the list; "
             f"skipped here, and a row with no source left is held on every side (re-review P2): {yn(f['gone'])}",
             True),
            (f"(info) {side}: a class row is HELD - a referencing source the file does not list (old row kept on "
             f"every side): {yn(f['held'])}", True),
            (f"(info) {side}: a listed row no longer carries an edit member (skipped on every side, R908 rule 2): "
             f"{yn(f['no_longer_member'])}", True),
            (f"(info) {side}: a listed old row changed since the list (held on every side, code review M4): "
             f"{yn(f['changed'])}", True),
            (f"(info) {side}: a class row is NOT on the approved list (owner item 40): {yn(f['unlisted'])}", True)]


def apply_d1(db: str, data: dict, side: dict, cand, edit, exclude, max_rows_read: int) -> tuple:
    """The D1 half on one database, from the side read before the local half (no second scan). `cand` / `edit`
    come from the LOCAL source list (code review M5, R1492 rule 2); `exclude` = old ids some side holds (M2).
    Returns (checks, done-when checks, a rename of the list is in place here after the run, the referenced class ids
    left - in memory only)."""
    refs = references(side)
    todo, hold, _facts = _plan_side(data, db, side, edit, exclude)
    if hold - set(exclude):
        raise Refused("D1 holds a row the planning did not - the sides moved during the run; re-run")
    recheck_entries(data, {db: side}, cand, set(exclude), edit=edit)
    cols = ", ".join(LIC_COLS)
    first, miscount = True, False
    for old, es in todo:
        for e in es:
            S, new = e["source"], e["new_id"]
            if e["mode"] == "new":
                exp = _expected_row(side["lic"][old], new, e["new_name"])
                d1w(db, f"INSERT OR IGNORE INTO license ({cols}) SELECT ?, ?, {', '.join(LIC_COLS[2:])} FROM license "
                        f"WHERE license_id = ?", [new, e["new_name"], old])
                back = d1q(db, f"SELECT {cols} FROM license WHERE license_id = ?", [new]).get("results") or []
                if len(back) != 1 or {c: back[0].get(c) for c in LIC_COLS} != exp:
                    raise Refused("D1's new licence row does not read back as expected (a collision?) - stopped")
            elif new not in side["lic"]:
                raise Refused("a re-point target is absent on D1")
            if refs[old][S]["source"]:
                d1w(db, "UPDATE source SET license_id = ? WHERE source_id = ? AND license_id = ?", [new, S, old])
            if not (isinstance(S, str) and S):
                continue
            # L1: the first SELECT walks the prefix from '<S>:' and passes over the source's rows on OTHER ids (on a
            # re-run: the rows already moved), so its bound grows with them - still far below a whole-table scan
            other = sum(n for s2, l2, n in side["groups"] if s2 == S and l2 != old)
            bound = 4 * CHUNK + FIRST_CHUNK_SLACK + 2 * other
            cur, op, moved = S + ":", ">=", 0
            while True:
                r = d1q(db, f"SELECT MAX(series_id) AS b FROM (SELECT series_id FROM series WHERE series_id {op} ? "
                            f"AND series_id < ? AND license_id = ? ORDER BY series_id LIMIT ?)",
                        [cur, S + ";", old, CHUNK])
                rows = r.get("results") or []
                b = rows[0].get("b") if rows else None
                if b is None:
                    break
                u = d1w(db, f"UPDATE series SET license_id = ? WHERE series_id {op} ? AND series_id <= ? "
                            f"AND license_id = ?", [new, cur, b, old])
                moved += _meta(u, "changes")
                if first:
                    rr = _meta(r, "rows_read") + _meta(u, "rows_read")
                    within = rr <= bound and _meta(u, "changes") <= CHUNK
                    say(f"D1 first chunk measured: rows_read and changes within their bound: {yn(within)}")
                    if not within:
                        raise Refused("the first chunk cost more than its bound - stopped before any other (R492)")
                    first = False
                cur, op = b, ">"
            if moved != refs[old][S]["series"]:            # L7: the count the GROUP BY gave for (S, old)
                miscount = True
    g = d1q(db, "SELECT license_id, COUNT(*) AS n FROM series GROUP BY license_id")
    say(f"D1 whole-table scan of series after the re-points: rows_read {_meta(g, 'rows_read'):,} (one database)")
    if _meta(g, "rows_read") > max_rows_read:                # L10: held to the same meter as every other scan
        raise Refused("a whole-table scan of series read more rows than --max-rows-read allows - stopping before "
                      "the deletes (a re-run finishes them, L3)")
    left = {r.get("license_id") for r in g.get("results") or []} | \
        {r.get("license_id") for r in d1q(db, "SELECT license_id FROM source").get("results") or []}
    still, bad_delete = False, False
    for old, _es in todo:
        if old in left:
            still = True
            continue
        if _meta(d1w(db, "DELETE FROM license WHERE license_id = ?", [old]), "changes") != 1:
            bad_delete = True
    lic = _lic_rows([tuple(r.get(c) for c in LIC_COLS) for r in
                     d1q(db, f"SELECT {', '.join(LIC_COLS)} FROM license").get("results") or []])
    class_left = {lid for lid, row in lic.items() if lid in left and carries(edit, row)}
    return ([(f"{db}: no listed old id is still referenced after its re-points", not still),
             (f"{db}: every old-id licence delete removed exactly one row", not bad_delete),
             (f"{db}: every series re-point moved exactly the rows the GROUP BY counted (L7)", not miscount)],
            [(f"DONE-WHEN {db}: no referenced licence row carries an edit member", not class_left)],
            bool(todo) or _facts["done"], class_left)


def _resolve_apply_target(db: str, live: bool) -> str:
    saved = b32.PROOF_ROOTS
    b32.PROOF_ROOTS = PROOF_ROOTS
    try:
        return b32.resolve_target(db, live)
    finally:
        b32.PROOF_ROOTS = saved


def preflight(data: dict) -> None:
    if not inputs_clean():
        raise Refused("an input this tool reads from the checkout differs from HEAD or is untracked")
    shas = tool_shas()
    if shas["b35"] != data.get("tool_sha") or shas["b32"] != data.get("b32_sha"):
        raise Refused("this tool or B32's tool changed since the list was made - make a new list")
    olds = sorted({e["old_id"] for e in data["entries"] if e["mode"]})
    if any(writer_paths(v) for v in code_paths(olds).values()):
        raise Refused("a tracked file outside catalog/site/ and tests/ still names an old id - B34 (1) removes the "
                      "literal first; there is no override (M8)")


def do_apply(path: str, approve: str, db: str, live: bool, with_d1: bool, max_rows_read: int,
             local_only: bool = False) -> int:
    """Order (code review M2, M3, M5): every refusal that needs no write first; then EVERY side is read and planned
    together, so an old row held on one side is held on all; the local half; the D1 half only when the local
    half's own checks pass; a failure after the local commit is a FAIL that says so (re-review N4). The verdict is
    _finish's (module docstring VERDICTS: PASS, FAIL, NOTHING-TO-RENAME, PARTIAL)."""
    t0 = time.time()
    _p, _sha, data = check_approval(path, approve)
    say("the owner's approval matches the file's sha256 and the table is the one its JSON renders: YES")
    if not has_proposal(data):
        return nothing("APPLY", "the approved file has no proposal - nothing was changed")
    if not db:
        raise Refused("--apply needs --db: the local half runs first on every run, a finished one re-runs as "
                      "'already applied' (L1, R908 rule 4, code review M3) - nothing was changed")
    if with_d1:
        if cutover.is_cut_over():
            raise Refused("after the CUTOVER flag D1 is frozen - the D1 half cannot run (item 40 after T0); nothing "
                          "was changed")
        say(f"D1 token present in this process's environment (value never printed): {yn(token_present())}")
        if not token_present():
            raise Refused(f"--d1 needs {token_name()} in the environment (M5); never a key file (R1685)")
    preflight(data)
    p = _resolve_apply_target(db, live)
    _RUN["target"] = p                     # stage-5 plan review 2: main() looks for a hot -journal beside it
    d1s =[dbn for dbn in D1_DATABASES if with_d1 and any(dbn in e["sides"] for e in data["entries"] if e["mode"])]
    checks, done_when, applied, facts, left = [], [], {}, {}, set()
    lock = catalog_path.writer_lock() if live else contextlib.nullcontext()
    with lock:
        if live and catalog_path._held is None:                             # noqa: SLF001
            raise Refused("the writer lock is not held")
        con = catalog_path.connect_path(p, write=False)
        try:
            hosted = [r[0] for r in con.execute("SELECT source_id FROM source") if isinstance(r[0], str)]
            pre = {"local": local_side(con)}
        finally:
            con.close()
        _t, cand, edit, keep = edit_gates(hosted)       # ONE gate for every side, from the LOCAL list (M5, R1492)
        if b32.set_hash(keep) != data.get("keep_hash"):
            say("(info) the keep set differs from the list's: every listed row is re-checked against it")
        for dbn in d1s:
            pre[dbn] = d1_side(dbn, max_rows_read)
            say(f"D1 whole-table scan of series before the apply: rows_read {pre[dbn]['rows_read']:,} (one database)")
        exclude, facts = holds(data, pre, edit)          # M2: a row held on ANY side is held on EVERY side
        split = split_withdrawal(data, pre)
        if split and not local_only:                     # stage-5 plan review 5: before any write, nothing changed
            raise Refused("a listed entry's source is gone on one side and still has rows on another - owner item 16 "
                          "= 'delete before T0' deletes on both sides (B31): check B31's receipt; under 'leave D1 "
                          "frozen' re-run with --withdrawals-local-only - nothing was changed")
        checks.append(split_line(split, local_only))
        recheck_entries(data, pre, cand, exclude, edit=edit)   # every side, before any write
        applied["local"], hold_tx, f_tx = apply_local(p, data, cand, edit, exclude)
        # from here the local half is COMMITTED: no failure below may end REFUSED ("nothing changed", re-review N4)
        exclude |= hold_tx
        facts["local"] = {k: facts["local"][k] or f_tx[k] for k in FACTS}
        try:
            lr, lw, l_left = local_receipt(p, data, cand, edit, exclude=exclude,
                                           connect=lambda q: catalog_path.connect_path(q, write=False))
            checks += lr
            done_when += lw
            left |= l_left
        except Exception as e:  # noqa: BLE001 - after the commit every failure is a FAIL that says so (N4)
            checks.append(after_commit("the local receipt after the commit", e))
    if d1s:
        if not all(g for _t2, g in checks):
            checks.append(("D1: the D1 half starts only after the local half's checks pass - it was NOT started "
                           "(code review M2)", False))
        else:
            for i, dbn in enumerate(d1s):
                try:
                    c, w, applied[dbn], d_left = apply_d1(dbn, data, pre[dbn], cand, edit, exclude, max_rows_read)
                except Exception as e:  # noqa: BLE001 - a D1 failure after the local commit is a FAIL (N4)
                    checks.append(after_commit("the D1 half on one database", e))
                    if d1s[i + 1:]:
                        checks.append(("D1: a later database was NOT started after that failure", False))
                    break
                checks += c
                done_when += w
                left |= d_left
    for k in pre:
        checks += fact_lines(k, facts[k])
    checks.append((f"(info) the file has rows HELD by the rule (no proposal; owner item 40): "
                   f"{yn(any(e['mode'] is None for e in data['entries']))}", True))
    checks.append((f"(info) a listed row is held on every side this run (M2): {yn(bool(exclude))}", True))
    # re-review P1: a FAIL of a CHECK after a change must say what stays changed (an error-stop says it in its line)
    checks.append((f"(info) this run committed a local change: {yn(_RUN.get('local') == 'done')}; it sent a D1 "
                   f"write: {yn(bool(_RUN.get('d1')))}", True))
    say(f"apply wall time: {time.time() - t0:.1f} s")
    return _finish("APPLY", checks + done_when, renamed=any(applied.values()),
                   explained=left_explained(data, exclude, left))


def _finish(name: str, checks, renamed: bool = True, explained: bool = False) -> int:
    """The VERDICTS of the module docstring. "core" = every real check except the DONE-WHEN lines.
    core fails                                   -> FAIL (re-review N1: NOTHING-TO-RENAME never hides a failed check)
    core passes, nothing renamed                 -> NOTHING-TO-RENAME (H1: never PASS, never exit 0)
    core passes, renamed, every DONE-WHEN passes -> PASS
    core passes, renamed, a DONE-WHEN fails      -> PARTIAL when `explained` (every class row left is one the run did
                                                    not try to rename, re-review N2), else FAIL."""
    real = [(t, g) for t, g in checks if not t.startswith("(info) ")]
    info = [t[len("(info) "):] for t, _g in checks if t.startswith("(info) ")]
    core_ok = all(g for t, g in real if not t.startswith("DONE-WHEN "))
    done_ok = all(g for t, g in real if t.startswith("DONE-WHEN "))
    if not core_ok or (renamed and done_ok) or (renamed and not explained):
        return b32._receipt(name, real, info=info, not_covered=NOT_COVERED)             # noqa: SLF001
    for text, good in real:
        say(f"  {'PASS' if good else 'FAIL'}  {text}")
    for text in info:
        say(f"  INFO  {text}")
    if not renamed:
        return nothing(name, "no rename of the list is in place on any side after this run, and every check other "
                             "than DONE-WHEN passed")
    for text in NOT_COVERED:
        say(f"  NOT COVERED  {text}")
    say(f"{name} PARTIAL: every rename of the list that was tried is in place and its checks pass; the DONE-WHEN "
        f"fails only for rows this run did not try to rename (no proposal, held, or not on the list) - owner item 40")
    return PARTIAL


NOT_COVERED = ("the residue of the old cells: secure_delete=ON zeroes them in the pages this transaction writes; "
               "free pages and page slack are cleared by S4d step 3 (B32 --vacuum)",
               "D1 Time Travel keeps the pre-rename rows for 30 days (B33's list)",
               "Backblaze versions of the private file and of any F: copy (owner item 37)",
               "E:'s untracked files (code_paths reads tracked blobs at HEAD only)")


# ------------------------------------------------------------------------------------------------- --receipt
def local_receipt(p: str, data: dict, cand, edit, connect=None, exclude=frozenset(), side=None) -> tuple:
    """(checks of the renames themselves, DONE-WHEN checks, the referenced class ids left - in memory only, never
    printed). `exclude` = old ids held this run: their rows are expected to stay, and the DONE-WHEN check then FAILS
    for them (H1); _finish decides whether that is PARTIAL (re-review N2). `side`: already read (--receipt)."""
    if side is None:
        con = connect(p) if connect else open_copy_ro(p)
        try:
            side = local_side(con)
        finally:
            con.close()
    refs = references(side)
    live = live_sources(side)            # re-review P2: an entry whose source left this side is not checked here
    mine = [e for e in data["entries"] if e["mode"] and "local" in e["sides"] and e["old_id"] not in exclude
            and e["source"] in live]
    olds, news = {e["old_id"] for e in mine}, {e["new_id"] for e in mine}
    left = {lid for lid, row in side["lic"].items() if lid in refs and carries(edit, row)}
    dangling = bool({l for l in refs if l is not None} - set(side["lic"]))
    return ([("local: no old id of the list is left (row or reference)",
              not (olds & (set(side["lic"]) | set(refs)))),
             ("local: every new or target row of the list is present and referenced",
              all(n in side["lic"] and n in refs for n in news)),
             ("local: no dangling licence reference", not dangling),
             ("local: no -journal / -wal beside the file", not any(os.path.lexists(p + s) for s in b32.SIDE))],
            [("DONE-WHEN local: no referenced licence row carries an edit member (HELD rows and rows not on the list "
              "fail it)", not left)],
            left)


def side_checks(dbn: str, data: dict, side: dict, edit, exclude=frozenset()) -> tuple:
    """--receipt on one D1 database, from its side read (d1_side: one GROUP BY source_id, license_id, metered).
    (checks, DONE-WHEN checks, the referenced class ids left - in memory only)."""
    refs = references(side)
    lic, refd = side["lic"], {l for l in refs if l is not None}
    live = live_sources(side)            # re-review P2
    mine = [e for e in data["entries"] if e["mode"] and dbn in e["sides"] and e["old_id"] not in exclude
            and e["source"] in live]
    olds, news = {e["old_id"] for e in mine}, {e["new_id"] for e in mine}
    left = {lid for lid, row in lic.items() if lid in refd and carries(edit, row)}
    return ([(f"{dbn}: no old id of the list is left (row or reference)", not (olds & (set(lic) | refd))),
             (f"{dbn}: every new or target row of the list is present and referenced", news <= (set(lic) & refd))],
            [(f"DONE-WHEN {dbn}: no referenced licence row carries an edit member", not left)],
            left)


def holds(data: dict, sides: dict, edit) -> tuple:
    """(old ids held on EVERY side, facts per side) - the apply's own planning (_plan_side), shared by --apply and
    --receipt so a receipt excludes exactly the rows an apply holds (code review M2; re-review N2)."""
    exclude, facts = set(), {}
    for k, v in sides.items():
        _todo, hold, facts[k] = _plan_side(data, k, v, edit)
        exclude |= hold
    return exclude, facts


def split_withdrawal(data: dict, sides: dict) -> bool:
    """Stage-5 plan review 5: a listed entry's source has no row left on one side read and still has rows on another.
    Under owner item 16 = "delete before T0" a withdrawal reaches BOTH sides (B31), so this means it did not, and
    withdrawn data may still be served; under "leave D1 frozen" it is the expected state (withdrawals go to the local
    catalogue only) and the caller passes --withdrawals-local-only."""
    live = {k: live_sources(v) for k, v in sides.items()}
    for e in data["entries"]:
        if not e["mode"]:
            continue
        on = {e["source"] in live[k] for k in e["sides"] if k in sides}
        if on == {True, False}:
            return True
    return False


def split_line(split: bool, local_only: bool) -> tuple:
    if local_only:
        return (f"(info) a listed entry's source is gone on one side and still has rows on another (expected: "
                f"--withdrawals-local-only, owner item 16 = 'leave D1 frozen'): {yn(split)}", True)
    return ("no listed entry's source is gone on one side while it still has rows on another (owner item 16 = "
            "'delete before T0': B31 deletes on both sides - else check B31's receipt; under 'leave D1 frozen' pass "
            "--withdrawals-local-only)", not split)


def left_explained(data: dict, exclude, left) -> bool:
    """re-review N2: every referenced class row left on a side read after the run is one the run did NOT try to
    rename - an old id with a no-proposal entry, an old id held this run, or an id that is not on the list at all.
    A NEW id of the list that still carries a member (its url is never changed, R908 rule 3) is not explained."""
    none_old = {e["old_id"] for e in data["entries"] if e["mode"] is None}
    listed = {e["old_id"] for e in data["entries"]} | {e["new_id"] for e in data["entries"] if e["mode"]}
    return all(lid in none_old or lid in exclude or lid not in listed for lid in left)


def after_commit(what: str, e: BaseException) -> tuple:
    """re-review N4: a failure after the local COMMIT is a FAIL that says so - never REFUSED ("nothing changed")."""
    why = str(e) if isinstance(e, Refused) else f"{type(e).__name__}; its message is withheld (R888)"
    state = changed_text()          # re-review P1: what this run really changed, not an assumed sentence
    if not state:
        # stage-5 F1 (its rv2): a re-run whose first D1 statement is a read can stop here while D1 series still carry
        # the old id - so never "no row was left to change"
        return (f"{what} stopped ({why}). This run sent no write before it stopped, but an earlier run may have left "
                f"the rename partly done (D1 series may still carry an old id) - this is NOT 'nothing was changed': "
                f"re-run --apply (idempotent) before S9", False)
    return (f"{what} stopped ({why}). {state} - this is NOT 'nothing was changed': re-run --apply (idempotent) "
            f"before S9 (re-review N4)", False)


def _get(url: str) -> bytes | None:
    req = urllib.request.Request(url, headers={"User-Agent": "econdl-ops-receipt/1"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.read() if r.status == 200 else None
    except Exception:  # noqa: BLE001 - the type is not even printed: a URL can name a source (L12)
        return None


# A double-quoted JSON / JS string literal, as a LOOKAHEAD (re-review P6): a candidate literal starts at every double
# quote that has no backslash before it, so one unbalanced quote earlier in the page no longer shifts the pairing of
# every later literal; a mis-paired candidate can only ADD text (a false "old value seen" fails closed). Only
# candidates that hold a backslash are decoded. Stage-5 F3: a candidate never starts at an ESCAPED quote (the
# `(?<!\\)`): one that did scanned to the end of the enclosing literal, so a literal with many escaped quotes cost
# O(n^2) (its 38.9 KB double-encoded case took 11.53 s). For a DOUBLE-quoted literal it loses nothing: such a
# candidate's text is part of its enclosing literal, which is decoded from its own opening quote (an opening quote
# never follows a backslash). It DOES lose one shape (stage-6 F7): a SINGLE-quoted JS literal whose only double quotes
# are escaped, e.g. 'He said \"Old été\" today' - no candidate starts inside it, so its \u escapes are not
# decoded and an old value written that way is NOT seen (fail-open; 48543a188 and 0bd019ebb decoded it). Today's
# pages cannot hold that shape: catalog/gen_site.py writes data into its script blocks only through json.dumps
# (double-quoted) and its inline script blocks hold no Python interpolation (stage-6 reviewer, by reading). A change
# that writes single-quoted data literals must first extend this decode. test_f7 pins the limit both ways. Every
# start is now an unescaped quote and its scan stops at the next unescaped quote or line end, so the scans do not
# overlap. MEASURED 2026-11-28 on the stage-5 reviewer's pages (one machine): the 38.9 KB literal 0.031 s and 201,491
# chars (stage 5: 12.19 s, 504.4M), a 660.9 KB one 0.246 s; the 4.24 MB IDX line 1.16 s, the same chars as the
# 48543a188 pairing regex. tests/test_r888_licence_rename.py test_f3 pins the decoded size (linear in the page).
_JS_STR = re.compile(r'(?<!\\)(?="([^"\\\r\n]*(?:\\.[^"\\\r\n]*)*)")')


def body_text(b: bytes) -> str:
    """A served body as the user reads it (L2): UTF-8, JSON string values un-escaped, HTML entities un-escaped,
    case-folded (Unicode, not ASCII-only). A JSON string INSIDE an HTML page (the hub's `const IDX=` line keeps
    `\\"` and `\\uXXXX`) is decoded too (re-review N6): every double-quoted literal that holds a backslash, in the raw
    page and in its HTML-unescaped form, is added decoded. Each part is kept raw AND HTML-unescaped."""
    t = b.decode("utf-8", "replace")
    parts = []
    for src in (t, html.unescape(t)):
        for m in _JS_STR.finditer(src):
            if "\\" in m.group(1):
                try:
                    parts.append(json.loads('"' + m.group(1) + '"'))
                except ValueError:
                    pass

    def walk(x):
        if isinstance(x, str):
            parts.append(x)
        elif isinstance(x, dict):
            for k, v in x.items():
                walk(k)
                walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)
    try:
        walk(json.loads(t))
    except ValueError:
        pass
    joined = "\n".join([t] + parts)
    return (joined + "\n" + html.unescape(joined)).casefold()


def _shows_id(text: str, lid) -> bool:
    return isinstance(lid, str) and bool(lid) and b32.names_token(text.encode("utf-8"), lid.casefold().encode("utf-8"))


def _shows_name(text: str, name) -> bool:
    return isinstance(name, str) and bool(name.strip()) and name.casefold() in text


def http_receipt(data: dict, db: str, plain: bool, getter=_get, exclude=frozenset(),
                 gone=frozenset()) -> list:
    """Live reads, classified in process. The old id / old name check is split (re-review N2): for the entries the
    apply renamed (a proposal, not held - `exclude`) it is a core check; over EVERY entry, HELD ones included, it is
    a DONE-WHEN line (the done-when is about every class row, H1). The new-licence check covers the renamed ones.
    `gone` = sources with no row left locally (re-review P2): their own pages are not read (withdrawn), only the
    shared pages, and their entries count for the DONE-WHEN line only."""
    nonce = "" if plain else secrets.token_hex(6)
    q = (lambda u: u) if plain else (lambda u: u + ("&" if "?" in u else "?") + "b35=" + nonce)
    con = open_copy_ro(db) if db else None
    unmeasured, old_seen, new_missing, label_raw = False, False, False, False
    old_seen_renamed = False
    pages = {"sources": getter(q(f"{API_ORIGIN}/v1/sources")), "hub": getter(q(f"{SITE_ORIGIN}/catalog.html"))}
    for k in pages:
        unmeasured |= pages[k] is None
    for e in data["entries"]:
        if not isinstance(e["source"], str) or not e["source"]:
            continue
        S = e["source"]
        if S in gone:
            for t in (None if b is None else body_text(b) for b in (pages["sources"], pages["hub"])):
                if t is not None and (_shows_id(t, e["old_id"]) or _shows_name(t, e["old_name"])):
                    old_seen = True
            continue
        bodies = [pages["sources"], pages["hub"],
                  getter(q(f"{API_ORIGIN}/v1/catalog?source={urllib.parse.quote(S)}&limit=5")),
                  getter(q(f"{SITE_ORIGIN}/{urllib.parse.quote(S)}.html"))]
        if con is not None:
            sid = con.execute("SELECT series_id FROM series WHERE series_id >= ? AND series_id < ? ORDER BY "
                              "series_id LIMIT 1", (S + ":", S + ";")).fetchone()
            if sid:
                bodies.append(getter(q(f"{API_ORIGIN}/v1/series/{urllib.parse.quote(sid[0], safe='')}"
                                       f".metadata.json")))
        texts = [None if b is None else body_text(b) for b in bodies]
        renamed = bool(e["mode"]) and e["old_id"] not in exclude
        for t in texts:
            if t is None:
                unmeasured = True
            elif _shows_id(t, e["old_id"]) or _shows_name(t, e["old_name"]):
                old_seen = True
                old_seen_renamed |= renamed
        page = texts[3]
        if renamed and page is not None:
            if not _shows_id(page, e["new_id"]) and not _shows_name(page, e["new_name"]):
                new_missing = True
            if _shows_id(page, e["new_id"]) and not _shows_name(page, e["new_name"]):
                label_raw = True
    if con is not None:
        con.close()
    return [("live: no served body or site page shows an old id or old name of an entry the apply renamed",
             not old_seen_renamed),
            ("DONE-WHEN live: no served body or site page shows an old id or old name of the list (HELD rows "
             "included)", not old_seen),
            ("live: every renamed source's page shows its new licence", not new_missing),
            ("live: every read could be measured (HTTP 200)", not unmeasured),
            (f"(info) live: a renamed source's page shows the raw new id rather than a human label: {yn(label_raw)}",
             True)]


def do_receipt(path: str, approve: str, db: str, with_d1: bool, http: bool, plain: bool, max_rows_read: int,
               local_only: bool = False) -> int:
    """Read-only. Every side named is read ONCE (local: the copy; D1: d1_side on EVERY database - one metered GROUP
    BY source_id, license_id each, H1), the rows an apply holds are found the apply's way (holds), and _finish gives
    the verdict (module docstring VERDICTS)."""
    _p, _sha, data = check_approval(path, approve)
    if not has_proposal(data):
        return nothing("RECEIPT", "the approved file has no proposal")
    if not (db or with_d1 or http):
        raise Refused("--receipt needs --db, --d1 and/or --http: a receipt that measures nothing is not a PASS (H1)")
    if with_d1 and not db:
        raise Refused("--receipt --d1 needs --db: the keep set comes from the LOCAL source list (code review M5)")
    # re-review P3: a receipt that reads FEWER sides than the apply cannot find a row the apply held on a side it
    # does not read, and would FAIL a PARTIAL - so it reads every side the file's proposals name (--http too: its
    # held rows are found on the sides). After the CUTOVER flag D1 is still read, with D1_READ_TOKEN.
    named = {k for e in data["entries"] if e["mode"] for k in e["sides"]}
    if not db and ("local" in named or http):
        raise Refused("--receipt needs --db: the file names the local side (and --http finds the held rows on the "
                      "sides) - a receipt reads every side the apply read (re-review P3)")
    if named - {"local"} and not with_d1:
        raise Refused("--receipt needs --d1: the file names a D1 database - a receipt reads every side the apply "
                      "read (re-review P3); after the CUTOVER flag D1 is read with D1_READ_TOKEN, and after the cloud "
                      "deletion (plan step 7) no B35 receipt can be taken: take every one before it")
    sides, edit = {}, None
    if db:
        con = open_copy_ro(db)
        try:
            hosted = [r[0] for r in con.execute("SELECT source_id FROM source") if isinstance(r[0], str)]
            sides["local"] = local_side(con)
        finally:
            con.close()
        _t, cand, edit, _k = edit_gates(hosted)
        if with_d1:
            say(f"D1 token present in this process's environment (value never printed): {yn(token_present())}")
            if not token_present():
                raise Refused(f"--d1 needs {token_name()} in the environment (M5, L5)")
            for dbn in D1_DATABASES:
                sides[dbn] = d1_side(dbn, max_rows_read)
                say(f"D1 whole-table scan of series (receipt): rows_read {sides[dbn]['rows_read']:,} (one database)")
    exclude, facts = holds(data, sides, edit) if sides else (set(), {})
    checks, left = [], set()
    if "local" in sides:
        lr, lw, l_left = local_receipt(db, data, cand, edit, exclude=exclude, side=sides["local"])
        checks += lr + lw
        left |= l_left
    for dbn in (k for k in sides if k != "local"):
        c, w, d_left = side_checks(dbn, data, sides[dbn], edit, exclude)
        checks += c + w
        left |= d_left
    for k in sides:
        checks += fact_lines(k, facts[k])
    checks.append(split_line(split_withdrawal(data, sides), local_only))     # stage-5 plan review 5
    if http:
        # re-review P2: a source withdrawn locally has no page to read - only the shared pages are read for it
        gone = frozenset(e["source"] for e in data["entries"]) - live_sources(sides["local"])
        checks += http_receipt(data, db, plain, exclude=exclude, gone=gone)
    # renamed: an entry reads as applied on a side read (--db is always read: re-review P3)
    renamed = any(f["done"] for f in facts.values())
    return _finish("RECEIPT", checks, renamed=renamed, explained=left_explained(data, exclude, left))


# -------------------------------------------------------------------------------------- --site-regen, --dispose
SITE_LOG_PREFIX = "site_regen_"


def _run_gen_site(args) -> bool:
    """gen_site's output never reaches the console (it prints old -> new labels, M7). On a failure it is kept in a
    PRIVATE log beside the private file, so the failure can be diagnosed (L8); --dispose removes it."""
    r = subprocess.run([sys.executable, os.path.join(ROOT, "catalog", "gen_site.py"), *args], cwd=ROOT,
                       capture_output=True)
    if r.returncode != 0:
        _place_ignores()
        q = os.path.join(PRIVATE_DIR, time.strftime(SITE_LOG_PREFIX + "%Y%m%dT%H%M%SZ_", time.gmtime())
                         + secrets.token_hex(3) + ".log")
        with open(q, "xb") as f:
            f.write(b"args: " + " ".join(args).encode("utf-8") + b"\n--- stdout\n" + r.stdout
                    + b"\n--- stderr\n" + r.stderr)
        say(f"gen_site failed; its output is kept privately in: {q}")
    return r.returncode == 0


def do_site_regen(path: str, approve: str, runner=_run_gen_site) -> int:
    _p, _sha, data = check_approval(path, approve)
    if not has_proposal(data):
        return nothing("SITE-REGEN", "the approved file has no proposal")
    srcs = sorted({e["source"] for e in data["entries"] if e["mode"] and isinstance(e["source"], str)})
    if srcs:                                  # re-review P1: from here a stop is not "nothing was changed"
        _RUN["other"] = "site pages under catalog/site/ may be partly regenerated"
    ok = all(runner(["--only", s]) for s in srcs)
    ok = ok and (not srcs or runner(["--hub-rows", ",".join(srcs)]))
    return b32._receipt("SITE-REGEN", [("every renamed source page and the hub rows were regenerated "  # noqa: SLF001
                                        "(output kept from the console)", ok)],
                        info=["the Pages deploy is the owner's Pages:Edit step (owner item 39); then --receipt --http"])


_STAMP = re.compile(r"^" + re.escape(LIST_PREFIX) + r"(\d{8}T\d{6}Z)_")


def _list_key(q: str):
    """(created_utc, mtime_ns) of a private rename list, or None when the file is not a B35 list. A list of THIS
    format is read by parse(); a list of an OLDER format, or a part-written one (it starts with the B35 header line
    but does not parse), is ordered by its file name's UTC stamp (stage-5 plan review 9). mtime_ns only breaks a tie."""
    try:
        with open(q, "rb") as f:
            text = f.read().decode("utf-8", "replace")
        mt = os.stat(q).st_mtime_ns
    except OSError:
        return None
    try:
        return (str(parse(text).get("created_utc") or ""), mt)
    except Exception:  # noqa: BLE001 - any other shape is not this format; the header and name decide below
        pass
    m = _STAMP.match(os.path.basename(q))
    if m and text.startswith(HEADER.split("\n", 1)[0]):
        s = m.group(1)
        return (f"{s[0:4]}-{s[4:6]}-{s[6:8]}T{s[9:11]}:{s[11:13]}:{s[13:15]}Z", mt)
    return None


def do_dispose(path: str, approve: str) -> int:
    """re-review P7: the approved file, every OLDER rename list (each --list writes one, members in clear - re-review
    N3) and every private gen_site log are deleted; a NEWER list (written after the approved one, waiting for its own
    approval) is kept and reported; a rename_list_* file that is not a B35 list is never deleted (a FAIL line says what
    to do). The approved file goes LAST, so a stop part-way leaves it for a re-run. Each absence is then checked."""
    p, _sha, data = check_approval(path, approve)
    mine = (str(data.get("created_utc") or ""), os.stat(p).st_mtime_ns)
    older, newer, foreign = [], [], []
    for q in _private_files(LIST_PREFIX):
        if _norm(q) == _norm(p):
            continue
        k = _list_key(q)
        if k is None:
            foreign.append(q)
        elif k <= mine:
            older.append(q)
        else:
            newer.append(q)
    _RUN["other"] = "some private files of this --dispose may be deleted already"      # re-review P1
    for q in older + _private_files(SITE_LOG_PREFIX) + [p]:
        with contextlib.suppress(OSError):          # a file that stays FAILs its absence check below
            if os.path.lexists(q):
                os.remove(q)
    checks = [("the private file is absent after the delete", not os.path.lexists(p)),
              ("no OLDER private rename list is left (every --list output up to the approved one, R1492 rule 4)",
               not any(os.path.lexists(q) for q in older)),
              ("every other rename_list_* file in the private folder is a B35 list (one that is not may hold members "
               "in clear: the owner checks it, then removes it by hand)", not foreign),
              ("no private gen_site log is left (L8)", not _private_files(SITE_LOG_PREFIX))]
    return b32._receipt("DISPOSE", checks,                                                    # noqa: SLF001
                        info=[f"a NEWER rename list (written after the approved one, not approved) was kept for its "
                              f"own approval and --dispose: {yn(bool(newer))}",
                              "Backblaze versions of it fall under owner item 37",
                              "the order (every receipt PASS first) is the coordinator's: this tool does not check it "
                              "(L6)"])


# ------------------------------------------------------------------------------------------------------- main
def main(argv=None) -> int:
    sys.excepthook = _hook
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    m = ap.add_mutually_exclusive_group(required=True)
    for f in ("--list", "--apply", "--receipt", "--site-regen", "--dispose"):
        m.add_argument(f, action="store_true")
    ap.add_argument("--db", default="")
    ap.add_argument("--live", action="store_true")
    ap.add_argument("--d1", action="store_true")
    ap.add_argument("--http", action="store_true")
    ap.add_argument("--plain", action="store_true")
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--file", default="")
    ap.add_argument("--approve", default="")
    ap.add_argument("--max-rows-read", type=int, default=MAX_ROWS_READ)
    ap.add_argument("--withdrawals-local-only", action="store_true",
                    help="owner item 16 = 'leave D1 frozen': a listed source withdrawn locally may still have rows on "
                         "D1 (without it that state refuses the apply and FAILs the receipt)")
    a = ap.parse_args(argv)
    _RUN.clear()
    mode = next(k for k in ("list", "apply", "receipt", "site_regen", "dispose") if getattr(a, k))
    mode = mode.upper().replace("_", "-")
    try:
        if a.list:
            return do_list(a.db, a.d1, a.max_rows_read, a.dry)
        if a.apply:
            return do_apply(a.file, a.approve, a.db, a.live, a.d1, a.max_rows_read, a.withdrawals_local_only)
        if a.receipt:
            return do_receipt(a.file, a.approve, a.db, a.d1, a.http, a.plain, a.max_rows_read,
                              a.withdrawals_local_only)
        if a.site_regen:
            return do_site_regen(a.file, a.approve)
        return do_dispose(a.file, a.approve)
    except (Refused, cutover.CutoverRefused) as e:
        why = str(e) if isinstance(e, Refused) else f"the CUTOVER guard refused ({type(e).__name__})"
        if changed_text():
            return stopped_after_change(mode, f"REFUSED: {why}")
        if hot_journal():
            return stopped_with_journal(f"REFUSED: {why}")
        say(f"REFUSED: {why}")
        return ERR
    except BaseException as e:  # noqa: BLE001 - re-review P1: EVERY other error, Ctrl-C included, gets an exit code
        if isinstance(e, SystemExit):
            raise
        why = f"ERROR {type(e).__name__} (lines {_tb_lines(e.__traceback__)}); its message is withheld (R888)"
        if changed_text():
            return stopped_after_change(mode, why)
        if hot_journal():
            return stopped_with_journal(why)
        say(f"{why}. Nothing was changed: the stop came before this run's first change, or inside a transaction that "
            f"was rolled back - read it, fix the cause and re-run (exit 2)")
        return ERR


def hot_journal() -> bool:
    """Stage-5 plan review 2: an interrupted ROLLBACK (a second Ctrl-C) leaves a -journal beside the apply target.
    Stage-5 F2 (its rv3): resolve_target refuses sidecars before BEGIN, but ANOTHER writer can open a transaction
    after it - its live -journal is not this run's. So a journal counts only while THIS run's transaction is open:
    its BEGIN IMMEDIATE succeeded and neither its COMMIT nor its ROLLBACK returned (apply_local's "tx_open")."""
    t = _RUN.get("target")
    return bool(t) and bool(_RUN.get("tx_open")) and any(os.path.lexists(t + s) for s in b32.SIDE)


def stopped_with_journal(why: str) -> int:
    say(f"APPLY FAIL: the run stopped ({why}) inside the local transaction and a -journal / -wal is left beside the "
        f"target. SQLite rolls it back on the next open, so the rows are unchanged, but B32 --vacuum refuses until "
        f"B32 --recover runs: run B32 --recover on the same target first, then re-run --apply (exit 1, not 2)")
    return FAIL


if __name__ == "__main__":
    sys.exit(main())
