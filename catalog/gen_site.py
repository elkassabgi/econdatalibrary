"""Discoverable static catalog generator.

Reads the central metadata registry (data/catalog.db: source / license / series)
plus the operational sidecar (catalog/catalog.json) and emits, under catalog/site/:

  * <source>.html         one landing page per dataset (registered source), each
                          embedding a VALID schema.org/Dataset JSON-LD block
                          (the thing Google Dataset Search indexes) AND an inline
                          Croissant (schema.org JSON-LD) block.
  * sitemap.xml           every indexable page (datasets + hub/info pages), at the
                          extensionless URL the host actually serves, each with a
                          <lastmod> proven against the previous build's content
                          hash (catalog/sitemap_state.json) rather than the run date.
  * index.html            a simple client-side searchable index of all datasets.

Design rules (ARCHITECTURE.md s3, STRATEGY.md):
  - The registry is the single source of truth. License / attribution / terms
    come from the `source` + `license` tables -- never invented.
  - License is a re-serve gate. For NON-reservable sources (license.reservable=0)
    the page advertises distribution as "metadata only" and the JSON-LD omits any
    downloadable distribution + sets isAccessibleForFree accordingly -- we never
    imply we redistribute restricted data.
  - no sameAs is emitted for a mirror that does not exist; our own domain is
    the canonical landing URL.
  - No fabricated metadata. Every field traces to the DB or catalog.json. Fields
    we don't have are simply omitted.

Run:  python tools/refresh_served_facts.py      # FIRST, every build: measure what the API serves
      python catalog/gen_site.py               # refuses if catalog/served_facts.json is missing,
                                               # older than SERVED_FACTS_MAX_AGE_HOURS, or lacks a page source
"""
from __future__ import annotations

import hashlib
import html
import json
import os
import re
import sqlite3
import sys
import unicodedata
from datetime import date, datetime

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)


def _catalogue_ro(timeout: float = 120):
    """The catalogue, READ-ONLY, through core.catalog_path (t0_ready legacy-catalogue, 2026-11-16): this
    checkout's data/catalog.db before T0, as before; after T0 the build only. A missing file raises
    sqlite3.OperationalError, as the `file:...?mode=ro` open did."""
    if ROOT not in sys.path:
        sys.path.insert(0, ROOT)
    from core import catalog_path                                       # noqa: PLC0415
    try:
        return catalog_path.connect_path(catalog_path.under(ROOT), write=False, timeout=timeout)
    except FileNotFoundError as e:
        raise sqlite3.OperationalError(f"unable to open database file: {e}") from None

CATALOG_JSON = os.path.join(HERE, "catalog.json")
OUT_DIR = os.path.join(HERE, "site")
DATASET_DESC_MIN = 50       # characters; see render_dataset_page

if HERE not in sys.path:
    sys.path.insert(0, HERE)
import public_text_guard                                                # noqa: E402

# Files that live in OUT_DIR but are NOT generated here. They are hand-maintained and
# MUST survive the orphan sweep below. Deleting download.html in particular would break
# every dataset page (its Croissant/schema.org distribution points at
# /download.html?source=<id>), and _redirects carries the Pages redirect rules.
KEEP_UNGENERATED = {
    "_redirects", "download.html", "status.html", "mcp.html", "account.html", "404.html",
}
# Basenames written by this run; anything else *.html in OUT_DIR is a leftover from an
# earlier run and gets removed at the end of main().
_WRITTEN: set[str] = set()

# --- Canonical publication identity ------------------------------------------
# No production domain is wired yet (see STRATEGY.md: Worker/API not shipped).
# This is the single place to set it; everything below derives from it. It is a
# clearly-marked placeholder, NOT scraped/invented per-source metadata.
SITE_BASE = "https://econdatalibrary.com"
SITE_NAME = "Econ Data Library"
PUBLISHER = {
    "@type": "Organization",
    "name": "Econ Data Library",
    "url": SITE_BASE,
}


# --- The URL the host actually SERVES ----------------------------------------
# WHAT WAS WRONG (measured live 2026-08-01):
#   Every canonical, every og:url, every schema.org `url` and all 207 sitemap
#   <loc> values were of the form https://econdatalibrary.com/<page>.html, but
#   Cloudflare Pages strips the extension and answers those with a 308:
#       GET /fao_ge.html   -> 308 -> https://econdatalibrary.com/fao_ge   (200)
#       GET /docs.html     -> 308 -> https://econdatalibrary.com/docs     (200)
#       GET /index.html    -> 308 -> https://econdatalibrary.com/         (200)
#   So the SITEMAP consisted 207/207 of redirects, and every page's "self"-
#   referencing canonical pointed somewhere other than itself.
# WHY IT MATTERED: a sitemap of redirects is the weakest possible crawl signal
#   (Google follows it, then drops the submitted URL as non-canonical), and a
#   canonical that does not resolve to the URL being indexed hands Google a
#   contradiction to resolve on a site already suffering duplicate-collapse.
#   The one hand-maintained page written most recently (mcp.html) had ALREADY
#   switched to the extensionless form on its own — the generator was the outlier.
def site_url(page: str) -> str:
    """Absolute public URL for a generated page, in the form the host serves 200 for.

    `page` is the output basename ("fao_ge.html", "index.html"). index.html is
    served at the bare origin root, everything else extensionless.
    """
    name = page[:-5] if page.endswith(".html") else page
    return f"{SITE_BASE}/" if name == "index" else f"{SITE_BASE}/{name}"


# --- Honest sitemap <lastmod> -------------------------------------------------
# WHAT WAS WRONG: render_sitemap wrote `TODAY` for the two hub URLs and
#   `r["last_updated"] or TODAY` for every dataset URL. `last_updated` is
#   populated for 3 of 203 sources, so 204 of 207 URLs were stamped with the run
#   date on EVERY run. Today's regeneration produced 202 insertions and 202
#   deletions in sitemap.xml with not one <loc> altered — only the date.
# WHY IT MATTERED: Google's documented behaviour is to ignore lastmod from sites
#   whose lastmod is not "consistently and verifiably accurate". A site-wide date
#   bump on every build is the exact pattern that earns that discount, so the
#   site was spending its own credibility to say nothing.
# THE APPROACH: fingerprint each page's CONTENT and only move its date when the
#   content actually moves.
#   * `_track_page` hashes the finished HTML *before* the volatile generation
#     stamp (__SITE_UPDATED__ -> TODAY) is substituted, so a rebuild on a new day
#     with identical data produces an identical digest.
#   * The digest and the date it was first seen are persisted in
#     catalog/sitemap_state.json (NOT under site/, so it is neither deployed nor
#     swept). A page whose digest matches the stored one keeps its stored
#     lastmod; a page whose digest changed — or that we have never seen — gets
#     TODAY, which is then true.
#   * Hand-maintained pages (download.html, mcp.html, ...) are fingerprinted
#     straight off disk by the same function, so they follow the same rule.
#   NOTE: sitemap_state.json must be COMMITTED for the memory to survive; without
#   it the first build resets every date to its run date (announced in the log).
#   That reset is harmless the first time — this very build rewrites the <title>,
#   meta description, social tags and JSON-LD of every page, so 2026-08-01 is a
#   genuine modification date for all of them.
SITEMAP_STATE = os.path.join(HERE, "sitemap_state.json")

# Matches <meta name="robots" ... content="...noindex..."> in either quote style.
# Used to keep noindex pages OUT of the sitemap (submitting a page you have asked
# Google not to index is a self-contradicting signal) — and, because it reads the
# emitted bytes rather than a hard-coded list, a page that stops being noindex
# joins the sitemap automatically on the next build.
_NOINDEX_RE = re.compile(
    r'<meta[^>]+name=["\']robots["\'][^>]*content=["\'][^"\']*noindex', re.I)

_LASTMOD: dict[str, dict] = {}       # basename -> {sha256, lastmod, noindex}
_LASTMOD_PREV: dict[str, dict] = {}  # same, loaded from the previous build


def _load_lastmod_state() -> dict:
    try:
        with open(SITEMAP_STATE, encoding="utf-8") as f:
            st = json.load(f)
    except (OSError, ValueError):
        return {}
    pages = st.get("pages") if isinstance(st, dict) else None
    return pages if isinstance(pages, dict) else {}


def _track_page(name: str, body: str) -> dict:
    """Fingerprint one page and decide its sitemap <lastmod>.

    `body` must be the page content WITHOUT the per-run generation stamp
    substituted, otherwise every page would look modified every day.
    """
    digest = hashlib.sha256(body.encode("utf-8")).hexdigest()
    prev = _LASTMOD_PREV.get(name) or {}
    keep = prev.get("sha256") == digest and prev.get("lastmod")
    ent = {
        "sha256": digest,
        "lastmod": prev["lastmod"] if keep else TODAY,
        "noindex": bool(_NOINDEX_RE.search(body)),
    }
    _LASTMOD[name] = ent
    return ent


# --- "Website updated" on the hand-maintained pages ------------------------------
# WHAT WAS WRONG: the status strip was copied into the hand-maintained pages
#   (KEEP_UNGENERATED) on 2026-08-21 together with its `__SITE_UPDATED__` placeholder.
#   Only _write() substitutes it, and _write() never touches those pages, so /download,
#   /status, /mcp, /account and /404 showed the literal "Website updated:
#   __SITE_UPDATED__" to every visitor.
# THE FIX: a full build stamps each hand page's strip with the build date, exactly as
#   _write() stamps a generated page, so the label means the same thing on every page.
#   The fingerprint is taken with the stamp put back to the placeholder, so the date
#   alone never counts as a content change (same rule as _write()).
# The stamp is found by an exact pattern and must occur exactly ONCE per page: zero or
#   two matches stop the build, because a page whose strip was edited by hand would
#   otherwise keep its placeholder silently.
_SITE_STAMP_RE = re.compile(r"(textContent='Website updated: '\+fdate\(')([^']*)('\))")


def set_site_stamp(page: str, value: str, name: str = "page") -> str:
    """Return `page` with its one "Website updated" stamp set to `value`."""
    n = len(_SITE_STAMP_RE.findall(page))
    if n != 1:
        raise SystemExit(f"{name}: expected exactly 1 'Website updated' stamp, found {n}")
    return _SITE_STAMP_RE.sub(lambda m: m.group(1) + value + m.group(3), page)


def stamp_hand_pages(out_dir: str = None, today: str = None) -> list:
    """Fingerprint every hand-maintained page with its stamp normalised, then write the
    build date into the stamp. Line endings are kept byte for byte. Returns the names
    whose bytes changed."""
    out_dir = out_dir or OUT_DIR
    today = today or TODAY
    changed = []
    for name in sorted(n for n in KEEP_UNGENERATED if n.endswith(".html")):
        path = os.path.join(out_dir, name)
        if not os.path.isfile(path):
            continue
        with open(path, encoding="utf-8", newline="") as f:
            raw = f.read()
        _track_page(name, set_site_stamp(raw, "__SITE_UPDATED__", name).replace("\r\n", "\n"))
        new = set_site_stamp(raw, today, name)
        if new != raw:
            with open(path, "w", encoding="utf-8", newline="") as f:
                f.write(new)
            changed.append(name)
    return changed


# Non-dataset pages that belong in the sitemap, with the change cadence each one
# genuinely has. Any entry that is missing from OUT_DIR, or that carries a robots
# noindex, is dropped by main() — that is how account.html / 404.html /
# auth/callback.html stay out without a second exclusion list to keep in sync.
SITEMAP_EXTRA = [
    ("index.html", "daily"),
    ("catalog.html", "daily"),
    ("download.html", "weekly"),
    ("status.html", "daily"),
    ("docs.html", "monthly"),
    ("api.html", "monthly"),
    ("mcp.html", "monthly"),
    ("cite.html", "monthly"),
    ("source_changes.html", "weekly"),
    ("stats.html", "monthly"),
    ("contact.html", "yearly"),
]

# Permanent dataset DOI (Zenodo, mirrors hfdatalibrary's 10.5281/zenodo.19501604
# pattern). EMPTY until the deposit is published under Ahmed's Zenodo account —
# while empty, the cite page renders URL-only citations (no placeholder text).
# The moment the DOI is minted: set it here, regenerate, redeploy.
ZENODO_DOI = "10.5281/zenodo.21405120"  # published 2026-07-17

# Canonical license URLs for well-known license IDs. Used ONLY as a fallback when
# the registry's license.url is blank. This is a fixed, auditable mapping of
# standard licenses -- not per-source guessing.
LICENSE_URL_FALLBACK = {
    "cc0": "https://creativecommons.org/publicdomain/zero/1.0/",
    "cc-by-4.0": "https://creativecommons.org/licenses/by/4.0/",
    "cc-by-3.0": "https://creativecommons.org/licenses/by/3.0/",
    "cc-by-3.0-igo": "https://creativecommons.org/licenses/by/3.0/igo/",
    "cc-by-sa-4.0": "https://creativecommons.org/licenses/by-sa/4.0/",
    "cc-by-nc-sa-4.0": "https://creativecommons.org/licenses/by-nc-sa/4.0/",
    "cc-by-nc-sa-3.0-igo": "https://creativecommons.org/licenses/by-nc-sa/3.0/igo/",
    "us-public-domain": "https://www.usa.gov/government-works",
    "ogl-uk-3.0": "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/",
    "etalab-2.0": "https://www.etalab.gouv.fr/licence-ouverte-open-licence/",
    "odbl-1.0": "https://opendatacommons.org/licenses/odbl/1-0/",
    "nlod-2.0": "https://data.norge.no/nlod/en/2.0",
}

# Human-readable license labels (display only; not used in JSON-LD identifiers).
LICENSE_LABEL = {
    "cc0": "Creative Commons Zero (CC0)",
    "cc-by-4.0": "Creative Commons Attribution 4.0 (CC BY 4.0)",
    "cc-by-3.0": "Creative Commons Attribution 3.0 (CC BY 3.0)",
    "cc-by-3.0-igo": "Creative Commons Attribution 3.0 IGO (CC BY 3.0 IGO)",
    "cc-by-sa-4.0": "Creative Commons Attribution-ShareAlike 4.0 (CC BY-SA 4.0)",
    "cc-by-nc-sa-4.0": "Creative Commons BY-NC-SA 4.0",
    "cc-by-nc-sa-3.0-igo": "Creative Commons BY-NC-SA 3.0 IGO",
    "us-public-domain": "U.S. Government Work (public domain)",
    "ogl-uk-3.0": "UK Open Government Licence v3.0",
    "etalab-2.0": "Etalab Open Licence 2.0",
    "odbl-1.0": "Open Data Commons Open Database License (ODbL) 1.0",
    "nlod-2.0": "Norwegian Licence for Open Government Data 2.0",
    # Added 2026-07-22 when ssb/stat_slovenia/bfs were repointed to their audit-verified
    # licences (the local ids had gone stale against D1 and the verbatim audit).
    "surs-open": "SURS open data (CC BY-equivalent, attribution required)",
    "opendata-swiss-by": "opendata.swiss — open use, source must be provided",
    # Post-audit statuses (2026-07-14 verbatim license audit): every with-series
    # source now has a DEFINITIVE class; NEEDS-REVIEW remains only on empty
    # (not-yet-served) sources still being crawled.
    "NEEDS-REVIEW": "License not yet verified (no data served)",
    "verified-attribution": "Redistributable with attribution (provider terms verified)",
    "verified-nc": "Redistributable, non-commercial (provider terms verified)",
    "verified-open": "Freely redistributable (provider terms verified)",
    "audit-restricted": "Not redistributable — restricted provider terms (data available from the original provider)",
    "imf-terms": "IMF Terms of Use (redistribution with attribution)",
    "statcan-open": "Statistics Canada Open Licence",
    "ecb-attrib-nomodify": "ECB terms (attribution required, no modification)",
    "bis-attrib-nc": "BIS terms (attribution, non-commercial)",
    "defillama-open": "DeFiLlama open terms",
    "defillama-granted": "Written permission (DeFiLlama, 2026) — attribution required, non-commercial",
    "whr-granted": "World Happiness Report (written permission, Figure 2.1 scope)",
    "damodaran-granted": "Written permission (A. Damodaran, 2026) — attribution required, non-commercial",
    "bundesbank-granted": "Bundesbank terms, confirmed in writing (2026) — free of charge, unaltered, exact source credit required",
    "idb-granted": "Written permission (IDB Open Data, 2026) — CC BY 4.0 institutional data; attribution + dataset link-back required",
    "custom-terms": "Custom provider terms",
}

FREQ_LABEL = {
    "A": "Annual", "Q": "Quarterly", "M": "Monthly", "W": "Weekly",
    "D": "Daily", "1min": "1-minute", "irregular": "Irregular",
}

# schema.org/Repetition values -> ISO-8601 durations for JSON-LD repeatFrequency.
FREQ_ISO = {
    "A": "P1Y", "Q": "P3M", "M": "P1M", "W": "P1W", "D": "P1D",
}

TODAY = date.today().isoformat()

# Sources whose publisher prints a mark in place of a number. The CSV leaves those rows out, so the
# source page must say it (api/worker/src/valueMarks.ts puts the same text into metadata.json).
with open(os.path.join(HERE, "value_marks.json"), encoding="utf-8") as _fh:
    VALUE_MARKS = json.load(_fh)


def value_marks_html(sid):
    """The "Publisher's marks" section of a source page, or "" for a source not in the file."""
    vm = VALUE_MARKS.get(sid)
    if not vm:
        return ""
    rows = "".join(f"<dt>{esc(m['mark'])}</dt><dd>{esc(m['meaning'])}</dd>" for m in vm["marks"])
    return (f'<h2>Publisher’s marks</h2>\n<p>{esc(vm["note"])}</p>\n<dl class="kv">{rows}</dl>\n'
            f'<p>Marks and meanings are the publisher’s own: '
            f'<a href="{esc(vm["definitions_url"])}">definitions</a>.</p>')

# Dates beyond this are treated as data sentinels (9999-12-31, year 6016, ...) and excluded
# from temporalCoverage so we never publish corrupt coverage.
#
# The ceiling used to be `date.today().year + 2`, which is right for an OBSERVATIONS catalogue
# and wrong for this one: a good part of it is PROJECTIONS, and a forecast horizon is not a
# corrupt date. Measured across catalog.db on 2026-08-02, the two populations separate cleanly
# with nothing in between:
#
#   real forecast horizons   26 sources,  636,021 series -- un_wpp 2101, gapminder 2100,
#                            ksh_stadat 2100, boc 2095, fao_* 2050, imf_weo 2031
#   sentinels                 7 sources,   40,132 series -- 9999, 6152, 6016, 3005, 2150
#
# At `year + 2` every one of those 636,021 series lost its real end date, and whole pages lost
# their coverage row entirely (gapminder rendered none at all, despite holding 86,684 series
# spanning year 730 to 2100). 2126 sat in what was then an empty gap: headroom for genuine
# projections, still far below the lowest sentinel.
#
# RAISED 2126 -> 2200 on 2026-09-22, because that gap is no longer empty and the guard had
# begun making the opposite error: dropping a TRUE date. bfs publishes `px-x-0102020300_102`,
# a Swiss period life table whose own title reads "Periodensterbetafeln 2023 fuer die Schweiz
# (1876-2150)" - 275 rows spanning 1876-12-31 to 2150-12-31, none outside 1000-2200. At 2126
# sane_date() returned None for it and the page lost a real coverage bound.
#
# MEASURED over the whole catalogue before moving the bound, so this admits exactly what was
# intended and nothing else:
#     end_date in (2126-12-31, 2200-01-01] : 1 row  - that bfs projection
#     end_date after 2200-01-01            : 2 rows - the eurostat 9999-12-31 sentinels
# So 2200 admits the true value and still rejects every sentinel. It also ENDS A DISAGREEMENT:
# tools/audit_impossible_dates.py and tools/audit_catalogue_impossible_dates.py already bound
# at "before 1500, after 2200", so the site and the audits now judge by the same rule.
MAX_SANE_YEAR = 2200


# ---------------------------------------------------------------------------- #
#  Forward-dated series (AR_PREDEPLOY 2026-11-17 condition C5; design review R1941)
# ---------------------------------------------------------------------------- #
# A page that reads "582 series, 1801–2150" invites the reader to take 2150 as an observed date.
# The coverage BOUNDS stay as they are (= /v1/sources data_through, which is a plain MAX by design and
# is read by status.html and the R client); what is added is ONE qualifier, and only when the source
# holds series that are forward BEYOND THEIR OWN PERIOD: the series' end_date is later than the end of
# the period that contains the build date, at that series' frequency. A 2026-12-31 annual stamp seen on
# 2026-11-18 is the CURRENT period, not a forecast (11 sources reach the future only that way), so it
# earns no qualifier. Unknown or irregular frequency is judged as annual, the coarsest common period.
#
# The default wording is NEUTRAL ("forward-dated values"). Measured 2026-11-18 on the catalogue copy,
# a title keyword test cannot decide "projection": it misses bfs's "Periodensterbetafeln (1876-2150)",
# every un_wpp variant and most boc scenarios, and fires on 34 statcan "Future outlook" titles. So the
# word "projections" (or any other) is used ONLY for a source listed here, and an entry is added only
# with the publisher's own wording quoted and linked in the PR that adds it. Empty on purpose.
SOURCE_FORWARD_NOTES = {
}
FORWARD_DEFAULT_LABEL = "forward-dated values"

# Sources whose forward-dated rows are KNOWN parse damage, not publisher dates: the qualifier would
# turn a wrong bound into an explicit claim, so it is withheld until the rows are re-pulled (R265/R22).
# Each entry names its evidence, measured 2026-11-18 on the catalogue copy; remove it after the re-pull.
FORWARD_DATE_DEFECTS = {
    # all 34 forward series are KSH gsz0069 ICNPO rows with start_date = end_date = 2100-12-31
    "ksh_stadat": "gsz0069: 34 single-point series dated 2100-12-31",
    # the 2100 bound is statfin:vtp:152i.px, titled "Taxes and tax-like payments, annually, 1975-2025*"
    "statfin": "vtp:152i.px: 1975-2025 table stored to 2100-12-31",
    # the only forward rows are ER:ZWE.M and ER:ZWE.Q (Zimbabwe exchange rates) ending 2027-03-31:
    # no exchange rate is observable in 2027, and ER publishes no forecasts (review R1943)
    "imf_er_direct": "ER:ZWE.M and ER:ZWE.Q: exchange rates stored to 2027-03-31",
}

# SQL: the end of the period containing the build date, per series frequency (named parameters
# from forward_cutoffs). Frequencies present in the catalogue 2026-11-18: NULL, M, A, irregular,
# quarterly, Q, D, W, S.
_FORWARD_CUTOFF_SQL = ("(CASE frequency WHEN 'M' THEN :fwd_m WHEN 'Q' THEN :fwd_q "
                       "WHEN 'quarterly' THEN :fwd_q WHEN 'S' THEN :fwd_s WHEN 'W' THEN :fwd_w "
                       "WHEN 'D' THEN :fwd_d ELSE :fwd_a END)")
_FORWARD_PRED_SQL = (f"(end_date > {_FORWARD_CUTOFF_SQL} "
                     f"AND end_date < '{MAX_SANE_YEAR + 1:04d}')")


def forward_cutoffs(build_date):
    """{named SQL parameter: ISO date} - the last day of the period containing `build_date`
    (an ISO string or a date) for each frequency the cutoff SQL distinguishes."""
    import calendar                                                     # noqa: PLC0415
    from datetime import timedelta                                      # noqa: PLC0415
    d = date.fromisoformat(str(build_date)[:10])
    q_month = ((d.month - 1) // 3 + 1) * 3
    return {
        "fwd_a": f"{d.year}-12-31",
        "fwd_s": f"{d.year}-06-30" if d.month <= 6 else f"{d.year}-12-31",
        "fwd_q": date(d.year, q_month, calendar.monthrange(d.year, q_month)[1]).isoformat(),
        "fwd_m": date(d.year, d.month, calendar.monthrange(d.year, d.month)[1]).isoformat(),
        "fwd_w": (d + timedelta(days=6 - d.weekday())).isoformat(),
        "fwd_d": d.isoformat(),
    }


def forward_label(sid):
    return SOURCE_FORWARD_NOTES.get(sid) or FORWARD_DEFAULT_LABEL


def forward_sentence(rec):
    """The page qualifier, or None. Only for a served source with a forward year."""
    y = rec.get("forward_year")
    if not y or rec.get("not_yet_served") or rec.get("id") in FORWARD_DATE_DEFECTS:
        return None
    return f"Some series extend to {y} ({forward_label(rec['id'])})."


# ---------------------------------------------------------------------------- #
#  Helpers
# ---------------------------------------------------------------------------- #
def esc(s) -> str:
    return html.escape("" if s is None else str(s))


def xml_esc(s) -> str:
    return html.escape("" if s is None else str(s), quote=True)


def sane_date(d):
    """Return YYYY-MM-DD if the date is real and not a sentinel, else None."""
    if not d:
        return None
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", str(d))
    if not m:
        return None
    yr = int(m.group(1))
    if yr < 1000 or yr > MAX_SANE_YEAR:
        return None
    return m.group(0)


def license_url(license_id, registry_url):
    if registry_url:
        return registry_url
    return LICENSE_URL_FALLBACK.get(license_id)


def license_label(license_id):
    return LICENSE_LABEL.get(license_id, license_id)


def first_sentence(text, limit=300):
    """A short, clean description for meta tags / JSON-LD when the operational
    description is a long technical note. Never fabricates -- just truncates."""
    if not text:
        return None
    t = " ".join(str(text).split())
    if len(t) <= limit:
        return t
    cut = t[:limit].rsplit(" ", 1)[0]
    return cut + "…"


# ---------------------------------------------------------------------------- #
#  Page <title> + meta description  (SEO: survive Google's ~60-char truncation)
# ---------------------------------------------------------------------------- #
# WHAT WAS WRONG (measured live 2026-08-01, before this change):
#   The title was literally `source.name + " — Econ Data Library"`. `source.name`
#   is a producer-first string, so 154 of 203 titles ran past 60 characters with
#   the DISTINGUISHING words at the far end. Truncated to 60, 18 prefixes were
#   shared by 2+ pages and covered 83 pages -- e.g. 13 FAO pages all read
#   "Food and Agriculture Organization of the United Nations (FAO" and 6 IMF GFS
#   pages all read "International Monetary Fund — Government Finance Statistics ".
#   A `site:` query returned 5 results plus "we have omitted some entries very
#   similar to the 5 already displayed": Google's near-duplicate filter was
#   collapsing the catalogue because every result LOOKED identical.
#   The meta description was ~70 characters of licence boilerplate, and 57 pages
#   carried a description byte-identical to another page's (the sidecar covers
#   only 79 of 203 sources, so 124 fell back to `attribution`, a credit line).
#
# WHY IT MATTERED: a collapsed SERP means 198 of 203 dataset pages were
#   effectively unfindable, however good the data behind them is.
#
# THE RULE HERE: every character emitted below is a VERBATIM registry string
#   (source.name fragment, the derived/curated subtitle, the licence label) or a
#   number counted from the registry (series count, coverage years). Nothing is
#   estimated, rounded, inferred from a sibling source, or carried over. A field
#   that is missing produces NO clause -- never a guess. That is why country
#   counts and update frequencies are absent: `geography` is empty on 173 of 203
#   sources and `frequency` on 171, so any "N countries / updated monthly" clause
#   would be fabricated for the large majority of pages.
# ---------------------------------------------------------------------------- #
NAME_SPLIT = re.compile(r"\s+(?:—|--|–)\s+|\s+-\s+")
_GLOSS = re.compile(r"\s*\(([^()]*)\)")
_CODE_TAIL = re.compile(r"\(code:\s*[^)]+\)\s*$", re.I)
_JUNK_CLAUSE = re.compile(r"^[\d\s.,;:()–—-]+$")
_RAW_LICENSE_TOKEN = re.compile(r"^[a-z0-9][a-z0-9._+-]*$")
_YEARISH = re.compile(r"^[\d\s./–—-]+$")

PRODUCER_FULL_MAX = 42   # longer than this -> prefer the registry's own acronym
LEAD_MIN_USEFUL = 24     # a shorter dataset phrase cannot carry a title
LEAD_BUDGET = 120        # a dataset phrase from `name` is one coherent title
SUBTITLE_BUDGET = 78     # a subtitle is ';'-joined stems: extra clauses add no
                         # distinguishing power, only length
TITLE_PREFIX_N = 60      # roughly what Google shows / de-duplicates on
DESC_MAX = 160           # hard cap on the rendered meta description


def _fold(ch):
    """Accent-folded uppercase, so 'études économiques' still supplies E for INSEE."""
    d = unicodedata.normalize("NFD", ch)
    return "".join(c for c in d if not unicodedata.combining(c)).upper()


def _short_token(t):
    return bool(t) and " " not in t and len(t) <= 12 and re.fullmatch(r"[A-Za-z][A-Za-z0-9./&+-]*", t)


def _strip_glosses(seg):
    """Drop long parenthetical glosses (native-language names, expansions) but KEEP
    short acronym parentheticals -- '(UNCTAD)' is a search keyword, '(Statistisk
    sentralbyrå, SSB)' is noise in a title."""
    def repl(m):
        inner = m.group(1).strip()
        return f" ({inner})" if _short_token(inner) else ""
    return re.sub(r"\s{2,}", " ", _GLOSS.sub(repl, seg or "")).strip(" ,;-—–")


def acronym_of(seg):
    """Return a parenthetical acronym ONLY if its letters are, in order, the initials
    of the words preceding it -- i.e. the catalogue itself asserts the abbreviation.
    'Food and Agriculture Organization of the United Nations (FAO)' -> FAO;
    'International Monetary Fund — Consumer Price Index (CPI)' -> None for the
    producer segment (CPI abbreviates the dataset, not the producer);
    'UN Trade and Development (UNCTAD)' -> None (UNCTAD is not the initials of that
    shortened form) so the caller keeps the full producer string.
    NEVER invents an abbreviation: it fails safe to None."""
    for m in re.finditer(r"\(([^()]{2,12})\)", seg or ""):
        cand = m.group(1).strip()
        if not _short_token(cand) or not cand[0].isupper():
            continue
        letters = [_fold(c) for c in cand if c.isalpha()]
        if len(letters) < 2:
            continue
        initials = [_fold(w[0]) for w in re.findall(r"[^\W\d_]+", seg[:m.start()], re.UNICODE)]
        i = 0
        for ini in initials:
            if i < len(letters) and ini == letters[i]:
                i += 1
        if i == len(letters):
            return cand
    return None


def split_name(name):
    """(producer_display, dataset_phrase, producer_long_form) from `source.name`.

    `producer_display` is the acronym for long producer names; `producer_long_form`
    is the spelled-out name minus the acronym parenthetical, used when the lead
    already contains the acronym (a title leading with 'GISTEMP (GISS Surface
    Temperature Analysis)' must still say NASA rather than drop the producer)."""
    name = " ".join((name or "").split())
    m = NAME_SPLIT.search(name)
    if m:
        producer_raw, dataset = name[:m.start()].strip(), name[m.end():].strip()
    else:
        producer_raw, dataset = name, ""

    full = _strip_glosses(producer_raw) or producer_raw
    acr = acronym_of(producer_raw)
    long_form = (re.sub(r"\s*\(" + re.escape(acr) + r"\)", "", full).strip(" ,;-—–")
                 if acr else full) or full
    producer = acr if (acr and len(full) > PRODUCER_FULL_MAX) else full

    # Shape "<Database> -- <Dataset ...>, <Producing organisation (ACR)>" (the 7
    # FAOSTAT ASTI/climate rows): the producing body is repeated as the LAST comma
    # clause. Move it out of the dataset phrase so the title leads with the dataset.
    if dataset and ", " in dataset:
        head, _, tail = dataset.rpartition(", ")
        org = acronym_of(tail)
        if org and len(tail) >= 20 and len(head) >= LEAD_MIN_USEFUL:
            dataset = head.strip()
            if org.lower() not in producer.lower():
                producer = f"{producer} ({org})"
                long_form = producer
    return producer, dataset, long_form


def _balance(t):
    """Never leave a title/description with an unclosed '(' after truncation."""
    while t.count("(") > t.count(")"):
        i = t.rfind("(")
        if i <= 0:
            return t
        t = t[:i].rstrip(" ,;:-—–")
    return t


_TRIM_SPLITS = ("; ", " — ", " -- ", ": ", ", ")


def trim_phrase(text, budget, tolerance=1.15):
    """Cut at a clause boundary where possible, else at a word boundary. A boundary
    cut is rejected if it would leave a stub ('06307' out of '06307: Forest
    properties, by size class'). Title leads get a 15% tolerance -- truncating a
    phrase one or two characters over budget costs more (an ugly mid-word ellipsis)
    than the length saves; the description passes tolerance=1.0 because its budget
    is a hard cap on the rendered tag."""
    t = " ".join((text or "").split())
    if len(t) <= budget * tolerance:
        return t
    floor = max(24, int(budget * 0.35))
    for sep in _TRIM_SPLITS:
        idx, best = t.find(sep), -1
        while idx != -1 and idx <= budget:
            best, idx = idx, t.find(sep, idx + len(sep))
        if best > 0:
            cand = _balance(t[:best].rstrip(" ,;:-—–"))
            if len(cand) >= floor:
                return cand
    cut = _balance(t[:budget].rsplit(" ", 1)[0].rstrip(" ,;:-—–"))
    return (cut or t[:budget].rstrip()) + "…"


def _drop_junk_clauses(text):
    """Derived subtitles occasionally open on a bare year or numeric code
    ('2014; 06307: Forest properties...'); do not open a title on a meaningless
    number when a real clause follows."""
    if "; " not in (text or ""):
        return text
    parts = text.split("; ")
    while len(parts) > 1 and _JUNK_CLAUSE.match(parts[0] or ""):
        parts.pop(0)
    return "; ".join(parts)


def _is_junk(text):
    t = (text or "").strip()
    return not t or bool(_JUNK_CLAUSE.match(t))


def _codey(text):
    """First clause is a raw machine identifier ('ETR:Demographic_Pressure:Albania')."""
    first = (text or "").split("; ")[0]
    return bool(first) and " " not in first and sum(first.count(c) for c in ":_") >= 2


def _good_dataset_lead(dataset, shared=frozenset()):
    """Reject dataset phrases that cannot carry a title:
      - too short, or opening on a lowercase filing word
        ('domain QCL (Crops and livestock products)');
      - a generic family label whose only specific content is a machine code
        ('Foreign direct investment dataset (code: FMCPA)');
      - a label shared by other published sources -- 11 UNCTAD rows carry the very
        same 'UNCTAD Data Hub (UNCTADstat)', which by definition differentiates
        nothing and is precisely what Google collapsed."""
    return bool(dataset) and (len(dataset) >= LEAD_MIN_USEFUL
                              and not dataset[:1].islower()
                              and not _CODE_TAIL.search(dataset)
                              and dataset not in shared)


def shared_dataset_labels(records):
    from collections import Counter
    c = Counter()
    for r in records:
        ds = split_name(r["name"])[1]
        if ds:
            c[ds] += 1
    return {ds for ds, n in c.items() if n > 1}


def _lead_candidates(rec, shared):
    """(producer, producer_long, [(lead_text, budget), ...]). Every candidate is a
    verbatim registry string, in descending order of how well it identifies THIS
    dataset: the dataset phrase from `name`, then the subtitle (unique across all
    203 published sources), then the raw name."""
    producer, dataset, long_form = split_name(rec["name"])
    sub = _drop_junk_clauses(rec.get("subtitle") or "")
    out, seen = [], set()

    def add(text, budget):
        if text and text not in seen and not _is_junk(text):
            seen.add(text)
            out.append((text, budget))

    if _good_dataset_lead(dataset, shared):
        add(dataset, LEAD_BUDGET)
    add(sub, SUBTITLE_BUDGET)
    add(dataset, LEAD_BUDGET)
    add(rec["name"], LEAD_BUDGET)
    if not out:
        out.append((rec["name"], LEAD_BUDGET))
    return producer, long_form, out


def _mentions(hay, needle):
    """Word-boundary containment. Substring matching would suppress the producer
    'FAO' on every title that merely contains 'FAOSTAT'."""
    if not needle:
        return True
    return re.search(r"(?<![\w])" + re.escape(needle) + r"(?![\w])", hay or "", re.I) is not None


def short_license(label):
    """A snippet-sized licence phrase taken VERBATIM from the label itself: either its
    compact parenthetical ('CC BY 4.0') or the text before it. Never maps, infers or
    upgrades a licence -- it only shortens the label the registry already carries.
    Returns None when the registry still holds a raw internal id (28 of 203 sources
    carry ids like 'cc-by-sa-4.0-unesco_sdg'), so a machine token can never leak into
    a public snippet; those pages simply get no licence clause."""
    lab = " ".join((label or "").split())
    if not lab or _RAW_LICENSE_TOKEN.match(lab):
        return None
    m = re.search(r"\(([^()]{2,14})\)", lab)
    if m and not _YEARISH.match(m.group(1).strip()):
        return m.group(1).strip()
    head = lab.split("(", 1)[0].strip(" ,;-—–")
    return head if len(head) >= 8 else lab


def _coverage_clause(rec):
    """'1961–2024' when both ends are known, 'from 1961' when only the start is.
    OMITTED entirely when neither is -- 45 of 203 sources have no usable end date
    and 21 no usable start, and an invented range would be the worst kind of error
    on an academic catalogue."""
    s, e = rec.get("cov_start"), rec.get("cov_end")
    if s and e:
        return f"{s[:4]}–{e[:4]}" if s[:4] != e[:4] else s[:4]
    return f"from {s[:4]}" if s else None


def build_meta_desc(rec, shared=frozenset()):
    """~150 characters, unique per page, assembled from real fields only:
    what the series actually measure, the producer, the counted series total,
    the measured coverage years, and the licence -- each clause dropped, not
    guessed, when its field is missing."""
    producer, dataset, _long = split_name(rec["name"])
    sub = _drop_junk_clauses(rec.get("subtitle") or "")
    # Prefer the subtitle (derived from the source's OWN series titles, unique
    # across all 203); fall back to the registry dataset phrase when the subtitle
    # is a raw identifier dump or empty.
    what = dataset if (_codey(sub) and _good_dataset_lead(dataset, shared)) else sub
    if _is_junk(what):
        what = (dataset if not _is_junk(dataset) else "") or rec["name"]

    facts = []
    if rec.get("n_series"):
        facts.append(f"{rec['n_series']:,} series")
    elif rec.get("not_yet_served"):
        facts.append("not yet served")
    # served 0: the page hides its coverage row, so the meta description does not state one either
    cov = None if rec.get("not_yet_served") else _coverage_clause(rec)
    if cov:
        facts.append(cov)
    # the page's forward-dated qualifier, compact (the meta budget is DESC_MAX characters)
    if forward_sentence(rec):
        fwd = f"incl. {forward_label(rec['id'])}"
        if not (cov and str(rec.get("cov_end") or "")[:4] == str(rec["forward_year"])):
            fwd += f" to {rec['forward_year']}"       # the year is new information only when the range lacks it
        if cov:
            facts[-1] = f"{cov} ({fwd})"
        else:
            facts.append(fwd)
    lic = short_license(rec.get("license_label"))
    access = "Free download" if rec.get("reservable") else "Catalogued metadata"
    if rec.get("not_yet_served"):
        access = "Download not yet available"

    def assemble(head, with_lic):
        bits = []
        if producer and not _mentions(head, producer):
            bits.append(producer)
        if facts:
            bits.append(", ".join(facts))
        bits.append(access + (f" under {lic}" if (with_lic and lic) else ""))
        sep = "" if head.endswith("…") else "."
        return f"{head}{sep} " + ". ".join(bits) + "."

    full = " ".join((what or "").split())
    for with_lic in (True, False):          # substance first: the licence clause is
        out = assemble(full, with_lic)      # the first thing dropped when space is tight
        if len(out) <= DESC_MAX:
            return out
    room = DESC_MAX - len(assemble("", False))
    return assemble(trim_phrase(full, max(room, 40), tolerance=1.0), False)


def build_page_seo(records):
    """{source_id: (title, meta_description)} for every published record.

    Titles lead with what makes THIS page different, then the producer, then the
    site, so the distinguishing words land inside Google's ~60-character budget.
    A final pass GUARANTEES that no two pages share their first 60 characters:
    colliding pages first widen their trim, then fall through to the next honest
    candidate (the unique subtitle), and only as an unreachable last resort append
    their registry id -- which prints a warning if it ever fires."""
    from collections import defaultdict
    suffix = f" — {SITE_NAME}"
    shared = shared_dataset_labels(records)
    state = {}
    for r in records:
        producer, long_form, cands = _lead_candidates(r, shared)
        state[r["id"]] = {"prod": producer, "long": long_form, "cands": cands,
                          "ci": 0, "extra": 0, "id_fb": False}

    def title_for(r):
        st = state[r["id"]]
        text, budget = st["cands"][st["ci"]]
        lead = trim_phrase(text, budget + st["extra"])
        for prod in (st["prod"], st["long"]):
            if prod and not _mentions(lead, prod):
                return f"{lead} — {prod}{suffix}"
        return f"{lead}{suffix}"

    titles = {}
    for _ in range(16):
        titles = {r["id"]: title_for(r) for r in records}
        groups = defaultdict(list)
        for sid, t in titles.items():
            groups[t[:TITLE_PREFIX_N]].append(sid)
        clashes = [g for g in groups.values() if len(g) > 1]
        if not clashes:
            break
        for g in clashes:
            for sid in sorted(g)[1:]:        # deterministic: keep the first id, move the rest
                st = state[sid]
                if st["extra"] < 120:
                    st["extra"] += 40
                elif st["ci"] + 1 < len(st["cands"]):
                    st["ci"] += 1
                    st["extra"] = 0
                elif not st["id_fb"]:
                    st["id_fb"] = True
                    st["cands"].append((f'{st["cands"][st["ci"]][0]} ({sid})', 240))
                    st["ci"] += 1
    else:
        titles = {r["id"]: title_for(r) for r in records}

    dupes = defaultdict(list)
    for sid, t in titles.items():
        dupes[t[:TITLE_PREFIX_N]].append(sid)
    still = {k: v for k, v in dupes.items() if len(v) > 1}
    if still:
        print(f"  WARNING: {len(still)} shared {TITLE_PREFIX_N}-char title prefix(es): "
              + "; ".join(f"{k!r} -> {v}" for k, v in list(still.items())[:5]))
    if any(st["id_fb"] for st in state.values()):
        print("  WARNING: title fell back to the source id for "
              + ", ".join(s for s, st in state.items() if st["id_fb"]))

    return {r["id"]: (titles[r["id"]], build_meta_desc(r, shared)) for r in records}


# Filled once per run by main() (a title must be unique across the WHOLE catalogue,
# so it cannot be computed from a single record in isolation). render_dataset_page
# falls back to a self-contained build when a record is not in the map, so the
# renderer still works if called on its own.
PAGE_SEO: dict = {}


# ---------------------------------------------------------------------------- #
#  Load the registry + sidecar
# ---------------------------------------------------------------------------- #
_FREQ_WORDS = {"annually", "annual", "monthly", "quarterly", "daily", "weekly"}


# ---------------------------------------------------------------------------- #
#  schema.org/variableMeasured source data
# ---------------------------------------------------------------------------- #
# The registry has no "variable" column. What it does have is the series TITLE,
# whose leading segment carries the measured quantity (and, where the producer
# supplies one, its unit): 'Revenue (% of GDP)', 'WTI crude oil spot price,
# Cushing OK ($/bbl)', 'Gini index of disposable (post-tax, post-transfer) income'.
#
# THE RULE: publish the stems only when the COMPLETE distinct set is small enough
# to enumerate. A "top 12 of 1,486" list would be an arbitrary sample presented as
# the dataset's variables -- true strings, false claim. So a source either gets its
# whole, verbatim variable list or gets no variableMeasured at all. Measured
# 2026-08-01 over the 205 published sources: 60 pass the enumerability test, 59
# emit the field (noaa is denied below), 146 emit nothing. main() prints the count
# every run, so a change in that ratio shows up in the build log.
MEASURES_MAX = 12

# Sources whose leading title segment is an ENTITY, not a measured variable. Read
# and verified by hand 2026-08-01 against the store's own titles. noaa's stems are
# weather STATIONS ("New York (Central Park)", "Chicago O'Hare"): publishing them
# would assert that the dataset measures "Chicago O'Hare", which is false, and a
# wrong typed claim in structured data is worse than an absent field. No structural
# test separates this from a source whose titles genuinely ARE variable names
# (bls: "Unemployment rate, 16+ (SA, %)"), so the exclusion is explicit + reviewed
# rather than heuristic. Add an id here after reading that source's series titles.
MEASURES_DENY = {"noaa"}

_MEASURE_CODEY = re.compile(r"^[A-Z0-9:_.,/\-]+$")


def _measure_stems(sid, heads):
    """The complete distinct set of indicator stems for one source, verbatim from
    its own series titles -- or [] when that set is not safe to publish. Fails
    closed: ONE unusable stem drops the whole list, because a partial list would
    misrepresent what the dataset measures."""
    if sid in MEASURES_DENY:
        return []
    stems = list(dict.fromkeys(h for h in heads if h))
    if not stems or len(stems) > MEASURES_MAX:
        return []
    for h in stems:
        # " " not in h and the all-caps/punctuation test reject raw machine keys
        # ("ADB:EGELC:AOMPC_BBL", "GRAVITY:col_dep") that 28 sources carry instead
        # of human titles; _is_junk rejects bare numbers and codes.
        if (_is_junk(h) or _codey(h) or " " not in h
                or not (3 <= len(h) <= 120) or _MEASURE_CODEY.match(h)):
            return []
    return stems


_PLACEHOLDER_SEGMENTS = {"true", "false", "not aggregated"}
_NUMERIC_STEM = re.compile(r"^[\d\s.,;:/()–—-]+$")
AUTO_SUBTITLE_MIN = 12


def _derive_subtitles(con):
    """A short human subtitle per source, derived from its own series titles.

    Whole facet families share one source name (38 UNCTAD tables, 30 IMF
    datasets, 25 FAOSTAT domains, 3 WHO themes...), so cards were identical
    and only the source id disambiguated (owner-reported). Per source: split
    titles on dashes, drop frequency words and high-cardinality segments
    (geographies/entities), and show the top remaining indicator stems.
    Derived from the FULL registry, never invented; curated overrides in
    SOURCE_SUBTITLES win where hand wording is better.

    Returns (subtitles, measures). `measures` reuses the SAME already-parsed
    titles to build the schema.org/variableMeasured candidate list (see
    _measure_stems), so adding it costs no extra pass over the 6.2M series rows.
    """
    from collections import Counter, defaultdict
    per = defaultdict(list)
    for sid, title in con.execute("SELECT source_id, title FROM series"):
        t = re.sub(r"\s+[–—]\s+", " - ", (title or "").strip())
        t = re.sub(r"\s*\((?:Annually|Monthly|Quarterly|Daily|Weekly)\)\s*$", "", t, flags=re.I)
        # Placeholder segments are BLANKED, not removed (2026-11-18): IMF titles carry a parser's
        # boolean default ("true - IRIIP", "All Items - true") and the codelist's "Not Aggregated" as
        # whole segments, and neither is something the series measure. Removing them shifted every
        # later segment one column left in only SOME titles, so the column analysis below compared
        # unlike things (imf_gssdo_direct: age bands became "Annual - Female"). A blank keeps each
        # segment in its column; blanks are skipped wherever segments are read or joined.
        per[sid].append(["" if p.strip().lower() in _PLACEHOLDER_SEGMENTS else p.strip()
                         for p in t.split(" - ") if p.strip()])
    subs = {}
    for sid, rows in per.items():
        n = len(rows)
        if n <= 40:
            c = Counter(" - ".join(p for p in r if p) for r in rows)
            top = [s for s, _ in c.most_common(3)]
        else:
            width = max(len(r) for r in rows)
            keep = []
            for i in range(width):
                vals = Counter(r[i] for r in rows if len(r) > i and r[i])
                if not vals:
                    continue
                low_card = len(vals) <= 30
                freqish = all(v.lower() in _FREQ_WORDS for v in vals)
                if low_card and not freqish:
                    keep.append(i)
                if len(keep) >= 2:
                    break
            stems = Counter()
            for r in rows:
                s = " - ".join(r[i] for i in keep if len(r) > i and r[i])
                stems[s or next((p for p in r if p), "")] += 1
            top = [s for s, _ in stems.most_common(3) if s]
        # A stem that is only years / numbers / punctuation ("2022", "2003") says nothing about the
        # data; drop it, and if what is left is shorter than AUTO_SUBTITLE_MIN characters, publish NO
        # derived subtitle (build_record then leads with the source's registry name instead).
        out = "; ".join(dict.fromkeys(t for t in top if t and not _NUMERIC_STEM.match(t)))
        if len(out) < AUTO_SUBTITLE_MIN:
            out = ""
        if len(out) > 140:
            out = out[:137] + "…"
        subs[sid] = "" if sid in SUBTITLE_SUPPRESS else out
    # A suppressed source's stems are a country list; it must not reach variableMeasured either.
    measures = {sid: ([] if sid in SUBTITLE_SUPPRESS else
                      _measure_stems(sid, [next((p for p in r if p), "") for r in rows if any(r)]))
                for sid, rows in per.items()}
    return subs, measures


# Hand-curated subtitles wherever the derived stems read poorly (raw codes,
# ids, or measure fragments with no dataset identity). Wording is checked
# against the store's actual series — never invented coverage. Full-catalog
# audit 2026-07-15; the derived fallback remains for sources whose own series
# titles already read well (BLS, EIA, Maddison, most FAO domains, ...).
#
# Sources whose DERIVED subtitle is never published (2026-11-18): the lead falls back to the
# registry name, exactly as for a source whose stems are only years (scb). Each entry is a
# multi-country dataset whose leading title segment is the country, so the derived stems are a
# list of countries. A geography register that catches this class is a follow-up; until then the
# list is explicit and reviewable. (eia's "Texas; California; Louisiana" is a recorded residual.)
SUBTITLE_SUPPRESS = frozenset({
    "imf_gsatf_direct",      # derived stems were "Benin; Myanmar; Pakistan" for a worldwide survey
    "imf_gslgrghts_direct",  # derived stems were "Afghanistan, Islamic Republic of; Angola; Albania"
})

SOURCE_SUBTITLES = {
    # --- Added 2026-12-23 ------------------------------------------------------------
    # The derived lead of these large sources was the title of one of their tables or a list of dimension
    # labels: Statistics Canada was headed "CIMT; Period of immigration by first official language spoken",
    # Statistics Netherlands "Verzorgingshuizen; per provincie, 1995", the EIA "Texas; California; Louisiana".
    # That text is the page title, the search-engine title and the catalog card. Each line below names the
    # producer's own database or releases, and claims no coverage that the page does not show.
    "statcan": "Statistics Canada data tables, by table number",
    "cbs_nl": "StatLine tables of Statistics Netherlands, in Dutch and in English — current and historical",
    "bfs": "STAT-TAB tables of the Swiss Federal Statistical Office (table titles in German)",
    "dst": "StatBank Denmark tables, one file for each table",
    "ssb": "StatBank Norway tables, one file for each table",
    "statfin": "StatFin database tables of Statistics Finland, one file for each table",
    "hagstofa": "Statistics Iceland database tables, one file for each table",
    "stat_estonia": "Statistics Estonia database tables, one file for each table",
    "stat_latvia": "Official statistics of Latvia — database tables, one file for each table",
    "stat_slovenia": "SiStat database tables of the Statistical Office of Slovenia, one file for each table",
    "istat": "Istat data warehouse — official statistics of Italy, one file for each data flow",
    "ksh_stadat": "STADAT summary tables — official statistics of Hungary",
    "cso": "Official statistics of Ireland — CSO tables",
    "eia": "U.S. and international energy statistics — petroleum, natural gas, electricity and coal",
    "fed_board": ("Financial accounts (Z.1), interest rates (H.15), money stock (H.6), industrial production (G.17) "
                  "and other Federal Reserve releases"),
    "ecb": "Euro exchange rates, ECB key interest rates, EURIBOR and euro area government bond yields",
    "boe": "Bank of England statistical database — interest rates, money, lending and exchange rates",
    "noaa": "Climate summaries of weather stations — monthly and annual",
    "un_wpp": "World Population Prospects — population estimates and projections by country and variant",
    "unsdg": "Indicators of the UN Sustainable Development Goals by country",
    "census": "U.S. Census Bureau economic indicators, international trade and international population data",
    "norgesbank": "Norges Bank statistics — financial and monetary series of Norway",
    "epu": "Economic Policy Uncertainty indexes by country, from newspaper coverage",
    "etr": "Ecological Threat Report — ecological risk indicators by country",
    # --- Added 2026-07-31 ------------------------------------------------------------
    # These 16 sources carry NO human series titles at all: their `title` column holds the
    # raw key, so the derived fallback could only emit code dumps like
    # "ADB:EGELC:AOMPC_BBL:AUS; ADB:EGELC:AOMPC_BBL:AZE" — published on the catalog cards and,
    # once the Status board grew descriptions, about to be published there too.
    # Every phrase below is read off something observable: the catalogued source name, the
    # homepage, or the dimension codes in the source's own keys (cited after each entry).
    # Nothing here asserts coverage or a date range that was not measured.
    "adb": "Key Indicators for Asia and the Pacific — macroeconomic, national accounts, energy and SDG indicators for ADB member economies",
    # keys: ADB:SDG:*, ADB:EO_NA_CONST:NSDGDP_R_XDC (national accounts), ADB:EGELC (energy)
    "cepii_gravity": "Gravity-model variables for every country pair — colonial ties, common language, contiguity, distance and trade-agreement membership",
    # keys: GRAVITY:col_dep:*, col_dep_ever, wto_d, over ordered country pairs (ABW:AFG ...)
    "fao_et": "Temperature change on land — surface temperature anomalies and their standard deviations by country and month",
    # titles: "Standard Deviation - Armenia"; measured coverage 1961-01-01 .. 2023-12-01
    "gapminder": "Long-run harmonised development indicators by country — health, demography, employment and economy",
    # keys: adults_with_hiv_percent_age_15_49, pneumonia_deaths_in_children_1_59_months, self_employed_percent_of_employment
    "harvard_atlas": "Atlas of Economic Complexity — economic complexity indices plus product-level trade values and global market shares",
    # keys: ATLAS:ECI:eci_hs12, ATLAS:HS12:import_value, ATLAS:HS12:global_market_share
    "imf_afrreo_direct": "Regional Economic Outlook, Sub-Saharan Africa — current account, fiscal balances and public debt as ratios to GDP",
    # keys: BCA_GDP_BP6, GGXWDG_GDP, DG_GDP, BXGS_GDP_BP6
    "imf_apdreo_direct": "Regional Economic Outlook, Asia and Pacific — real growth, inflation, unemployment and fiscal balances by economy",
    # keys: NGDP_RPCH, PCPIE_PCH, LUR.ILO, GGXCNL_GDP
    "imf_cofer_direct": "Currency composition of official foreign exchange reserves — holdings per reserve currency, in US dollars and as shares of allocated reserves",
    # keys: CI_USD/CI_AUD/CI_CAD/CI_CHF with NV_USD (value) and SHRO_PT (share)
    "imf_fas_direct": "Financial Access Survey — supply-side financial-inclusion indicators: branches, ATMs and accounts per adult and per unit area",
    # keys: COMBANK, PHTADLT_NUM (per 100k adults), PTKM2_NUM (per 1,000 km2), PTADLT_NUM
    "imf_fdi_direct": "Financial Development Index — composite indices for financial institutions and markets across depth, access and efficiency",
    # keys: FD_IX, FDA_IX, FDD_IX, FDE_IX, FI_IX, FMA_IX
    "imf_fsi": "Financial Soundness Indicators — banking-sector capital adequacy, asset quality, earnings and liquidity, at annual, quarterly and monthly frequency",
    # keys: FSANL_PT, FSCR_PT, FSCET_PT; A/Q/M frequencies all present in the store
    "imf_whdreo_direct": "Regional Economic Outlook, Western Hemisphere — growth, inflation, fiscal balances and public debt by economy",
    # keys: NGDP_RPCH, PCPIE_PCH, GGXGGEI_GDP, GGXWDG_GDP, BCA_GDP_BP6
    "imf_world_direct": "World Revenue Longitudinal Database — government revenue by category as a share of GDP",
    # keys: G1111/G1112/G113/G13 revenue codes with POGDP_PT (percent of GDP)
    "unesco_natmon": "UIS national monitoring — education indicators reported by national authorities, by country and year",
    # opaque numeric indicator codes (UNESCO_NATMON:10.NA.ABW.A); kept general deliberately
    "unesco_sdg": "UIS SDG 4 education indicators — completion, attendance and learning assessment, with equity breakdowns by country",
    # keys: CR.1 (completion rate), GAR.5T8 (gross attendance ratio), ADMI.ENDOFLOWERSEC.MAT
    "wid": "World Inequality Database — distributional national accounts: income and wealth shares, averages and thresholds by percentile group",
    # keys: acainc* (average), sdiinc* (share), tdiinc* (threshold) over p0p100, p60p70, p0p71
    # --- end 2026-07-31 additions ---------------------------------------------------
    # WHO / health
    "who_hwf": "Health workforce — medical doctors, nurses, midwives and other health workers per 10,000 population",
    "who_rs": "Road safety — traffic mortality, registered vehicles, and related population denominators",
    "who_sdg": "Health-related SDG indicators — mortality and death rates, disease burden, pollution-attributable deaths",
    # majors
    "eurostat": "European official statistics — economy, prices, population, industry, transport, environment",
    "bundesbank": "Exchange rates, interest rates, money and banking, and macroeconomic time series for Germany and the euro area",
    "worldbank_wdi": "World Development Indicators — economy, people, environment and infrastructure for all countries",
    "comtrade": "Merchandise trade — total imports and exports by reporter country, plus bilateral totals for major partner pairs (HS, all commodities)",
    "damodaran": "Valuation datasets — equity risk premiums, betas, margins, costs of capital by industry",
    "bea": "U.S. national accounts (NIPA) — GDP components, trade in goods and services, quarterly and annual",
    "bis": "Central bank policy rates — end-of-period rates across central banks (BIS)",
    "boc": "Canadian key series — consumer prices, core CPI, and the USD/CAD exchange rate (Valet API)",
    "bcrp": "Peruvian macro-financial series — exchange rates, interest rates and prices (BCRPData)",
    "ipea": "Brazilian macroeconomic series — exports, imports and GDP (Ipeadata)",
    "ksh": "Hungarian official statistics — external trade, enterprises, national accounts (STADAT)",
    "ofr": "U.S. secured-funding and repo reference rates — broad general collateral rate and percentiles",
    "oxcgrt": "COVID-19 government responses — school and workplace closures, containment and health policies",
    "rba": "Australian zero-coupon yield curves — discount factors, forward rates and yields (RBA)",
    "sec_edgar": "Company financial fundamentals extracted from SEC EDGAR filings",
    "snb": "Swiss National Bank data portal — banking, custody holdings and monetary statistics",
    "wikidata": "Company reference data from Wikidata — identifiers and attributes of listed firms",
    "unhcr": "Forced displacement — refugees, asylum-seekers and returnees by country (UNHCR)",
    "usda": "U.S. agricultural statistics — crop production and values by commodity (USDA NASS)",
    "whr": "World Happiness Report — self-reported life satisfaction (Figure 2.1 scope)",
    # IMF datasets (official dataset names)
    "imf_weo": "World Economic Outlook — GDP, prices, fiscal and external balances across economies and country groups",
    "imf_cofer": "Currency composition of official foreign exchange reserves (COFER)",
    "imf_afrreo": "Regional Economic Outlook: Sub-Saharan Africa — growth, fiscal and external balances",
    "imf_apdreo": "Regional Economic Outlook: Asia & Pacific — current accounts and fiscal balances",
    "imf_mcdreo": "Regional Economic Outlook: Middle East & Central Asia — current accounts and fiscal balances",
    "imf_whdreo": "Regional Economic Outlook: Western Hemisphere — fiscal balances and net lending/borrowing",
    "imf_bopagg": "Balance of payments — current account aggregates (BPM6), by country",
    "imf_commodity": "Primary commodity prices — global price indices for energy, food, metals and raw materials",
    "imf_cpi": "Consumer price indices — all items and percentage changes, by country",
    "imf_fas": "Financial Access Survey — ATMs, bank branches and account ownership by country",
    "imf_fdi": "Financial Development Index — depth, access and efficiency of institutions and markets",
    "imf_fiscaldecentralization": "Fiscal decentralization — subnational government shares of revenue and expenditure",
    "imf_fm": "Fiscal Monitor — revenue, expenditure and net lending/borrowing (% of GDP)",
    "imf_fsire": "Financial Soundness Indicators — reporting-entity coverage by sector",
    "imf_gender_budgeting": "Gender budgeting — budget documentation practices by country",
    "imf_gender_equality": "Gender equality — gender development and inequality indices",
    "imf_gfscofog": "Government Finance Statistics — expenditure by function of government (COFOG)",
    "imf_gfse": "Government Finance Statistics — expense by economic type",
    "imf_gfsfalcs": "Government Finance Statistics — financial assets and liabilities by counterpart sector",
    "imf_gfsibs": "Government Finance Statistics — integrated balance sheet",
    "imf_gfsmab": "Government Finance Statistics — main aggregates and balances (revenue, tax, contributions)",
    "imf_gfsssuc": "Government Finance Statistics — statement of sources and uses of cash",
    "imf_hpdd": "Historical Public Debt Database — debt-to-GDP ratios over the long run",
    "imf_namain_idc_n": "National accounts (SNA 2008) — GDP at market prices, current prices",
    "imf_pctot": "Commodity terms of trade — import and export price indices by country",
    "imf_pgcs": "Investment and capital stock — public and private capital (% of GDP)",
    "imf_pgi": "Principal Global Indicators — trade values, exchange rates and key macro series",
    "imf_psbsfad": "Public sector balance sheet — assets and liabilities by instrument",
    "imf_unsdg_imf_inputs": "IMF inputs to the UN SDG indicators — ATMs and bank branches per 100,000 adults",
    "imf_world": "World Revenue Longitudinal Data (WoRLD) — tax and revenue shares of GDP",
    # UNCTADstat tables (named from their own series content)
    "unctad_bopcaba": "Balance of payments — current account balance, annual",
    "unctad_ciocgeaia": "Creative goods trade — concentration indices for exports and imports",
    "unctad_cioiuibbicoeair4a": "ICT use by businesses — computers, internet and networks (core indicators)",
    "unctad_cpa": "Commodity prices — individual products (bananas, beef, …) in physical markets, annual",
    "unctad_cpia": "Consumer price indices — all items, annual average growth rates",
    "unctad_cpta": "Container port throughput — TEU handled by economy, annual",
    "unctad_fdiiaofasa": "Foreign direct investment — inward and outward stocks and flows, annual",
    "unctad_fmcpa": "Free-market commodity prices — individual products, annual",
    "unctad_fmcpia21": "Free-market commodity price indices (2015=100) — food, agricultural raw materials, all groups",
    "unctad_gasbeaiogasa": "Trade in goods — balance, exports and imports, seasonally adjusted",
    "unctad_gasbtbia": "Trade balance — goods, and goods and services, annual",
    "unctad_gasbtoia": "Total trade in goods and services — balance, exports, imports, annual",
    "unctad_gdpgbtoevbkoeatasa": "GDP by expenditure — consumption, construction, exports at constant prices",
    "unctad_gdptapccac2pa": "GDP — total and per capita, current and constant (2015) US dollars",
    "unctad_lscia": "Liner Shipping Connectivity Index — annual index and country rankings",
    "unctad_lsciq": "Liner Shipping Connectivity Index — quarterly index and growth rates",
    "unctad_mfbcoboa": "Merchant fleet by country of beneficial ownership, annual",
    "unctad_mmcascioeaiopa": "Merchandise trade structural change indices — exports and imports",
    "unctad_mpcadioeaia": "Merchandise product diversification — number of products exported and imported",
    "unctad_mtba": "Merchandise trade balance, annual",
    "unctad_mttasa": "Merchandise trade — exports and imports, seasonally adjusted",
    "unctad_mttgra": "Merchandise trade — growth rates of exports and imports, annual",
    "unctad_neera": "Nominal effective exchange rate indices, annual",
    "unctad_reericba": "Real effective exchange rate indices (consumer-price based), annual",
    "unctad_reerigdba": "Real effective exchange rate indices (GDP-deflator based), annual",
    "unctad_rfia": "Revealed factor intensities — exporter counts, human and physical capital indices",
    "unctad_rgdptapcgra": "Real GDP — annual growth rates, total and per capita",
    "unctad_sbeaiotsvsaga": "Services trade — exports and imports incl. commercial services, seasonally adjusted",
    "unctad_sbtisvsaga": "Services trade — balance, exports and imports incl. commercial services",
    "unctad_soigapotta": "ICT goods trade — imports, exports and re-exports as share of total trade",
    "unctad_sotwmfvbcoboa": "Share of world merchant fleet value by country of beneficial ownership",
    "unctad_srbca": "Merchant fleet registrations — gross tonnage by flag of registration",
    "unctad_tabbapotta": "Biotrade — biodiversity-based exports and imports as share of total trade",
    "unctad_tabmcioeaiopa": "Merchandise trade market concentration indices — exports and imports",
    "unctad_tabmscioeaiopa": "Merchandise trade structural change indices — exports and imports, annual",
    "unctad_tabpcioeaia": "Merchandise trade product concentration indices — exports and imports",
    "unctad_taupa": "Total and urban population — absolute and urban share, annual",
    "unctad_wstbtocabgoea": "World seaborne trade — crude oil and dry cargo loaded and unloaded",
}


# The per-source roll-up (one GROUP BY over `series`), with named parameters from forward_cutoffs.
ROLLUP_SQL = """
        SELECT source_id,
               COUNT(*)                       AS n_series,
               MIN(start_date)                AS min_start,
               MAX(end_date)                  AS max_end,
               COUNT(DISTINCT geography)      AS n_geo,
               MAX(last_updated)              AS last_updated,
               SUM(CASE WHEN %(fwd)s THEN 1 ELSE 0 END) AS n_forward,
               MAX(CASE WHEN %(fwd)s THEN end_date END) AS max_forward
        FROM series
        GROUP BY source_id
    """ % {"fwd": _FORWARD_PRED_SQL}


def load_registry():
    # READ-ONLY, and wait for the writers (2026-08-25). The site generator never writes
    # this database - it has no INSERT/UPDATE/DELETE and no commit() - but it opened it
    # read-write with no busy timeout, so a regen during a live crawl died with
    # "database is locked" and three SERVED sources (vdem, cbs_nl, gus_dbw) had no landing
    # page at all while the API served 783,100 / 5,154 / 194 series. The fleet writes
    # continuously by design, so "run it when nothing is writing" is not a real window.
    # mode=ro also makes it impossible for a page build to corrupt the catalogue.
    con = _catalogue_ro(timeout=120)
    con.execute("PRAGMA busy_timeout=120000")
    con.row_factory = sqlite3.Row

    licenses = {r["license_id"]: dict(r) for r in con.execute("SELECT * FROM license")}

    sources = {}
    for r in con.execute("SELECT * FROM source ORDER BY source_id"):
        sources[r["source_id"]] = dict(r)

    # Per-source series rollup (coverage facets) -- only from the registry.
    #
    # Series-level carve-outs are EXCLUDED here, so a page counts what a user can actually
    # download. Without this, worldbank published "692 series" while the worker gates 430 of
    # them as third-party data and serves 262 (measured 2026-08-30). The prefixes come from
    # denylist.ts, the same file the worker gates on, so the page and the gate cannot drift.
    # An unparsable denylist yields no prefixes and this degrades to the old unfiltered count,
    # loudly (see load_series_carveouts).
    series_roll = {}
    for r in con.execute(ROLLUP_SQL, forward_cutoffs(TODAY)):
        series_roll[r["source_id"]] = dict(r)

    # SUBTRACT carved series per affected source, rather than excluding them inside the
    # rollup above. Both give the same n_series; only this one is affordable.
    #
    # My first version put 11 `AND series_id NOT LIKE ...` terms in the GROUP BY, which
    # evaluates every term against every one of 13.5M rows. Measured 2026-08-30: the run was
    # still in its load phase after 40 minutes having read 71.5 GB, and I killed it. Only
    # THREE sources have carve-outs, so 318 sources were paying for a predicate that could
    # never match them — the same per-source-versus-global mistake the worker's browse
    # exclusion was corrected for on the same day.
    #
    # Each subtraction is a PK-range count (`series_id >= 'src:' AND < 'src;'`), which rides
    # the primary key, plus an anchored prefix for the indicator. `_` is escaped because it
    # is a LIKE wildcard and two of the three carve-out ids contain one.
    for _src, _inds in SERIES_CARVEOUTS.items():
        if _src not in series_roll:
            continue
        _carved = 0
        for _ind in _inds:
            _pat = re.sub(r"([\\%_])", r"\\\1", "%s:%s:" % (_src, _ind)) + "%"
            _carved += con.execute(
                "SELECT COUNT(*) FROM series "
                "WHERE series_id >= ? AND series_id < ? "
                "AND (series_id LIKE ? ESCAPE '\\' OR series_id = ?)",
                (_src + ":", _src + ";", _pat, "%s:%s" % (_src, _ind)),
            ).fetchone()[0]
        if _carved:
            series_roll[_src]["n_series"] = max(0, series_roll[_src]["n_series"] - _carved)
            print("  carve-out: %s n_series -%d (third-party series the worker gates)"
                  % (_src, _carved))
    # WITHHELD tables (api/worker/withheld.json) are not downloadable either: subtract them too (AR-341 #4)
    subtract_withheld(con, series_roll)

    # Recover a true start year that sane_date() would otherwise throw away wholesale.
    #
    # This is NOT a fix for a publication bug -- sane_date has rejected years below 1000 and
    # above MAX_SANE_YEAR since the initial release, so no impossible range has ever reached a
    # page. What it rejects, though, is the whole VALUE: a source whose MIN(start_date) is a
    # single corrupt row loses its coverage clause entirely, including the real coverage sitting
    # one row behind the bad one.
    #
    # Measured 2026-08-02: scb reports 0114, then 1749, 1800, 1851 -- only 5 of its 2,550 series
    # carry the impossible year, and Sweden's statistics office really does have data from 1749.
    # stat_slovenia is the same shape: 0001 on 23 rows of 4,134, then 1857. Both published no
    # coverage at all. maddison and ggdc must NOT be touched by this: their year-1 starts are
    # genuine, corroborated by 0730, 1000, 1300 standing right behind them.
    #
    # So the test is CORROBORATION, not a cutoff. An ancient start is trusted when other ancient
    # values stand near it, and discarded as parse damage when it stands alone -- in which case
    # the source falls back to its first plausible year instead of losing the clause. Effect,
    # measured by regenerating the whole site both ways: exactly 2 pages change, both gaining a
    # true fact. Every other page is byte-identical.
    for sid, roll in series_roll.items():
        try:
            first = int(str(roll.get("min_start"))[:4])
        except (TypeError, ValueError):
            continue
        if first >= 1000:
            continue
        years = [int(y[0]) for y in con.execute(
            "SELECT DISTINCT substr(start_date,1,4) y FROM series "
            "WHERE source_id=? AND start_date IS NOT NULL ORDER BY y LIMIT 4", (sid,))
            if y[0] and y[0].isdigit()]
        if sum(1 for y in years if y < 1500) >= 3:
            continue                      # genuinely ancient coverage (maddison, ggdc): keep it
        plausible = [y for y in years if y >= 1000]
        roll["min_start"] = f"{plausible[0]:04d}-01-01" if plausible else None


    _subs, _measures = _derive_subtitles(con)
    for sid, s in _subs.items():
        if sid in series_roll:
            series_roll[sid]["auto_subtitle"] = s
    # schema.org/variableMeasured candidates (complete enumerations only -- see
    # _measure_stems); an empty list simply means the field is omitted downstream.
    for sid, m in _measures.items():
        if sid in series_roll:
            series_roll[sid]["measures"] = m

    # Distinct frequency / category per source (small sets -> fetch separately).
    freqs, cats, geos = {}, {}, {}
    for r in con.execute(
        "SELECT source_id, frequency FROM series "
        "WHERE frequency IS NOT NULL GROUP BY source_id, frequency"
    ):
        freqs.setdefault(r["source_id"], []).append(r["frequency"])
    for r in con.execute(
        "SELECT source_id, category FROM series "
        "WHERE category IS NOT NULL GROUP BY source_id, category"
    ):
        cats.setdefault(r["source_id"], []).append(r["category"])
    for r in con.execute(
        "SELECT source_id, geography FROM series "
        "WHERE geography IS NOT NULL AND geography != '' "
        "GROUP BY source_id, geography LIMIT 100000"
    ):
        geos.setdefault(r["source_id"], []).append(r["geography"])

    # Source-level human metadata (Task #5): description_key / citation_* / processing.
    # These are baked identically onto every series of a source, so one row suffices.
    source_meta = {}
    for r in con.execute("SELECT source_id, metadata FROM series GROUP BY source_id"):
        try:
            m = json.loads(r["metadata"]) if r["metadata"] else {}
        except (ValueError, TypeError):
            m = {}
        source_meta[r["source_id"]] = {
            "description_key": m.get("description_key"),
            "description_processing": m.get("description_processing"),
            "citation_short": m.get("citation_short"),
            "citation_long": m.get("citation_long"),
        }

    con.close()

    for sid, roll in series_roll.items():
        roll["frequencies"] = sorted(set(freqs.get(sid, [])))
        roll["categories"] = sorted(set(cats.get(sid, [])))
        roll["geographies"] = sorted(set(geos.get(sid, [])))

    apply_served_facts(series_roll, required=page_source_ids(sources, licenses, series_roll))
    return licenses, sources, series_roll, source_meta


SERVED_FACTS = os.path.join(HERE, "served_facts.json")


def load_served_facts(path=None):
    """catalog/served_facts.json: what the public API serves, MEASURED (n_series per source from
    /v1/catalog?source=<id> total; optional per-source frequency codes). None when absent or unreadable.

    WHY (2026-11-17, pre-deploy review C1). The local catalogue can run ahead of the served one: statcan's
    lane catalogued 1,270 new ids that the frozen serving catalogue does not hold (/v1/series answers
    "unknown series id"), so a page built from the local file said 467,611 series while the API serves
    466,341. A page is a promise about what a user can download, so it may never claim more than is served.

    REFUSES (2026-11-18): a MISSING file and a STALE one both stop the build. A missing file used to print a
    warning and leave every page uncapped, which is the failure the file exists to prevent; a file from an
    earlier day caps today's pages at yesterday's serving state. The file is written by
    tools/refresh_served_facts.py, and that is the FIRST step of every build (REFRESH_COMMAND)."""
    p = path or SERVED_FACTS
    if not os.path.exists(p):
        raise SystemExit(f"FATAL: no {p} - without it no page count is capped at what the API serves. "
                         f"Measure it first: {REFRESH_COMMAND}")
    try:
        with open(p, encoding="utf-8") as fh:
            doc = json.load(fh)
        counts = {str(k): int(v) for k, v in doc["n_series"].items()}
        freqs = {str(k): [str(c) for c in v["codes"]] for k, v in (doc.get("frequencies") or {}).items()}
    except Exception as e:                                   # noqa: BLE001
        raise SystemExit(f"FATAL: {p} is unreadable ({type(e).__name__}: {e}) - a page could claim more "
                         "series than the API serves") from None
    if any(v < 0 for v in counts.values()):
        raise SystemExit(f"FATAL: {p} holds a negative series count - not a measurement")
    check_served_facts_age(doc.get("measured_utc"), p)
    return {"n_series": counts, "frequencies": freqs, "measured_utc": doc.get("measured_utc")}


# How old served_facts.json may be when a build reads it. The refresh is the first step of the SAME manual
# build (it takes minutes; nothing in CI runs this generator - deploy-site.yml only uploads catalog/site), so
# a correct build reads a file measured minutes ago. 24 h leaves room for a build that is started, reviewed
# and finished the next morning, and no more: the served catalogue changes whenever a D1 catalogue sync
# lands, and a page capped at an older measurement can claim series the API no longer serves.
SERVED_FACTS_MAX_AGE_HOURS = 24
# The one emergency override (the API down, a page fix that cannot wait). It never covers a MISSING file, and
# it is announced in the build log every time it is used.
SERVED_FACTS_STALE_ENV = "ECONDL_ALLOW_STALE_SERVED_FACTS"
REFRESH_COMMAND = "python tools/refresh_served_facts.py"


def check_served_facts_age(measured_utc, path="served_facts.json", now=None):
    """SystemExit unless `measured_utc` is a real UTC stamp no older than SERVED_FACTS_MAX_AGE_HOURS (and not
    in the future). With SERVED_FACTS_STALE_ENV=1 a stale file is allowed, LOUDLY. Returns the age in hours."""
    from datetime import timezone
    try:
        t = datetime.strptime(str(measured_utc), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        raise SystemExit(f"FATAL: {path} measured_utc {measured_utc!r} is not a UTC timestamp "
                         f"(YYYY-MM-DDTHH:MM:SSZ). Re-measure: {REFRESH_COMMAND}") from None
    now = now or datetime.now(timezone.utc)
    age_h = (now - t).total_seconds() / 3600.0
    if age_h < -0.1:
        raise SystemExit(f"FATAL: {path} measured_utc {measured_utc} is in the future (clock or file wrong)")
    if age_h <= SERVED_FACTS_MAX_AGE_HOURS:
        return age_h
    if os.environ.get(SERVED_FACTS_STALE_ENV) == "1":
        bar = "!" * 100
        print(f"\n{bar}\n!!  {SERVED_FACTS_STALE_ENV}=1: building from a STALE served_facts.json, measured "
              f"{measured_utc} ({age_h:.1f} h old, limit {SERVED_FACTS_MAX_AGE_HOURS} h).\n!!  Page counts are "
              f"capped at THAT day's serving state, not today's. Do not deploy this build without saying so.\n"
              f"{bar}\n")
        return age_h
    raise SystemExit(f"FATAL: {path} was measured {measured_utc}, {age_h:.1f} h ago (limit "
                     f"{SERVED_FACTS_MAX_AGE_HOURS} h). Re-measure first: {REFRESH_COMMAND}")


def page_source_ids(sources, licenses, series_roll):
    """The sources that get a dataset page: the predicate main() applies through build_record (licence
    reservable, not denylisted, at least one catalogued series). Each one needs a served_facts.json entry."""
    return {sid for sid in sources
            if series_roll.get(sid)
            and bool((licenses.get(sources[sid].get("license_id")) or {}).get("reservable", 0))
            and sid not in DENYLISTED}


def page_records(sources, licenses, series_roll, sidecar, source_meta):
    """The records main() writes a page for. Membership comes ONLY from page_source_ids, so the served-facts
    check, the refresh tool and the page writer share one definition (re-review of #292, C2). build_record's
    own `reservable` gate must agree; if it does not, the build stops instead of writing a wrong page."""
    records = []
    for sid in sorted(page_source_ids(sources, licenses, series_roll)):
        rec = build_record(sid, sources[sid], licenses, series_roll.get(sid),
                           (sidecar or {}).get(sid), (source_meta or {}).get(sid))
        if not rec["reservable"]:
            raise SystemExit(f"FATAL: page_source_ids picked {sid}, but build_record says it is not "
                             f"reservable. The two gates disagree; fix the predicate before building.")
        records.append(rec)
    return records


def apply_served_facts(series_roll, facts=None, required=()):
    """Hold every source's n_series at or below its served count (never raise it), and use the served frequency
    codes where served_facts.json lists them. Returns {source_id: (local, served)} for the sources it lowered.

    `required` are the sources that will get a page: one with NO entry in the file stops the build, because
    an absent entry would leave that page uncapped (pre-build review C1, 2026-11-18). A source measured at 0
    is marked `not_yet_served`: its page says so and never falls back to the local count."""
    facts = load_served_facts() if facts is None else facts
    missing = sorted(set(required) - set(facts["n_series"]))
    if missing:
        raise SystemExit(f"FATAL: {len(missing)} source(s) that get a page have no served count in "
                         f"served_facts.json: {missing[:20]}{' ...' if len(missing) > 20 else ''}. "
                         f"Re-measure: {REFRESH_COMMAND}")
    lowered = {}
    for src, roll in series_roll.items():
        served = facts["n_series"].get(src)
        if served is not None and roll.get("n_series", 0) > served:
            lowered[src] = (roll["n_series"], served)
            roll["n_series"] = served
            print("  served cap: %s n_series %d -> %d (the API serves %d, measured %s)"
                  % (src, lowered[src][0], served, served, facts.get("measured_utc")))
        if served == 0:
            roll["n_series"] = 0
            roll["not_yet_served"] = True
            print("  not yet served: %s (the API serves 0 series, measured %s)" % (src, facts.get("measured_utc")))
        if src in facts["frequencies"]:
            roll["frequencies"] = sorted(set(facts["frequencies"][src]))
    return lowered


def load_sidecar():
    if not os.path.exists(CATALOG_JSON):
        return {}, None
    cat = json.load(open(CATALOG_JSON, encoding="utf-8"))
    by_id = {s["id"]: s for s in cat.get("sources", [])}
    return by_id, cat.get("generated")



# ---------------------------------------------------------------------------- #
#  Is this database actually on the automated refresh yet?
# ---------------------------------------------------------------------------- #
_FETCHER_BACKED = {"extend_by_date", "overwrite_if_changed", "sdmx_delta",
                   "manual_vintage", "bulk_snapshot_if_changed"}


def load_wiring():
    """{source_id: True/False} — is this database ACTUALLY refreshed automatically today?

    Read straight from the files that decide it, NOT from catalog.json's sidecar: the sidecar is
    generated on its own cadence and can lag, and this is a claim a visitor will hold us to. A
    page that says "Update cadence: monthly" for a database still on its initial load is a
    promise we are not keeping.

    WIRED = the source would actually run. Three mechanisms refresh things, and using only the
    first got this WRONG on the first attempt — bundesbank, un_wpp and sec_edgar were labelled
    "not yet wired" on the public site when they are refreshed every day:
      1. registry.yaml `live: true`         (the daily updater's live tier)
      2. the updater-heavy.yml matrix       (bundesbank, un_wpp, cepii_gravity, eia)
      3. sec-edgar-daily.yml                (sec_edgar)
    AND, for the fetcher-backed strategies, the fetcher module must exist — cepii_gravity and
    eia are in the matrix with no fetcher, so the orchestrator prints "PENDING — no adapter
    built" and skips them forever. Mirrors tools/audit_schedule_coverage.scheduled_sources() and
    orchestrate._has_adapter, so the site, the runner and the audit cannot disagree.
    """
    root = os.path.dirname(HERE)
    reg_path = os.path.join(root, "updater", "registry.yaml")
    if not os.path.exists(reg_path):
        return {}
    try:
        import yaml
        reg = yaml.safe_load(open(reg_path, encoding="utf-8"))
    except Exception:                                        # noqa: BLE001
        return {}
    fdir = os.path.join(root, "updater", "strategies", "fetchers")
    by_id = {e.get("source_id"): e for e in (reg.get("sources") or []) if e.get("source_id")}

    scheduled = {sid for sid, e in by_id.items() if e.get("live")}
    heavy_path = os.path.join(root, ".github", "workflows", "updater-heavy.yml")
    if os.path.exists(heavy_path):
        m = re.search(r"ALL='(\[[^']*\])'", open(heavy_path, encoding="utf-8").read())
        if m:
            try:
                scheduled |= set(json.loads(m.group(1)))
            except Exception:                                # noqa: BLE001
                pass
    sec_path = os.path.join(root, ".github", "workflows", "sec-edgar-daily.yml")
    if os.path.exists(sec_path):
        scheduled |= set(re.findall(r"sec_edgar(?:_xbrl)?",
                                    open(sec_path, encoding="utf-8").read()))

    out = {}
    for sid, e in by_id.items():
        wired = sid in scheduled
        if wired and e.get("strategy") in _FETCHER_BACKED:
            wired = os.path.exists(os.path.join(fdir, f"{sid}.py"))
        out[sid] = wired
    # The CATALOGUE id `sec_edgar` (XBRL fundamentals, registry entry sec_edgar_xbrl) is refreshed by
    # sec-edgar-daily.yml. Until 2026-09-24 it read as wired only because the 13F entry carried the same id;
    # that entry is sec_edgar_13f now (R275), so the page states the real reason.
    if "sec_edgar" in scheduled:
        out["sec_edgar"] = True
    return out


WIRING = load_wiring()


def load_registry_meta():
    """{source_id: {"paused", "run_location", "served_by"}} from updater/registry.yaml - what decides which run, if
    any, refreshes a source that is NOT on the cloud daily run (WIRING says which ones are).

    `paused: "<reason>"` (next to `live: false`) marks a source taken off every run on purpose; updater/registry.py
    refuses it on a source that a run still picks up (live, the heavy matrix, sec-edgar-daily).
    `run_location: local` sources are run by the workstation update pass (tools/_list_local_sources.py), which is
    not live-only and leaves paused sources out. `served_by: lane` sources are refreshed by their own continuous lane (statcan)."""
    reg_path = os.path.join(os.path.dirname(HERE), "updater", "registry.yaml")
    try:
        import yaml
        reg = yaml.safe_load(open(reg_path, encoding="utf-8"))
    except Exception:                                        # noqa: BLE001
        return {}
    out = {}
    for e in reg.get("sources") or []:
        sid = e.get("source_id")
        if not sid:
            continue
        pz = e.get("paused")
        out[sid] = {"paused": pz.strip() if isinstance(pz, str) and pz.strip() else None,
                    "run_location": e.get("run_location") or "any", "served_by": e.get("served_by")}
    return out


REG_META = load_registry_meta()
PAUSED = {sid: m["paused"] for sid, m in REG_META.items() if m["paused"]}


def load_publisher_citations(path=None):
    """{source_id: entry}: the citation each publisher asks for, with the page it was read on.
    An entry without that page, or with nothing to say, is refused: a citation is read, never remembered."""
    path = path or os.path.join(HERE, "publisher_citations.json")
    with open(path, encoding="utf-8") as f:
        table = json.load(f)["sources"]
    for sid, e in table.items():
        bad = [k for k in ("read_url", "read_on") if not e.get(k)]
        says = {k for k in e if e[k]} & {"citation", "name", "attribution", "note"}
        if bad or not says or set(e) - {"citation", "name", "attribution", "terms_url", "note", "read_url", "read_on", "last_update"}:
            raise ValueError(f"publisher_citations.json: {sid}: missing {bad}, nothing to say, or unknown key")
        # The date of the last update that the publisher states is in ONE place, `last_update`.
        for k in ("citation", "attribution"):
            if "{last_update}" in e.get(k, ""):
                e[k] = e[k].replace("{last_update}", e["last_update"])
    return table


PUBLISHER_CITATIONS = load_publisher_citations()

LIBRARY_CLAUSE = "Compiled and redistributed by the Elkassabgi Data Library."
FAO_NOTE = ('FAO asks for two dates in this citation: the year of its last update, after "FAO.", and the day of your '
            'download, before the address ("Accessed on 5 March 2027").')
# FAO closed these datasets; the FAO dataset that feeds them now (updater/strategies/fetchers/_faostat_maps/*.json). The
# notes of ga, gb, ge and qp are in publisher_citations.json; the ended ones are in updater/discontinued.yaml.
FAO_MOVED = {"fao_ep": "Pesticides Use", "fao_gr": "Emissions from Crops", "fao_gy": "Emissions from Crops",
             "fao_qa": "Crops and livestock products", "fao_ql": "Crops and livestock products"}

# Words in a stored citation that describe our own work, not the publisher's data. Each is removed or said
# plainly; the catalogue text itself is a separate, reviewed write.
_CITATION_CLEANUPS = [
    (re.compile(r"International Monetary Fund(?:\s+[-—]|,)\s+(?=International Monetary Fund\b)"), ""),
    (re.compile(r"\s*\((?:IMF, )?direct(?: from api\.imf\.org)?\)"), ""),
    (re.compile(r";\s*direct from api\.imf\.org(?=\))"), ""),
    (re.compile(r", one of the four flows the former MFS dataset was split into"), ""),
    (re.compile(r"Retrieved directly from the IMF SDMX API \(api\.imf\.org\)\."),
     "Retrieved from https://www.imf.org/en/data."),
    (re.compile(r"RETRIEVED VIA Our World In Data's republication of the CPI \((https://[^\s)]+)\), not from "
                r"transparency\.org directly\. TI's CPI datasets are CC BY 4\.0 and OWID's republication is CC BY 4\.0\."),
     r"Retrieved from the copy of Our World in Data (\1). Licence: CC BY 4.0."),
    (re.compile(r"Redistributed by the Elkassabgi Data Library under written permission granted \d{4}-\d\d-\d\d; "
                r"non-commercial use, attribution required\."),
     "Non-commercial use, attribution required. " + LIBRARY_CLAUSE),
]


def public_citation(text):
    """A stored citation without the words that describe our own work (_CITATION_CLEANUPS)."""
    for rx, new in _CITATION_CLEANUPS:
        text = rx.sub(new, text)
    return text


def fao_dataset(name):
    """The dataset part of an FAOSTAT source name, "<dataset> (domain XX)", from its three stored forms; else None."""
    m = re.search(r"\(FAO\)\s+—\s+FAOSTAT, (.+)$", name) or re.match(r"FAOSTAT -- (.+), Food and Agriculture ", name)
    if m:
        return m.group(1)
    m = re.match(r"FAOSTAT \(Food and Agriculture [^)]*\) - domain (\w+)(?: \((.+)\))?$", name)
    return (f"{m.group(2)} (domain {m.group(1)})" if m.group(2) else f"domain {m.group(1)}") if m else None


def source_citation(rec, stored=None):
    """The citation of a source that has data to download here, producer first:
    1. FAOSTAT and UNCTADstat: the form those publishers ask for, with the name of the dataset. One credit line
       is shared by up to 97 UNCTAD sources, so without the dataset a reader cannot tell what was used;
    2. the stored citation, without the words about our own work;
    3. the required credit line word for word (or the name of the source), its address, and this library.
    Until 2026-12-23 a page with no stored citation showed none (129 of 321 pages)."""
    home = f" Retrieved from {rec['homepage']}." if rec.get("homepage") else ""
    if rec["id"].startswith("fao_") and fao_dataset(rec["name"]):
        # FAO's page of dataset OA states another licence version (CC BY 3.0 IGO), so 4.0 is not written there
        licence = "" if rec["id"] == "fao_oa" else "Licence: CC-BY-4.0. "
        return (f"FAO. FAOSTAT: {fao_dataset(rec['name'])}. {rec.get('homepage') or 'https://www.fao.org/faostat/en/'} "
                f"{licence}{LIBRARY_CLAUSE}")
    if rec["id"].startswith("unctad_") and rec.get("subtitle"):
        code = re.search(r"/dataviewer/(US\.\w+)$", rec.get("homepage") or "")
        # a subtitle can run on into its first series ("... annual (2015=100) - All food (Growth rate ...")
        dataset = re.sub(r"(\(2015=100\)| - Annual) - .*$", r"\1", rec["subtitle"].split("; ")[0]).rstrip("….")
        dataset += f" ({code.group(1)})" if code else ""
        return f"United Nations Trade and Development Data Hub (UNCTADstat). {dataset}.{home} {LIBRARY_CLAUSE}"
    if stored:
        return public_citation(stored)
    lead = " ".join((rec.get("attribution") or rec.get("name") or "").split()).rstrip(".")
    return f"{lead}.{home} {LIBRARY_CLAUSE}" if lead else None


def load_discontinued(path=None):
    """{source_id: entry} from updater/discontinued.yaml - archival copies, served frozen (see discontinued_rows).

    WHY (2026-10-20, review of unctad_trademerchgr). Every decision in that file cites the owner's rule of
    2026-08-09: archival sources stay listed "labelled so nobody expects fresh data". This generator never read
    the file, so the label did not exist: a relay-era archival page said "not yet wired - the data here is the
    verified initial load" (a promise of a fetcher the file says cannot exist), and unctad_trademerchgr, once its
    registry entry went, would have said "weekly (not automated at the moment)". refresh_rows now prints an
    archival line for every source listed here, ahead of every other rule.

    An ABSENT file labels nothing (a checkout without it makes no claim). A file that exists and cannot be read,
    or names no source, STOPS the build: a silent {} would put the false "not yet wired" line back on every archival page."""
    p = path or os.path.join(os.path.dirname(HERE), "updater", "discontinued.yaml")
    if not os.path.exists(p):
        return {}
    try:
        import yaml
        with open(p, encoding="utf-8") as fh:
            doc = yaml.safe_load(fh) or {}
        out = {str(e["source_id"]): e for e in (doc.get("sources") or [])}
        if not out:                     # a file that EXISTS and names nobody is a broken file, not "none"
            raise ValueError("no source_id in it")
        for sid, e in out.items():      # an optional `label` must be a real sentence (see discontinued_rows)
            if "label" in e and not (isinstance(e["label"], str) and e["label"].strip()
                                     and e["label"].strip()[-1] in ".!?"):
                raise ValueError(f"{sid}: `label` must be a non-empty sentence ending in . ! or ?, "
                                 f"got {e['label']!r}")
        return out
    except Exception as e:                                   # noqa: BLE001
        raise SystemExit(f"FATAL: {p} is unreadable ({type(e).__name__}: {e}) - the archival label of every "
                         "discontinued source depends on it") from None


DISCONTINUED = load_discontinued()


def discontinued_rows(entry):
    """The two refresh rows of a source listed in discontinued.yaml. Every clause is what that file holds for ALL of
    its entries: the copy here is an archival one, it is the last one, and nothing refreshes it. Whether the
    publisher discontinued the whole dataset is per entry (the first sentence below), not true of every entry.

    `label` (optional, per entry) replaces ONLY the first sentence, "<publisher> has discontinued this dataset.",
    where the entry's own finding shows that sentence overstates (2026-10-20, AR-355's note): unesco_film still has
    1 of its 76 codes published, unesco_clte 21 of its 408 (the CE.RA.* codes, a form our own keys already use).
    The second sentence is fixed here, so no label can drop the archival claim. A labelled entry's cadence row
    reads "archival copy", not "discontinued by the publisher", so the two rows never contradict each other."""
    who = esc(str(entry.get("publisher") or "The publisher").strip())
    if entry.get("label"):
        # the cadence row must not repeat the claim the label withdraws ("discontinued by the publisher")
        first, cadence = esc(entry["label"].strip()), "none &mdash; <em>archival copy</em>"
    else:
        first, cadence = f"{who} has discontinued this dataset.", "none &mdash; <em>discontinued by the publisher</em>"
    return [("Update cadence", cadence),
            ("Automated refresh", f"<strong>archival</strong> &mdash; {first} "
                                  "This is the final copy, and it is not updated.")]


def _state_db_path():
    """THE updater's state database (updater.config.STATE_DB: AQUEDUCT_STATE_DIR, else <root>/data/_aqueduct)."""
    root = os.path.dirname(HERE)
    if root not in sys.path:
        sys.path.insert(0, root)
    from updater import config                                  # noqa: PLC0415
    return config.STATE_DB


def read_state_facts(path=None):
    """{"last_success": {sid: utc}, "attempted": {sid, ...}} from the updater state, READ-ONLY; None when it cannot
    be read (then no page claims a source never ran, and none names a date).

      last_success  source_state.last_success_utc: the last run that ENDED ok or no_change - a fully completed run,
                    not "the last update" (a partial that merged rows never sets it, R231);
      attempted     sources with a unit_state.last_attempt_utc: the orchestrator HAS run them (census and oecd merged
                    rows on partial runs and have no last_success - they must never read as never wired)."""
    path = path or _state_db_path()
    if not os.path.isfile(path) or os.path.getsize(path) == 0:
        print(f"  WARNING: no updater state at {path} - no page names a run date or calls a source never wired")
        return None
    try:
        uri = "file:" + path.replace("\\", "/") + "?mode=ro"
        con = sqlite3.connect(uri, uri=True, timeout=60)   # plain-open: the updater's state.db, read-only
        try:
            ls = con.execute("SELECT source_id, last_success_utc FROM source_state "
                             "WHERE last_success_utc IS NOT NULL AND last_success_utc != ''").fetchall()
            at = con.execute("SELECT DISTINCT source_id FROM unit_state "
                             "WHERE last_attempt_utc IS NOT NULL AND last_attempt_utc != ''").fetchall()
        finally:
            con.close()
    except sqlite3.Error as e:
        print(f"  WARNING: updater state unreadable ({e}) - no page names a run date or calls a source never wired")
        return None
    return {"last_success": {sid: str(ts) for sid, ts in ls}, "attempted": {r[0] for r in at}}


_STATE_CACHE = []


def state_facts():
    """read_state_facts() once per process, on first use (never at import)."""
    if not _STATE_CACHE:
        _STATE_CACHE.append(read_state_facts())
    return _STATE_CACHE[0]


_DEFAULT = object()
BOARD = " See the <a href=\"status.html\">Source Status board</a>."


def refresh_rows(sid, cadence, wiring=_DEFAULT, meta=_DEFAULT, state=_DEFAULT, disc=_DEFAULT):
    """The "Update cadence" and "Automated refresh" rows of a source page: [(label, html), ...]. Every sentence is
    one the registry, updater/discontinued.yaml or the updater state proves (AR-345):

      discontinued (discontinued.yaml)  "none - discontinued by the publisher"; "archival - <publisher> has
                                        discontinued this dataset. This is the final copy, and it is not updated."
                                        Checked FIRST: no other rule may promise a refresh for it.
      paused (registry)                 "(paused)"; "paused - <reason>."
      wired (WIRING: the cloud daily, the heavy matrix, sec-edgar-daily)
                                        the cadence; "live - this database is on the daily update run"
      served_by: lane                   "(its own update lane)"; "refreshed by its own update lane, not the cloud
                                        daily run." - no date: the lane does not report through source_state
      run_location: local               "(workstation update pass)"; "on the workstation update pass, not the cloud
                                        daily run - last fully completed automated run <date>" | "- no automated
                                        run has completed without errors yet" | (state unreadable) no clause
      anything else that has run        "(not automated at the moment)"; "not on the cloud daily run or the
                                        workstation update pass - last fully completed automated run <date>" | ...
      never attempted (state readable)  "(target - not yet automated)"; "not yet wired - the verified initial load"
    No WIRING at all (the registry could not be read) says nothing, as before. Every refresh row links the board."""
    wiring = WIRING if wiring is _DEFAULT else wiring
    meta = REG_META if meta is _DEFAULT else meta
    disc = DISCONTINUED if disc is _DEFAULT else disc
    if sid in (disc or {}):
        return discontinued_rows(disc[sid])
    m = (meta or {}).get(sid) or {}
    rows = []

    def cad(note=""):
        if cadence:
            rows.append(("Update cadence", esc(cadence) + (f" <em>({note})</em>" if note else "")))

    if m.get("paused"):
        cad("paused")
        rows.append(("Automated refresh", "<strong>paused</strong> &mdash; " + esc(m["paused"]) + "." + BOARD))
        return rows
    wired = bool(wiring.get(sid, False)) if wiring else None
    if wired is None:
        cad()
        return rows
    if wired:
        cad()
        rows.append(("Automated refresh", "<strong>live</strong> &mdash; this database is on the daily update run"))
        return rows
    if m.get("served_by") == "lane":
        cad("its own update lane")
        rows.append(("Automated refresh", "refreshed by its own update lane, not the cloud daily run." + BOARD))
        return rows
    st = state_facts() if state is _DEFAULT else state
    ran = st is not None and sid in st["attempted"]
    done = (st or {}).get("last_success", {}).get(sid) if st is not None else None
    when = (f" &mdash; last fully completed automated run {esc(str(done)[:10])}" if done else
            " &mdash; no automated run has completed without errors yet" if ran else "")
    if st is not None and not ran and not done:
        cad("target &mdash; not yet automated")
        rows.append(("Automated refresh", "not yet wired &mdash; the data here is the verified initial load." + BOARD))
        return rows
    if m.get("run_location") == "local":
        cad("workstation update pass")
        rows.append(("Automated refresh", "on the workstation update pass, not the cloud daily run" + when + "." +
                     BOARD))
        return rows
    cad("not automated at the moment")
    rows.append(("Automated refresh", "not on the cloud daily run or the workstation update pass" + when + "." + BOARD))
    return rows


def load_resolvable():
    """Source ids the WORKER can actually serve — SUPPORTED_SOURCES in api/worker/src/util.ts.

    A page is a promise. cepii_gravity had a full dataset page with a "Download" call to action
    while `/v1/series/cepii_gravity:...csv` returned **404**, because the source is catalogued
    locally but absent from the worker's resolver — the same shape as the IEP sources, which
    went live searchable with zero objects behind them and a Download button that failed on
    every click. Verified 2026-07-30 against the live API with a real key: boc 200, cepii_gravity
    404.

    Comments are stripped before scanning, or prose words get harvested as ids (the R137 shape).
    Empty set => unknown, and callers must then NOT downgrade anything: silence beats a wrong
    "unavailable" badge on a database that works.
    """
    path = os.path.join(os.path.dirname(HERE), "api", "worker", "src", "util.ts")
    if not os.path.exists(path):
        return set()
    src = open(path, encoding="utf-8").read()
    m = re.search(r"SUPPORTED_SOURCES\s*:\s*readonly\s+string\[\]\s*=\s*\[(.*?)\]\s*;",
                  src, re.S)
    if not m:
        return set()
    body = re.sub(r"//.*", "", m.group(1))              # line comments (no DOTALL -> per line)
    body = re.sub(r"/\*.*?\*/", "", body, flags=re.S)   # then block comments
    return set(re.findall(r'"([^"]+)"', body))


def load_denylisted():
    """Source ids the worker REFUSES with 451 — NON_REDISTRIBUTABLE in api/worker/src/denylist.ts.

    Separate from the resolver list on purpose: a source can be in SUPPORTED_SOURCES (the worker
    knows how to serve it) and still be denylisted (the worker must not). `load_resolvable`
    checked only the first, so `unsdg` shipped a page saying "Redistributable." with seven "Free
    download" buttons while `/v1/catalog?source=unsdg` answered 451. Verified live 2026-08-25.

    READ THROUGH core/gen_denylist.committed_gate (2026-09-10), which RAISES on an unreadable gate -
    an empty or whitespace-only file, no parseable literal, or a literal with zero readable entries -
    and reads both quote styles. This loader used to keep its own parser with the opposite contract,
    "unreadable => empty => subtract NOTHING", chosen so that a parse failure could never strip the
    download offer from every page. But subtracting nothing is the same failure pointed the other
    way: every gated source's page then offers "Free download" while the worker answers 451, and a
    prettier singleQuote reformat of denylist.ts produced exactly that, silently. Stopping the
    generator meets both concerns: nothing is stripped and nothing false is published. The one
    legitimate empty result - a checkout without the worker - is kept: committed_gate returns an
    empty set when the file is absent.
    """
    import sys as _sys
    root = os.path.dirname(HERE)
    if root not in _sys.path:
        _sys.path.insert(0, root)
    from core.gen_denylist import committed_gate   # reads the worker's own "denylist.ts"
    return committed_gate()


DENYLISTED = load_denylisted()


def load_series_carveouts():
    """SERIES-level carve-outs — SERIES_CARVEOUTS in api/worker/src/denylist.ts.

    The source is redistributable but specific indicators inside it embed third-party data its
    licence does not cover, so the worker gates those series individually. This generator knew
    about the SOURCE-level denylist above and nothing about this one, so every published count
    included series a user can never download.

    Measured 2026-08-30: catalog/site/worldbank.html stated "692 series" three times. Of those
    692, **430** are carved (SL.UEM.TOTL.ZS 235 + FP.CPI.TOTL.ZG 195) and 262 remain — a 2.64x
    overstatement on a public page. worldbank_wdi carries the same carve-out rule but has zero
    catalogue rows under those indicators, so it was never overstated: a rule can be present and
    bind nothing, which is why this is measured per source rather than assumed from membership.

    Returns {source_id: [indicator, ...]}. Same empty-set contract as the loaders above — an
    unparsable file subtracts NOTHING rather than silently zeroing every count — but it says so
    loudly, because for a COUNT the failure direction is a published overstatement, not a
    missing download button.
    """
    path = os.path.join(os.path.dirname(HERE), "api", "worker", "src", "denylist.ts")
    if not os.path.exists(path):
        print("  WARNING: denylist.ts absent — series carve-outs NOT subtracted from counts")
        return {}
    src = open(path, encoding="utf-8").read()
    m = re.search(r"SERIES_CARVEOUTS[^=]*=\s*\{(.*?)\n\};", src, re.S)
    if not m:
        print("  WARNING: SERIES_CARVEOUTS unparsable — carve-outs NOT subtracted from counts")
        return {}
    body = re.sub(r"//[^\n]*", "", m.group(1))
    body = re.sub(r"/\*.*?\*/", "", body, flags=re.S)
    out = {}
    for key in re.findall(r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s*:", body, re.M):
        block = re.search(re.escape(key) + r"\s*:\s*\[(.*?)\]", body, re.S)
        if block:
            inds = re.findall(r'"([^"]+)"', block.group(1))
            if inds:
                out[key] = inds
    if not out:
        print("  WARNING: SERIES_CARVEOUTS parsed to nothing — counts unadjusted")
    return out


SERIES_CARVEOUTS = load_series_carveouts()


def load_withheld():
    """The WITHHELD series - api/worker/withheld.json, the committed copy of the list the worker applies
    (api/worker/src/withheld.ts; owner decision 2026-10-17: an incomplete table is hidden until complete).

    A withheld table answers 404 "withheld" and is in no listing, so a page that counted it would advertise
    tables nobody can download (AR-341 finding 4: insee_melodi.html said "139 series ... Free download" while 44
    of them were withheld). Same direction rule as the carve-outs: a missing or unreadable file subtracts
    NOTHING, loudly. Refresh the copy from the store first (tools/gen_withheld_floor.py --from-store) when the
    list has changed. Returns {source_id: [series_id, ...]}."""
    path = os.path.join(os.path.dirname(HERE), "api", "worker", "withheld.json")
    try:
        ids = json.load(open(path, encoding="utf-8"))["ids"]
    except (OSError, ValueError, KeyError, TypeError) as e:
        print(f"  WARNING: api/worker/withheld.json unreadable ({type(e).__name__}) - withheld series NOT "
              f"subtracted from counts")
        return {}
    out = {}
    for sid in sorted(ids):
        if re.fullmatch(r"[a-z0-9_]+:[A-Za-z0-9_.:-]+", sid):     # = withheld.ts WITHHELD_ID_RE (dst:DST:<T>)
            out.setdefault(sid.split(":", 1)[0], []).append(sid)
    return out


WITHHELD = load_withheld()


def subtract_withheld(con, series_roll, withheld=None):
    """Lose, per source, the withheld series the catalogue holds: one primary-key IN count per affected source
    (like the carve-out subtraction, never a predicate in the GROUP BY). When any is held, the source's coverage
    facets (first start, last end, geographies, last update) are re-measured over the rows a user can reach -
    a primary-key RANGE read of that source only (AR-341 re-review N4). Its "Measured observations" figure is NOT
    changed here: it comes from the gitignored sidecar catalog/catalog.json, which this generator cannot re-measure."""
    for src, sids in sorted((WITHHELD if withheld is None else withheld).items()):
        if src not in series_roll or not sids:
            continue
        q = ",".join("?" * len(sids))
        n = con.execute("SELECT COUNT(*) FROM series WHERE series_id IN (%s)" % q, sids).fetchone()[0]
        if n:
            series_roll[src]["n_series"] = max(0, series_roll[src]["n_series"] - n)
            r = con.execute(
                "SELECT MIN(start_date), MAX(end_date), COUNT(DISTINCT geography), MAX(last_updated) FROM series "
                "WHERE series_id >= ? AND series_id < ? AND series_id NOT IN (%s)" % q,
                [src + ":", src + ";", *sids]).fetchone()
            series_roll[src].update(min_start=r[0], max_end=r[1], n_geo=r[2], last_updated=r[3])
            if "n_forward" in series_roll[src]:        # the forward count, over the same reachable rows
                f = con.execute(
                    "SELECT SUM(CASE WHEN %s THEN 1 ELSE 0 END), MAX(CASE WHEN %s THEN end_date END) FROM series "
                    "WHERE series_id >= :lo AND series_id < :hi AND series_id NOT IN (%s)"
                    % (_FORWARD_PRED_SQL, _FORWARD_PRED_SQL, ",".join(f":w{i}" for i in range(len(sids)))),
                    dict(forward_cutoffs(TODAY), lo=src + ":", hi=src + ";",
                         **{f"w{i}": s for i, s in enumerate(sids)})).fetchone()
                series_roll[src].update(n_forward=f[0] or 0, max_forward=f[1])
            print("  withheld: %s n_series -%d (tables the worker withholds from users); coverage "
                  "re-measured without them: %s .. %s" % (src, n, r[0], r[1]))

# `<src>:<indicator>:` prefixes, matching denylist.ts::SERIES_CARVEOUT_LIKE exactly.
SERIES_CARVEOUT_PREFIXES = [
    "%s:%s:" % (src, ind) for src, inds in SERIES_CARVEOUTS.items() for ind in inds
]

# A page is a promise, and the promise is only true if the DATA PLANE agrees. The resolver says
# "I know how to serve this"; the denylist says "I must not". Both have to allow it.
RESOLVABLE = load_resolvable()


# ---------------------------------------------------------------------------- #
#  Build the per-dataset metadata model (the registry-grounded record)
# ---------------------------------------------------------------------------- #
# ------------------------------------------------------------------ #
# Human-facing topic labels. The per-series `category` column carries raw
# ingest tags (gilt_yield, treasury_cmt, fx, ...). Everywhere a human sees
# them — catalog cards, the topic filter, dataset-page badges, keywords —
# they are consolidated into these professional groups. Covers ALL 33
# distinct values in the registry (2026-07-15); an unmapped value falls
# back to Title Case and prints a warning at generation, never silently.
TOPIC_LABELS = {
    "Environmental": "Environment & Climate",
    "climate": "Environment & Climate",
    "Governance": "Governance & Institutions",
    "Social": "Society & Well-Being",
    "agriculture": "Agriculture & Food",
    "commodities": "Commodities",
    "crypto": "Digital Assets",
    "demography": "Population & Demographics",
    "deposit_rate": "Interest Rates",
    "lending_rate": "Interest Rates",
    "policy_rate": "Interest Rates",
    "reference_rate": "Interest Rates",
    "rates": "Interest Rates",
    "energy": "Energy",
    "equities": "Equities & Markets",
    "fundamentals": "Company Fundamentals",
    "exchange_rate": "Exchange Rates",
    "fx": "Exchange Rates",
    "fiscal": "Government Finance",
    "gilt_yield": "Government Bonds & Yields",
    "gilt_yield_real": "Government Bonds & Yields",
    "treasury_bill": "Government Bonds & Yields",
    "treasury_cmt": "Government Bonds & Yields",
    "treasury_tips": "Government Bonds & Yields",
    "housing": "Housing & Real Estate",
    "labour": "Labour Markets",
    "macro": "Macroeconomics",
    "monetary_aggregate": "Money & Banking",
    "national-accounts": "National Accounts",
    "output": "National Accounts",
    "prices": "Prices & Inflation",
    "reference": "Reference Data",
    # ABS 'RT' retail turnover is the ONLY series tagged 'trade' — it is the
    # ABS Retail Trade survey, not international trade. Labeling it "Trade"
    # made the Trade topic show one Australian retail series (owner-reported).
    "trade": "Retail Trade",
}
# Labels the fallback above made out of unmapped tags, which stood beside the real group in the topic filter
# ("Agriculture" and "Agriculture & Food"). None = not a topic at all.
TOPIC_MERGE = {
    "Agriculture": "Agriculture & Food",
    "Climate": "Environment & Climate",
    "Economy": "Macroeconomics",
    "Housing": "Housing & Real Estate",
    "Italy": None,
    "Sdg": "Development Indicators",
    "Wellbeing": "Society & Well-Being",
}
_TOPIC_WARNED = set()

# Source-level topics: most sources carry NO per-series category tags, so a
# tags-only topic filter hid them (e.g. every international-trade source —
# owner-reported as "I only have Australian trade numbers"). These labels are
# ADDED to a source's series-derived topics; any source still untagged falls
# back to its pillar's default topic, so EVERY source appears under at least
# one topic. Keyed by exact id or prefix ("unctad_" covers every facet).
_SOURCE_TOPICS = {
    # international trade & development
    "comtrade": ["International Trade"],
    "cepii_baci": ["International Trade"],
    "cepii_gravity": ["International Trade"],
    "harvard_atlas": ["International Trade"],
    "unctad_": ["International Trade"],
    "imf_bop*": ["International Trade"],
    "bea": ["International Trade", "National Accounts"],
    "idb": ["Development Indicators"],
    "adb": ["Development Indicators"],
    "worldbank_wdi": ["Development Indicators"],
    "gapminder": ["Development Indicators"],
    "fao_": ["Agriculture & Food"],
    "faostat": ["Agriculture & Food"],
    # markets, money & finance
    "cftc": ["Equities & Markets"],
    "hf_equities": ["Equities & Markets"],
    "damodaran": ["Company Fundamentals", "Equities & Markets"],
    "sec_edgar": ["Company Fundamentals", "Equities & Markets"],
    "edgar_13f": ["Company Fundamentals", "Equities & Markets"],
    "edgar_insider": ["Company Fundamentals", "Equities & Markets"],
    "edgar_pointers": ["Company Fundamentals"],
    "defillama": ["Digital Assets"],
    "frankfurter": ["Exchange Rates"],
    "fdic": ["Money & Banking"],
    "ofr": ["Money & Banking"],
    "global_findex": ["Money & Banking", "Development Indicators"],
    "treasury": ["Government Finance", "Government Bonds & Yields"],
    "imf_gfs*": ["Government Finance"],
    "imf_commodity": ["Commodities"],
    "imf_cpi": ["Prices & Inflation"],
    "fhfa": ["Housing & Real Estate"],
    # institutions & society
    "vdem": ["Governance & Institutions"],
    # Ids removed from the library on the owner's order get no classification entry: any entry
    # here is a route back onto a page, so such ids are removed rather than left
    # mapped-but-unused.
    "wgi": ["Governance & Institutions"],
    "transparency_ti": ["Governance & Institutions"],
    "fsi_fundforpeace": ["Governance & Institutions"],
    "ucdp": ["Conflict & Security"],
    "gpi": ["Conflict & Security", "Society & Well-Being"],
    "gti": ["Conflict & Security"],
    "wid": ["Inequality & Poverty"],
    "swiid": ["Inequality & Poverty"],
    "pip": ["Inequality & Poverty", "Development Indicators"],
    "whr": ["Society & Well-Being"],
    "ppi": ["Society & Well-Being"],
    "etr": ["Society & Well-Being"],
    "oxcgrt": ["Health", "Society & Well-Being"],
    "who_": ["Health"],
    "unhcr": ["Migration & Refugees"],
    "usda": ["Agriculture & Food"],
    "wikidata": ["Reference Data"],
    "undp_hdr": ["Development Indicators", "Society & Well-Being"],
    "unesco_clte": ["Culture & Media"],
    "unesco_cltt": ["Culture & Media", "International Trade"],
    "unesco_film": ["Culture & Media"],
    "unesco_dem": ["Population & Demographics"],
    "unesco_inno": ["Science & Innovation"],
    "un_wpp": ["Population & Demographics"],
    "ilo": ["Labour Markets"],
    "ilostat": ["Labour Markets"],
    "gleif": ["Reference Data"],
    "barro_lee": ["Education"],
    "kof_globalization": ["International Trade", "Society & Well-Being"],
    # energy & environment
    "eia": ["Energy"],
    "ember": ["Energy"],
    "ei_statreview": ["Energy"],
    "gppd": ["Energy"],
    "gcb": ["Environment & Climate"],
    "nasa_giss": ["Environment & Climate"],
    "noaa": ["Environment & Climate"],
    "edgar_jrc": ["Environment & Climate"],
    "yale_epi": ["Environment & Climate"],
    # long-run research datasets
    "maddison": ["Long-Run & Historical", "Macroeconomics"],
    "pwt": ["Long-Run & Historical", "Macroeconomics"],
    "penn_world_table": ["Long-Run & Historical", "Macroeconomics"],
    "ggdc": ["Long-Run & Historical"],
    "epu": ["Macroeconomics"],
}

# Untagged sources take their pillar's headline topic (classify_pillar only
# needs id+name, so build_record can call it with a stub record).
_PILLAR_DEFAULT_TOPIC = {
    "macro": "Macroeconomics",
    "money": "Money & Banking",
    "trade": "International Trade",
    "energy": "Energy",
    "society": "Society & Well-Being",
    "research": "Long-Run & Historical",
}


def source_topics(sid):
    out = []
    for key, labels in _SOURCE_TOPICS.items():
        prefix = key.endswith("_") or key.endswith("*")
        if sid == key or (prefix and sid.startswith(key.rstrip("*"))):
            out.extend(labels)
    return out


def topic_labels(cats):
    out = []
    for c in cats or []:
        label = TOPIC_LABELS.get(c)
        if label is None:
            label = c.replace("_", " ").replace("-", " ").title()
            if c not in _TOPIC_WARNED:
                _TOPIC_WARNED.add(c)
                print(f"  WARNING: unmapped topic tag {c!r} -> fallback {label!r} (add to TOPIC_LABELS)")
        label = TOPIC_MERGE.get(label, label)
        if label and label not in out:
            out.append(label)
    return sorted(out)


_TRAILING_PAREN_PAIR = re.compile(r"\(([^()]*)\)\s*\(([^()]*)\)\s*$")


def _collapse_repeated_name_suffix(name):
    """Display-level only: drop a trailing parenthetical that repeats the end of the one before it.
    13 IMF rows read "... (SDG; direct from api.imf.org) (direct from api.imf.org)", because
    tools/catalog_imf_direct.py appends the suffix to a --name that already carries it. The catalogue
    row is NOT changed here (that root fix is a separate, reviewed catalogue write); every page field
    reads the name through build_record, so one call here fixes H1, title, lead, meta, JSON-LD and card."""
    if not name:
        return name
    m = _TRAILING_PAREN_PAIR.search(name)
    if m:
        first, second = m.group(1).strip(), m.group(2).strip()
        if second and (first == second or first.endswith("; " + second)):
            return name[:m.start()] + "(" + m.group(1) + ")"
    return name


def _public_name(name):
    """Display-level only: the name without how WE fetch the source ("direct from api.imf.org", "(IMF, direct)"),
    and without a producer written twice in a row. A dataset code in the same parenthesis stays."""
    if not name:
        return name
    out = re.sub(r"\s*\((?:IMF, direct|direct from [\w.]+)\)", "", name)
    out = re.sub(r";\s*direct from [\w.]+(?=\))", "", out)
    out = re.sub(r"^(.+?) — \1 — ", r"\1 — ", out)
    return out.strip() or name


def build_record(sid, src, lic, roll, side, s5=None):
    """Assemble everything we know about one dataset from the registry + sidecar.
    Returns a plain dict; downstream renderers never touch the DB again.
    `s5` carries the source-level Task#5 metadata (description_key / citation_* /
    processing) baked into the series rows."""
    s5 = s5 or {}
    if src.get("name"):
        src = dict(src, name=_public_name(_collapse_repeated_name_suffix(src["name"])))
    # What the publisher asks for wins over the stored text (catalog/publisher_citations.json).
    own = PUBLISHER_CITATIONS.get(sid) or {}
    src = dict(src, **{k: own[k] for k in ("name", "attribution", "terms_url") if own.get(k)})
    if src.get("attribution"):
        src["attribution"] = public_citation(src["attribution"])
    license_id = src.get("license_id")
    lrow = lic.get(license_id, {})
    # TWO independent gates, and the page needs both. `license.reservable` says the LICENCE
    # permits re-serving; the worker's denylist.ts says the WORKER will refuse it regardless.
    # unsdg passed the first and failed the second, so its page advertised seven "Free download"
    # buttons while GET /v1/catalog?source=unsdg answered 451. A page is a promise, and the
    # promise is only true if the data plane agrees.
    #
    # This line, not RESOLVABLE: `rec["reservable"]` is what gates the access label (:622), the
    # distribution block (:1655), the croissant distribution (:1719) and the gated-page notice
    # (:2160). My first attempt subtracted the denylist from RESOLVABLE, which has one unrelated
    # consumer, and the rebuilt page was unchanged.
    reservable = bool(lrow.get("reservable", 0)) and sid not in DENYLISTED

    # Description: the page lead is the PUBLIC subtitle (SOURCE_SUBTITLES, else the one derived from
    # the source's own series titles), and nothing else.
    #
    # WAS WRONG until 2026-11-18: `(side or {}).get("description") or src.get("attribution")`. The
    # sidecar `description` (gitignored catalog/catalog.json) is CRAWLER DOCUMENTATION - for 91 of its
    # 102 sources an ingester module docstring - so istat's lead and "Full description" published
    # repo paths, checkpoint file names and source line numbers. `attribution` is no better as a lead:
    # it is a credit line (shared verbatim by up to 11 pages) and the page already prints it under
    # "Required attribution". So neither is read here. There is no long description any more: the
    # repo holds no public long-form prose per source, and writing some would be inventing claims
    # about a publisher's dataset. public_text_guard fails the build if internal text returns.
    # When no usable subtitle exists (_derive_subtitles publishes none for a stem list that is only
    # years or placeholders), the lead is the source's registry NAME - a public field, not new copy.
    desc_short = " ".join(((SOURCE_SUBTITLES.get(sid) or (roll or {}).get("auto_subtitle")
                            or src.get("name") or "")).split()) or None
    desc_full = None

    cov_start = sane_date(roll.get("min_start")) if roll else None
    cov_end = sane_date(roll.get("max_end")) if roll else None
    # sidecar last_obs is a real "newest observation" signal when present.
    last_obs = sane_date((side or {}).get("last_obs"))
    if last_obs and (not cov_end or last_obs > cov_end):
        cov_end = last_obs
    # Forward-dated qualifier: from the catalogue's per-series count (load_registry). The sidecar
    # last_obs above can also move cov_end forward, so it is judged by the same rule (annual period,
    # since the sidecar carries no frequency) and cannot put a forward bound on a page unqualified.
    max_fwd = sane_date((roll or {}).get("max_forward")) if (roll or {}).get("n_forward") else None
    if last_obs and last_obs > forward_cutoffs(TODAY)["fwd_a"] and (not max_fwd or last_obs > max_fwd):
        max_fwd = last_obs
    forward_year = int(max_fwd[:4]) if max_fwd else None

    rec = {
        "id": sid,
        "name": src.get("name") or sid,
        "homepage": src.get("homepage"),
        "attribution": src.get("attribution"),
        "terms_url": src.get("terms_url"),
        "license_id": license_id,
        "license_label": license_label(license_id),
        "license_url": license_url(license_id, lrow.get("url")),
        "reservable": reservable,
        "commercial_ok": bool(lrow.get("commercial_ok", 0)),
        "attribution_required": bool(lrow.get("attribution_required", 0)),
        "no_modify": bool(lrow.get("no_modify", 0)),
        "desc_full": desc_full,
        "desc_short": desc_short,
        "n_series": (roll or {}).get("n_series", 0),
        # served_facts.json measured 0: the page says "not yet served", never the local count
        "not_yet_served": bool((roll or {}).get("not_yet_served")),
        "cov_start": cov_start,
        "cov_end": cov_end,
        "forward_year": forward_year,
        "frequencies": (roll or {}).get("frequencies", []),
        "categories": (sorted(set(topic_labels((roll or {}).get("categories", []))
                                  + source_topics(sid)))
                       or [_PILLAR_DEFAULT_TOPIC[classify_pillar(
                           {"id": sid, "name": src.get("name") or sid})]]),
        "subtitle": SOURCE_SUBTITLES.get(sid) or (roll or {}).get("auto_subtitle") or "",
        # Complete, verbatim indicator list for schema.org/variableMeasured; [] when
        # the source's variable set is too large to enumerate honestly.
        "measures": (roll or {}).get("measures") or [],
        "n_geo": (roll or {}).get("n_geo", 0),
        "last_updated": sane_date((roll or {}).get("last_updated")),
        # operational (sidecar) extras. Only the two that render as plain public facts are kept:
        # `cadence` feeds refresh_rows (a word such as "monthly", gated by the real wiring) and
        # `measured_obs` is a number. `strategy` (an updater enum such as "overwrite_if_changed"),
        # `storage_layout` (internal store paths) and `scripts` (repo file names) are internal and
        # are no longer carried into the record at all (2026-11-18).
        "cadence": (side or {}).get("cadence"),
        "measured_obs": (side or {}).get("measured_obs"),
        # The 200 URL, not the 308 one (see site_url): this single field feeds the
        # canonical, og:url, schema.org Dataset.url, the Croissant url, the visible
        # "Canonical landing" row and the sitemap <loc>.
        "page_url": site_url(f"{sid}.html"),
        # Task#5 series-tier metadata (producer-first citation + honest caveats).
        "description_key": s5.get("description_key") or [],
        "description_processing": s5.get("description_processing"),
        "citation_short": s5.get("citation_short"),
        "citation_long": own.get("citation") or s5.get("citation_long"),
        "citation_note": own.get("note"),
    }
    # A source with nothing to download here gets no composed citation: there is no file of ours to cite.
    if not own.get("citation") and reservable and not rec["not_yet_served"]:
        rec["citation_long"] = source_citation(rec, rec["citation_long"] or rec["citation_short"])
        if sid.startswith("fao_") and not rec["citation_note"]:
            rec["citation_note"] = FAO_NOTE + (
                f' FAO has closed this dataset. New values come from its dataset "{FAO_MOVED[sid]}"; a series that FAO no '
                'longer publishes stops at its last value.' if sid in FAO_MOVED else "")
    return rec


# ---------------------------------------------------------------------------- #
#  schema.org/Dataset JSON-LD  (the Google-Dataset-Search payload)
# ---------------------------------------------------------------------------- #
# Google Dataset Search is a separate vertical: these pages compete against other
# DATASETS, not against the whole finance web, which makes this block the highest-
# value structured data on the site. Google validates it, and one bad field can
# disqualify the page -- so every value below is a verbatim registry string or a
# number counted from the registry, and anything the catalogue does not have is
# OMITTED rather than guessed.
#
# The DataCatalog the homepage and catalog page already publish under this @id.
# Emitting it here as includedInDataCatalog is what links 203 orphan Dataset nodes
# into one catalogue for Dataset Search; it costs no new data (see render_index).
CATALOG_REF = {
    "@type": "DataCatalog",
    "@id": f"{SITE_BASE}/#catalog",
    "name": SITE_NAME,
    "url": site_url("catalog.html"),
}


def jsonld_license(rec):
    """A licence value that is a resolvable URL or a HUMAN label -- never a raw
    internal token, and never omitted-by-accident.

    WAS WRONG: `LICENSE_LABEL.get(license_id, license_id)` fell back to the id
    itself, so bundesbank.html published `"license": "custom-terms-bundesbank"` and
    damodaran.html `"license": "custom-terms-damodaran"` (those two ids are absent
    from LICENSE_LABEL, which carries "custom-terms" and "bundesbank-granted").
    WHY IT MATTERED: licence is the single field on this site that must never be
    approximated. A machine token asserts a licence no one can read, and guessing
    that "custom-terms-bundesbank" means the same as the "bundesbank-granted" label
    would be inferring terms -- exactly what the verbatim licence audit forbids.
    So: omit, and let main() print a warning naming the ids that need a label."""
    if rec["license_url"]:
        return rec["license_url"]
    lid = rec.get("license_id")
    if not lid or lid == "NEEDS-REVIEW":
        return None
    return LICENSE_LABEL.get(lid)          # no id fallback -- None means "omit"


def jsonld_creator(rec):
    """The PRODUCING ORGANISATION.

    WAS WRONG: `creator = {"name": rec["name"]}` on all 203 pages, but `rec["name"]`
    is the whole producer-plus-dataset string, so fao_ge published a creator
    organisation literally named "Food and Agriculture Organization of the United
    Nations (FAO) — FAOSTAT, Emissions — Agriculture: ... (domain GE)".
    WHY IT MATTERED: Dataset Search reads `creator` as the producer and groups /
    attributes datasets by it; a per-dataset "organisation" name groups nothing.
    split_name() already isolates the producer segment for the <title> work, and
    its long form is the spelled-out body ("Deutsche Bundesbank", "Bureau of Labor
    Statistics"). alternateName carries the registry's OWN acronym only when the
    catalogue itself asserts it (acronym_of never invents one)."""
    producer, _dataset, long_form = split_name(rec["name"])
    name = long_form or producer or rec["name"]
    out = {"@type": "Organization", "name": name}
    if producer and producer != name and _short_token(producer):
        out["alternateName"] = producer
    if rec["homepage"]:
        out["url"] = rec["homepage"]
    return out


def jsonld_description(rec, page_desc=None):
    """Dataset.description -- one of the two fields Google Dataset Search REQUIRES,
    and the text it SHOWS in a result.

    WAS WRONG: `desc_short`, i.e. the first 300 characters of `desc_full`, which is
    the operational sidecar note when there is one and the licence `attribution`
    line otherwise. Both are wrong for a public description, in different ways:

      * `attribution` (124 of 203 sources) is a credit line, and 57 pages carried
        one byte-identical to another page's -- 11 x "Source: United Nations Trade
        and Development Data Hub (UNCTADstat)".
      * the sidecar note is CRAWLER DOCUMENTATION. Measured 2026-08-01: 115 of 115
        sidecar descriptions contain internal build detail -- bls read "FULL-COVERAGE
        ingest of the U.S. BLS flat files ... GROUPED storage (mirrors
        jobs/ingest_eurostat.py) ... flushed to the Parquet writer in row-group
        batches". Publishing internal file paths and RAM notes as the dataset
        description is worse than the duplicate credit line, not better.

    So the description is the page's OWN meta description: assembled per page from
    counted registry facts (what the series measure, the producer, the series total,
    the measured coverage years, the licence), unique across the catalogue, and
    already the text this page shows search engines. Since 2026-11-18 the fallback
    is build_meta_desc too (it was desc_short / attribution, which kept the sidecar
    note one missing argument away from Dataset Search)."""
    # Fallback (standalone callers only): the same public meta-description builder, never the
    # sidecar note or the credit line.
    return page_desc or build_meta_desc(rec)


# A source whose measured served count is 0 (served_facts.json): licensed for redistribution, nothing to
# download yet. Its page and both JSON-LD blocks say so and offer no download (review of PR #292, C1).
NOT_YET_SERVED_USAGE = ("Not yet served. The licence permits redistribution, but the API serves no series "
                        "for this source yet, so no download is offered.")
NOT_YET_SERVED_SENTENCE = "Catalogued by the Elkassabgi Data Library; the data is not yet served here."


def dataset_jsonld(rec, page_desc=None):
    """Build a VALID schema.org/Dataset object. Required-by-Google fields:
    name, description; strongly recommended: license, creator/publisher,
    distribution, identifier, sameAs, temporalCoverage, isAccessibleForFree."""
    obj = {
        "@context": "https://schema.org/",
        "@type": "Dataset",
        "name": rec["name"],
        # description is required; guarantee a non-empty string.
        "description": jsonld_description(rec, page_desc),
        "url": rec["page_url"],
        "identifier": rec["id"],
        "isAccessibleForFree": True,
        "publisher": PUBLISHER,
        # Ties this Dataset to the DataCatalog node the hub pages already publish.
        "includedInDataCatalog": dict(CATALOG_REF),
    }

    obj["creator"] = jsonld_creator(rec)

    # license: a resolvable URL, or a human label; omitted when the registry holds
    # only an unverified status or a raw id (see jsonld_license).
    _lic = jsonld_license(rec)
    if _lic:
        obj["license"] = _lic

    # keywords from registry categories + provider id.
    kw = list(rec["categories"]) + [rec["id"]]
    if kw:
        obj["keywords"] = kw

    # variableMeasured: the source's COMPLETE indicator list, verbatim from its own
    # series titles, or nothing at all (see _measure_stems / MEASURES_MAX).
    # served 0 (not_yet_served): no variableMeasured / temporalCoverage / repeatFrequency, because
    # the page hides those rows and the metadata must not claim more than the page (re-review of #292).
    _nys = bool(rec.get("not_yet_served"))
    if rec.get("measures") and not _nys:
        obj["variableMeasured"] = list(rec["measures"])

    # spatialCoverage: DELIBERATELY NOT EMITTED. Measured 2026-08-01: `series.geography`
    # is non-empty on only 30 sources, and where it IS populated it is not a resolvable
    # place. The same token means different things in different sources -- statcan's
    # only geography is "CA" (Canada) while fhfa's "CA" is one of 61 US STATE codes --
    # and un_wpp's geography column carries "ADB region: East Asia"-style aggregates.
    # No rule over that column can tell a country from a state from a regional
    # aggregate, so any spatialCoverage would be a coin flip on an academic catalogue.
    # It stays omitted until the registry carries a coded place column.

    # temporalCoverage as an ISO-8601 interval, only when both ends are sane.
    if _nys:
        pass
    elif rec["cov_start"] and rec["cov_end"]:
        obj["temporalCoverage"] = f"{rec['cov_start']}/{rec['cov_end']}"
    elif rec["cov_start"]:
        obj["temporalCoverage"] = f"{rec['cov_start']}/.."

    if rec["last_updated"]:
        obj["dateModified"] = rec["last_updated"]

    if rec["frequencies"] and not _nys:
        isos = [FREQ_ISO[f] for f in rec["frequencies"] if f in FREQ_ISO]
        if isos:
            obj["repeatFrequency"] = isos if len(isos) > 1 else isos[0]

    if rec["attribution_required"] and rec["attribution"]:
        obj["creditText"] = rec["attribution"]

    # producer-first citation (Task#5); schema.org Dataset.citation is free text.
    if rec.get("citation_long") or rec.get("citation_short"):
        obj["citation"] = rec.get("citation_long") or rec.get("citation_short")

    # No sameAs. Until 2026-12-23 every page gave search engines a Hugging Face dataset and a Zenodo
    # community as the same dataset; both addresses answered 404 (checked 2026-12-23), so neither exists.
    # Add one only for a copy that is online.

    # distribution: ONLY for reservable sources do we advertise a download.
    # Non-reservable -> metadata-only catalog entry; we never imply re-serve.
    if rec.get("not_yet_served"):
        obj["isAccessibleForFree"] = False
        obj["usageInfo"] = NOT_YET_SERVED_USAGE
    elif rec["reservable"]:
        dist = {
            "@type": "DataDownload",
            "name": f"{rec['id']} — CSV",
            "encodingFormat": "text/csv",
            "contentUrl": f"{SITE_BASE}/download.html?source={rec['id']}",
        }
        # contentSize is NOT emitted: the registry counts series, not served bytes.
        if rec["license_url"]:
            dist["license"] = rec["license_url"]
        obj["distribution"] = [dist]
    else:
        # Explicit, honest signal: catalogued metadata only, not redistributed.
        obj["isAccessibleForFree"] = False
        obj["usageInfo"] = (
            "Metadata-only catalog entry. This source's license does not permit "
            "redistribution, so the data itself is not served here; use the "
            "provider link to obtain the data under its terms."
        )

    return obj


# ---------------------------------------------------------------------------- #
#  Croissant JSON-LD  (ML-ready, schema.org + mlcommons context)
# ---------------------------------------------------------------------------- #
def croissant_jsonld(rec, page_desc=None):
    """A minimal-but-valid Croissant record. Croissant is schema.org/Dataset
    plus the mlcommons:croissant context and (for reservable data) a parquet
    FileObject distribution. We keep it conservative: no fabricated RecordSet
    field types we can't verify -- just the dataset envelope + distribution.

    Shares jsonld_creator / jsonld_license / jsonld_description with the Dataset
    block above: the wrong-creator and raw-licence-token defects were identical in
    both blocks, and two copies of the same rule drift apart."""
    obj = {
        "@context": {
            "@language": "en",
            "@vocab": "https://schema.org/",
            "cr": "http://mlcommons.org/croissant/",
            "data": {"@id": "cr:data", "@type": "@json"},
            "dataType": {"@id": "cr:dataType", "@type": "@vocab"},
            "sc": "https://schema.org/",
            "conformsTo": "dct:conformsTo",
            "dct": "http://purl.org/dc/terms/",
        },
        "@type": "sc:Dataset",
        "conformsTo": "http://mlcommons.org/croissant/1.0",
        "name": re.sub(r"[^A-Za-z0-9_\-]+", "_", rec["id"]),
        "description": jsonld_description(rec, page_desc),
        "url": rec["page_url"],
        "creator": dict(jsonld_creator(rec), **{"@type": "sc:Organization"}),
        "publisher": {"@type": "sc:Organization", "name": SITE_NAME, "url": SITE_BASE},
    }
    _lic = jsonld_license(rec)
    if _lic:
        obj["license"] = _lic
    if rec["categories"]:
        obj["keywords"] = list(rec["categories"])
    if rec["cov_start"] and rec["cov_end"] and not rec.get("not_yet_served"):
        obj["temporalCoverage"] = f"{rec['cov_start']}/{rec['cov_end']}"
    if rec.get("citation_long") or rec.get("citation_short"):
        obj["citation"] = rec.get("citation_long") or rec.get("citation_short")

    if rec.get("not_yet_served"):
        obj["isAccessibleForFree"] = False
        obj["usageInfo"] = NOT_YET_SERVED_USAGE
    elif rec["reservable"]:
        obj["distribution"] = [
            {
                "@type": "cr:FileObject",
                "@id": f"{rec['id']}-csv",
                "name": f"{rec['id']}-csv",
                "description": "Per-series CSV, downloadable with a free API key.",
                "contentUrl": f"{SITE_BASE}/download.html?source={rec['id']}",
                "encodingFormat": "text/csv",
            }
        ]
    else:
        # No distribution emitted for non-reservable; flag metadata-only.
        obj["isAccessibleForFree"] = False
        obj["usageInfo"] = (
            "Metadata-only Croissant record; underlying data is not redistributed "
            "under this source's license."
        )
    return obj


# ---------------------------------------------------------------------------- #
#  HTML rendering
# ---------------------------------------------------------------------------- #
PAGE_CSS = """
:root{--navy:#1a2332;--navy-light:#243044;--blue:#2563eb;--blue-light:#3b82f6;
--blue-pale:#eff6ff;--gold:#d4a843;--gold-light:#f0d78c;--gold-deep:#8a6d27;
--g50:#f9fafb;--g100:#f3f4f6;--g200:#e5e7eb;--g300:#d1d5db;--g400:#9ca3af;
--g500:#6b7280;--g600:#4b5563;--g700:#374151;--g800:#1f2937;--g900:#111827;
--green:#047857;--red:#b91c1c;--amber:#92600a;--max-width:1200px;
--serif:"Georgia","Times New Roman",serif;
--sans:"Inter",-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;
--mono:"JetBrains Mono","Fira Code","Consolas",monospace}
*,*::before,*::after{box-sizing:border-box;margin:0;padding:0}
body{font-family:var(--sans);color:var(--g800);background:#fff;line-height:1.7;
-webkit-font-smoothing:antialiased}
/* Base typography copied from hfdatalibrary.com css/style.css:49-79 so EVERY page
   (not just the homepage) carries the canon's heading leading, link colour, code
   chip, <pre> panel, table spec and button set. */
h1,h2,h3,h4,h5,h6{font-family:var(--serif);color:var(--navy);line-height:1.3;font-weight:700}
h3{font-size:1.375rem;margin-bottom:.75rem}
h4{font-size:1.125rem;margin-bottom:.5rem}
p{margin-bottom:1rem}
a{color:var(--blue);text-decoration:none;transition:color .15s}
a:hover{color:var(--blue-light)}
code{font-family:var(--mono);font-size:.875em;background:var(--g100);padding:.15em .4em;
border-radius:4px}
pre{background:var(--navy);color:#e2e8f0;padding:1.25rem 1.5rem;border-radius:8px;
overflow-x:auto;font-family:var(--mono);font-size:.875rem;line-height:1.6;margin:0 0 1.5rem}
pre code{background:none;padding:0;color:inherit}
.table-wrap{overflow-x:auto;margin-bottom:1.5rem}
table{width:100%;border-collapse:collapse;font-size:.9rem}
thead th{text-align:left;padding:.75rem 1rem;border-bottom:2px solid var(--g300);
font-weight:600;color:var(--g700);white-space:nowrap}
tbody td{padding:.625rem 1rem;border-bottom:1px solid var(--g200)}
tbody tr:hover{background:var(--g50)}
td.mono{font-family:var(--mono);font-size:.85rem}
.citation-block{background:var(--g50);border:1px solid var(--g200);border-radius:8px;
padding:1.25rem 1.5rem;position:relative;font-size:.9rem;margin-bottom:1rem}
.citation-block p{margin:0;white-space:pre-wrap}
.citation-block pre{margin:0}
.citation-block .copy-btn{position:absolute;top:.75rem;right:.75rem;background:var(--blue);
color:#fff;border:none;padding:.35rem .75rem;border-radius:4px;font-size:.8rem;cursor:pointer}
.citation-block .copy-btn:hover{background:var(--blue-light)}
.btn{display:inline-flex;align-items:center;gap:.5rem;padding:.75rem 1.75rem;border-radius:8px;
font-weight:600;font-size:.95rem;cursor:pointer;border:none;transition:all .2s;text-decoration:none}
.btn-primary{background:var(--blue);color:#fff}
.btn-primary:hover{background:var(--blue-light);color:#fff;transform:translateY(-1px);
box-shadow:0 4px 6px rgba(0,0,0,.07),0 2px 4px rgba(0,0,0,.06)}
.btn-outline{background:transparent;color:#fff;border:2px solid rgba(255,255,255,.3)}
.btn-outline:hover{border-color:#fff;color:#fff}
.btn-gold{background:var(--gold);color:var(--navy)}
.btn-gold:hover{background:var(--gold-light);color:var(--navy)}
.btn-group{display:flex;gap:1rem;justify-content:center;flex-wrap:wrap}
.nav{background:var(--navy);color:#fff;position:sticky;top:0;z-index:100;
box-shadow:0 2px 8px rgba(0,0,0,.15)}
.nav-in{max-width:1200px;margin:0 auto;padding:0 1.5rem;height:64px;display:flex;
align-items:center;justify-content:space-between}
.brand{font-family:var(--serif);font-weight:700;font-size:1.2rem}.brand,.nav .brand{white-space:nowrap;flex-shrink:0}
.brand .d{color:var(--gold)}.brand a{color:#fff;text-decoration:none}
/* nav links mirror hfdatalibrary.com exactly: padded pills, hover + active
   highlight (rgba white .1 background), same rhythm and bar height (64px). */
.nav-links{display:flex;gap:.1rem;list-style:none;align-items:center;white-space:nowrap}
.nav-links a{color:rgba(255,255,255,.8);text-decoration:none;padding:.5rem .75rem;
border-radius:6px;font-size:.875rem;font-weight:500;transition:all .15s;white-space:nowrap}
.nav-links a:hover,.nav-links a.active{color:#fff;background:rgba(255,255,255,.1)}
@media (max-width:1240px){.nav-links a{padding:.5rem .45rem;font-size:.82rem}}
@media (max-width:1160px){.nav-links a{padding:.5rem .3rem;font-size:.8rem}}
.nav-toggle{display:none;background:none;border:none;color:#fff;font-size:1.5rem;cursor:pointer}
/* hf css/style.css:382-400 -- collapse the link row before it crowds the bar. */
@media (max-width:1120px){
.nav-links{display:none}
.nav-links.open{display:flex;flex-direction:column;position:absolute;top:64px;left:0;right:0;
background:var(--navy);padding:1rem;box-shadow:0 10px 15px rgba(0,0,0,.1),0 4px 6px rgba(0,0,0,.05)}
.nav-toggle{display:block}
}
.container{max-width:var(--max-width);margin:0 auto;padding:0 1.5rem}
.container-narrow{max-width:920px;margin:0 auto;padding:0 1.5rem}
.section{padding:5rem 0}
.section-alt{background:var(--g50)}
.wrap{max-width:920px;margin:0 auto;padding:2rem 1.5rem}
.crumb{font-size:.82rem;color:var(--g500);margin-bottom:1rem}
.crumb a{color:var(--blue);text-decoration:none}
h1{font-size:2.5rem}
.pid{font-family:var(--mono);color:var(--gold-deep);font-size:.85rem;margin-bottom:.3rem}
.badges{margin:.9rem 0 1.2rem;display:flex;gap:.5rem;flex-wrap:wrap}
.badge{display:inline-block;font-size:.75rem;font-weight:700;letter-spacing:.05em;
padding:.2em .6em;border-radius:4px}
.badge.open{background:#ecfdf5;color:var(--green)}
.badge.meta{background:#fffbeb;color:var(--amber)}
.badge.lic{background:var(--blue-pale);color:var(--blue)}
.badge.cat{background:var(--g100);color:var(--g600)}
.lead{font-size:1.02rem;color:var(--g700);margin:.5rem 0 1.5rem;white-space:pre-wrap}
.callout{font-size:.9rem;border-radius:8px;padding:.8rem 1rem;margin:1rem 0}
.callout.meta{background:#fffbeb;border:1px solid #fde68a;color:#7c5e10}
.callout.open{background:#ecfdf5;border:1px solid #a7f3d0;color:#065f46}
ul.notes{margin:.4rem 0 1rem;padding-left:1.1rem;color:var(--g700)}
ul.notes li{margin:.35rem 0;font-size:.92rem;line-height:1.5}
ul.notes li:first-child{font-weight:600;color:var(--navy)}
p.proc{font-size:.85rem;color:var(--g600);margin:.4rem 0 1rem}
h2{font-size:1.875rem;margin:1.8rem 0 1rem}
.kv{display:grid;grid-template-columns:190px 1fr;gap:.45rem 1rem;font-size:.92rem}
.kv dt{color:var(--g500);font-weight:600}
.kv dd{color:var(--g800);word-break:break-word}
.kv dd a{color:var(--blue)}
.mono{font-family:var(--mono);font-size:.85rem}
details{margin-top:1rem;border:1px solid var(--g200);border-radius:8px;background:var(--g50)}
summary{cursor:pointer;padding:.7rem 1rem;font-weight:600;color:var(--g700);font-size:.9rem}
details pre{margin:0;font-size:.78rem;line-height:1.5;border-radius:0 0 8px 8px}
.dhero{background:var(--navy);padding:3rem 0;margin:0 0 1.6rem}
.dhero>*{max-width:920px;margin-left:auto;margin-right:auto;padding:0 1.5rem}
.dhero .crumb{color:rgba(255,255,255,.55);margin-bottom:.7rem}
.dhero .crumb a{color:var(--gold);text-decoration:none}
.dhero .pid{color:var(--gold);margin-bottom:.35rem}
.dhero h1{color:#fff;font-size:2.5rem;margin-bottom:.5rem}
.dhero .badges{margin:.9rem 0 0}
.dhero .lead{color:rgba(255,255,255,.7);margin:.8rem 0 0;font-size:1.1rem}
.metrics{display:grid;grid-template-columns:repeat(auto-fit,minmax(155px,1fr));gap:.7rem;margin:.5rem 0 1rem}
.metric{background:var(--g50);border:1px solid var(--g200);border-radius:10px;padding:.75rem .9rem}
.metric .mlabel{font-size:.7rem;text-transform:uppercase;letter-spacing:.05em;color:var(--g500)}
.metric .mval{font-family:var(--mono);font-weight:700;font-size:1.15rem;color:var(--navy);
margin-top:.25rem;word-break:break-word}
/* hf css/style.css:402-416 -- the one shared mobile block, now on every page. */
@media (max-width:768px){
h1,.hero h1,.dhero h1{font-size:2rem}
.stats-bar{grid-template-columns:repeat(2,1fr);gap:1rem}
.stat-number{font-size:1.5rem}
.grid-2,.grid-3,.grid-4{grid-template-columns:1fr}
.feature-row,.feature-row.reverse{grid-template-columns:1fr;gap:2rem;direction:ltr}
.kv{grid-template-columns:1fr}
.metrics{grid-template-columns:1fr 1fr}
}
"""

# THE STATUS STRIP SHOWS ONE DATE: "Website updated" (the day this page was written).
# Until 2026-11-17 it also showed "Data updated: <d.as_of>" from /v1/stats. That as_of is
# the date of the series COUNT behind the headline figures, not the date any data last
# changed, so the strip told every visitor the data was months old while sources refresh
# daily. The only true per-source freshness the API serves is /v1/last-updates, and that
# route is not edge-cached on the serving path, so fetching it from every page would put
# a database read behind every page view. The field is removed rather than faked; the
# Status board (status.html) shows each source's real last update. To bring it back, add a
# freshness field to the cached /v1/stats answer first (a worker change), then read it here.
# tests/test_site_header_truth.py fails if the field, any unsubstituted __PLACEHOLDER__
# or the old homepage band comes back on any page.
HEAD = """<!DOCTYPE html>
<html lang="en"><head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1.0">
<meta name="google-site-verification" content="JPQLV9lmydtD2e7IQ62JihpAvow7pUjLlTVUyAaKlSo">
<title>{title}</title>
<meta name="description" content="{meta_desc}">
<meta name="author" content="Ahmed Elkassabgi">
<link rel="canonical" href="{canonical}">
{social}
<link rel="icon" type="image/svg+xml" href="assets/favicon.svg">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;700&display=swap" rel="stylesheet">
<style>{css}
/* status bar + nav (hfdatalibrary.com parity) */
.status-bar{{background:var(--g50);border-bottom:1px solid var(--g200);font-size:.8rem;
color:var(--g500);min-height:32px;line-height:32px}}
.status-bar .sb-in{{max-width:var(--max-width);margin:0 auto;padding:0 1.5rem;height:100%;
display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:.25rem}}
.nav .signin{{background:var(--gold);color:var(--navy)!important;padding:.4rem .875rem;
border-radius:6px;font-size:.85rem;font-weight:600;white-space:nowrap;margin-left:.75rem}}
.nav .signin:hover{{background:#e0b955}}
.nav .brand{{display:inline-flex;align-items:center;gap:.55rem;white-space:nowrap;flex-shrink:0}}
.nav .fam-tag{{font-size:.62rem;color:var(--gold)!important;border:1px solid rgba(212,168,67,.5);
border-radius:999px;padding:.12rem .5rem;white-space:nowrap;font-family:var(--sans);font-weight:600;
letter-spacing:.01em;text-decoration:none;line-height:1.4}}
.nav .fam-tag:hover{{background:rgba(212,168,67,.15)}}
@media (max-width:680px){{.nav .fam-tag{{display:none}}}}
/* family band + footer (hfdatalibrary.com parity, R438: on EVERY page) */
.ekd-band{{background:linear-gradient(135deg,var(--navy) 0%,var(--navy-light,#243044) 100%);
text-align:center;padding:3.5rem 0}}
.ekd-band .in{{max-width:1200px;margin:0 auto;padding:0 1.5rem}}
.ekd-band .tag{{color:rgba(255,255,255,.85);font-size:1.15rem;margin:1.2rem 0 .3rem;font-family:var(--serif)}}
.ekd-band .fam{{color:rgba(255,255,255,.55);font-size:.9rem;max-width:640px;margin:0 auto}}
.ekd-band .fam a{{color:var(--gold);text-decoration:none}}
.site-footer{{background:var(--navy);color:rgba(255,255,255,.7);padding:3rem 0 2rem;font-size:.9rem}}
.site-footer .in{{max-width:1200px;margin:0 auto;padding:0 1.5rem}}
.site-footer .grid{{display:grid;grid-template-columns:2fr 1fr 1fr 1fr;gap:2rem;margin-bottom:2rem}}
.site-footer h4{{color:#fff;font-family:var(--sans);margin-bottom:.75rem}}
.site-footer a{{color:rgba(255,255,255,.7);text-decoration:none;transition:color .15s}}
.site-footer a:hover{{color:#fff}}
.site-footer ul{{list-style:none;margin:0;padding:0}}
.site-footer li{{margin-bottom:.4rem}}
.site-footer p{{margin-bottom:.75rem}}
.site-footer .bottom{{border-top:1px solid rgba(255,255,255,.1);padding-top:1.5rem;
display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:.5rem}}
.site-footer .orcid{{font-family:var(--mono);font-size:.8rem}}
@media (max-width:768px){{.site-footer .grid{{grid-template-columns:1fr 1fr}}
.site-footer .bottom{{flex-direction:column;text-align:center}}}}
</style>
{jsonld}
<!-- sso.js pin: bump this string whenever assets/sso.js changes. It is a cache-buster,
     and because this generator rewrites all 216 pages, a stale value here silently
     reverts every page to an older script for returning visitors -- which is how a
     deployed sign-out fix can appear not to work. Last bump: 20260802a, the cross-tab
     sign-out marker. -->
<script src="assets/sso.js?v=20260802a"></script>
</head><body>
<div class="status-bar" id="status-bar"><div class="sb-in">
<span><span id="sb-dot" style="color:#9ca3af;font-size:.7rem">&#9679;</span> <span id="sb-text">Checking status&hellip;</span></span>
<span style="display:flex;gap:1.5rem"><span id="sb-site"></span></span>
</div></div>
<nav class="nav"><div class="nav-in"><div class="brand"><a href="index.html">Econ Data <span class="d">Library</span></a><a href="https://elkassabgidata.com" class="fam-tag" title="Part of the ElkassabgiData family — one account, every library">part of ElkassabgiData</a></div>
<button class="nav-toggle" onclick="document.querySelector('.nav-links').classList.toggle('open')" aria-label="Toggle navigation">&#9776;</button>
<ul class="nav-links"><li><a href="catalog.html">Catalog</a></li><li><a href="docs.html">Documentation</a></li><li><a href="api.html">API</a></li><li><a href="download.html">Download</a></li><li><a href="mcp.html">AI Tools</a></li><li><a href="cite.html">Cite</a></li><li><a href="stats.html">Stats</a></li><li><a href="status.html">Status</a></li><li><a href="contact.html">Contact</a></li><li><a href="https://hfdatalibrary.com">HF Data</a></li><li><a href="https://ipdatalibrary.com">IP Data</a></li><li><a href="account.html" class="signin">Sign in</a></li></ul></div></nav>
<script>
(function(){{
  var API="https://econdl-api.elkassabgi.workers.dev";
  function fdate(s){{try{{
    var m=/^(\\d{{4}})-(\\d{{2}})-(\\d{{2}})/.exec(s);
    var d=m?new Date(+m[1],+m[2]-1,+m[3]):new Date(s); /* date-only: local, no UTC shift */
    if(isNaN(d))return s;
    return d.toLocaleDateString('en-US',{{year:'numeric',month:'long',day:'numeric'}});}}catch(e){{return s;}}}}
  // Hourly bucket, NOT per-load. /v1/stats is edge-cached 6h (s-maxage=21600); a
  // millisecond cache-buster defeats it and sends every visitor to the origin (R709).
  fetch(API+"/v1/stats?h="+Math.floor(Date.now()/3600000)).then(function(r){{if(!r.ok)throw 0;return r.json();}}).then(function(d){{
    document.getElementById('sb-dot').style.color='#059669';
    document.getElementById('sb-text').textContent='All systems operational';
    document.getElementById('sb-site').textContent='Website updated: '+fdate('__SITE_UPDATED__');
  }}).catch(function(){{
    document.getElementById('sb-dot').style.color='#d97706';
    document.getElementById('sb-text').textContent='Status check unavailable';
  }});
}})();
</script>
"""


# The ElkassabgiData family plate — appended to the VERY BOTTOM of every page by
# _write() (below the page's own footer). Ahmed 2026-07-14: logo plate on all
# pages, linked to the family portal. Asset path is site-root-relative (every
# generated page lives at the site root).
FAMILY_BAND = """
<section class="ekd-band">
  <div class="in">
    <a href="https://elkassabgidata.com" title="ElkassabgiData &mdash; one account, every library">
      <img src="assets/elkassabgidata-logo.svg" alt="ElkassabgiData" width="340" height="91" style="max-width:90%;height:auto">
    </a>
    <p class="tag">One account. Every library.</p>
    <p class="fam">Your free ElkassabgiData key unlocks the whole family:
      <strong style="color:#fff">Econ Data Library</strong> (this site) and
      <a href="https://hfdatalibrary.com">HF Data Library</a> &mdash; 1-minute intraday U.S. equity data &mdash; and
      <a href="https://ipdatalibrary.com">IP Data Library</a> &mdash; patent &amp; innovation measures.</p>
  </div>
</section>
"""

# Canonical footer, hf-structured, appended by _write() BELOW the band on EVERY
# page. Before R438 only the homepage had a footer; 243 pages simply ended.
# __SITE_UPDATED__ (not __GEN__) because _write() already substitutes it, after
# the lastmod fingerprint is taken.
FOOTER = """
<footer class="site-footer">
  <div class="in">
    <div class="grid">
      <div>
        <h4>Econ Data Library</h4>
        <p>Econ Data Library is the largest totally free online database in the world &mdash; dedicated to bringing all of the world&rsquo;s freely available data into a single, easily accessible location, with the help of cutting-edge AI tools. Built and maintained by Ahmed Elkassabgi, University of Central Arkansas.</p>
        <p>Part of the ElkassabgiData family &mdash; one free account for every library.</p>
      </div>
      <div>
        <h4>Data</h4>
        <ul>
          <li><a href="catalog.html">Browse the Catalog</a></li>
          <li><a href="download.html">Download</a></li>
          <li><a href="status.html">Source Status</a></li>
          <li><a href="stats.html">Stats</a></li>
        </ul>
      </div>
      <div>
        <h4>Documentation</h4>
        <ul>
          <li><a href="docs.html">Methodology</a></li>
          <li><a href="api.html">API Reference</a></li>
          <li><a href="mcp.html">MCP Server (AI)</a></li>
          <li><a href="cite.html">How to Cite</a></li>
        </ul>
      </div>
      <div>
        <h4>About</h4>
        <ul>
          <li><a href="https://elkassabgidata.com/about">Our Story</a></li>
          <li><a href="https://hfdatalibrary.com">HF Data Library</a></li>
          <li><a href="https://ipdatalibrary.com">IP Data Library</a></li>
          <li><a href="contact.html">Contact</a></li>
        </ul>
      </div>
      <div>
        <h4>Legal</h4>
        <ul>
          <li><a href="https://hfdatalibrary.com/pages/terms">Terms of Service</a></li>
          <li><a href="https://hfdatalibrary.com/pages/privacy">Privacy Policy</a></li>
        </ul>
      </div>
    </div>
    <div class="bottom">
      <p>&copy; 2026 Ahmed Elkassabgi.</p>
      <p class="orcid">ORCID: <a href="https://orcid.org/0000-0002-5926-7493">0000-0002-5926-7493</a></p>
    </div>
  </div>
</footer>
"""


def jsonld_script(obj):
    payload = json.dumps(obj, ensure_ascii=False, indent=2).replace("</", "<\\/")
    return f'<script type="application/ld+json">\n{payload}\n</script>'


# ---------------------------------------------------------------------------- #
#  Open Graph / Twitter card
# ---------------------------------------------------------------------------- #
# WHAT WAS WRONG: measured 2026-08-01, ZERO of the 215 generated files carried a
# single og:* or twitter:* tag -- the homepage included, while hfdatalibrary.com
# emits nine. WHY IT MATTERED: without them Slack, Teams, LinkedIn, WhatsApp and
# iMessage render a shared link as a bare URL with whatever text they scrape. This
# catalogue is passed around exactly that way (one academic drops a dataset link in
# a channel), so the unfurl IS the first impression of the page.
#
# Every value comes from the SAME real per-page strings as <title> and
# <meta description>, so an OG tag can never disagree with the page it describes.
#
# og:image is a real PNG (assets/og-image.png, 1200x630). It used to be absent
# on purpose: site/assets held only SVGs and Facebook/LinkedIn/X do not render
# SVG, so pointing og:image at one produces a BROKEN card, worse than none.
# That reasoning stands - the fix was to render a PNG, not to relax it. With a
# real raster card the family can carry summary_large_image honestly.
def social_meta(title, description, canonical, og_type="website"):
    """Open Graph + Twitter card tags for one page. Takes RAW (unescaped) text."""
    og_title = title
    for _sep in (f" — {SITE_NAME}",):
        if og_title.endswith(_sep):
            # og:site_name already carries the brand; repeating it inside og:title
            # just eats the ~60 characters an unfurl shows before it truncates.
            og_title = og_title[: -len(_sep)]
            break
    tags = [
        ("property", "og:title", og_title),
        ("property", "og:description", description),
        ("property", "og:type", og_type),
        ("property", "og:url", canonical),
        ("property", "og:site_name", SITE_NAME),
        ("property", "og:locale", "en_US"),
        ("property", "og:image", f"{SITE_BASE}/assets/og-image.png"),
        ("property", "og:image:width", "1200"),
        ("property", "og:image:height", "630"),
        ("name", "twitter:card", "summary_large_image"),
        ("name", "twitter:image", f"{SITE_BASE}/assets/og-image.png"),
        ("name", "twitter:title", og_title),
        ("name", "twitter:description", description),
    ]
    return "\n".join(f'<meta {attr}="{k}" content="{esc(v)}">'
                     for attr, k, v in tags if v)


def render_head(title, meta_desc, canonical, css, jsonld="", og_type="website"):
    """The ONE way to build a page <head>.

    Every page previously called HEAD.format() itself, which is how the site ended
    up with four head-builders and zero Open Graph tags: a new tag had to be
    remembered in four places. Routing all of them through here means a page cannot
    be published without its social tags.

    Takes RAW (unescaped) title / description / canonical and escapes each exactly
    once, so the same string cannot be double-escaped in one tag and emitted raw in
    another (the index and info pages were passing an unescaped '&' straight into
    the description attribute)."""
    return HEAD.format(
        title=esc(title),
        meta_desc=esc(meta_desc),
        canonical=esc(canonical),
        css=css,
        jsonld=jsonld,
        social=social_meta(title, meta_desc, canonical, og_type),
    )


# ---------------------------------------------------------------------------- #
#  Per-source embeds granted by the provider in writing. NEVER add one without a
#  documented permission trail. Each entry: heading, permission note (shown on
#  the page), and the provider-supplied embed HTML (cleaned of mail-relay link
#  mangling; functionally identical to what the provider sent).
# ---------------------------------------------------------------------------- #
SOURCE_EMBEDS = {
}


def render_dataset_page(rec):
    # Honesty transform for GATED sources: the baked metadata sentence
    # "Compiled and redistributed by the Elkassabgi Data Library." is true only
    # for reservable sources. On a gated page it would misstate what we do.
    if not rec["reservable"] or rec.get("not_yet_served"):
        _honest = (NOT_YET_SERVED_SENTENCE if rec["reservable"] else
                   "Catalogued (metadata only) by the Elkassabgi Data Library; "
                   "the data itself is not redistributed here.")
        for _k in ("desc_short", "desc_full", "description_processing"):
            if rec.get(_k):
                rec[_k] = rec[_k].replace(
                    "Compiled and redistributed by the Elkassabgi Data Library.", _honest)
    # Title + meta description (see build_page_seo above). Previously the title was
    # `source.name + " — Econ Data Library"` -- producer-first, so the words that
    # tell two datasets apart fell past Google's ~60-char truncation and 83 pages
    # shared a visible prefix; and meta_desc was `desc_short`, which is a licence
    # credit line on 124 of 203 pages and byte-identical across 57 of them.
    # PAGE_SEO is computed once over the whole catalogue because uniqueness of the
    # first 60 characters is a cross-page property; the fallback keeps this renderer
    # usable standalone.
    title, meta_desc = PAGE_SEO.get(rec["id"]) or (
        f"{rec['name']} — {SITE_NAME}", build_meta_desc(rec))

    # JSON-LD is built AFTER the title/description because both blocks now fall back
    # to this page's unique meta description when the sidecar has no real prose --
    # Dataset.description is required by Google Dataset Search and used to be a
    # licence credit line shared with up to 10 other pages.
    ds_ld = dataset_jsonld(rec, meta_desc)
    cr_ld = croissant_jsonld(rec, meta_desc)
    # Dataset.description is REQUIRED by Dataset Search and shown in its results; a stub is as bad
    # as a missing one. Every published page must carry at least DATASET_DESC_MIN characters.
    for _blk, _ld in (("schema.org Dataset", ds_ld), ("Croissant", cr_ld)):
        if len((_ld.get("description") or "").strip()) < DATASET_DESC_MIN:
            raise SystemExit(f"REFUSED: {rec['id']} {_blk} description is under {DATASET_DESC_MIN} "
                             f"characters: {_ld.get('description')!r}")
    jsonld_block = jsonld_script(ds_ld) + "\n" + jsonld_script(cr_ld)

    head = render_head(title, meta_desc, rec["page_url"], PAGE_CSS, jsonld_block)

    nys = bool(rec.get("not_yet_served"))     # served_facts.json measured 0: no download claim anywhere
    badges = []
    if nys:
        badges.append('<span class="badge meta">Not yet served</span>')
    elif rec["reservable"]:
        badges.append('<span class="badge open">Open &middot; redistributed</span>')
    else:
        badges.append('<span class="badge meta">Metadata only</span>')
    badges.append(f'<span class="badge lic">{esc(rec["license_label"])}</span>')
    for c in rec["categories"][:6]:
        badges.append(f'<span class="badge cat">{esc(c)}</span>')

    if nys:
        callout = f'<div class="callout meta"><b>Not yet served.</b> {esc(NOT_YET_SERVED_USAGE[16:])}</div>'
    elif rec["reservable"]:
        callout = (
            '<div class="callout open"><b>Redistributable.</b> This source is served '
            "as canonical Parquet under the license below, with attribution and "
            "provenance preserved.</div>"
        )
    else:
        callout = (
            '<div class="callout meta"><b>Metadata only.</b> This source’s license '
            "does not permit redistribution, so we catalog its metadata but do not "
            "re-serve the data. Use the provider link to obtain it under the original "
            "terms.</div>"
        )

    # Coverage section
    cov_rows = []
    if rec["n_series"]:
        cov_rows.append(("Series catalogued", f"{rec['n_series']:,}"))
    elif rec.get("not_yet_served"):
        cov_rows.append(("Series served", "Not yet served"))
    if (rec["cov_start"] or rec["cov_end"]) and not nys:
        # Never render a bare "?" for a bound we do not have. It read as a broken page
        # ("Coverage ? – 2018-12-31" on ggdc and maddison, reported 2026-08-02), and it is
        # also the wrong claim: we are not uncertain about the coverage, we simply have no
        # usable START for it. Each shape gets a phrasing that is true on its own terms.
        #
        # The two affected sources are the ironic case: their real start IS year 1 (the
        # Maddison Project genuinely estimates back that far), and sane_date() rejects
        # anything below 1000 because for every other source such a value is parse damage.
        # A true fact is dropped, so say plainly what is left rather than printing a glyph.
        if rec["cov_start"] and rec["cov_end"]:
            span = f"{rec['cov_start']} – {rec['cov_end']}"
        elif rec["cov_start"]:
            span = f"{rec['cov_start']} – present"
        else:
            span = f"through {rec['cov_end']}"
        cov_rows.append(("Temporal coverage", span))
    if forward_sentence(rec):
        cov_rows.append(("Forward-dated series", esc(forward_sentence(rec))))
    if rec["frequencies"] and not nys:
        cov_rows.append(
            ("Frequencies", ", ".join(FREQ_LABEL.get(f, f) for f in rec["frequencies"]))
        )
    if rec["n_geo"] and not nys:
        cov_rows.append(("Distinct geographies", f"{rec['n_geo']:,}"))
    if rec["categories"]:
        cov_rows.append(("Categories", ", ".join(rec["categories"])))
    if rec["measured_obs"] and not nys:
        cov_rows.append(("Measured observations", f"{rec['measured_obs']:,}"))
    if rec["last_updated"]:
        cov_rows.append(("Registry last updated", rec["last_updated"]))

    # Licensing / provenance section
    lic_rows = [("License", esc(rec["license_label"]))]
    if rec["license_url"]:
        lic_rows.append(
            ("License URL", f'<a href="{esc(rec["license_url"])}">{esc(rec["license_url"])}</a>')
        )
    if rec["attribution"]:
        lic_rows.append(("Required attribution", esc(rec["attribution"])))
    lic_rows.append(("Redistribution", ("Permitted (not yet served here)" if nys else "Permitted (served here)") if rec["reservable"] else "Not permitted (metadata only)"))
    lic_rows.append(("Commercial use", "Yes" if rec["commercial_ok"] else "Restricted / no"))
    lic_rows.append(("Modification", "Restricted" if rec["no_modify"] else "Permitted"))
    if rec["homepage"]:
        lic_rows.append(("Provider homepage", f'<a href="{esc(rec["homepage"])}">{esc(rec["homepage"])}</a>'))
    if rec["terms_url"]:
        lic_rows.append(("Provider terms", f'<a href="{esc(rec["terms_url"])}">{esc(rec["terms_url"])}</a>'))

    # Access / mirrors. Download + API rows ONLY for reservable sources — a gated
    # source's page must never advertise a download of data we don't redistribute
    # (the API 451s it anyway; the page must say the same thing).
    if rec["reservable"] and not nys:
        acc_rows = [
            ("Download",
             (f'<a href="download.html?source={esc(rec["id"])}">Select &amp; download '
              f'{esc(rec["id"])} series as CSV &rarr;</a>')
             if (not RESOLVABLE or rec["id"] in RESOLVABLE) else
             ('<em>not downloadable yet</em> &mdash; this database is catalogued and its '
              'per-series files are still being published. The API returns 404 for it until '
              'that completes, so we are not offering a button that would fail.')),
            ("API", f'<a href="account.html">Get a free API key</a>, then <span class="mono">GET /v1/series/&lt;id&gt;.csv</span>'),
            ("Canonical landing", f'<a href="{esc(rec["page_url"])}">{esc(rec["page_url"])}</a>'),
        ]
    elif nys:
        acc_rows = [
            ("Download", "<em>Not yet served</em> &mdash; the API serves no series for this source yet, "
                         "so no download is offered."),
            ("Canonical landing", f'<a href="{esc(rec["page_url"])}">{esc(rec["page_url"])}</a>'),
        ]
    else:
        provider_link = rec["homepage"] or rec["terms_url"] or ""
        acc_rows = [
            ("Download", "Not available here — this provider's terms do not permit redistribution."
             + (f' Obtain the data from the <a href="{esc(provider_link)}">original provider</a>.' if provider_link else " Obtain the data from the original provider.")),
            ("Canonical landing", f'<a href="{esc(rec["page_url"])}">{esc(rec["page_url"])}</a>'),
        ]
    # Default FALSE, not None: a source with no registry entry at all is not merely unknown,
    # it is definitively not refreshed — the orchestrator only ever iterates registered units,
    # so an unregistered source is invisible to it. 88 of the 203 served databases are in that
    # state (unctad_*, fao_*, unesco_*, most imf_*), and they are exactly the ones a visitor
    # most needs told. Treating None as "say nothing" left them silently implying currency.
    # Say plainly whether that cadence is running, paused, or still a target (refresh_rows: a bare
    # "Update cadence: monthly" on a database that has no updater yet reads as a promise, and "not yet
    # wired" on one that has run before, or is paused on purpose, is untrue).
    acc_rows.extend(refresh_rows(rec["id"], rec["cadence"]))
    # "Update strategy" and "Storage layout" rows REMOVED 2026-11-18: the first printed an updater
    # enum ("overwrite if changed", "giant changed units") that describes our machinery, not the data;
    # the second printed internal store paths (data/clean_full/<src>/<FLOW>.parquet, checkpoint
    # sidecars). Neither tells a visitor anything they can act on. The refresh rows above already say,
    # in public terms, whether and how often the database is refreshed.

    def kv(rows):
        return "\n".join(f"<dt>{k}</dt><dd>{v}</dd>" for k, v in rows)

    body = [head]
    body.append('<section class="dhero">')
    body.append(f'<div class="crumb"><a href="index.html">Catalog</a> / {esc(rec["name"])}</div>')
    body.append(f'<div class="pid">{esc(rec["id"])}</div>')
    body.append(f"<h1>{esc(rec['name'])}</h1>")
    body.append(f'<div class="badges">{"".join(badges)}</div>')
    if rec["desc_short"]:
        body.append(f'<p class="lead">{esc(rec["desc_short"])}</p>')
    body.append('</section>')  # /dhero -- full-bleed, outside .wrap
    body.append('<div class="wrap">')
    body.append(callout)

    # Provider-granted embed (see SOURCE_EMBEDS — written permission required).
    emb = SOURCE_EMBEDS.get(rec["id"])
    if emb:
        body.append(f"<h2>{emb['heading']}</h2>")
        body.append(f'<div class="callout open" style="margin-bottom:1rem">{emb["note"]}</div>')
        body.append(emb["html"])

    # Important notes (Task#5 caveats) — never fabricated, shown only when present.
    if rec["description_key"]:
        notes = "".join(f"<li>{esc(b)}</li>" for b in rec["description_key"])
        body.append("<h2>Important notes</h2>")
        body.append(f'<ul class="notes">{notes}</ul>')

    if cov_rows:
        body.append("<h2>Coverage</h2>")
        cards = "".join(
            f'<div class="metric"><div class="mlabel">{esc(k)}</div>'
            f'<div class="mval">{v}</div></div>' for k, v in cov_rows)
        body.append(f'<div class="metrics">{cards}</div>')

    if rec["reservable"] and not nys and value_marks_html(rec["id"]):
        body.append(value_marks_html(rec["id"]))

    body.append("<h2>Licensing &amp; provenance</h2>")
    body.append(f'<dl class="kv">{kv(lic_rows)}</dl>')

    # How to cite — producer FIRST, library second (Task#5).
    if rec["citation_long"] or rec["citation_short"]:
        cite = rec["citation_long"] or rec["citation_short"]
        body.append("<h2>How to cite</h2>")
        body.append(f'<div class="citation-block"><p>{esc(cite)}</p></div>')
        if rec.get("citation_note"):
            body.append(f'<p class="proc">{esc(rec["citation_note"])}</p>')
        if rec["reservable"] and not nys:
            body.append('<p class="proc">Cite the publisher and this library. Add the series id and the date of your '
                        'download. Publishers revise their data, so keep the file that you used.</p>')
        if rec["description_processing"]:
            body.append(f'<p class="proc"><b>Processing:</b> {esc(rec["description_processing"])}</p>')

    body.append("<h2>Access &amp; mirrors</h2>")
    body.append(f'<dl class="kv">{kv(acc_rows)}</dl>')

    # The "Full description" section is gone (2026-11-18): its only content was the sidecar
    # crawler note. desc_full is always None now; the guard below would refuse it anyway.

    # Show the embedded structured data so it is inspectable on the page too.
    body.append("<h2>Structured metadata</h2>")
    body.append(
        '<details><summary>schema.org/Dataset (Google Dataset Search)</summary>'
        f'<pre>{esc(json.dumps(ds_ld, ensure_ascii=False, indent=2))}</pre></details>'
    )
    body.append(
        '<details><summary>Croissant (ML-ready, schema.org JSON-LD)</summary>'
        f'<pre>{esc(json.dumps(cr_ld, ensure_ascii=False, indent=2))}</pre></details>'
    )

    body.append("</div></body></html>")
    html = "\n".join(body)
    if not rec["reservable"]:
        # Page-level honesty sweep for gated sources: baked per-series sample
        # descriptions also carry the "Compiled and redistributed" sentence.
        html = html.replace(
            "Compiled and redistributed by the Elkassabgi Data Library.",
            "Catalogued (metadata only) by the Elkassabgi Data Library; the data itself is not redistributed here.")
    elif rec.get("not_yet_served"):
        html = html.replace("Compiled and redistributed by the Elkassabgi Data Library.", NOT_YET_SERVED_SENTENCE)
    return html


def _earliest_data_year():
    """Measured 'years of history' for the hero stat (never hardcoded): the
    earliest series start_date in catalog.db. Real: the Maddison Project / GGDC
    historical GDP series genuinely begin in year 1 CE. Floored to a century so
    the claim always understates ('2,000+'). Returns None if unmeasurable."""
    try:
        db = _catalogue_ro(timeout=120)
        db.execute("PRAGMA busy_timeout=120000")
        row = db.execute(
            "SELECT MIN(start_date) FROM series "
            "WHERE start_date IS NOT NULL AND start_date != '' AND start_date >= '0001'"
        ).fetchone()
        db.close()
        if not row or not row[0]:
            return None
        first_year = int(str(row[0])[:4])
        span = date.today().year - first_year
        return (span // 100) * 100  # floor to century: 2025 -> 2000
    except Exception:
        return None


# ------------------------------------------------------------------ #
# Catalog facets. The six pillars mirror the homepage "What the library
# covers" tiles; every visible source gets ONE primary pillar and ONE
# region so catalog.html can filter on them. These are browse/UX facets,
# not licensing statements. Distribution is printed at generation time so
# a bad rule is visible, never silent.
PILLARS = [
    ("macro",    "&#128200;", "Macro & National Accounts"),
    ("money",    "&#128176;", "Prices, Money & Central Banks"),
    ("trade",    "&#128674;", "Trade & Development"),
    ("energy",   "&#9889;",   "Energy & Environment"),
    ("society",  "&#127963;", "Institutions & Society"),
    ("research", "&#128218;", "Research Datasets"),
]
REGIONS = ["Global & International", "Europe", "Americas", "Asia-Pacific"]

_PILLAR_BY_ID = {
    # research datasets (named on the tile or scholar-built)
    "maddison": "research", "pwt": "research", "penn_world_table": "research",
    "barro_lee": "research",
    "damodaran": "research", "ggdc": "research", "epu": "research",
    "kof_globalization": "research", "oxcgrt": "research", "gapminder": "research",
    "hf_equities": "research", "harvard_atlas": "research",
    # institutions & society
    "vdem": "society", # A source was REMOVED 2026-07-30, see above
    "ucdp": "society", 
    "wid": "society", "swiid": "society",
    "whr": "society", "wgi": "society", "transparency_ti": "society",
    "fsi_fundforpeace": "society", "gpi": "society",
    "gti": "society", "ppi": "society", "etr": "society",
    "global_findex": "society", "pip": "society",
    "un_wpp": "society", "gleif": "society", "ilo": "society", "ilostat": "society",
    "who_hwf": "society", "who_rs": "society",
    "who_sdg": "society", "oxcgrt": "society", "unesco_clte": "society",
    "unesco_cltt": "society", "unesco_dem": "society", "unesco_film": "society",
    "unesco_inno": "society", "unhcr": "society", "undp_hdr": "society",
    "worldbank_esg": "society",
    # energy & environment
    "eia": "energy", "ember": "energy", "gcb": "energy",
    "nasa_giss": "energy", "noaa": "energy", "ei_statreview": "energy",
    "gppd": "energy", "edgar_jrc": "energy", "yale_epi": "energy",
    # trade & development
    "comtrade": "trade", "cepii_baci": "trade", "cepii_gravity": "trade",
    "idb": "trade", "adb": "trade", 
    "worldbank_wdi": "trade", "faostat": "trade",
    # prices, money, markets & central banks
    "defillama": "money", "frankfurter": "money",
    "cftc": "money", "fdic": "money", "ofr": "money", "treasury": "money",
    "sec_edgar": "money", "edgar_13f": "money", "edgar_insider": "money",
    "edgar_pointers": "money", "fhfa": "money",
    "imf_commodity": "money", "imf_cpi": "money",
}
# NOTE: no "monetary" keyword — it would misfile every "International
# Monetary Fund" dataset under the Money pillar; the Macro tile names the IMF.
_MONEY_KEYS = ("central bank", "bank of", "banco", "bundesbank", "reserve bank",
               "federal reserve", "riksbank", "norges", "national bank")
_MONEY_IDS = {"ecb", "ecb_sdmx", "bis", "rba", "snb", "boe", 
              "cnb", "bcb", "bcrp", "boc", "nyfed", "fed_board", "bundesbank",
              "norgesbank", "riksbank"}


def classify_pillar(rec):
    sid = rec["id"]
    if sid in _PILLAR_BY_ID:
        return _PILLAR_BY_ID[sid]
    hay = (sid + " " + (rec["name"] or "")).lower()
    if sid in _MONEY_IDS or any(k in hay for k in _MONEY_KEYS):
        return "money"
    if sid.startswith(("unctad", "fao")) or "trade" in hay:
        return "trade"
    # IMF facets, World Bank, OECD, NSOs, Eurostat: the Macro pillar
    # (the tile itself names "the IMF/World Bank" + the NSOs).
    return "macro"


_REGION_EUROPE = {"eurostat", "ecb", "ecb_sdmx", "frankfurter", "bundesbank",
                  "boe", "ons_uk", "insee", "insee_bdm", "insee_melodi",
                  "insee_sdmx", "insee_sirene", "istat", "cbs_nl",
                  "dst", "ssb", "scb", "statfin", "hagstofa", "stat_estonia",
                  "stat_latvia", "stat_slovenia", "gus_dbw", "ksh",
                  "ksh_stadat", "cso", "cnb", "riksbank", "norgesbank",
                  "snb", "bfs"}
_REGION_AMERICAS = {"bea", "bls", "census", "fed_board",
                    "nyfed", "treasury", "cftc", "fdic", "sec_edgar", "edgar_13f",
                    "edgar_insider", "edgar_pointers", "eia", "fhfa", "ofr",
                    "statcan", "boc", "bcb", "bcrp", "ipea", "idb",
                    "hf_equities", 
                    "damodaran", "noaa", "nasa_giss"}
_REGION_ASIAPAC = {"abs", "rba", "stats_nz", "adb"}


def classify_region(rec):
    sid = rec["id"]
    if sid in _REGION_EUROPE:
        return "Europe"
    if sid in _REGION_AMERICAS:
        return "Americas"
    if sid in _REGION_ASIAPAC:
        return "Asia-Pacific"
    return "Global & International"


def _catalog_idx(records):
    """The embedded JSON the catalog page filters/sorts client-side."""
    idx = [
        {
            "id": r["id"],
            "name": r["name"],
            # Card blurb = the per-source subtitle (curated or derived from the
            # source's own series titles) — NOT the raw ingest `description`,
            # which is an internal note. Disambiguates facet families that
            # share one name (WHO/UNCTAD/IMF/FAO/UNESCO).
            "desc": r.get("subtitle") or "",
            "license": r["license_label"],
            "reservable": r["reservable"],
            "cats": r["categories"],
            "n_series": r["n_series"],
            "page": f"{r['id']}.html",
            "pillar": classify_pillar(r),
            "region": classify_region(r),
            "updated": r.get("last_updated") or "",
        }
        for r in records
    ]
    for x, r in zip(idx, records):
        if r.get("not_yet_served"):         # only when true, so every other row's JSON is unchanged
            x["not_yet_served"] = True
    from collections import Counter
    dist = Counter(x["pillar"] for x in idx)
    print("  catalog pillars:", {k: dist.get(k, 0) for k, _i, _l in PILLARS})
    tdist = Counter(c for x in idx for c in (x["cats"] or []))
    zero = [x["id"] for x in idx if not x["cats"]]
    print(f"  catalog topics: {len(tdist)} groups; untopiced sources: {len(zero)}"
          + (f" {zero}" if zero else ""))
    thin = {t: n for t, n in tdist.items() if n == 1}
    if thin:
        print(f"  single-source topics (fine, but check labels): {thin}")
    return idx


def _idx_json(idx):
    """The ONE encoding of the hub's embedded IDX array (render_catalog and splice_hub_rows both use it)."""
    return json.dumps(idx, ensure_ascii=False).replace("</", "<\\/")


def splice_hub_rows(html, new_rows, ids):
    """Replace ONLY the IDX rows of `ids` in an existing catalog.html; every other byte is kept.

    Why it exists: `--only SRC --with-catalog` re-renders EVERY source's hub row from the local catalogue, and the
    local catalogue drifts from what is served while the D1 catalogue sync is frozen (2026-10-20: the re-render
    moved statcan to a count the API does not serve). So a page regenerated for one source could not bring its hub
    row along without also publishing drift for others. This takes the named rows from the same records the
    pages are built from and leaves the rest of the committed hub exactly as it is.

    `new_rows` maps source id -> the row _catalog_idx() builds for it. Refuses (SystemExit), writing nothing,
    when the hub does not hold exactly one IDX line, when that line does not re-encode to itself (the splice
    would then rewrite rows it was not asked to touch), when a named id is not exactly once in the hub or has no
    new row, or when a new row's fields differ in NAME from the old one (the hub's shape changed: a full build is
    due, not a splice). Returns (new_html, [(id, {field: (old, new)}), ...]); an unchanged row is listed with {}.
    """
    lines = html.splitlines(keepends=True)
    at = [i for i, ln in enumerate(lines) if ln.startswith("const IDX=")]
    if len(at) != 1:
        raise SystemExit(f"--hub-rows: catalog.html holds {len(at)} 'const IDX=' line(s), expected exactly 1")
    i = at[0]
    if i + 1 >= len(lines) or not lines[i + 1].startswith("const API="):
        raise SystemExit("--hub-rows: the IDX line is not followed by 'const API=' - not the hub this splices")
    body = lines[i].rstrip("\r\n")
    eol = lines[i][len(body):]
    if not body.endswith(";"):
        raise SystemExit("--hub-rows: the IDX line does not end in ';'")
    seg = body[len("const IDX="):-1]
    idx = json.loads(seg.replace("<\\/", "</"))
    if _idx_json(idx) != seg:
        raise SystemExit("--hub-rows: the committed IDX does not re-encode to itself - a splice would rewrite "
                         "rows it was not asked to touch; run a full build instead")
    pos = {}
    for k, row in enumerate(idx):
        pos.setdefault(row.get("id"), []).append(k)
    changes = []
    for sid in ids:
        if len(pos.get(sid, [])) != 1:
            raise SystemExit(f"--hub-rows: {sid!r} is {len(pos.get(sid, []))} time(s) in the hub, expected once")
        if sid not in new_rows:
            raise SystemExit(f"--hub-rows: {sid!r} has no published record (not reservable, or no series) - "
                             f"removing a hub row changes the source count; run a full build instead")
        k = pos[sid][0]
        old, new = idx[k], new_rows[sid]
        if set(old) != set(new):
            raise SystemExit(f"--hub-rows: {sid!r} row fields changed {sorted(set(old) ^ set(new))} - "
                             f"the hub's shape moved; run a full build instead")
        changes.append((sid, {f: (old[f], new[f]) for f in old if old[f] != new[f]}))
        idx[k] = new
    lines[i] = "const IDX=" + _idx_json(idx) + ";" + eol
    return "".join(lines), changes


# Card-grid + filter-bar CSS for catalog.html (moved off the homepage).
CATALOG_UI_CSS = """
.wrapc{max-width:var(--max-width);margin:0 auto;padding:2.2rem 1.5rem 4rem}
.controls{display:flex;gap:.75rem;flex-wrap:wrap;margin:0 0 .9rem}
.controls input,.controls select{padding:.7rem .9rem;border:1px solid var(--g300);
border-radius:10px;font-size:.95rem;font-family:var(--sans);background:#fff}
.controls input{flex:1;min-width:240px}
.controls input:focus,.controls select:focus{outline:none;border-color:var(--blue);
box-shadow:0 0 0 3px var(--blue-pale)}
.chips{display:flex;gap:.5rem;flex-wrap:wrap;margin:0 0 1.2rem}
.chip{appearance:none;border:1px solid var(--g300);background:#fff;color:var(--g600);
font-family:var(--sans);font-weight:600;font-size:.84rem;padding:.45rem .85rem;
border-radius:999px;cursor:pointer;transition:all .12s}
.chip:hover{border-color:var(--gold);color:var(--navy)}
.chip.active{background:var(--navy);border-color:var(--navy);color:#fff}
.card{display:block;border:1px solid var(--g200);border-radius:12px;padding:1.1rem 1.2rem;
margin-bottom:.75rem;text-decoration:none;color:inherit;background:#fff;transition:all .2s}
.card:hover{box-shadow:0 4px 6px rgba(0,0,0,.07),0 2px 4px rgba(0,0,0,.06);border-color:var(--g300)}
.card .cid{font-family:var(--mono);font-size:.76rem;color:var(--gold-deep)}
.card h3{font-family:var(--sans);color:var(--navy);font-size:1.125rem;margin:.15rem 0 .3rem}
.card p{font-size:.88rem;color:var(--g600);margin:.2rem 0 .6rem;line-height:1.5;
display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}
.card .row{display:flex;gap:.4rem;flex-wrap:wrap;align-items:center}
.count{color:var(--g500);font-size:.82rem;margin-left:auto;font-family:var(--mono)}
/* hf's list-page masthead (pages/tickers.html:77-82): flat navy, left-aligned,
   3rem 0, no gold rule -- identical to every other hf subpage band. */
.cat-hero{background:var(--navy);color:#fff;padding:3rem 0}
.cat-hero h1{color:#fff;margin:0 0 .5rem}
.cat-hero p{color:rgba(255,255,255,.7);font-size:1.1rem;margin:0}
[dir=rtl] .count{margin-left:0;margin-right:auto}
[dir=rtl] .card .row{flex-direction:row-reverse}
[dir=rtl] .card{text-align:right}
"""


def not_yet_served_note(records):
    """(count, sentence) for the pages marked not_yet_served (served count 0). The sentence is "" when there
    are none, so a site-wide claim that every source is downloadable stays true either way (re-review of #292)."""
    n = sum(1 for r in records if r.get("not_yet_served"))
    if not n:
        return 0, ""
    which = "1 more source is" if n == 1 else f"{n} more sources are"
    return n, (f" {which} licensed for re-hosting but not yet served: the API serves no series for "
               f"{'it' if n == 1 else 'them'} yet, so {'its page offers' if n == 1 else 'their pages offer'} "
               f"no download.")


def gate_site_claims(html, n_nys, pairs):
    """Swap each site-wide claim that every source is downloadable for its not-yet-served wording. With no
    not_yet_served source the page is returned unchanged, byte for byte (re-review r3 of #292). Each claim
    must occur exactly once, so a template edit that drops or doubles one stops the build here."""
    if not n_nys:
        return html
    for old, new in pairs:
        if html.count(old) != 1:
            raise RuntimeError(f"gen_site: site-wide claim found {html.count(old)} times, expected 1: {old[:70]!r}")
        html = html.replace(old, new)
    return html


def index_nys_claims(n_nys, nys_note):
    """(main wording, wording when n_nys > 0) for every claim on index.html that all sources are served."""
    are = "1 listed source is" if n_nys == 1 else f"{n_nys} listed sources are"
    its = "its page says" if n_nys == 1 else "their pages say"
    return [
        ("<p>Everything in the library is real, downloadable data — if we can’t host a source, we don’t list it.</p>",
         f"<p>Everything in the library is real data licensed for re-hosting — if we can’t host a source, we don’t "
         f"list it. {are} not yet served: {its} so and offer no download.</p>"),
        ("<!-- ── Every source is fully hosted ── -->", "<!-- ── Sources licensed for re-hosting ── -->"),
        ('<h2 class="section-title">Every source, fully hosted</h2>',
         '<h2 class="section-title">Every source licensed for re-hosting</h2>'),
        ("<p>Every dataset here is served from our store",
         "<p>Each of these datasets is served from our store"),
        ('Licensed for re-hosting, with <a href="api.html#clients">Python and R examples</a>.</p>',
         'Licensed for re-hosting, with <a href="api.html#clients">Python and R examples</a>.' + esc(nys_note) + "</p>"),
        ("we simply don't list it — no dead-end pages, no teasers. The moment a publisher grants permission, its "
         "data appears here as a full download.</p>",
         "we simply don't list it — no teasers. A listed source that the API does not serve yet is marked “not yet "
         "served” on its page and offers no download; once it is served, its page offers the full download.</p>"),
    ]


CATALOG_NYS_CLAIMS = [
    ("// access-tier filter removed — every source is redistributed/hosted",
     "// access-tier filter removed — every source is licensed for re-hosting"),
]

DOCS_NYS_CLAIMS = [
    ("Sources whose licenses forbid re-hosting are not listed at all — we never catalog a dead-end we can't "
     "actually serve.",
     "Sources whose licenses forbid re-hosting are not listed at all. A source we may re-host but do not serve "
     "yet is marked “not yet served” on its page."),
]


def render_index(records, generated):
    n_total = len(records)
    n_nys, nys_note = not_yet_served_note(records)
    n_open = sum(1 for r in records if r["reservable"] and not r.get("not_yet_served"))
    n_meta = n_total - n_open
    n_series_total = sum(r.get("n_series", 0) or 0 for r in records)
    n_active = sum(1 for r in records if (r.get("n_series", 0) or 0) > 0)

    # Index JSON-LD: DataCatalog + Organization + WebSite + FAQPage (mirrors the
    # hfdatalibrary.com landing page's structured-data graph).
    faq_pairs = [
        ("Is the data really free?",
         "Yes. Browsing, metadata, and the catalog need no account. Data downloads "
         "use a free API key — no subscription, no paywall. One free ElkassabgiData "
         "account works across the whole family, including hfdatalibrary.com."),
        ("What does the library cover?",
         f"{n_total} economic and financial data sources — national statistics, "
         "central banks, international organizations, trade, development, energy, "
         "and research datasets — indexed in one namespace with billions of "
         "individual series (live counts are measured on the data store and shown "
         "on this page)."),
        ("How are licenses handled?",
         "Every series carries its source's license and attribution requirements. "
         "We only list sources whose license permits re-hosting; anything we can't "
         "redistribute isn't catalogued at all — never silently served."),
        ("How do I cite a series?",
         "Every series file names its producer and license (the "
         "original statistical agency first, the library second). Add the date of "
         "your download, and keep the file: publishers revise their data, and "
         "the library serves the current version."),
        ("Is there an API?",
         "Yes — a free REST API for search, metadata, series CSV, and bundle "
         "manifests, plus an MCP server that lets AI assistants query the library "
         "directly with licenses and citations attached."),
        ("Which languages are supported?",
         "Six (English, Arabic, Spanish, French, Russian, Chinese) using only the "
         "sources' official translations — titles are never machine-translated."),
    ]
    catalog_ld = {
        "@context": "https://schema.org/",
        "@graph": [
            {
                "@type": "DataCatalog",
                "@id": f"{SITE_BASE}/#catalog",
                "name": SITE_NAME,
                "url": site_url("catalog.html"),
                "description": (
                    f"Searchable catalog of {n_total} economic and financial data sources "
                    "with license, provenance, and machine-readable Dataset + Croissant metadata."
                ),
                "publisher": PUBLISHER,
                # Permanent citable DOI (Zenodo) — lets Google Dataset Search and
                # scholarly indexers tie the catalog to its citation. Only emitted
                # once ZENODO_DOI is set.
                **({"identifier": f"https://doi.org/{ZENODO_DOI}",
                    "sameAs": f"https://doi.org/{ZENODO_DOI}"} if ZENODO_DOI else {}),
            },
            {
                "@type": "Organization",
                "@id": f"{SITE_BASE}/#org",
                "name": SITE_NAME,
                "url": f"{SITE_BASE}/",
                "founder": {
                    "@type": "Person",
                    "name": "Ahmed Elkassabgi",
                    "identifier": "https://orcid.org/0000-0002-5926-7493",
                    "affiliation": {"@type": "Organization",
                                    "name": "University of Central Arkansas"},
                },
                "parentOrganization": {
                    "@type": "Organization",
                    "name": "ElkassabgiData",
                    "url": "https://elkassabgidata.com/",
                },
                "sameAs": ["https://orcid.org/0000-0002-5926-7493"],
            },
            {
                "@type": "WebSite",
                "@id": f"{SITE_BASE}/#website",
                "name": SITE_NAME,
                "url": f"{SITE_BASE}/",
                "inLanguage": "en",
                "publisher": {"@id": f"{SITE_BASE}/#org"},
            },
            {
                "@type": "FAQPage",
                "@id": f"{SITE_BASE}/#faq",
                "mainEntity": [
                    {"@type": "Question", "name": q,
                     "acceptedAnswer": {"@type": "Answer", "text": a}}
                    for q, a in faq_pairs
                ],
            },
        ],
    }

    head = render_head(
        # Formal/official title = the Zenodo DOI title (10.5281/zenodo.21405120) so the
        # <title> tag, search results, and the citation record agree. The visible brand
        # LABEL stays SITE_NAME "Econ Data Library" (nav + per-page titles) — cf. HF /
        # High-Frequency, IHOP / International House of Pancakes.
        title="Economic Data Library: Free Economic and Financial Data",
        meta_desc=f"Free, research-grade economic & financial data: {n_total} sources in one namespace, with licenses, provenance, and producer-first citations on every series.",
        canonical=site_url("index.html"),  # the bare origin; /index.html 308s to it
        css=PAGE_CSS
        + """
/* ── HF-landing replica (mirrors hfdatalibrary.com css/style.css) ── */
.hero{background:linear-gradient(135deg,var(--navy) 0%,var(--navy-light) 100%);
color:#fff;padding:6rem 0 5rem;text-align:center}
.hero h1{font-family:var(--serif);color:#fff;font-size:3rem;margin-bottom:.5rem}
.hero h1 span{color:var(--gold)}
.hero .subtitle{font-size:1.25rem;color:rgba(255,255,255,.75);max-width:700px;margin:0 auto 2.5rem;font-weight:400}
.hero-note{font-size:.78rem;color:rgba(255,255,255,.5);margin-top:2rem}
/* the boxed Observations cell holds a 14-character count; widening its track is
   what lets the number stay at the canonical 2rem instead of being shrunk. */
.stats-bar{display:grid;grid-template-columns:1fr 1.4fr 1fr 1fr;gap:1.5rem;max-width:900px;margin:0 auto 3rem}
.stat-item{text-align:center}
.stat-item.hl{background:rgba(255,255,255,.08);border:1px solid rgba(255,255,255,.12);
border-radius:12px;padding:1.25rem 1rem;box-shadow:0 4px 20px rgba(0,0,0,.3);margin-top:-1.3125rem}
.stat-number{font-family:var(--mono);font-size:2rem;font-weight:700;color:var(--gold);display:block}
.stat-label{font-size:.85rem;color:rgba(255,255,255,.6);text-transform:uppercase;letter-spacing:.05em}
.feature-row{display:grid;grid-template-columns:1fr 1fr;gap:4rem;align-items:center}
/* without this the code panel sets a ~530px minimum and blows out the mobile track */
.feature-row > *{min-width:0}
.feature-text h2{font-family:var(--serif);color:var(--navy);font-size:1.875rem;margin:0 0 .75rem;border:none;padding:0}
.feature-text p{color:var(--g600);margin-bottom:1rem}
.feature-visual{background:var(--g50);border:1px solid var(--g200);border-radius:12px;padding:2rem}
.feature-visual pre{margin:0;font-size:.82rem}
.grid-3{display:grid;grid-template-columns:repeat(3,1fr);gap:1.5rem}
@media (max-width:768px){
.stats-bar{grid-template-columns:repeat(2,1fr);gap:1rem}
.stat-number{font-size:1.5rem}
.grid-3{grid-template-columns:1fr}
.feature-row{grid-template-columns:1fr;gap:2rem}
.hero h1{font-size:2rem}
.hero .sub,.hero p{font-size:1rem}
pre,code{max-width:100%;overflow-x:auto;word-break:break-word}
.acard,.tile-link{min-width:0}
}

.acard{background:#fff;border:1px solid var(--g200);border-radius:12px;padding:2rem;transition:all .2s}
.acard:hover{box-shadow:0 4px 6px rgba(0,0,0,.07),0 2px 4px rgba(0,0,0,.06);border-color:var(--g300)}
.acard .card-icon{width:48px;height:48px;background:var(--blue-pale);border-radius:10px;
display:flex;align-items:center;justify-content:center;font-size:1.5rem;margin-bottom:1rem}
.acard h3{font-family:var(--sans);color:var(--navy);font-size:1.125rem;margin-bottom:.75rem}
.acard p{color:var(--g600);font-size:.95rem;margin-bottom:0}
.section-title{font-family:var(--serif);color:var(--navy);font-size:1.875rem;text-align:center;
margin:0 0 2.5rem;border:none;padding:0}
.section-sub{text-align:center;color:var(--g500);margin-bottom:2.5rem}
.comparison-highlight{background:var(--blue-pale)!important}
.comparison-check{color:var(--green);font-weight:700}
.comparison-x{color:var(--g300)}
.faq-item{margin-bottom:1.5rem}
/* catalog search section (existing machinery) */
.controls{display:flex;gap:.75rem;flex-wrap:wrap;margin:0 0 1.2rem}
.controls input,.controls select{padding:.7rem .9rem;border:1px solid var(--g300);
border-radius:10px;font-size:.95rem;font-family:var(--sans);background:#fff}
.controls input{flex:1;min-width:240px}
.controls input:focus,.controls select:focus{outline:none;border-color:var(--blue);
box-shadow:0 0 0 3px var(--blue-pale)}
.card{display:block;border:1px solid var(--g200);border-radius:12px;padding:1.1rem 1.2rem;
margin-bottom:.75rem;text-decoration:none;color:inherit;background:#fff;transition:all .2s}
.card:hover{box-shadow:0 4px 6px rgba(0,0,0,.07),0 2px 4px rgba(0,0,0,.06);border-color:var(--g300)}
.card .cid{font-family:var(--mono);font-size:.76rem;color:var(--gold-deep)}
.card h3{font-family:var(--sans);color:var(--navy);font-size:1.125rem;margin:.15rem 0 .3rem}
.card p{font-size:.88rem;color:var(--g600);margin:.2rem 0 .6rem;line-height:1.5;
display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}
.card .row{display:flex;gap:.4rem;flex-wrap:wrap;align-items:center}
.count{color:var(--g500);font-size:.82rem;margin-left:auto;font-family:var(--mono)}
[dir=rtl] .count{margin-left:0;margin-right:auto}
[dir=rtl] .card .row{flex-direction:row-reverse}
[dir=rtl] .hero,[dir=rtl] .card{text-align:right}
/* pillar tiles are links into catalog.html */
a.tile-link{display:block;text-decoration:none;color:inherit}
a.tile-link:hover{box-shadow:0 4px 6px rgba(0,0,0,.07),0 2px 4px rgba(0,0,0,.06);border-color:var(--g300)}
a.tile-link .tile-go{display:inline-block;margin-top:.9rem;color:var(--blue);font-weight:600;font-size:.86rem}
""",
        jsonld=jsonld_script(catalog_ld),
    )

    tpl = (
        head
        + """
<!-- ── Hero (hfdatalibrary.com landing structure) ── -->
<div role="status" style="background:linear-gradient(90deg,#d4a843,#e8c368);color:#14203a;text-align:center;padding:1rem 1.2rem;font-size:1.08rem;font-weight:600;line-height:1.5;border-bottom:4px solid #14203a;letter-spacing:.01em">&#128679; <strong>Under Construction</strong> &mdash; the Econ Data Library is being finalized. Datasets and their licensing are still being verified and may change. <strong>Automated updates are being wired database by database</strong>: a source joins the daily refresh only once its updater has been built and proven against the publisher. Until then its data is the verified initial load, not pretended current &mdash; the <a href="status.html" style="color:#14203a;text-decoration:underline">Source Status board</a> says which is which, per database, live.</div>
<section class="hero">
  <div class="container">
    <h1>Economic Data Library: Free <span>Economic &amp; Financial</span> Data</h1>
    <p class="subtitle">Free, research-grade macro &amp; financial data — one namespace over the world's statistical sources. Every series carries its license, provenance, and producer-first citation. One id for each series, documented sources, <strong>continuously updated</strong>.</p>

    <div class="stats-bar">
      <div class="stat-item">
        <span class="stat-number" id="live-series">&mdash;</span>
        <span class="stat-label">Individual Series</span>
      </div>
      <div class="stat-item hl">
        <span class="stat-number" id="obs-counter">&mdash;</span>
        <span class="stat-label">Observations</span>
      </div>
      <div class="stat-item">
        <span class="stat-number">__YEARS__</span>
        <span class="stat-label">Years of History</span>
      </div>
      <div class="stat-item">
        <span class="stat-number">__N__</span>
        <span class="stat-label">Sources</span>
      </div>
    </div>

    <div class="btn-group">
      <a href="download.html" class="btn btn-primary">Download Data</a>
      <a href="docs.html" class="btn btn-outline">Read the Docs</a>
      <a href="api.html" class="btn btn-outline">API Access</a><a class="btn btn-outline" href="mcp.html">AI &amp; MCP</a>
    </div>
    <p class="hero-note">Series and observation counts are measured on our data store (as of <span id="live-asof">&mdash;</span>) — never estimated, never hardcoded. Years of history: the earliest catalogued series (Maddison Project / GGDC) begin in year 1&nbsp;CE.</p>
    <p class="hero-note" id="stats-recalc" style="display:none; color:var(--gold); font-weight:600;"></p>
  </div>
</section>

<!-- ── What This Is ── -->
<section class="section">
  <div class="container">
    <div class="feature-row">
      <div class="feature-text">
        <h2>What is this?</h2>
        <p>A single, citable library over __N__ economic and financial data sources — national statistical offices, central banks, international organizations, trade, development, energy, and research datasets.</p>
        <p>Every series lives in one namespace (<code>source:series:geography</code>), resolves over a free REST API, and ships with its license, attribution requirements, and a producer-first citation. Publishers revise their data, so keep the file that you used in a paper.</p>
        <p>Everything in the library is real, downloadable data — if we can’t host a source, we don’t list it.</p>
        <p>No subscription. No paywall. One free key for the whole ElkassabgiData family, including <a href="https://hfdatalibrary.com">HF Data Library</a> and <a href="https://ipdatalibrary.com">IP Data Library</a>.</p>
      </div>
      <div class="feature-visual">
        <pre><code># Python — any series in a few lines
import io, requests, pandas as pd

API = "https://econdl-api.elkassabgi.workers.dev"
r = requests.get(
    f"{API}/v1/series/worldbank:NY.GDP.MKTP.CD:USA.csv",
    params={"raw": 1},
    headers={"X-API-Key": "YOUR_FREE_KEY"})
r.raise_for_status()
df = pd.read_csv(io.StringIO(r.text), parse_dates=["obs_date"])

# -> columns series_id, obs_date, value</code></pre>
      </div>
    </div>
  </div>
</section>

<!-- ── Every source is fully hosted ── -->
<section class="section section-alt">
  <div class="container">
    <h2 class="section-title">Every source, fully hosted</h2>
    <div style="max-width:680px;margin:0 auto">
      <div class="acard" style="border-left:4px solid var(--green)">
        <span class="badge open" style="margin-bottom:.5rem;display:inline-block">Redistributed</span>
        <h3>__NOPEN__ sources — all real, all downloadable</h3>
        <p>Every dataset here is served from our store as citation-headed CSV, over the free REST API, and listed in bundle manifests — with license and attribution attached to every series. Licensed for re-hosting, with <a href="api.html#clients">Python and R examples</a>.</p>
        <p style="margin-top:.5rem"><strong>Best for:</strong> direct downloads, multi-series research projects, API pipelines.</p>
      </div>
    </div>
    <p style="text-align:center;margin-top:2rem;color:var(--g500);font-size:.9rem;max-width:700px;margin-left:auto;margin-right:auto">If a source's license doesn't permit re-hosting, we simply don't list it — no dead-end pages, no teasers. The moment a publisher grants permission, its data appears here as a full download.</p>
  </div>
</section>

<!-- ── Coverage (hf '25 academic variables' parallel) ── -->
<section class="section">
  <div class="container">
    <h2 class="section-title" style="margin-bottom:.5rem">What the library covers</h2>
    <p class="section-sub">__N__ sources across the pillars of empirical economics and finance — click a pillar to browse its sources.</p>
    <div class="grid-3">
      <a class="acard tile-link" href="catalog.html?pillar=macro"><div class="card-icon">&#128200;</div><h3>Macro &amp; National Accounts</h3><p>GDP, employment, production — national statistical offices (ABS, INSEE, ISTAT, StatCan, Eurostat) and the IMF/World Bank.</p><span class="tile-go">Browse sources &rarr;</span></a>
      <a class="acard tile-link" href="catalog.html?pillar=money"><div class="card-icon">&#128176;</div><h3>Prices, Money &amp; Central Banks</h3><p>Inflation, interest rates, FX — ECB, Fed Board, BIS, Bundesbank, and dozens of national central banks.</p><span class="tile-go">Browse sources &rarr;</span></a>
      <a class="acard tile-link" href="catalog.html?pillar=trade"><div class="card-icon">&#128674;</div><h3>Trade &amp; Development</h3><p>Bilateral trade (CEPII BACI), tariffs, development indicators (World Bank WDI, UN SDG, UNDP HDR).</p><span class="tile-go">Browse sources &rarr;</span></a>
      <a class="acard tile-link" href="catalog.html?pillar=energy"><div class="card-icon">&#9889;</div><h3>Energy &amp; Environment</h3><p>EIA, Ember, Global Carbon Budget, NASA GISS — production, prices, emissions, climate.</p><span class="tile-go">Browse sources &rarr;</span></a>
      <a class="acard tile-link" href="catalog.html?pillar=society"><div class="card-icon">&#127963;</div><h3>Institutions &amp; Society</h3><p>Governance (WGI, V-Dem), conflict (UCDP), inequality (WID, SWIID), well-being (WHR).</p><span class="tile-go">Browse sources &rarr;</span></a>
      <a class="acard tile-link" href="catalog.html?pillar=research"><div class="card-icon">&#128218;</div><h3>Research Datasets</h3><p>Maddison Project (year 1 CE onward), Penn World Table, Barro-Lee, and more.</p><span class="tile-go">Browse sources &rarr;</span></a>
    </div>
    <p style="text-align:center;margin-top:2.5rem"><a href="catalog.html" class="btn btn-primary" style="font-size:1.05rem;padding:.85rem 2.2rem">Browse the full catalog &rarr;</a></p>
  </div>
</section>

<!-- ── How to Access ── -->
<section class="section section-alt">
  <div class="container">
    <h2 class="section-title">Multiple ways to access the data</h2>
    <div class="grid-3">
      <div class="acard">
        <div class="card-icon">&#8681;</div>
        <h3>Browser Download</h3>
        <p>Search the catalog, pick series, and download citation-headed CSVs — individually or as a multi-series ZIP bundle built in your browser.</p>
        <a href="download.html" class="btn btn-primary" style="margin-top:1rem;">Browse Downloads</a>
      </div>
      <div class="acard">
        <div class="card-icon">{&thinsp;}</div>
        <h3>REST API</h3>
        <p>Programmatic search, metadata, series CSV, and bundle manifests. Free key. Python and R examples.</p>
        <a href="download.html#api" class="btn btn-primary" style="margin-top:1rem;">Get API Access</a>
      </div>
      <div class="acard">
        <div class="card-icon">&#129302;</div>
        <h3>MCP for AI Assistants</h3>
        <p>Let Claude or any MCP-capable assistant search and fetch series directly — with licenses, citations, and freshness attached to every answer.</p>
        <a href="mcp.html" class="btn btn-primary" style="margin-top:1rem;">MCP Server</a>
      </div>
    </div>
  </div>
</section>

<!-- ── Catalog CTA (the full grid lives on catalog.html) ── -->
<section class="section" id="catalog" style="padding:3.5rem 0">
  <div class="container-narrow" style="text-align:center">
    <h2 class="section-title" style="margin-bottom:.5rem">Browse the catalog</h2>
    <p class="section-sub" style="margin-bottom:1.5rem">All __N__ sources — searchable and filterable by pillar, region, topic, and access tier; series search in 6 languages.</p>
    <a href="catalog.html" class="btn btn-primary" style="font-size:1.05rem;padding:.85rem 2.2rem">Open the Data Catalog &rarr;</a>
  </div>
</section>

<!-- ── Comparison ── -->
<section class="section section-alt">
  <div class="container">
    <h2 class="section-title">How this compares</h2>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Feature</th>
            <th class="comparison-highlight">Econ Data Library</th>
            <th>Bloomberg</th>
          </tr>
        </thead>
        <tbody>
          <tr>
            <td><strong>Price</strong></td>
            <td class="comparison-highlight"><strong>Free</strong></td>
            <td>$25,000+/yr</td>
          </tr>
          <tr>
            <td><strong>Individual series</strong></td>
            <td class="comparison-highlight"><strong id="cmp-series">billions</strong></td>
            <td>Terminal-gated</td>
          </tr>
          <tr>
            <td><strong>License on every series</strong></td>
            <td class="comparison-highlight"><span class="comparison-check">Yes</span></td>
            <td>Proprietary</td>
          </tr>
          <tr>
            <td><strong>Producer-first citations</strong></td>
            <td class="comparison-highlight"><span class="comparison-check">Every series</span></td>
            <td><span class="comparison-x">No</span></td>
          </tr>
          <tr>
            <td><strong>AI/MCP access</strong></td>
            <td class="comparison-highlight"><span class="comparison-check">Built-in</span></td>
            <td>Paid add-on</td>
          </tr>
          <tr>
            <td><strong>Machine-readable metadata</strong></td>
            <td class="comparison-highlight"><span class="comparison-check">Dataset + Croissant</span></td>
            <td><span class="comparison-x">No</span></td>
          </tr>
          <tr>
            <td><strong>Multilingual search</strong></td>
            <td class="comparison-highlight"><span class="comparison-check">6 languages</span></td>
            <td>Multiple</td>
          </tr>
          <tr>
            <td><strong>Update transparency</strong></td>
            <td class="comparison-highlight"><span class="comparison-check">Public status board</span></td>
            <td><span class="comparison-x">Opaque</span></td>
          </tr>
        </tbody>
      </table>
    </div>
    <p style="text-align:center;color:var(--g500);font-size:.85rem">Series counts are approximate for third parties (their own published figures); ours is measured live on the data store.</p>
  </div>
</section>

<!-- ── FAQ ── -->
<section class="section">
  <div class="container-narrow">
    <h2 class="section-title">Frequently asked questions</h2>
    __FAQ__
  </div>
</section>

<script>
const API="https://econdl-api.elkassabgi.workers.dev";
// Animated counter (ported from hfdatalibrary.com js/site.js): counts up over
// ~2s, then shows the FULL written-out number with the billions label beneath.
// Floor, never round up - reported counts must never overstate the store.
function animateCounter(el, target) {
  var duration = 2000, startTime = null;
  function step(ts) {
    if (!startTime) startTime = ts;
    var progress = Math.min((ts - startTime) / duration, 1);
    var eased = 1 - Math.pow(1 - progress, 3);
    el.textContent = Math.floor(eased * target).toLocaleString();
    if (progress < 1) { requestAnimationFrame(step); }
    else {
      var billions = (Math.floor(target / 1e8) / 10).toFixed(1) + "+ Billion";
      el.style.lineHeight = "1.1";
      el.innerHTML = target.toLocaleString() +
        '<br><span style="font-size:0.45em; opacity:0.7; line-height:1;">(' + billions + ")</span>";
    }
  }
  requestAnimationFrame(step);
}
// Live headline counts from /v1/stats - never hardcoded in the page.
// Bucketed by the HOUR, not by the millisecond. /v1/stats is edge-cached for six hours
// (s-maxage=21600) because an uncached version of this endpoint once read 267M rows/day
// from D1 - so a per-load cache-buster would bring that read load back. An hourly
// bucket bounds staleness to one hour with at most 24 cache entries per day,
// which matters when the payload carries a "being recalculated" notice that should not
// take most of a day to appear or to disappear.
var STATS_URL = API + "/v1/stats?h=" + Math.floor(Date.now() / 3600000);
fetch(STATS_URL).then(function (r) { return r.json(); }).then(function (d) {
  function fmtB(n) { if (n < 1e9) return Number(n).toLocaleString(); var s = (Math.floor(n / 1e8) / 10).toFixed(1); if (s.slice(-2) === ".0") s = s.slice(0, -2); return s + "B+"; }
  if (d.individual_series) document.getElementById("live-series").textContent = fmtB(d.individual_series);
  if (d.observations) animateCounter(document.getElementById("obs-counter"), d.observations);
  if (d.as_of) document.getElementById("live-asof").textContent = d.as_of;
  if (d.individual_series) { var c = document.getElementById("cmp-series"); if (c) c.textContent = fmtB(d.individual_series); }
  // Say plainly, beside the numbers, when they are under recalculation. Driven by the
  // endpoint, so the notice appears and disappears with the data rather than needing a site
  // redeploy - and so it cannot outlive the condition it describes.
  if (d.recalculating) {
    var rc = document.getElementById("stats-recalc");
    if (rc) {
      rc.textContent = d.recalculating_note ||
        "These headline totals are being recalculated and may change.";
      rc.style.display = "";
    }
  }
}).catch(function () {});
</script>
</body></html>
"""
    )
    faq_html = "\n".join(
        f'<div class="faq-item"><h3>{esc(q)}</h3><p>{esc(a)}</p></div>'
        for q, a in faq_pairs
    )
    # Headline stats are NOT baked in (owner rule: no stale hardcoded counts).
    # The page fetches /v1/stats live; the worker serves R2 _aqueduct/stats.json,
    # refreshed by each census run.
    years = _earliest_data_year()
    return gate_site_claims((
        tpl
        .replace("__FAQ__", faq_html)
        .replace("__YEARS__", f"{years:,}+" if years else "&mdash;")
        .replace("__NSERIES__", f"{n_series_total/1e6:.2f}M" if n_series_total >= 1e6 else f"{n_series_total:,}")
        .replace("__NACTIVE__", str(n_active))
        .replace("__N__", str(n_total))
        .replace("__NOPEN__", str(n_open))
        .replace("__NMETA__", str(n_meta))
        .replace("__GEN__", generated or TODAY)
    ), n_nys, index_nys_claims(n_nys, nys_note))


def render_catalog(records, generated):
    """The full, filterable source catalog (moved off the homepage).

    Filters: free-text search, the six homepage pillars (chips, deep-linkable
    via ?pillar=), topic (the per-source category tags), region, access tier
    (redistributed vs metadata-only); sorts: name / most series / recently
    updated. Non-English languages switch to the live multilingual series
    search against the API, unchanged from the old homepage behavior.
    """
    idx = _catalog_idx(records)
    data = _idx_json(idx)
    n_total = len(records)
    n_nys, _ = not_yet_served_note(records)
    n_open = sum(1 for r in records if r["reservable"] and not r.get("not_yet_served"))
    n_meta = n_total - n_open
    n_lead = (f"{n_total} sources, all downloadable" if not n_nys else
              f"{n_total} sources, {n_open} downloadable now and {n_nys} not yet served")

    catalog_ld = {
        "@context": "https://schema.org/",
        "@type": "DataCatalog",
        "@id": f"{SITE_BASE}/#catalog",
        "name": SITE_NAME,
        "url": site_url("catalog.html"),
        "description": (
            f"Searchable catalog of {n_total} economic and financial data sources "
            "with license, provenance, and machine-readable Dataset + Croissant metadata."
        ),
        "publisher": PUBLISHER,
    }

    chips = '<button class="chip active" data-pillar="">All pillars</button>' + "".join(
        f'<button class="chip" data-pillar="{slug}">{icon} {label}</button>'
        for slug, icon, label in PILLARS
    )
    region_opts = '<option value="">All regions</option>' + "".join(
        f'<option value="{esc(x)}">{esc(x)}</option>' for x in REGIONS
    )

    head = render_head(
        title=f"Data Catalog — {SITE_NAME}",
        meta_desc=(
            f"Browse all {n_total} economic & financial data sources — filter by "
            "pillar, region, topic, and access tier; search series in 6 languages."
        ),
        canonical=site_url("catalog.html"),
        css=PAGE_CSS + CATALOG_UI_CSS,
        jsonld=jsonld_script(catalog_ld),
    )

    body = (
        head
        + """
<section class="cat-hero">
  <div class="container">
    <h1>Data Catalog</h1>
    <p>__NLEAD__ &middot; search datasets in English, or series in 6 languages via the live API</p>
  </div>
</section>
<div class="wrapc">
  <div class="controls">
    <input id="q" placeholder="Search by name, id, license, topic…" oninput="render()">
    <select id="lang" onchange="onLang()" title="Search series in another language" aria-label="Language">
      <option value="en">English</option>
      <option value="ar">العربية</option>
      <option value="es">Español</option>
      <option value="fr">Français</option>
      <option value="ru">Русский</option>
      <option value="zh">中文</option>
    </select>
  </div>
  <div class="chips" id="chips">__CHIPS__</div>
  <div class="controls" id="fine">
    <select id="topic" onchange="render()"><option value="">All topics</option></select>
    <select id="region" onchange="render()">__REGIONS__</select>
    <select id="sort" onchange="render()">
      <option value="name">Sort: Name A&ndash;Z</option>
      <option value="series">Sort: Most series</option>
      <option value="updated">Sort: Recently updated</option>
    </select>
  </div>
  <div class="count" id="count"></div>
  <div id="results"></div>
</div>
<script>
const IDX=__DATA__;
const API="https://econdl-api.elkassabgi.workers.dev";
let PILLAR='';
function esc(s){return (s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}
function curLang(){return document.getElementById('lang').value;}
function onLang(){
 const L=curLang(), ar=(L==='ar');
 document.documentElement.dir=ar?'rtl':'ltr';
 document.documentElement.lang=L;
 // pillar/topic/region/access/sort are dataset facets; the multilingual mode
 // searches individual series live, so hide them there.
 document.getElementById('fine').style.display=(L==='en')?'':'none';
 document.getElementById('chips').style.display=(L==='en')?'':'none';
 document.getElementById('q').placeholder=(L==='en')
  ?'Search by name, id, license, topic…':'Search series in this language…';
 render();
}
document.querySelectorAll('.chip').forEach(function(c){c.addEventListener('click',function(){
 document.querySelectorAll('.chip').forEach(function(x){x.classList.remove('active')});
 c.classList.add('active');PILLAR=c.getAttribute('data-pillar');render();
});});
(function(){ // populate the topic dropdown from the per-source category tags
 const seen={};IDX.forEach(function(r){(r.cats||[]).forEach(function(c){seen[c]=1})});
 const sel=document.getElementById('topic');
 Object.keys(seen).sort().forEach(function(c){
  const o=document.createElement('option');o.value=c;o.textContent=c;sel.appendChild(o);});
})();
function render(){
 if(curLang()!=='en'){clearTimeout(render._t);render._t=setTimeout(renderApi,400);return;}
 renderLocal();
}
function renderLocal(){
 const q=document.getElementById('q').value.toLowerCase().trim();
 const f='';  // access-tier filter removed — every source is redistributed/hosted
 const topic=document.getElementById('topic').value;
 const region=document.getElementById('region').value;
 const sort=document.getElementById('sort').value;
 let rows=IDX.filter(r=>{
  if(PILLAR&&r.pillar!==PILLAR)return false;
  if(f==='open'&&!r.reservable)return false;
  if(f==='meta'&&r.reservable)return false;
  if(topic&&!(r.cats||[]).includes(topic))return false;
  if(region&&r.region!==region)return false;
  if(q){const h=(r.id+' '+r.name+' '+r.license+' '+(r.cats||[]).join(' ')).toLowerCase();
   if(!h.includes(q))return false;}
  return true;});
 if(sort==='series'){rows.sort((a,b)=>(b.n_series||0)-(a.n_series||0));}
 else if(sort==='updated'){rows.sort((a,b)=>(b.updated||'').localeCompare(a.updated||''));}
 else{rows.sort((a,b)=>a.name.localeCompare(b.name));}
 // Name the active filters next to the count — filters combine (AND), and an
 // unnamed combination reads as "the filter is broken" when it yields 0.
 const parts=[];
 if(PILLAR){const c=document.querySelector('.chip[data-pillar="'+PILLAR+'"]');
  if(c)parts.push('Pillar: '+c.textContent.replace(/^[^ ]+ /,''));}
 if(topic)parts.push('Topic: '+topic);
 if(region)parts.push('Region: '+region);
 if(f)parts.push('Redistributed only');
 if(q)parts.push('Search: “'+q+'”');
 const desc=parts.join(' · ');
 document.getElementById('count').textContent=rows.length+' of '+IDX.length+' datasets'+(desc?' — '+desc:'');
 const out=rows.map(r=>{
  const badge=r.not_yet_served?'<span class="badge meta">not yet served</span>':'<span class="badge open">redistributed</span>';
  const cats=(r.cats||[]).slice(0,4).map(c=>'<span class="badge cat">'+esc(c)+'</span>').join('');
  const ser=r.n_series?'<span class="count">'+r.n_series.toLocaleString()+' series</span>':(r.not_yet_served?'<span class="count">not yet served</span>':'');
  return '<a class="card" href="'+r.page+'"><div class="cid">'+esc(r.id)+'</div>'+
   '<h3>'+esc(r.name)+'</h3>'+
   (r.desc?'<p>'+esc(r.desc)+'</p>':'')+
   '<div class="row">'+badge+'<span class="badge lic">'+esc(r.license)+'</span>'+cats+' '+ser+'</div></a>';
 }).join('');
 document.getElementById('results').innerHTML=out||('<p style="color:#6b7280">No datasets match'+
  (desc?' the combined filters ('+esc(desc)+')':'')+'. '+
  '<a href="#" onclick="clearFilters();return false" style="font-weight:600">Clear all filters</a></p>');
}
function clearFilters(){
 PILLAR='';
 document.querySelectorAll('.chip').forEach(function(x){x.classList.remove('active')});
 document.querySelector('.chip[data-pillar=""]').classList.add('active');
 document.getElementById('q').value='';
 document.getElementById('topic').value='';
 document.getElementById('region').value='';
 document.getElementById('f').value='';
 render();
}
async function renderApi(){
 const L=curLang();
 const q=document.getElementById('q').value.trim();
 const cnt=document.getElementById('count');
 if(q&&[...q].length<(L==='zh'?2:3)){cnt.textContent='';document.getElementById('results').innerHTML='';return;}
 cnt.textContent='Searching…';
 try{
  const u=API+'/v1/catalog?lang='+encodeURIComponent(L)+'&limit=50'+(q?('&q='+encodeURIComponent(q)):'');
  const r=await fetch(u);
  if(!r.ok)throw new Error('http '+r.status);
  const d=await r.json();
  const rows=d.results||[];
  cnt.textContent=(d.total||rows.length).toLocaleString()+' series';
  const out=rows.map(s=>{
   const src=(s.series_id||'').split(':')[0];
   return '<a class="card" href="'+esc(src)+'.html"><div class="cid">'+esc(s.series_id)+'</div>'+
    '<h3>'+esc(s.title)+'</h3>'+
    '<div class="row"><span class="badge lic">'+esc(s.source)+'</span>'+
    (s.geography?'<span class="badge cat">'+esc(s.geography)+'</span>':'')+
    (s.frequency?'<span class="badge cat">'+esc(s.frequency)+'</span>':'')+'</div></a>';
  }).join('');
  document.getElementById('results').innerHTML=out||'<p style="color:#6b7280">No series match.</p>';
 }catch(e){
  cnt.textContent='';
  document.getElementById('results').innerHTML=
   '<p style="color:#6b7280">Live multilingual search is temporarily unavailable. Switch to English for the dataset catalog.</p>';
 }
}
// Deep links: catalog.html?pillar=macro (the homepage tiles), plus ?q= and ?f=.
(function(){
 const p=new URLSearchParams(location.search);
 const pl=p.get('pillar');
 if(pl){const c=document.querySelector('.chip[data-pillar="'+pl+'"]');
  if(c){document.querySelectorAll('.chip').forEach(function(x){x.classList.remove('active')});
   c.classList.add('active');PILLAR=pl;}}
 if(p.get('q'))document.getElementById('q').value=p.get('q');
 if(p.get('f'))document.getElementById('f').value=p.get('f');
})();
render();
</script>
</body></html>
"""
    )
    return gate_site_claims((
        body.replace("__DATA__", data)
        .replace("__CHIPS__", chips)
        .replace("__REGIONS__", region_opts)
        .replace("__NLEAD__", n_lead)
        .replace("__N__", str(n_total))
        .replace("__NOPEN__", str(n_open))
        .replace("__NMETA__", str(n_meta))
    ), n_nys, CATALOG_NYS_CLAIMS)


# Only what is genuinely page-local: <pre>, <table>, <code> and the headings all
# come from PAGE_CSS now (hf keeps exactly one spec for each, css/style.css:60-79
# and :270-289), which is what removed econ's four rival <pre> designs and its
# second table design.
_INFO_CSS = """
.wrap h2{margin-top:2rem}
.wrap table{margin:.8rem 0 1.2rem}
.wrap td{vertical-align:top}
"""


_LEAD_RE = re.compile(r'\s*<p class="lead">(.*?)</p>\s*', re.S)


def _info_page(title, meta_desc, page, body, og_type="website"):
    """One subpage shell: hf's navy masthead band, then the reading column.

    hfdatalibrary.com opens EVERY subpage with the same band (pages/docs.html:51-54)
    -- `background: var(--navy); color:#fff; padding: 3rem 0`, a white h1 and a
    rgba(255,255,255,.7) 1.1rem lead. econ used to render the h1 navy-on-white
    inside .wrap, which is why its subpages read as a different site. The page's
    own opening `<p class="lead">` becomes the band's subtitle (it is the same
    sentence, just promoted); pages without one fall back to their meta
    description, which is existing hand-written copy for that page.
    """
    head = render_head(
        title=f"{title} — {SITE_NAME}",
        meta_desc=meta_desc,
        canonical=site_url(page),  # /docs, not /docs.html (which 308-redirects)
        css=PAGE_CSS + _INFO_CSS,
        jsonld="",
        og_type=og_type,
    )
    m = _LEAD_RE.match(body)
    if m:
        lead, body = m.group(1), body[m.end():]
    else:
        lead = esc(meta_desc)
    return (head
            + '<section style="background: var(--navy); color: #fff; padding: 3rem 0;">\n'
            + '  <div class="container-narrow">\n'
            + f'    <h1 style="color:#fff; margin-bottom:0.5rem;">{title}</h1>\n'
            + f'    <p style="color: rgba(255,255,255,0.7); font-size:1.1rem; margin:0;">{lead}</p>\n'
            + '  </div>\n</section>\n'
            + f'<div class="wrap">\n{body}\n</div></body></html>')


def render_docs(records=()):
    # "its data is served" is true only for sources not marked not_yet_served: say so when there are any.
    n_nys, _ = not_yet_served_note(records)
    served = ("its data is served" if not n_nys else
              f"its data is served (except the {n_nys} marked “not yet served”, whose pages offer no "
              f"download until the API serves them)")
    body = """
<p class="lead">How the library works: one namespace, what a file contains, licensing, and a public update pipeline.</p>
<h2>The namespace</h2>
<p>Every series has a stable id of the form <code>source:series_key[:geography]</code> — for example <code>worldbank:NY.GDP.MKTP.CD:USA</code>. The id appears in every download and resolves over the API.</p>
<h2>What a CSV file contains</h2>
<p>A CSV has three columns: <code>series_id</code>, <code>obs_date</code> and <code>value</code>. Some catalog entries are a whole table of the publisher; then <code>series_id</code> tells the series of the table apart. A few sources keep the publisher's own columns.</p>
<p><code>obs_date</code> is one date that stands for the whole period. A source can use the first or the last day of the period: an annual value for 2020 can be dated 2020-01-01 or 2020-12-31. Before you merge two sources, convert the dates to years, quarters or months.</p>
<p>A file has a row only where there is a number. If a date is missing, there is no number for it in our copy: the publisher may have none, may withhold it, or may have published it after our last update. A date after today can be a projection, or a period that has not ended: an annual value for 2026 can have the date 2026-12-31.</p>
<h2>What is in the catalog</h2>
<p>Every source in the library has a license that permits re-hosting: __DOCSSERVED__ from our store as citation-headed CSV, over the API, and in bundles, with license and attribution attached to every series. Sources whose licenses forbid re-hosting are not listed at all — we never catalog a dead-end we can't actually serve. Nothing restricted is ever silently redistributed.</p>
<h2>Reproducibility</h2>
<p>The library serves the current version of each series. Publishers revise their data, so a later download can give different numbers. For a paper, keep the files that you used, with the date of the download, and put them in your replication package. A bundle manifest lists the exact series of a project; it does not store the data. Every CSV carries its license and producer in a comment header.</p>
<h2>The update pipeline</h2>
<p>Sources are refreshed by a cadence-aware pipeline (daily, weekly, monthly, annual — matching each publisher's own schedule). Freshness is never fabricated: a series' date advances only when observations were actually fetched, and failures surface on the public <a href="status.html">status board</a> rather than being hidden.</p>
<p>When a publisher ends, moves, re-codes or re-bases a dataset we carry, the change and what it means for our copy are recorded on the <a href="source_changes.html">Source Changes</a> page.</p>
<h2>Multilingual titles</h2>
<p>Series search is available in six languages (English, Arabic, Spanish, French, Russian, Chinese) using only the sources' official translations — titles are never machine-translated.</p>
<h2>One account, one family</h2>
<p>The free ElkassabgiData key works across the family — this library, <a href="https://hfdatalibrary.com">HF Data Library</a> (1-minute U.S. equity data) and <a href="https://ipdatalibrary.com">IP Data Library</a> (patent &amp; innovation measures). Get a key from the <a href="download.html">Download page</a>.</p>
"""
    body = gate_site_claims(body.replace("__DOCSSERVED__", served), n_nys, DOCS_NYS_CLAIMS)
    return _info_page("Documentation", "How Econ Data Library works: namespace, file format, dates, licensing, versions, update pipeline.", "docs.html", body)


def render_api():
    api = "https://econdl-api.elkassabgi.workers.dev"
    body = f"""
<p class="lead">A free REST API over the full catalog. Search and metadata need no key; data downloads use a free key (<code>X-API-Key</code> header, <code>Authorization: Bearer</code>, or <code>?api_key=</code>).</p>
<h2>Base URL</h2>
<pre>{api}</pre>
<h2>Endpoints</h2>
<div class="table-wrap">
<table>
<thead><tr><th>Endpoint</th><th>What it returns</th><th>Key</th></tr></thead>
<tbody>
<tr><td><code>GET /v1/catalog</code></td><td>Series search. Params: <code>q</code>, <code>source</code>, <code>limit</code>, <code>offset</code>, <code>lang</code> (en/ar/es/fr/ru/zh).</td><td>No</td></tr>
<tr><td><code>GET /v1/series/{{id}}.csv</code></td><td>A CSV with the columns <code>series_id,obs_date,value</code>, below a comment header with the license and the source. Params: <code>from</code>, <code>to</code>, <code>raw=1</code> (no comment header).</td><td>Yes</td></tr>
<tr><td><code>GET /v1/series/{{id}}.metadata.json</code></td><td>Full metadata: title, frequency, geography, unit, license (incl. commercial-use flag), attribution, coverage.</td><td>No</td></tr>
<tr><td><code>GET /v1/sources</code></td><td>Every source with license and freshness summary.</td><td>No</td></tr>
<tr><td><code>GET /v1/bundle</code></td><td>A manifest of several series (Frictionless data package): their download links, licenses and sources. It does not store the data. Params: <code>ids=</code> or <code>source=</code>, <code>snapshot=</code> (a date label). <code>source=</code> lists a source of up to 10,000 series; for a larger one, find the series with <code>/v1/catalog</code> and name them in <code>ids=</code>.</td><td>No</td></tr>
<tr><td><code>GET /v1/stats</code></td><td>Live store-measured counts (series, observations, as-of date).</td><td>No</td></tr>
<tr><td><code>GET /v1/last-updates</code></td><td>Per-source freshness board (the data behind <a href="status.html">Status</a>).</td><td>No</td></tr>
</tbody>
</table>
</div>
<p>Requests for series we are not licensed to redistribute return HTTP <code>451</code> with the publisher's link — see <a href="docs.html">Documentation</a>.</p>
<h2>Quick start</h2>
<pre># curl — one series as CSV
curl -H "X-API-Key: $KEY" \\
  "{api}/v1/series/worldbank:NY.GDP.MKTP.CD:USA.csv"

# Python
import io, requests, pandas as pd
r = requests.get("{api}/v1/series/worldbank:NY.GDP.MKTP.CD:USA.csv",
                 params={{"raw": 1}}, headers={{"X-API-Key": KEY}})
r.raise_for_status()
df = pd.read_csv(io.StringIO(r.text), parse_dates=["obs_date"])

# R
library(httr)
r &lt;- GET("{api}/v1/series/worldbank:NY.GDP.MKTP.CD:USA.csv",
         query = list(raw = 1), add_headers("X-API-Key" = KEY))
stop_for_status(r)
df &lt;- read.csv(text = content(r, "text", encoding = "UTF-8"))
df$obs_date &lt;- as.Date(df$obs_date)</pre>
<p>If a series id contains <code>#</code>, <code>|</code> or a space, encode it in the URL (<code>#</code> becomes <code>%23</code>): in Python <code>urllib.parse.quote(id, safe="")</code>, in R <code>URLencode(id, reserved = TRUE)</code>.</p>
<h2 id="clients">Python and R packages</h2>
<p>The library also has an <a href="https://github.com/elkassabgi/econdatalibrary/tree/main/clients/r">R package</a> and a <a href="https://github.com/elkassabgi/econdatalibrary/tree/main/clients/python">Python package</a>. They are on GitHub, not on CRAN or PyPI; each page tells you how to install it.</p>
<p>Get a free key on the <a href="download.html">Download page</a> — one key for the whole ElkassabgiData family.</p>
"""
    return _info_page("API Reference", "Free REST API for economic & financial time series: search, metadata, CSV, with Python and R examples.", "api.html", body)


def render_cite():
    body = """
<p class="lead">Citations here are <strong>producer-first</strong>: credit the original statistical agency before the library. Every series file names its producer and license.</p>
<h2>Citing a series</h2>
<p>The header of each CSV, and its <code>metadata.json</code>, name the original producer, the license and the series id. Credit the producer first, then the library, and add the date of your download. For example:</p>
<div class="citation-block"><button class="copy-btn" onclick="copyBlock(this)">Copy</button><p>World Bank ([year of access]). World Development Indicators (CC BY 4.0). GDP (current US$) - USA. Series worldbank:NY.GDP.MKTP.CD:USA, Econ Data Library, https://econdatalibrary.com. Downloaded [date].</p></div>
<h2>Citing the library</h2>
__LIB_CITATION__
<h2>Versions and replication</h2>
<p>The library serves the current version of each series, and publishers revise their data. Give the date of your download, and keep the files that you used in your replication package.</p>
"""
    # DOI-aware library citation: URL-only until ZENODO_DOI is minted, then the
    # permanent DOI becomes the canonical citation (same pattern as hf's cite page).
    if ZENODO_DOI:
        doi_url = f"https://doi.org/{ZENODO_DOI}"
        lib = f"""<div class="citation-block"><button class="copy-btn" onclick="copyBlock(this)">Copy</button><p>Elkassabgi, A. (2026). <em>Economic Data Library: Free Economic and Financial Data</em> (version 1.0) [Data set]. Zenodo. <a href="{doi_url}">{doi_url}</a></p></div>
<h2>BibTeX</h2>
<div class="citation-block"><button class="copy-btn" onclick="copyBlock(this)">Copy</button><pre><code>@dataset{{econdatalibrary,
  author    = {{Elkassabgi, Ahmed}},
  title     = {{{{Economic Data Library: Free Economic and Financial Data}}}},
  year      = {{2026}},
  version   = {{1.0}},
  publisher = {{Zenodo}},
  doi       = {{{ZENODO_DOI}}},
  url       = {{https://econdatalibrary.com}}
}}</code></pre></div>
<h2>Permanent DOI</h2>
<div class="citation-block"><button class="copy-btn" onclick="copyBlock(this)">Copy</button><p><a href="{doi_url}" style="font-family:var(--mono)">{ZENODO_DOI}</a></p></div>"""
    else:
        lib = """<div class="citation-block"><button class="copy-btn" onclick="copyBlock(this)">Copy</button><p>Elkassabgi, A. (2026). Economic Data Library: Free Economic and Financial Data. https://econdatalibrary.com</p></div>
<h2>BibTeX</h2>
<div class="citation-block"><button class="copy-btn" onclick="copyBlock(this)">Copy</button><pre><code>@misc{econdatalibrary,
  author = {Elkassabgi, Ahmed},
  title  = {Economic Data Library: Free Economic and Financial Data},
  year   = {2026},
  url    = {https://econdatalibrary.com}
}</code></pre></div>"""
    body = body.replace("__LIB_CITATION__", lib)
    body += """
<script>
function copyBlock(btn) {
  const block = btn.parentElement;
  const code = block.querySelector('pre code');
  const text = code ? code.innerText : block.querySelector('p').innerText;
  navigator.clipboard.writeText(text).then(() => {
    btn.textContent = 'Copied!';
    setTimeout(() => btn.textContent = 'Copy', 2000);
  });
}
</script>
"""
    return _info_page("How to Cite", "Producer-first citations for every series, plus how to cite the Econ Data Library itself.", "cite.html", body, og_type="article")


def render_contact():
    # Mirrors hfdatalibrary.com/pages/contact, adapted to econ (series ids and
    # source requests instead of tickers). Same family contact email.
    body = """
<div style="text-align:center;margin:1.2rem 0 2.2rem">
  <h2 style="border:none;margin:0 0 .3rem;font-size:1.45rem">Ahmed Elkassabgi</h2>
  <p style="color:var(--g500);margin:.1rem 0">Assistant Professor of Finance</p>
  <p style="color:var(--g500);margin:.1rem 0">University of Central Arkansas</p>
</div>
<div style="display:grid;grid-template-columns:1fr 1fr;gap:1.2rem;margin-bottom:2.2rem">
  <div style="border:1px solid var(--g200);border-radius:12px;padding:1.2rem;text-align:center">
    <b>Email</b><p style="margin:.4rem 0 0"><a href="mailto:admin@hfdatalibrary.com">admin@hfdatalibrary.com</a></p>
  </div>
  <div style="border:1px solid var(--g200);border-radius:12px;padding:1.2rem;text-align:center">
    <b>ORCID</b><p style="margin:.4rem 0 0"><a href="https://orcid.org/0000-0002-5926-7493">0000-0002-5926-7493</a></p>
  </div>
</div>
<h2>Reporting data issues</h2>
<p>If you find an error in the data &mdash; wrong values, missing observations, a bad unit or label &mdash; please email me with:</p>
<ul class="notes">
  <li>The series id (e.g. <code>worldbank:NY.GDP.MKTP.CD:USA</code>)</li>
  <li>Date(s) or observation(s) affected</li>
  <li>Description of the issue</li>
  <li>How you identified it (comparison source, expected value, etc.)</li>
</ul>
<p>Every reported issue is investigated against the original publisher's data.</p>
<h2>Requesting new sources or series</h2>
<p>If you need a source or series that isn't included, email me the source, what you need from it, and the research use &mdash; sources are added in batches as licensing permits.</p>
<h2>University of Central Arkansas</h2>
<p style="color:var(--g600)">College of Business<br>201 Donaghey Avenue<br>Conway, AR 72035<br>United States</p>
"""
    return _info_page("Contact",
                      "Contact Ahmed Elkassabgi about the Econ Data Library: questions, data issues, and source requests for free economic & financial time-series data.",
                      "contact.html", body)


SOURCE_CHANGES = os.path.join(HERE, "source_changes.yaml")
_CHANGE_STATUS = {"announced": "Announced", "in_effect": "In effect", "handled": "Handled"}
# Quotations in every common style (AR-437 A2): straight, curly and full-width double, low-9, curly single,
# guillemets, and straight single quotes. A single quote OPENS only at a word start and CLOSES only before a
# non-word character, so an apostrophe inside a word (O'Brien, publisher's) neither opens nor ends a quotation;
# an unclosed quotation counts to the end of the field (r2: each of those hid a 16-word quote). Known gap: a
# plural possessive (users') inside a single-quoted span still closes it early - review catches what this misses.
_QUOTE_RE = re.compile(
    r"[\"“„＂](.+?)(?:[\"”“＂]|$)"
    r"|(?<!\w)[‘‚](.+?)(?:’(?!\w)|$)"
    r"|[«‹](.+?)(?:[»›]|$)"
    r"|(?<!\w)'(.+?)(?:'(?!\w)|$)", re.S)
QUOTE_MAX_WORDS = 15


def load_source_changes(path=None, source_ids=None, denylisted=None):
    """The reviewed entries of catalog/source_changes.yaml, newest first. RAISES on any entry that breaks the
    file's rules, so a bad entry stops the build instead of publishing (docs/maintenance/SOURCE_NOTICES.md).
    `source_ids` / `denylisted` default to the registry and the worker's gate."""
    import yaml
    with open(path or SOURCE_CHANGES, encoding="utf-8") as fh:
        doc = yaml.safe_load(fh) or {}
    entries = doc.get("entries") or []
    if source_ids is None:
        with open(os.path.join(os.path.dirname(HERE), "updater", "registry.yaml"), encoding="utf-8") as fh:
            source_ids = {e["source_id"] for e in (yaml.safe_load(fh) or {}).get("sources") or []}
    if denylisted is None:
        denylisted = load_denylisted()
    out = []
    for n, e in enumerate(entries, 1):
        where = f"source_changes.yaml entry {n}"
        for k in ("date", "sources", "change", "effect", "status", "link"):
            if not e.get(k):
                raise SystemExit(f"{where}: `{k}` is required")
        for k in ("date", "until"):
            if e.get(k) is not None and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(e[k])):
                raise SystemExit(f"{where}: `{k}` must be YYYY-MM-DD, got {e[k]!r}")
        if e["status"] not in _CHANGE_STATUS:
            raise SystemExit(f"{where}: status must be one of {sorted(_CHANGE_STATUS)}")
        if not str(e["link"]).startswith("https://"):
            raise SystemExit(f"{where}: link must be https")
        bad = [s for s in e["sources"] if s not in source_ids]
        if bad:
            raise SystemExit(f"{where}: not registry sources: {bad}")
        gated = [s for s in e["sources"] if s in denylisted]
        if gated:
            raise SystemExit(f"{where}: lists a source the worker refuses to serve ({len(gated)}); not publishable")
        for k in ("change", "effect"):
            if len(str(e[k])) > 400:
                raise SystemExit(f"{where}: `{k}` is over 400 characters - say it shorter, in our own words")
            quoted = sum(len("".join(g).split()) for g in _QUOTE_RE.findall(str(e[k])))
            if quoted > QUOTE_MAX_WORDS:
                raise SystemExit(f"{where}: `{k}` quotes {quoted} words of the publisher (at most "
                                 f"{QUOTE_MAX_WORDS} in all) - say it in our own words")
        out.append(e)
    return sorted(out, key=lambda e: str(e["date"]), reverse=True)


def render_source_changes(entries=None):
    entries = load_source_changes() if entries is None else entries
    body = ('\n<p class="lead">Changes that publishers have made or announced to the datasets this library '
            'carries: a dataset ended, an API moved, series re-coded or re-based. Each entry links to the '
            'publisher&rsquo;s own notice and says what it means for our copy.</p>\n')
    if not entries:
        body += ("<p>No publisher change is listed yet. Entries appear here after review, when a publisher "
                 "announces that something we carry is ending or changing.</p>\n")
    for e in entries:
        until = f' &middot; takes effect {esc(e["until"])}' if e.get("until") else ""
        srcs = ", ".join(f'<a href="{esc(s)}.html"><code>{esc(s)}</code></a>' for s in e["sources"])
        body += (f'<div style="border:1px solid var(--g200);border-radius:12px;padding:1rem 1.2rem;margin:0 0 1rem">'
                 f'<p style="margin:0 0 .35rem;color:var(--g500);font-size:.9rem">{esc(e["date"])} &middot; '
                 f'{esc(_CHANGE_STATUS[e["status"]])}{until} &middot; {srcs}</p>'
                 f'<p style="margin:0 0 .35rem">{esc(e["change"])}</p>'
                 f'<p style="margin:0 0 .35rem"><strong>For this library:</strong> {esc(e["effect"])}</p>'
                 f'<p style="margin:0"><a href="{esc(e["link"])}" rel="noopener">Publisher&rsquo;s notice</a></p>'
                 f'</div>\n')
    html = _info_page("Source Changes",
                      "Changes publishers have made or announced to the datasets in the Econ Data Library, "
                      "with what each one means for the data.",
                      "source_changes.html", body)
    if not entries:
        # NOINDEX WHILE EMPTY (review AR-437 A1): a page shell with one "nothing yet" line is a thin page. The
        # tag also takes it out of sitemap.xml (main() drops noindex pages); the first entry brings both back.
        html = html.replace("</head>", '<meta name="robots" content="noindex">\n</head>', 1)
    return html


def _institutions_block():
    """The page block hf, econ and ip all carry, byte for byte (tests/test_stats_institutions_block.py
    holds it to the family hash). It renders the family feed as received; the list, its order and its
    icons are decided in ONE place, the hf API (hfdatalibrary api/src/institutions.js). This site
    kept its own ranking and icon tables until 2026-10-02, and the three sites showed three lists."""
    with open(os.path.join(HERE, "institutions_block.js"), encoding="utf-8", newline="") as fh:
        return fh.read().replace("\r\n", "\n")


def render_stats():
    # Live usage. USER figures (count, world map) are the SHARED ElkassabgiData
    # community — served by the econ worker's /v1/public-stats, which reads the
    # shared identity DB (one login, one user base).
    # INSTITUTIONS are NOT taken from that response: the worker's own copy of the
    # institution cleaning drifted from hf's (2026-10-02). The list is rendered by
    # the family block (_institutions_block) straight from the family feed.
    # DATA volume comes from /v1/stats. Download counts and volumes are not published
    # (owner's decision, 2026-10-03); the top-sources list is ranked names only.
    body = """
<style>
.statgrid{display:grid;grid-template-columns:repeat(3,1fr);gap:1rem;margin:1.4rem 0 .5rem}
.bigstat{background:var(--g50);border:1px solid var(--g200);border-radius:12px;padding:1.3rem .7rem;text-align:center}
.bnum{font-family:var(--mono);font-size:1.85rem;font-weight:700;color:var(--navy);line-height:1.1}
.blabel{font-size:.72rem;text-transform:uppercase;letter-spacing:.05em;color:var(--g500);margin-top:.45rem}
.dlnote{font-size:.82rem;color:var(--g500);margin:.1rem 0 2rem}
#world-map{width:100%;height:460px;margin:.2rem auto 0}
#country-badges{display:flex;flex-wrap:wrap;gap:.5rem;justify-content:center;margin-top:1.3rem}
.cbadge{padding:.28rem .7rem;border-radius:20px;font-size:.82rem;font-weight:500}
.cbadge-u{background:#1e3a8a;color:#fff}
.cbadge-v{background:#dbeafe;color:#1e40af}
.reach-key{text-align:center;color:var(--g500);font-size:.9rem;margin:.2rem 0 1rem}
.twocol{display:grid;grid-template-columns:1fr 1fr;gap:2rem;margin:.5rem 0}
.dlbar{margin-bottom:.85rem}
.dlname{font-size:.87rem;color:var(--navy);font-weight:600;display:block;margin-bottom:.28rem}
.dlrow{display:flex;align-items:center;gap:.6rem}
.dlfill{height:20px;background:var(--blue);border-radius:4px;min-width:3px}
.dlcount{font-family:var(--mono);font-size:.8rem;color:var(--g500);white-space:nowrap}
.inst-list{font-size:.92rem;margin-top:.4rem}
.inst-row{display:flex;align-items:center;padding:.26rem 0;color:var(--navy)}
.inst-ic{display:inline-block;width:20px;margin-right:8px;text-align:center;flex-shrink:0}
.inst-more{cursor:pointer;color:var(--blue);font-weight:600;padding:.55rem 0;border-top:1px solid var(--g200);margin-top:.5rem}
.inst-more:hover{color:var(--gold-deep)}
.inst-sign{display:inline-block;width:16px;font-family:var(--mono)}
.actgrid{display:grid;grid-template-columns:repeat(3,1fr);gap:1rem;margin:.4rem 0}
.actcard{background:var(--g50);border:1px solid var(--g200);border-radius:10px;padding:1.1rem;text-align:center}
.anum{font-family:var(--mono);font-size:1.45rem;font-weight:700;color:var(--navy)}
.alabel{font-size:.78rem;color:var(--g500);margin-top:.2rem}
@media(max-width:640px){.statgrid{grid-template-columns:repeat(2,1fr)}.actgrid{grid-template-columns:1fr}.twocol{grid-template-columns:1fr}}
</style>

<p class="lead">Real-time usage for the Econ Data Library, updated live from the database.</p>

<div class="statgrid">
  <div class="bigstat"><div class="bnum" id="s-visitors">&mdash;</div><div class="blabel">Total Visitors</div></div>
  <div class="bigstat"><div class="bnum" id="s-users">&mdash;</div><div class="blabel">Registered Users</div></div>
  <div class="bigstat"><div class="bnum" id="s-pageviews">&mdash;</div><div class="blabel">Page Views</div></div>
</div>
<h2>Global Reach</h2>
<p class="reach-key"><span style="color:#1e3a8a;font-weight:700">Dark</span> = registered users (<span id="s-usercountries">&mdash;</span> countries) &middot; <span style="color:#60a5fa;font-weight:700">Light</span> = site visitors (<span id="s-visitorcountries">&mdash;</span>)</p>
<div id="world-map"><p style="text-align:center;color:var(--g500);padding-top:190px">Loading map&hellip;</p></div>
<div id="country-badges"></div>

<div class="twocol">
  <div><h2>Top 3 Most Downloaded Sources</h2><div id="dl-chart"><p style="color:var(--g500)">Loading&hellip;</p></div></div>
  <div><h2>Institutions Represented</h2><div id="institution-list"><p style="color:var(--g500)">Loading&hellip;</p></div></div>
</div>

<script src="https://www.gstatic.com/charts/loader.js"></script>
<script>
__INSTITUTIONS_BLOCK__
var ECON='https://econdl-api.elkassabgi.workers.dev';
google.charts.load('current',{packages:['geochart']});
var mapData=null, chartsReady=false;
google.charts.setOnLoadCallback(function(){chartsReady=true; if(mapData) drawMap();});
function set(id,v){var e=document.getElementById(id); if(e&&v!=null)e.textContent=v;}
function fmtB(n){ if(n>=1e9){var s=(Math.floor(n/1e8)/10).toFixed(1); if(s.slice(-2)==='.0')s=s.slice(0,-2); return s+'B+';} return Number(n).toLocaleString();}
function flag(c){ if(!c||c.length!==2)return ''; return '<img src="https://flagcdn.com/16x12/'+c.toLowerCase()+'.png" width="16" height="12" alt="'+c+'" style="vertical-align:middle;margin-right:4px">';}
var COUNTRY_NAMES={AF:'Afghanistan',AL:'Albania',DZ:'Algeria',AO:'Angola',AR:'Argentina',AM:'Armenia',AU:'Australia',AT:'Austria',AZ:'Azerbaijan',BH:'Bahrain',BD:'Bangladesh',BY:'Belarus',BE:'Belgium',BO:'Bolivia',BA:'Bosnia and Herzegovina',BR:'Brazil',BN:'Brunei',BG:'Bulgaria',KH:'Cambodia',CM:'Cameroon',CA:'Canada',CL:'Chile',CN:'China',CO:'Colombia',CR:'Costa Rica',HR:'Croatia',CU:'Cuba',CY:'Cyprus',CZ:'Czechia',DK:'Denmark',DO:'Dominican Republic',EC:'Ecuador',EG:'Egypt',SV:'El Salvador',EE:'Estonia',ET:'Ethiopia',FI:'Finland',FR:'France',GE:'Georgia',DE:'Germany',GH:'Ghana',GR:'Greece',GT:'Guatemala',HT:'Haiti',HN:'Honduras',HK:'Hong Kong',HU:'Hungary',IS:'Iceland',IN:'India',ID:'Indonesia',IR:'Iran',IQ:'Iraq',IE:'Ireland',IL:'Israel',IT:'Italy',JM:'Jamaica',JP:'Japan',JO:'Jordan',KZ:'Kazakhstan',KE:'Kenya',KP:'North Korea',KR:'South Korea',KW:'Kuwait',LA:'Laos',LV:'Latvia',LB:'Lebanon',LT:'Lithuania',LU:'Luxembourg',MY:'Malaysia',MX:'Mexico',MN:'Mongolia',MA:'Morocco',MM:'Myanmar',NP:'Nepal',NL:'Netherlands',NZ:'New Zealand',NI:'Nicaragua',NG:'Nigeria',NO:'Norway',OM:'Oman',PK:'Pakistan',PS:'Palestine',PA:'Panama',PY:'Paraguay',PE:'Peru',PH:'Philippines',PL:'Poland',PT:'Portugal',PR:'Puerto Rico',QA:'Qatar',RO:'Romania',RU:'Russia',SA:'Saudi Arabia',SN:'Senegal',RS:'Serbia',SG:'Singapore',SK:'Slovakia',SI:'Slovenia',ZA:'South Africa',ES:'Spain',LK:'Sri Lanka',SY:'Syria',TW:'Taiwan',TZ:'Tanzania',TH:'Thailand',TT:'Trinidad and Tobago',TN:'Tunisia',TR:'Turkey',UG:'Uganda',UA:'Ukraine',AE:'United Arab Emirates',GB:'United Kingdom',US:'United States',UY:'Uruguay',UZ:'Uzbekistan',VE:'Venezuela',VN:'Vietnam',YE:'Yemen',ZW:'Zimbabwe'};
function countryName(c){return COUNTRY_NAMES[c]||c;}
function drawMap(){
  var users=Object.assign({},mapData.users||{});
  var visitors=mapData.visitors||{};
  if(!users['PS'])users['PS']=1;
  var codes=new Set(Object.keys(users).concat(Object.keys(visitors)));
  if(!codes.size)return;
  var rows=[['Country','Type']];
  codes.forEach(function(c){rows.push([c, users[c]?2:1]);});
  var data=google.visualization.arrayToDataTable(rows);
  var opts={colorAxis:{minValue:1,maxValue:2,colors:['#93c5fd','#1e3a8a']},backgroundColor:'#fff',datalessRegionColor:'#e5e7eb',defaultColor:'#e5e7eb',legend:'none'};
  new google.visualization.GeoChart(document.getElementById('world-map')).draw(data,opts);
  var us=Object.entries(users).sort(function(a,b){return b[1]-a[1];});
  var vo=Object.entries(visitors).filter(function(e){return !users[e[0]];}).sort(function(a,b){return b[1]-a[1];});
  document.getElementById('country-badges').innerHTML=
    us.map(function(e){return '<span class="cbadge cbadge-u">'+flag(e[0])+' '+countryName(e[0])+'</span>';}).join('') +
    vo.slice(0,40).map(function(e){return '<span class="cbadge cbadge-v">'+flag(e[0])+' '+countryName(e[0])+'</span>';}).join('');
}
async function load(){
  try{ var r=await fetch(ECON+'/v1/public-stats'); if(r.ok){var d=await r.json();
    set('s-users',(d.total_users||0).toLocaleString());
    if(d.total_visitors!=null)set('s-visitors',Number(d.total_visitors).toLocaleString());
    if(d.total_page_views!=null)set('s-pageviews',Number(d.total_page_views).toLocaleString());
    var cc=d.country_count||Object.keys(d.countries||{}).length;
    set('s-usercountries',cc); set('s-usercountries2',cc);
    var vcc=d.visitor_country_count||Object.keys(d.visitor_countries||{}).length;
    set('s-visitorcountries', vcc+' countries');
    mapData={users:d.countries||{},visitors:d.visitor_countries||{}};
    if(chartsReady)drawMap();
    // Most downloaded sources — endpoint already whitelists against the catalog
    // (purged sources can never appear); names are the catalog's own.
    // ranked names only: download counts and volumes are not published (owner's decision, 2026-10-03)
    if(d.top_sources&&d.top_sources.length){
      document.getElementById('dl-chart').innerHTML='<ol style="margin:0;padding-left:1.4rem">'+d.top_sources.slice(0,3).map(function(t){
        return '<li style="padding:.25rem 0">'+t.name+'</li>';
      }).join('')+'</ol>';
    } else { document.getElementById('dl-chart').innerHTML='<p style="color:var(--g500)">Not available right now.</p>'; }
  }}catch(e){}
}
load();
ekdLoadInstitutions('institution-list');
</script>
"""
    body = body.replace("__INSTITUTIONS_BLOCK__", _institutions_block())
    return _info_page("Live Statistics",
                      "Live usage for the Econ Data Library: registered users and global reach (shared across the ElkassabgiData family), plus this library's most-downloaded sources.",
                      "stats.html", body)


# hfdatalibrary.com sets a <priority> on every sitemap URL; econ set none, so the
# hubs and the 232 source pages were indistinguishable to a crawler. Same scale.
SITEMAP_PRIORITY = {
    "": "1.0",
    "catalog": "0.9", "download": "0.9",
    "docs": "0.8", "api": "0.8", "mcp": "0.8",
    "cite": "0.7",
    "stats": "0.6",
    "contact": "0.5",
}


def sitemap_priority(loc):
    """Priority for one sitemap URL; per-source dataset pages get 0.6."""
    return SITEMAP_PRIORITY.get(loc[len(SITE_BASE):].strip("/"), "0.6")


def render_sitemap(entries):
    """Serialize the sitemap from already-decided (loc, lastmod, changefreq) rows.

    WHAT WAS WRONG: this function used to source the dates itself — `TODAY` for the
    two hub URLs and `r["last_updated"] or TODAY` for the datasets. Because
    `last_updated` (MAX(series.last_updated)) exists for 3 of 203 sources, 204 of
    207 URLs were re-dated on every single build; the last run rewrote 202 dates
    without changing one <loc>. Google discounts lastmod that behaves like this,
    so an unchanged page was paying a credibility cost to say nothing.
    Every date now arrives here already proven against the previous build's
    content hash (see _track_page / SITEMAP_STATE); this function only formats.

    It also used to carry exactly two non-dataset URLs and it hard-coded them with
    a `.html` extension the host 308-redirects. Both are now caller decisions.
    """
    parts = ['<?xml version="1.0" encoding="UTF-8"?>',
             '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">']
    for loc, lastmod, changefreq in entries:
        parts.append("  <url>")
        parts.append(f"    <loc>{xml_esc(loc)}</loc>")
        parts.append(f"    <lastmod>{xml_esc(lastmod)}</lastmod>")
        parts.append(f"    <changefreq>{xml_esc(changefreq)}</changefreq>")
        parts.append(f"    <priority>{sitemap_priority(loc)}</priority>")
        parts.append("  </url>")
    parts.append("</urlset>")
    return "\n".join(parts) + "\n"


# ---------------------------------------------------------------------------- #
#  Main
# ---------------------------------------------------------------------------- #
def main(argv=None):
    import argparse
    ap = argparse.ArgumentParser(description="Generate the econdatalibrary static site (catalog/site/).")
    ap.add_argument("--only", metavar="SOURCE", help="write only catalog/site/SOURCE.html (see the note in main)")
    ap.add_argument("--with-catalog", action="store_true", help="with --only: also write catalog/site/catalog.html")
    ap.add_argument("--hub-rows", metavar="SRC[,SRC...]",
                    help="rewrite ONLY these sources' rows in the existing catalog/site/catalog.html and write "
                         "nothing else (see splice_hub_rows)")
    _a = ap.parse_args(argv)
    only, with_catalog = _a.only, _a.with_catalog
    hub_rows = list(dict.fromkeys(s.strip() for s in (_a.hub_rows or "").split(",") if s.strip()))
    if with_catalog and not only:
        ap.error("--with-catalog goes with --only (a full build writes catalog.html anyway)")
    if _a.hub_rows is not None and (only or with_catalog or not hub_rows):
        ap.error("--hub-rows takes one or more source ids and goes alone (not with --only / --with-catalog)")
    licenses, sources, series_roll, source_meta = load_registry()
    sidecar, generated = load_sidecar()

    os.makedirs(OUT_DIR, exist_ok=True)

    # ------------------------------------------------------------------ #
    # DISPLAY POLICY (owner decision 2026-07-22): the site shows a page ONLY
    # for sources whose data we DIRECTLY HOST (reservable + has series). There
    # are NO metadata-only listings — "if we can't host it, we don't mention
    # it." Sources awaiting a permission reply are simply ABSENT; each returns
    # as a full download page automatically the moment its license flips to
    # granted (reservable=1). Permission tracking is held privately,
    # not on the public site. (Supersedes the 2026-07-15 "keep pending as a
    # metadata-only reference" rule; refused sources stay purged.)
    # ------------------------------------------------------------------ #
    records = page_records(sources, licenses, series_roll, sidecar, source_meta)

    _LASTMOD_PREV.update(_load_lastmod_state())
    if not _LASTMOD_PREV:
        print("  sitemap lastmod: no catalog/sitemap_state.json found -- every page "
              "gets today's date this run; commit the state file so the NEXT build "
              "can tell changed pages from unchanged ones")

    def _write(path, html):
        # single post-process point: stamp the generation date, and append the
        # ElkassabgiData family plate at the very bottom of EVERY page (below the
        # page's own footer), just before </body>.
        html = html.replace("</body>", FAMILY_BAND + FOOTER + "</body>", 1)
        # Public-text guard: refuse (non-zero exit, this file NOT written) when any visible text,
        # JSON-LD string or meta/og content carries internal engineering text (2026-11-18).
        public_text_guard.assert_public(os.path.basename(path), html)
        # Fingerprint HERE -- after the family plate (a change to it IS a change to
        # the page) but BEFORE __SITE_UPDATED__ is substituted. That placeholder is
        # the one piece of every page that moves with the calendar rather than with
        # the content; hashing after substitution would mark all 200+ pages modified
        # every day and put us straight back to the meaningless lastmod this fixes.
        # This is what the spec asks for, not a loophole: lastmod is defined as the
        # date of the last SIGNIFICANT change, and a re-rendered "generated on"
        # stamp in the footer is the textbook example of an insignificant one.
        _track_page(os.path.basename(path), html)
        html = html.replace("__SITE_UPDATED__", TODAY)
        with open(path, "w", encoding="utf-8") as f:
            f.write(html)
        _WRITTEN.add(os.path.basename(path))

    # Per-dataset <title> / meta description. Computed ONCE over the full published
    # set because "no two pages share their first 60 characters" cannot be decided
    # from a single record; render_dataset_page reads the result out of PAGE_SEO.
    PAGE_SEO.update(build_page_seo(records))
    _t = {v[0][:TITLE_PREFIX_N] for v in PAGE_SEO.values()}
    print(f"  page titles: {len(PAGE_SEO)} pages, {len(_t)} distinct "
          f"{TITLE_PREFIX_N}-char prefixes")

    # --- structured-data coverage (so a silent regression is visible in the log) ---
    _vm = [r["id"] for r in records if r.get("measures")]
    print(f"  schema.org variableMeasured: {len(_vm)}/{len(records)} pages "
          f"(complete verbatim enumerations only; {len(records) - len(_vm)} omitted)")
    # A licence id with neither a URL nor a LICENSE_LABEL row makes jsonld_license
    # return None, so those pages publish NO licence rather than a raw token. Name
    # them: the fix is one label in LICENSE_LABEL, quoted from the verbatim audit.
    _nolic = sorted({r["license_id"] for r in records
                     if not jsonld_license(r) and r["license_id"]
                     and r["license_id"] != "NEEDS-REVIEW"})
    if _nolic:
        print(f"  WARNING: schema.org license OMITTED for license id(s) {_nolic} "
              "-- no license.url and no LICENSE_LABEL entry (add the label, quoted "
              "from DATABASE_LICENSES_VERBATIM.md; never publish the raw id)")

    if hub_rows:
        # --hub-rows: the named rows of the COMMITTED hub, from the same records the pages are built from, and
        # nothing else (no page, no sitemap, no state file, no "Website updated" stamp). Read and written with
        # newline="" so the file's line endings survive byte for byte.
        hub = os.path.join(OUT_DIR, "catalog.html")
        with open(hub, encoding="utf-8", newline="") as f:
            html = f.read()
        fresh = {r["id"]: r for r in _catalog_idx([r for r in records if r["id"] in hub_rows])}
        html, changes = splice_hub_rows(html, fresh, hub_rows)
        _leak = public_text_guard.scan_json_values(list(fresh.values()), "hub-rows")
        if _leak:
            raise public_text_guard.InternalTextLeak(f"REFUSED: --hub-rows would publish internal text: {_leak[:5]}")
        with open(hub, "w", encoding="utf-8", newline="") as f:
            f.write(html)
        for sid, delta in changes:
            print(f"  hub row {sid}: " + (", ".join(f"{k} {a!r} -> {b!r}" for k, (a, b) in sorted(delta.items()))
                                          or "unchanged"))
        print(f"Wrote ONLY the {len(changes)} named row(s) of catalog.html in {OUT_DIR} (--hub-rows); "
              f"every other row and file is untouched")
        return

    # Per-dataset pages
    n_pages = 0
    for rec in records:
        if only and rec["id"] != only:
            continue
        _write(os.path.join(OUT_DIR, f"{rec['id']}.html"), render_dataset_page(rec))
        n_pages += 1
    if only:
        # --only SOURCE: that ONE page, through the same records, SEO pass and _write as a full build - and
        # nothing else (no hub page, sitemap, state file or orphan sweep). A full build later agrees with it.
        if n_pages != 1:
            raise SystemExit(f"--only {only}: not a published source page (not reservable, or no series)")
        written = [f"{only}.html"]
        # sources_meta.json: ONLY this source's "paused" key is set or removed in the file as it stands (every other
        # entry is left byte for byte), so the status board agrees with the page (AR-345 finding 4).
        mp = os.path.join(OUT_DIR, "sources_meta.json")
        if os.path.isfile(mp):
            raw = open(mp, encoding="utf-8").read()
            sm = json.loads(raw)
            ent = sm.get(only)
            if ent is not None and ent.get("paused") != PAUSED.get(only):
                if PAUSED.get(only):
                    ent["paused"] = PAUSED[only]
                else:
                    ent.pop("paused", None)
                with open(mp, "w", encoding="utf-8") as f:
                    json.dump(sm, f, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
                written.append("sources_meta.json")
        if with_catalog:
            # --with-catalog: also the catalogue hub (catalog.html), rendered from ALL records as a full build does,
            # so its row for this source agrees with the page. Every other source's row is re-rendered from the
            # current catalogue too: the operator reads the diff before committing it.
            _write(os.path.join(OUT_DIR, "catalog.html"), render_catalog(records, generated))
            written.append("catalog.html")
        print(f"Wrote ONLY {', '.join(written)} to {OUT_DIR} (--only); every other file is untouched")
        return

    # sources_meta.json -- the Status board's title + description lookup.
    #
    # WHY A SIDECAR AND NOT THE API. status.html reads /v1/last-updates, whose rows carry
    # source_id and nothing human: the board showed "abs", "imf_fsi", "cepii_gravity" and
    # left the reader to guess. The API's own /v1/sources does carry `name`, but the one-line
    # DESCRIPTION is the curated `subtitle` computed right here (SOURCE_SUBTITLES, falling
    # back to one derived from the source's own series titles) and it exists nowhere in D1.
    # Emitting it as a static file keeps the fix to the catalog build: no D1 migration, no
    # schema change to a pinned response shape, no worker deploy in the serving path.
    #
    # Scope is deliberately `records` -- the sources we actually HOST -- so this never becomes
    # a metadata-only listing of data we do not serve (display policy above). A ledger row
    # with no entry here simply keeps showing its id, exactly as it does today.
    meta_path = os.path.join(OUT_DIR, "sources_meta.json")
    meta = {r["id"]: {"name": r["name"], "desc": r["subtitle"] or ""} for r in records}
    # A PAUSED source carries its reason, so status.html shows "paused" instead of the run's own
    # partial/transient_fail ("retries automatically next run" would be untrue) - AR-345 finding 4.
    for sid, why in PAUSED.items():
        if sid in meta:
            meta[sid]["paused"] = why
    _leak = public_text_guard.scan_json_values(meta, "sources_meta.json")
    if _leak:
        raise public_text_guard.InternalTextLeak(f"REFUSED: sources_meta.json would publish internal text: {_leak[:5]}")
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    _no_desc = [k for k, v in meta.items() if not v["desc"]]
    print(f"  sources_meta.json: {len(meta)} source(s); "
          f"{len(_no_desc)} without a description" + (f" {_no_desc[:8]}" if _no_desc else ""))

    # index.html
    _write(os.path.join(OUT_DIR, "index.html"), render_index(records, generated))
    _write(os.path.join(OUT_DIR, "catalog.html"), render_catalog(records, generated))

    # docs / api / cite (hf-parity information pages)
    _write(os.path.join(OUT_DIR, "docs.html"), render_docs(records))
    _write(os.path.join(OUT_DIR, "api.html"), render_api())
    _write(os.path.join(OUT_DIR, "cite.html"), render_cite())
    _write(os.path.join(OUT_DIR, "contact.html"), render_contact())
    _write(os.path.join(OUT_DIR, "stats.html"), render_stats())
    _write(os.path.join(OUT_DIR, "source_changes.html"), render_source_changes())

    # The hand-maintained pages get the same "Website updated" stamp (see stamp_hand_pages).
    _hand = stamp_hand_pages()
    print(f"  hand-maintained pages stamped {TODAY}: " + (", ".join(_hand) or "none changed"))

    # ---- sitemap.xml --------------------------------------------------------
    # WHAT WAS WRONG: the sitemap held the two hub URLs plus the dataset pages and
    # NOTHING else, so eight real, indexable pages (docs, api, cite, contact,
    # stats, download, mcp, status) were invisible to it. Every URL it did hold
    # ended in .html, which the host 308-redirects (see site_url).
    # The candidate list is filtered against two facts measured from the emitted
    # bytes, not from a maintained exclusion list: the file has to exist, and it
    # must not carry a robots noindex. That is what keeps /account.html, /404.html
    # and (today) /status.html out, and what will let status.html back in by
    # itself if its noindex is ever removed.
    entries, skipped = [], []
    for name, changefreq in SITEMAP_EXTRA:
        path = os.path.join(OUT_DIR, name)
        if not os.path.isfile(path):
            skipped.append(f"{name} (absent)")
            continue
        if name not in _LASTMOD:
            # Hand-maintained page (KEEP_UNGENERATED): fingerprint it off disk so
            # it obeys exactly the same "unchanged content keeps its date" rule.
            with open(path, encoding="utf-8") as f:
                _body = f.read()
            if _SITE_STAMP_RE.search(_body):
                _body = set_site_stamp(_body, "__SITE_UPDATED__", name)
            _track_page(name, _body)
        if _LASTMOD[name]["noindex"]:
            skipped.append(f"{name} (noindex)")
            continue
        entries.append((site_url(name), _LASTMOD[name]["lastmod"], changefreq))
    for r in records:
        entries.append((r["page_url"], _LASTMOD[f"{r['id']}.html"]["lastmod"], "weekly"))

    with open(os.path.join(OUT_DIR, "sitemap.xml"), "w", encoding="utf-8") as f:
        f.write(render_sitemap(entries))

    # Persist the fingerprints for the next build. Lives in catalog/ (not site/) so
    # it is neither deployed nor removed by the orphan sweep. COMMIT IT: it is the
    # only memory of which pages were unchanged.
    with open(SITEMAP_STATE, "w", encoding="utf-8") as f:
        json.dump({"generated": TODAY, "pages": _LASTMOD}, f,
                  indent=1, sort_keys=True, ensure_ascii=False)

    # Audit line: a healthy steady-state build reports a SMALL changed count. If it
    # ever reports "changed on all N", something volatile has crept back into the
    # page body and lastmod has quietly gone back to being worthless.
    _changed = [n for n, e in _LASTMOD.items()
                if (_LASTMOD_PREV.get(n) or {}).get("sha256") != e["sha256"]]
    print(f"  sitemap: {len(entries)} URLs, all extensionless (the form the host "
          f"serves 200 for); content changed on {len(_changed)}/{len(_LASTMOD)} "
          f"tracked pages -> those get lastmod {TODAY}, the rest keep theirs"
          + (f"; skipped {', '.join(skipped)}" if skipped else ""))

    # robots.txt — allow crawlers, keep the account page out of the index, and
    # point them at the sitemap (hfdatalibrary parity; previously the SPA served
    # index.html for /robots.txt, so there was no Sitemap directive for crawlers).
    # WHAT WAS WRONG: the rule read `Disallow: /account.html`, but the host serves
    # the sign-in page at /account and 308-redirects the .html form, so the only
    # URL a crawler ever sees was NOT covered by the rule. robots.txt matching is
    # by path prefix, so `/account` covers both /account and /account.html.
    with open(os.path.join(OUT_DIR, "robots.txt"), "w", encoding="utf-8") as f:
        f.write("User-agent: *\nAllow: /\nDisallow: /account\n\n"
                f"Sitemap: {SITE_BASE}/sitemap.xml\n")

    # ---- orphan sweep -------------------------------------------------------------
    # gen_site historically never cleaned OUT_DIR, so pages for sources that are no longer
    # generated (e.g. one we stopped hosting) lingered and got deployed with the rest. That
    # is exactly how "Metadata only" pages stayed LIVE after the display gate changed (163
    # stale strings across 36 orphan pages, 2026-07-22). The sweep runs LAST, so if any
    # render above raised, nothing has been deleted.
    orphans = sorted(
        fn for fn in os.listdir(OUT_DIR)
        if fn.endswith(".html")
        and fn not in _WRITTEN
        and fn not in KEEP_UNGENERATED
        and os.path.isfile(os.path.join(OUT_DIR, fn))
    )
    for fn in orphans:
        os.remove(os.path.join(OUT_DIR, fn))
    if orphans:
        print(f"  removed {len(orphans)} orphaned page(s) from a previous run: "
              + ", ".join(orphans[:8]) + (" ..." if len(orphans) > 8 else ""))
    else:
        print("  no orphaned pages (output dir clean)")

    n_open = sum(1 for r in records if r["reservable"])
    print(f"Wrote {n_pages} dataset pages to {OUT_DIR}")
    print(f"  redistributed (with distribution): {n_open}")
    print(f"  metadata-only (no distribution):   {n_pages - n_open}")
    print(f"Wrote index.html and sitemap.xml")
    print(f"Sitemap lists {len(entries)} URLs "
          f"({len(entries) - n_pages} hub/info + {n_pages} datasets)")


if __name__ == "__main__":
    main()
