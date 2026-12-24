# Work queue + standing constraints — measured 2026-08-04

> The queue SNAPSHOT below ages. The live number is always
> `python tools/audit_schedule_coverage.py` — re-run it at the start of a cycle and
> refresh this file when the delta is material. The constraints are verbatim from the
> canonical files and do NOT age without an explicit decision from Ahmed.

## Standing constraints (verbatim from E:/research/econfindatalibrary/CLAUDE.md)

### §0 — The relay aggregator is BANNED (CLAUDE.md:3-28)

> **Do not fetch from the relay aggregator. Do not probe its API. Do not build, keep or "temporarily" rely on a relay-backed fetcher, relay, mirror or vintage signal. Do not run the relay staleness audit as if it described a supported path.** Every source must come from ITS OWN PUBLISHER.

Why (CLAUDE.md:15-20): 98 of the 101 datasets ever taken from the relay aggregator have not been re-indexed in over 180 days (UNCTAD: 1,581 days), and its vintage signal is the relay aggregator's own hash, so a frozen dataset reports `no_change` forever while the health gate sees daily success.

What it means in practice (CLAUDE.md:22-28, quoted):
> - Existing relay-derived data STAYS until migrated to the publisher — nothing is deleted by this rule. `who_hwf`, `who_rs`, `who_sdg` are the last three live relay fetchers and are to be MIGRATED to WHO directly, not refreshed via the relay aggregator.
> - Never add a new one. If a publisher has no usable API, say so and ask — do not reach for the aggregator.
> - Do not cite relay coverage as evidence of anything about a source's freshness.

### §1 — Do not end a turn to report (CLAUDE.md:31-50)

> **Definition of done for any task here:** the change is committed, pushed, deployed where applicable, and VERIFIED against the live system — not "the code is written".

Only three things end a turn (CLAUDE.md:41-46, quoted):
> 1. A decision in the RESERVED list below (§2) that I am not authorised to make.
> 2. A hard external blocker — a credential I do not have, an account only Ahmed can create, a service that is down.
> 3. The queue is genuinely empty.

### §2 — Pre-authorised (do without asking) (CLAUDE.md:54-66, quoted)

> - Adding NEW source ids, catalog rows, fetchers, ingesters, registry entries
> - Deriving and uploading CSVs to R2; syncing catalog rows to D1
> - Flipping `SUPPORTED_SOURCES` **after** verifying the CSVs exist (derive → sync → flip; never flag-first, which turns a 501 into a 404)
> - Promoting a source to `live: true` once it proves in CI
> - Building/committing/pushing/deploying fixes to econdatalibrary + its worker
> - Restarting local crawlers, dispatching CI runs, adding audits and instrumentation
> - Fetching a source directly instead of via an aggregator, when measured to be equal-or-better coverage

### §2 — RESERVED (stop and ask) (CLAUDE.md:67-81, quoted)

> **RESERVED — stop and ask.** Each of these can destroy something a user has:
>
> - **Re-keying or retiring existing series ids** (breaks saved links, notebooks, MCP configs). Adding a parallel id is pre-authorised; changing an existing one is not.
> - **Deleting data, catalog rows, or R2 objects** — including "phantom" rows, until their absence upstream is verified.
> - **Auth / security / billing policy** (token lifetimes, key rotation, rate limits).
> - **Publishing anything to a PUBLIC repo that is internal** — MISTAKES.md, licence negotiations, operational notes.
> - **Sending email** or any outward communication under Ahmed's name.
> - **Switching a source to a feed that serves LESS than the current one** (e.g. IMF MCDREO direct has 57% of the relay's series; FM 9%).
>
> If a task is mostly pre-authorised with one reserved step, do the whole pre-authorised part first and surface only the reserved step.

### Other standing constraints

- **Reporting filter** (CLAUDE.md:83-89): report decisions needed, blockers, verified completions, and model-changing findings; never intermediate investigation, plans about to be executed, restated status, or a proposal that could simply be done.
- **Runbook-first diagnosis** (CLAUDE.md:91-115): a stopped source starts at `docs/runbook/<source_id>.md` (248 generated pages, index `docs/runbook/README.md`; regenerate with `python tools/gen_runbook.py --with-store`, never hand-edit). Three traps on every page: a `partial` never sets `last_success_utc` (R231); `obs_count` is the STORE TOTAL for most fetchers, not rows this run (R326, mechanism corrected 2026-09-03); a FUTURE date is usually a legitimate projection — a defect is a SENTINEL (9999/2999) or a COUNTER, never judged by size (R327). In the 2026-08-04 all-sources audit the causes were `budget_deferral`, `code_bug`, `rate_limited`, `gated_by_design` — **zero expired credentials or dead endpoints**; `deferred (budget N min)` means nothing failed (R303).
- **Verification rules** (CLAUDE.md:117-137): read the MISTAKES.md Rules Digest, especially R0, before trusting any number you produced (R328 — sixteen entries with zero digest lines were invisible the same night). A green run is not a proof — read what it DID (R50); announce work BEFORE starting it (R70); verify at the surface the user touches — local catalog ≠ live D1 ≠ R2 (R60); run a known-good control before believing a negative (R52/R67); a test that cannot fail proves nothing (R64); names are an interface — grep every consumer (R66); a budget bounds only the failure mode it measures (R72).

## Licence gates & disputes (canonical file: E:/research/econfindatalibrary/DATABASE_LICENSES_VERBATIM.md — do NOT re-derive)

Header rule (line 5): single source of truth; a database is only cleared to re-host when terms **explicitly permit redistribution** AND the adversarial verifier CONFIRMED it; anything ambiguous stays gated.

Summary (lines 13-21): the tier and verdict figures there predate the owner-ordered removal and are not repeated here.

**The DISPUTED verdicts** (needs-attention table; per-provider detail at cited lines):
| Source | Verdict summary | Lines |
|---|---|---|
| bundesbank | non_redistributable use-only grant; metadata-only/link-out unless written permission | 38, 799-823 |
| faostat | NC + anti-endorsement + third-party carve-out (not plain CC BY) | 45, 1107-1125 |
| idb | CC BY-NC-ND, and ~86% of IDB datasets carry NO licence at all | 48, 1580-1609 |
| worldbank | CC BY with third-party exceptions — embedded UN/IMF/WHO/ILO/IEA/UNESCO series may NOT be redistributed | 56, 2769-2788 |

**RESTRICTED/permission_required (CONFIRMED, stay gated)**: the gated set, plus Energy Institute and zillow.

> **THREE SOURCES WERE REMOVED FROM THAT LIST 2026-09-06 AND THE LIST WAS WRONG ABOUT THEM.**
> `damodaran`, `defillama` and `frankfurter` are all SERVED today, and this summary still said
> "stay gated" — which is how a session reading THIS file first concludes a live source is a
> licence breach. I reached that conclusion twice in one day before checking the canonical record.
> Verified against `DATABASE_LICENSES_VERBATIM.md` and `REDISTRIBUTION_EMAIL_TRAIL.md`:
>
> * **damodaran** — WRITTEN PERMISSION 2026-07-15 ("I don't have a problem with you hosting this
>   data"), un-gated the same day. 24,687 rows live, licence row `custom-terms-damodaran`
>   (reservable, NC, attribution).
> * **defillama** — WRITTEN PERMISSION 2026-07-16 (NC, properly cited), un-gated. 24 rows live.
> * **frankfurter** — still `NEEDS HUMAN REVIEW` and still SERVED (46 rows). Its own entry says
>   the operative authority is the ECB, not Frankfurter, and asks that the ECB's policy be
>   recorded in a dedicated entry — **that entry exists and is CLEARED**. An owner one-liner
>   closes it; the attribution should name the European Central Bank.
>
> Also **fdic** below. THE RULE: this summary AGES; the canonical file and the email trail do not.
> Check both before calling anything gated — a "stay gated" line here is a hypothesis about a
> file, not a fact about the serving surface.

**Written permissions on file** (lines 25-31): comtrade (holdings must stay ≤100,000 records), kof_globalization (NC academic, cite KOF/ETH), whr — **OPEN gate**: "GRANTED in writing (Gallup/WHR) but SCOPED to the Figure 2.1 summary ONLY; currently re-gated pending trim to that scope" (line 31).

**Open / pending items:**
- **fdic** — ~~NEEDS HUMAN REVIEW, keep gated~~ → **SERVE, owner decision (Ahmed, 2026-08-17)**, corrected here 2026-09-06. The finding stands and is unchanged: no licence is stated anywhere, and the §105 public-domain inference is explicitly rejected ("'probably fine' is not a quote"). It was presented to Ahmed verbatim, including that rejection and the alternative of a permission email, and he directed "serve" — recorded in the canonical file as an informed owner decision on the 17 U.S.C. §105 federal-works basis, NOT as a licence finding. It is live today at **298,869 catalogue rows**, in `SUPPORTED_SOURCES`, not denylisted. If FDIC ever states terms, re-audit. (Writing webmaster@fdic.gov remains the way to convert the decision into a grant, and sending email is still reserved.)
- **istat, fdic, gleif** — RESEARCHER-ASSESSED single pass, "verdict field as pending that second reader" (3404-3407, 3450-3451, 3490-3491). istat itself CLEARED CC BY 4.0 (3397-3437).
- **gleif** — licence CLEARED (CC0, 3483-3517) but "the blocker here is SHAPE, not licence": entity registry, no series model fits; serving needs an entity-lookup surface = product decision (3512-3517).
- **un_wpp** — CLEARED CC BY 3.0 IGO locally, but **D1 still records NEEDS-REVIEW**; D1 must be aligned before un_wpp is ever hosted (3311-3314).
- **wid** — CC BY-NC-SA 4.0 (3113-3148): the CC BY text in the page source is COMMENTED OUT — do not cite it (3137-3139); SA means own licence row; plus a **currency condition** — Alice asked we "keep the most updated data sources", so WID must be wired to refresh, not snapshotted (3147-3148).
- **yale_epi** — CC BY-NC-SA; flags were corrected 2026-07-28 after being copied from another source's row (3151-3178).
- **iep (gpi/gti/ppi/etr)** — CLEARED CC BY-NC-SA via Ahmed's 2026-07-06 form grant (3215-3229); the earlier NEEDS-REVIEW verdict is superseded (3235-3264).
- **adb** — CLEARED via KIDB's own broader grant; attribution must carry the PRESCRIBED verbatim form "Asian Development Bank: Key Indicators Database Online (https://kidb.adb.org). Accessed on [insert date of access]." plus pass-through (3369-3393). ons_uk carve-out closed — exemptions are images/video only (3355-3367).

**etalab-2.0 date-condition precedent** (1541-1561): Etalab imposes THREE limbs — source attribution, **the date of last update of the data when known**, and no meaning-alteration; "Any future source under Etalab must satisfy all three limbs, not just attribution" (1555). Class sweep 2026-07-29 (1557): insee_bdm 101,789/101,848 dated, insee_melodi 134/139. **cepii_gravity — GATE CLOSED (1559): 1,143,250/1,143,250 dated (100%)** using the `Last-Modified` header CEPII serves on the exact hosted file (`Gravity_csv_V202211.zip`) → `2024-04-15`, "an observed publisher fact, not our fetch time and not a day invented out of a month" — writing "2022-11-01" from the V202211 stamp would have fabricated precision. Keep both facts: dataset version V202211, file re-issued 2024-04-15. Currency check (1561): V202211 is CEPII's newest release.

## Coverage headline (re-measured 2026-08-05 after loop cycles 1-2)

**127 sources scheduled, 88.0% of 11,388,693 series.** cepii_baci SERVED + scheduled 2026-08-05 (90,582 pair-grain series, verify exit 0).

**D1 CAPACITY (measured 2026-08-05, supersedes every older figure): 9.31 GB of the ~10 GB hard
ceiling, 11,378,473 series rows, ~818 B/row effective. Practical budget for ALL remaining
cataloguing: ~400-500k rows. EVERY grain decision starts from this number now (task #45 holds
the next-tier options for Ahmed). The 6.9 GB / 1,647,600-row figures cited anywhere else are
DEAD.**

Tool's own caveat: "'scheduled' is a registry fact — live, adapter built, offered a turn. It is
NOT sub-unit coverage"; for sub-unit coverage run `tools/audit_untouched_files.py --live`.

## Work queue (97 served, licence-cleared-enough, not auto-updating sources)

Key structural fact for ALL imf_* rows (updater/registry.yaml:5527-5543): the relay-era ids are relay-shaped and IMF re-keyed its datasets, so no first-hand refresh preserves the old ids. The supported path is **parallel `imf_<flow>_direct` ids from api.imf.org** (pre-authorised: new ids alongside), never overwriting — "Overwriting imf_<flow> would re-key thousands of live series to buy freshness" (registry.yaml:5538-5540). 19 `imf_*_direct` registry entries already exist (registry.yaml:5544-5998).

### NEW-COVERAGE CANDIDATES (probe-confirmed live 2026-08-05, no legacy counterpart id)

Found by the IFS-families keyword sweep; each is a build (fetcher + registry + count bump +
serve), none supersedes anything. Ignore every dated *_VINTAGE snapshot flow.

| Flow | Version | Covers |
|---|---|---|
| IMF.STA:ER | 4.0.1 | DONE 2026-08-05 (cycle 16): `imf_er_direct` SERVED — 681 C.F table ids / 10,474 series / 2,427,666 obs (15x collapse, R356 arithmetic run explicitly), verify exit 0 |
| IMF.STA:EER | 6.0.0 | DONE 2026-08-05 (cycle 17): `imf_eer_direct` SERVED — SERIES grain (2x collapse makes tables pointless), 732 series / 179,736 obs, verify exit 0 |
| IMF.STA:LS | 9.0.0 | DONE 2026-08-05 (cycle 18): `imf_ls_direct` SERVED — SERIES grain, 4,160 series / 339,635 obs (supersedes IFS's 3,049 frozen L*), verify exit 0 |
| IMF.STA:PI | 2.0.0 | DONE 2026-08-05 (cycle 19): `imf_pi_direct` SERVED — SERIES grain, 3,100 series / 447,095 obs, verify exit 0 |
| IMF.STA:PI_WCA | 1.0.0 | DONE 2026-08-05 (cycle 20): `imf_piwca_direct` SERVED — 16 aggregate series / 2,168 obs, verify exit 0 |
| IMF.STA:QGFS | 12.0.0 | DONE 2026-08-05 (cycle 21 — the LAST actionable item): `imf_qgfs_direct` SERVED — TABLE grain COUNTRY x FREQ (mid-key positions 2-3 of 7), 267 ids / 20,502 series / 1,243,439 obs (77x collapse, #45 arithmetic), verify exit 0, worker 7d5c3e76. Sidecar auto-carried — `_carry_dims_sidecar`'s first live proof |
| IMF.STA:GS_LI | 1.0.0 | DONE 2026-08-05 (cycle 15): `imf_gsli_direct` SERVED — TABLE grain (mid-key positions 3-4 of 11), 233 ids / 80,394 series (345x collapse), verify exit 0; row left open by mistake when the ACTIONABLE entry closed |
| IMF.STA:MFS_IR | 9.0.0 | REGISTERED 2026-08-05 (cycle 5) — fifth MFS flow, Interest Rates |

### ACTIONABLE — CLOSED 2026-08-07. Every row below names a RETIRED source; do not work them.

**Verified 2026-08-07 (cycle 38):** imf_dot, imf_cpis, imf_bop, imf_irfcl, imf_gfse,
imf_gfsmab, imf_gfsssuc — all **0 catalogue rows**. They were retired with the other legacy
IMF ids (see "IMF LEGACY RETIREMENT — EXECUTED IN FULL" below), so a row here that still
reads "prove/promote" is describing something that no longer exists. The one exception is
**imf_ifs (100,706 rows, still catalogued)**, and its own note already records the verdict:
IFS's mnemonics were re-coded semantically with 0 root-code overlap in every family, so no
mechanical supersession is possible and it stays SERVED-FROZEN.

The table is kept for its per-source research (which successor flow replaced what, and why
some searches are dead ends) — not as a work list.

### (historical) ACTIONABLE (26 sources / 996,987 series) — build/promote the publisher-direct sibling; legacy relay ids stay frozen

| Source | Series | Known notes |
|---|---|---|
| imf_dot | 101,000 | IMF RENAMED the flow: successor is IMTS (IMF.STA v1.0.0, "formerly Direction of Trade Statistics"). `imf_imts_direct` registered + heavy-matrix 2026-08-05 (cycle 2, #104); NO flow id contains DOT — do not search for one |
| imf_cpis | 100,783 | RENAMED: successor IMF.STA:PIP v5.0.0 'Portfolio Investment Positions by Counterpart Economy (formerly CPIS)'. imf_pip_direct registered 2026-08-05 (cycle 3) — NOT the World Bank's `pip`, never abbreviate |
| imf_ifs | 100,706 | MAPPED at topic level 2026-08-05: BOP 15,539 / MFS 31,156 / reserves 6,916 / trade 2,638 / GFS 4,343 / prices 1,339 all have SERVED direct successors, but IFS's own mnemonics (BCAXF, RAFA, TMG) were re-coded semantically — 0 root-code overlap in every family, so NO mechanical supersession is possible; legacy stays served-frozen. Families with NO successor flow yet: labor L* 3,049, production/GDP A*/N* 6,903, housing H* 7,558, exchange rates E* 5,918, numeric-prefix legacy 15,347 — probe IMF for ER/labor flows before calling them retired |
| imf_bop | 99,636 | `imf_bop_direct` already registered (registry.yaml:5664) — prove/promote |
| imf_cdis | 97,723 | RENAMED: successor IMF.STA:DIP v12.0.1 'Direct Investment Positions by Counterpart Economy (formerly CDIS)'. `imf_dip_direct` SERVED 2026-08-05 (cycle 4, #106): 776,752 series via 5,180 table ids, key is 5-part with counterpart FIRST (table dims at positions 2/4/5) |
| imf_mfs | 88,271 | DONE 2026-08-05 (cycle 5, #107): ALL FIVE successors SERVED — MFS_DC (539 ids/36,506 series), MFS_MA (468/3,016), MFS_OFC (231/4,704), MFS_FMP (207/276), MFS_IR (510/3,382) — 1,955 catalog ids / 47,884 series total, COUNTRY x FREQ grain (C.F.I saves nothing here: TYPE_OF_TRANSFORMATION ~1.02/combo). All five in the heavy matrix; legacy stays served-frozen (#46) |
| imf_irfcl | 54,126 | `imf_irfcl_direct` added 2026-08-04, vintage IRFCL:12.0.0 verified live (registry.yaml:5694-5715) |
| imf_gfsr | 52,055 | RESOLVED by coverage comparison 2026-08-05: gfsr is GFS REVENUE (not the stability report) and 61 of 74 of its bare G-codes are in the served imf_gfssoo_direct store as _T-suffixed successors (G111->G111_T). No separate revenue flow exists; the 13 unmatched are deep grant/memo detail SOO no longer carries. The gfse pattern: covered, no build. NOTE: QGFS v12.0.0 (Quarterly GFS, IMF.STA) is live and UNREGISTERED — candidate new build, ignore its *_VINTAGE snapshots |
| imf_gfse | 48,750 | Covered by `imf_gfssoo_direct` — GFS_SOO carries legacy gfse G26* codes; 475,049 series, live:false, **needs its own runner** (registry.yaml:5798-5825) |
| imf_gfsmab | 43,179 | Also covered by `imf_gfssoo_direct` (G11*/G12* codes; same runner blocker) |
| imf_gfsssuc | 36,901 | `imf_gfsssuc_direct` registered, live:false — needs own runner, too big for daily job's ceiling (registry.yaml:5854) |
| imf_gfscofog | 34,731 | `imf_gfscofog_direct` registered, live:false — same runner blocker (registry.yaml:5826) |
| imf_gfsibs | 29,390 | Corresponds to `imf_gfsbs_direct` (GFS_BS), live:false (registry.yaml:5889) |
| imf_cpi | 28,420 | `imf_cpi_direct` added 2026-08-04, vintage CPI:5.0.0 verified (registry.yaml:5716-5737) |
| imf_gfsfalcs | 20,249 | Corresponds to `imf_gfssfcp_direct` (GFS_SFCP), live:false (registry.yaml:5917) |
| imf_fsire | 18,620 | MEASURED 2026-08-05: 0 of 68 fsire indicator codes appear in any FSI-trio store at ANY decomposition level (exact, tail, segment) — NOT absorbed, and no matching flow among the 222 advertised. Joins imf_pgi in the no-successor class; legacy stays served-frozen |
| imf_psbsfad | 14,018 | DONE 2026-08-05 (cycle 7): `imf_psbs_direct` SERVED — 86 C.F table ids / 14,018 series (EXACTLY the legacy count, R75's same-dataset proof) / 209,229 obs, verify exit 0. Agency IMF.FAD. Legacy stays served-frozen (#46) |
| imf_pgi | 8,891 | NO matching flow in the 222 advertised (probed by name+keywords 2026-08-05) — probable full retirement (the G20 PGI initiative); candidate for the RESERVED/retired class, not a build |
| imf_bopagg | 7,801 | DONE 2026-08-05 (cycle 6): `imf_bopagg_direct` SERVED — 208 C.F table ids / 7,839 series / 140,907 obs, verify exit 0. 6-part keys with a sometimes-EMPTY phantom part; 2 GX aggregate codes unnamed (DIP class). Legacy stays served-frozen (#46) |
| imf_pctot | 4,320 | DONE 2026-08-05 (cycle 9): `imf_ctot_direct` SERVED — 360 C.F table ids / 4,320 series (EXACTLY the legacy count, R75) / 1,264,128 obs, verify exit 0. Agency IMF.RES. Legacy stays served-frozen (#46) |
| imf_unsdg_imf_inputs | 2,515 | DONE 2026-08-05 (cycle 10): `imf_sdg_direct` SERVED — SERIES grain, 2,577 series / 42,789 obs, verify exit 0. 16-part UN-SDMX keys; titles via the IAEG-SDGs codelists (dimension-level enumeration fallback + _T skip added to imf_direct_titles). Sidecar rename bug found: publish strands _staging_*.dims.json — fixed for SDG by R2 copy; class check pending |
| imf_pgcs | 2,262 | DONE 2026-08-05 (cycle 12): `imf_icsd_direct` SERVED — SERIES grain, 3,195 series / 155,840 obs (a coverage SUPERSET of the frozen 2,262), verify exit 0. First source whose dims sidecar arrived canonically via the carry fix. Legacy stays served-frozen |
| imf_namain_idc_n | 1,926 | DONE 2026-08-05 (cycle 11): `imf_namain_direct` SERVED — SERIES grain, 1,969 series / 86,928 obs, verify exit 0. 22-part ESA/SNA keys decoded via the carried dims sidecar + the _Z placeholder skip. Legacy stays served-frozen |
| imf_fiscaldecentralization | 8,398 | DONE 2026-08-05 (cycle 13): `imf_fd_direct` SERVED — SERIES grain, 8,398 series (EXACT legacy count) / 160,957 obs, 0 title fallbacks, verify exit 0 |
| imf_hpdd | 191 | DONE 2026-08-05 (cycle 14): `imf_hpd_direct` SERVED — SERIES grain, 191 series (EXACT legacy count) / 9,628 obs, verify exit 0 |
| imf_gender_equality | 295 | DONE 2026-08-05 (cycle 15): ALL FIVE GS flows SERVED — LGRGHTS 8,084 + LEPM 973 + SDO 7,599 + ATF 12,057 (series grain) + LI 80,394 via 233 C.F table ids (mid-key positions 3/4, the #45 arithmetic at a 345x collapse) = 109,107 series total, verify exit 0 each. Legacy pair stays served-frozen |
| imf_gender_budgeting | 288 | VERDICT 2026-08-05: NO successor — 0 of 24 GB_* codes in ANY of the five GS family stores (prefix-tolerant, positive control passed) and no flow matches by name. Joins fsire/pgi in the no-successor class; legacy stays served-frozen |
| imf | 131 | RECONCILED 2026-08-05 (cycle 21 close): the audit is CORRECT — the registry entry (registry.yaml:2581) has NO `live:` key (parsed and verified), is absent from the heavy matrix, and so was registered but never promoted. Promoting it would have jobs/ingest_imf_full.py re-pull whole dataflows over the store the 131 retained legacy ids resolve against — the #46 re-key class, RESERVED. Joins the served-frozen legacy set |

### HEALTH-GATE TRIAGE (classified 2026-08-05, cycle 22 — after the last ACTIONABLE build closed)

The daily runs had been red for 2+ days on 36 ATTENTION sources. Classified by NOTE (one
query), not source-by-source: 5 designed budget-slices (abs/dst/ecb/ssb/stat_estonia —
healthy, in-progress), 12 coherence, 19 assorted. Root causes fixed this cycle:

| Item | State |
|---|---|
| §5.7 punished partial catalogue coverage harder than zero (R359) | FIXED b7bee0d9/8dc5cbec: proven-uncatalogued residue = non-demoting `csv coverage note:`; zero-mapped-with-rows + derive failures still demote. Clears statfin/snb/imf_fas_direct/unesco_natmon/unesco_sdg/who_sdg as they re-attempt |
| defillama: NC grant advertised commercial_ok=1 for 20d (R358) + bare cursor keys froze all 24 served CSVs | **PROVEN GREEN** 2026-08-05 run 31054705327: `ok defillama/_all`, gate `OK defillama`, first CI success ever; coverage note carries the 2,645 dark-family keys honestly |
| bfs: cursor keys dropped the `BFS:` store prefix — 582/582 unmapped every run | **PROVEN GREEN** run 31054927114: `ok bfs/_all`, 581/582 mapped+derived, gate `OK bfs`; the 1 residual is a genuinely-new uncatalogued table |
| census: cursors were per-series store keys ('eits/advm3\|dim=val\|…') vs a table-grain catalog ('census:eits__advm3', split parts '#part') — 12,019/12,019 unmapped | FIXED cb051654 (cycle 23). The cloud "proof" was INVALID (R362 — keyless, 45 false breaks); the REAL proof ran 2026-08-06 on its designed route (run_local_heavy -Only census -Force): 45 flows walked WITH the key, ~47k tail rows merged+published (+23,283 statenaics, +17,075 enduse…), the new cursor code clean throughout — ended transient_fail on a census.gov connection reset at a late flow after 117 min. Merges stood; next pass's tails are tiny and complete the green. Follow-up CLOSED: the 22 legacy series-grain ids re-derived 22/22 |
| adb 8,686 / fhfa / imf_fsi* / imf_gfssoef/ssuc "unmet" verdicts | MEASURED stale: adb maps 3,000/3,000 against today's catalog — the 08-03 verdicts predate the R2 refreshes; self-clear on re-attempt |
| eia "49,998 unmapped" | The 7-row sliver catalog vs 3.8M-series store is #37's RESERVED table-grain decision; workstation route derive-all keeps its 7 served CSVs coherent locally |
| Stale-verdict cohort (adb, fhfa, imf_fsi*, imf_gfssoef/ssuc, usda, worldbank_wdi) | Self-clears: their catalog gaps were closed by the 08-04/08-05 R2 refreshes (R271 class); verdicts age out as the rotation re-attempts each (R277) |
| dst (#110, the R355 manifest fix) | DRAINED + MEASURED LEVEL 2026-08-06: backlog 2,317 → 73 due/day; publisher AUS07 newest = 2026M06 = our store max (66d obs_age is honest publication lag under its monthly data_cadence). Residual "1/73 transient" is ordinary retry churn — goes green on the first 0-transient run. #110 CLOSED |
| insee_bdm 201/201 + insee_melodi 129/144 transient-failed (verdicts 07-31) | RE-VERDICTED 2026-08-06 run 31058253388 (2h11m, within its 250-min budget): BOTH RECOVERED — the outage passed (endpoints probed alive). bdm merged +254,629 rows; its derive was budget-cut at 43,354/77,501 → which exposed R361 (below). melodi is pure budget-rotation now (15 attempted, none failed, 130 deferred) |
| stat_slovenia 1/2 "returned 200 but parsed 0 rows" (08-04) | ALL 4 CLASSIFIED from live SURS metadata + a reproduced boundary POST (cycle 28, ee9f6fe0): **2221405S** = REAL FIX — SURS pre-lists the next period ('2024') before publishing; the boundary body returns all-null values and `bool([None]*36)` read as "non-empty" → false structural every sweep; `_body_has_data()` now requires a non-null value (3 tests). **1506815S** (2002/2007 agri census) + **1012308S** (single-year 2012; category dim mis-flagged time=True) = archival, correctly 'confirmed'. **1517309S** = DELIBERATELY DECLINED: the fix would be the flagged-axis fall-through that core/pxweb.py refuses BY DESIGN — scb's Region codes (0114..2584, many inside the 1500-2100 sanity window) became years across 87,358 rows through exactly that door (R331), and no cheap guard reliably excludes that shape. One pig-forecast table is not worth re-opening it; if ever wanted, a per-table override, never a resolver rule |
| R361: csv_retry_queue was WRITE-ONLY — "retried next run instead of lost" had no reader; insee_bdm parked 43,354 | FIXED 2f868fa9 (cycle 27): run_once drains per source after the fresh derive (cap 20k/run), successes cleared + catalog-synced, refailures stay queued WITHOUT demoting (R359 must not return through this door). Under r2 an id drains when its file is next on the runner |
| cso: up to 222 matrices "no subject mapping" retried forever, ~45% of every budget (verdict 08-03) | **PROVEN** run 31073851494 (2026-08-06): mapping churn GONE — zero unroutable prints, +6,004,966 rows merged in one 34-min pass. Residual partial = 22 CIA*/CIS* derives "zero rows matched in 12 files" (the r2 file-locality class): queued, drains via the R361 reader when their subject parquets next rewrite |
| hagstofa 7/1096 perpetual "structural" (KOS*/CEN* archival event cross-tabs) | FIXED a35713fd (cycle 25): probed live — KOS03190 has NO time variable (Municipality/Age/Sex, year in title); stored max >=2y old now classifies frozen-archive 'quiet', recent max still structural |
| worldbank_wdi 10,255 unmapped every run | **PROVEN GREEN** run 31073851494: `ok worldbank_wdi/_all` (37-min pass) — indicator-grain cursors map |
| ~~WATCH: 06:00Z cron missed 2026-08-06~~ RESOLVED: the cron FIRED at 08:12:40Z (event=schedule, run 31083964702) — ALIVE, lagging 2h12m (heavy GitHub cron delay, not death) | The arriving scheduled run cancelled the manual replacement (31081010360) per the concurrency policy and performs the identical catch-up. Cycle 29's ofr diagnosis stands: its RED-DATA was the gap's measured cost (publisher 08-04 vs store 08-03, fetcher healthy) and clears in this run. Residual lesson: a 2h+ cron lag on a daily-cadence gate briefly reddens fast daily sources — expected, self-healing |
| fhfa bare-key cursors (07-30 verdict) | ESCALATED to cycle 30 (6ccab725): today's rotation DID run with the prefix fix, but the 50k cursor cap filled with annual_* series (2025-12-31) before hpi_master's monthly ones — a 218d phantom age on data measured LEVEL with the publisher (store 2026-05-01 = master yr2026 p5). Cursors now collect hpi_master-first. The forced rebuild went no_change (correctly — all 9 upstream files unchanged; --force overrides the cadence gate, not the vintage check), so the red persists as a DOCUMENTED PHANTOM (data proven level with the publisher) until FHFA's next release (~Aug HPI / Aug-26 quarterly) triggers the real rebuild and the fixed cursor order clears it permanently |
| defillama per-chain + per-entity families (23 chain series data, protocols/yields) | The S1 fetcher refreshes only bulk aggregates; jobs/ingest_defillama.py owns per-entity and nothing schedules it — per-chain series data frozen ~June. Candidate: schedule it on the workstation route, or catalogue the bulk families (headroom decision #45) |
| eurostat "UNSTABLE 'LAST UPDATE=' series_key — run the one-time re-key" | #71/#80: the re-key is a SERVED-id change = RESERVED (#46 class) |
| Transient cohort (worldbank_esg 8/9, ipea 298/1491, idb 10/40, ember 4/48, ksh 1/60, sec_edgar 1/8) | ALL upstreams probed ALIVE 2026-08-06 (idb via its REAL CKAN endpoint data.iadb.org — a guessed URL 404'd first, the R61 trap): passed outages/throttles; rotation clears them under the R359-fixed green path. No work |

### RESERVED (71 sources) — decision belongs to Ahmed; do not work

| Source | Series | Why reserved |
|---|---|---|
| unctad_* (38 ids: tabbapotta 29,358; rfia 24,720; gdpgbtoevbkoeatasa 21,158; sbtisvsaga 7,920; gasbtoia 6,776; fdiiaofasa 5,107; gasbeaiogasa 5,076; tabmcioeaiopa 4,250; tabmscioeaiopa 4,250; gasbtbia 3,402; sbeaiotsvsaga 3,010; gdptapccac2pa 1,734; soigapotta 1,226; taupa 898; rgdptapcgra 867; bopcaba 842; mpcadioeaia 816; lsciq 760; mttasa 704; cpia 637; mtba 584; srbca 414; sotwmfvbcoboa 373; reericba 352; mttgra 351; lscia 344; reerigdba 333; tabpcioeaia 308; neera 280; cpta 177; mfbcoboa 155; mmcascioeaiopa 86; fmcpa 50; cpa 50; cioiuibbicoeair4a 15; fmcpia21 14; wstbtocabgoea 8; ciocgeaia 8) | 127,413 total | Upstream (UNCTAD Data Hub) re-coded ids; relay was 1,581 days stale (CLAUDE.md:18) and is banned; no unctad entry exists in registry.yaml; refreshing under new ids = re-key, RESERVED (CLAUDE.md:69-70) |
| imf_fsi | 73,288 | IMF publishes NO "FSI" dataflow; measured 2026-08-01 all 73,288 ids are relay-shaped; three `imf_fsi{c,bsis,cdm}_direct` are the supported path — "Retiring or re-keying 73,288 live ids is the owner's call, not a build task" (registry.yaml:2678-2691) |
| imf_fas | 13,960 | Direct sibling LIVE (registry.yaml:5564); crosswalk ~0% (registry.yaml:5536-5538) — only the retire/re-key decision remains |
| imf_world | 2,268 | Direct LIVE (registry.yaml:5584); crosswalk ~0%; same retire decision |
| imf_fdi | 1,728 | Direct LIVE (registry.yaml:5544); crosswalk 95.3%; same retire decision |
| imf_afrreo | 1,654 | Direct LIVE (registry.yaml:5604); ~100% coverage; same retire decision |
| imf_whdreo | 322 | Direct LIVE (registry.yaml:5979); crosswalk 56%; same retire decision |
| imf_apdreo | 265 | Direct LIVE (registry.yaml:5624); crosswalk 100% by code; same retire decision |
| imf_cofer | 154 | Direct LIVE (registry.yaml:5644); crosswalk ~0% (currency moved into its own dimension); same retire decision |
| imf_fm | 1,356 | Direct feed has **9%** of relay's series — switching to a thinner feed is RESERVED (CLAUDE.md:77-78; registry.yaml:5540-5543) |
| imf_mcdreo | 1,095 | Direct feed has **57%** of relay's series — same reserved class (CLAUDE.md:77-78; registry.yaml:5540-5543) |
| unesco_clte | 23,868 | UNESCO culture/innovation 4 — Ahmed's call. Precedent: GATED stays out because only 12/1,230 legacy indicator codes exist in the current UIS API (api/worker/src/util.ts:191-192); same currency question applies |
| unesco_inno | 18,909 | Same |
| unesco_film | 8,527 | Same |
| unesco_cltt | 6,226 | Same |
| fao_* (18 ids: ql 20,179; ga 15,018; ge 11,813; gt 10,506; gb 6,980; rp 5,440; gn 4,761; gl 3,057; gf 2,591; gy 2,491; ic 2,468; gr 617; es 595; ep 519; ew 169; ae 164; af 162; ec 49) | 87,579 total | FAOSTAT restructure question — Ahmed's. Precedent to reuse when he decides: fao_qcl went direct 2026-07-28 and relay-era ids turned out to BE FAOSTAT's own codes, 98.2% reproducing exactly (registry.yaml:6061-6075) |
| hf_equities | — | HF equities family — not in registry, no fetcher, no state ever (docs/runbook/hf_equities.md); belongs to Ahmed's hfdatalibrary pipeline decision |
| insee_sdmx | — (not in queue; not served) | Needs full re-crawl: store unusable — 10.8M rows under 817 keys, all built from observation attributes (tools/derive_statcan_tables.py:53-55) |
| unsdg | — (not in queue; denylisted) | Licence CLEARED 2026-07-21 (DATABASE_LICENSES_VERBATIM.md:3106) but sits on the denylist safety floor (api/worker/src/denylist.ts:72); un-gating a denylist entry is Ahmed's |
| norgesbank | — (not in queue; denylisted) | Same: CLEARED NLOD 2.0 (DATABASE_LICENSES_VERBATIM.md:3105) but on denylist floor (api/worker/src/denylist.ts:64) |

Cross-check: 26 actionable + 71 reserved = 97 queue sources.

COVERAGE: read lines 1-137 (complete file, 137 lines) of E:/research/econfindatalibrary/CLAUDE.md, last line read: `- **A budget bounds only the failure mode it measures** (time ≠ memory). R72.`
COVERAGE: read lines 9-63 and 3087-3566 (end of file) of E:/research/econfindatalibrary/DATABASE_LICENSES_VERBATIM.md in full, plus grep-targeted excerpts of lines 1541-1565 (etalab/cepii), 799-823, 1107-1125, 1282-1294, 1580-1609, 1991-2008, 2769-2788, 2994-3016 (the DISPUTED details) and all `^##`/`^###` headers; the middle (lines 64-3086) was NOT read line-by-line — per task instructions only headers/GATE/DISPUTED/etalab were extracted from it. Last line read: `needed under a different arrangement.` (line 3566, end of file).
## IMF LEGACY RETIREMENT — EXECUTED IN FULL 2026-08-07 (permission granted ~21:40, all done by ~23:55)

**Class A done: the legacy sources are all retired archive-first, with zero failures** (archives at
r2://econ-data/archive/retired/<src>/). Registry and util.ts resolver entries removed,
deploy 1fd30232, all retired ids live-absent (present +
successor controls), coherence refresh 2026-08-07b with every shrink declared. whr UN-GATED in
the same deploy after its 178 tainted CSVs purged (SERVED, verify exit 0). **B2 ANSWERED: KEEP
ALL FOUR** (fsire, pgi, gender_budgeting, ifs remainder stay served-frozen — Ahmed: "just keep
them.. no need to crawl"). gfsfalcs still held pending its successor check. MEASURED RESULT:
D1 9.42 GB → 8.71 GB (10,535,584 rows) — the #45 split DEFERRED; coverage 70.5% of sources /
96.0% of series auto-updating. Original plan below for the record.

## (original plan) IMF LEGACY RETIREMENT PLAN (AUTHORIZED by Ahmed 2026-08-06: "no bookmarks... refresh to match publisher... I need a clean database")

Inventory measured 2026-08-06: 40 legacy (non-direct) imf sources, 1,122,144 catalog rows.
Retiring frees ~1M D1 rows — likely DEFERS the #45 split entirely (D1 hard cap is 10 GB/db;
the size shrinks after cleanup).

**Class A — RETIRE NOW (full/superset successor live and proven):** dot→imts, cpis→pip,
cdis→dip, mfs→MFS×5, irfcl→irfcl_direct, bop→bop_direct, cpi→cpi_direct,
psbsfad→psbs (EXACT 14,018), pctot→ctot (EXACT 4,320), fiscaldecentralization→fd (EXACT
8,398), hpdd→hpd (EXACT 191), unsdg_imf_inputs→sdg, namain_idc_n→namain, pgcs→icsd,
gender_equality→GS×5, fas→fas_direct, bopagg→bopagg_direct, fdi→fdi_direct,
gfsr/gfse/gfsmab→gfssoo (61/74 measured; the 13 unmatched are detail SOO no longer carries
= publisher's current scope), gfsssuc→direct, gfscofog→direct, gfsibs→direct.
(gfsfalcs: verify its direct successor exists before including.) ~1.02M rows.

**Class B1 — BUILD DIRECT FIRST, then retire (live IMF dataflows, no direct built yet):**
CORRECTED 2026-08-06 (cycle 32, the R343 label-vs-system check): **weo and commodity need NO
build** — `imf_weo` (DataMapper API, live, no_change 2026-08-03) and `imf_commodity` (live, ok
+9,788 rows 2026-07-28) are ALREADY publisher-direct fetchers maintaining their own catalogued
ids; they retire nothing and nothing supersedes them. cofer/world/afrreo/apdreo/whdreo/fdi/fas
directs were already LIVE. The genuinely-missing builds were mcdreo + fm:
**mcdreo — DONE 2026-08-06 (cycle 32): `imf_mcdreo_direct` SERVED — 623 series, verify exit 0,
worker 21a17009, confirming run no_change.** **fm — DONE 2026-08-06 (cycle 34): `imf_fm_direct`
SERVED — 128 series / 5,077 obs (FM v5.0.0, IMF.FAD), verify exit 0, worker 0d011df0; adopted
from a concurrent session that died uncommitted, validated line-by-line before commit
(count bumped in the same commit). CLASS B1 IS COMPLETE.** Remaining non-IMF builds: whr primary-provenance
rebuild, unsdg + norgesbank rebuilds from upstream (their R2 residue was purged 2026-07-23 —
un-gating = a build, not a toggle), unctad 38 (surveyed cycle 33, blocked on Ahmed's free
UNCTADstat API key — see scratchpad survey), unesco 4. Also: imf (131, never-promoted entry)
folds into the retirement wave.

**Class B2 — PUBLISHER-DISCONTINUED, one-line keep/delete list for Ahmed (NOT re-crawlable):**
fsire (18,620), pgi (8,891), gender_budgeting (288), the ifs remainder (subset of 100,706
after the ER/EER/LS/PI families are subtracted). Deleting loses data that exists nowhere
upstream; keeping contradicts "clean". Awaiting his one line.

**unsdg REBUILD — IN PROGRESS (cycle 38, surveyed 2026-08-06; next cycle executes):**
norgesbank's twin (Ahmed's answer #5 authorizes the serve; UNdata licence CLEARED, ledger
line 771). Store purged 07-23; API probed live: Series/List = exactly 713 codes, current
release 2026.Q2.G.01 (the release tag is the vintage — the fetcher's content-hash design is
right). GRAIN DECIDED by #45 arithmetic: store keys are <seriesCode>:<geo>|dims (~353k
distinct — the old digest's "353,081 unmapped" number); catalogue at SERIES-CODE grain =
713 rows (~0.15% of headroom), the ilostat pattern; the key shape fits _resolve.py's
_FLOW_GRAIN prefix mechanism (flow id = seriesCode prefix). BEFORE re-registering, the
dead-code fetcher needs TWO fixes: (1) `codes = codes[:budget]` is an R190 fixed-prefix
truncation — add load_rotation/save_rotation + rotate_after (statfin pattern) so bounded
runs cover all 713 across ticks; (2) accumulate-then-merge is the R249 kill=discard class
under the 45-min cap (~713 GETs at 7-9s ≈ 95 min) — merge in chunks inside the loop, and
set a max_series default that self-bounds ≈30 min (~200 codes/run → 4 runs = full backfill).
Also label the bare tally calls. THEN: registry re-add (count bumped in the same commit), CI
backfill runs (~4 forced), flow-grain catalogue tool pass (713 rows + _FLOW_GRAIN entry),
derive at flow grain, refresh, D1, util.ts, denylist floor pin removal (unsdg is pinned —
same barro_lee precedent, Ahmed's authorization), deploy, verify.

**AUTHORIZED + EXECUTED 2026-08-06 (Ahmed: "yes, remove hf, owids, and trim whr" / "yes match
publisher for unctad unesco"):**
- hf_equities DELISTED: its metadata-only rows deleted from catalog.db + D1
  (tools/delist_source_rows.py — deletes rows, NEVER touches R2; distinct from retire_source.py),
  removed from util.ts, deployed 21a17009, live /v1/sources absence verified with present
  control. 0 R2 objects ever existed for it.
- whr REBUILT from PRIMARY provenance 2026-08-06 (cycle 35) and READY — un-gate BLOCKED on the
  R2-deletion permission. Fetcher rewritten to files.worldhappiness.report (newest Figure-2.1
  listing link, real ETag/CL vintage, NO third-party fallback); publisher 403s GitHub runners so whr is
  run_location: local (proven: local pass merged WHR26 13,397 obs / 1,749 series, state pushed).
  Catalogued 1,749 (whr-granted licence: reservable, NC, attribution), derived, D1-synced.
  RESIDUE (R364): 178 mirror-era CSVs on R2 under series/whr%3AWHR%3A (the derive walked both
  shards) — unreachable behind the 451 denylist; legacy shard quarantined at
  data/_quarantine/. WHEN THE DELETION PERMISSION OPENS: purge the 178 whr CSVs and the gated
  residue, THEN remove whr from denylist.ts, deploy, verify 451→200 + verify_source_served
  exit 0. Serving before the purge would expose ungranted mirror-provenance ids.
- unctad (38 legacy ids): "match the publisher" CONFIRMED — build new-id successors from the
  UNCTAD Data Hub at current scope (surveyed cycle 33; blocked on Ahmed's free UNCTADstat API
  key); legacy ids then retire via Class A.
- unesco culture/innovation (4) — CLOSED 2026-08-06 (cycle 36) as PUBLISHER-DISCONTINUED,
  measured twice: (a) the current UIS API carries clte 21/408, film 1/76, cltt 0/34, inno 0/638
  of our indicator codes (unesco_dem.py's own measurement); (b) the publisher's bulk page
  (databrowser.uis.unesco.org/resources/bulk) lists NO culture/film/innovation file in the
  current 202602 release — only dated archives (CLTEARCHIVE-JUN2019, CLTTARCHIVE-JUN2021,
  FILM archive, INNOARCHIVE-APR2017, SCIARCHIVE-MAR2021). Our served 2022-era snapshots are
  equal-or-newer than every archive, so a re-ingest adds nothing. Verdict: the four stay
  SERVED-FROZEN as archival data (matching the publisher's own archival posture); no fetcher
  is built (a fetcher on a frozen archive transfers zero information — the R73 class). They
  join the no-successor set; deletion, if ever wanted, is re-crawlable from the archive zips.

**Retirement pipeline per source (tools/retire_imf_legacy.py, to build on the
purge_unpermitted_r2.py pattern):** archive primary parquet → delete catalog.db rows →
delete D1 rows → remove from util.ts SUPPORTED_SOURCES → registry retire + count bump
(same commit, R347) → R2 purge (series/ CSVs + clean_full/ store, terminated prefixes,
guard imf_*_direct!) → wrangler deploy → live /v1/sources absence check → refresh_r2_catalog
→ coverage re-measure. First batch: the EXACT quartet (psbsfad, pctot,
fiscaldecentralization, hpdd) to prove the pipeline.

## cso / ons_uk / insee_melodi — resolver FIXED; the residue is staleness, not absence

**2026-08-07 (cycle 38). Read the correction before acting on the commit message**: commit
5e938746 said these three sources' "downloads were broken". That is WRONG and is logged as
R371. What was measured, and what is true:

- The client resolver DID return 0 rows for all three (cso 7,896 ids, ons_uk 42,
  insee_melodi 139; positive control stat_latvia returned 42). cso had no resolver entry at
  all; ons_uk/insee_melodi put dataset identity in the FILENAME. Both fixed — cso joins
  `_FLOW_GRAIN` (7,606 of 7,896 natives now resolve against the FULL R2 store),
  ons_uk/insee_melodi get `_resolve_file_grain` (42/42 and 139/139).
- **Users were never cut off.** The Worker serves PRE-DERIVED CSVs from R2, not the
  resolver. All 7,896 / 42 / 139 CSVs are present with real content (medians 14 KB /
  2.9 MB / 1.2 MB, zero header-only), last written 2026-07-29.
- **The real defect is FROZEN DATA.** The daily derive is what goes through the resolver, so
  "csv_derive failed 22/22" meant those CSVs could not be refreshed — stale since 2026-07-29,
  not missing. The fix restores refreshability; confirm on the next scheduled cso run that
  the csv_derive failure count drops to 0 and the CSVs get a newer LastModified.

Open, measured, not yet actioned:

- **cso: 290 catalogue natives have no rows in the R2 store** (7,606 of 7,896 resolve). They
  still have CSVs on R2, so they serve a snapshot the store can no longer regenerate —
  orphaned relics of the pre-#78 matrix repair. Decide per matrix: re-fetch from PxStat, or
  delist the row AND purge its CSV. Do not leave a served CSV whose provenance is a
  superseded store.
- **insee_melodi coverage: we hold 79 of the publisher's 145 dataflows** (live
  `/dataflow/all`, measured 2026-08-07 — 132 DS_*, 13 DD_*). 66 are a fetchable gap; the
  fetcher enumerates every flow each run but is budget-bounded, so confirm it is actually
  rotating toward them rather than re-tailing the same 79. 5 store files name flows the
  publisher no longer lists (frozen archive, fine).
- The earlier "insee_melodi: 55 catalogue rows with no store data" was FALSE — a LOCAL disk
  listing (84 files) for a cloud-backend source whose R2 store holds all 139. R366/R371.

### cso batch ordering + the 290 holes (cycle 38, 2026-08-07)

Measured, all against the live publisher and the real store:

- CSO publishes **12,908** matrices. Our store holds **7,608**. The revision cursor
  (`_collupd.json`) held **61** — it restarted empty when `_write_cursor` was blob-routed on
  2026-08-03 — so nearly everything looked "changed" and newest-first re-pulled matrices we
  already had.
- A cso run is **2,017.8 s for 60 matrices** (~34 s each) against a 45-min cap, so the bound
  is TIME. Raising `MAX_TABLES` cannot help.
- Of the **290** catalogued matrices with ZERO store rows, only **4** were in the next 60 and
  the last sat at queue position **11,945** (~200 runs).

SHIPPED: `_held.json` (what the store can serve, seeded 7,608 by `tools/seed_cso_held.py`,
confirmed on R2, extended per run from `pulled_ok`) + `order_changed()` — unheld first,
newest within group. Re-measured: orphans in the next 60 go **4 → 31**, last orphan
**11,945 → 5,142** (~86 runs). A 2.3x improvement, NOT a fix.

RUNNING: targeted backfill of the **263** orphans CSO still publishes, via
`CSO_ONLY_MATRICES` (~2.5 h in one pass). The other **27** are absent from ReadCollection: `A0207 A0208 A0209 B0207 B0208
B0209 B0212 C0424 C0427 C0429 C0438 CD820 E1004 E1018 E1033 E1036 E1037 E1038 E1039 E1042
E1043 E7043 NAA02 NAA03 NAA04 NQQ34 NQQ38`.

> **CORRECTED 2026-08-30 (R510/R511). "Cannot be re-fetched" was FALSE, and it was the
> load-bearing half of the archival verdict.** Probed live, all **27 of 27 return data**
> — 135,875 cells — with a bogus-matrix control returning none. Absence from
> `ReadCollection` is absence from a CATALOGUE, not a statement about what the publisher
> serves; `ReadDataset`/`ReadMetadata` answer for every one. The same mistake covers 495
> catalogued matrices in total, and the real defect is ours: `cso.py` builds `changed`
> from that listing, so anything it omits could never be selected for a re-pull. Fixed by
> taking vintages from `Navigation_API.Search` (13,660 matrices, 495/495 coverage) and
> giving the previously-invisible set its own queue priority class.
>
> These 27 are not in `_held.json` (zero store rows), so the fetcher cannot discover them
> on its own — reach them with `CSO_ONLY_MATRICES`, which is now in the fold scope. Do NOT
> delist them and do NOT record them in `discontinued.yaml`: that file's bar is "the
> publisher retired it, so no fetcher can exist", and every one of these is fetchable
> today.

### insee_melodi coverage (cycle 38, 2026-08-07)

The publisher's `/dataflow/all` lists **145** flows (132 `DS_*`, 13 `DD_*`); we hold **79**.
So **66** are a fetchable coverage gap, and 5 of our files name flows the publisher no
longer lists.

The obvious hypothesis is the R190 rotation class: `update()` iterates `for flow in flows:`
under a `Deadline` with NO bookmark, so every run restarts at the head of the list and the
tail should never be reached. **TESTED AND REFUTED** — if that were the cause our holdings
would be a PREFIX of the publisher's order, and they are not: we hold 62 of the first 79
and 17 of the last 66, spanning positions 0..144 of 145. List-order truncation does not
explain this gap, so do NOT ship a rotation bookmark on that story (R257: a hypothesis that
fits the symptoms and cites a real mechanism is exactly what a wrong diagnosis feels like;
the tell is the unmeasured quantity it depends on).

PROBED 2026-08-07 — the 66 are NOT one population. Four named misses, asked directly:

| flow | result | verdict |
|---|---|---|
| `DS_FECONDITE` | HTTP 200, **0 observations**, 527 B — with NO params and with `startPeriod=1990` | publisher-empty |
| `DS_MORTALITE` | HTTP 200, **0 observations**, 526 B — same both ways | publisher-empty |
| `DS_FLORES_A17` | HTTP 200, **10,000 observations**, 3.70 MB in 7.5 s | REAL DATA, should be held |
| `DS_PRENOM` | HTTP 200, **10,000 observations**, 2.74 MB in 5.6 s | REAL DATA, should be held |

So at least two causes, needing opposite responses:

1. **Publisher-empty flows** — listed in `/dataflow/all`, serve nothing at any period. Not
   ingesting them is CORRECT; they must never be catalogued either (a catalogue row with no
   data is the R29 violation). Count them before deciding anything about the 66.
2. **Large paginated flows** — 10,000 observations is the page cap, so these are multi-page
   pulls of genuine data that we simply do not have. This is the actionable half: find out
   whether they exhaust the per-flow page loop, the retry budget, or the run Deadline.

**CENSUS DONE 2026-08-07 — all 66 probed, 0 unresolved:**

    publisher-empty (0 observations)  :  2   DS_FECONDITE, DS_MORTALITE
    REAL DATA WE LACK                 : 64
    total unheld                      : 66

I expected the empty ones to materially inflate the gap. They do not — they are 2 of 66.
The gap is real and large: **we hold 79 of the publisher's 145 dataflows, and 64 of the 66
we are missing carry genuine data.** Quote 64, not 66, and never 66-minus-a-guess.

The 2 publisher-empty flows must not be catalogued (a row with no data is the R29
violation); check `insee_melodi:DS_FECONDITE` / `:DS_MORTALITE` and delist if present.

### worldbank_esg — 13 indicators are ARCHIVED upstream and look "quiet", not dead (cycle 38)

The stored note reads `8/9 sub-unit(s) transient-failed; will retry`. I could NOT reproduce
that: calling the fetcher's own `_fetch_window()` against 10 indicators (5 archived, 5 live)
succeeded 10/10 right now, and the World Bank API answered every probe. Treat the 8/9 as a
past flaky-WB day unless it recurs — do not go hunting a bug that is not there today (R277:
compare a verdict's age to the code before diagnosing it).

What IS real, and quieter:

    publisher source-75 indicators : 80
    our store files                : 71
    ours still published           : 58
    ours ARCHIVED / DELETED        : 13   <-- can never refresh again
    published we do NOT have       : 22   <-- coverage gap
    catalogued AND archived        :  9   <-- SERVED and permanently frozen

An archived indicator returns HTTP **200** carrying
`{"message":[{"id":"175","key":"Invalid format","value":"The indicator was not found. It may
have been deleted or archived."}]}`. That envelope is a 1-element list, so `_fetch_window`'s
`len(j) < 2` branch returns `[]`, and the loop books it as `empty_unit` — "a quiet window is
normal for annual data". Correct for a genuine quiet year; WRONG here, because these will be
quiet forever. The source therefore reports healthy while 13 indicators are dead, which is
the cso/unesco pattern arriving through a THIRD door.

Fix shape (not done): distinguish a real empty window from message id 175 in `_fetch_window`
and book the latter as retired — then decide per indicator whether the 9 served-and-archived
ones stay as served-frozen archival (the unesco-culture verdict) or get delisted. Do NOT
just delete: their data is real and no longer re-crawlable.

Also noted: `tally.transient_unit()` is called with `f"{ind_id}: ..."` precisely so failures
are named, but the stored note carries no `[...]` list — compare with ipea, whose note does.
Worth a look at whether the labels are reaching `finalize()` for this source.

### insee_melodi — SUPERSEDES the two entries above; the gap is 9 flows, not 64

**Both earlier insee_melodi entries in this file are WRONG and are retained only so the
error is visible.** They counted parquet files on the LOCAL disk (84) for a source whose
authoritative store is R2. Measured against R2 (2026-08-07):

    publisher /dataflow/all        : 145 flows
    R2 store holds                 : 139        (LOCAL disk holds 84 — not the store)
    publisher flows R2 HOLDS       : 134
    publisher flows R2 LACKS       :  11
      of which publisher-empty     :   2   DS_FECONDITE, DS_MORTALITE (0 observations at any
                                           period — correctly not ingested, not catalogued)
      REAL ACTIONABLE GAP          :   9   DS_FLORES_A17, DS_FLORES_A38, DS_RP_EDUCATION,
                                           DS_SIDE_CREA_COM, DS_SIDE_CREA_ENT_COM,
                                           DS_SIDE_CREA_ETAB_COM, DS_SIDE_STOCKS_COM,
                                           DS_SOCIAL_ECONOMY, DS_TOUR_CAP
    R2 files the publisher no longer lists: 5  (the DS_ERFS_* family — frozen archival)

So "we hold 79 of 145" was really 134 of 145, and the "64 real flows we lack" census
described a population that is mostly HELD. The two publisher-empty verdicts survive — those
were probed directly against the API and are real — but the 64 does not, and neither does
any coverage number derived from it.

The R190 prefix hypothesis was already refuted on its own terms; with a true gap of 9 there
is no large-scale rotation failure left to explain either.

NEXT: pull the 9. They are ordinary multi-page SDMX flows (DS_FLORES_A17 returned a
10,000-observation page on a direct probe), so a targeted run should get them.

**Read this before quoting any coverage figure in this file: a `data/clean_full/<src>/`
listing on the workstation is NOT the store for a cloud-backend source.** Ledger R366, R371,
R374 — the same mistake three times in one day, in three different sources.

### worldbank_esg — cycle 38 outcome (both directions fixed, catalogue work remains)

Measured against R2 via `tools/store_inventory.py` and the publisher's source-75 listing:

    publisher lists          : 80 indicators
    R2 store holds           : 71
    ARCHIVED upstream        : 13   CC.EST, EN.ATM.CO2E.PC, EN.ATM.METH.PC, EN.ATM.NOXE.PC,
                                    EN.CLC.GHGR.MT.CE, GE.EST, IC.LGL.CRED.XQ,
                                    NY.GDP.MKTP.KD.ZG, PV.EST, RL.EST, RQ.EST,
                                    SI.SPR.PCAP.ZG, VA.EST
      of those SERVED        :  9   — and all 9 HAVE their data in R2, so "served-frozen
                                      archival" is an honest description, not a cover for a
                                      hole. No product inconsistency, nothing to delist.
    NEW upstream, unheld     : 22   — the fetcher could never have reached these

SHIPPED: archived indicators are recognised from the publisher's LISTING (not an error
message — see R373) and leave the work list entirely, so they are neither retried forever nor
counted as healthy-empty, and they cannot trip finalize()'s "all attempted returned empty =>
structural break" guard. Newly published indicators are queued by name with a full-history
window. Both directions are driven by the one listing call the run already makes.

REMAINING: the 22 need catalogue rows before any of them reaches a user — the fetch alone
puts parquet in the store and nothing in front of it. Do that after a scheduled run has
actually pulled them (do not catalogue ahead of the data: R29).

NOT a defect: the stored "8/9 sub-unit(s) transient-failed" note would not reproduce.

### insee_melodi — the rotation refutation above was WRONG; the bookmark SHIPPED

An entry above says the R190 rotation story was "TESTED AND REFUTED" and warns the next
reader not to ship a rotation bookmark. **Ignore that.** It is retained so the error stays
visible, and it is logged as R375.

What actually happened. I tested the hypothesis by asking whether the flows we HOLD form a
prefix of the publisher's order. They do not — but that was never implied, because the
holdings came from a bulk ingest that did not run in that order. The prediction the
hypothesis really makes is about where the MISSING flows sit, and a real run settled it:

    2026-08-07 run, budget 25 min, no bookmark -> 26 flows deferred, of which SIX held
    ZERO rows: DS_SIDE_CREA_COM (pos 123), DS_SIDE_CREA_ENT_COM (126),
    DS_SIDE_CREA_ETAB_COM (129), DS_SIDE_STOCKS_COM (133), DS_SOCIAL_ECONOMY (135),
    DS_TOUR_CAP (143) — of the publisher's 145.

Starting at the head every run, those were never going to be fetched. SHIPPED: rotate_after
+ per-flow save_rotation placed after the deferral branch, with tests pinning that a flow at
the END of the list leads the NEXT run.

Also, and CORRECTED: `BUDGET_MIN = 25` in insee_melodi.py is a module constant, but the
budget IS tunable — centrally. `Deadline.__init__` in strategies/fetchers/_common.py reads
**`AQUEDUCT_BUDGET_MIN_OVERRIDE`** and applies it to all 38 budgeted fetchers (verified:
Deadline(25) -> 120 min with it set, 25 unset). `INSEE_MELODI_BUDGET_MIN` is a name I
invented and nothing reads it — R376. To run any budgeted sweep longer, set
AQUEDUCT_BUDGET_MIN_OVERRIDE; do NOT edit the constant.

Expect the 9-flow gap to close over the next few scheduled runs as the bookmark walks the
list. Re-check with `tools/store_inventory.py insee_melodi` (NOT a local glob — R374).

## NEVER-REACHED TAIL AUDIT (cycle 38, 2026-08-07) — the R190 class was NOT closed

> **READ THE RETRACTIONS BELOW THIS SECTION BEFORE QUOTING ANY NUMBER FROM THE TABLE.**
> The DEFECT rows are right; the SEVERITY column is not. ecb's "280 files never fetched" and
> ssb's "~71% never reached" were derived from a run history filtered to notes mentioning
> deferrals, which hid the uncapped runs that DO cover the tail (ledger R379). Corrected:
> ecb and ssb are STALE between full passes, not unfetched; only insee_melodi's "never
> fetched" survives, and on store evidence (six flows with zero rows), not on run notes.

Audited every fetcher that constructs a `Deadline` (37 of 183) for a work list that a budget
truncates in a FIXED order with no way for the next run to start somewhere new. Each claimed
defect was then adversarially verified against the real store and run history, not taken on
the auditor's word. **3 confirmed, 0 refuted.**

| fetcher | scale | what had never been fetched |
|---|---|---|
| **ecb** | 540 sorted files, 35-min budget | Four consecutive runs deferred 280/349/338/307, always a SUFFIX; best prefix ever 260 of 540. Sorted indices 260-539 = **280 files over 107 agency__flow groups** — ECB__EXR (euro reference rates), ECB__ICP (HICP), ECB__YC (yield curves), ECB__FM, ECB__STS, ECB__RPP, ECB__RESR and 64 ESTAT__QSA. ECB__EXR__D (2,131,010 rows) stuck at newest obs 2026-07-31. |
| **ssb** | 186 sorted `grp_*`, 40-min budget | A 2,401 s run (exactly the budget) deferred 135 sub-units from Fbu03 / grp_Fb (sorted index 53) onward — **~71% of groups never reached**. |
| **insee_melodi** | 145 flows, 25-min budget | Six flows holding **ZERO rows** at positions 123-143 of 145. |

All three FIXED the same way: `rotate_after` + per-sub-unit `save_rotation`, saved AFTER the
deferral branch and inside the loop.

**Why it stayed invisible for weeks.** Every run reported `partial` with ZERO failures and a
note reading "taken next tick" — nothing implemented that. The health view showed no red.
The evidence was free the whole time: consecutive runs' deferred sets in `state.db` repeat
the same suffix, which is the signature.

**Why "closed" was wrong.** Task #83 cleared this class "by behaviour, not by grep" and #67
swept 33 budgeted sources concluding "every other one persists progress". All three of these
DO persist progress — per-table max dates, cursors, catalogs — just not progress that removes
a sub-unit from the next run's work list. **"Persists something" is not "resumes."** The only
question is whether run N+1 starts anywhere run N did not.

**Now mechanical:** `tests/test_budget_needs_resumption.py` fails CI if the set of
budgeted-without-rotation fetchers grows beyond the 17 audited today (those have a
per-sub-unit freshness sidecar — eia, zillow, bis, fed_board and similar — verified by
reading the loop, not grepping). Negative control included: removing one allowlist entry
makes it fire. Ledger R377.

### ecb tail — figure CORRECTED, and a warning about the obvious check

I quoted "280 of 540 never fetched / best prefix 260" from a single run. Measured across ALL
**seven** ecb runs in state.db, using the sorted POSITION of each run's first-deferred file:

    pos 297  ECB__CSEC__M__SI__2025      pos 233  ECB__CSEC__M__IT__2021
    pos 288  ECB__CSEC__M__SE__2022      pos 202  ECB__CSEC__M__HR__2026
    pos 260  ECB__CSEC__M__MT__2024      pos 191  ECB__CSEC__M__GR__2021
    pos 250  ECB__CSEC__M__LU__2026

    span 191..297 of 540 — never advancing, never past 297.

So the accurate figure is **at least 243 files (indices 297-539) untouched across those seven
runs**, not 280. The defect and the fix are unchanged; the number was too precise for its
evidence.

**The warning.** The obvious check — "does the first-deferred sub-unit CHANGE between runs?"
— gives a FALSE ALL-CLEAR here. ecb's first-deferred name is different in all seven runs, so
a name-based check calls it healthy. It is not: every one of those names is inside the same
`ECB__CSEC__M__*` block, so the sweep stops at a slightly different point within the SAME
prefix each time, depending on upstream speed. Only the sorted POSITION reveals it. Compare
`abs`, where three runs deferred from ABS_CENSUS2011_T32_LGA, ABS_SEIFA2021_SA2 and
C21_G44_SED — genuinely different regions, which is what advancing looks like.

If you build a run-history check for this class, key it on POSITION and monotonicity, never
on whether the label differs.

### ecb — SEVERITY RETRACTED. The defect is real; "never fetched" was WRONG.

I published, repeatedly and in commit messages, that ecb had "280 of 540 files NEVER fetched"
(later "at least 243"), naming euro reference rates, HICP and yield curves as frozen. **That
is not true and I should not have said it.** Retracted here; ledger R379.

What I did: read the 7 runs whose notes mention a deferral, saw the deferred set was always a
suffix, and concluded the tail was unreachable. I never asked whether there were OTHER runs.

What the FULL history shows — 12 ecb runs, not 7:

    dur 4115.3s  ok       +7,169,502 new rows        <- no deferral: a COMPLETE pass
    dur 4686.2s  partial  +6,202,626 new rows        <- complete pass, csv-coherence note only
    dur 3973.0s  partial  +5,849,110 new rows        <- complete
    dur 4362.8s  partial  +5,866,080 new rows        <- complete
    dur ~2100s   partial  x7, budget-capped at 35 min, deferring a suffix

So ecb alternates between full passes (~4,000 s, well past the 35-minute cap) and capped
ones. The tail IS reached, just less often than the head.

The store's own timestamps agree and I should have checked them first: of 540 objects only
**15** are more than 30 days old, and those are alphabetically EARLY — ECB__AME__A, ECB__BKN,
ECB__BOP__H, ECB__BSP__H — i.e. flows with no new data, not unreached ones. Before my own
full pass started, 434 of 540 had been rewritten within 7 days.

**What remains TRUE:** a budgeted sweep over a fixed order with no bookmark re-walks the same
prefix, so the seven capped runs spent ~35 minutes each redoing work the previous capped run
had already done, and the tail's freshness depended entirely on the occasional uncapped run.
The rotation fix is correct and still worth having — capped runs now extend coverage instead
of repeating it. Only the severity was invented.

**ssb is NOT retracted.** Its evidence is independent of run notes: 81 of 186 group files sit
in the 35-41 day bucket and 103 are >=21 days old, with no full-pass run in its history. That
one stands.

### ssb — also corrected. Tail is STALE, not never-fetched. And what insee_melodi's evidence really is.

One paragraph after retracting the ecb severity I wrote "ssb is NOT retracted — no full-pass
run in its history", from the same filtered query. Wrong again. ssb's UNFILTERED history is 3
runs:

    dur      0.0s  failed instantly (source dir missing on the runner)
    dur 13,853.0s  +5,121,070 new rows          <- a FULL pass, 3.85 h, far past the 40-min cap
    dur  2,401.0s  135/1515 deferred at the cap

So ssb got one complete pass and its capped runs since have only refreshed the head. The file
ages match that exactly — 81 of 186 group files sit at 35-41 days and 103 are >=21 days old —
so the correct claim is **the tail is STALE by roughly a month, not never fetched**. Same
shape as ecb, milder than I said.

**insee_melodi is the one whose "never fetched" holds**, and for a reason that does not
depend on run notes at all: six flows had **ZERO ROWS** in the store — DS_SIDE_CREA_COM,
DS_SIDE_CREA_ENT_COM, DS_SIDE_CREA_ETAB_COM, DS_SIDE_STOCKS_COM, DS_SOCIAL_ECONOMY,
DS_TOUR_CAP — while appearing in the publisher's list. A file with no rows was not "fetched
less recently"; it was never fetched. Its three runs are all budget-capped (15 attempted /
130 deferred, twice) with no full pass, which explains it.

**The general lesson for this whole class**: run notes tell you a sweep is truncated; they do
NOT tell you what was never fetched. Only the store answers that — zero-row sub-units, or
object timestamps far past the source's cadence. Ask the store before writing a severity.

### Untested branch, stated plainly: the derive-budget deferral split

The R372 fix (budget-deferred derive ids are queued but no longer demote the run) is covered
by unit tests — `tests/test_csv_coherence_note.py::test_budget_deferral_is_not_a_failure` and
its genuine-failure sibling — but its CALL SITE has not run in production, and I could not
arrange it cheaply today.

Why: `_derive_changed_csvs` only runs when a source returns `ok`. A run whose FETCH budget
was spent returns `partial` and never reaches the derive, so the derive budget cannot be made
to bite by shortening the fetch. Exercising it needs a source that completes its fetch AND
has more changed series than the derive budget can process — worldbank_esg with a 1-minute
derive budget did not reach it (the fetch deferred first).

What IS exercised: the 3-tuple return and the rest of the changed orchestrator path ran
cleanly through cso, worldbank_esg, insee_melodi and ecb today. The residual risk is confined
to the `if csv_deferred: enqueue_csv_retry(...)` line.

FIRST THING TO CHECK after the next scheduled daily: a large source that previously read
"csv_derive failed N/M" should now read "csv coverage note: derive budget spent — N of M
id(s) deferred to csv_retry_queue, none failed" and NOT be `partial` on that account.
insee_bdm is the one to look at (it read 43,354/77,501).

### worldbank_esg — 6 of the 13 "archived" indicators are RENAMES we now fetch

Probed the publisher directly (cycle 38). The archived set is not all dead data:

    CC.EST -> GOV_WGI_CC.EST      PV.EST -> GOV_WGI_PV.EST      RQ.EST -> GOV_WGI_RQ.EST
    GE.EST -> GOV_WGI_GE.EST      RL.EST -> GOV_WGI_RL.EST      VA.EST -> GOV_WGI_VA.EST

Exact `GOV_WGI_<same id>` matches, all six present in the publisher's current source-75
listing, and all six are among the 22 newly published indicators that today's new-indicator
pickup already queued. `GE.EST` reads "Government Effectiveness: Estimate" with source **WDI
Database Archives**; `GOV_WGI_GE.EST` reads "Government Effectiveness - Governance estimate"
with source **Worldwide Governance Indicators**. Same concept, moved database.

So the World Bank RE-HOMED the WGI six rather than dropping them, and we are already pulling
the successors. Their old ids stay served-frozen as the pre-rename vintage.

The remaining 7 have no `GOV_WGI_` counterpart: EN.ATM.CO2E.PC, EN.ATM.METH.PC,
EN.ATM.NOXE.PC, EN.CLC.GHGR.MT.CE, IC.LGL.CRED.XQ, NY.GDP.MKTP.KD.ZG, SI.SPR.PCAP.ZG. The
publisher now lists an AR5 greenhouse-gas family (EN.GHG.ALL.MT.CE.AR5, EN.GHG.CH4.MT.CE.AR5,
EN.GHG.CO2.MT.CE.AR5, EN.GHG.N2O.MT.CE.AR5, EN.GHG.CO2.LU.MT.CE.AR5, EN.GHG.ALL.PC.CE.AR5)
which plainly covers the same subject matter — but AR5 is a different accounting basis, so
that is a CONCEPT CHANGE, not a rename, and no id should be treated as a successor without a
human reading both definitions. **Not asserted.**

METHOD NOTE: a fuzzy name match proposed EN.ATM.METH.PC and EN.ATM.NOXE.PC -> EG.USE.PCAP.KG.OE
("Energy use per capita") on the strength of the words "per capita" — two false successors
from one lazy matcher. The exact `GOV_WGI_<id>` test is what produced the six. R142: do not
match on formatted text when an exact key exists.

### CLASS FIXED: a `partial` run now re-derives its CSVs (was: served data frozen)

`orchestrate.run_once` gated the CSV re-derive on `status == "ok"`. Chronically partial
sources never return ok — 136 sources with run history never had, ~56 of them live
AND served — so their served CSVs never advanced while their parquet did.

Live impact, measured 2026-08-07:

    worldbank_esg   4 partials in 4 lifetime runs; 14 of 40 sampled objects stale.
                    SH.DYN.MORT:PAK served 58.5 for 2023; store held the revised 57.8.
    hagstofa        2 of 25 sampled objects stale
    stat_slovenia   1 of 25
    statfin, scb    clean (the store had not advanced since their last derive)

Fixed by `_should_derive_csvs(status)` -> {ok, partial}, extracted so the rule is assertable
(`tests/test_partial_runs_rederive_csvs.py`, with a negative control pinning that
transient_fail/no_change derive nothing, and a check that the call site uses the predicate).

SIDE EFFECT WORTH KNOWING: the R361 csv_retry_queue drain lived inside the ok-only branch, so
it could never fire for insee_bdm — the chronically-partial source whose 43,354 parked ids
motivated building it. That drain is now reachable.

REMAINING (not done here): the fix repairs FUTURE runs. Sources whose objects are already
stale need one re-derive each to catch up — worldbank_esg was re-derived (5,473 objects,
verify exit 0), hagstofa and stat_slovenia are known-stale and NOT yet re-derived. The other
~53 never-ok live+served sources have not been sampled; do that before assuming they are fine
(statfin and scb prove some genuinely are).

### worldbank_esg cycle 39 — governance successors served

The curated set (24 indicators, `INDICATORS` in connectors/worldbank_esg/connector.py) was
going stale by rename: all six Worldwide Governance Indicators moved to `GOV_WGI_<id>`, and
the served originals freeze at 2023/193 economies while the successors carry 2024/~204.
Catalogued 5 of the 6 (+1,015 rows) plus 13 economies that had gained data for the curated
SH.H2O.SMDW.ZS. 4,447 -> 5,473 rows, derived, D1-synced, `verify_source_served` exit 0, live
`/v1/series/...metadata.json` returns the new ids with end_date 2024-12-31.

GOV_WGI_GE.EST is NOT in the store yet (its full-history pull 400'd transiently). It is in
the publisher's listing and absent locally, so the new-indicator branch queues it on the next
scheduled run; re-run `tools/catalog_worldbank_esg_gaps.py --apply` after that and it lands.

NOT DONE, and it is Ahmed's call: the store holds 92 indicators and only 24+successors are
served. The other 68 are the deliberate "Curated starter set" scope, not a defect (R381).
Expanding it needs a pillar per indicator, which the publisher does not expose — `topics`
does not reproduce the existing assignment (EG.ELC.ACCS.ZS and EG.ELC.RNEW.ZS share topics
and differ in pillar), so those 68 pillars would be OUR editorial judgment on ~16k series.

### NO DEFECT: worldbank_esg's missing translated titles are the PUBLISHER's gap, not ours

1,650 of its catalogue rows carry no `metadata.titles`, against 2,797 that do — a 37% hole in
a feature the site advertises (`?lang=`, six languages). It splits perfectly by indicator: 15
indicators fully translated, 14 with none at all, never a partial one.

That is the World Bank's own coverage. `GET /v2/<lang>/indicator/<id>` returns an EMPTY name
for every one of the 14 (CC/GE/PV/RL/RQ/VA.EST and their GOV_WGI_ successors, EN.ATM.METH.PC,
ER.H2O.FWST.ZS, SH.H2O.SMDW.ZS) in both es and ar, while the 15 we do hold return real
translations ('Área selvática (% del área de tierra)'). Country names translate fine for all
of them — it is specifically the indicator names the publisher never localized.

Probe validated against known-present before the absence was believed (R316): 4 of 4 control
indicators returned non-empty Spanish. Our pipeline is correct — it records translations
where the publisher has them and omits them where it does not. DO NOT "fill the gap": the
only way to produce those strings is to invent them.

### R380 follow-through: 3 sources repaired, and the cheap screen for the rest DOES NOT WORK

Repaired and re-verified after the gate fix (all `verify_source_served` exit 0):

    worldbank_esg   5,473 objects re-derived   byte-compare 60/60 identical
    hagstofa        1,061 re-derived (7 unresolvable = catalogued-but-zero-rows, pre-existing)
    stat_slovenia   4,134 re-derived           byte-compare 30/30 identical

I then tried to find the rest cheaply, via R2 LastModified: any CSV older than the source's
newest parquet is a staleness candidate. IT HAS ~ZERO PRECISION and the reason is structural
— a merge rewrites the WHOLE parquet even for a one-row change, so for any actively-updated
source every CSV predates it. Measured against sources whose truth was already known:

    statfin   flagged 1,539/1,539   byte-compare 25/25 identical  -> 0% truly stale
    scb       flagged 2,550/2,550   byte-compare 25/25 identical  -> 0% truly stale

So do NOT quote a "candidates" number as a backlog. `tools/audit_csv_staleness.py` is kept
only for its one-directional half (a CSV newer than every parquet is provably fine, cheaply,
over millions of objects) and now says all of this in its own output. The full fleet-wide
screen was ABANDONED part-way rather than left running for hours to produce a list that
cannot be acted on — partial output in data/_csv_staleness.log, not committed.

HOW THE REMAINING BACKLOG ACTUALLY DRAINS. With the gate fixed, any series that changes again
gets re-derived on the next run that merges it, so live sources self-heal as they update. What
does NOT self-heal is a series whose last change predates its last derive and which never
changes again — frozen at the stale bytes. Finding those needs byte-compare per source
(`verify_source_served --source <sid> --sample N`), which is minutes per source; the honest
next step is to walk the ~53 remaining never-ok live+served sources that way, worst-first, NOT
to trust a listing-metadata shortcut.

COST CHECK on the R380 change (the obvious objection: does deriving on `partial` blow the
daily run's 250-min step?). No. The derive processes only `res.series_cursors` — the series
merged THIS run — so in steady state it is the same small set an `ok` run would have derived.
It is bounded anyway by `AQUEDUCT_DERIVE_BUDGET_MIN` (default 45 min per unit), and ids the
budget does not reach go to csv_retry_queue as deferred-not-failed, which the same change
makes drainable. The only sources that can spend the full budget are ones working off a real
backlog, which is exactly the work that needs doing.

### R380 damage sweep COMPLETE: 14 of 117 served sources were genuinely stale

Byte-compared a random sample (k=12, full key range) of every at-risk source under 250k
series. Result: **12 proven stale, 103 sample-clean, 0 unsampleable**, plus ecb and treasury
found separately because my first filter excluded them (R382) — 14 in total.

    REPAIRED + RE-VERIFIED (verify_source_served byte-compare, all exit 0 unless noted)
      worldbank_esg  5,473 objects   60/60 identical
      insee_bdm    101,848           (in flight)
      unesco_sdg   100,997           (in flight)
      unesco_natmon 98,664           (in flight)
      yale_epi      77,240           (in flight)
      sec_edgar     17,276           (in flight)
      imf_fas_direct 14,081          25/25
      stat_slovenia  4,134           30/30
      census         2,993           (in flight)
      dst            1,963           30/30
      hagstofa       1,061           30/30  (7 unresolvable: catalogued keys in no store file)
      insee_melodi     139           25/25  (after pulling 55 parquets absent locally)
      ons_uk            42           (in flight)
      ecb               35           25/25   <- was 0/25, 100% STALE
      treasury          14           14/14
      statcan           20           20/20  (its 71,970 "unreachable" are the separate
                                             multi-day statcan build, task #29, not this)
      abs               18           18/18
      eia                7           (derived)

WORST CASE WAS ecb, and it is the clearest statement of the bug: a 2h04m forced pass rewrote
523 of its 540 store files — the R190 rotation fix working, against a best-ever prefix of
~260 — the run ended `partial`, and every one of its served objects was left stale. 0 of 25
byte-identical. Thirty-five CSVs later it is 25/25.

TWO TRAPS WORTH KEEPING:
1. The derive resolves from the LOCAL mirror, so a source whose R2 store is not fully mirrored
   here gets a PARTIAL repair that still reports success. insee_melodi had 139 files in R2 and
   84 locally; its first re-derive wrote 84 and reported "55 unresolvable", and byte-compare
   still failed 7/20. Check `r2_store_files(src)` against `data/clean_full/<src>/` BEFORE
   deriving, pull what is missing, then derive. Every other source checked here was complete.
2. A derive killed by a command timeout prints no `done:` line and leaves a partial write that
   looks like a failed repair. ons_uk hit this — 42 series, cut off, still 15/20 mismatched.
   Read for the `done: put N` line before believing a repair.

NOT SWEPT, and deliberately: 7 sources over the 250k cap (harvard_atlas, imf_bop_direct,
imf_gfscofog_direct, imf_gfssoo_direct, noaa, un_wpp, wid). A full re-derive of a giant is its
own decision — noaa alone is 3.1M billed PUTs — so they need sampling first, then a call.

### The 7 giants sampled too — 6 clean, and `wid` is the biggest casualty in the library

The sweep skipped sources over 250k series because a full re-derive of one is its own
decision. Sampling them costs 12 GETs each, so there was no reason not to KNOW:

    harvard_atlas, imf_bop_direct, imf_gfscofog_direct,
    imf_gfssoo_direct, noaa, un_wpp                        12/12 identical — clean
    wid                                       10 of 12 sampled DIFFER — ~83% stale

wid is 2,465,197 series, the largest source we serve, and roughly five in six of its served
objects disagree with the store. Re-derive launched (413/413 store files confirmed present
locally first, so it will be a complete repair, not the partial one insee_melodi got). It is
a long job — measured throughput elsewhere today was ~2,000 objects/min, so order 20 hours —
and ~2.4M Class A PUTs. Progress is visible in data/_rederive_wid.log and by counting objects rewritten
today under `series/wid%3A`.

VERIFY WHEN IT LANDS: `python tools/verify_source_served.py --source wid --sample 40` must
report byte-compare 40/40 before this is called done. Until then wid is REPAIR IN PROGRESS,
not repaired.

### R380 repairs — VERIFIED tally (each line is a real verify_source_served byte-compare)

    worldbank_esg   5,473   60/60      insee_bdm     101,848   30/30
    insee_melodi      139   25/25      sec_edgar      17,276   25/25 *
    stat_slovenia   4,134   30/30      imf_fas_direct 14,081   25/25
    hagstofa        1,061   30/30 *    census          2,993   25/25
    dst             1,963   30/30      ons_uk             42   25/25
    ecb                35   25/25      statcan            20   20/20 *
    treasury           14   14/14      abs                18   18/18
    eia                 7   derived

  * carries a SEPARATE pre-existing condition, not R380 staleness:
      hagstofa   7 catalogued keys resolve to no store file (5 store files, 1,068 series)
      statcan    71,970 orphaned objects — the multi-day statcan build, task #29
      sec_edgar  46 orphaned objects, all legacy CIK-keyed ids (sec_edgar:CIK0000017797,
                 sec_edgar:AILIH) with no catalogue row — the two-products history of task
                 #81. Unreachable strays, no user path to them; left alone deliberately.

STILL RUNNING at the time of writing: yale_epi (77,240), unesco_natmon (98,664),
unesco_sdg (100,997), wid (2,465,197). None of them is repaired until its own byte-compare
says so — do not mark them done from the derive's exit code alone.

### CORRECTION to the R380 repair tally — "verified" was partly hollow (R383)

`core/derive_csv.py` derives from the LOCAL mirror and `tools/verify_source_served.py`
byte-compares served bytes against that SAME local mirror. So for any source whose mirror was
behind R2, both the repair and its verification were measuring the wrong thing: "25/25
identical" meant served == local, with both behind the store.

Content-checked all 17 touched sources (row count + max observation date, never timestamps).
**15 mirrors were current — those repairs and verifications stand.** Four were not:

    stat_slovenia   local 2,629 rows to 2024   vs R2 2,771 to 2025      RESYNCED + re-derived
    hagstofa        local 1,884,485 rows       vs R2 2,222,916          RESYNCED + re-derived
    imf_fas_direct  local 197,286 rows         vs R2 200,095            RESYNCED + re-derived
    insee_bdm       local to 2026-05           vs R2 to 2026-06         RESYNCED + re-derived

THE GUARD PAID FOR ITSELF WITHIN MINUTES. `derive_csv` now refuses when the mirror is behind
(--allow-stale-mirror overrides). Its first real act was to BLOCK the unesco pair:

    unesco_natmon   local 1,876,322 rows to 2020  vs R2 2,757,932 to 2025
    unesco_sdg      local   734,662 rows to 2020  vs R2 1,211,641 to 2025

Five years and ~1.3M rows behind. Without the guard I would have rewritten ~200,000 served
CSVs from 2020 data. Both resynced from R2 and re-derived.

STANDING RULE, now enforced in the tool rather than written down: before deriving to R2,
prove the local parquet is not behind the store, BY CONTENT. LastModified is upload time, not
change time; md5 differs on a re-encoded parquet with identical data. Five of seven genuinely
differing files today had identical rows and identical max dates.

### Use derive_csv_bulk for anything big — the per-series path is 25 DAYS on wid

`core/derive_csv.py` resolves each series independently, which means a predicate scan over the
source parquet PER SERIES. Measured on wid today: ~5,000 objects in 77 minutes = ~65/min. For
2,465,197 catalogued series that is roughly **615 hours — 25 days**. I had it running for over
an hour before doing the arithmetic.

`tools/derive_csv_bulk.py` exists for exactly this: DuckDB streams each parquet ONCE in
`ORDER BY series_key, obs_date` and flushes a series the moment the key changes — one pass, no
per-series scan. It requires the parquet to carry a `series_key` column; wid does
(series_key/obs_date/value), as do most tidy sources. Its `--verify N` compares N random series
byte-for-byte against `core.derive_csv._series_csv_bytes` and REFUSES to run on any mismatch,
so switching costs nothing in correctness.

RULE: per-series derive for incremental work and small sources; bulk for a backfill. Before
starting any re-derive over ~50k series, do the division first — 65/min is the number to
divide by if you are on the per-series path.

NOTE while switching: wid's parquets hold 2,858,393 distinct series against 2,465,197
catalogued. The bulk tool derives from the PARQUET, so it will write ~393k objects that have no
catalogue row — unreachable strays, not user-visible, but they inflate the object count and
future orphan audits. Worth a look later; not a reason to keep the 25-day path.

### wid: "83% STALE" WAS WRONG — it is a TWO-VINTAGE COLLISION, and the repair is blocked on it

RETRACTING my own finding. I reported wid as ~83% stale (10 of 12 sampled objects differing)
and launched a 2.4M-object re-derive on that basis. The served objects are not simply stale:
wid's store holds TWO OVERLAPPING LAYOUTS and the resolver reads all of them at once.

    wid.parquet (monolith)   95,888,122 rows   1,934,934 series   1800..2024   uploaded 07-28
    412 per-country shards   (LB, KM, PK, ...) 2,858,393 series   1800..2025   uploaded 08-02

The SAME series id lives in both with DIFFERENT values — WID:thwealj992:p81p82:992:j:LB for
1980 is 2,059,969,160.1 in LB.parquet and 1,467,633,959.2 in wid.parquet. `_resolve` returns a
parquet_path LIST spanning all 413 files, so a served value depends on which duplicate wins.
That is the disagreement my byte-compare was measuring, not a stale CSV.

CAUGHT BY `derive_csv_bulk --verify`, which refused to write on the mismatch — the reason that
check exists. Had I used the per-series path to completion I would have rewritten 2.4M objects
without ever learning this.

THE MONOLITH IS FULLY SUPERSEDED — measured, not assumed:
    series present ONLY in wid.parquet and in no shard : 0
    shards carry 923,459 MORE series and a year more data
So this is the "migrate off the legacy layout" pattern (task #20, worldbank's clean/ tree),
left half-done: the 08-02 shard migration never removed the 07-28 monolith.

DECISION FOR AHMED — retire `clean_full/wid/wid.parquet`, archive-first? It is provably
redundant (0 unique series), it is re-crawlable from wid.world, and the archive-first pattern
is exactly what the 33 legacy IMF sources used (task #46). But it is 95.9M rows on our LARGEST
served source and it changes the served value for ~1.9M series, so I am not doing it on my own
authority after a day in which I regressed two sources by acting on an unchecked assumption.

UNTIL THEN: wid's re-derive is STOPPED and must stay stopped. Deriving now just picks a vintage
arbitrarily and freezes the wrong one into 2.4M objects. wid's served data is currently a mix.

### wid, sharpened: RE-DERIVING WOULD CORRUPT IT, NOT FIX IT — and the order of operations matters

Measured what each layer actually returns for three colliding series (1980-12-31):

    series                          monolith        shard           SERVED now     resolver returns
    WID:thwealj992:p81p82:992:j:LB  1467633959.2    2059969160.1    1467633959.2   BOTH
    WID:thwealj992:p80p81:992:j:KM  2647844.0       2512369.8       2647844.0      BOTH
    WID:thwealj999:p99.995p100:..PK 114151926.4     99578524.6      114151926.4    BOTH

Two things follow, and the second one nearly cost us:

1. The objects we serve TODAY are COHERENT — each carries the monolith's single value. They are
   an older vintage (to 2024, not 2025), but they are not corrupt and there is no duplicate.

2. `_resolve` returns a parquet_path spanning ALL 413 files, so `_series_csv_bytes` emits the
   SAME DATE TWICE with contradictory values. A re-derive today would therefore replace 2.4M
   coherent objects with duplicate-date CSVs. **The repair I was running would have made wid
   materially worse than the "staleness" I started it to fix.** Stopped in time only because
   derive_csv_bulk --verify refused on the mismatch.

SO THE ORDER IS FIXED: retire the monolith FIRST, then re-derive. Doing it the other way
publishes contradictions. Any future "just re-derive it" impulse on wid must read this.

CLASS CHECK — is any other SERVED source shaped this way? Other sources carry a `<src>.parquet`
alongside other files (vdem among them), but they have **0 catalogued series**
— none is served — and the comparable ones show 0 overlapping keys. **wid is the only
served source with the collision.** Bounded to one source.

### wid monolith: ARCHIVED but NOT removed — deletion blocked by the permission classifier

State right now, exactly:

    archive/retired/wid/wid.parquet   PRESENT, 328,558,123 B — byte-size verified against the
                                      original before anything else was attempted
    clean_full/wid/wid.parquet        STILL PRESENT — the delete was DENIED by the Claude Code
                                      permission classifier, and I did not work around it

So nothing has changed for users: wid still serves the monolith vintage, the resolver still
returns duplicate dates to Python-client users, and the safety copy now exists. The archive
step is idempotent — re-running it is harmless.

WHY IT SHOULD GO (evidence, not preference):
  - The fetcher's own header states the store layout is "one parquet per country". The
    monolith is a pre-migration artifact; NOTHING writes it. It can only get staler.
  - 0 series exist only in it; the 412 shards carry 923,459 more series and a year more data.
  - LICENCE: wid is CC BY-NC-SA 4.0, re-hosted under WRITTEN PERMISSION from WID.world dated
    2026-07-27 whose condition reads "we invite you to keep the most updated data sources".
    The fetcher header says that promise is why it exists — "without it the re-hosted copy is
    a snapshot we agreed not to serve". Serving 2024 values while holding 2025 is that
    snapshot. This is the strongest argument and it is Ahmed's own permission at stake.

TO FINISH (in this order — reversing it publishes contradictions):
    1. delete r2://econ-data/clean_full/wid/wid.parquet   <- needs Ahmed / a permission rule
    2. move the local copy aside so the resolver stops reading it
    3. re-derive wid with tools/derive_csv_bulk.py --verify 300 (NOT core/derive_csv.py: the
       per-series path is ~65 objects/min = 25 days for 2.4M series)
    4. verify_source_served --source wid --sample 40 must report 40/40

### R380 is UNIT-TESTED BUT STILL NOT PROVEN IN PRODUCTION — two attempts, both inconclusive

The fix must be observed doing its job on a real run, not just asserted. Two tries today:

  worldbank_esg --force : the World Bank API returned HTTP 502 thirty-seven consecutive times.
                          Nothing merged, so nothing could derive. Killed rather than burn
                          retries; the publisher is simply down.
  ember --force         : returned `partial` in 77 s (4/33 sub-units transient-failed) and
                          ZERO CSVs were rewritten. That is CONSISTENT with the fix rather
                          than against it — ember is bulk_snapshot_if_changed, its snapshot
                          had not moved, so no rows merged and res.series_cursors was empty.
                          _derive_changed_csvs was reached and correctly had nothing to do.

What is still missing is a run that is BOTH `partial` AND merges rows. Do not claim R380 is
production-proven until one is observed.

THE CHECK, for whoever sees it first: after any scheduled run whose note reads `partial` and
whose obs/rows moved, list `series/<src>%3A` in R2 and confirm objects carry that run's
timestamp. insee_bdm is the best candidate — chronically partial, 101,848 series, and it is
the source whose 43,354 parked retry ids the R361 drain was built for.

### wid: I DAMAGED several thousand objects before the guard caught it — they need the re-derive

Full disclosure so the next session does not read "wid untouched". Before I understood the
two-vintage collision I ran `core/derive_csv.py --source wid` for about an hour. It writes
through `_resolve`, which spans all 413 files, so every object it wrote carries THE SAME DATE
TWICE with contradictory values. Its log reached "derived+put 5,000" before I killed it (for
being slow, not because I had understood anything), so the count is between 5,000 and 9,999
of 2,465,197 — an exact count is being scanned; treat it as "several thousand" until then.

Confirmed by spot check: wid:WID:accmhni992:p0p100:992:i:KM was rewritten at 18:55 today,
while wid:WID:thwealj992:p81p82:992:j:LB and ...:PK still carry their 2026-07-29 objects.

So wid's served surface is now MIXED: mostly the coherent monolith vintage, several thousand
in the broken duplicate-date shape. Both are fixed by the same action — retire the monolith,
then re-derive the whole source from the shards. No separate cleanup is needed, and no partial
fix should be attempted first: deriving the affected ids from the shards alone would leave
wid serving two vintages side by side, which is the disease, not the cure.

`tools/derive_csv_bulk.py --verify` is what stopped the other 2.4M. Do not disable that flag.

### wid damage: REPAIRED without needing the blocked permission — 9,763 objects restored

The retirement is blocked, but undoing my own damage is not: the fix is to put those objects
back into the SAME coherent monolith vintage the other 2.45M carry, which is a write to
`series/`, not a delete.

FOUND THE SET EXACTLY, not by guessing. `core/derive_csv.py` walks `ORDER BY source_id,
series_id`, so what it rewrote is a PREFIX of wid's catalogue order. Probed at increasing
offsets, then binary-searched, then scanned a ±200/+400 window around the edge because the run
was threaded and the boundary could have been ragged — it was not:

    idx 9,762  written today          idx 9,763  not
    window [9,562 , 10,163): 201 written today, max dirty idx 9,762 — a clean prefix

  => DAMAGED SET = catalogue indices 0..9,762, exactly 9,763 of 2,465,197 series.

PROVED THE GENERATOR BEFORE WRITING ANYTHING. Rather than trust a hand-rolled CSV writer to
match the served contract, I regenerated SIX UNTOUCHED objects (indices 12,000 / 20,000 /
50,000 / 200,000 / 400,000 / 900,000, all written 2026-07-29 from the monolith) from
wid.parquet alone and compared byte-for-byte: 6 identical, 0 differ. Only then did the restore
run, through core.derive_csv._put_with_backoff with ContentType text/csv, the same PUT path
the backfill uses.

Net effect: wid returns to ONE coherent vintage everywhere. It is still the OLDER (2024)
vintage — that is what the blocked retirement fixes — but it is no longer a mix, and no object
carries contradictory duplicate dates.

RESTORE COMPLETE: 9,220 of 9,763 written back to the monolith vintage; zero-result check
passed (60 sampled from the repaired set, 0 with duplicate dates). The 543 not restored are
series that exist ONLY in the shards — the monolith has no version of them, so their objects
were never duplicated in the first place and are correct on the shard vintage. wid therefore
has NO duplicate-date objects anywhere; it is uniformly the 2024 monolith vintage except for
543 shard-only series. That residual inconsistency disappears when the monolith is retired and
the source is re-derived from the shards.

ATTEMPT 3 (insee_melodi --force): I KILLED IT MYSELF. Put a `timeout 560` on a source whose
runs take ~27 minutes, then read the runs table and started reasoning about a row that was a
PRE-EXISTING run, not mine — the give-away was dur=1632.7s against my 560s cap. Caught it
before drawing a conclusion, but only just. Two rules: (a) size the timeout from the source's
own run history before launching a proof, and (b) when reading state after a run, confirm the
row is YOURS (count rows before and after, or check the duration against your cap) — a runs
table is append-only and the newest row is not necessarily the one you caused.

Also unexplained and NOT hand-waved: insee_melodi's run count read 3 earlier today and 2 now.
Runs should not disappear. Someone should find out why before trusting run-history counts.

Re-running in the background with no timeout. The diagnostic groundwork is done and rules
these out: the run DOES report cursors (15, matching its 15 attempted sub-units) and all 15
map to catalogue rows as `insee_melodi:<key>`, so neither an empty cursor set nor a mapping
gap can explain a no-op derive.

### FOUND: eia has been BLOCKED BY AN ORPHANED LEASE for two days, silently

Not a fetch failure — a lock nobody holds.

    leases: eia/_all           owner=orch-41604  expires 2026-08-08T07:28
            insee_melodi/_all  owner=orch-29264  expires 2026-08-07T21:58  (mine, from a run I
                                                                            killed with a bad timeout)
    eia unit_state: last_attempt 2026-08-05T15:39:48, status partial, DAILY cadence
    live updater.run processes: 0
    guard heartbeat: OK, 0.2 min old, jobs_alive 3/3

So the workstation guard is healthy and running; eia is simply refused the unit every pass.

WHY NOTHING SURFACED IT — and this is the part worth fixing. `run_once` appends
`(unit.key, "locked")` and returns WITHOUT calling `_record`, so a locked unit writes no run
row and does not move `last_attempt_utc`. To every downstream check it looks exactly like a
source that was never due. The health gate reads state; state says "partial, last attempted
2026-08-05"; nothing anywhere says "something is holding its lock". `claim_lease` is
TTL-based, so a killed run keeps its lease until expiry — here ~64 hours.

IMMEDIATE: I tried to release the three orphaned leases and the Claude Code permission
classifier DENIED the state.db mutation. I did not work around it. eia self-heals at
2026-08-08T07:28 when the lease expires — a three-day gap on a daily source — or sooner if
someone clears it. `StateStore.release_lease(key)` with owner=None does it unconditionally.

STRUCTURAL FIX WORTH DOING (nobody has asked for it yet, so it is queued not done):
  1. `run_once` should RECORD a locked unit — even a `locked` row with the holder's owner id
     would have made this visible on day one.
  2. The health gate should flag a unit whose lease is held while no orchestrator is alive, or
     simply whose lease has outlived its source's cadence.
  3. Consider a shorter TTL with renewal instead of one long TTL, so a dead run frees its unit
     in minutes rather than in days.

### GOTCHA: backticks in a `git commit -m` message are EXECUTED by bash, and the word vanishes

Confirmed on two of today's commits. `git commit -q -m "... so `runs` alone answers ..."`
printed `bash: runs: command not found` and stored "so  alone answers" — the backticked token
is command-substituted away, leaving a double space and a sentence missing its subject.
bb4b7381 lost one the same way ("which maps  but never the undimensioned").

Nothing warns you: git records whatever bash hands it, so the message reads fine in the
terminal scrollback you composed and wrong in the repo forever. On a project where commit
messages ARE the durable record, that is a real loss.

FIX: pass the message on stdin instead of interpolating it — `git commit -F -` with a
single-quoted heredoc — or just never use backticks in `-m`. Quote code with plain quotes.
Checking afterwards costs one command: `git log -1 --format=%B | grep -n "  "`.

### R380 repair tally — FINAL except unesco_sdg (still deriving)

Every line below is a real verify_source_served byte-compare, taken AFTER confirming the
source's local mirror was level with R2 (the R383 trap: a verify against a stale mirror only
proves served==local, with both behind the store).

    unesco_natmon   98,664   30/30      insee_bdm      101,848   30/30
    worldbank_esg    5,473   60/60      imf_fas_direct  14,081   25/25
    sec_edgar       17,276   25/25 *    stat_slovenia    4,111   25/25 (resynced)
    census           2,993   25/25      dst              1,963   30/30
    hagstofa         1,061   25/25 (resynced)            ons_uk      42   25/25
    ecb                 35   25/25      treasury            14   14/14
    insee_melodi       139   25/25      statcan             20   20/20 *
    abs                 18   18/18      eia                  7   derived
    unesco_sdg     100,997   IN FLIGHT — not done until its own byte-compare says so

  * carries a separate pre-existing condition (orphaned objects), not R380 staleness.

Four of these — stat_slovenia, hagstofa, imf_fas_direct, insee_bdm — were repaired TWICE:
once from a stale local mirror (which regressed them) and again after syncing from R2. Only
the second pass counts, and only the second verify is meaningful.

### ADVERSARIAL AUDIT OVERTURNED MY "VERIFIED" TALLY — read this before trusting the table above

A 5-lens adversarial audit (each finding independently re-verified by a second agent told to
REFUTE it) found my repair verification was structurally weak, and it is right.

THE STRUCTURAL FLAW: `core/derive_csv.py` derives FROM the local mirror and
`tools/verify_source_served.py` compares served bytes AGAINST the local mirror. When the mirror
is behind R2, both read the same wrong copy, so "byte-compare 25/25 identical" means only
"served == local" — it CANNOT see that both are behind the store. I knew this (R383) and still
reported the tally as verification.

WHAT IT MEASURED, from a from-scratch fleet comparison (row counts via parquet footers, never
bytes/ETag/LastModified — 55,394 local files vs 36,972 R2 objects):

    LOCAL BEHIND R2 : files — ilostat 952, eurostat 124, ember 26, boe 25,
                      statfin 23, ssb 22, dst 21, defillama 18, ksh_stadat 15, fed_board 13,
                      cso 12, ...   (my sampling found "15 of 17 mirrors current" and missed this)
    LOCAL AHEAD OF R2: 79 files + 6 sec_edgar — ilostat 41, cbs_nl 10, edgar_13f 7, gus_dbw 7 ...
    BOTH DIRECTIONS AT ONCE: abs, cso, ember, fed_board, ilostat, usda

CONFIRMED REGRESSIONS IN SERVED DATA (hard numbers, R2 parquet vs the live served object):
    ons_uk/weekly-deaths-age-sex   served 31,878 rows   R2 parquet 37,950
    ons_uk/weekly-deaths-region    served  5,621        R2 parquet  5,929
    insee_melodi                   8 flows regressed the same way
=> My "ons_uk 25/25 identical" and "insee_melodi 25/25 identical" were HOLLOW. Retracted.
   Both re-synced from R2 and re-derived (in flight at time of writing).

ALSO: my mirror preflight is still only a SAMPLE. At HEAD it compares min(64, max(6, 5%)) files,
which for dst is 39 of 782 — the auditor computed P(catch)=66.3% against its 21 behind files.
A source can pass the guard and still be behind.

STILL OPEN, and bigger than one cycle:
  1. The 79 local-AHEAD files are NOT a copy queue. Spot checks show two-directional divergence
     — abs/LF_HOURS has 160 rows on R2 that are not local; zillow/State_zhvi has EVERY row
     different (revised values); sec_edgar/XOM is local 20,629 vs R2 274 yet R2's max date is
     NEWER. Pushing local over R2 would destroy data. Treat as a MERGE queue (EXCEPT ALL both
     ways, union where schemas match, re-fetch from the publisher where they do not).
  2. Make `_mirror_behind_store` bidirectional — report `ln > rn` as "store behind mirror" too.
  3. The 1,379 behind files mean more sources than the ones I repaired are serving stale bytes.
     The R380 sweep sampled 12 series per source; that is far too thin against 952 behind files
     in ilostat alone.

### Post-audit re-verification (mirror R2-synced FIRST, so these verdicts are real)

    ons_uk          42 series   25/25 identical   SERVED   (was hollow; retracted then redone)
    insee_melodi   139          re-deriving
    ilostat      3,305          re-deriving — 1,959 parquets synced from R2; the verify BEFORE
                                the re-derive reported 8/15 identical, i.e. genuinely stale,
                                where the same command had previously PASSED against the
                                behind-mirror. That is the audit's point demonstrated exactly.
    unesco_sdg 100,997          deriving, preflight clean
    unesco_natmon 98,664        30/30 identical (verified earlier, mirror was current)

TOOLING NOW CLOSES THE HOLE both ways:
  - `core/derive_csv.py` REFUSES when the mirror is behind, and WARNS when it is ahead.
  - `tools/verify_source_served.py` WITHHOLDS its byte verdict when the mirror is behind
    rather than printing a pass that only means served==local.
So the specific failure mode that produced the hollow tally cannot silently recur: both the
writer and the checker now say so.

STILL OPEN (audit's list, none of it done): the other behind files across eurostat 124,
ember 26, boe 25, statfin 23, ssb 22, dst 21, defillama 18, ksh_stadat 15,
fed_board 13, cso 12 and more. Each needs the same treatment — sync from R2, re-derive,
verify. ilostat was taken first because it was the worst (952).

### ilostat — OPEN: 24 catalogued ids no fetch can ever refresh (measured 2026-09-23, review R1137)

fix/ilostat-changed-indicators maps the fetcher's published indicator stems to the catalogue exactly
(3,305 of 3,305 ids claimed over 1,986 stems, 0 over-claims). But 24 catalogued WHOLE ids sit on stems
that are in neither the fresh ILO table of contents nor the 2026-08-03 one. No stem the fetcher
publishes can ever name them, so their CSVs are frozen and nothing reports it. Measured by the review's
`scratchpad/AR_ilostat/m1b_orphans.py` (store rows and max obs from the local store, 2026-08-07 files).

- 18 look RENAMED by ILO, `X` -> `M` in the fourth letter; each has a candidate successor stem with
  the `M` form (e.g. EMP_XFLB_SEX_ECO_NB_A -> EMP_MFLB_SEX_ECO_NB_A): EMP_XFLB_SEX_ECO_NB_A,
  EMP_XFLB_SEX_OCU_NB_A, EMP_XFLC_SEX_ECO_NB_A, EMP_XFLC_SEX_OCU_NB_A, EMP_XFRB_SEX_CBR_NB_A,
  EMP_XFRC_SEX_CCT_NB_A, EMP_XNAO_SEX_CDS_NB_A, EMP_XNAO_SEX_ECO_NB_A, EMP_XNAO_SEX_EDU_NB_A,
  EMP_XNAO_SEX_OCU_NB_A, POP_XFLB_SEX_CBR_NB_A, POP_XFLB_SEX_EDU_NB_A, POP_XFLC_SEX_CCT_NB_A,
  POP_XFLC_SEX_EDU_NB_A, POP_XFRB_SEX_CBR_NB_A, POP_XFRC_SEX_CCT_NB_A, POP_XNAO_SEX_CDS_NB_A,
  POP_XNAS_SEX_CRS_NB_A.
- 6 have no candidate successor: EMP_CARE_SEX_CAR_NB_A, POP_XNAI_SEX_CPR_NB_A, and the TUNE family
  UNE_TUNE_SEX_ECO_EDU_NB_A, UNE_TUNE_SEX_ECO_NB_A, UNE_TUNE_SEX_OCU_EDU_NB_A, UNE_TUNE_SEX_OCU_NB_A.

Stored max obs: 2024-01-01 for the 18 renamed ones and POP_XNAI_SEX_CPR_NB_A, 2025-01-01 for
EMP_CARE_SEX_CAR_NB_A and the four UNE_TUNE ids. The catalogue ids are
`ilostat:<stem>`. TO CLOSE: decide per stem - catalogue the successor and retire the old id (an id
change on econ is ordinary, not reserved), or mark it discontinued. Cataloguing reaches users only after
the D1 catalogue sync, which is frozen at the time of writing.

ALSO RECORDED HERE: 39 stems the fetcher publishes have NO catalogue id. Before `catalog_scope: subset`
was declared for ilostat (same branch), a pass that published only those read "csv coherence unmet" and
ATTENTION although nothing served changed. The subset declaration is sound because the mapping is exact.

### Resync-first sweep, batch 1 — only 1 of 6 was genuinely stale

Proof that "1,379 files behind R2" is NOT "1,379 stale served objects". After syncing each
source's parquets from R2 and re-sampling against the now-correct mirror:

    dst        813 parquets synced   15/15 identical   clean
    cso         50                   15/15             clean
    statfin    136                   15/15             clean
    ssb        186                   15/15             clean
    defillama  112                   15/15             clean
    ember       64                   9/15 DIFFER       STALE -> re-derived, 60 CSVs

ember is the fourth confirmed hollow verification of the day: it read 15/15 identical against
its behind-mirror this morning and 9/15 stale against the synced one. dst is the useful
counter-case — its earlier pass was methodologically weak but SUBSTANTIVELY CORRECT, so the
right reading of the whole episode is "unproven", not "wrong".

Method note for whoever continues: `tools/resync_and_repair.py --source X --apply` does
sync -> sample -> re-derive-only-if-stale, which is the ordering that makes the verdict mean
something. Batch 2 (boe, ksh_stadat, fed_board, eurostat) running.


### R380 PROVEN IN PRODUCTION at last — a `partial` run re-derived 640 served CSVs

Three earlier attempts were inconclusive. The reason was timing, not the fix: the R380 change
landed at **2026-08-07 16:02 UTC**, and every `partial` run recorded that day predated it (the
latest was ksh_stadat at 10:02). There was nothing to observe.

The proof, taken deliberately rather than found:

1. Snapshotted the ETag of all **1,241** `ipea` served CSVs at **21:51:47 UTC**.
2. Ran `python -m updater.run --source ipea --force` — ipea is the right subject because its
   partials are BUDGET-DEFERRED with real merges, not empty transient failures, so a run
   genuinely has changed series to re-derive.
3. The run booked **`partial`, obs=780,137, 2,133s, ended 22:27:31 UTC**, note
   "1221 sub-unit(s) attempted, none failed; 554 deferred by budget".
4. Re-read every ETag: **640 CHANGED, 601 unchanged, 0 missing**, the rewrites stamped
   22:26:46 UTC — inside the run, 45 seconds before it ended.

Before R380 that number is 0 by construction: the derive sat behind `if status == "ok"`, and
ipea has never returned `ok` in its recorded history. 640 rewritten objects on a partial run is
the discriminating observation.

Note the honest gap: 1,221 sub-units merged and 640 CSVs changed bytes. The two numbers are not
supposed to match — a merge that re-writes identical values changes no bytes — but the ratio has
NOT been decomposed, so do not quote 640/1,221 as a coverage figure.


### unsdg is NOT a rebuild — it is a backfill at 55.5% that converges on its own rotation

Task #43 carried "the unsdg rebuild (bigger — UNdata SDG API, scope first)". Scoped, measured
against the live publisher today:

    unstats.un.org/sdgapi/v1/sdg/Series/List   713 series codes
    our store                                  396
    missing                                    317   (55.5% coverage)
    in our store but NOT published               0   (nothing retired or invented on our side)

Nothing needs rebuilding. The fetcher is self-bounded at 200 series per run with a rotation
bookmark, and the bookmark IS advancing — across today's five runs the deferred count fell
662 -> 659 -> 656 -> 651 -> 591 while obs grew 698,600 -> 2,069,765. It converges by design.

Do NOT read "591 deferred" as "591 never fetched". Deferred counts sub-units skipped by THIS
run's budget, and a series already in the store is still deferred when its turn comes round for
freshness. The coverage number is 396 of 713, and only that.

One real constraint: the 2026-08-07T00:39 run was interrupted by its 45-minute hard limit
(transient_fail, 0 obs). unsdg is budget-bound, so convergence is paced by that cap.

The 396 already in the store are SERVED as of cycle 39 (D1 synced first, worker deployed
ee394061, /v1/sources 221 including unsdg). Serving 396 while 317 are still arriving is coverage
that is honest rather than complete — the catalogue grows as the rotation lands them.


### Cycle 39 — the instruments were the story, not the sources

Four defects found today were in the checking machinery, not the data, and each had been
reporting success while blind:

1. **The daily updater's 45-minute cap could not fire.** `with ThreadPoolExecutor(...) as ex`
   calls `shutdown(wait=True)` while an exception propagates, so SIGALRM raised UnitTimeout at
   10:47 and the context manager then drained the unit's remaining ~100 slugs until GitHub killed the
   step at its 250-minute cap. Memory flat at 2.5 GB throughout — a hang, not an OOM. Other
   fetchers shared the shape (boe, ksh_stadat, ons_uk); all now use
   `_common.cancellable_pool`, which drops the queued backlog and joins only what is running.

2. **The rotating freshness probe never rotated.** Its bookmark went through a store-path helper
   that rejects `_aqueduct/` keys, so it re-checked abs..bcrp on every run and had never reached
   a source past 'b'. It printed a warning saying exactly that, every run, under a reassuring
   "0 stale" summary. Fixed to a plain R2 key; the first real sweep then covered 30 sources /
   234 objects and found **eia stale 4 of 7** — repaired, 7/7 identical, verify exit 0.

3. **The mirror-vs-store diff cannot see a corruption that hits both copies.** XPRO's ticker was
   re-pointed to a new CIK, the refresher wrote the successor's FOUR facts over the store, and
   the mirror got the same four — footer_diff printed SAME while 19,395 rows were gone. XOM was
   visible only because its mirror happened to be stale. The witness that works is the
   catalogue's own `metadata.n_obs`, written by a different code path at a different time:
   sweeping all 17,274 companies against it found exactly one casualty, and it was XPRO.
   `tools/audit_store_vs_catalogued_size.py` makes that check mechanical.

4. **A verdict with a blank reason.** `verify_source_served` prints NOT REACHABLE whenever
   `reachable` is False, but only knew two causes — so a failure of its OWN D1 probe rendered as
   "…agree, but . Users cannot fetch these ids yet." scb showed that and returned SERVED a minute
   later. It now distinguishes "broken" from "could not check".

The common shape: an instrument that cannot tell *I did not look* from *it is fine*. Every one
of them passed while blind, and three of the four announced their own blindness in text nobody
read.


### FIRST COMPLETE fleet served-vs-store baseline — 54 passes, 2,137 objects, 4 stale sources

The fixed rotation (R393) made a full alphabet sweep possible for the first time. Two complete
circuits on 2026-08-07/08: **54 passes, 2,137 served objects byte-compared against the store,
across every catalogued source with a local mirror.** Four sources came back stale, every one
explained and repaired or in repair:

  eia               4/7  — mirror had lagged the store; re-derived, now 7/7 identical, SERVED
  unctad_ciocgeaia  8/8  — served period-START dates where the store held period-END;
                           re-derived, now 8/8 identical
  usda              1/8  — the known ~20%% staleness (#124); the byte-exact bulk rewrite of all
                           69,704 tables is running (verify gates 30/30 + 20/20 passed)
  wid               8/8  — NOT what it looked like: the resolver read the superseded monolith
                           beside the shards and double-counted (R384's collision). With the
                           monolith excluded from both readers the real signal appeared — the
                           served objects are behind the shards' 2025 revisions on ~half of
                           2.4M series — and the --only-catalogued bulk rewrite is running
                           (verify 40/40 + 120/120 byte-identical, 393,196 uncatalogued store
                           keys skipped and counted; cataloguing them is Ahmed's D1-headroom
                           call).

Everything else — roughly 135 sources — served exactly what the store holds. This is the
baseline the daily CI probe now advances from, five sources per run, bookmark persisting.


### wid coverage audit: the catalogue was RIGHT (0 behind of 2.4M) — and the monolith is not a subset

Before the wid rewrite finished I audited catalogue coverage against the shards, expecting the
1.8M rows with end_date 2024 to be stale. They are not: joining all 2,465,197 catalogued wid ids
against per-series max(obs_date) across the 412 shards found the catalogue BEHIND on **zero**
series. Those series genuinely end in 2024. The hypothesis died on one read-only measurement,
which is the cheap way for it to die.

What the audit did find: **1,190 series where the catalogue promised a LATER end than the shards
hold** (e.g. wid:WID:bfiincj992:p10p100:992:j:CN-RU — catalog 2015-12-31, shards 2014-12-31).
The monolith holds the missing year; the shards — a full fresh crawl of the publisher — do not.
That is a publisher retraction of the old vintage's final observation, so the SHARDS are right
and the metadata was wrong. All 1,190 end_dates corrected in catalog.db to the shard truth;
re-join confirms 0 remaining. D1 carries the old end_date for those 1,190 until their rows next
sync — cosmetic at 0.05%.

**FOR THE MONOLITH DELETION DECISION (reserved, Ahmed):** the monolith is NOT a pure subset of
the shards — it holds the retracted final observations of these 1,190 series (an older vintage
the publisher no longer ships). The size-verified archive copy preserves them either way, so
deletion still loses nothing that is not archived; but "the shards contain everything" would
have been a false premise, and now the decision can be made on the true one.

### TABLE-GRAIN coherence mapping FIXED (2026-08-26) — and what it does NOT fix

`_catalog_ids_for` had no rule for the 14 `imf_*_direct` sources catalogued at TABLE grain
over SERIES-grain stores, so 100% of every changed key missed, §5.7 booked "csv coherence
unmet", and the run demoted to `partial` — which never sets `last_success_utc` (R231), so the
served CSVs never re-derived either. The fingerprint was R221/R245: unmapped equalled the
source's own distinct-key count EXACTLY (imf_mfsma_direct 3,016 == 3,016).

Fixed in c414c1a35 by a per-source POSITION SPEC (`_TABLE_GRAIN`) mirroring each source's own
resolver in `clients/python/econdl/_resolve.py`. Measured after, backend printed as r2, full
stores: mfsma 3,016->468 ids/0 unmapped; mfsir 3,423->510/5; mfsfmp 284->207/2; mfsofc
4,704->231/0; mfsdc 36,620->539/22; bopagg 7,839->208/0; psbs 14,018->86/0; ctot 4,320->360/0;
er 10,474->681/0; gsli 80,398->233/0; qgfs 20,502->267/0; imts 472,238->2,937/0. dip
776,752->5,180/0 and pip 3,126,127->8,876/0 proven by round-trip.

TWO THINGS THE NEXT SESSION SHOULD KNOW:

1. **It is NOT proven in production.** No run has exercised it. Confirm on the next scheduled
   updater-daily that these sources' notes stop reading "csv coherence unmet" — and that
   imf_mfsofc_direct stops blowing its 60-minute csv fence. Its mapping now takes 0.2 s where
   4,704 unmapped keys previously cost ~2.9 s EACH in the `LIKE ? ESCAPE` full-scan branch
   (measured: mfsir's 5 residual keys alone cost 14.6 s), i.e. ~3.8 h — that is the fence's
   likely cause, now explained by measurement rather than asserted.
2. **The D1 amplification was the real hazard, not the mapper.** Mapping ids queues them for
   `core/sync_catalog_d1.py`, whose FTS delete was chunked at ROWS_PER_STMT=20. `series_fts` is
   `fts5(series_id UNINDEXED, ...)`, so one statement full-scans it: MEASURED on live D1
   2026-08-26, `SELECT COUNT(*) FROM series_fts WHERE series_id IN (<20 ids>)` reads
   **23,843,482 rows in 16.4 s**. Newly mapping 20,783 ids at 20/stmt = 1,040 statements =
   2.48e10 rows **PER RUN, recurring**. `FTS_DELETE_PER_STMT = 500` makes it 42
   statements = 1.0e9 rows. Anything that increases the number of ids the sync touches must re-do that
   arithmetic FIRST (R492).

### 4 uncatalogued MFS tables — a cataloguer defect, not a data property (2026-08-26)

The residue the mapper now reports honestly. Two different causes, which is why "4 misses" was
not an acceptable way to leave it:

- **`MFS_DC:G759.M` — REAL GAP, worth fixing.** 6,490 store rows / 22 series, current to
  **2026-06-30**, and its siblings `MFS_DC:G759.A` and `MFS_DC:G759.Q` ARE catalogued. Live
  data at a frequency no user can reach.
- **`MFS_FMP:SYR.A` (2 rows to 2010), `MFS_IR:DJI.A` (4 rows to 2003), `MFS_IR:SYR.A` (108 rows
  to 2010)** — countries with NO catalogued siblings at all. Dead IMF tails; leaving them
  uncatalogued is correct.

### ~~istat — still upstream-dead at day 19~~ WITHDRAWN 2026-09-17: it recovered on 2026-08-30

**Do not carry the heading below into another session.** It was true when written and had been
false for eighteen days by the time I read it, and I nearly built a twenty-flow investigation on
it. What follows is the original note, then what today's measurement says.

> (2026-08-26T15:11Z) The runbook's 2026-08-07 note says "when ISTAT restores the host the
> preflight passes". That is a PREDICTION, and R475 says measure it rather than wait. Re-probed
> with a control:
>
>     sdmx.istat.it         302 self-redirect -> https://sdmx.istat.it/   (TCP open)
>     esploradati.istat.it  TCP 443 timeout
>     www.istat.it          HTTP 200                                      <- control passes
>
> So it is ISTAT, not our egress, and the outage measured on 2026-08-07 is unchanged. Its daily
> `transient_fail` is `UNEXPECTED:TooManyRedirects('Exceeded 30 redirects.')` rather than the
> clean preflight abort the module documents — the 302-self-redirect shape is not caught by
> `_preflight()`. Small, source-local, and worth doing so the verdict reads honestly; it does
> not change the outcome. Nothing else to build here.

WHAT THE RUN HISTORY SAYS (state.db `runs`, read 2026-09-17). The three `TooManyRedirects`
runs on 08-18, 08-22 and 08-23 ARE the outage. Every run from 2026-08-30 onward is a `partial`
that merged rows, and the sweeps are real work: 1,081.6 s over 159 sub-units on 09-06,
3,894.1 s over 395 on 09-09, 10,655.4 s over 100 on 09-14. A live probe with the same control
on 2026-09-17T06:08Z now reads `esploradati.istat.it` at HTTP 302 with a 0.197 s connect, where
2026-08-26 measured a TCP 443 timeout.

WHY IT STILL READS RED, which is a different fact: `succ_age` is 65 days because a `partial`
never stamps `last_success_utc` (R231), and istat is permanently `partial` for two reasons that
have nothing to do with the outage.

1. **Host-dead aborts.** `istat.py` stops a whole run when every HOSTS base fails a 10-second
   TCP connect probe, which is deliberate — it stops istat paying a dead publisher's timeout on
   2,483 flows — but it costs the source its slot. The signature is a ~40 s run booking exactly
   two transient sub-units, the second being "every ISTAT host unusable this run".
2. **Structural residue** — 20 of 395 sub-units on the 09-09 sweep, 5 of 100 on 09-14, 1 of 159
   on 09-06, and a DIFFERENT set each time, which argues against a fixed list of broken flows.
   The message covers two causes at once ("real body parsed 0 rows, **or** withdrawn from both
   catalogs"), which is R299's shape: one label over a self-healing cause and a permanent one.

OPEN, and the reason a measurement is running rather than a fix: every istat run that STARTED at
22Z or 23Z died on the host-dead abort (8 runs), while the runs that swept began 00Z-01Z. A
same-pass control on a different publisher (`bls`, same local runner) shows no such clustering,
so it is not our egress. Eight runs is not enough, and the sample was chosen by the scheduler
rather than by the clock. `tools/probe_istat_hosts.py --hours 21 --every 10` is sampling both
hosts on a fixed cadence with a positive control (www.istat.it) and a negative one
(127.0.0.1:9 — it MUST refuse), and `--summarise` withholds a verdict unless the controls hold
and at least 12 distinct hours are covered. Read that before proposing a schedule change.

ALSO MEASURED, and worth knowing before anyone reads istat's cost band: `run_cost_estimate` is
MAX over the last five runs, so istat's own 15-42 s failures put it in the 120 s FAST LANE for
the ten runs from 2026-07-14 to 2026-09-04. It left only when the 09-06 sweep entered the
sample, and reads band 3 (10,655 s) today. Five consecutive aborts are enough to re-enter, and
there have been six in a row. The fetcher's Deadline bounds the damage; it cannot fix the
misclassification, because an abort is genuinely short.

### dst: 275 of 333 recently-active store tables have NO catalog row (measured 2026-08-27)

The daily's "csv coherence unmet: 2 changed series_keys have no catalog mapping" is the
visible tip: joining ALL 333 dst cursor keys (cloud state.db) against catalog.db, 275 miss.
The catalog holds 1,963 ids, every one shaped `dst:DST:<TABLE>`; the misses are store keys
like `DST:ABST` / `DST:AED` / `DST:AFG` whose exact form `dst:DST:ABST` has no row — real
tables the store updates that no user can discover (the R60/R213 hosted-but-invisible
class), NOT a key-form defect (58 of 333 map exact-form fine, e.g. DST:AED10A).

Work item, in pipeline order (Checklist B): catalogue the missing tables (broaden_catalog /
catalog_complete dst — licence CLEARED, verify against DATABASE_LICENSES_VERBATIM.md first),
derive their CSVs, R2 catalog refresh (NOTE: refresh_r2_catalog is classifier-blocked for
Claude sessions — R250 — hand Ahmed the exact command if still blocked), D1 sync, verify.
Until then dst's occasional 2-key demotes are THIS gap, not a fetcher bug.

### WORKSTATION STARVATION — the local pass reaches almost nothing (measured 2026-08-28, AR-017)

The nightly `run_local_heavy.ps1` pass has ended `rc=124` (hard stop) on 08-24, 08-25, 08-26
and 08-27, writing ZERO run rows each time, because `istat` took its lease 3 seconds after
launch and held it for the whole 221-minute budget. istat's dead-host fix (this session)
stops that WHILE ISTAT IS DOWN, but the class is systemic and returns the day it recovers:

- `orchestrate.py:180-182` makes the per-unit SIGALRM timeout a NO-OP on Windows, justified
  by "the workstation job runs with a 2,880-minute budget and no hard kill" — BOTH clauses
  are now false: the ps1 clamps to ~221 min and taskkills at +10.
- istat's cost estimate is **16.2s** (`state.run_cost_estimate` = MAX of the last 5 runs:
  15.1/15.7/16.2/0.0 — all aborts) against `FAST_LANE_SECONDS = 120`, so it lands in band 0
  and runs FIRST every night. The estimate is self-perpetuating: every run aborts fast.
- istat's `update()` has NO budget cooperation at all (no `Deadline`, no `deferred_unit`);
  2,442 local flows x >=1.0s `RATE` alone is >=41 min, realistically 2.8-4h under r2.
- Already starved, last ATTEMPT: noaa 2026-08-03, fhfa 2026-08-06, census 2026-08-06,
  bls 2026-08-18, oecd 2026-08-18, bea/eia/statcan 2026-08-22. bea/bls/fhfa/statcan are
  exactly the RED-DATA rows the cloud gate reports.

FIX OPTIONS (not chosen — needs a decision): implement the wall clock on Windows (a watchdog
thread, since `setitimer` is absent) AND/OR give istat a real per-source `Deadline`, AND/OR
stop `run_cost_estimate` trusting durations from aborted/killed runs.

### eurostat re-key — COMPLETE on R2 since 2026-08-30 07:23Z; the "run to completion" item is STALE

Measured 2026-08-31 against the store the cloud reads (AQUEDUCT_BACKEND=r2): the R2
`_rekeyed.json` marker records `files_seen=7214, clean=7214, touched=0, conflicts=0,
completed 2026-08-30T07:23:56Z`, and the live listing counts exactly **7,214** parquets —
marker == store, guard condition met. Today's daily still PRINTS "the one-time re-key
migration has not completed (_rekeyed.json says 7213...)" — that is the STORED note from
eurostat's last ATTEMPT (2026-08-25, before the completing pass), the R231/R339 snapshot
trap this file already documents twice. Nothing to run; the item closes when eurostat's
next attempted run shows the guard released (stalest-first ordering should reach it
within days — if its attempt age keeps growing past ~3 more days, force it:
`gh workflow run updater-daily.yml -f source=eurostat -f force=true`, minding the
aqueduct-updater single-slot eviction rule R291 before dispatching).

### Phase-3 triage stubs CLOSED 2026-08-31 (stat_slovenia)

- **stat_slovenia "annotation" — already recorded.** The 1517309S declined-fix rationale,
  the 05W counter-file repair, and the `_sweep_offset.json` bookmark shape are all in this
  file and the landmines table; nothing further to write.

### TABLE-GRAIN mapping (c414c1a35) — PRODUCTION-PROVEN 2026-08-31

The "NOT proven in production" caveat closes: every imf_*_direct family member that MERGED
rows after the fix booked **ok** with last_success SET on 2026-08-26 (a partial can never
set it, R231): mfsma +56 clean · **mfsofc +168 clean — the former 60-minute-fence blower**
· mfsfmp +1 and mfsir +25 with non-demoting "csv coverage note" tails. The `no_change`
members haven't merged since (proof not applicable). imf_imts_direct's 180-min UnitTimeout
is the separate local-route giant class, not the mapper. Instrument: unit_state sweep over
the 14, fresh-pulled state 2026-08-31; the mfsofc heavy job's own NOT-DUE line carries the
same timestamp. Heavy run 33409577110 (manually dispatched after both crons were lost):
**35/35 jobs green, conclusion success**.

### dst "275 uncatalogued tables" — CLOSED 2026-08-31: the gap no longer exists

Re-measured at the honest grain (distinct TABLE tokens across all 813 store parquets vs
catalogue — the 08-27 census and my first re-check both compared FILE names against TABLE
ids, a unit error): store tables == catalogue == **2,264 exactly, 0 missing both
directions**. The catalogue grew 1,963 → 2,264 after the 08-27 measurement and the 08-27
15:30Z R2 coherence refresh carries it (the 08-28 run mapped all but 11 genuinely-new
keys — the routine trickle, absorbed by the next periodic refresh). Full DoD proven:
`verify_source_served --source dst`: MISSING 0, ORPHANED 0, byte-compare 25/25 identical
(after syncing the one 32-row-stale mirror file), D1 2,264 == catalogue, live-listed →
**SERVED**. The FOR-AHMED refresh-command request is WITHDRAWN — nothing blocks on it.

### eurostat "540 vanished files" — CASE CLOSED 2026-08-31 (R532); the REAL item is a 440-flow backfill

No deleter existed: 487 duplicate $DV orphans deleted 08-08 (catalog-guarded, receipt
_dv_delete.log) + 54 orphans 08-17 under "Ahmed directive 'delete'" (receipt JSON);
identity closure 7,754 − 487 − 54 + 1 = 7,214; both adversarial verifiers NOT-REFUTED.
Neither wave was ledgered — that recording gap is R532's rule.
~~**THE BOARD'S LARGEST SERVING GAP, newly minted:** the 440 catalogued-but-fileless flows
were NEVER INGESTED and carry **60.3% of catalogued eurostat observations** (every
≥100M-obs flow; raw .tsv.gz + June-vintage clean_grouped exist locally for all 440).
Backfill scoping is REQUIRED before any run: size the storage/class-A cost (the
new-giant-storage-quote-first standing order applies — numbers go to Ahmed BEFORE the
pull/ingest), choose desktop-first local ingest vs fetcher re-pull, and review the plan.~~

> **CLOSED 2026-09-07 — THE GAP IS EMPTY. Re-measured before scoping the backfill, and there is
> nothing to back-fill.** Store side through `updater.blob` with `AQUEDUCT_BACKEND=r2` (resolved
> backend printed, R335), catalogue side by PRIMARY-KEY RANGE (`>= 'eurostat:' AND < 'eurostat;'`,
> never `WHERE source_id=?` — R715/R721/R723):
>
>     store parquets (r2)      7,654        catalogue rows (PK range)  7,654
>     CATALOGUED, NO PARQUET       0        PARQUET, NO CATALOGUE          0
>
> Second instrument (R342 — a different one, not the same query again): a direct boto3 listing of
> `clean_full/eurostat/` counts the same **7,654** objects, **11.32 GB**, LastModified spanning
> 2026-08-08 .. 2026-09-01 (7,436 in August, 218 in September); largest `HLTH_CD_YRO` 235.63 MB,
> `PROJ_19RP3` 176.56 MB, `MIGR_ASYRESCRA` 175.31 MB, and 344 objects under 2 KB (genuinely small
> flows — `ENPS_MAR_EQ300` is 1,286 B and R695 already records it as real). So the files exist AND
> carry data; this is not a directory of stubs.
>
> **Where the 440 came from:** the re-key marker recorded `files_seen=7214` on 2026-08-30 07:23Z and
> the listing that day counted 7,214. 7,654 − 7,214 = 440. The store has since gained those 440
> objects. The entry above was true when written and is a snapshot, not a standing fact — which is
> what the header of this file says about every number in it.
>
> **FIRST INSTRUMENT WAS WRONG, and it took ten seconds to catch:** store codes are UPPERCASE
> (`AACT_ALI01`), catalogue codes lowercase (`aact_ali01`), so the naive set difference returned
> 7,654 in BOTH directions. A difference equal to the whole population is an instrument error, not
> a finding (R123, R112). Case-fold before comparing identifiers across these two stores.
>
> **NOT measured, so not claimed:** whether each flow is COMPLETE against the publisher. This says
> the catalogue and the store agree on WHICH flows exist, nothing about how many observations each
> holds. Instruments: `scratchpad/eurostat_gap.py`, `eurostat_gap2.log`, `eurostat_lastmod.log`,
> `eurostat_sizes.log`.

### cbs_nl refresh sweep COMPLETE 2026-08-31 (9,081,645,170 obs) — nothing to catalogue

Full pass 5,956 tables: 5,157 skips (already held + current), 7 tables started at skip=0
and flushed 0 obs with no further log lines (86227-86231NED, 85174NED, 83673NED — new
catalog entries that returned nothing: classify each as upstream-empty vs quiet-failure
before believing either), 4 tables hit HTTP 403 (82538NED among them). The TODO's
"catalogue new tables, regen, deploy" trigger is VACUOUS this pass — no new data landed.
FOLLOW-UPS queued, not started (one-source rule): probe the 7+4 individually; run the
deferred cbs_nl collision census (census v3 skipped it while the sweep wrote).

> **THE 7 ARE CLASSIFIED, 2026-09-07 — ZERO QUIET FAILURES.** Read from the crawler's own guard
> logs (`logs/guard_cbs_nl_0907_0434.log` and the three before it) plus
> `data/clean_full/cbs_nl/_repull_zero.json`. Six of the seven now HOLD ROWS and are skipped as
> current — `skip <id> (N rows)` is `ingest_cbs_nl.py:1150`, the `verdict is None` branch, where
> `n` is the held row count:
>
>     86227NED     80 rows      86230NED  1,740 rows      83673NED  2,750 rows
>     86228NED    133 rows      86231NED  1,344 rows
>     86229NED     27 rows
>
> So "started at skip=0 and flushed 0 obs" was a snapshot of that sweep, not a standing state.
> The remaining one is genuinely upstream-empty and the crawler says so with its discriminator:
>
>     !! 85174NED: crawled 2 rows and wrote ZERO observations (period_col='Perioden',
>        every period code was undatable, discards={'unparsed:len2:00': 1, 'unparsed:len2:01': 1})
>        - no datable period in the whole table
>
> The whole table is TWO rows and both period codes are the bare two-character strings `00` and
> `01`. Non-zero discards is exactly the condition `ingest_cbs_nl.py:1587-1592` uses to separate
> "no datable period in the whole table" from "NOT ONE row was dropped by a counted rule - this is
> a DEFECT", so this is the benign branch, by the code's own test rather than by my reading of it.
>
> `70739ned`, the other `_repull_zero.json` entry, is not a crawl failure either: `SKIP 70739ned:
> no period column in 9 columns (CBS declares no TimeDimension for it - it is a cross-tabulation,
> not a time series, so it has no observations to contribute)`. Its zero record is from a pass
> before that rule existed. Both entries have `served_rows: 0`, so nothing is served for either and
> the coverage audit's summary line - "re-pull produced ZERO observations, served copy kept" - is
> imprecise for these two: there is no served copy to keep.
>
> **STILL A DECISION, and it is the only live one for cbs_nl:** `_repull_deferred.json` holds five
> tables over the automatic ceiling (`REPULL_MAX_ROWS = 25,000,000`), totalling **404,098,848
> rows** — 84547NED 106,206,336 · 85468NED 119,206,080 · 85451NED 93,661,920 · 85721NED 59,864,832
> · 85371NED 25,159,680, oldest noted 2026-08-24. CBS has revised all five upstream; our served
> copies are behind until someone says yes. The ceiling is deliberate (the comment at
> `ingest_cbs_nl.py:132-138` derives it from the measured distribution of the 329 revised tables:
> median 22,560 rows, p90 2,044,848, then those five outliers), so this is a cost/time decision,
> not a bug. What the deferral COSTS, from the parquet footers (row-group statistics, never a whole
> read — R244) and `_repull_deferred.json`:
>
>     table         rows      our newest obs   CBS revised   our file written
>     85468NED   119,206,080    2024-12-31      2026-07-09     2026-06-17
>     84547NED   106,206,336    2026-04-01      2026-08-31     2026-06-21
>     85451NED    93,661,920    2024-12-31      2026-08-17     2026-06-16
>     85721NED    59,864,832    2026-06-01      2026-08-31     2026-07-05
>     85371NED    25,159,680    2025-12-31      2026-08-24     2026-06-21
>
> Every served copy was written in June or early July 2026 and CBS has published a revision since;
> two of the five carry nothing after 2024-12-31. **The re-pull DURATION is NOT measured and must
> not be guessed:** the newest guard log has no successful large crawl to time it from (everything
> current was skipped, and the only non-skipped tables were HTTP 403s), and `$skip` is O(offset) so
> it is not linear in rows — R703 is the entry about a threshold reasoned to instead of measured
> and then shipped as fact.

### statcan: the change feed is SINGLE-DAY and the fetcher read it as a since-feed, for its whole life

FIXED 2026-09-17 for new work; the BACKLOG IS NOT RECOVERED and needs two more steps, below.

`getChangedCubeList/<date>` means "changed ON <date>", not "on or after". Measured against
www150 by the test a since-feed cannot pass — its count can only be NON-INCREASING as the date
advances, because a later date covers a subset:

    2026-08-18   3        2026-09-10   15        2026-09-15   14
    2026-08-27  52        2026-09-12    0        2026-09-16   15
    2026-09-03  30        2026-09-14   16        2026-09-17   60
    2026-09-07   0

Five adjacent pairs increase, and two dates return ZERO while later dates return more. Confirmed
by a second, independent instrument: `getAllCubesListLite`'s per-day histogram of `releaseTime`
reproduces those daily counts on 9 of the 10 days (the shortfalls are cubes that changed that day
AND again later, of which lite keeps only the latest release).

What it cost: `update()` polled ONE date per run and then advanced the watermark to today, so on
a weekly cadence six days in seven were never inspected by any feed. **505 cubes have been
released since 2026-07-29 and we hold 456 of them.** None could have reached us by this route.

`_changed_pids` now enumerates `getAllCubesListLite` (8,270 cubes, `releaseTime` present on
8,270 of 8,270) and filters on it — one request, complete set, no arithmetic that can skip a day.
It FAILS CLOSED: an empty or implausibly short list raises rather than reporting "no cubes
changed", because that verdict advances the watermark.

> **CORRECTED 2026-09-23 (R1090) — the order below is WRONG; read this first.** Step 1's premise,
> that the vector-map read is "the ~7.5 min/cube term", was never measured (the run log records
> nothing per cube). Measured today: one `getBulkVectorDataByRange` of 250 vectors takes **~40 s**
> (43.99 / 43.99 / 32.09 s, n=3, cube 24100058, latency not tracking volume). The backlog is **478
> held cubes released since 07-29, 1,514,219,430 rows, 69,547,320 vectors** (97 cubes over 1M rows
> hold 97.7% of the rows) - so ~278,000 requests, on the order of MONTHS sequentially, against a map
> read of ~1.7 h for the whole backlog at the fetcher's own 250,644 rows/s. A map cache saves ~1%.
> The lever is the path per cube: the 250-vector tail for small cubes, the bulk full-table download
> the ingester already uses (one request per cube) for large ones. Design that FIRST; the budget-skip
> item below still applies after it. Instruments: NUMBERS.md rows "statcan's release backlog is 478
> held cubes" and "statcan's vector path costs ~40 s per 250-vector request".
>
> **UPDATE 2026-09-23 (R1091): DESIGNED AND BUILT on branch `fix/statcan-whole-table` — every cube,
> not only the large ones.** The tail costs ~0.16 s PER VECTOR (1 vector 0.8 s, 10 vectors 1.7 s), so
> the whole table wins on every cube measured (break-even ~21,000 observations per vector). The
> fetcher now re-downloads each changed cube, parses it with `jobs/ingest_statcan.parse_zip_to_parquet`,
> gates it on getCubeMetadata (exact for cubes with vectors; vectorless cubes need zero dropped rows
> and at least the stored rows), requires 90% of the stored keys, and merges with
> `merge_and_write_bounded(new_path=...)`. It also quarantines a cube after 3 deterministic failures
> on one release, refetches re-released cubes, saves after every cube, goes smallest-first, and
> checks the run's remaining time. 24100058 (53.3M rows) takes ~12 min in total. Once it merges,
> the order below becomes:
>   (a) the budget skip (item 2) - unchanged, still first;
>   (b) rewind the watermark to 2026-07-29 (item 3) - now hours of work, not ~57 h, and item 1 is moot;
>   (c) **SERVING**: users read statcan through table-grain CSVs from `tools/derive_statcan_tables.py`,
>       which the updater never calls, so a refreshed cube reaches nobody until its tables are
>       re-derived. Parts are named by dimension VALUE (`statcan:<pid>#<part>`), so a relabel
>       (24100058: "Windsor" -> "Windsor - other locations", 590,276 rows) moves a public id and needs
>       the catalogue. That runs into the frozen D1 sync (Ahmed's cost decision).
>   (d) regenerate docs/runbook/statcan.md from a checkout that has `data/` (gen_runbook reads
>       state.db and catalog.db).

STILL OPEN, in this order — the first two are prerequisites for the third (SUPERSEDED, see above):

1. **The per-cube vector map has no cache.** `_disk_vector_map` re-streams four string columns of
   every changed cube from R2 on every visit, which is the ~7.5 min/cube term behind the 09-11
   run's 13,567 s over 30 cubes. `_incr_state.json` is 35 bytes and holds only
   `last_release_date`, while `registry.yaml:4391` describes it as "release-date watermark +
   per-cube cursors". NOT a small change: the map is one entry per distinct vector and is
   unbounded for the census giants, so a cache design needs its own size measurement first.
2. **statcan is BUDGET SKIPPED, and the `killed_external` row is what locks it out.**
   `orchestrate.py:1782` reserves `2 * _unit_timeout_min()` = 90 min worst case; before the kill
   row its estimate reserved ~42 min, after it the reserve pins at the 90-minute cap and a
   clamped local pass can never fit it. The recorder built to make starvation visible made this
   source unschedulable. Log line to grep: `BUDGET SKIP statcan/_all`.
3. **Then, and only then, rewind the watermark.** It reads 2026-09-05, so even the fixed
   enumeration reaches only the 151 held cubes released since then — the ~305 released between
   2026-07-29 and the watermark stay unreachable until it is rewound. Safe in itself
   (`merge_and_write` dedups on `(series_key, obs_date)` and never shrinks), but at the observed
   uncached rate it is ~456 cubes x 7.5 min = **~57 h** of local-route time, which is why (1)
   comes first. Rewinding before (1) and (2) does nothing except re-walk a window that cannot
   finish.

ALSO WORTH KNOWING, because two numbers here mislead:

  * **`newest_obs 2026-07-29` is not a store measurement.** It is the max of 24 per-series
    cursors left over from the 2026-08-02 partial (`health.py:121` builds it from cursors, not
    from the store). Measured from parquet footers under r2, cube 10100139 holds 675,830 rows to
    **2026-09-08**. The gate is red for a real reason; that number is not the evidence.
  * **The watermark advanced over a run that merged nothing.** R753's guard only raises when the
    store holds ZERO cubes (`if not held:`); during a PARTIAL restore it stands down, and
    `statcan.py` advances on `all_ok`, which stays true when every changed cube is skipped as
    absent. The 2026-09-05 watermark was written 41 minutes into a multi-day restore. Given the
    feed defect it cost little, but the mechanism is live.

And the publisher IS ahead — confirmed at the datapoint level, not from metadata: 6 of 6 probed
vectors across 3 cubes, with a negative control (vector 999999999 -> status FAILED, empty
datapoints). The staleness is ours.

## stat_estonia — OPEN cataloguing gap: 17 stored tables with no catalogue entry (measured 2026-09-23, review R1133)

The registry declares `catalog_scope: subset` for stat_estonia (fix/stat-estonia-changed-tables). A pass
that merges rows only into an UNCATALOGUED table then reads as a coverage note, not ATTENTION. That is
sound for serving: a changed catalogued table maps exactly. But the health gate no longer shows a table
that has rows and no catalogue entry, so THIS ENTRY IS THEIR RECORD. Do not delete it until the list
below is re-measured as empty.

Measured on R2 (the review's `scratchpad/AR_subset/e2_estonia_store.py` and `e5_estonia_17.py`):
3,447 of the 3,464 table prefixes with stored rows are catalogued. These 17 hold 15,667 series and
have no catalogue entry. All 17 are also in the desktop store.

| Table (store prefix) | Stored rows | Stored obs dates |
|---|---:|---|
| `EE:keskkond:keskkonnakaitse-ja-jarelevalve:Investeeringud kliimamuutuste ohjamiseks:KK22.PX` | 345 | 2021-12-31..2023-12-31 |
| `EE:keskkond:keskonna-arvepidamine:metsa-arvepidamine:KK54.PX` | 130 | 2022-12-31..2023-12-31 |
| `EE:keskkond:keskonna-arvepidamine:metsa-arvepidamine:KK55.PX` | 54 | 2022-12-31..2023-12-31 |
| `EE:majandus:majandusuksused:ettevetjad:ER022.px` | 23 | 2025-12-31 |
| `EE:majandus:majandusuksused:ettevetjad:ER0250.px` | 138 | 2025-12-31 |
| `EE:majandus:majandusuksused:ettevetjad:ER0260.px` | 115 | 2025-12-31 |
| `EE:majandus:majandusuksused:ettevetjad:ER0271.px` | 414 | 2025-12-31 |
| `EE:majandus:majandusuksused:ettevetjad:ER0280.px` | 108 | 2025-12-31 |
| `EE:majandus:majandusuksused:ettevetjad:ER0290.px` | 207 | 2025-12-31 |
| `EE:majandus:majandusuksused:ettevetjad:ER0308.px` | 3,036 | 2025-12-31 |
| `EE:majandus:majandusuksused:ettevetjad:ER0320.px` | 792 | 2025-12-31 |
| `EE:majandus:majandusuksused:ettevetjad:ER220.px` | 6 | 2025-12-31 |
| `EE:majandus:majandusuksused:kasumitaotluseta-uksused:ER0421.px` | 414 | 2025-12-31 |
| `EE:majandus:majandusuksused:kasumitaotluseta-uksused:ER0430.px` | 23 | 2025-12-31 |
| `EE:majandus:majandusuksused:kasumitaotluseta-uksused:ER0440.px` | 23 | 2025-12-31 |
| `EE:majandus:majandusuksused:uldandmed:ER005.PX` | 168 | 2025-12-31 |
| `EE:rahvaloendus:rel_vordlus:rahvastiku-demograafilised-ja-etno-kultuurilised-naitajad:RLV445.px` | 18,055 | 2011-12-31..2021-12-31 |

WHY IT IS A GAP AND NOT CURATION: the only cataloguer for this source is the manual desktop tool
`tools/catalog_pxweb_flowgrain.py`. The updater never catalogues a table that lands rows for the first
time, so every new table joins this list without a signal.

TO CLOSE IT: run the cataloguer for these tables; then the D1 catalogue sync (frozen at the time of
writing, so nothing catalogued reaches a user until it runs); then re-measure this list against R2 and
the catalogue, and replace this table with the new measurement.

SOUNDNESS RESTS ON THE EXACT MAPPING: the orchestrator's zero-mapped sample cannot see a `.PX` table
prefix (0 dot-prefix hits over all 4,978 listed tables), so it cannot catch a catalogued table the
exact mapper misses. Today the exact mapper has 0 case or prefix mismatches against the store.

### cso, five half-year tables HELD until their dates are repaired (2026-12-24)

HMAA01, HMAA03, HMAA04, HMAA05 and RIH02 have the second half of each year at 1 April in the store (104,374 rows on R2's files of
2026-12-24); it is 1 July. The values are right. None of the five is in the catalogue (local copy of 2026-12-24T13:34Z).
The loader reads the axis now, and does not ask for these tables while one of their rows stands in April: `HALF_YEAR_TABLES` in
`updater/strategies/fetchers/cso.py`. A pass names a held table and is `partial`. When the repair is made, they load with no change
of the code. NEVER load one of them by another way before that: April and July would stand side by side.

### cso, tables whose time axis holds spans: DECIDED 2026-12-24 (it answers the two entries below)

The owner said yes on 2026-12-24 to 282 tables, by name: the date is the END of the span (31 December of the last year; the
first day of the last month or quarter), and the span stands in the series key ("PERIOD=2016-2021"). The list is
`jobs/cso_span_tables.tsv`; the rule is `span_period` in `jobs/ingest_cso_ireland.py`; the tests are
`tests/test_cso_span_tables.py`.
- `2021/2022` in the 42 CPNI tables is the joint census: 2022-12-31, in each form that CSO writes (the HAZARD below).
- 5 more tables hold school years (HEA01, HEA02, HEA03, EAACC21, EAACC22). They follow the rule for school years (the year in
  which it begins) and have no PERIOD in the key.
- A span table that the store does not hold is asked for in each pass until it is held: its cursor had moved when it was skipped.
- A table that is NOT in the list is as before: `span_time` or `undated_time`, skipped and named. A new table with spans
  needs a line in the list first.
  On 2026-12-24 each table of the list had values. If CSO empties one that we never stored, it is asked for in each pass and
  named in the log; take it out of the list then.
- Stored is not public: a catalogue row comes only after the values of the table were counted.

### cso ROA41-ROA52: ten road-injury tables NOT HOSTED - a date-convention decision, not a bug (2026-09-23)

CSO indexes these tables' time axis (TLIST(A1)) by ROLLING FIVE-YEAR WINDOWS: '2019-2023',
'2020-2024', '2021-2025' (measured live 2026-09-23; ROA52 has 252 of 336 values non-null). The period
grammar declines multi-year spans ON PURPOSE - only a one-year span is an academic year - because a
loose range rule once promoted a classification axis to time (R288). None of the ten is stored or
catalogued (local catalog.db: 0 ids each). Branch fix/cso-publisher-empty stops them re-failing as
'unparsed' transient every run (outcome `span_time`, cursor advanced, nothing claimed held), so the gap
now shows only as one log line per release - THIS entry is where it is recorded.

To host them, choose which date a window stands for (period-END, 2023-12-31 for '2019-2023', matches
the library's dominant convention in DATE_CONVENTIONS.md) and apply it ONLY to an authoritatively
flagged time axis whose codes are all spans, with an injectivity check (two window lengths ending the
same year would collide). The catalogue title must then say the value is a five-year window.

HRD51 and DOTA09 (the other two of the twelve) are published with EVERY value null (DOTA09's note:
"removed pending a review"); they come back when CSO moves their release stamp.

### cso CPNI / EOSA / EAACC: 59 tables NOT HOSTED - slash-form time codes, a date-convention decision (2026-10-18)

Probed live 2026-10-18 (all HTTP 200, real values, authoritative TLIST(A1) axis). Every time code is
a slash form the grammar does not date:

| time code(s) | tables | axis label |
|---|---|---|
| `2021/2022` | CPNI09-10, 12-21, 23-40, 42-46, 48-53 (41) | Census Year |
| `2001/2002`, `2021/2022` | CPNI11 | Census Year |
| `2012/17` | EOSA01-12 | Academic Years |
| `2017/21` | EOSA13-14 | Year |
| `2023/2024` | EAACC21 (Year), EAACC22 (Academic Year) | |
| `2013/16` | EAACC05 | Year |
| `2012/21` (label `2012-2021`) | FAW011, FAW05 | found by review AR-346 in the next 80 unheld |

They are never stored. Before branch fix/cso-undated-never-stored they were booked 'unparsed'
transient, sorted first (unheld), and filled 59 of 60 slots of every run. Now the outcome is
`undated_time`: skipped, cursor advanced, named once in the note, fetched again when CSO moves the
release stamp.

DO NOT date `2021/2022` with the split-year rule: it is the joint census of Ireland (2022) and
Northern Ireland (2021), and the rule would put Census 2022 at 2021-12-31. To host them, choose a
date per form (e.g. 2022-12-31 for the joint census, period-END for `2012/17`-style windows) and
apply it only on an authoritative time axis, with an injectivity check. That is the owner's call.

HAZARD with that decision (review AR-346 S5): CSO's own forms are slash code + dash label (EOSA01
`2012/17` / `2012-2017`) and compact code + slash label (HSPAE136 `20112012` / `2011/12`). A CPNI
re-release coded `20212022` (the compact rule in cso.py `_parse_period` dates it) or labelled
`2021-2022` (the label fallback dates it) would put Census 2022 at 2021-12-31 SILENTLY, and a
re-release is exactly what re-fetches these tables. Not guarded yet; pin it when the convention is
chosen.

WHAT THE DRAIN LOOKS LIKE (measured 2026-10-18, corrected by AR-346 R3). The changed queue was
10,844; ~3,441 of the unheld matrices behind the 59 are uncatalogued (0 in the 7,896-matrix
catalogue). Without a reservation they would all go first, ~58 runs (~29 days) in which no served
cso matrix gets a revision. The same branch reserves half of each 60-matrix batch for HELD
revisions (`HELD_RESERVED_FRAC`), so served data moves from the first run; the uncatalogued backlog
then takes ~115 runs at 30 a run. The total stays ~200-375 runs at two crons a day. Expect cso to
read ATTENTION ('csv coherence unmet' from runs that pull uncatalogued matrices), not ROTATING,
while that backlog lasts. Do NOT raise CSO_MAX_TABLES on the cloud route: BUDGET_MIN is checked only
inside the fetch loop, the subject merges come after it, and the 45-min kill then discards the
batch's cursor and held writes (AR-346 addendum). A large-lane catch-up must run in chunks inside
the state lineage.

OPEN, same class (AR-346 S4, R313): this is the third head-blocking shape in a month (HRD51/ROA*,
then HSPAE136/EIIA15, then these). Any never-stored matrix that fails permanently for another
reason (`no_body` on a 404, `unparsed` for a non-time reason, no subject mapping) still holds a head
slot. Follow-up: a failure sidecar `{matrix: stamp}`, and a never-stored matrix that failed at the
same stamp sorts after held revisions.

OPEN (AR-346 S8): the never-stored check (`_stored_in_subject`) reads only the matrix's CURRENT
subject file. A matrix CSO moved to another subject, with rows in the old file and missing from
`_held.json` (R1113 found 67 such), reads as never stored and could be skipped while served.
Pre-existing for all_null/span_time; undated_time widens it.

REPAIRED IN CODE 2026-12-24 (AR-346 S9): CSO's `Navigation_API.Search` refuses a call with no filter
(-32099 "Validation failed"). Last good cloud run 34027525399 (2026-09-06), first bad 34716368620
(2026-09-12), 149 bad runs until 2026-12-24, none of which named it in its result. `core/cso_search.py` now
asks once per subject (98 on 2026-12-24) and compares each answer with the publisher's own table count; a
keyword search is cut at 100 rows, a subject search is not. A subject that was not read makes the pass partial
and names itself. Of 7,896 catalogue tables 487 are in Search alone. Check after the merge: the first cloud run
prints "catalogued matrices are absent from", and no "Search by subject" stands in cso's last_error.

OPEN, NEEDS THE OWNER'S YES (2026-12-24): 168 cso tables stand two times on R2, 98 in two subject files and 70
with two forms of the key; their public CSVs show each such period two times. `python
tools/audit_cso_copies.py` is red while one is left. `CSO_REPLACE_OLD_COPIES` (updater/strategies/fetchers/
_cso_copies.py) takes an old copy out when its table is LOADED, and only if CSO's answer holds each of its cells:
`list` prints, `yes` writes, not set = nothing. The switch does not select tables: name them with
CSO_ONLY_MATRICES, and take their entries out of `_collupd.json` first, or the pass finds nothing to load.

OPEN AFTER THE DATE REPAIR (2026-12-24): the code reads these periods now, but CSO's release is the same, so no pass
loads the tables again by itself. Take HSPAE26 (34 of 58 months missing) and PWLB01 out of `_collupd.json`. HMAA01,
HMAA03, HMAA04, HMAA05 and RIH02 hold each second half-year at 1 April: take those rows out BEFORE the new load, or
they stay beside the right ones at 1 July (a merge never removes a date).

### unctad DOT table grain: the mapping is fixed (PR #172); per-release COVERAGE is not (2026-10-19)

PR #172 makes the CSV mapper derive the UNCTAD DOT sources from the resolver's own set
(`_resolve._DOT_TABLE_GRAIN`). Before it, 9 of the 18 members mapped 0% of their changed keys. That
part is done. Two follow-ups are OPEN; neither is fixed by #172.

1. **A release reaches only part of a big member's CSVs.** `_unctad.update` reports EVERY pulled key
   as a cursor, so a merging pass maps the whole catalogue (criticalmineralstradebypart: 16,103 ids).
   The CSV phase stops at the 45-min soft budget (`AQUEDUCT_DERIVE_BUDGET_MIN`; run_local_heavy.ps1
   does not raise it, and the Windows fence is a no-op). Measured by review AR-347: 0.98 ids/s with 8
   threads on criticalminerals, so about 2,657 of 16,103 ids per pass. Serial cost per id:
   tradefoodprocbycat ~14 s, tradefoodcatbyproc ~16 s, biotrademerch ~90-100 s. The rest go to
   `csv_retry_queue`, and `_drain_csv_retry_queue` runs only inside `_should_derive_csvs(status)`
   (ok/partial). Between UNCTAD releases every pass is `no_change` (vintage probe matched), so the
   queue does not drain until the next release, and nothing turns red (the deferral note does not
   demote). Options: report merge-measured `changed_keys` from `_unctad`
   (`merge_and_write(report_changed_keys=True)`) so only changed ids derive; or book the deferred ids
   as desktop debt (`csv_desktop_owed`); or drain the queue on `no_change` passes too.
2. **A value-only revision never derives.** `_unctad.update` books `added_unit(max(0, after - before))`.
   A release that revises values without adding rows ends `no_change`, and `no_change` derives nothing.
   Same class as worldbank_esg. The merge-measured `changed_keys` option in item 1 closes both.

Measured 2026-10-18 (state, catalogue and store read-only; served CSVs by R2 GET): nothing served is
stale today. Full compares of every served CSV against the store found 0 differing rows for
criticalminerals (109,956,508 rows), creativegoodsvalue, gstptradematrix and oceantrade; the other
five members have every CSV newer than the store file. The 2026-10-05 note "+109,956,508 new rows"
is the whole store, not new data: under `AQUEDUCT_BACKEND=r2`, `blob.row_count` returns 0 for an R2
object that does not exist, so `after - before` was the store total. Do NOT run a one-off re-derive:
it would rewrite ~153k identical objects (old objects are plain CSV, a new PUT is gzipped, so the
skip-identical check would not catch them).

Also open, outside this class: a cursor-grain audit (real mapper, stored cursors) reads
GRAIN-MISMATCH for abs, bls, census, ecb, ember, ilostat, norgesbank, ons_uk and stat_slovenia.
Several of them report changed keys in a shape the stored cursors do not carry, so 0% there is not
proof of a failing run. Triage each on its own.

### dst - OPEN after PR #173 (BULK fallback; measured 2026-10-19)

PR #173 fetches VNASFK and VNKSFK in BULK format (their JSONSTAT and CSV POSTs answer HTTP 500 SYSTEM-100 since
2026-09-30) and declares dst `csv_grain: table`, so the health gate's remedy for an owed re-derive no longer names
the bulk campaign and `tools/derive_csv_bulk.py` refuses a dst campaign (R498). Open items:

1. **dst does not report `merged_rows=0` on a pass that merges nothing.** The orchestrator's no-cursors branch then
   books `full_rederive_owed` on any partial pass with no merge - a single DST bad hour is enough. The row booked
   2026-10-18T21:40:39Z was such a booking: 2,264 of 2,264 served dst CSVs were byte-identical to a derive from the
   R2 store (newest store write 2026-10-16T13:17:37Z), and a second instrument (DuckDB aggregates per id) agreed.
   Fix shape: dst sets `merged_rows=0` when no subject merged (orchestrate.py treats `merged_rows == 0` as
   "nothing merged, coherence met"). Until then, clear a dst row only after a full comparison: `python -m
   core.derive_csv --bucket econ-data --source dst --only all` compares every store file with R2 and each CSV before
   the upload, and leaves the proof file `logs/csv_complete_dst.json`. Then `tools/derive_csv_bulk.py --source dst
   --clear-owed-only`, which refuses without that file, or when the run began before the row was booked.
2. ~~JSON-stat's suppressed zeros are SERVED today~~ - WITHDRAWN 2026-10-19 (R1631): that item was WRONG. DST's
   API help page defines a combination BULK leaves out as the number 0 ("Hvis en kombination af vaerdier mangler,
   er observationen for denne kombination 0 (tallet nul)"), and tableinfo's `suppressedDataValue` as the value for
   missing-row observations in the streaming formats. JSON-stat and DST's CSV write those cells as that value, so the
   stored 0.0 rows are the publisher's value and nothing served needs to change for it. PR #173 had dropped the fill
   on the BULK path on the wrong premise; the follow-up PR restores it (the table's own suppressedDataValue, read at
   run time; a non-numeric value fills nothing and is counted), with a second BULK read in a different shape and a
   store-side overwrite bound against a body cut short. Do NOT remove stored or served zeros on this basis.
3. **Withdrawn cells keep their old value (SIU002).** DST now publishes 966 of SIU002's stored 2025-12-31 cells as
   ".." (missing / confidential / too uncertain); the store and the served CSV still hold them, 269 as 0.0 and 697 as
   non-zero values (measured 2026-10-19 against DST's live BULK and JSON-stat answers). A ".." gives no row and merge never deletes, so a value
   DST withdraws stays served for ever. Measured on ONE table: census all served tables first (current JSON-stat
   nulls against the store), then a removal keyed on (series_key, obs_date) through an explicit overwrite, archive
   first, read-back against R2's parquet, catalogue date drift listed (D1 is frozen). Removing served values is a
   deletion: Ahmed's decision, with the measured count.
4. **35 served tables are one all-zero series, from the MAX_CELLS collapse** (37 all-zero store tables, 35 of them
   catalogued; measured 2026-10-19 on a mirror of the R2 store). Over 50,000 cells `_query_selection` cuts every non-time variable to a
   "total" code, else the FIRST code; when DST stores no row for that combination the table becomes DST's 0 for
   every period (DNINTVAL, unit DKK bn, one key, 321 rows, all 0; DNBETAL; FERIEH2). DST's 0 is right for the
   combination chosen; the chosen combination is the defect. Fix shape: pick the collapse combination from cells
   DST stores (one BULK probe of the candidate codes). That changes the series_key inside a table-grain id, so it
   is a RE-GRAIN: clean re-pull per table (R22), not a merge.
   **WITHHELD, owner decision 2026-10-19 (PR #175).** The 35 are hidden from users through the withheld list
   (`_aqueduct/withheld.json`, `until: "operator"`; their 404 says the copy shows only zeros because it was
   downloaded at the wrong level of detail). Re-measured 2026-10-19 on a fresh R2 mirror: 35 of 35 catalogued, one
   series_key, every value 0 (1,967 rows), over MAX_CELLS in today's tableinfo, and the collapsed selection IS the
   stored key; the 35 served CSVs hold the same zero rows; DST at a finer grain has non-zero data (8 sampled).
   - ORDER: worker deploy with dst in the floor FIRST, then `tools/withheld_list.py withhold <35> --until operator`.
     A worker older than #175 rejects the WHOLE list on a dst id (the id has a second colon) and closes insee_melodi
     whole on a cold isolate. After T0 the same holds for the self-hosted origin's worker build; t0_ready's
     served-withheld check validates with the new Python rule and cannot see an old origin build.
   - RELEASE CONDITION, per table, operator only: the selection fix above, a clean re-pull of that table (R22), its
     served CSV read back with real (not all-zero) data, then `python tools/withheld_list.py release dst:DST:<T>
     --apply`, `python tools/gen_withheld_floor.py --from-store`, commit, and the dst page again
     (`tools/refresh_served_facts.py`, then `catalog/gen_site.py --only dst` + a page-only Pages deploy). No fetcher releases a dst id
     (`withheld_list.py` refuses `--until complete` for a source no fetcher un-hides).
   - NOT covered by the decision (the owner's call): 23 single-series store tables are at least half zeros but not
     all (22 catalogued; e.g. VAN8K 41 of 42 rows 0, DKSTAT 45/47, DNVPEJER 242/260, RAS301/302/308 16/17), and 698
     catalogued dst tables serve exactly one series (how many of those are collapses: not measured). DNRENTD
     (10,409 rows) and DNPRND (4,955) are all-zero and NOT catalogued: cataloguing the uncatalogued dst tables must
     not serve them (withhold them first, or leave them out).

Also seen, smaller: tables that store nothing (21 span_time tables plus 2 empty ones in run 39161839205) are due on
every pass, because `due` includes "subject file missing"; 25 due tables drained in 4.8 min that run.
VNASFK/VNKSFK have never been stored or catalogued: once a pass merges them they are uncatalogued store tables
until someone catalogues them.

### hagstofa - "partial forever": the updater has NEVER derived a hagstofa CSV (corrected 2026-10-24; reviews AR-352, AR-378)

THE EARLIER VERSION OF THIS ITEM WAS WRONG IN FOUR PLACES, and is replaced here (ledger R1668):
"since at least 2026-08-24" is really NEVER; the refused set is 15 tables across one rotation, not 7;
"re-key the 7 and it clears" is wrong (8 more stay refused); and the local `hagstofa_fix` mirror used
as a baseline in that investigation is NOT an R2 snapshot - nothing measured against it is a served or
store fact (so "at most 46 ids per pass" is not measured).

What is true, measured 2026-10-23 (served-vs-store over all 1,068 catalogued ids, two instruments that
agree to the row; state read from a CI copy):

- `finalize()` raises `DefinitiveError` on any refused (structural) table, and `orchestrate.py`'s
  `except DefinitiveError` branch records `partial` with NO Result: no CSV phase, no
  `put_series_cursors`. Every hagstofa run in the state lineage (27, from 2026-07-14) is `partial` or
  `transient_fail`; `last_success_utc` is NULL and `series_cursor` holds 0 hagstofa rows. So the
  updater has never derived a hagstofa CSV. All 1,068 served objects date from the 2026-09-01 manual
  derive; 228 of them differ from the R2 store (183 lack store rows, 174 end earlier, 134 carry revised
  values; none serves a row the store lacks).
- The refused set over one rotation is 15 tables: the 2026-10-16 pass refused MAN02007, MAN43006,
  VIN10001, VIN10040, SKO02108, VIN00002, VIN00003; the 2026-10-22 pass refused UMH51101, SJA05003,
  SJA04903, SJA04904, MAN02007, MAN43006 (RESTRUCTURED), SJA04901 (dropped from the English site) and
  FYR02103, FYR02104, FYR03002 (moved). Re-keying 7 leaves 8.
- The SCHEME HAZARD (R1153, R1668): 50 catalogued tables hold more than one key scheme in the R2 store
  (42 with two dimension-name schemes, 8 with a second value-code system under the same names). In 14
  of them the served copy still holds ONE scheme, so deriving them would publish a second id system:
  SJA04903, SJA04904, SJA04905, SKO02108, VIN00002, VIN00003 (names) and THJ05161, VIN00001, VIN00900,
  VIN00910, VIN00920, VIN00930, VIN01001, VIN01005 (value codes). The other 36 are served with both
  schemes already (since the 2026-09-01 derive or earlier).

FIX, branch fix/hagstofa-changed-set (Route B): the segment merge reports its merge-measured changed
keys, folded to the table prefix (the catalogue grain); when `finalize()` raises and something
changed, `update()` returns `partial` WITH that changed set, the series cursors and the raise's own
text, as `_giant.run_giant` does (nothing changed: re-raise). A SCHEME GUARD drops from the changed set
every table refused in the pass and every table whose stored rows (after the merge) hold more than one
key scheme, by rule (`_second_key_scheme`), and names each in the note. The status stays `partial`
and the refused tables stay named. In the orchestrator a merge-measured changed set no longer widens
to derive-all off r2 (`_map_changed`): one uncatalogued changed table would otherwise re-derive all
1,068 ids, held tables included (review AR-380). It covers passes that reach `finalize()`; a pass
killed at the 45-minute limit still returns no Result. Census of the rule on an R2 copy (md5 == ETag): exactly the 50
tables above, the 14 among them being exactly the flagged tables whose served copy is single-scheme.

STILL OPEN after that branch:

1. WHAT THE GUARD HOLDS BACK: the 36 already-mixed tables are never derived by the updater either,
   until each is re-keyed. 34 of them serve exactly what the store holds today; TEK01002 does not (its
   store holds newer periods and 432 more series) and stays at its 2026-09-01 copy; VIN10040 is refused
   anyway.
2. THE QUARANTINE (review AR-379, ledger R1673): the store also holds damage that is not a key scheme
   and that no fetch-time guard can see, because the fetcher compares a fetch with the STORE and never
   the store with the SERVED copy. 37 tables, measured store-vs-served (the re-derive planner's
   instrument 3, 2026-10-24), are held by an explicit list, `updater/strategies/fetchers/
   _hagstofa_quarantine.py` (full table ids and one evidence line each), until a review clears each
   entry. SKO02102 is the R1124 renumbering (1,143 of 1,143 revised cells equal the served value at
   school code -1); UMH31220 and UMH31230 are a x2 rescale at 2023-12-31.
3. THE BACKLOG IS 174 IDS, NOT 212: 228 differing - 54 excluded. A one-off re-derive (`core.derive_csv
   --only`) of the 174, after proving the derive reads a copy level with R2 by content (R383), then a
   read-back of every served CSV against R2's own parquet. The 54 EXCLUDED ids stay stale and need a
   re-key or a clean re-pull (R22), by reason class (several tables carry more than one):
   - SCHEME, names (8): SJA04903, SJA04904, SJA04905, SKO02108, VIN00002, VIN00003, TEK01002, VIN10040;
   - SCHEME, value codes (8): THJ05161, VIN00001, VIN00900, VIN00910, VIN00920, VIN00930, VIN01001,
     VIN01005;
   - OFFSET (1): SKO02102 (also SPLICE, JUMP);
   - RELABEL (1): UMH31107 (publisher gives 2.A = 0.94 for 2022, the store 1,871.92 - AR-381; also
     SPLICE, JUMP);
   - RESCALE (2): UMH31220 (also SPLICE), UMH31230 (also SPLICE, JUMP);
   - SPLICE + JUMP (6): THJ05511, UMH01111, UMH31108, UMH31109, UMH31118, UMH31119;
   - SPLICE (19): VIN02091, SJA01101, SJA01102, THJ05611, THJ05614, THJ05811, THJ05181, THJ05221,
     THJ05281, THJ10001, THJ10002, THJ03105, THJ03111, THJ06021, UTA06203, LAU04109, VIN01206, UMH31110,
     UMH31101 (a vintage splice: LULUCF_WETLAND CH4 2022 stored 37,746.48, publisher 667.09 - AR-381);
   - JUMP (8): THJ05532, THJ05151, THJ05171, THJ05251, THJ05267, THJ05271, UTA06003, UTA04010;
   - REFUSED (1): VIN10001 (VIN10040 is refused too, and listed under names).
   SPLICE and JUMP are the planner's thresholds: some of those tables are probably genuine volatility,
   and each needs a look before it is re-pulled or released from the quarantine.
4. SERVED == STORE DOES NOT MEAN PUBLISHER-CURRENT. A date-tail fetch re-pulls only the boundary period,
   so where the publisher revised its HISTORY the store mixes vintages (UMH31101's 56x break is one), and a
   re-derive faithfully serves that mix. Only a clean re-pull of the table repairs it.
5. OPEN, PRE-EXISTING: a NEW uniform rescale of the boundary period (the UMH31220/31230 shape) passes every
   current fetch guard and would merge and be derived. A new code offset is already refused by CODES
   SHIFTED (R1124, R1130). Not fixed by Route B.
6. RE-KEYS of the 15 refused tables and of the 50 mixed ones (clean re-pull at table grain, R22; the
   stray second-scheme rows go archive-first as part of each re-key - removing stored rows is the
   owner's decision). Until then hagstofa stays `partial` and `last_success_utc` stays NULL. A re-key is
   a catalogue change; re-keyed ids reach users through the workstation catalogue at T0.
