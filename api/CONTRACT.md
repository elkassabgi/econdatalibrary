# Econ Data Library — Public API contract (`/v1`)

*One contract, three implementations: the Cloudflare **Worker** (prod, TS over R2+D1),
the local **dev shim** (`api/devserver.py`, Python over the on-disk store + SQLite —
testable today with no cloud creds), and the **`econdl`** client (a convenience over
these URLs). All three MUST agree byte-for-byte on response shape; the dev shim is the
executable reference while the giants/migration land.*

Design rules (from ARCHITECTURE §9 + STRATEGY honest-status):
- **Zero-install:** every series is a stable `.csv` + `.metadata.json` URL — curl / R /
  Stata / browser, no SDK (append `.csv?csvType=full` or `.metadata.json` to a series URL).
- **Honest, never silent:** a series whose source is not yet migrated returns **501 +
  a machine reason**, never an empty 200. A freshness probe that can't be determined
  says so. We never launder "unknown" into "fresh".
- **Reproducible by default:** bundle manifests pin `snapshot_date` + per-resource
  `sha256`; refreshing is an explicit opt-in (mirrors `econdl` lockfile semantics).
- **Within the platform's subrequest limit:** bundles are a **manifest the client fans out** (presigned/stable
  resource URLs), never a server-assembled zip — so a >50-object bundle never trips the
  Worker 50-subrequest cap ([w10]).

## Identity in URLs
The catalog id grammar is `provider:tail` with `:` separators and a **variable** number
of segments per source (`bls:CUUR0000SA0`, `worldbank_wdi:AG.CON.FERT.PT.ZS`,
`worldbank:NY.GDP.MKTP.CD:AFE`, `penn_world_table:rgdpe:USA`). Mapping `:`→`/` path
segments is therefore ambiguous, so the canonical retrieval URL is:

```
/v1/series/{series_id}.csv            # series_id is the EXACT catalog id, URL-encoded
/v1/series/{series_id}.metadata.json
```

The pretty `/v1/{PROVIDER}/{DATASET}/{SERIES}` form is reserved for after the Stage-1
global-id migration (gated on the bijectivity test [w13]); until then `/v1/series/{id}`
is the truthful surface because it is exactly what the catalog holds.

## Endpoints

### `GET /v1/series/{id}.csv`
Long CSV `series_id,obs_date,value` (header always present), sorted by `obs_date`.
Query params:
- `format=full|filtered` (default `full`).
- `from=YYYY-MM-DD`, `to=YYYY-MM-DD` — inclusive date window (server-side predicate). A row with no
  date (an empty `obs_date`: the publisher gives no single date for its period) is in no window: `from`
  or `to` alone leaves it out too, and only a request without a window returns it. A window without any
  row is **502** `resolver_empty`, also for a series in which no row has a date.
- `geo=`, `freq=`, `unit=` — dimension filters (no-ops until those become columns; a
  requested filter the store can't honor yet returns **400** with `unsupported_filter`,
  never a silently unfiltered 200).

Status contract: **200** with ≥1 row; **404** `{"error":"not_found",...}` if the id is not in the catalog;
**410** `{"error":"id_replaced","series_id":...,"detail":...,"new_ids":[...]}` on `.csv` and `metadata.json` for a retired id
of a source with a rule in `api/worker/src/replacedIds.ts` that is switched on, when the id is out of the catalog and its new
ids are in it. `new_ids` has all of them; `obs_date` is added when the old id was one date of the new series. There is no
redirect: the new series is not the same set of rows. A bundle that names the id lists it under `econdl:unresolved` with a
reason starting `id_replaced:`;
**404** `{"error":"no_published_values","series_id":...,"detail":...}` if the publisher shows no number for any
period of the series (`"BEA withholds all values of this series"` or `"BEA shows no number for this series"`; a
retry changes nothing; `metadata.json` still answers 200, with that sentence in `no_published_values` and `null` for
`start_date`, `end_date` and `csv_url`; a bundle that names the id lists it under `econdl:unresolved` with a reason
starting `no_published_values:`);
**501** `{"error":"not_migrated","source":"<src>","detail":...}` if the source has no
resolver yet (loud, actionable); **502** `{"error":"resolver_empty",...}` if the id
resolves to a file but zero rows (refuse to emit an empty series silently); **502**
`{"error":"data_unavailable",...}` if the stored object does not start with the contract
header (malformed at rest: refused, never served as data), or if the stored rows of the series cannot be served as they
are: a bls file without the column `period` (its annual averages cannot be told from its points), or two values of one
series on one date. The R2 ETag is attached only to
`?raw=1` downloads of the WHOLE object (no window, no projection).

**Wide sources (fhfa, census, wikidata, treasury).** These are stored with their OWN columns
(`econdl._resolve._NATIVE_ONLY`; a long projection of a relational table would misstate it), so
the header rule above does not apply to them, and the object is served WHOLE and byte-untouched.
`from`/`to`/`geo` are refused with **400** `unsupported_filter` before any object is read, because
the date column sits at a different position per source. A large wide object (≥ 256 KiB) goes out
through the passthrough whatever its storage encoding: a gzipped one exactly as below; a PLAIN one
with its exact `content-length` and `cache-control: no-transform`, so the length is its completeness
check. For LARGE wide objects only, the passthrough's primer also refuses with **502** an empty first
line and an encoding flag that disagrees with the bytes (gzip bytes flagged plain, or plain flagged
gzip). The small-object path does not make those two checks; measured 2026-09-23 over all 90,324
small wide objects, none has an empty first line and every flag matches its bytes.

Large objects (stored size ≥ 256 KiB — table-grain series can be hundreds of MB gzipped;
ledger R582): the body is never materialised in the worker.
- Unfiltered (no `from`/`to`/`geo`): the response is the **stored gzip bytes**
  (`content-encoding: gzip`, exact `content-length`, the R2 ETag on `?raw=1`). The edge
  negotiates the encoding with the client. The in-body citation header is **omitted** on
  this path and declared by `x-econdl-citation-omitted: large-object` plus
  `link: </v1/series/{id}.metadata.json>; rel="describedby"` (the citation lives there).
- Filtered: the object is inflated and filtered as a stream — chunked transfer, **no
  `content-length`** — and the same 200/502 rules apply. Above 1.5 GB decompressed the
  request is refused up front with **400** `unsupported_filter` (download `?raw=1` and
  filter locally); a malformed stored object is **502** `data_unavailable`.

**Date rule.** When the stored object names the version of the rule that made its dates (custom
metadata `date-rule`), every 200 CSV answer carries it as `x-econdl-date-rule: YYYY-MM-DD` plus an
optional small letter, for example `2026-12-23b`. No header means that the version is not known; it
does not mean that the dates are wrong. A value of another form is not sent. An error answer never
carries it.

**A table in one file for each year.** A table above 100 million rows is given in files by year (api/worker/src/yearFiles.ts).
Its id does not change; `metadata.json` has `csv_url: null`, `rows`, `files_note`, `files_version` and `files`: one entry for each file,
with `year` (`"none"` = rows without a date), `month` or `piece` when a year is in more than one file, `version`, `rows`, `bytes` (packed),
`sha256` (of the CSV text that `raw=1` gives), the first and last date, and `csv_url`. A search row has the mark in `data_mark`; a bundle lists
all files in `path` and says in `econdl:files_by_year` which are of one table.
- `year=2024` (with `month=03` or `piece=2` when the list says so) gives that file. `v=<version>` gives one version of it, so that the files of one
  list fit together during an update; **410** `file_replaced` when that version is gone. The cut of a `piece` can move from one version to the next.
- Without `year`: **400** `table_in_years` with the text and `years_url`. Never a part of the table, and never a list with status 200.
- `from`/`to`: answered when the dates are in one file; else **400** `table_in_years`. A year without rows: **404** `year_not_found`.
- Each file says that it is a part: the header `x-econdl-part`, and a file name with the year (`content-disposition`, for example
  `scb_HA_Big_1__2024.csv`). A small file has a line `Part:` in its head too. A file of 256 KiB (packed) or more goes out without a head,
  so there, and with `raw=1`, only the header and the file name say it.
- These refusals carry `cache-control: no-store`, because the form of a table can change.
- When the list can not be read, `metadata.json` answers **502** `data_unavailable` with its other fields. It is never a 200 without the files.
- For a table with one file `year=2024` is the same as `from=2024-01-01&to=2024-12-31`; `month`, `piece` and `v` are **400** there.

**Completeness line (mandatory since 2026-09-02).** A CSV response that carries NO
`content-length` (the server inflated a stored object at or above 256 KiB for a `from`/`to`/`geo`
filter, or a plain-stored large object) ends with one comment line:

    # econdl-complete rows=<N>

where N is the number of data rows delivered. Comment lines start with `#` and are skipped by
`pandas.read_csv(..., comment="#")` and R's `comment.char="#"`. A response that does not end with
this line was cut off: the edge delivers a server-side abort (a corrupt object detected
mid-stream, a stalled read) as an ordinary end of body, so the line is the only way a client can
tell a complete 200 from a truncated one. A response WITH `content-length` carries no marker and
needs none: that covers every object below 256 KiB (filtered or not - the string path, exact
UTF-8 length) and every unfiltered large gzip passthrough (`x-econdl-citation-omitted`); there
the declared length is the completeness check. Rule for clients: no `content-length` → require
the marker; `content-length` → compare the bytes received. A short read (fewer bytes than declared) is a truncated transfer. Responses on the string path (objects below 256 KiB) carry
`cache-control: no-transform` so an intermediary does not recode them and the declared length
survives to the client. The gzip passthrough stays edge-negotiated (see above): a client that
wants the stored bytes with their length sends `Accept-Encoding: gzip`; a passthrough that
arrives WITHOUT `content-length` (an intermediary inflated it) carries no completeness line and
is unverifiable - the Python and R clients refuse it, the MCP server shows it as not proved. What each client actually sends differs,
and callers should know which they are using: the Python client sets `Accept-Encoding: gzip`
itself and decodes the body; the R client sets nothing, because httr hands the request to
libcurl with `CURLOPT_ACCEPT_ENCODING` empty, which advertises every encoding that libcurl
build supports (gzip and deflate always, br and zstd on newer builds) and decodes the body
before R sees a byte - so an R caller can legitimately receive a re-coded passthrough, and the
refusal above is the check that catches it. The MCP server (since 1.2.0)
reads every body as a stream and holds only some first and last rows, at most 10,000 series ids and its
counters, up to 64 MB of text or 40 s per call; above that it answers with the first rows and says that
the read is incomplete. It is the one client that does not refuse a passthrough with no `content-length`:
it shows the rows as "NOT PROVED COMPLETE", leaves out a last line without a line end, and
judges only the rows received, because it cannot choose
how the edge codes the answer between two workers, and a refusal would then block every large series.

**Filter refusals (400 `unsupported_filter`).** Server-side filtering is refused up front for a
stored object above 114 MB (4 GiB / 37.5, the fleet's largest measured compression ratio: above
it the gzip ISIZE can have wrapped), for a declared decompressed size above 1.5 GB, and for a
declared size above 37.5x the stored size (the fleet's largest measured ratio; the message names
the ratio). All three are 400 `unsupported_filter`. The full object remains available at `?raw=1`.


### `GET /v1/series/{id}.metadata.json`
```jsonc
{
  "series_id": "bls:CUUR0000SA0",
  "source": "bls",
  "title": "...", "frequency": "M", "unit": "...", "geography": "US",
  "start_date": "1913-01-01", "end_date": "2026-05-01", "obs_count": 1357,
  "license": {"id":"...","name":"...","url":"...","reservable":true,
              "commercial_ok":true,"attribution_required":true,"no_modify":false},
  "attribution": "...", "homepage": "...", "terms_url": "...",
  "description_key": ["<caveats a researcher must know>"],
  "description_processing": "what we did to the raw source",
  "citation_short": "BLS (2026).",            // producer FIRST, library second
  "citation_long": "U.S. Bureau of Labor Statistics ... Compiled by Elkassabgi Data Library.",
  "last_updated": "2026-06-24T00:00:00Z",
  "csv_url": "/v1/series/bls%3ACUUR0000SA0.csv"
}
```

**`dates_note`** (since 2026-12-23): `metadata.json` and `/v1/catalog` (once for each answer, not for each row) say that
`start_date` and `end_date` come from the catalogue and that the data file can hold newer data. The self-hosted origin does
not send it: there each pass keeps the dates equal to the files (`api/worker/src/datesNote.ts`).

**The redistribution gate runs FIRST on this route (added 2026-09-17).** A gated series — a
denylisted source, or a series-level third-party carve-out — returns **451** with
`{"error":"not_redistributable","series_id":<the id requested>,"detail":...}`, exactly as `.csv` does
(`series_id` added 2026-09-17: it echoes the caller's own id, so a client refused on several ids can tell which
answer is which; additive, no field removed), and it returns it
*before* `?lang=` is validated and before the catalogue is consulted. So for a gated id the
documented "unsupported `?lang=` → 400" below does not apply, and neither does 404 for an
unknown id under a gated prefix; 451 wins.

**WITHHELD tables (added 2026-10-17, owner decision).** A series on the withheld list (`_aqueduct/withheld.json`,
api/worker/src/withheld.ts) - a table whose copy is incomplete and is being re-downloaded - answers **404** with
`{"error":"withheld","series_id":<the id requested>,"detail":"Temporarily withheld: our copy is incomplete and is
being re-downloaded from INSEE; it is listed again when the download is complete."}` on `.metadata.json` AND
`.csv`, before auth (after the 451 gate). The `detail` is per source: a `dst` table (added 2026-10-19, owner
decision: tables whose one stored series is all zeros because they were downloaded at a too coarse selection) says
`"Temporarily withheld: our copy of this table shows only zeros because it was downloaded at the wrong level of
detail; it is listed again when it is downloaded again correctly from Statistics Denmark."`; a series id may hold
more than one `:` (`dst:DST:DNINTVAL`). It is in no `/v1/catalog` browse, search or total, no `/v1/stats`
`catalog_entries`, and no `/v1/bundle` enumeration; a bundle that names it lists it under `econdl:unresolved`
with a reason starting `withheld:`. The error code is distinct from `not_found` (an unknown id) and from 451. It
is listed again, with no client change, when the table is complete. If the worker cannot read the list and holds
no good copy, it fails closed: every series of a source with withheld tables answers the same 404 `withheld`, and
for a series that is NOT itself on the list the `detail` says `"Temporarily unavailable: the withheld-tables list
could not be read; try again in a minute."` (a bundle of such a source answers 404 `withheld` with that detail).

Until that date this route had no gate at all: title, geography, dates, licence block and
citation were served unauthenticated for any row present in the catalogue, while every sibling
route — `/v1/sources`, `/v1/catalog?source=`, `.csv` — refused. The same sweep closed
`/v1/last-updates`, which listed gated sources with their cadence and freshness, and stopped
`/v1/bundle` enumerating series-level carve-outs into its manifest.
For `etr` the worker adds its edition note (`etrNote`, src/seriesHeader.ts) to `description_key`; the dev shim does not.
`description_key` / `description_processing` / `citation_*` come from the series-tier
metadata pass (Task #5); fields absent until populated are omitted, never faked. One exception since 2026-12-24:
when a row has no citation, `citation_short` and `citation_long` are the source's own texts in
`configs/series_metadata.yaml`, else they are made from the name and the homepage of the source, both as
`core/build_series_metadata.py` does it. The head of the CSV gives the same text in `Cite as`.

**`data_warning`** (since 2026-12-23): while the data of a source have a known fault, `metadata.json` and each
`/v1/catalog` row of that source carry this string, as do its entry in `/v1/sources` and its `econdl:provenance` in a bundle manifest
(both since 2026-12-24), and its `.csv` carries it in the comment header (`WARNING:`) and
in the response header `x-econdl-data-warning`. Absent for every other source (`api/worker/src/sourceNotices.ts`).
A warning can be for some series of a source only. Then only these series carry it, in `metadata.json`, the catalogue row and the
`.csv`, with `data_warning_scope: "series"` beside `data_warning` in the first two. A series with more than one warning has
them in one text, the one for the whole source first. Only the BEA series that hold numbers from more than one table or period
(`beaMixed.ts`) say first what is known about the series; a part of that text that begins with `Note:` tells how to read the series and is
no fault. `/v1/sources` does not count them. The entry in `/v1/sources` says it as `series_warnings: [{series, warning}]`
(`series` = how many), the `econdl:provenance` of a bundle as `series_warnings: [{series, warning, series_ids}]` (for the ids of this
bundle). A client that reads only `data_warning` of `/v1/sources` does not see a warning for a part of a source.

**`data_note`, `data_mark`**: some ids hold only a part of the publisher's table that the title describes. `metadata.json` then has `data_note`
(the full text) and `data_mark` (a short one, for example "Part of a table: men"); a `/v1/catalog` row has only `data_mark`. The `.csv` has the text
in the comment header (`Note:`) and in the response header `x-econdl-data-note`. `/v1/sources` says it as `series_notes: [{series, note}]`, the
`econdl:provenance` of a bundle as `series_notes: [{series_id, mark}]`. It is no fault of the data and never stands in `data_warning`.

### `GET /v1/catalog`  (search + browse)
Params: `q=` (FTS5 over title/geography), `source=`, `limit=` (default 50, max 500),
`offset=`. Returns `{total, limit, offset, results:[{series_id,source,title,frequency,
unit,geography,license_id,start_date,end_date}]}`. FTS5 first. With `source=`, a source of at most
10,000 catalogue rows is matched on its own rows: whole words first, then parts of words. A larger one is asked through
the full-text index; when the words are common in the whole catalogue its own rows are read (up to 50,000 rows; exact), or, for
a larger source, the part of the index where that source sits (total "at least"). When that finds nothing, a source of up to
400,000 rows is read for parts of words; in a larger one a `note` says that parts of words were not
looked for, and a total above zero is "at least". One search reads at most 500,000 catalogue rows, whatever its form
(`SEARCH_ROW_BUDGET`, api/worker/src/scopedSearch.ts).
A `q` of plain words: every word must be in the title or the geography, case and accents ignored. A country (42 are known, by name, adjective
or three-letter code) also matches its other names (words side by side) and, in the geography, its ISO codes, so `GDP Germany` finds a series
whose geography is `DEU`. These rows come on top: every row that holds the words as typed stays in the answer. The best match comes first: the usual series for a known question, then titles that say what was asked and little else, the named country
as the row's own geography, and current data. When `total_is_lower_bound` is set, the order is that of the rows that were read, not of all matches.
A `q` with FTS5 syntax (a quoted phrase, `*`, `AND` / `OR` / `NOT`, `NEAR(`, `title:`, `geography:`) keeps FTS5's meaning and the catalogue's order.
On the first page of a search without `source=`, `suggested` holds up to 5 usual series for a question the API knows (`nonfarm payrolls`); they
have the form of `results` and are not in `total`. The field is absent when there are none.
A search can be refused with a 400 that says why, never with an empty 200: `search_too_broad` (the words are too common
to be looked up completely, and nothing was found in the part that was read), `offset_too_deep` (past the matches
that one request reads), `prefix_too_short` (`ab*`; at least 3 characters) and `query_too_long` (32 words, 500 characters, 2 prefixes).
Without `source=` there is NO LIKE fallback (since 2026-11-09; it read the whole table on every
no-match query). Instead, in order: an id-shaped `q` (`<source>:<id prefix>`) is a primary-key
range lookup in that source; a malformed FTS expression is retried as plain quoted terms; a bare
native code (`CUUR0000SA0`) is matched as an exact id in every served source (as typed and
upper-cased); and a last word of 3+ characters is retried as an FTS prefix (`"emplo"*`), together with each word in singular and plural (`house prices`). A BLS series id that has no
row of its own (with or without `bls:`, with or without `source=bls`) returns the public table that would hold it, found by at
most 16 primary-key lookups; the body then adds `inside_table: {series_id, tables, detail}`. The rule names the table, it does
not prove that BLS publishes the id. The 404 of `/v1/series/{id}` carries the same field. A
global infix-only query therefore answers `total: 0`. Where a count is capped (10,000 per database
for a global search; the prefix retry, the id-prefix lookup, a large source) and the cap is reached, the body adds `"total_is_lower_bound": true` and
`total` means "at least"; the field is absent otherwise. When the catalogue database is busy the answer is
`503 {"error":"temporarily_busy"}` with `Retry-After: 10` - not a statement that nothing matches. **Catalogue grain is NOT uniform**, and the response says so:
`"catalog_coverage":"mixed grain: some sources are catalogued per series, others per table or
flow — absence from this catalogue does not mean a series is unavailable"`. Where a source is
catalogued per table or per flow, one catalogue row stands for a whole table and every series
in it lives inside that row's CSV. The flow- and table-grain sets are registered in
`clients/python/econdl/_resolve.py` — `_FLOW_GRAIN` (11 sources: `bfs, cso, dst, hagstofa, scb,
ssb, stat_estonia, stat_latvia, stat_slovenia, statfin, unsdg`) and `_DOT_TABLE_GRAIN` (13
`unctad_*` sources) — and several more are documented individually: `ons_uk` holds 42 catalogue
rows for 3,897,884 series, `istat` 14,267 flows for 43,564,079, `insee_melodi` 139 flows,
`usda` table grain. **Each source's generated page states its own grain**
(`catalog/site/istat.html`: "Served at FLOW grain"), and that page is the authority.

Do **not** infer grain from a source's catalogue row count in either direction — an earlier
version of this paragraph did, and was wrong. A small count often means a small hand-curated
*per-series* selection (`bls` 9 rows, `statcan` 20, `oecd` 28, `abs` 18 — `bls:CUUR0000SA0` is
one series), and a large count with sparse metadata is still per-series (`wid`, 2,465,197 rows,
each one series).

So a `/v1/catalog` search that returns nothing does **not** establish that a series is
unavailable — fetch it by id, or read the source's page. This line said "33 sources" until
2026-08-30 (true when written, rotted as the catalogue grew past 300); the first replacement
claimed series-level coverage for everything, which was false in the opposite direction and was
caught in review before it deployed. The current wording asserts no count and no uniform grain.

### Internationalization — `?lang=` (metadata.json + catalog)
Both `GET /v1/series/{id}.metadata.json` and `GET /v1/catalog` accept an optional
`lang=` selecting an OFFICIAL localized title. Supported: `en, ar, es, fr, ru, zh`
(the set actually loaded from producers' own multilingual APIs — World Bank
`/v2/<lang>/`, IMF/ILO SDMX `xml:lang`; NEVER machine-translated). Titles live at
`series.metadata.titles{<lang>}`. Rules:
- **absent or `lang=en`** → response is **byte-for-byte the pre-i18n shape** (no
  extra keys); this is why the v1.1 conformance pins still hold.
- **a supported lang** → `title` becomes the official localized label; metadata.json
  also adds `title_en` (only when a translation was actually applied) and echoes
  `"lang"`; catalog adds a top-level `"lang"`. Series lacking that language fall
  back to the English `title` (no `title_en`) — graceful, never fabricated.
- **an unsupported lang** → `400 {"error":"unsupported_language","parameter":"lang",
  "value":...,"supported":[...]}` — we never silently return English for a language
  we don't actually have.
The catalog selects `metadata` internally to localize but NEVER emits it in a result
row. Search (FTS) is English-indexed; `?lang=` localizes the *display* title only.
The dev shim (`_LANGS`) and Worker (`SUPPORTED_LANGS`) keep this set in sync.

### `GET /v1/sources`
Every registered source with license/attribution + a freshness summary
(`status`, `last_updated`, `cadence`) joined from `source_state`. The row count is
deliberately NOT pinned here — it changes whenever a source is added, or removed because
we cannot host it (as in the removals of 2026-07-22/23). Read it from the endpoint.

> **`status: "late" | "paused" | "retired"` (since 2026-10-20).** `freshness.status` is the status of the
> last SUCCESSFUL run, not of the last run, so a source that kept running and ended `partial` kept reading
> `"ok"` (istat did, 98 days after its last success). The worker now labels it — see "Freshness vocabulary"
> under Canonical response shapes for the exact rule.

> **`status: "discontinued"` (since the freshness sync that follows 2026-10-20).** A source listed in
> `updater/discontinued.yaml` — an archival copy we keep serving and no longer update — reads
> `freshness.status = "discontinued"` and `freshness.cadence = null`. `last_updated` is the last
> successful refresh if the updater ever recorded one (e.g. `unctad_trademerchgr`, 2026-10-01), else null;
> `data_through` is unchanged. Before this, the relay-era archival sources read status and cadence null with
> no label, and `unctad_trademerchgr` kept reading `"ok"` / `"weekly"` from its last run. The value comes from
> `core/sync_state_d1.py` (`_project`), which writes the D1 projection and the self-hosted origin's copy; no
> worker change. A `unit_state` row the updater recorded for such a source (today only `unctad_trademerchgr/_all`)
> is published with `status: "discontinued"` and its other columns kept, so `/v1/last-updates` shows it as
> discontinued with `next_update_expected: null`, and `metadata.json`'s `last_updated` (which falls back to the
> `_all` unit row) keeps its date. No unit row is made for a source the updater never ran.

### `GET /v1/last-updates`   ([w8], copy the relay aggregator `/last-updates`)
Per dataset, projected from `unit_state` + `source_state` + registry cadence:
```jsonc
{ "generated": "2026-06-25T...Z",
  "datasets": [{
    "source": "bcb", "unit": "_all",
    "status": "ok",                       // ok | no_change | partial | transient_fail | discontinued
                                          //   | late | paused | retired  (vocabulary, see Canonical shapes)
    "last_updated": "2026-06-24T00:10:55Z",   // unit_state.last_success_utc
    "source_date_accessed": "2026-06-24T00:10:55Z",   // when we last looked at the publisher: the last attempt
                                          //   of an ok / no_change unit (an annual unit is looked at about once a
                                          //   week), else the last success. It can be later than last_updated
    "source_version": "<upstream_vintage>",   // unit_state.upstream_vintage (may be null)
    "last_obs_date": "2026-06-23",
    "next_update_expected": "2026-06-25",     // last_success + cadence interval
    "obs_count": 12345 }] }
```

> **Gated sources are omitted from `datasets` (since 2026-09-17).** The same denylist that hides
> them from `/v1/sources` now filters this route. Until that date it ran the canonical SQL
> unfiltered and published every `unit_state` row, so a source that was hidden two routes away
> was listed here with its cadence, status and freshness. Note the rows themselves persist in D1
> and are refreshed daily — the catalogue sync is frozen but the state sync is not — so the
> filter is applied at the READ, and cleaning the table would not have been enough.

> **`obs_count` here is not a count of observations added by that run, and is not comparable
> across runs.** It is whatever the fetcher reported to `finalize()` as `total_rows`: measured
> 2026-09-03, about 120 of ~123 call sites pass the STORE'S TOTAL row count and only three pass
> a genuine added count. Some fetchers additionally substitute the whole-store total when a run
> merged nothing, so the same number can repeat unchanged across runs that did different
> amounts of work. Use it as an order-of-magnitude size for the unit, never as a delta. (This
> is distinct from the per-series `obs_count` documented above, which is a real count of
> observations in that series.)
Canonical SQL (runs verbatim on D1 — D1 *is* SQLite):
```sql
SELECT u.source_id, u.unit_id, u.status, u.last_success_utc, u.upstream_vintage,
       u.last_obs_date, u.obs_count, s.cadence,
       s.status AS source_status, s.last_success_utc AS source_last_success,
       u.last_error, u.last_attempt_utc
FROM unit_state u LEFT JOIN source_state s ON s.source_id = u.source_id
ORDER BY u.source_id, u.unit_id;
```
The last four columns (2026-10-20) feed the freshness vocabulary and are never printed: same rows, same join.
`next_update_expected` = `last_success_utc` + {daily:1d, weekly:7d, monthly:30d,
quarterly:91d}. A unit with no `last_success_utc` reports `last_updated:null,
status:"<current>"` — never a fabricated date.

### `GET /v1/bundle`  →  bundle MANIFEST (client-side fan-out, [w10])
Params: `ids=` (repeatable/comma) **or** `source=`; `snapshot=YYYY-MM-DD` (default today).
Returns a Frictionless-shaped `datapackage.json` skeleton: one resource per source with
`path` = the resource's stable URL, `econdl:series_ids`, `econdl:provenance`
(license/attribution/citation from the registry), and — when known — `bytes`+`hash`.
The client fetches each resource URL and assembles the zip locally. **The Worker never
streams the zip** (subrequest/memory limits). Unresolvable ids are returned under
`"econdl:unresolved":[{id,reason}]` — loud, never dropped.

**`source=` lists a source of up to 10,000 series.** A larger one is refused with
`400 {"error":"source_too_large"}`: find the series with `/v1/catalog` and name them with `ids=`.

**`source=` does not enumerate gated series (since 2026-09-17).** A denylisted source is refused
outright, and a source's series-level carve-outs are excluded IN THE SQL, so they never reach
`econdl:series_requested` or `econdl:unresolved`. Before that they did: the per-id loop refused
them a `path`, but the ids had already been read out of the enumeration, so the manifest named
exactly the series the rest of the API withholds — and this route has no auth. Asking for a
carved id BY NAME still returns it under `econdl:unresolved` with its reason, which matches the
451 the direct route gives and tells the caller nothing they did not already hold.

## Backend binding (one code path, two backends)
| concern | dev shim (now) | Worker (prod) |
|---|---|---|
| catalog/license/series | `data/catalog.db` (SQLite, ro) | D1 (same SQL) |
| freshness | `data/_aqueduct/state.db` | D1 (`unit_state`/`source_state`) |
| series rows | `econdl._resolve` over `data/clean_full` | R2 GET native parquet + range/predicate |
| identity | URL-decode `{id}` → resolver | same |

The dev shim imports `econdl._resolve` directly, so **the API and the client resolve a
series through the exact same code** — they cannot disagree.

## Canonical response shapes (v1.1 — reconciled 2026-06-26)
The dev shim and the Worker MUST be byte-for-byte identical. Where the first build
diverged, these are the pinned canonical shapes (the verify pass enforces them):

- **`/v1/series/{id}.csv` identity column** — the `series_id` column is exactly what
  `econdl._resolve.native_to_tidy` emits: the **native key** (or, for filename-identity
  sources, the stamped catalog id). NOT the requested catalog id for 1:1 series. This is
  what makes a LOCAL bundle and an HTTP bundle of the same ids row-for-row identical,
  key column included.

- **`/v1/series/{id}.metadata.json`** — include `category`. For human context, emit
  `description_key`/`description_processing`/`citation_short`/`citation_long` when the
  series metadata carries them (Task #5), ELSE fall back to the catalog `description`/
  `citation` keys. `last_updated` falls back to the source's `unit_state` (`_all`)
  `last_success_utc` when the series row's own `last_updated` is null — never fabricated.

- **`/v1/sources`** — NESTED per source:
  `{ "source": <id>, "name", "homepage", "license": {id,name,url,reservable,commercial_ok,attribution_required,no_modify}|null, "freshness": {status,last_updated,cadence}|null }`.
  `freshness.status` is the status of the source's LAST SUCCESSFUL run (`ok` or `no_change`: the updater
  writes `source_state` only on a success, so a later `partial` run never changes it), or null when it has
  never succeeded; or one of the labels below. It is NOT the last run's status - that is on
  `/v1/last-updates`. Labels: `"discontinued"` (cadence null) for a source in `updater/discontinued.yaml`;
  `"late"`, `"paused"`, `"retired"` from the freshness vocabulary (next section).

- **Freshness vocabulary (since 2026-10-20; new values of the existing `status` strings, no shape change)**
  — `/v1/sources` `freshness.status` and `/v1/last-updates` `status`. Computed by the worker
  (`api/worker/src/freshness.ts`; the same rule in Python, `core/freshness_vocab.py`, runs the dev shim), once
  per SOURCE, from its `source_state` row, its `unit_state` rows and classes generated from the registry
  (`api/worker/src/freshnessClasses.ts`, `tools/gen_freshness_classes.py`). Precedence: `discontinued` >
  `paused` > `retired` > `late` > the stored value.
  - `"late"` — the source is still run, but its last success is older than 2 x its cadence (the health
    gate's clock: daily 1, weekly 7, monthly 28, quarterly 90, annual 365, irregular 7 days, times 2.0). On
    `/v1/sources` it replaces `ok`/`no_change`; on `/v1/last-updates` it replaces `ok`, `no_change`,
    `partial` and `transient_fail` on every unit row of that source. `last_updated` and
    `next_update_expected` (already past) are unchanged. A source that has NEVER succeeded is not labelled
    late: there is no success to date (its status stays null, or the unit's own status). Not late, because
    their currency is judged on their LATEST pass, which must have run within the same window: a registry
    `rotating: true` source whose latest pass refreshed it - a budget deferral that failed nothing, a pass
    in which fewer than half of the attempted sub-units failed, or a completed fetch (today `ecb`) - and a `served_by: lane` source whose reporter's latest verdict says the lane is current (today
    `statcan`).
  - `"paused"` — the registry marks the source `paused:` (updates on hold by decision; the source's page
    gives the reason). From the registry, never from a state row. `next_update_expected: null`. A paused
    source with no state row at all still gets a `freshness` object on `/v1/sources` (other fields null).
  - `"retired"` — no run mechanism refreshes the source any more and it is not a discontinued archival
    source: not registry `live: true`, not in the updater-heavy matrix, not run by sec-edgar-daily, not
    `run_location: local`, not `served_by: lane`, not a D1-only writer, not paused. Its data stays where it
    is; `next_update_expected: null` (no update is promised). On 2026-10-20 the rule selects `ksh`,
    `imf_hpdd` and `imf_fiscaldecentralization` among the ids the API carries; none of them is listed on
    `/v1/sources`.

- **`/v1/last-updates` cadence** — `next_update_expected` = `last_success_utc` +
  {daily:1, weekly:7, monthly:30, quarterly:91, **annual:365**} days. Any other cadence
  (`irregular`, `static`, unknown, or no `last_success_utc`) → `next_update_expected: null`.

- **`/v1/bundle` manifest** — Frictionless-shaped: top-level `name`, `profile`,
  `econdl:schema_version`, `econdl:client`, `econdl:snapshot_date`,
  `econdl:series_requested`, `econdl:resource_url_count`, `econdl:fanout_note`,
  `licenses[]`, `resources[]`, and `econdl:unresolved[]` (loud, never dropped). Each
  resource: `{name, profile, format, mediatype, path: [<stable URLs>],
  econdl:series_ids, econdl:provenance (incl. citation)}`. The client fans out over
  `path`; the server never streams a zip.

- **Status codes (reconciled).** `501 not_migrated` ONLY when the source has no resolver.
  A supported source whose at-rest object/file is **absent** → `502 {"error":"data_unavailable"}`
  (the source is migrated; the object just isn't published yet). The same code answers for a file that is present but
  **malformed**: its rows of the series cannot be served as they are. A present file/window
  that yields **zero rows** → `502 {"error":"resolver_empty"}`. `404` only when the id is
  not in the catalog, or when the publisher shows no number for it (`no_published_values`). Both implementations return the SAME code for the same condition.

A pytest conformance test (`api/test_conformance.py`) asserts the shim's response shapes
against these pins so the byte-for-byte agreement is enforced, not just asserted.

## Consumers of this contract

A change to a served byte shape is tested against EVERY reader below before it ships (R601:
the citation header of 2026-07-09 broke the Python client for 55 days because nobody ran it).

| consumer | where | what pins it |
|---|---|---|
| Python client `econdl` (0.1.1) | `clients/python/econdl/_http.py` (`parse_series_csv`, `_decode_body`, `_read_body`) | `tests/test_python_client_csv_parse.py` (citation form, bare form, gzip passthrough, marker rule, mid-id `#`, empty body, short read / cut gzip) |
| R client `econdatalibrary` | `clients/r/econdatalibrary/R/client.R` (`edl_series`) | read-only review (no R runtime on the build box) - strips `#`-leading lines, marker rule keyed on content-length / `x-econdl-citation-omitted` |
| MCP server | `mcp/src/tools.ts` (`readSeries`: `get_econ_series` and `check_econ_series_values`, request `raw=1`) and `mcp/src/csvscan.ts` | `npm test --prefix mcp`, `npm run typecheck --prefix mcp`; strips `#`-leading lines, marker rule |
| Worker itself | `api/worker/src/series.ts`, `csvStream.ts` | `node --test api/worker/test/csvStream.test.ts`; local e2e against `wrangler dev --local` (launch config `econ-api-local-test`) |
| Pipelines quoting the header text | the citation header says `pandas pd.read_csv(url, comment="#")` | keep that sentence true whenever the header or the completeness line changes |
