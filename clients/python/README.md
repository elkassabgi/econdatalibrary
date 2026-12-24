# econdl — the Econ Data Library Python client

`econdl` does the one thing single-provider catalogs (World Bank, OECD) structurally **cannot**: it assembles a **multi-source** dataset into a single versioned, citable, **one-command-updatable** artifact.

```python
import econdl

# 1. find series
econdl.search("unemployment rate")

# 2. bundle across sources -> tidy DataFrame + a pinned lockfile + a zip
df = econdl.bundle(
    ["bls:LNS14000000",
     "worldbank_wdi:NY.GDP.MKTP.KD.ZG",
     "penn_world_table:rgdpe:USA"],
    out="mystudy.zip",
)

# 3. rebuild the EXACT numbers in your paper, any time, from the lockfile
df = econdl.pull("mystudy/datapackage.json")

# 3b. or opt in to refreshed data
df = econdl.pull("mystudy/datapackage.json", latest=True)
```

## Why this matters

The bundle's `datapackage.json` is a [Frictionless](https://frictionlessdata.io/) data package that doubles as a **re-runnable lockfile**. It pins:

- `econdl:snapshot_date` — the version you cite,
- a per-resource **`sha256`** — so reproduction is verifiable, not hopeful,
- **license / attribution / citation** for every source, pulled straight from the central registry.

`pull()` reproduces the pinned snapshot **by default** and **verifies every hash** (a corrupted or altered resource raises, it is never returned). `pull(..., latest=True)` is an explicit opt-in to refreshed data, and it **loudly warns — never silently skips** — any pinned series it cannot satisfy.

## API

| call | returns | does |
|---|---|---|
| `econdl.search(query, limit=20, source=None)` | list of catalog rows (dicts) | finds series. Without a local catalogue the public API answers; no key is needed |
| `econdl.fetch("worldbank", "NY.GDP.MKTP.CD", geo=["DEU", "FRA"])` | tidy `DataFrame` | the series of one source that match. Without a local catalogue they come from the public API, with your own key |
| `econdl.bundle(series_ids=[...], out=...)` | tidy `DataFrame` `[series_id, source, obs_date, value]` | writes `datapackage.json` lockfile + one native-parquet resource per source + a `.zip` |
| `econdl.bundle(source="bls", out=...)` | tidy `DataFrame` | bundles every catalog series of one source the client can resolve. With `api=`, only a source of up to 10,000 series: for a larger one the API refuses, so pass the ids you need as `series_ids=[...]` |
| `econdl.pull(datapackage)` | tidy `DataFrame` | reproduces the pinned snapshot, verifying `sha256` |
| `econdl.pull(datapackage, latest=True)` | tidy `DataFrame` | re-projects fresh data; warns on anything it can't satisfy |
| `econdl.supported_sources()` | list of source ids | sources with an at-rest resolver today |

`datapackage` may be a path to `datapackage.json`, a bundle directory, or the `.zip`.

## Match data from different sources by period

`obs_date` is one date for each observation. For the year 2020 some sources give `2020-01-01` and some
`2020-12-31`, so a join on `obs_date` can find no common row. Two functions use the period instead. They are
opt-in: no other call changes, and `obs_date` and `value` stay as they are.

```python
t = econdl.time_standard(df)                  # adds period_start, period_end, frequency and the reason columns
wide = econdl.join_periods(df)                # one row per period, one column per series (source:series_id)
```

- `period_start` and `period_end` are the first and the last day of the period, both inside it.
- A period that is not known stays empty, and `time_reason` says why. It is never guessed.
- `time_basis` says where the answer comes from:
  - `declared`: the publisher states the frequency of this series, and the client has a reviewed rule for the place
    of the date in the period;
  - `user`: you stated the rule or the frequency;
  - `inferred`: the frequency was read from the gaps between the dates. It can be wrong. For example, a quarterly
    series with first quarters only looks annual. The client warns, and `join_periods` refuses these periods unless
    you pass `basis=("declared", "user", "inferred")`.
- `declared` is about the frequency and about the place of the date. It does not prove that the publisher's year runs from
  January to December. Where the client knows that some series of a source have a financial, a school or a farm year, a
  yearly row gets no period and the reason `year_can_be_a_financial_year`, `..._school_year` or `..._farm_year`. These are:
  Australia (`abs`), the yearly rows of the direct IMF sources, GDP and GNI of UNCTAD,
  UNESCO, `istat`, the education and crop tables of `eurostat`, and the livestock tables of FAO. When you know that the
  year is a calendar year, say it. One rule for a whole source: `rules={"imf_er_direct": TimeRule("annual", "end")}`. It is
  your statement about all its series, and a quarterly or monthly series of that source in the same frame is then refused.
  One rule for one series: `rules={"imf_fm_direct:FM:DEU.A.X": TimeRule("annual", "end")}`. When `join_periods` stops for
  such a series, its error text shows the rule to copy. The client cannot know every special year, so read the
  publisher's notes.
- State what you know from the publisher:

```python
from econdl import TimeRule
econdl.join_periods(df,
    frequencies={"CUUR0000SA0": "M"},                         # this series is monthly
    rules={"un_wpp": TimeRule("annual", "within"),            # stored as 1 July: the calendar year that contains it
           "rba:FISCAL_SERIES": TimeRule("annual", "end")})   # stored as 30 June: the year that ends on that day
```

- A rule for a source is used only for the series whose dates fit it. A rule for one series is stronger.
- A frame from `bundle()`, `pull()` or `fetch()` knows the id you asked for. For a CSV that you read yourself, or
  after your own `concat`, pass it: `time_standard(df, catalog_id="eurostat:nama_10_gdp")`. The rows of many tables carry
  only the key inside the table, so the table cannot be seen without it.
- A reason that starts with `no_valid_period` means that `obs_date` itself is not the time of the observation, or that
  the row does not say what its time is: the table is known to have wrong dates (the reason shows the version of that
  list), or the key holds another year, a span of years, a part of a year, or the month, or the table holds averages
  over twelve months or over several years. No rule turns such a row into a
  period. Use the publisher's own table for these. A repaired table is accepted when its download says that it was
  repaired; you need no new client for that. A file or a bundle that you downloaded before the repair stays refused.
- `future` marks a projection (the period starts after today), and `not_ended` a period that is not complete yet.
- The join refuses different frequencies, different calendars (a fiscal and a calendar year) and two values for
  one period. It fills and averages nothing. It names every series that it leaves out, in a warning and in
  `.attrs["econdl_time_dropped"]`.
- A row holds the values of a period, not the values that were known in it. Publishers release later and revise, so
  a test of a trading or forecasting rule on this frame looks ahead.

The R client has the same functions: `edl_time_standard()` and `edl_join_periods()`.

## Bundle layout (ARCHITECTURE.md §6)

```
mystudy/
  datapackage.json        # Frictionless package == the lockfile (pins snapshot + sha256 + license)
  README.md               # human-readable sources, licenses, citations
  data/
    bls.parquet           # one resource per source, native long parquet
    worldbank_wdi.parquet
    penn_world_table.parquet
```

The same tree is also emitted as `mystudy.zip`.

## Install

```bash
pip install -e clients/python        # editable, from this repo
```

The package itself holds no catalogue and no data. Without a local copy, `search()` and `fetch()` use the public API by themselves, and `bundle(series_ids=[...], api=...)` when you name it.

Searching needs no key. Downloads need your own free key from https://econdatalibrary.com: set `ECONDL_API_KEY`, or pass `api_key=` to `fetch()`.
One `fetch()` downloads at most 200 series; `max_series=` allows more. When the service is busy or you ask too often, the client waits as long as the
service says (at most a minute), tries once more, and then tells you when to ask again.

Dependencies are `pandas` + `pyarrow` only.

## Configuration

The client reads the local registry and store by default; override with env vars:

- `ECONDL_CATALOG` — path to `catalog.db` (default: the repo's `data/catalog.db`)
- `ECONDL_API` — address of the API for `search()` and `fetch()` when there is no local catalogue (default: the public API); `api=` always wins
- `ECONDL_API_KEY` — your key for downloads
- `ECONDL_DATA` — path to the at-rest store (default: the repo's `data/clean_full`)

## Note on coverage

The at-rest store is mid-migration (ARCHITECTURE.md §7): not every one of the ~299 sources has been normalised to a uniform physical layout yet, so the client resolves a growing subset (`econdl.supported_sources()`). Sources without a resolver raise a clear error at `bundle()` time — they are **never silently dropped**. Adding a source is a single declarative entry in `econdl/_resolve.py`; the public API does not change.

## Rows without a date

Some tables have no time axis. Such a row has an empty `obs_date` (`NaT` or `None`).

- The long frame keeps it.
- `fetch(..., wide=True)` leaves it out, because the index is the date. It warns with the number and the series ids, and lists them on `df.attrs["econdl_undated"]`.
- A request for a time window leaves it out: `econdl._http.HttpClient(api).fetch_series_csv(series_id, date_from=..., date_to=...)` is the one method that has a window. `bundle()`, `pull()` and `fetch()` have none.

## Changes

**Next version**

- `search()` and `fetch()` work after a plain install: without a local catalogue they use the public API.
- `search(source=...)` limits a search to one source.
- An answer 429 or 503 is tried once more after the time that the service names, and is then a plain sentence.

**0.2.0**

- New, opt-in: `time_standard()` adds the first and last day of the period and the frequency, and `join_periods()`
  joins series by period. See "Match data from different sources by period". `obs_date`, `value` and the results of
  all other functions stay as they are.

**0.1.2**

- Rows without a date: `wide=True` now warns when it leaves them out, and `HttpClient.fetch_series_csv` treats them the same way for `date_from` and for `date_to`.
- The package holds no path of the library's own machine.
- `bundle(source=..., api=...)`: the API lists a source of up to 10,000 series. For a larger one the error now says what to
  do: choose the series you need and pass `series_ids=[...]`. Without `api=` nothing changes.
- The documentation of `search()` says where the local search and the API's search can differ.
- The list of sources that the client reads from a local store is brought up to date with the library.

## End-to-end demo

```bash
python clients/python/examples/quickstart.py
```

bundles 5 real series across 3 sources, pulls the lockfile back, and asserts the data reproduces row-for-row; then demonstrates tamper detection and the loud-warning path.
