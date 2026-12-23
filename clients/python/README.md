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
| `econdl.search(query, limit=20)` | list of catalog rows (dicts) | FTS5 search over the series catalog |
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
wide = econdl.join_periods(df)                # one row per period, one column per series
```

- A period that is not known stays empty, and `time_reason` says why. It is never guessed.
- `time_basis` says where the answer comes from: `declared` (the source's loader has a known rule), `user`
  (you stated the rule) or `dates` (read from the dates of the series alone).
- Dates alone cannot show a school year or a moving average over several years. `join_periods` therefore
  refuses the basis `dates` unless you pass `basis=("declared", "user", "dates")`.
- State a rule when you know it from the publisher:

```python
from econdl import TimeRule
econdl.join_periods(df, rules={
    "un_wpp": TimeRule("annual", "within"),   # stored as 1 July: use the calendar year that contains it
    "rba": TimeRule("annual", "end"),         # stored as 30 June: the year that ends on that day
})
```

- For a CSV that you downloaded, pass the id you asked for: `time_standard(df, catalog_id="cbs_nl:37450")`. The
  rows of many tables carry only the key inside the table, so the client cannot see the table without it.
- A reason that starts with `no_valid_period` means that `obs_date` itself is not the time of the observation:
  the table is known to have wrong dates, or the key holds another year, or the key holds the month. No rule turns
  such a row into a period. Use the publisher's own table for these.
- `future` marks a projection (the period starts after today).
- The join refuses different frequencies, different calendars (a fiscal and a calendar year) and two values for
  one period. It fills and averages nothing.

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

The package itself holds no catalogue and no data. Without a local copy, use `bundle(series_ids=[...], api=...)`: it reads from the public API. `search()` and `fetch()` need a local catalogue.

Dependencies are `pandas` + `pyarrow` only.

## Configuration

The client reads the local registry and store by default; override with env vars:

- `ECONDL_CATALOG` — path to `catalog.db` (default: the repo's `data/catalog.db`)
- `ECONDL_DATA` — path to the at-rest store (default: the repo's `data/clean_full`)

## Note on coverage

The at-rest store is mid-migration (ARCHITECTURE.md §7): not every one of the ~299 sources has been normalised to a uniform physical layout yet, so the client resolves a growing subset (`econdl.supported_sources()`). Sources without a resolver raise a clear error at `bundle()` time — they are **never silently dropped**. Adding a source is a single declarative entry in `econdl/_resolve.py`; the public API does not change.

## Rows without a date

Some tables have no time axis. Such a row has an empty `obs_date` (`NaT` or `None`).

- The long frame keeps it.
- `fetch(..., wide=True)` leaves it out, because the index is the date. It warns with the number and the series ids, and lists them on `df.attrs["econdl_undated"]`.
- A request for a time window leaves it out: `econdl._http.HttpClient(api).fetch_series_csv(series_id, date_from=..., date_to=...)` is the one method that has a window. `bundle()`, `pull()` and `fetch()` have none.

## Changes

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
