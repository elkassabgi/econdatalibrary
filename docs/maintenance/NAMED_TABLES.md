# A table stands by name in the daily mail: who looks, and what then

The note of a source can say `<name>: <answer>, stored rows kept`. The name is a table, a series, a country or a file of
which we hold rows, and the publisher gave no row for it. The pass is `partial`.

## What the server does without a person

- The other tables of the source go on. The stored rows and the public files of the named one stay as they are.
- It keeps no stamp for the empty answer, so it asks again in each later pass of the source. When the rows come back, the
  name goes away by itself.
- When the same name stays, `updater/health.py` raises the alarm for a stuck sub-unit (5 passes over 7 days or more).

So nobody has to act on the first day. Nothing is lost while nobody looks, but the named table does not get new values.

## Who looks

The daily maintenance session reads the mail and looks at each name that stands there for the third pass or longer. It
does not ask the owner. The owner is asked only when a table must be removed.

1. Open the publisher's page or list for that one name. One or two requests, no loop.
2. The table has a new address or a new id: repair the loader, in a reviewed change.
3. The publisher ended the table: write it in `updater/strategies/fetchers/_ended_tables.py` with the date, what was seen, and
   a date to look again (at most 400 days later). The stored rows stay public.
4. The publisher's file is broken: wait. Write the date in the maintenance report. After 30 days write to the publisher, if
   the owner agrees with the letter.
5. The publisher has rows and we get none: the fault is in our loader. That is a repair of the same day.

## Two other texts

- `ANSWER REFUSED: <file>: the publisher's whole file has N rows, we hold M`: the loader asks for a whole file, and less than
  1 % came. Nothing was written. Steps 1 to 5 hold. When the publisher really made the file so small, a person decides what
  happens with the old rows.
- `NAME REFUSED: <a> and the stored <b> differ only in capital letters`: a Windows disk has one file for both names. Nothing was
  written. The loader needs another file name for the second one, in a reviewed change.

## Which loaders name what (2026-12-24)

| Rule | Loaders |
|---|---|
| A held table without a row is named, no stamp | bls, boc, idb, ipea, ksh_stadat, oecd, eurostat, wid |
| A held series without a value is named (these loaders keep no stamp) | bcrp, cnb (a year), imf_weo, nasa_giss (a file), nyfed |
| A whole file under 1 % of the stored rows is refused (`whole=True`) | barro_lee, edgar_jrc, ei_statreview, fao_* (19), gcb, ggdc, gpi, gppd, harvard_atlas, imf_commodity, imf_*_direct (47), gti, ppi, etr, maddison, nasa_giss, oxcgrt, pwt, swiid, transparency_ti, ucdp, un_wpp, wgi, whr, yale_epi, and the unctad sources that are not read in windows |
| Own rule for a file that is too small or too old | fsi_fundforpeace, kof_globalization, undp_hdr, ilostat |

Not under the 1 % rule, because they ask for many small parts, for the changed files only, or for the newest days: all other
loaders. For them two older rules hold. `updater/merge_guard.py` refuses a write that takes stored values away, and `finalize`
raises an error when more than ten parts were asked and none gave a new row or a known quiet answer.
