# When a source is removed

`python tools/retire_source.py <source>` is a dry run. It prints the count for each place:

- the series CSVs, `series/<source>%3A*`;
- `clean_full/<source>/` and `clean_grouped/<source>/`;
- `_superseded/<source>/`, the numbers that a publisher took back, with their `.json` lists;
- the notes of dead passes, `_aqueduct/unrecorded/<source>__*`.

`--apply` deletes exactly that list. Each run with `--apply` is the owner's decision.

## What the tool does before the first delete

- It refuses a name that is not the id of a known source.
- It copies every store file to `archive/retired/<source>/` and reads each copy back (size and sha256). One bad copy stops the run.
- It stops when that folder already holds an older copy with other content. That copy can be the only one of its rows: move it to
  another folder by hand, then start again.
- The series CSVs are deleted WITHOUT an archive copy, because they can be made again from the archived parquet files. A source
  with CSVs and no parquet file is refused.

If such a source must go because of its licence, its CSVs are the only copy, and the owner must say yes to their loss first. Then:
`python tools/delist_source_rows.py <source> --purge-csv-prefix ""` (dry run, then `--apply`) deletes the CSVs, and after that
`retire_source.py` is no longer refused and takes the rest.

## The rows are not gone after it

After a removal for a licence, the publisher's rows still lie in these places. The tool does not clean them:

- `archive/retired/<source>/`: on R2 before T0, in the data folder of the workstation after it;
- the copies on the workstation, when the removal was made before T0 (the dry run counts them);
- backup copies under `_backup/`, and the nightly backups.

If the licence does not permit a private copy, ask the owner about each of them.
