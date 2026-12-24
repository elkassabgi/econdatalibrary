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

If such a source must go because of its licence, its CSVs are the only copy, and the owner must say yes to their loss first:

1. `python tools/delist_source_rows.py <source> --purge-csv-prefix=` is a dry run. It prints how many CSVs have no other copy.
   Nothing stands after the `=`: that means every CSV of the source. (PowerShell 5.1 drops a separate `""`.)
2. The owner says yes to the loss of that number of CSVs.
3. The same command with `--only-copy-agreed "<who agreed, and when>" --apply` deletes them. Without that text `--apply` is refused.
   The text goes into the removal log (`agreed`). Before T0 there is no such log: keep the text with the record of the removal.
4. After that `retire_source.py` is no longer refused and takes the rest.

For a source that has parquet files, `--purge-csv-prefix` does not check that each CSV is in them.

## The nightly backup

The backup holds some single files of the store by name (`STORE_FILES` in `tools/selfhost/backup_restore.py`: table lists, split
maps, the shard parents). After T0 there is nothing to do: the removal log names the source and its folder is gone, so the next
set does not ask for its files. A removal before T0 writes no log: take the lines of the source out of `STORE_FILES`, or each
set after T0 has the alarm `files_left_out`.

## The rows are not gone after it

After a removal for a licence, the publisher's rows still lie in these places. The tool does not clean them:

- `archive/retired/<source>/`: on R2 before T0, in the data folder of the workstation after it;
- the copies on the workstation, when the removal was made before T0 (the dry run counts them);
- backup copies under `_backup/`, and the nightly backups.

If the licence does not permit a private copy, ask the owner about each of them.
