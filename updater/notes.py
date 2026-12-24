"""Note markers shared by the updater and the daily digest. STDLIB ONLY - import nothing here.

send_digest runs as an `if: always()` step, also on a morning when the dependency install failed. It must be
able to read these markers without importing updater.orchestrate, which pulls pyarrow (review AR-477 r6).
One constant per marker, imported by both sides (R142's marker rule)."""

# A unit-error segment that starts with this is a real failure: a changed id or key of the pass got no
# health-read home (its booking or its unmapped-keys record failed). Written by orchestrate.run_once (review
# AR-477 r5 F1/F3); send_digest.kind_of files it as UNHOMED, before SUBSET.
UNHOMED_NOTE = "csv debt has NO HOME"

# How many files of istat's crawler still wait for the store, and which stored flows are not asked because they have no
# catalogue row (fetchers/_istat_new_files.py). It starts with strategies/base.ROTATION_NOTE, so it is no failure.
NEW_FILES_NOTE = "rotation note: new files:"

# A result-message segment that holds these words says: this pass of the unit took rows from a FALLBACK route,
# not from the primary one. A fallback that answers well ends `ok`, and an ok row of the mail shows no message,
# so the route was invisible (R344, R419). A fetcher with a fallback route builds its sentence from this
# constant and puts it in the message of EVERY pass that used the fallback (first: fetchers/cnb.py,
# FALLBACK_SENTENCE). send_digest.fallback_route_lines lists the units whose NEWEST recorded pass holds it.
# It changes no status and no gate. Keep the segment free of "; ", brackets and "(+N rows)". The words are
# matched as a substring of any "; " segment of a run note: a sentence that says a fallback FAILED or was NOT
# used must not contain them (cnb's failure sentence says "fallback failed").
FALLBACK_USED_NOTE = "fallback used"

# A segment that holds these words names served tables that are NEW among those the publisher's file no longer has
# (usda, updater/usda_csv_batch._gone). An ok row of the mail shows no message, so send_digest looks for the words.
TABLES_GONE_NOTE = "served tables gone from the publisher's file"
# A segment with these words counts tables of which we hold one series and the publisher lists more, and names new tables that
# are too large for a pass (fetchers/_table_width.py). A load of the whole table is needed; no pass does it. No failure; the
# mail prints it (send_digest) as long as the newest pass says it. Keep it free of "; ".
NOT_WHOLE_NOTE = "tables not held whole"
# A segment that starts with this says: the source owes only things that it cannot get, and its other units rest -
# "rest note: N units not asked until DATE" (fetchers/_common.py RotationCycle, "THE REST"). Written on EVERY pass of
# the rest, the one that begins it included. It is no failure (base.NON_FAILURE_NOTES); health's rule U does not
# read such a pass as all-failed; send_digest.rest_lines prints it in the mail. Keep it free of "; ".
REST_NOTE = "rest note:"

# A unit error that holds these words names files of OUR store that cannot be read (blob.note_unreadable). Nothing repairs
# such a file by itself, so send_digest.store_damage_lines puts them in a box of their own.
STORE_UNREADABLE_NOTE = "STORE FILE UNREADABLE"

# A segment that starts with this says: the publisher still answers for these tables and does not update them any more.
# A request for new rows then ends well and brings none, so nothing else shows it. No request failed, so it is no failure
# (base.NON_FAILURE_NOTES); send_digest.stopped_lines prints it in the mail. Keep it free of "; ".
STOPPED_NOTE = "stopped note:"

# A segment that starts with this names working files that an earlier run left and that a run set aside, with their
# sizes (fetchers/_imf_direct.py with_left_files). Written on EVERY run until a person deletes them. It is no failure
# (base.NON_FAILURE_NOTES); send_digest.left_file_lines prints it in the mail. Keep it free of "; ".
LEFT_NOTE = "left files note:"

# A segment that starts with this counts tables that we hold with another number of rows than the publisher states, after
# the publisher gave the same file twice (fetchers/ilostat.py). Written on every full pass while there is one. It is no
# failure (base.NON_FAILURE_NOTES); health.accepted_counts puts it in the source's row. Keep it free of "; ".
ACCEPTED_COUNT_NOTE = "accepted count note:"
