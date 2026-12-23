-- Inside the transaction, before COMMIT.
INSERT INTO temp.cite_check SELECT 'each cell holds the exact new text', COUNT(*) = 0 FROM temp.cite_state WHERE now_text IS NOT new_text;
INSERT INTO temp.cite_check SELECT 'the number of cells is as before', COUNT(*) = 0 FROM temp.cite_before b
 WHERE b.n <> (SELECT COUNT(*) FROM temp.cite_state v WHERE v.source_id = b.source_id AND v.tbl = b.tbl AND v.field = b.field);
