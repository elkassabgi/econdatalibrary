-- Inside the transaction, before the first write. A CHECK that fails stops the run.
CREATE TEMP TABLE cite_before AS SELECT source_id, tbl, field, COUNT(*) AS n FROM temp.cite_state GROUP BY 1, 2, 3;
INSERT INTO temp.cite_check SELECT 'each text has its cells', (SELECT COUNT(*) FROM temp.cite_before) = (SELECT COUNT(*) FROM temp.cite_text);
INSERT INTO temp.cite_check SELECT 'each cell holds the exact old text', COUNT(*) = 0 FROM temp.cite_state WHERE now_text IS NOT old_text;
