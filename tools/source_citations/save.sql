-- The old rows. The runner writes them to a file and reads the file back before the first write.
SELECT 'source' AS tbl, source_id AS k, source_id, name, attribution, terms_url, NULL AS metadata
  FROM main.source WHERE source_id IN (SELECT source_id FROM temp.cite_text)
UNION ALL
SELECT 'series', series_id, source_id, NULL, NULL, NULL, metadata
  FROM main.series WHERE source_id IN (SELECT source_id FROM temp.cite_text);
