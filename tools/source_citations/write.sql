-- Each UPDATE matches the source id AND the exact old text.
UPDATE main.source SET name = (SELECT t.new_text FROM temp.cite_text t WHERE t.source_id = source.source_id AND t.tbl = 'source' AND t.field = 'name')
 WHERE source_id IN (SELECT source_id FROM temp.cite_text WHERE tbl = 'source' AND field = 'name')
   AND name = (SELECT t.old_text FROM temp.cite_text t WHERE t.source_id = source.source_id AND t.tbl = 'source' AND t.field = 'name');
UPDATE main.source SET attribution = (SELECT t.new_text FROM temp.cite_text t WHERE t.source_id = source.source_id AND t.tbl = 'source' AND t.field = 'attribution')
 WHERE source_id IN (SELECT source_id FROM temp.cite_text WHERE tbl = 'source' AND field = 'attribution')
   AND attribution = (SELECT t.old_text FROM temp.cite_text t WHERE t.source_id = source.source_id AND t.tbl = 'source' AND t.field = 'attribution');
UPDATE main.source SET terms_url = (SELECT t.new_text FROM temp.cite_text t WHERE t.source_id = source.source_id AND t.tbl = 'source' AND t.field = 'terms_url')
 WHERE source_id IN (SELECT source_id FROM temp.cite_text WHERE tbl = 'source' AND field = 'terms_url')
   AND terms_url = (SELECT t.old_text FROM temp.cite_text t WHERE t.source_id = source.source_id AND t.tbl = 'source' AND t.field = 'terms_url');
UPDATE main.series SET metadata = json_set(metadata, '$.citation_short', (SELECT t.new_text FROM temp.cite_text t WHERE t.source_id = series.source_id AND t.tbl = 'series' AND t.field = 'citation_short'))
 WHERE source_id IN (SELECT source_id FROM temp.cite_text WHERE tbl = 'series' AND field = 'citation_short')
   AND json_valid(metadata)
   AND json_extract(metadata, '$.citation_short') = (SELECT t.old_text FROM temp.cite_text t WHERE t.source_id = series.source_id AND t.tbl = 'series' AND t.field = 'citation_short');
UPDATE main.series SET metadata = json_set(metadata, '$.citation_long', (SELECT t.new_text FROM temp.cite_text t WHERE t.source_id = series.source_id AND t.tbl = 'series' AND t.field = 'citation_long'))
 WHERE source_id IN (SELECT source_id FROM temp.cite_text WHERE tbl = 'series' AND field = 'citation_long')
   AND json_valid(metadata)
   AND json_extract(metadata, '$.citation_long') = (SELECT t.old_text FROM temp.cite_text t WHERE t.source_id = series.source_id AND t.tbl = 'series' AND t.field = 'citation_long');
