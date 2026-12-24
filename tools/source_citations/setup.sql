-- TEMP objects only. The runner then fills cite_text from texts.tsv.
CREATE TEMP TABLE cite_text (source_id TEXT, tbl TEXT, field TEXT, old_text TEXT, new_text TEXT, PRIMARY KEY (source_id, tbl, field));
CREATE TEMP TABLE cite_check (what TEXT, ok INTEGER NOT NULL CHECK (ok = 1));
-- the present text of each cell, beside its old and its new text
CREATE TEMP VIEW cite_state AS
SELECT t.source_id, t.tbl, t.field, t.old_text, t.new_text,
       CASE t.field WHEN 'name' THEN s.name WHEN 'attribution' THEN s.attribution WHEN 'terms_url' THEN s.terms_url END AS now_text
  FROM temp.cite_text t JOIN main.source s ON s.source_id = t.source_id WHERE t.tbl = 'source'
UNION ALL
SELECT t.source_id, t.tbl, t.field, t.old_text, t.new_text,
       CASE WHEN json_valid(r.metadata) THEN json_extract(r.metadata, '$.' || t.field) END
  FROM temp.cite_text t JOIN main.series r ON r.source_id = t.source_id WHERE t.tbl = 'series';
