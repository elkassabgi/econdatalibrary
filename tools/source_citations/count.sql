-- One line for each source and field. STOP if is_other > 0 or cells = 0 on any line. Changes nothing.
SELECT t.source_id, t.tbl, t.field,
       COUNT(v.source_id) AS cells,
       COALESCE(SUM(v.now_text IS v.old_text), 0) AS is_old,
       COALESCE(SUM(v.now_text IS v.new_text), 0) AS is_new,
       COALESCE(SUM(v.now_text IS NOT v.old_text AND v.now_text IS NOT v.new_text), 0) AS is_other
  FROM temp.cite_text t LEFT JOIN temp.cite_state v ON v.source_id = t.source_id AND v.tbl = t.tbl AND v.field = t.field
 GROUP BY 1, 2, 3 ORDER BY 1, 2 DESC, 3;
