-- check: <what must be true, in words, e.g. one open version per order_id>
-- expect: <condition on the columns of the SELECT below, e.g. duplicates = 0>
-- criticality: error
--
-- ============================================================================================================
-- TEMPLATE of a SQL check. Copy it to dq/<schema>/<object>/<check_name>.sql and fill in the 3 lines above.
-- The DQ job of the object (orchestration/dq/<layer>/<domain>/<domain>__<object>__dq_<layer>.job.yml) runs every file of
-- its folder. The first check of an object also needs that job: see dq/README.md, "A new table".
-- Delete this comment block in the copy.
--
-- HOW THE RESULT IS DECIDED
--   1. The SELECT runs.
--   2. `expect` is evaluated on EVERY row the SELECT returned.
--   3. Result:
--        expect is TRUE on every row                -> PASS
--        expect is FALSE or NULL on some row        -> criticality error: FAIL, the job fails
--                                                    criticality warn:  WARN, the job does not fail
--        the SELECT cannot run (syntax, no table)   -> ERROR, the job fails
--        expect: no rows   and the SELECT is empty  -> PASS
--        expect: no rows   and it returned rows     -> FAIL / WARN, every row is a failed row
--
-- EXAMPLES (expect | SELECT returned | result)
--   duplicates = 0         | {cnt: 3515, duplicates: 0}  | PASS
--   duplicates = 0         | {cnt: 3515, duplicates: 2}  | FAIL
--   cnt > 0                | {cnt: 0}                    | FAIL   (empty table)
--   match_rate >= 0.9      | {match_rate: NULL}          | FAIL   (NULL is never a pass)
--   no rows                | 0 rows                      | PASS
--   no rows                | 3 rows (the bad order_ids)  | FAIL   (the 3 rows are in _dq_issues)
--
-- WHICH ONE TO USE
--   counts, one row:   expect: <column> = 0          you see the numbers in the result
--   the bad rows:      expect: no rows               you see which keys broke the rule
--
-- TRY IT before committing: notebook dbx_framework/dq/sql/try_check.py prints PASS / FAIL and what the SELECT returned.
-- {{catalog}} is replaced with the catalog of the job.
-- ============================================================================================================
SELECT
  count(*)                                AS cnt,
  count(*) - count(DISTINCT order_id)     AS duplicates
FROM {{catalog}}.silver_sales.sales_order
WHERE __STATUS = 'ACTIVE'
