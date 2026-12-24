-- Key search for DEMO_DB.SHOP.ORDERS_HIST: finds the keys and versions of a source table (Snowflake SQL).
-- How to read the results and which workbook column each one fills: README.md in this folder, step 1.
--
-- For another table copy this file and replace everywhere:
--   DEMO_DB, SHOP, ORDERS_HIST   the database, schema and table
--   VALID_FROM, VALID_TO         the start and end of a version
--   ROW_ID, VERSION_NO           columns that may identify a version; a column the table lacks is counted as NULL
--   IS_CURRENT                   the flag of the current version; the same
--   HASH(ORDER_ID, LINE_ID)      the candidate key, in every line marked KEY; one column also goes into HASH.
--                                HASH treats NULL parts as equal, as the loader does
--   '2099-01-01'                 an end at or after it means "still open"; fits both 2100-12-31 and 9999-01-01
--
-- Every query runs on its own (run selected) and only reads. Run Q0 to Q4; Q5 and Q6 only when Q1 finds duplicate
-- groups or Q2 finds same_start. After a change of the key run Q1, Q2 and Q3 again.

-- Q0. Columns and types. Key candidates: ids and codes. NUMBER(p,0) ids are candidates for casts.
SELECT column_name, data_type, numeric_precision, numeric_scale, is_nullable
FROM DEMO_DB.INFORMATION_SCHEMA.COLUMNS
WHERE table_schema = 'SHOP' AND table_name = 'ORDERS_HIST'
ORDER BY ordinal_position;

-- Q1. The current versions, one row per column: distinct values, NULLs, and in how many duplicate groups of the
--     candidate key the column differs. duplicate_groups = 0: the key holds now.
--     Large table: add SAMPLE (200000 ROWS) after the table name in cur; the duplicates then cover the sample only.
WITH cur AS (
    SELECT HASH(ORDER_ID, LINE_ID) AS k,                                       -- KEY
           OBJECT_CONSTRUCT_KEEP_NULL(*) AS r
    FROM DEMO_DB.SHOP.ORDERS_HIST
    WHERE VALID_TO >= '2099-01-01'
),
dup AS (SELECT k FROM cur GROUP BY k HAVING COUNT(*) > 1),
cells AS (
    SELECT c.k, f.key AS column_name,
           IFF(IS_NULL_VALUE(f.value), NULL, TO_VARCHAR(f.value)) AS val,
           dup.k IS NOT NULL AS in_dup
    FROM cur c LEFT JOIN dup ON c.k = dup.k, LATERAL FLATTEN(input => c.r) f
),
diff AS (
    SELECT column_name, COUNT(*) AS groups
    FROM (SELECT column_name, k FROM cells WHERE in_dup
          GROUP BY 1, 2 HAVING COUNT(DISTINCT IFNULL(val, '<null>')) > 1)
    GROUP BY 1
)
SELECT c.column_name,
       COUNT(DISTINCT c.val) AS distinct_values,
       COUNT_IF(c.val IS NULL) AS null_values,
       COALESCE(MAX(d.groups), 0) AS groups_where_it_differs,
       (SELECT COUNT(*) FROM cur) AS current_rows,
       (SELECT COUNT(*) FROM dup) AS duplicate_groups
FROM cells c LEFT JOIN diff d ON d.column_name = c.column_name
GROUP BY 1
ORDER BY groups_where_it_differs DESC, distinct_values DESC;

-- Q2. The whole history in one row: the key over time, candidates for version_key, the open end, how versions end.
--     Times are cut to microseconds, as Landing and Bronze hold them.
WITH v AS (
    SELECT HASH(ORDER_ID, LINE_ID) AS k,                                       -- KEY
           DATE_TRUNC('microsecond', VALID_FROM) AS s,
           DATE_TRUNC('microsecond', VALID_TO) AS e,
           OBJECT_CONSTRUCT(*) AS r                                            -- NULLs left out: r:X IS NULL
    FROM DEMO_DB.SHOP.ORDERS_HIST
),
n AS (
    SELECT v.*,
           LEAD(s) OVER (PARTITION BY k ORDER BY s, e) AS ns,
           COALESCE(UPPER(r:IS_CURRENT::VARCHAR) IN ('Y', 'TRUE', '1'), FALSE) AS is_current
    FROM v
)
SELECT COUNT(*) AS versions,
       COUNT(DISTINCT k) AS keys,
       MIN(s) AS first_start,
       COUNT_IF(s IS NULL) AS null_starts,
       COUNT_IF(e IS NULL) AS null_ends,
       -- the key over time
       COUNT_IF(ns < e) AS overlaps,
       COUNT_IF(e <= s) AS inverted,
       -- candidates for version_key
       COUNT(DISTINCT r:ROW_ID) AS row_id_values,
       COUNT_IF(r:ROW_ID IS NULL) AS null_row_id,
       COUNT(*) - COUNT(DISTINCT HASH(k, s)) AS same_start,
       COUNT(*) - COUNT(DISTINCT HASH(k, s, r:VERSION_NO)) AS same_start_version_no,
       -- the open end and the flag of the current version
       COUNT_IF(e >= '2099-01-01') AS open_versions,
       MIN(IFF(e >= '2099-01-01', e, NULL)) AS open_end_min,
       MAX(IFF(e >= '2099-01-01', e, NULL)) AS open_end_max,
       COUNT_IF(is_current AND e < '2099-01-01') AS current_but_closed,
       COUNT_IF(NOT is_current AND e >= '2099-01-01') AS open_not_current,
       -- what follows a closed version
       COUNT_IF(ns = e) AS successor_at_end,
       COUNT_IF(ns > e) AS successor_after_gap,
       MIN(IFF(ns > e, DATEDIFF(microsecond, e, ns), NULL)) AS min_gap_us,
       COUNT_IF(e < '2099-01-01' AND ns IS NULL) AS closed_no_successor
FROM n;

-- Q3. Which columns change from one version of a key to the next: the 30 most frequent sets.
WITH p AS (
    SELECT ROW_NUMBER() OVER (ORDER BY k, s) AS rn, r,
           LAG(r) OVER (PARTITION BY k ORDER BY s) AS prev
    FROM (SELECT HASH(ORDER_ID, LINE_ID) AS k,                                 -- KEY
                 VALID_FROM AS s,
                 OBJECT_DELETE(OBJECT_CONSTRUCT_KEEP_NULL(*),
                               'VALID_FROM', 'VALID_TO', 'IS_CURRENT', 'ROW_ID') AS r
          FROM DEMO_DB.SHOP.ORDERS_HIST)
),
per_version AS (
    SELECT p.rn,
           ARRAY_AGG(IFF(IFF(IS_NULL_VALUE(f.value), '<null>', TO_VARCHAR(f.value))
                             IS DISTINCT FROM
                         IFF(IS_NULL_VALUE(GET(p.prev, f.key)), '<null>', TO_VARCHAR(GET(p.prev, f.key))),
                         f.key, NULL))
               WITHIN GROUP (ORDER BY f.key) AS changed
    FROM p, LATERAL FLATTEN(input => p.r) f
    WHERE p.prev IS NOT NULL
    GROUP BY 1
)
SELECT IFF(ARRAY_SIZE(changed) = 0, '<nothing>', ARRAY_TO_STRING(changed, ', ')) AS changed_columns,
       COUNT(*) AS versions
FROM per_version
GROUP BY 1
ORDER BY 2 DESC
LIMIT 30;

-- Q4. Volume: versions per month.
SELECT DATE_TRUNC(month, VALID_FROM) AS month, COUNT(*) AS versions
FROM DEMO_DB.SHOP.ORDERS_HIST
GROUP BY 1
ORDER BY 1;

-- Q5. The duplicates themselves: all versions of up to 10 keys, to read side by side.
WITH src AS (
    SELECT HASH(ORDER_ID, LINE_ID) AS k, x.*                                   -- KEY
    FROM DEMO_DB.SHOP.ORDERS_HIST x
),
bad AS (
    SELECT k FROM src WHERE VALID_TO >= '2099-01-01' GROUP BY k HAVING COUNT(*) > 1
    UNION
    SELECT k FROM src GROUP BY k, DATE_TRUNC('microsecond', VALID_FROM) HAVING COUNT(*) > 1
),
pick AS (SELECT k FROM bad ORDER BY k LIMIT 10)
SELECT TO_VARCHAR(src.VALID_FROM, 'YYYY-MM-DD HH24:MI:SS.FF9') AS start_ns,
       TO_VARCHAR(src.VALID_TO, 'YYYY-MM-DD HH24:MI:SS.FF9') AS end_ns,
       src.*
FROM src JOIN pick ON pick.k = src.k
ORDER BY src.k, src.VALID_FROM, src.VALID_TO;

-- Q6. Versions with the same key and start: Bronze drops a version that does not end after its start. How many groups
--     still have more than one version after that? groups_left = 0: Bronze gets one row per key and start.
WITH g AS (
    SELECT HASH(ORDER_ID, LINE_ID) AS k,                                       -- KEY
           DATE_TRUNC('microsecond', VALID_FROM) AS s,
           COUNT(*) AS versions,
           COUNT_IF(DATE_TRUNC('microsecond', VALID_TO) > DATE_TRUNC('microsecond', VALID_FROM)) AS valid_versions
    FROM DEMO_DB.SHOP.ORDERS_HIST
    GROUP BY 1, 2
    HAVING COUNT(*) > 1
)
SELECT COUNT(*) AS groups,
       MAX(versions) AS max_versions_per_group,
       COUNT_IF(valid_versions > 1) AS groups_left
FROM g;
