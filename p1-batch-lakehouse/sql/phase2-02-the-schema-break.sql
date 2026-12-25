-- ===========================================================================
-- P1 Phase 2 · THE DELIBERATE FAILURE
--
-- You already know, from Phase 1, that `cbd_congestion_fee` exists in the
-- 2025 files and not in the 2024-12 file.
--
-- Now make that fact break a query, on purpose, and read the error properly.
--
-- Deliberately causing a failure you have predicted is one of the most
-- efficient ways to learn a system. You are not debugging — you are
-- confirming a model. And when the same error turns up in production at
-- 3am in two years' time, you will recognise it in five seconds.
-- ===========================================================================


-- ---------------------------------------------------------------------------
-- 1. First, confirm the catalog knows about the column at all.
-- ---------------------------------------------------------------------------
SHOW COLUMNS IN citymove_raw.yellow;

-- Is `cbd_congestion_fee` in that list?
--
--   YES → the TABLE schema has it. Its presence or absence per PARTITION
--         is the open question. Go to query 2.
--   NO  → the crawler built the table from a file that does not have it.
--         Jump to query 5.


-- ---------------------------------------------------------------------------
-- 2. Query ONLY the new-schema partitions. This should work.
-- ---------------------------------------------------------------------------
SELECT
    ingest_month,
    count(*)                                   AS trips,
    round(sum(cbd_congestion_fee), 2)          AS congestion_charge_collected,
    sum(CASE WHEN cbd_congestion_fee > 0 THEN 1 ELSE 0 END) AS charged_trips
FROM citymove_raw.yellow
WHERE ingest_month IN ('2025-01', '2025-02')
GROUP BY ingest_month
ORDER BY ingest_month;


-- ---------------------------------------------------------------------------
-- 3. Query ONLY the old-schema partition, referencing the new column.
-- ---------------------------------------------------------------------------
SELECT
    ingest_month,
    count(*)                          AS trips,
    sum(cbd_congestion_fee)           AS congestion_charge_collected
FROM citymove_raw.yellow
WHERE ingest_month = '2024-12'
GROUP BY ingest_month;


-- ---------------------------------------------------------------------------
-- 4. NOW SPAN THE BOUNDARY. This is the one that is supposed to hurt.
--
--    It is the obvious business question: "how much congestion charge did
--    we collect, month by month, across the period?"
-- ---------------------------------------------------------------------------
SELECT
    ingest_month,
    count(*)                                   AS trips,
    round(sum(total_amount), 2)                AS revenue,
    round(sum(cbd_congestion_fee), 2)          AS congestion_charge
FROM citymove_raw.yellow
GROUP BY ingest_month
ORDER BY ingest_month;


-- ===========================================================================
-- WHAT YOU WILL HAVE SEEN — one of four outcomes. All four are instructive.
-- ===========================================================================
--
-- OUTCOME A — HIVE_PARTITION_SCHEMA_MISMATCH
--
--   "There is a mismatch between the table and partition schemas. The types
--    are incompatible and cannot be coerced. The column 'cbd_congestion_fee'
--    in table 'citymove_raw.yellow' is declared as type 'double', but
--    partition 'ingest_month=2024-12' declared column '...' as type '...'"
--
--   The jackpot. The table says 20 columns; one partition says 19. Athena
--   cannot reconcile them and refuses rather than guessing.
--
--   WHY IT HAPPENS: a Hive-style table stores a schema on the TABLE *and*
--   a schema on EVERY PARTITION. The crawler wrote them from the files it
--   found, so they diverged. There is no single authority.
--
--
-- OUTCOME B — the query succeeds, and 2024-12 shows NULL congestion_charge
--
--   Athena resolved the missing column to NULL. Correct, and far more
--   dangerous than outcome A, because nothing told you anything happened.
--
--   Ask yourself: is NULL the right answer? For December 2024, yes —
--   congestion charging did not exist, so "no value" is true. But you got
--   lucky. If the regulator had RENAMED a column rather than added one,
--   you would now be summing a column of silent NULLs and reporting
--   revenue that is wrong by millions. The pipeline would never fail.
--
--   A silent wrong answer is strictly worse than a loud failure.
--
--
-- OUTCOME C — more than two tables in citymove_raw
--
--   e.g. `yellow` and `yellow_2` — or `ingest_month_2024_12` and friends.
--   The crawler judged the schemas incompatible and split them. Your
--   "table" is now two tables and every query needs a UNION that someone
--   has to remember to update next month.
--
--   Check with:  SHOW TABLES IN citymove_raw;
--
--
-- OUTCOME D — it just works, one table, no NULLs, no error
--
--   Then the crawler combined the schemas and set the partitions to inherit
--   from the table. Good — modern Glue is better at this than it used to be.
--   Confirm it by hand so you know it is true rather than hoping:
--
--       aws glue get-partitions --database-name citymove_raw \
--         --table-name yellow \
--         --query 'Partitions[].[Values[0], length(StorageDescriptor.Columns)]' \
--         --output table
--
--   If the column counts differ per partition, you are in A or B and just
--   have not hit the query that exposes it yet.
--
-- ===========================================================================


-- ---------------------------------------------------------------------------
-- 5. The Hive-world fixes, in increasing order of honesty.
-- ---------------------------------------------------------------------------

-- FIX 1 — re-crawl with CombineCompatibleSchemas.
--   bash scripts/p1-05-catalog.sh --reset
--   bash scripts/p1-05-catalog.sh --combine
--
--   Forces one table with the union schema, and makes every partition
--   inherit the table's schema instead of keeping its own.
--
--   WHY IT IS NOT ENOUGH: it costs ~$0.30 and ten minutes every time the
--   schema changes; it only works if the crawler judges the schemas
--   "compatible"; it does nothing about a RENAMED or RETYPED column; and
--   it is a repair, not a guarantee. The next change breaks it again.


-- FIX 2 — ALTER the table by hand to add the column.
--
--   ALTER TABLE citymove_raw.yellow ADD COLUMNS (cbd_congestion_fee double);
--
--   WHY IT IS NOT ENOUGH: you are now hand-maintaining a schema that a
--   third party controls, forever. And `ADD COLUMNS` on a Hive table in
--   Athena adds to the TABLE schema, leaving existing PARTITION schemas
--   untouched — so it can leave you exactly where you started.


-- FIX 3 — define the table yourself with explicit DDL and no crawler.
--
--   Better: the schema is in Git, reviewed, and does not change because a
--   tool guessed. This is the right answer for Hive-style tables and you
--   will use it for the zone dimension in the next file.
--
--   WHY IT IS STILL NOT ENOUGH: it does not give you atomic writes, it does
--   not give you row-level updates, and when the regulator adds a column
--   you still have to notice and go and change it before anything breaks.


-- FIX 4 — the actual answer: a table format with ONE authoritative schema.
--
--   In Iceberg the schema lives in the table metadata, columns are tracked
--   by ID rather than by name or position, and there is no such thing as a
--   per-partition schema to diverge. Adding a column is:
--
--       ALTER TABLE citymove_silver.trips ADD COLUMN cbd_congestion_fee double;
--
--   One metadata commit. No data rewritten. No crawler. No per-partition
--   anything. Old files simply do not contain the new column's ID, and the
--   reader returns NULL for them — by specification, not by luck.
--
--   That is Phase 3.


-- ---------------------------------------------------------------------------
-- 6. The thing to actually write in NOTES.md
-- ---------------------------------------------------------------------------
--   * which outcome you got (A/B/C/D), and the EXACT error text if any
--   * SHOW COLUMNS output: was cbd_congestion_fee in the table schema?
--   * the per-partition column counts from the aws glue get-partitions call
--   * Data scanned for each of the queries above
--
-- Screenshot the error. Verbatim error text is what people search for at
-- 3am, and a post titled "Why your Athena query returns
-- HIVE_PARTITION_SCHEMA_MISMATCH, and the four ways to fix it" will be
-- found by people with exactly that problem for years.
