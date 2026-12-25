-- ===========================================================================
-- P1 Phase 2 · Athena · exploring the bronze layer
--
-- Run these ONE AT A TIME in the Athena query editor, with the `citymove`
-- workgroup selected (top right) and `citymove_raw` as the database.
--
-- After EVERY query, look at "Data scanned" under the results. That number
-- times $5/TB is your bill. Building the habit now, while the data is
-- 160 MB and a mistake costs $0.0008, is the entire point.
--
-- A note on column names: the Glue crawler LOWERCASES every column name.
-- The Parquet file says `VendorID` and `PULocationID`; the catalog says
-- `vendorid` and `pulocationid`. This is one more reason the first thing
-- the Phase 3 job does is normalise names explicitly rather than trusting
-- whatever the previous tool decided.
-- ===========================================================================


-- ---------------------------------------------------------------------------
-- 1. What did the crawler actually create?  (free — DDL is never billed)
-- ---------------------------------------------------------------------------
SHOW TABLES IN citymove_raw;


-- ---------------------------------------------------------------------------
-- 2. The table definition as the catalog holds it.
--    Note where the partition columns appear: at the BOTTOM, under
--    "# Partition Information". They are not stored in the data files —
--    their values come from the S3 path. That is Hive-style partitioning.
-- ---------------------------------------------------------------------------
SHOW CREATE TABLE citymove_raw.yellow;

DESCRIBE citymove_raw.yellow;


-- ---------------------------------------------------------------------------
-- 3. Which partitions does the catalog know about?
--    If this is empty, the crawler did not recognise `ingest_month=` —
--    check the S3 prefix spelling.
-- ---------------------------------------------------------------------------
SELECT DISTINCT ingest_month
FROM citymove_raw.yellow
ORDER BY ingest_month;
-- Data scanned: a few KB. Partition values come from metadata, not from
-- reading any file. This is why a partition list is nearly free.


-- ---------------------------------------------------------------------------
-- 4. Row count per partition.
--    Look at Data scanned here. It will be larger than query 3 but much
--    smaller than the table, because count(*) on Parquet reads only the
--    row-group metadata in each file's footer, not the column data.
-- ---------------------------------------------------------------------------
SELECT ingest_month, count(*) AS trips
FROM citymove_raw.yellow
GROUP BY ingest_month
ORDER BY ingest_month;


-- ---------------------------------------------------------------------------
-- 5. Ten actual rows. Always do this before writing any transformation.
--    LIMIT does NOT reduce bytes scanned in a predictable way — Athena
--    still opens files. Add the partition filter.
-- ---------------------------------------------------------------------------
SELECT *
FROM citymove_raw.yellow
WHERE ingest_month = '2025-01'
LIMIT 10;


-- ---------------------------------------------------------------------------
-- 6. THE PARTITION PRUNING DEMONSTRATION. Run both. Compare Data scanned.
-- ---------------------------------------------------------------------------

-- 6a. No partition filter — Athena reads all three months.
SELECT count(*), round(sum(total_amount), 2) AS revenue
FROM citymove_raw.yellow;

-- 6b. One partition — Athena reads one file.
SELECT count(*), round(sum(total_amount), 2) AS revenue
FROM citymove_raw.yellow
WHERE ingest_month = '2025-01';

-- 6c. THE TRAP. This filters on the EVENT timestamp, not the partition
--     column. It returns the right answer and scans EVERYTHING, because
--     Athena has no way to know that pickup times in January live in the
--     ingest_month=2025-01 partition. Nothing tells it they correlate.
SELECT count(*), round(sum(total_amount), 2) AS revenue
FROM citymove_raw.yellow
WHERE tpep_pickup_datetime >= TIMESTAMP '2025-01-01 00:00:00'
  AND tpep_pickup_datetime <  TIMESTAMP '2025-02-01 00:00:00';

--  Write the three "Data scanned" numbers in NOTES.md.
--
--  6c is the single most expensive habit in data engineering, and almost
--  everybody has it. The query is correct, the result is right, and it
--  costs 3x what it should. On a 2 TB table that is $10 per run instead
--  of $0.15, every time anyone opens the dashboard.
--
--  Iceberg's hidden partitioning makes 6c prune correctly WITHOUT the
--  caller knowing the layout. That is not a convenience feature. It is
--  the difference between a lake people can use safely and one where
--  every query needs a tribal-knowledge code review.


-- ---------------------------------------------------------------------------
-- 7. Data quality reconnaissance — find the garbage before you build on it.
-- ---------------------------------------------------------------------------
SELECT
    count(*)                                                   AS total_rows,
    sum(CASE WHEN total_amount  < 0 THEN 1 ELSE 0 END)          AS negative_fare,
    sum(CASE WHEN trip_distance <= 0 THEN 1 ELSE 0 END)         AS zero_distance,
    sum(CASE WHEN trip_distance > 200 THEN 1 ELSE 0 END)        AS absurd_distance,
    sum(CASE WHEN passenger_count IS NULL THEN 1 ELSE 0 END)    AS null_passengers,
    sum(CASE WHEN passenger_count = 0 THEN 1 ELSE 0 END)        AS zero_passengers,
    sum(CASE WHEN tpep_dropoff_datetime <= tpep_pickup_datetime
             THEN 1 ELSE 0 END)                                 AS dropoff_not_after_pickup,
    min(tpep_pickup_datetime)                                   AS earliest_pickup,
    max(tpep_pickup_datetime)                                   AS latest_pickup
FROM citymove_raw.yellow
WHERE ingest_month = '2025-01';

--  Look hard at earliest_pickup and latest_pickup.
--  The January file very likely contains timestamps from 2008, or 2001, or
--  2090. Meter clock errors, test records, and vendors backfilling. This is
--  the official regulator feed for the largest taxi market in the world.
--
--  Every one of these counts becomes a DQDL rule in Phase 4. You are not
--  guessing at thresholds — you are measuring the data and then writing
--  rules that reflect it.


-- ---------------------------------------------------------------------------
-- 8. The business question, answered the hard way (no zone names yet).
-- ---------------------------------------------------------------------------
SELECT
    pulocationid,
    count(*)                             AS trips,
    round(sum(total_amount), 2)          AS revenue,
    round(avg(total_amount), 2)          AS avg_fare
FROM citymove_raw.yellow
WHERE ingest_month = '2025-01'
GROUP BY pulocationid
ORDER BY revenue DESC
LIMIT 15;

--  Useful, and unreadable. `pulocationid = 132` means nothing to anyone.
--  That is what the zone dimension is for, and it is why silver joins it in.
