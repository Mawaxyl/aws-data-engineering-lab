-- P1 Phase 3: a small practice Iceberg table. Run one statement at a time
-- in Athena, workgroup citymove.

-- 1. A database for clean data.
CREATE DATABASE IF NOT EXISTS citymove_silver;

-- 2. An Iceberg table. Files live in the lake bucket, organised by pickup month.
CREATE TABLE citymove_silver.practice_trips (
  trip_id   int,
  pickup_ts timestamp,
  total     decimal(10,2)
)
PARTITIONED BY (month(pickup_ts))
LOCATION 's3://citymove-lake-825100876987/silver/practice_trips/'
TBLPROPERTIES ('table_type'='ICEBERG', 'format'='parquet');

-- 3. First file arrives: three trips.
INSERT INTO citymove_silver.practice_trips VALUES
  (1, TIMESTAMP '2025-01-10 09:00:00', 20.00),
  (2, TIMESTAMP '2025-01-11 10:00:00', 30.00),
  (3, TIMESTAMP '2025-02-01 11:00:00', 15.00);

-- 4. Corrected file arrives: trip 1 now costs 25, trip 4 is new.
--    Run this TWICE. The table must be the same after both runs.
MERGE INTO citymove_silver.practice_trips t
USING (
  SELECT * FROM (VALUES
    (1, TIMESTAMP '2025-01-10 09:00:00', 25.00),
    (4, TIMESTAMP '2025-02-02 12:00:00', 40.00)
  ) AS v (trip_id, pickup_ts, total)
) s
ON t.trip_id = s.trip_id
WHEN MATCHED THEN UPDATE SET total = s.total
WHEN NOT MATCHED THEN INSERT (trip_id, pickup_ts, total)
  VALUES (s.trip_id, s.pickup_ts, s.total);

-- 5. Look at the table.
SELECT * FROM citymove_silver.practice_trips ORDER BY trip_id;

-- 6. Every change that was made.
SELECT * FROM "citymove_silver"."practice_trips$history";

-- 7. Time travel: paste the FIRST snapshot_id from query 6.
-- SELECT * FROM citymove_silver.practice_trips FOR VERSION AS OF <snapshot_id>
-- ORDER BY trip_id;

-- 8. Add a column. No files are rewritten; old rows show NULL.
ALTER TABLE citymove_silver.practice_trips ADD COLUMNS (congestion_fee decimal(10,2));
