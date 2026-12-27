-- P1 Phase 2: the Athena queries behind the findings in NOTES.md.
-- Workgroup citymove, database citymove_raw. Run one at a time.

-- 1. Row counts: must match the local Parquet files.
SELECT ingest_month, count(*) AS trips
FROM yellow GROUP BY ingest_month ORDER BY ingest_month;

-- 2. Schema drift: December has no congestion fee column.
SELECT ingest_month, count(cbd_congestion_fee) AS trips_with_fee_value,
       round(sum(cbd_congestion_fee), 2) AS total_fee
FROM yellow GROUP BY ingest_month ORDER BY ingest_month;

-- 3. Charge and reversal, not a duplicate.
SELECT tpep_pickup_datetime, trip_distance, pulocationid, dolocationid,
       payment_type, fare_amount, total_amount
FROM yellow
WHERE ingest_month = '2025-01'
  AND tpep_pickup_datetime = TIMESTAMP '2025-01-23 17:29:42'
  AND trip_distance = 21.07;

-- 4a. January by arrival month: reads one folder.
SELECT round(sum(total_amount), 2) FROM yellow WHERE ingest_month = '2025-01';

-- 4b. January by pickup date: cannot skip folders, and gives a different total.
SELECT round(sum(total_amount), 2) FROM yellow
WHERE tpep_pickup_datetime >= TIMESTAMP '2025-01-01 00:00:00'
  AND tpep_pickup_datetime <  TIMESTAMP '2025-02-01 00:00:00';

-- 5. The zones table, defined by hand.
CREATE EXTERNAL TABLE IF NOT EXISTS zones (
  locationid string, borough string, zone string, service_zone string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
LOCATION 's3://citymove-raw-825100876987/tlc/zones/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 6. Top pickup zones by revenue.
SELECT z.borough, z.zone, count(*) AS trips,
       cast(sum(t.total_amount) AS decimal(18,2)) AS revenue
FROM yellow t
LEFT JOIN zones z ON t.pulocationid = cast(z.locationid AS integer)
WHERE t.ingest_month = '2025-01'
GROUP BY z.borough, z.zone
ORDER BY revenue DESC
LIMIT 10;
