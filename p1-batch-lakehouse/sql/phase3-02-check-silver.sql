-- P1 Phase 3: checks on the clean table. Run one at a time.

-- 1. Every trip once. trips and unique_trips must match.
SELECT count(*) AS trips, count(DISTINCT trip_id) AS unique_trips,
       sum(total_amount) AS revenue
FROM citymove_silver.trips;

-- 2. January by pickup date. Compare Data scanned with phase2-04, query 4b.
SELECT sum(total_amount) AS january_revenue
FROM citymove_silver.trips
WHERE pickup_ts >= TIMESTAMP '2025-01-01 00:00:00'
  AND pickup_ts <  TIMESTAMP '2025-02-01 00:00:00';

-- 3. Every load that changed the table.
SELECT made_current_at, snapshot_id
FROM "citymove_silver"."trips$history"
ORDER BY made_current_at;
