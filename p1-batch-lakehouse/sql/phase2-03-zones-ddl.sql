-- ===========================================================================
-- P1 Phase 2 · The zone dimension, defined by DDL instead of by a crawler
--
-- Why do this by hand when a crawler already ran over it?
--
--   1. It is 265 rows of CSV with a header. A crawler costs ~$0.15 and ten
--      minutes to tell you something you can read in a text editor.
--   2. The schema is in Git, reviewed, and does not change because a tool
--      guessed. That is the whole argument for DDL over crawlers.
--   3. CSV SerDes have a specific, important gotcha that you should meet
--      deliberately rather than by accident.
--
-- Run in the `citymove` workgroup.
-- DDL is free — these statements cost nothing however many times you run them.
-- ===========================================================================


-- ---------------------------------------------------------------------------
-- Drop whatever the crawler made, so there is exactly one definition.
-- Dropping a catalog table deletes NO data. The CSV in S3 is untouched.
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS citymove_raw.zones;


-- ---------------------------------------------------------------------------
-- The table.
--
-- Replace 825100876987 with your account id if it differs.
-- ---------------------------------------------------------------------------
CREATE EXTERNAL TABLE citymove_raw.zones (
    locationid   string,
    borough      string,
    zone         string,
    service_zone string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    'separatorChar' = ',',
    'quoteChar'     = '"',
    'escapeChar'    = '\\'
)
STORED AS TEXTFILE
LOCATION 's3://citymove-raw-825100876987/tlc/zones/'
TBLPROPERTIES ('skip.header.line.count' = '1');


-- ===========================================================================
-- THE GOTCHA, and it is a big one.
--
-- Every column above is declared `string`, including `locationid`, which is
-- obviously an integer.
--
-- That is not laziness. OpenCSVSerde CAN ONLY PRODUCE STRINGS. Declare a
-- column as `int` and you do not get an error at CREATE time — you get a
-- failure at SELECT time, or worse, silently wrong values:
--
--     HIVE_BAD_DATA: Error parsing field value '' for field 0:
--     For input string: ""
--
-- The alternative SerDe, LazySimpleSerDe (which is what you get if you
-- write `ROW FORMAT DELIMITED FIELDS TERMINATED BY ','`), DOES respect
-- declared types — but it has no concept of quoting, so a value containing
-- a comma inside quotes is split into two fields and every column after it
-- shifts by one. Silently.
--
-- So the real choice for CSV is:
--     OpenCSVSerde      handles quotes correctly, everything is a string
--     LazySimpleSerDe   respects types, breaks on quoted commas
--
-- Which is a genuinely bad choice, and it is one of the strongest practical
-- arguments for converting CSV to Parquet at the bronze boundary and never
-- querying CSV again. Parquet carries its own types.
--
-- Cast explicitly at the point of use. Never trust an untyped format.
-- ===========================================================================


-- ---------------------------------------------------------------------------
-- Check it. 265 rows, header excluded.
-- ---------------------------------------------------------------------------
SELECT count(*) AS zone_count FROM citymove_raw.zones;
-- Expect 265. If you get 266, skip.header.line.count did not apply and
-- the literal word "LocationID" is in your data as a row.

SELECT * FROM citymove_raw.zones ORDER BY CAST(locationid AS integer) LIMIT 10;

SELECT borough, count(*) AS zones
FROM citymove_raw.zones
GROUP BY borough
ORDER BY zones DESC;
-- Note the rows with borough 'Unknown' and 'N/A' — ids 264 and 265.
-- Those are real, and they will show up in your joins. Decide now whether
-- the dashboard shows them or filters them, and write the decision down.


-- ---------------------------------------------------------------------------
-- The business question, finally readable.
--
-- Note the CAST on both sides of the join. pulocationid is an int from
-- Parquet; locationid is a string from OpenCSVSerde. Join them without
-- casting and Athena will either refuse or coerce in a way you did not
-- choose.
-- ---------------------------------------------------------------------------
SELECT
    z.borough,
    z.zone,
    count(*)                        AS trips,
    round(sum(t.total_amount), 2)   AS revenue,
    round(avg(t.total_amount), 2)   AS avg_fare,
    round(avg(t.trip_distance), 2)  AS avg_miles
FROM citymove_raw.yellow t
LEFT JOIN citymove_raw.zones z
       ON CAST(t.pulocationid AS varchar) = z.locationid
WHERE t.ingest_month = '2025-01'
  AND t.total_amount > 0
GROUP BY z.borough, z.zone
ORDER BY revenue DESC
LIMIT 20;

--  This is business requirement 1 from the brief, answered. It is also
--  about four times slower and more expensive than it needs to be, and
--  it has to be re-typed by every analyst who wants it.
--
--  Which is exactly why gold tables exist: compute it once, store the
--  250k-row result, and let the dashboard read that instead of
--  re-aggregating 10 million rows on every page load.
--
--  LEFT JOIN, not INNER. An inner join silently DROPS trips whose
--  pulocationid is not in the dimension — and your revenue total quietly
--  shrinks. Always left-join a fact to a dimension, then check for NULLs
--  on the dimension side:

SELECT count(*) AS trips_with_unknown_zone
FROM citymove_raw.yellow t
LEFT JOIN citymove_raw.zones z
       ON CAST(t.pulocationid AS varchar) = z.locationid
WHERE t.ingest_month = '2025-01'
  AND z.locationid IS NULL;

--  Whatever number that returns becomes a DQDL ReferentialIntegrity rule
--  in Phase 4. Measure, then write the rule. Never the other way round.
