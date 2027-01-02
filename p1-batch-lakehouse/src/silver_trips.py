"""
P1 Phase 3: turn the raw taxi files into one clean Iceberg table.

Read   s3://<raw bucket>/tlc/yellow/   (every month)
Clean  one column list, clear names, exact money types, a trip_id
Write  glue_catalog.citymove_silver.trips, using MERGE

Safe to run again: the same files always give the same table.
"""
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

MONEY = "decimal(10,2)"

# raw name (lower case)      -> (clean name, type)
COLUMNS = {
    "vendorid":              ("vendor_id", "int"),
    "tpep_pickup_datetime":  ("pickup_ts", "timestamp_ntz"),
    "tpep_dropoff_datetime": ("dropoff_ts", "timestamp_ntz"),
    "passenger_count":       ("passenger_count", "int"),
    "trip_distance":         ("trip_distance", "double"),
    "ratecodeid":            ("rate_code_id", "int"),
    "store_and_fwd_flag":    ("store_and_fwd_flag", "string"),
    "pulocationid":          ("pickup_zone_id", "int"),
    "dolocationid":          ("dropoff_zone_id", "int"),
    "payment_type":          ("payment_type", "int"),
    "fare_amount":           ("fare_amount", MONEY),
    "extra":                 ("extra", MONEY),
    "mta_tax":               ("mta_tax", MONEY),
    "tip_amount":            ("tip_amount", MONEY),
    "tolls_amount":          ("tolls_amount", MONEY),
    "improvement_surcharge": ("improvement_surcharge", MONEY),
    "total_amount":          ("total_amount", MONEY),
    "congestion_surcharge":  ("congestion_surcharge", MONEY),
    "airport_fee":           ("airport_fee", MONEY),
    "cbd_congestion_fee":    ("cbd_congestion_fee", MONEY),
}

# What identifies a trip. See "Decision for Phase 3" in NOTES.md.
TRIP_KEY = ["vendor_id", "pickup_ts", "dropoff_ts",
            "pickup_zone_id", "trip_distance", "is_reversal"]


def fingerprint(columns):
    """One fixed-length code from several columns. Blanks are kept as a marker."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in columns]
    return F.sha2(F.concat_ws("|", *parts), 256)


def read_raw(spark, path):
    # mergeSchema: look at every file's columns, not just one file's.
    return spark.read.option("mergeSchema", "true").parquet(path)


def clean(raw):
    # 1. One spelling for every column name.
    df = raw.toDF(*[c.lower() for c in raw.columns])

    # Stop if the regulator removed or renamed a column. A quiet blank is worse.
    missing = [c for c in COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Columns missing from every raw file: {missing}")
    unexpected = sorted(set(df.columns) - set(COLUMNS) - {"ingest_month"})
    if unexpected:
        print(f"WARNING: new columns, not loaded: {unexpected}")

    # 2. Clear names and exact types.
    df = df.select(
        *[F.col(old).cast(kind).alias(new) for old, (new, kind) in COLUMNS.items()],
        F.col("ingest_month").cast("string").alias("ingest_month"),
    )

    # 3. Give every trip an ID. row_hash changes if any value is corrected.
    df = df.withColumn("is_reversal", F.coalesce(F.col("total_amount") < 0, F.lit(False)))
    df = df.withColumn("trip_id", fingerprint(TRIP_KEY))
    df = df.withColumn("row_hash", fingerprint([new for new, _ in COLUMNS.values()]))

    # 4. One row per trip_id: newest file first, then the larger amount.
    newest = Window.partitionBy("trip_id").orderBy(
        F.col("ingest_month").desc(),
        F.abs("total_amount").desc_nulls_last(),
        F.col("row_hash"),
    )
    return (df.withColumn("_n", F.row_number().over(newest))
              .where("_n = 1")
              .drop("_n"))


def create_table(spark, table, location):
    kinds = {new: kind for new, kind in COLUMNS.values()}
    cols = ",\n  ".join(f"{name} {kind}" for name, kind in kinds.items())
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
          trip_id string,
          {cols},
          is_reversal boolean,
          ingest_month string,
          row_hash string
        )
        USING iceberg
        PARTITIONED BY (months(pickup_ts))
        LOCATION '{location}'
        TBLPROPERTIES ('format-version'='2')
    """)


def merge(spark, table, df):
    df.createOrReplaceTempView("incoming")
    spark.sql(f"""
        MERGE INTO {table} t
        USING incoming s
        ON t.trip_id = s.trip_id
        WHEN MATCHED AND s.row_hash <> t.row_hash
                     AND s.ingest_month >= t.ingest_month THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def build_spark(warehouse):
    ice = "org.apache.iceberg"
    return (SparkSession.builder
            .config("spark.sql.extensions",
                    f"{ice}.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.glue_catalog", f"{ice}.spark.SparkCatalog")
            .config("spark.sql.catalog.glue_catalog.catalog-impl", f"{ice}.aws.glue.GlueCatalog")
            .config("spark.sql.catalog.glue_catalog.io-impl", f"{ice}.aws.s3.S3FileIO")
            .config("spark.sql.catalog.glue_catalog.warehouse", warehouse)
            # Keep ingest_month as text. Spark would otherwise guess its type.
            .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
            .getOrCreate())


def main():
    from awsglue.utils import getResolvedOptions
    args = getResolvedOptions(sys.argv, ["raw_path", "lake_bucket"])
    lake = f"s3://{args['lake_bucket']}"
    table = "glue_catalog.citymove_silver.trips"

    spark = build_spark(f"{lake}/silver/")

    raw = read_raw(spark, args["raw_path"])
    rows_in = raw.count()
    trips = clean(raw)

    create_table(spark, table, f"{lake}/silver/trips")
    before = spark.table(table).count()
    merge(spark, table, trips)
    after = spark.table(table).count()

    print(f"RESULT raw_rows={rows_in} table_before={before} table_after={after}")
    if after < before or after == 0:
        raise RuntimeError("The table lost rows. Check the snapshots before using it.")


if __name__ == "__main__":
    main()
