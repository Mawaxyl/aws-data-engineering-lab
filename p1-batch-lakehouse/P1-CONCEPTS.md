# P1 Concepts — the lakehouse, properly explained
## Read before Phase 1. Re-read section 6 before Phase 3.

Format for every concept, consistently:
**What it is** → **What it's truly used for** → **Differences** → **Configure in AWS** → **Configure locally**

---

## 1. Warehouse, lake, lakehouse

### What they are

| | **Data warehouse** | **Data lake** | **Lakehouse** |
|---|---|---|---|
| Storage | proprietary, inside the engine | open files on object storage | open files on object storage |
| Schema applied | **on write** | **on read** | **on write, enforced by metadata** |
| Compute | coupled to storage | separate from storage | separate from storage |
| Transactions | yes | no | **yes** |
| Accepts | structured only | anything | anything, curated into structure |
| Example | Redshift, Snowflake, Teradata | S3 + Parquet files | S3 + Iceberg + Glue Catalog |

### What they're truly used for

A **warehouse** is for when you know the questions. You model the data up front (star schema), load it, and get fast, reliable, governed SQL. The cost is rigidity: a new column means a schema migration, and raw data you didn't model is simply not there.

A **lake** is for when you don't know the questions yet. You keep everything, cheaply, in its original form, and figure out the schema when you query. The cost is that it rots. Without discipline a lake becomes a swamp: nobody knows which of the 40 folders is current, there are no transactions, two writers corrupt each other, and a "table" is really just a folder someone agreed to call a table.

A **lakehouse** is the attempt to get the warehouse's guarantees on the lake's storage. You keep open files on cheap object storage, and you add a **metadata layer** that tracks exactly which files make up a table at any point in time. That one addition buys you transactions, schema evolution, time travel and concurrent writers.

### Differences that actually matter in practice

- **"Schema on read" is a half-truth.** Someone still has to define the schema; a lake just defers the moment and the pain. In a lakehouse the schema lives in the table metadata, so it's enforced on write, but it can *change* without rewriting data. That's the real win.
- **Separating compute from storage** is the structural reason lakes won. In Redshift, 10 TB of cold data costs you node hours whether you query it or not. In S3 it costs $230/month and nothing to leave alone. You spin up Spark only when you need it.
- **The lakehouse did not kill the warehouse.** Redshift and Snowflake are still faster for high-concurrency BI on modelled data. The modern pattern — which you'll build by P8 — is both: Iceberg as the open system of record, and a warehouse engine reading it for the dashboard.

### Configure in AWS

There is no "lakehouse" service to tick. A lakehouse is an assembly:

```
S3                      storage
Glue Data Catalog       metastore
Apache Iceberg          table format (the metadata layer)
Glue ETL / EMR          write path
Athena / Redshift Spectrum / EMR   read path
Lake Formation          permissions  (P7)
```

### Configure locally

The same assembly with free parts, which is genuinely useful for testing:

```
MinIO or just the local filesystem   storage
Hive Metastore in Docker, or Iceberg's JDBC/Hadoop catalog   metastore
Apache Iceberg (the same jars)       table format
Local Spark, or DuckDB               compute
```

DuckDB with the `iceberg` extension reads Iceberg tables with a single `SELECT`, which makes it the fastest way to sanity-check a table you just wrote in the cloud:

```sql
INSTALL iceberg; LOAD iceberg;
SELECT count(*) FROM iceberg_scan('s3://citymove-lake-825100876987/silver/trips');
```

---

## 2. Medallion architecture (bronze / silver / gold)

### What it is

A convention for layering a lake into three zones, each with a different contract:

| Layer | Also called | Contract | Who reads it |
|---|---|---|---|
| **Bronze** | raw, landing | Byte-for-byte what the source sent. Immutable. Append-only. | pipelines only |
| **Silver** | cleansed, conformed | Typed, deduplicated, validated, one row per business entity | analysts, pipelines |
| **Gold** | curated, serving, marts | Aggregated and modelled for a specific consumer | dashboards, ML, APIs |

### What it's truly used for

It answers one question that wrecks real pipelines: **"the number is wrong — where do I look?"**

If you clean data in the same place you land it, you can never tell whether the source sent you rubbish or your code made rubbish. Bronze being immutable means you can always replay. Every bug becomes diagnosable, and every transformation becomes re-runnable from a known-good starting point.

The second thing it buys you is **cheap reprocessing**. When you discover in March that your fare calculation was wrong since January, you don't go back to the regulator. You re-run silver from bronze.

### Differences / honest criticism

- It is a **convention, not a technology**. Nothing enforces it. Your prefix naming and your discipline are the enforcement.
- **Three layers is not a law.** Plenty of good pipelines have two. Some have five. The number matters far less than each layer having a written contract.
- It is sometimes criticised as over-engineering for small data, and that's fair. The counter-argument is that the discipline costs almost nothing to adopt on day one and is extremely expensive to retrofit.
- **Bronze is not a backup.** It's your replay source. If the regulator corrupts a file and you overwrite bronze with it, you've lost the original. S3 **versioning** is what actually protects bronze — which is why Phase 1 turns it on.

### Configure in AWS

Prefix layout, and bucket boundaries drawn on *governance* lines, not on layer lines:

```
s3://citymove-raw-825100876987/        ← bronze. Versioned. Locked down. Lifecycle to IA.
    tlc/yellow/ingest_month=2025-01/
    tlc/zones/

s3://citymove-lake-825100876987/       ← silver + gold. Rewritable by Glue.
    silver/trips/
    gold/daily_zone_revenue/
    quarantine/trips/

s3://citymove-ops-825100876987/        ← nothing precious. Aggressive lifecycle.
    athena-results/
    glue-scripts/
    glue-temp/
```

**Why bronze gets its own bucket and silver/gold share one:** the bronze bucket has a genuinely different security posture — nothing should ever write to it except the ingestion step, and nothing should ever delete from it. That's a bucket policy, and bucket policies apply to buckets. Silver and gold have the same posture as each other, so they can share.

### Configure locally

```
./lake/
  bronze/tlc/yellow/ingest_month=2025-01/
  silver/trips/
  gold/daily_zone_revenue/
```

Point Spark at `file:///...` instead of `s3://...`. Everything else in your code is identical — which is the point, and why Phase 3 has you develop against local files first.

---

## 3. Amazon S3 — it is not a filesystem

### What it is

An object store. A flat key-value map: **key** (a string up to 1,024 bytes) → **object** (bytes, up to 5 TB) plus metadata. That's it. There are no directories.

### What it's truly used for

Durable, effectively infinite, cheap storage that many compute engines can read at once. 11 nines of durability. Nothing else in AWS is a sane place to put a data lake.

### The differences that catch everyone

- **There are no folders.** The console shows folders because it splits keys on `/` and renders the prefixes. `tlc/yellow/file.parquet` is one key, not a file in two nested directories. Consequences:
  - You cannot create an empty folder in a meaningful sense.
  - **Renaming a "folder" is a copy of every object followed by a delete of every object.** This is why Spark's `rename`-based commit protocols are slow on S3 and why Iceberg, which never renames, is faster.
  - `aws s3 ls` with no trailing `/` behaves differently from with one. Always use the trailing slash for prefixes.
- **Listing is the hidden cost.** A query engine that has to list a million keys to find the ten it needs spends most of its time listing. This is the single biggest performance problem in a naive lake, and the problem Iceberg's manifest files solve outright.
- **Strong read-after-write consistency** since 2020. Older blog posts warn about eventual consistency and the "S3 committer" workarounds. Ignore them. Do not implement a consistency workaround you read about in a 2018 post.
- **The small files problem.** 10,000 files of 10 KB cost the same to store as one 100 MB file, but are catastrophically slower to query — one GET and one round trip each. Target **128 MB to 1 GB per file**. Phase 3 shows you how Iceberg's `OPTIMIZE` fixes this after the fact.

### Storage classes and lifecycle — what's worth knowing

| Class | Price/GB-mo (eu-west-1, approx) | Retrieval | Use for |
|---|---|---|---|
| Standard | $0.023 | instant, free | anything queried regularly |
| Intelligent-Tiering | $0.023 then auto | instant | **when you don't know the access pattern** — the safe default for a lake |
| Standard-IA | $0.0125 | instant, $0.01/GB fee | known-cold, >30 days, >128 KB |
| Glacier Instant Retrieval | $0.004 | instant, $0.03/GB | archive you still need to read |
| Glacier Flexible | $0.0036 | minutes–hours | compliance archive |
| Deep Archive | $0.00099 | 12 hours | legal hold |

**The exam traps, which are also real traps:**
- Standard-IA has a **30-day minimum billing** and a **128 KB minimum object size**. Transitioning millions of tiny files to IA costs *more* than leaving them in Standard.
- Intelligent-Tiering has a small per-object monitoring charge and is therefore also wrong for millions of tiny objects.
- Lifecycle transitions themselves cost money per object (~$0.01 per 1,000). On a bucket with 10 million objects that's $100 to move them.

### Configure in AWS

```bash
# Create a bucket (eu-west-1 needs the LocationConstraint; us-east-1 does not)
aws s3api create-bucket --bucket citymove-raw-825100876987 \
  --region eu-west-1 --create-bucket-configuration LocationConstraint=eu-west-1

# Versioning — this is what makes bronze actually immutable
aws s3api put-bucket-versioning --bucket citymove-raw-825100876987 \
  --versioning-configuration Status=Enabled

# Block all public access — on by default for new buckets, but assert it anyway
aws s3api put-public-access-block --bucket citymove-raw-825100876987 \
  --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

# Default encryption with SSE-S3 (free). SSE-KMS costs per request and matters in P7.
aws s3api put-bucket-encryption --bucket citymove-raw-825100876987 \
  --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"},"BucketKeyEnabled":true}]}'
```

### Configure locally

**MinIO** is S3-API-compatible and runs in one container. Worth doing once, because it teaches you that "S3" to Spark is just an endpoint and a credential:

```bash
docker run -p 9000:9000 -p 9001:9001 \
  -e MINIO_ROOT_USER=admin -e MINIO_ROOT_PASSWORD=admin12345 \
  quay.io/minio/minio server /data --console-address ":9001"
```

```python
spark.conf.set("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
spark.conf.set("spark.hadoop.fs.s3a.path.style.access", "true")
```

---

## 4. The metastore — AWS Glue Data Catalog

### What it is

A database **of table definitions**. It stores: database names, table names, column names and types, the S3 location, the file format (SerDe), the partition keys and the list of partition values. **It stores no data.** Deleting a catalog table deletes nothing in S3.

### What it's truly used for

It's the thing that makes a pile of Parquet files a *table* that multiple engines agree on. Athena, Glue ETL, EMR, Redshift Spectrum and SageMaker all read the same catalog, so "the trips table" means the same thing to all of them. Without it, every engine needs its own copy of the schema and they drift.

### Differences

- **Glue Data Catalog vs Hive Metastore.** The Glue Catalog is a managed, serverless, API-compatible replacement for the Apache Hive Metastore. Hive Metastore is a Java application backed by a relational database (MySQL/Postgres) that you run and patch yourself. Glue Catalog is an API you call. The data model is essentially Hive's, which is why Hive concepts (SerDe, `STORED AS`, Hive-style partitions) leak through everywhere.
- **Glue Data Catalog vs Lake Formation.** The catalog holds the *metadata*; Lake Formation holds the *permissions* over that metadata — table, column, row and cell-level grants. Lake Formation is a permissions layer on top, not an alternative. That's P7.
- **Catalog vs Iceberg's own metadata.** This confuses almost everyone, so be precise: for an Iceberg table, the Glue Catalog stores essentially **one thing** — a pointer to the current metadata file in S3. All the real metadata (schema, partition spec, snapshots, the file list) lives in Iceberg's own files next to the data. That's why an Iceberg table doesn't need a crawler and doesn't need `ALTER TABLE ADD PARTITION`.
- **Pricing.** First 1 million objects stored free, first 1 million requests/month free. You will never pay for the catalog in this project.

### Configure in AWS

```bash
aws glue create-database --region eu-west-1 \
  --database-input '{"Name":"citymove_raw","Description":"Bronze — raw TLC files as received"}'
```

Table definitions arrive three ways, and knowing which to use is half the skill:

| Route | Use when | Don't use when |
|---|---|---|
| **Crawler** | schema is unknown, source is untyped (CSV/JSON), partitions appear over time | you already know the schema — it's slower, costs money, and can guess wrong |
| **DDL** (Athena `CREATE TABLE`) | you know the schema, want it in version control | schema changes constantly |
| **Written by the engine** (Spark `saveAsTable`, Iceberg) | the pipeline owns the table | you want DDL review |

### Configure locally

Run a real Hive Metastore in Docker, or — much easier — use Iceberg's **Hadoop catalog**, which keeps the pointer in a file on disk and needs no server at all:

```python
spark.conf.set("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
spark.conf.set("spark.sql.catalog.local.type", "hadoop")
spark.conf.set("spark.sql.catalog.local.warehouse", "file:///home/hadoop/workspace/lake")
```

Now `local.citymove_silver.trips` works on your laptop with zero infrastructure. In the cloud the only difference is `type=glue` instead of `type=hadoop`. **Same code, same SQL.**

---

## 5. File formats — row versus column

### What they are

| Format | Layout | Compressed | Schema in file | Splittable | Evolves |
|---|---|---|---|---|---|
| **CSV** | row | no | no | yes | no |
| **JSON** (lines) | row | no | no | yes | loosely |
| **Avro** | row | yes | **yes** | yes | **very well** |
| **Parquet** | **column** | yes | **yes** | yes | well |
| **ORC** | **column** | yes | **yes** | yes | well |

### What each is truly used for

- **CSV/JSON** — what you receive, never what you keep. No types, no compression, no statistics. Fine in bronze because bronze's job is fidelity, not speed.
- **Avro** — *row*-oriented, so it's for writing and moving records one at a time. The streaming format. Kafka + Schema Registry uses Avro because a producer writes one event and needs its schema travelling with it. You'll meet it properly in P5.
- **Parquet** — *column*-oriented, so it's for reading a few columns out of many rows. The analytics format. The default for everything in a lake.
- **ORC** — Parquet's near-twin from the Hive world. Slightly better compression in some cases, strong with Hive and Redshift Spectrum. Parquet won on ecosystem breadth. Pick Parquet unless something forces ORC.

### Why columnar wins for analytics — the mechanism, not the slogan

Your gold query is:

```sql
SELECT pickup_zone, sum(total_amount) FROM trips WHERE pickup_ts >= date '2025-01-01'
```

Three columns out of nineteen.

- **Row format:** every row's nineteen columns are physically adjacent, so to read three you must read all nineteen. You read ~100% of the bytes to use ~16% of them.
- **Column format:** each column is stored as its own contiguous chunk. The reader opens the footer, finds the three chunks it needs, and skips the rest. **Projection pushdown.**

Then two more effects compound:

- **Better compression.** A column is thousands of values of the same type with similar magnitudes. Run-length and dictionary encoding on `vendor_id` (three distinct values, millions of rows) is near-total. Mixed-type rows compress far worse.
- **Predicate pushdown via statistics.** Parquet stores min/max per column per row-group (~128 MB block). The reader checks `max(pickup_ts) < '2025-01-01'` and skips the entire row group without decompressing a byte. Combined with partition pruning, this is why a well-laid-out 2 TB table answers a one-day query in two seconds.

### Configure in AWS

Athena:
```sql
CREATE TABLE ... STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='ZSTD')
```

Spark/Glue:
```python
df.write.format("parquet").option("compression", "zstd").save(path)
```

**Compression choice:** `snappy` is the historical default — fast, poor ratio. **`zstd` is the current right answer** for a lake: ~30% smaller than snappy at comparable read speed, which directly cuts your Athena bill because Athena charges for bytes scanned. Use `gzip` only for interop with something old.

### Configure locally

Identical. Parquet is a library, not a service: `pandas.to_parquet`, `pyarrow.parquet.write_table`, `duckdb COPY ... (FORMAT PARQUET)` all produce files Athena reads. Inspect one without Spark:

```bash
pip install parquet-tools
parquet-tools inspect yellow_tripdata_2025-01.parquet   # schema + row groups + stats
```

Doing this on the real file in Phase 1 is worth ten minutes. You'll see the row-group statistics with your own eyes.

---

## 6. Table formats — Hive-style versus Iceberg
### This is the most important section in the document. Phase 3 is built on it.

### What a "Hive-style table" actually is

A directory prefix, plus a catalog entry saying "the table lives at this prefix, in this format, partitioned by these keys."

```
s3://bucket/trips/
  ingest_month=2025-01/part-0000.parquet
  ingest_month=2025-01/part-0001.parquet
  ingest_month=2025-02/part-0000.parquet
```

**The table is defined by whatever happens to be in that prefix right now.** There is no list of files. The engine lists S3 to find out.

Everything that's wrong with this follows from that one sentence:

| Problem | Why it happens |
|---|---|
| **No atomicity** | A writer producing 200 files makes them visible one at a time. A reader mid-write sees a partial table. There is no commit. |
| **No isolation** | Two writers to the same prefix interleave files. No locking, no conflict detection. |
| **Slow planning** | Finding the files means `LIST` on S3. Millions of objects means minutes of listing before any data is read. |
| **Deletes and updates are not possible** | To change one row you must rewrite every file in its partition and swap them in — non-atomically. |
| **Schema changes are positional and brittle** | Parquet columns are matched by *name* in modern readers, but the catalog's partition-level schemas can diverge. **This is the `HIVE_PARTITION_SCHEMA_MISMATCH` you will hit in Phase 2.** |
| **Partition values must be in the path** | Query with `WHERE pickup_ts > X` and the engine cannot prune, because the partition key is `ingest_month`, a different column. You must remember to filter on the partition column. Everyone forgets. |

### What Apache Iceberg is

An open table format: a **specification for metadata files** that sit beside your data and describe the table exactly.

```
s3://bucket/silver/trips/
  data/
    00000-0-abc.parquet                  ← ordinary Parquet. Any engine can read it.
    00001-0-def.parquet
  metadata/
    v1.metadata.json                     ← schema, partition spec, snapshot list
    v2.metadata.json                     ← after the next commit
    snap-849302...-1.avro                ← manifest list for snapshot 1
    849302...-m0.avro                    ← manifest: files + per-file stats
```

The hierarchy:

```
catalog entry  →  current metadata.json  →  snapshot  →  manifest list  →  manifests  →  data files
     ↑
  Glue Catalog holds ONLY this pointer
```

**A commit is a single atomic swap of the catalog's pointer** from `v1.metadata.json` to `v2.metadata.json`. Before the swap, readers see the old table. After it, they see the new one. There is no in-between. That one mechanism gives you everything:

| Capability | How the metadata delivers it |
|---|---|
| **Atomicity** | one pointer swap makes all N new files visible together |
| **Isolation** | two concurrent commits both try to swap; one wins, the loser retries against the new state — **optimistic concurrency** |
| **Time travel** | old `metadata.json` files still list their snapshots, so "as of yesterday" is just reading an older snapshot |
| **Rollback** | point the catalog back at an earlier snapshot. One statement. |
| **Fast planning** | manifests list files *and* their per-column min/max, so the planner prunes files without touching S3's LIST API |
| **Row-level `UPDATE`/`DELETE`/`MERGE`** | write a new data file plus a delete file; the snapshot records both |
| **Hidden partitioning** | the partition spec is `month(pickup_ts)`, recorded in metadata, so `WHERE pickup_ts = ...` prunes automatically |
| **Partition evolution** | change the spec without rewriting old data; each file remembers the spec it was written under |
| **Schema evolution** | columns have **IDs**, not positions. Adding, dropping, renaming or reordering is a metadata change. No rewrite, ever. |

### Differences: Iceberg vs Delta Lake vs Hudi

All three solve the same problem. Choosing between them is a real interview question.

| | **Iceberg** | **Delta Lake** | **Hudi** |
|---|---|---|---|
| Origin | Netflix, now Apache | Databricks, now Linux Foundation | Uber, now Apache |
| Metadata | metadata.json + Avro manifests | `_delta_log/` JSON + Parquet checkpoints | timeline + `.hoodie/` |
| Best at | huge tables, partition evolution, engine neutrality | tight Spark/Databricks integration, simplicity | fast upserts, incremental streams, CDC |
| AWS support | **best — Athena, Glue, EMR, Redshift, Firehose, S3 Tables** | Athena read, Glue, EMR | Athena read, Glue, EMR |
| Partition evolution | **yes** | no | no |
| Hidden partitioning | **yes** | no | no |

**Why Iceberg for this project:** it has the deepest native support across AWS services, it's the format behind **Amazon S3 Tables**, and it's what DEA-C01 asks about. Partition evolution and hidden partitioning are also genuinely better designs, not just features.

**Where the others still win:** if you're all-in on Databricks, Delta is less friction. If your workload is high-frequency upserts from CDC, Hudi's Merge-on-Read was built for exactly that.

### Copy-on-Write vs Merge-on-Read — the one tuning decision you must understand

When you delete one row from a 128 MB file:

- **Copy-on-Write (CoW)** — rewrite the whole file without that row. **Slow writes, fast reads.** Default in Iceberg.
- **Merge-on-Read (MoR)** — write a tiny *delete file* saying "row 4,391 of file X is gone." **Fast writes, slower reads**, because every reader must apply the delete files.

Choose CoW for batch-loaded, read-heavy tables — which is P1. Choose MoR for streaming upserts — which is P5. MoR needs regular compaction or reads degrade badly, and that compaction is a cost you must plan for.

```sql
ALTER TABLE citymove_silver.trips SET TBLPROPERTIES (
  'write.delete.mode'='merge-on-read',
  'write.update.mode'='merge-on-read',
  'write.merge.mode'='merge-on-read'
);
```

### ACID, precisely, in a lake context

| | Meaning | Hive-style | Iceberg |
|---|---|---|---|
| **A**tomicity | all of a change, or none of it | ✗ files appear one by one | ✓ one pointer swap |
| **C**onsistency | the table always satisfies its own rules | ✗ no schema enforcement on write | ✓ schema and type enforced at commit |
| **I**solation | concurrent operations don't corrupt each other | ✗ no locking at all | ✓ optimistic concurrency, serializable snapshot isolation |
| **D**urability | committed means committed | ✓ (S3 gives this) | ✓ |

**One honest caveat.** Iceberg gives you *snapshot isolation*, which is not the same as a relational database's full transactional model. There are no multi-table transactions, no `BEGIN`/`COMMIT` spanning several tables, and no row-level locks. You can commit an atomic change to one table. That's the guarantee, and it's enough for 95% of analytics work — but don't tell an interviewer Iceberg "makes S3 a database."

### Configure in AWS

**Athena** (easiest — just DDL):
```sql
CREATE TABLE citymove_silver.trips (
  trip_id string, pickup_ts timestamp, total_amount double
)
PARTITIONED BY (month(pickup_ts))
LOCATION 's3://citymove-lake-825100876987/silver/trips/'
TBLPROPERTIES ('table_type'='ICEBERG', 'format'='parquet', 'write_compression'='zstd');
```
Note: `CREATE EXTERNAL TABLE` is **rejected** for Iceberg — `External keyword not supported for table type ICEBERG`. And partition columns must appear in the column list *before* being used in `PARTITIONED BY`, with no type in the `PARTITIONED BY` clause.

**Glue ETL** — two job parameters:
```
--datalake-formats    iceberg
--conf                spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.warehouse=s3://citymove-lake-825100876987/ --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO
```
(All of it is the *value* of one key called `--conf`. The first setting has no `--conf` prefix; every subsequent one does. It is an odd convention and it trips everyone up. Phase 3 shows the alternative — setting it in `SparkConf` inside the script — which is cleaner and what I'd recommend.)

Then tables are addressed as `glue_catalog.citymove_silver.trips`.

**Maintenance** (Athena):
```sql
OPTIMIZE citymove_silver.trips REWRITE DATA USING BIN_PACK;   -- compact small files
VACUUM citymove_silver.trips;                                  -- expire old snapshots + orphans
SELECT * FROM "citymove_silver"."trips$snapshots";             -- the snapshot log
SELECT * FROM "citymove_silver"."trips$files";                 -- every data file + stats
```

`VACUUM` honours `vacuum_max_snapshot_age_seconds` (default 432,000 = 5 days) and `vacuum_min_snapshots_to_keep` (default 1). **Time travel only reaches as far back as your retention**, so vacuuming aggressively destroys the thing you adopted Iceberg for. Pick retention deliberately.

### Configure locally

Spark 3.5 with the Iceberg runtime jar and a Hadoop catalog — no AWS, no metastore:

```bash
pyspark \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.local.type=hadoop \
  --conf spark.sql.catalog.local.warehouse=./lake
```

The Glue 5.0 Docker image already has the jars, so inside it you only need the `spark.sql.catalog.*` lines. **Every `MERGE`, every time-travel query and every `OPTIMIZE` in this project works identically there.** Develop locally, submit once.

---

## 7. Partitioning, pruning, and the small-files problem

### What partitioning is

Physically splitting a table's files by the value of one or more columns, so a query with a predicate on those columns can skip whole groups of files without reading them.

### What it's truly used for

**Cutting bytes scanned.** That's it. In Athena you are billed $5 per TB scanned, so partitioning is literally a line on your invoice. In Spark it's wall-clock time and shuffle volume.

### Hive-style vs Iceberg hidden partitioning — the difference that matters

**Hive-style:** the partition value is encoded in the path, and it must be its own column.

```
trips/ingest_month=2025-01/part-0.parquet
```
```sql
SELECT ... WHERE pickup_ts >= date '2025-01-01'     -- scans EVERYTHING. No pruning.
SELECT ... WHERE ingest_month = '2025-01'           -- prunes. But you had to know that.
```

The user must know the physical layout to write an efficient query. This is a leaky abstraction, and it is the number one cause of surprise Athena bills.

**Iceberg hidden partitioning:** the partition spec is a *transform of a real column*, recorded in metadata.

```sql
PARTITIONED BY (month(pickup_ts))
```
```sql
SELECT ... WHERE pickup_ts >= timestamp '2025-01-01 00:00:00'   -- prunes correctly. Automatically.
```

Iceberg applies the same `month()` transform to your predicate and matches it against the spec. **The user never has to know how the table is laid out.** And because the spec is metadata rather than paths, you can *change* it later — new data uses the new spec, old data keeps the old one, and queries still work.

### How to choose a partition key — four rules

1. **Partition on what you filter on**, in the queries that matter. For CityMove the dashboard is always "date range + zone", so time is the obvious key.
2. **Aim for 128 MB–1 GB per partition.** Our three months × ~3.5M rows ≈ 50 MB of Parquet per month. `month()` is right. `day()` would give ~90 partitions of 1.5 MB each — the small-files problem, self-inflicted.
3. **Never partition on high-cardinality columns.** `PARTITIONED BY (pickup_location_id)` gives 265 partitions here, and `PARTITIONED BY (trip_id)` would give 10 million directories and destroy the table. Use `bucket(N, col)` when you need to spread a high-cardinality column — it hashes into a fixed N.
4. **Partition count, not partition size, kills the planner.** Thousands of partitions means thousands of metadata entries to evaluate per query.

### Indexing in a lake — the honest answer

**There are no indexes.** No B-trees, no `CREATE INDEX`. What you have instead, in descending order of power:

| Mechanism | What it skips | Where it lives |
|---|---|---|
| **Partition pruning** | whole partitions | table metadata / paths |
| **File pruning** | whole files | Iceberg manifest column stats |
| **Row-group pruning** | 128 MB blocks inside a file | Parquet footer min/max |
| **Page-level + bloom filters** | pages inside a row group | Parquet page index |
| **Sorting / clustering** | makes all of the above dramatically more effective | how you wrote the data |

**Sorting is the lake's substitute for an index.** If you sort by `pickup_ts` on write, each file's min/max range is narrow and non-overlapping, so a date predicate eliminates nearly every file. If you write unsorted, every file spans the whole date range, every min/max matches, and nothing can be pruned — even with perfect partitioning.

```sql
ALTER TABLE citymove_silver.trips WRITE ORDERED BY pickup_ts, pickup_location_id;
```

This is a genuinely important and under-taught point. Partitioning gets all the attention; sort order is what makes the statistics work.

### Configure in AWS

- Hive-style, partitions already in the path: run a crawler, or `MSCK REPAIR TABLE`, or `ALTER TABLE ADD PARTITION`.
- Hive-style, predictable layout: use **partition projection** — Athena computes partition values from a formula instead of reading them from the catalog. Removes the crawler entirely for date-partitioned data.
- **Iceberg: nothing.** Partitions are maintained on commit. No crawler, no repair, no projection. This is a large operational saving people underestimate.

### Configure locally

```python
df.write.partitionBy("ingest_month").parquet("./lake/bronze/trips")       # Hive-style
spark.sql("ALTER TABLE local.silver.trips ADD PARTITION FIELD month(pickup_ts)")  # Iceberg
```

---

## 8. The compute engines — Spark, Glue, Athena

### Apache Spark / PySpark

**What it is.** A distributed compute engine. You describe a transformation over a dataset; Spark builds a DAG, splits the data into partitions, and runs tasks across executors.

**What it's truly used for.** Transformations too big for one machine, or complex enough to need real code — multi-step joins, window functions, custom Python, ML feature engineering. Spark is the workhorse of batch ETL.

**The vocabulary you must have straight:**

| Term | What it is |
|---|---|
| **Driver** | the process running your `main`. Builds the plan, schedules tasks, collects results. One per application. |
| **Executor** | a worker JVM. Runs tasks, holds cached data. Many per application. |
| **Partition** | a chunk of the data. The unit of parallelism. One task per partition. |
| **Task** | one unit of work: one operation on one partition. |
| **Stage** | a group of tasks with no shuffle between them. |
| **Shuffle** | redistributing data across executors — for a join, a `groupBy`, a repartition. **The expensive thing.** Writes to disk and crosses the network. |
| **Lazy evaluation** | transformations (`select`, `filter`, `join`) build a plan. Nothing runs until an **action** (`count`, `write`, `show`, `collect`). |
| **Catalyst** | the query optimiser. Rewrites your plan — pushes filters down, reorders joins, prunes columns. |
| **AQE** | Adaptive Query Execution. Re-optimises *during* the run using real statistics. On by default in Spark 3+. Fixes most skew and bad partition counts automatically. |

**The two things that actually make Spark jobs slow:**
1. **Shuffle.** Minimise it. Filter before you join, not after. Broadcast small tables.
2. **Skew.** One partition far bigger than the rest, so one task runs for an hour while 199 finish in seconds. AQE handles the common cases now; salting handles the rest.

**Broadcast join** — directly relevant to Phase 5. Joining 10M trips to 265 zones: a normal shuffle join redistributes *both* sides by join key, moving 10M rows across the network. A broadcast join ships the 265-row table to every executor and joins in memory. No shuffle of the big side. Spark does this automatically below `spark.sql.autoBroadcastJoinThreshold` (10 MB default), and you can force it:

```python
from pyspark.sql.functions import broadcast
trips.join(broadcast(zones), trips.pickup_location_id == zones.location_id, "left")
```

**Configure in AWS:** via Glue, EMR, or EMR on EKS (P6).
**Configure locally:** `pip install pyspark` for pure Spark, or the Glue Docker image to get the Glue libraries too. For Glue code specifically, use the image — `awsglue` and `awsgluedq` aren't on PyPI.

### AWS Glue ETL

**What it is.** Serverless Spark. You hand AWS a PySpark or Scala script and a worker count; it provisions a cluster, runs the script, tears it down, and bills you by the DPU-second.

**What it's truly used for.** Batch ETL where you don't want to run a cluster. The sweet spot is scheduled jobs of minutes to a couple of hours.

**Glue vs EMR — the real comparison** (you'll live both; EMR is P6):

| | **Glue** | **EMR** |
|---|---|---|
| You manage | nothing | cluster, AMIs, scaling, Spark config |
| Startup | ~1 min (warm pools faster) | 5–10 min for a new cluster |
| Billing | per DPU-second, 1-min minimum | per instance-second |
| Cost at scale | more expensive per unit of compute | **cheaper**, especially with Spot |
| Flexibility | Spark, Ray, Python shell | Spark, Hive, Presto, Flink, HBase, your own jars |
| Right for | scheduled ETL, unpredictable volume | long-running, very large, heavily tuned, or needing non-Spark engines |

Rule of thumb: **Glue until the bill or the tuning needs justify EMR.** For CityMove's 10M rows, Glue is obviously right. In P6 you'll run the identical workload on EMR and compare the invoice — which is a far better blog post than either one alone.

**Worker types and DPU.** A **DPU** (Data Processing Unit) is 4 vCPU + 16 GB.

| Worker | DPUs each | vCPU | Memory | Use for |
|---|---|---|---|---|
| `G.1X` | 1 | 4 | 16 GB | **the default. Start here.** |
| `G.2X` | 2 | 8 | 32 GB | memory pressure, heavy shuffle |
| `G.4X` / `G.8X` | 4 / 8 | 16 / 32 | 64 / 128 GB | very large shuffles |
| `G.025X` | 0.25 | 2 | 4 GB | streaming, tiny jobs |

One worker is the driver. **`--number-of-workers 2` gives you one driver and one executor.** That's the minimum, it's correct for P1, and it's why 2 is not "two workers' worth of parallelism."

**Job bookmarks** — Glue's built-in incremental-processing state. Enabled, Glue records what it has already read (by S3 object key and timestamp) and skips it next run. Useful, and genuinely fiddly: they're per-job, they silently do nothing if your transformation doesn't go through `GlueContext`, and resetting them is a separate API call. **Leave them off in P1.** You get idempotency from Iceberg `MERGE` instead, which is more explicit and more debuggable. Know what they are for the exam; don't rely on them in your own pipelines yet.

**Configure in AWS:**
```bash
aws glue create-job --region eu-west-1 \
  --name citymove-silver-trips \
  --role CityMoveGlueServiceRole \
  --glue-version 5.0 \
  --worker-type G.1X --number-of-workers 2 \
  --command '{"Name":"glueetl","ScriptLocation":"s3://.../glue_silver_trips.py","PythonVersion":"3"}' \
  --default-arguments '{"--datalake-formats":"iceberg","--enable-metrics":"true"}' \
  --max-retries 0
```

**Configure locally:** the Docker image. Section 7 of the brief has the command.

### Amazon Athena

**What it is.** Serverless SQL over S3. Presto/Trino under the hood (engine v3 is Trino-based). No cluster, no loading. You point it at catalog tables and run SQL; you're billed $5 per TB scanned.

**What it's truly used for.** Ad-hoc exploration, DDL, light transformation via `CTAS`/`INSERT INTO`, and Iceberg table maintenance. It is the fastest way to answer "what's actually in this data."

**What it is NOT for:** high-concurrency dashboards (hundreds of users hitting it is slow and expensive — that's Redshift or a BI cache), sub-second latency, or heavy multi-stage transformation (that's Spark).

**Athena vs Redshift Spectrum vs Redshift.** Spectrum is Redshift querying S3 — you need a Redshift cluster, and you pay $5/TB scanned on top of the cluster. Athena needs no cluster. Choose Spectrum when you're *already* in Redshift and want to join warehouse tables to lake tables. Choose Athena when the lake is the whole story.

**Billing details that matter:**
- **$5 per TB scanned**, minimum 10 MB per query. A thousand trivial queries cost $0.05.
- **DDL is free.** `CREATE TABLE`, `ALTER`, `DROP`, partition management, `SHOW` — no charge.
- **Failed queries are free. Cancelled queries are NOT.** This distinction matters and almost everyone gets it backwards. A query that errors costs nothing. A query you cancel — or that a workgroup scan cap cancels for you — **is billed for the data it had already scanned at the moment it stopped.** So cancelling a runaway query caps the damage; it does not undo it. Cancel early.
- Per-TB pricing requires **Athena engine version 3**.
- `OPTIMIZE` and `VACUUM` on Iceberg **are** billed on bytes scanned, and compaction scans a lot. Don't run `OPTIMIZE` idly. (The *separate* Data Catalog automatic table optimizer is billed differently — $0.44 per DPU-hour with a 1-minute minimum — so don't confuse the two line items when you read your bill.)
- Workgroups can enforce a **per-query data scan limit**. Set one. It's the Athena equivalent of your $2/day budget.

**Configure in AWS:**
```bash
aws athena create-work-group --region eu-west-1 --name citymove \
  --configuration '{
    "ResultConfiguration":{"OutputLocation":"s3://citymove-ops-825100876987/athena-results/"},
    "EnforceWorkGroupConfiguration":true,
    "PublishCloudWatchMetricsEnabled":true,
    "BytesScannedCutoffPerQuery":1073741824
  }'
```
That last line caps any single query at 1 GB. At 150 MB of data you will never hit it — and the day you do, it means you wrote something wrong.

**Configure locally:** **DuckDB** is the closest free equivalent — columnar, vectorised, reads Parquet and Iceberg directly, and speaks nearly the same SQL.

```sql
INSTALL iceberg; LOAD iceberg;
SELECT count(*) FROM read_parquet('./lake/bronze/tlc/yellow/**/*.parquet');
```

For exact Athena/Trino SQL compatibility, run **Trino** in Docker against a local Hive Metastore. Worth it once, to see that Athena is just managed Trino.

---

## 9. Data quality — Deequ, Glue Data Quality, DQDL

### What it is

Automated, declarative assertions about a dataset, evaluated as part of the pipeline, with a pass/fail result the pipeline can act on.

**AWS Glue Data Quality** is a managed service built on **Deequ**, an open-source library from Amazon Research that runs data-quality checks as Spark jobs. Glue DQ gives you Deequ's engine behind a declarative language called **DQDL** (Data Quality Definition Language) and wires the results into the Glue catalog, CloudWatch and EventBridge.

### What it's truly used for

Stopping bad data from reaching consumers, and — just as importantly — **telling you which rule failed and on how many rows**, so you can diagnose it. "The dashboard looks wrong" is a bad Monday. "Rule `ColumnValues "total_amount" >= 0` failed on 4,102 of 3,471,909 rows in partition 2025-01" is a ticket you can close.

### Where it goes in a pipeline — the gate pattern

```
bronze ──▶ read ──▶ transform ──▶ [ DQ EVALUATE ] ──┬─ PASS ─▶ MERGE into silver
                                                     └─ FAIL ─▶ write to quarantine/
                                                                raise → SNS → stop the DAG
```

Three design choices, and you should be able to defend yours:

1. **Gate before the write** (what P1 does). Silver stays clean by construction. Costs you a full pass over the data before writing.
2. **Check after the write, flag the partition.** Faster, but bad data is briefly visible — acceptable only if consumers understand the flag.
3. **Row-level split.** Good rows proceed, bad rows quarantine, the job succeeds. Best for messy external feeds where a 100% pass rate is unrealistic. CityMove's TLC data genuinely has negative fares and 1970 timestamps, so P1 does a bit of this too.

### DQDL — what the rules look like

```
Rules = [
    RowCount between 1000000 and 20000000,
    IsComplete "trip_id",
    Uniqueness "trip_id" = 1.0,
    IsComplete "pickup_ts",
    ColumnValues "trip_distance" between 0 and 200,
    ColumnValues "total_amount" between -100 and 5000,
    ColumnValues "passenger_count" between 0 and 9 with threshold >= 0.99,
    ColumnValues "pickup_location_id" in [1,2,3] ,
    Completeness "pickup_location_id" >= 0.99,
    ColumnCount = 19,
    CustomSql "select count(*) from primary where pickup_ts > dropoff_ts" = 0
]
```

The rule families worth knowing for the exam and for real work: `RowCount`, `ColumnCount`, `IsComplete`/`Completeness`, `Uniqueness`/`IsUnique`, `ColumnValues`, `ColumnLength`, `ColumnDataType`, `ColumnExists`, `Sum`/`Mean`/`StandardDeviation`, `DistinctValuesCount`, `Entropy`, `ReferentialIntegrity`, `DatasetMatch`, `SchemaMatch`, `CustomSql`, and the drift rules `ColumnValues ... with threshold` plus the anomaly-detection rules (`DetectAnomalies`) that learn from previous runs.

**`with threshold`** is the one people miss and the one that makes DQ usable. `ColumnValues "passenger_count" between 0 and 9` fails if a single row violates it. `with threshold >= 0.99` passes if 99% comply. Real data is never 100% clean; without thresholds your pipeline fails every night and people start ignoring the alert.

### Differences

| | **Glue Data Quality** | **Deequ** (library) | **Great Expectations** | **dbt tests** |
|---|---|---|---|---|
| Runs on | Glue (managed Spark) | your own Spark | Python, many backends | inside the warehouse |
| Language | DQDL | Scala/Python API | Python / YAML | SQL + YAML |
| Suggests rules | **yes — Recommend rules** | yes (`ConstraintSuggestion`) | profiler | no |
| Anomaly detection | **yes, learns from history** | yes (`AnomalyDetection`) | no | no |
| Cost | Glue DPU-hours | your cluster | your compute | your warehouse |

Glue DQ's standout feature is **rule recommendation**: point it at a table and it profiles the data and proposes a ruleset. You should always review what it suggests rather than accept it — it will happily propose `ColumnValues "total_amount" between -362 and 401092` because that's what the garbage in the data actually spans. But as a starting point it saves real time, and seeing its suggestions teaches you what's in your data.

### Configure in AWS

In a Glue ETL script:
```python
from awsgluedq.transforms import EvaluateDataQuality

results = EvaluateDataQuality().process_rows(
    frame=dyf,
    ruleset=RULESET,
    publishing_options={
        "dataQualityEvaluationContext": "citymove_silver_trips",
        "enableDataQualityCloudWatchMetrics": True,
        "enableDataQualityResultsPublishing": True,
        "resultsS3Prefix": "s3://citymove-ops-825100876987/dq-results/",
    },
    additional_options={"performanceTuning.caching": "CACHE_NOTHING"},
)
```

Or standalone against a catalog table, no job required:
```bash
aws glue start-data-quality-ruleset-evaluation-run --region eu-west-1 \
  --data-source '{"GlueTable":{"DatabaseName":"citymove_silver","TableName":"trips"}}' \
  --role CityMoveGlueServiceRole --ruleset-names citymove-trips-rules
```

Results land in the Glue console under the table's **Data quality** tab, as CloudWatch metrics in `Glue Data Quality`, and as EventBridge events you can route to SNS.

### Configure locally

Deequ, in the Glue Docker image or in plain PySpark:
```bash
pip install pydeequ
```
```python
from pydeequ.verification import VerificationSuite
from pydeequ.checks import Check, CheckLevel

VerificationSuite(spark).onData(df).addCheck(
    Check(spark, CheckLevel.Error, "trips")
      .hasSize(lambda s: s > 1_000_000)
      .isComplete("trip_id")
      .isUnique("trip_id")
      .isNonNegative("total_amount")
).run()
```

Note the asymmetry: **DQDL itself only runs inside Glue.** So the local workflow is "prototype the logic with pydeequ or plain assertions, express the final rules as DQDL." Keeping the DQDL file in the repo next to the job script is the practice to adopt — rules belong in version control, not in a console text box.

---

## 10. Orchestration — Step Functions and the alternatives

### What it is

Something that runs your pipeline steps in order, handles failures, retries what's retryable, and tells you when it gives up.

### What it's truly used for

Three jobs that a cron schedule cannot do: **dependency** ("gold only after silver succeeds"), **failure handling** ("retry twice, then alert"), and **visibility** ("which step failed, when, with what input").

### Differences — the comparison you will be asked about

| | **Step Functions** | **Glue Workflows** | **MWAA (Airflow)** | **EventBridge Scheduler** |
|---|---|---|---|---|
| Scope | any AWS service, 200+ | Glue only | anything, via Python | triggers one target |
| Definition | ASL (JSON/YAML) | console/API | Python DAGs | a schedule |
| Cost | $0.025 / 1,000 transitions | free | **~$350/month minimum** | ~free |
| Learning curve | medium | low | high | trivial |
| Best for | serverless AWS pipelines | all-Glue pipelines | complex DAGs, many non-AWS systems, teams who know Airflow | "run this thing at 3am" |

**Why Step Functions for P1:** effectively free at this scale, native integrations with Glue, SNS, Lambda and Athena, and the visual execution graph is genuinely the best debugging experience of the four. Glue Workflows would also work and is simpler, but it can only orchestrate Glue, so it dead-ends the moment you add a Lambda or a Redshift step — which P4 does.

**Why not Airflow:** MWAA's smallest environment is about $350/month. It is the right answer at a company with fifty DAGs and existing Airflow skills. It is the wrong answer for a learning lab, and spending $350 to learn a scheduler would be a bad trade. You'll meet Airflow concepts in P9 using a local Docker Airflow for free.

**The one concept to get right: `.sync` vs fire-and-forget.**

```
arn:aws:states:::glue:startJobRun          ← starts the job, returns immediately. Next state runs NOW.
arn:aws:states:::glue:startJobRun.sync     ← starts the job and WAITS for it to finish.
```

Using the first when you meant the second is the single most common Step Functions bug, and it is invisible until the day the job gets slower: your gold job starts reading silver while silver is still being written. **`.sync` is what you want almost always.**

Not every API has a `.sync` version — `glue:startCrawler` doesn't. For those you build the pattern by hand: start it, `Wait`, `GetCrawler`, `Choice` on the state, loop. Phase 5 does exactly that, and building it once teaches you more about async APIs than any amount of reading.

### Configure in AWS

```json
{
  "Comment": "CityMove P1 batch pipeline",
  "StartAt": "SilverTrips",
  "States": {
    "SilverTrips": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Parameters": { "JobName": "citymove-silver-trips" },
      "Retry": [{ "ErrorEquals": ["Glue.ConcurrentRunsExceededException"],
                  "IntervalSeconds": 60, "MaxAttempts": 3, "BackoffRate": 2 }],
      "Catch": [{ "ErrorEquals": ["States.ALL"], "Next": "Alert", "ResultPath": "$.error" }],
      "Next": "GoldDailyZone"
    },
    "GoldDailyZone": { "...": "..." },
    "Alert": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sns:publish",
      "Parameters": {
        "TopicArn": "arn:aws:sns:eu-west-1:825100876987:citymove-p1-alerts",
        "Subject": "CityMove P1 pipeline FAILED",
        "Message.$": "States.JsonToString($)"
      },
      "Next": "Fail"
    },
    "Fail": { "Type": "Fail" }
  }
}
```

Two details worth noticing in that JSON, because they're the bits people get wrong:
- `Retry` lists a *specific* error. Retrying `States.ALL` retries your bugs, which wastes DPU-minutes and hides the problem. Retry only what is genuinely transient.
- `"Next": "Fail"` after the alert. Without it the state machine would send the email and then report **success**, which is worse than no alerting at all.

### Configure locally

**Step Functions Local** in Docker runs real ASL definitions offline, which is the cheap way to debug a state machine:
```bash
docker run -p 8083:8083 amazon/aws-stepfunctions-local
```
Service integrations are mocked, so it validates structure and flow, not behaviour. For a local Airflow comparison, `astro dev start` or the official docker-compose both work.

---

## 11. OLTP vs OLAP — and why CityMove uses neither a database nor a warehouse here

### What they are

| | **OLTP** | **OLAP** |
|---|---|---|
| Transactional processing | Analytical processing |
| Question | "what is customer 4471's balance?" | "what was revenue by zone by day last quarter?" |
| Rows touched | one, or a few | millions |
| Columns touched | all of them | a few |
| Write pattern | constant small writes | bulk loads |
| Normalisation | highly normalised (3NF) | denormalised (star schema) |
| Storage | **row**-oriented | **column**-oriented |
| Indexes | many, B-tree | few; zone maps, sort keys, statistics |
| Latency target | milliseconds | seconds to minutes |
| Concurrency | thousands of users | tens of analysts |
| AWS | RDS, Aurora, DynamoDB | Redshift, Athena, EMR |

### What each is truly used for, and the actual reason they differ

They differ because **row versus column storage is a physical trade-off you cannot have both ways.**

OLTP needs the whole row at once (`SELECT * WHERE id = 4471`), so storing the row contiguously means one disk read. OLAP needs one column across all rows (`sum(total_amount)`), so storing the column contiguously means one sequential read instead of touching every row. Optimise for one and you pessimise the other. Everything else — normalisation, indexing, concurrency — follows from that one choice.

This is why "just run analytics on the production database" fails. A `sum()` over 10 million rows in Postgres reads every row and every column, saturates the buffer cache, evicts the pages the application needs, and your checkout page gets slow. The full-table scan isn't the bug; using a row store for a column-store workload is.

### Where CityMove sits

P1 is pure OLAP: bulk monthly loads, aggregate queries over millions of rows, a handful of users. S3 + Parquet + Iceberg + Athena is the OLAP shape, and it's cheaper than a warehouse because you pay nothing when nobody's querying.

**You will build the OLTP side in P2**, where an RDS PostgreSQL instance plays CityMove's booking application, and the job is to get data out of it without hurting it. That's where you'll meet the real-world bridge between the two worlds:

- **Snapshot extraction** — `SELECT *` nightly. Simple, and it hammers the primary.
- **Read replica** — snapshot the replica instead. Still full-table, but harmless to the app.
- **CDC with DMS** — read the write-ahead log and stream only changes. The correct answer, and the most-tested item in DEA-C01 Domain 1.

And **HTAP** is the thing to know exists: Aurora zero-ETL to Redshift, which replicates OLTP writes into an OLAP engine automatically. DEA-C01 asks about it. It's P4.

### Configure in AWS / locally

Not applicable in P1 — nothing here is OLTP. Flagged now because the OLTP/OLAP distinction is the backbone of DEA-C01 Domain 2 and P2 assumes you have it straight.

---

## 12. Quick reference — the exam's favourite distinctions

| Question | Answer |
|---|---|
| Glue Catalog vs Lake Formation | metadata vs permissions over that metadata |
| Glue Crawler vs Glue ETL job | discovers and registers schema vs transforms data |
| Glue vs EMR | serverless, per-DPU-second vs managed clusters, cheaper at scale |
| Athena vs Redshift Spectrum | no cluster vs needs a Redshift cluster |
| Parquet vs Avro | columnar, for analytics vs row, for streaming/transport |
| Parquet vs ORC | near-equivalent; Parquet has wider ecosystem |
| Hive table vs Iceberg table | a prefix you hope is consistent vs a manifest that guarantees it |
| Iceberg vs Delta vs Hudi | engine-neutral + partition evolution vs Databricks-native vs upsert-optimised |
| Copy-on-write vs merge-on-read | slow write/fast read vs fast write/slow read |
| Hive-style vs hidden partitioning | caller must filter on the partition column vs engine derives it |
| S3 Standard-IA gotcha | 30-day minimum, 128 KB minimum object size |
| Athena pricing | $5/TB scanned, 10 MB minimum, **DDL and failed queries free — cancelled queries are billed for what they scanned** |
| Glue crawler pricing gotcha | $0.44/DPU-hour, and a crawler run has a **minimum billed duration** — a 40-second crawl is not a 40-second bill |
| Glue interactive session gotcha | **defaults to 5 DPU ≈ $2.20/hour, and bills while idle** |
| `startJobRun` vs `startJobRun.sync` | returns immediately vs waits for completion |
| Step Functions vs MWAA | ~free, serverless, AWS-native vs ~$350/mo, Python DAGs, portable |
| Glue Data Quality built on | **Deequ** |
| DQDL `with threshold` | the rule passes if N% of rows comply |
| `--number-of-workers 2` | one driver + one executor |
| One DPU | 4 vCPU + 16 GB |
| Broadcast join threshold | `spark.sql.autoBroadcastJoinThreshold`, 10 MB default |
| Iceberg time travel limit | bounded by `VACUUM` / snapshot retention |
| What makes a subnet public | a `0.0.0.0/0 → igw` route. Nothing else. *(from P0 — still the most-missed one)* |

---

*Next: `P1-PHASE-1-land-the-data.md`*
