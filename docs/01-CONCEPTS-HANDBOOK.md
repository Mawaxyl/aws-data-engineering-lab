# AWS Data Engineering — Concepts Handbook

Every service and concept from your list, in one place. Each entry follows the same shape:

> **What it is** → **What it's truly used for** (the job it does that nothing else does) → **Differences** (the comparison the exam will test) → **Configure in AWS** → **Configure locally**

Read this alongside the projects. Don't try to read it end-to-end in one sitting — read §1–4 before Project 1, then dip in as each service appears.

---

## 1. The mental model to hold everything together

Every data platform, on any cloud, is the same five layers. Every service you listed slots into exactly one of them. If you can place a service on this ladder in an exam question, you're most of the way to the answer.

```
5. CONSUME     QuickSight, Athena, Redshift, OpenSearch Dashboards, API Gateway
               ↑
4. SERVE       Redshift, DynamoDB, OpenSearch, RDS read replicas, Iceberg tables
               ↑
3. PROCESS     Glue ETL, EMR/Spark, Lambda, Flink (MSF), Athena CTAS, EMR on EKS
               ↑
2. STORE       S3 (raw/bronze → clean/silver → curated/gold), Glue Data Catalog, Iceberg
               ↑
1. INGEST      Kinesis Data Streams, Firehose, MSK, DMS, Glue crawlers/jobs, AppFlow, API GW
```

Cutting across all five, always:

- **Orchestrate** — Step Functions, EventBridge, MWAA (Airflow), Glue Workflows
- **Govern** — IAM, Lake Formation, KMS, Secrets Manager, Macie
- **Observe** — CloudWatch (metrics/logs/alarms), CloudTrail (who did what), SNS (tell a human)
- **Define** — CloudFormation / CDK / Terraform
- **Isolate** — VPC, subnets, route tables, security groups, endpoints

When you see an exam question, ask: *which layer is broken, and which cross-cutting concern is missing?* That reframing solves a surprising number of questions.

---

## 2. Foundational concepts

### 2.1 Batch processing

**What it is.** Collecting data over a bounded window (an hour, a day) and processing the whole set at once. The dataset has a known beginning and end.

**What it's truly used for.** Anything where *correctness and completeness matter more than latency*: financial close, daily revenue reporting, ML training sets, regulatory filings, backfills, reprocessing history after a bug. Batch is also dramatically cheaper per record — you amortise cluster startup and use large sequential reads.

**Differences.**

| | Batch | Streaming | Micro-batch |
|---|---|---|---|
| Data boundary | Bounded | Unbounded | Unbounded, chopped into small bounded chunks |
| Latency | Minutes → hours | Milliseconds → seconds | Seconds → minutes |
| Reprocessing | Easy — rerun the job | Hard — needs replayable log + state reset | Medium |
| Cost/record | Lowest | Highest | Middle |
| AWS example | Glue job, EMR Spark job | Flink on MSF, Lambda on KDS | Spark Structured Streaming, Firehose buffering |

The exam loves the phrase **"near real-time."** Translate it: 60 seconds to a few minutes → Firehose or micro-batch, *not* Flink. "Sub-second" → Flink or Lambda on Kinesis. "Daily/hourly report" → Glue/EMR batch.

**Configure in AWS.** A Glue job triggered by an EventBridge schedule, or a Step Functions state machine on a cron. Key settings: job bookmarks (to not reprocess), timeout, retries, worker count.

**Configure locally.** A PySpark script run with `spark-submit` against local Parquet files, scheduled by `cron` or a local Airflow in Docker:
```bash
docker run -d -p 8080:8080 apache/airflow:2.9.3 standalone
```

---

### 2.2 Stream processing

**What it is.** Processing records continuously as they arrive, with no defined end. The engine holds **state** (running counts, session windows, joins) between records.

**What it's truly used for.** Decisions that lose value with age: fraud detection, surge pricing, IoT alerting, live dashboards, personalisation, anomaly detection, real-time inventory.

**The four ideas that make streaming genuinely hard** (and are all exam topics):

1. **Event time vs processing time.** Event time is when the thing happened; processing time is when your system saw it. A phone in a tunnel sends a record 5 minutes late. If you window on processing time, it lands in the wrong bucket. Flink lets you window on event time.
2. **Watermarks.** The engine's declaration of "I believe I've seen everything up to time T." Records later than the watermark are *late data* — you drop them, side-output them, or allow lateness. A watermark is a bet: too aggressive and you drop good data; too lax and your results are always delayed.
3. **Windows.**
   - *Tumbling* — fixed, non-overlapping (every 5 min). "Trips per 5 minutes."
   - *Sliding/hopping* — fixed size, overlapping (5-min window every 1 min). "Rolling 5-min average, updated every minute."
   - *Session* — dynamic, closes after a gap of inactivity. "User browsing session."
4. **Delivery semantics.**
   - *At-most-once* — may lose data. Fire and forget.
   - *At-least-once* — never loses, may duplicate. **This is the AWS default almost everywhere** (Kinesis, Firehose, standard Kafka).
   - *Exactly-once* — no loss, no duplicates. Requires checkpointing + idempotent or transactional sinks. Flink gives you this within its own pipeline; end-to-end exactly-once also needs a sink that supports it (Kafka transactions, Iceberg commits).

**Configure in AWS.** Kinesis Data Streams or MSK for the log; Managed Service for Apache Flink or Lambda for the compute; Firehose for the "just land it in S3" path.

**Configure locally.**
```yaml
# docker-compose.yml — local streaming lab
services:
  kafka:
    image: bitnami/kafka:3.7
    environment:
      KAFKA_CFG_NODE_ID: 0
      KAFKA_CFG_PROCESS_ROLES: controller,broker
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_CFG_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: 0@kafka:9093
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: CONTROLLER
    ports: ["9092:9092"]
  flink-jobmanager:
    image: flink:1.19-scala_2.12
    command: jobmanager
    ports: ["8081:8081"]
    environment: { FLINK_PROPERTIES: "jobmanager.rpc.address: flink-jobmanager" }
  flink-taskmanager:
    image: flink:1.19-scala_2.12
    command: taskmanager
    depends_on: [flink-jobmanager]
    environment: { FLINK_PROPERTIES: "jobmanager.rpc.address: flink-jobmanager\ntaskmanager.numberOfTaskSlots: 4" }
```
`docker compose up -d`, then Flink UI at `localhost:8081`. This is where you should debug every Flink job before it ever touches AWS.

For Kinesis specifically, use **LocalStack**:
```bash
docker run -d -p 4566:4566 localstack/localstack
aws --endpoint-url=http://localhost:4566 kinesis create-stream --stream-name test --shard-count 1
```

---

### 2.3 OLTP vs OLAP

**What they are.** Two opposite optimisation targets for a database.

**OLTP (Online Transaction Processing)** — the system that *runs* the business. Many small, concurrent reads and writes of individual rows. "Insert this order." "Update this customer's address."

**OLAP (Online Analytical Processing)** — the system that *understands* the business. Few large scans aggregating millions of rows across few columns. "Revenue by category by month for two years."

**Differences — memorise this table.**

| | OLTP | OLAP |
|---|---|---|
| Access pattern | Point lookups, single-row writes | Full/partial scans, aggregations |
| Storage layout | **Row-oriented** | **Columnar** |
| Normalisation | Highly normalised (3NF) — avoid update anomalies | Denormalised — star/snowflake schema, avoid joins |
| Indexes | Many B-tree indexes | Few; uses zone maps, sort keys, partition pruning, min/max stats |
| Concurrency | Thousands of users | Tens to hundreds |
| Query latency | Single-digit ms | Seconds to minutes |
| Data volume | GB–TB | TB–PB |
| AWS services | RDS, Aurora, DynamoDB | Redshift, Athena, EMR/Spark, OpenSearch (search-analytics) |

**Why columnar wins for OLAP — the thing to actually understand.** If a table has 200 columns and your query touches 3, a row store reads all 200 columns off disk because rows are stored contiguously. A column store reads only 3 files. Then, because every value in a column file has the same type and similar values, compression is 5–10× better (run-length, dictionary, delta encoding). Combined, that's often a 50× I/O reduction. That's the entire reason Parquet, ORC, Redshift and Athena exist.

**HTAP / the modern middle ground.** Aurora zero-ETL to Redshift, and Redshift federated queries, blur the line. If an exam question says "analytics on operational data without building a pipeline," think **zero-ETL integration**.

**Configure locally.** Run both and compare:
```bash
docker run -d -e POSTGRES_PASSWORD=pw -p 5432:5432 postgres:16     # OLTP
pip install duckdb                                                  # OLAP
```
Load the same 1M-row CSV into each and run `SELECT category, SUM(price) ... GROUP BY category`. Time both. The gap is the lesson.

---

### 2.4 Data lake vs data warehouse vs lakehouse

- **Data warehouse** (Redshift): schema-on-write, curated, fast, expensive per TB, structured only.
- **Data lake** (S3 + Glue Catalog): schema-on-read, cheap, any format, but no transactions — and it degrades into a "data swamp" without governance.
- **Lakehouse** (S3 + **Iceberg** + Glue Catalog + Athena/Spark/Redshift Spectrum): lake economics with warehouse guarantees. ACID transactions, schema evolution, time travel, on open formats you own.

This progression is the story of the last decade of data engineering, and it's the story your Project 1 blog post should tell.

---

### 2.5 Medallion architecture (bronze/silver/gold)

The zone layout you'll use in every project:

| Zone | Also called | Content | Format | Who reads it |
|---|---|---|---|---|
| **Bronze** | raw, landing | Exact copy of source, immutable, append-only, partitioned by ingest date | Source format (CSV/JSON) or Parquet | Only pipelines |
| **Silver** | clean, conformed | Deduplicated, typed, validated, PII handled, conformed keys | Parquet / Iceberg | Analysts, data scientists |
| **Gold** | curated, marts | Business aggregates, star schemas, KPIs | Iceberg / Redshift tables | BI, executives |

**Why bronze must be immutable:** it's your ability to reprocess. If you find a bug in your silver logic in six months, bronze lets you rebuild everything. If you overwrote bronze, that history is gone forever. This is the single most important architectural habit in data engineering.

S3 layout you'll use:
```
s3://nilecart-lake-<acct>/bronze/olist/orders/ingest_date=2026-08-15/*.parquet
s3://nilecart-lake-<acct>/silver/orders/                       (Iceberg)
s3://nilecart-lake-<acct>/gold/fact_order_items/               (Iceberg)
```

---

## 3. Storage and data stores

### 3.1 Amazon S3

**What it is.** Object storage. Not a filesystem — a flat key–value store where the "key" is a string that happens to contain slashes. There are no real directories; `bronze/orders/x.parquet` is one key. 11 nines of durability, effectively unlimited scale.

**What it's truly used for.** The single source of truth for a data lake. It decouples storage from compute — which is the whole reason cloud data platforms beat Hadoop. Ten engines (Athena, Spark, Redshift Spectrum, Flink, Trino) can read the same bytes without copying them.

**Key mechanics for the exam:**

- **Storage classes.** Standard → Intelligent-Tiering → Standard-IA → One Zone-IA → Glacier Instant Retrieval → Glacier Flexible → Glacier Deep Archive. When a question says "unpredictable or unknown access patterns," the answer is **Intelligent-Tiering**. When it says "must be retrievable in milliseconds but rarely accessed," it's **Glacier Instant Retrieval**.
- **Lifecycle policies** move objects between classes on age. Note the minimum-duration charges (IA = 30 days, Glacier = 90/180) — transitioning too early costs *more*.
- **Consistency:** S3 is now strongly read-after-write consistent for all operations. Old blogs saying "eventually consistent" are wrong and this shows up as a distractor.
- **Encryption:** SSE-S3 (AES-256, AWS-managed), **SSE-KMS** (your key, auditable in CloudTrail, supports key policies — this is the answer for "must control and audit key usage"), SSE-C (you send the key), client-side. Enable **S3 Bucket Keys** with SSE-KMS to cut KMS request costs by up to 99%.
- **Versioning + MFA Delete + Object Lock** for immutability/compliance (WORM). "Regulatory requirement that data cannot be deleted for 7 years" → **Object Lock in Compliance mode**.
- **Access:** bucket policies (resource-based) vs IAM policies (identity-based) vs ACLs (legacy — disable them via Object Ownership = Bucket owner enforced). **Block Public Access** on by default, always.
- **Performance:** 5,500 GET and 3,500 PUT requests/sec *per partitioned prefix*. Randomising or diversifying prefixes spreads load. Multipart upload for >100MB. S3 Transfer Acceleration for cross-continent uploads.
- **Cost traps:** requests cost money at scale (the small-file problem), cross-region transfer costs money, and **incomplete multipart uploads sit there billing you forever** — always add a lifecycle rule to abort them after 7 days.

**Configure in AWS (CLI):**
```bash
ACCT=$(aws sts get-caller-identity --query Account --output text)
BUCKET=nilecart-lake-$ACCT
aws s3api create-bucket --bucket $BUCKET --region us-east-1
aws s3api put-public-access-block --bucket $BUCKET \
  --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-versioning --bucket $BUCKET --versioning-configuration Status=Enabled
aws s3api put-bucket-encryption --bucket $BUCKET --server-side-encryption-configuration '{
  "Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"aws:kms"},"BucketKeyEnabled":true}]}'
aws s3api put-bucket-lifecycle-configuration --bucket $BUCKET --lifecycle-configuration '{
  "Rules":[
    {"ID":"abort-mpu","Status":"Enabled","Filter":{},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":7}},
    {"ID":"expire-bronze","Status":"Enabled","Filter":{"Prefix":"bronze/"},"Expiration":{"Days":90}}
  ]}'
```

**Configure locally.** **MinIO** is S3-API-compatible and the right local stand-in:
```bash
docker run -d -p 9000:9000 -p 9001:9001 \
  -e MINIO_ROOT_USER=admin -e MINIO_ROOT_PASSWORD=password123 \
  quay.io/minio/minio server /data --console-address ":9001"
aws --endpoint-url http://localhost:9000 s3 mb s3://bronze
```
Spark reads it with `s3a://` after setting `fs.s3a.endpoint=http://localhost:9000` and `fs.s3a.path.style.access=true`.

---

### 3.2 Amazon RDS (and Aurora)

**What it is.** Managed relational database — AWS runs the OS, patching, backups, failover, replication. Engines: PostgreSQL, MySQL, MariaDB, Oracle, SQL Server, and **Aurora** (AWS's own reimplementation of the Postgres/MySQL storage layer).

**What it's truly used for in a data-engineering context.** RDS is almost always the **source system** — the OLTP database that runs the app, from which you extract data. You rarely build analytics *on* it (that's what OLAP is for), but you constantly *read from* it via DMS, Glue JDBC connections, or CDC.

**Differences that matter:**

| | RDS (standard) | Aurora | Aurora Serverless v2 |
|---|---|---|---|
| Storage | EBS volume, fixed size you provision | Distributed, 6 copies across 3 AZs, auto-grows to 128TB | Same as Aurora |
| Read replicas | Up to 5, async, own storage | Up to 15, share storage, ~ms lag | Same |
| Failover | 60–120s (Multi-AZ) | <30s | <30s |
| Scaling | Manual instance resize | Manual, plus auto-scaling replicas | **Automatic capacity in 0.5 ACU steps** |
| Cost | Cheaper at steady low load | ~20% more per instance-hour | Best for spiky/intermittent |

- **Multi-AZ ≠ read replica.** Multi-AZ is a *standby for availability* (you cannot read from it in standard RDS). A read replica is for *scaling reads* and is not automatically a failover target. The exam tests this constantly. Multi-AZ **DB cluster** deployments (newer, 3 instances) do give readable standbys.
- **Backups:** automated backups + point-in-time recovery within the retention window (up to 35 days); manual snapshots live until you delete them.
- **Zero-ETL:** Aurora → Redshift replication with no pipeline. If a question wants near-real-time analytics on OLTP data with minimal operational overhead, that's the answer.

**Configure in AWS:**
```bash
aws rds create-db-instance \
  --db-instance-identifier nilecart-oltp \
  --db-instance-class db.t4g.micro \
  --engine postgres --engine-version 16.3 \
  --master-username postgres \
  --manage-master-user-password \
  --allocated-storage 20 --storage-encrypted \
  --db-subnet-group-name nilecart-db-subnets \
  --vpc-security-group-ids sg-xxxx \
  --backup-retention-period 1 --no-publicly-accessible
```
`--manage-master-user-password` puts the password in **Secrets Manager** with rotation — do this instead of `--master-user-password`. It's both best practice and an exam answer.

**Configure locally:**
```bash
docker run -d --name pg -e POSTGRES_PASSWORD=pw -p 5432:5432 postgres:16
psql -h localhost -U postgres -c "CREATE DATABASE nilecart;"
```
For CDC practice you must enable logical replication:
```bash
docker run -d --name pg -e POSTGRES_PASSWORD=pw -p 5432:5432 postgres:16 \
  -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4
```

---

### 3.3 Amazon Redshift

**What it is.** A petabyte-scale columnar MPP (massively parallel processing) data warehouse. A leader node parses and plans; compute nodes each hold a slice of the data and execute in parallel.

**What it's truly used for.** The high-concurrency, low-latency serving layer for BI. When 200 analysts hit dashboards all day and Athena's per-query scan cost and cold start stop making sense, you move the gold layer into Redshift.

**Architecture terms you must know:**
- **Leader node** — client endpoint, query planning, aggregating results. Free.
- **Compute nodes** — do the work. RA3 (managed storage, scale compute and storage independently — the modern default) vs DC2 (local SSD, legacy).
- **Slices** — each compute node is divided into slices; each slice gets a portion of every table. Parallelism = number of slices.
- **Redshift Serverless** — no cluster to manage, billed in **RPUs** per second with auto-pause. Use this for learning.

**The three tuning levers (heavily examined):**

1. **Distribution style** — how rows are spread across slices.
   - `KEY` — rows with the same key value land on the same slice. Use on the join column of your big fact table + its biggest dimension, so joins are local (no network shuffle).
   - `ALL` — full copy of the table on every node. Use for small dimension tables (<~3M rows). Eliminates redistribution entirely.
   - `EVEN` — round-robin. Default when there's no clear join key.
   - `AUTO` — Redshift decides and changes as the table grows. Fine default.
2. **Sort key** — the physical order of rows on disk. Redshift stores min/max **zone maps** per 1MB block, so a sorted column lets it skip blocks entirely. Sort on what you filter by (usually a date). Compound (prefix-ordered, best when you always filter on the first column) vs interleaved (equal weight to several columns, expensive to maintain — rarely the right answer).
3. **Compression / encoding** — `COPY` with `COMPUPDATE ON` or run `ANALYZE COMPRESSION`. AZ64 is the modern general-purpose encoding.

**Other things the exam wants:**
- **`COPY` from S3 is the only sane way to load bulk data.** Single-row `INSERT`s into Redshift are pathologically slow. Split your source into files that are a multiple of the slice count so all slices work.
- **`UNLOAD`** writes query results back to S3 (in Parquet if you ask).
- **Redshift Spectrum** queries S3 external tables (via Glue Catalog) without loading them — join warehouse tables to lake tables.
- **WLM / Concurrency Scaling** — queue management; concurrency scaling spins up transient clusters for read bursts.
- **VACUUM / ANALYZE** — reclaim space and update stats after big deletes/loads (largely automatic now, but know why).
- **Materialized views** with auto-refresh for repeated aggregates.
- **Data sharing** — share live data with another Redshift cluster/account with no copy.

**Configure in AWS (Serverless, the cheap way):**
```bash
aws redshift-serverless create-namespace --namespace-name nilecart-ns \
  --admin-username admin --manage-admin-password \
  --iam-roles arn:aws:iam::$ACCT:role/RedshiftS3Role
aws redshift-serverless create-workgroup --workgroup-name nilecart-wg \
  --namespace-name nilecart-ns --base-capacity 8 --publicly-accessible
# and to stop paying:
aws redshift-serverless delete-workgroup --workgroup-name nilecart-wg
```

**Configure locally.** There's no Redshift emulator, but Redshift is Postgres-derived and its query surface is close enough for practice. Use **DuckDB** to learn columnar/MPP thinking, and Postgres to learn the SQL dialect. For dist/sort keys specifically, you must use real Redshift Serverless — budget one short session for it.

---

### 3.4 ACID

**What it is.** Four guarantees a transactional system makes:

- **Atomicity** — all of a transaction happens, or none of it. No half-written batch.
- **Consistency** — the database moves from one valid state to another; constraints hold.
- **Isolation** — concurrent transactions don't see each other's partial work. Levels: Read Uncommitted → Read Committed → Repeatable Read → Serializable.
- **Durability** — once committed, it survives a crash.

**Why a data engineer cares.** Plain S3 + Parquet has *none* of these. If a Spark job writing 400 files dies at file 250, readers see a half-written dataset and no way to roll back. If a job overwrites a partition while Athena is scanning it, the query returns garbage. If GDPR requires you to delete one customer's rows, you have to rewrite entire files by hand.

**Table formats — Iceberg, Delta Lake, Hudi — exist to put ACID on top of object storage.** They do it with a metadata layer: writers create new data files and then *atomically swap a metadata pointer*. Readers always see a consistent snapshot. That single atomic pointer swap is the whole trick.

**On the exam:** "concurrent readers and writers on the data lake," "row-level updates/deletes on S3," "GDPR right-to-be-forgotten in the lake," "roll back a bad load" → **Iceberg** (or Delta/Hudi, but AWS pushes Iceberg and now offers **S3 Tables**, managed Iceberg buckets with automatic compaction).

---

### 3.5 Apache Iceberg

**What it is.** An open table format. Not a file format (that's still Parquet underneath) and not an engine. It's a specification for metadata that turns a pile of Parquet files in S3 into a real table.

**How it works — the layer cake:**
```
Catalog (Glue Data Catalog)  →  points to the current metadata file
  metadata.json               →  schema, partition spec, snapshot list
    manifest list             →  the snapshot: which manifests belong to it
      manifest files          →  which data files, with per-column min/max stats
        data files (.parquet) →  the actual rows
```
A commit writes new data files, writes a new metadata.json, then does one atomic compare-and-swap on the catalog pointer. Optimistic concurrency: if someone else committed first, you retry.

**What it's truly used for.**
- **ACID transactions** on S3 — safe concurrent writes.
- **Row-level `UPDATE` / `DELETE` / `MERGE INTO`** — upserts and GDPR deletes without rewriting the world.
- **Schema evolution that actually works.** Iceberg tracks columns by a stable **field ID**, not by name or position. So you can rename, reorder, add and drop columns without breaking old files. (Hive tracks by position — rename a column and your data silently corrupts. This is a real difference to put in a blog post.)
- **Hidden partitioning.** You declare `PARTITIONED BY (days(order_ts))` and users just write `WHERE order_ts > '2026-01-01'` — Iceberg prunes automatically. No `WHERE dt='2026-01-01'` string gymnastics, and no full scan when someone forgets the partition column.
- **Partition evolution.** Change from daily to hourly partitioning without rewriting history. Hive cannot do this at all.
- **Time travel and rollback.** `FOR TIMESTAMP AS OF` / `FOR VERSION AS OF`. Bad load at 2am? Roll back to the previous snapshot.

**Differences:**

| | Hive tables | Iceberg | Delta Lake | Hudi |
|---|---|---|---|---|
| ACID | No | Yes | Yes | Yes |
| Row-level updates | No | Yes | Yes | Yes (its specialty) |
| Schema evolution | Fragile (positional) | Robust (field IDs) | Good | Good |
| Partition evolution | No | **Yes** | No | No |
| Hidden partitioning | No | **Yes** | No | No |
| File listing | S3 `LIST` per partition — slow at scale | Manifest files — no listing | Transaction log | Timeline |
| AWS support | Everywhere | Athena, Glue, EMR, Redshift, S3 Tables | EMR, Glue, Athena (read) | EMR, Glue, Athena |

**Configure in AWS (Athena — the easiest entry point):**
```sql
CREATE TABLE silver.orders (
  order_id string,
  customer_id string,
  order_status string,
  order_purchase_ts timestamp,
  price double
)
PARTITIONED BY (day(order_purchase_ts))
LOCATION 's3://nilecart-lake-123456789012/silver/orders/'
TBLPROPERTIES (
  'table_type'='ICEBERG',
  'format'='parquet',
  'write_compression'='snappy',
  'optimize_rewrite_delete_file_threshold'='10'
);

MERGE INTO silver.orders t
USING bronze_staging.orders s
ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET order_status = s.order_status, price = s.price
WHEN NOT MATCHED THEN INSERT VALUES (s.order_id, s.customer_id, s.order_status, s.order_purchase_ts, s.price);

-- maintenance (critical, and a great blog topic)
OPTIMIZE silver.orders REWRITE DATA USING BIN_PACK;   -- compacts small files
VACUUM silver.orders;                                  -- expires old snapshots/orphans

-- time travel
SELECT * FROM silver.orders FOR TIMESTAMP AS OF (current_timestamp - interval '1' day);
SELECT * FROM "silver"."orders$history";               -- metadata tables
SELECT * FROM "silver"."orders$snapshots";
```

**In PySpark (Glue or EMR):**
```python
spark = (SparkSession.builder
  .config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
  .config("spark.sql.catalog.glue","org.apache.iceberg.spark.SparkCatalog")
  .config("spark.sql.catalog.glue.catalog-impl","org.apache.iceberg.aws.glue.GlueCatalog")
  .config("spark.sql.catalog.glue.warehouse","s3://nilecart-lake-123456789012/silver/")
  .config("spark.sql.catalog.glue.io-impl","org.apache.iceberg.aws.s3.S3FileIO")
  .getOrCreate())

df.writeTo("glue.silver.orders").partitionedBy(days("order_purchase_ts")).createOrReplace()
```

**Configure locally.** Iceberg runs perfectly on your laptop with a Hadoop catalog — do all your Iceberg learning here for free:
```bash
pyspark --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.local.type=hadoop \
  --conf spark.sql.catalog.local.warehouse=$PWD/warehouse
```
Then `spark.sql("CREATE TABLE local.db.orders ...")` and inspect `warehouse/db/orders/metadata/` with your own eyes. **Do this.** Opening the metadata.json and manifest files is the moment Iceberg stops being magic.

DuckDB also reads Iceberg: `INSTALL iceberg; LOAD iceberg;`

---

### 3.6 Partitioning

**What it is.** Physically organising data into subdirectories (or, in Iceberg, logical partition specs) by column value, so a query can skip reading data it doesn't need. This is called **partition pruning**.

**What it's truly used for.** It is the single biggest lever on both query speed and Athena cost. Athena charges per TB scanned; partitioning is how you scan 2GB instead of 2TB.

**Hive-style layout (what Glue crawlers expect):**
```
s3://bucket/orders/year=2026/month=08/day=15/part-0000.parquet
```
The `key=value` naming is what makes the column appear in the table.

**Choosing partition columns — the rules:**
- Partition on what you **filter** by, almost always a date.
- Target **128MB–1GB per partition file**. This is the number to remember.
- **Over-partitioning is a real and common failure.** Partitioning by `user_id` gives you 2 million directories with 4KB files each. Metadata operations dominate, S3 `LIST` calls explode, and queries get *slower*. Symptom: "my Athena query is slow and I have millions of tiny files" → the answer is compaction and coarser partitions.
- Rule of thumb: keep partition count in the thousands, not millions.
- For high-cardinality columns use **bucketing** (hash into a fixed number of buckets) instead of partitioning.

**Related exam mechanics:**
- **Partition projection** (Athena) — for time-based tables, tell Athena the partition pattern mathematically instead of storing partitions in the catalog. Eliminates `MSCK REPAIR` and catalog lookups entirely. Answer to "table has hundreds of thousands of partitions and query planning is slow."
- **`MSCK REPAIR TABLE`** — scans S3 and adds discovered partitions. Slow on large tables; prefer `ALTER TABLE ADD PARTITION` or projection.
- **Glue partition indexes** — speed up `GetPartitions` on tables with many partitions.

**Locally:**
```python
df.write.partitionBy("year","month","day").mode("overwrite").parquet("out/")
# then inspect: find out/ -type d | head
```

---

### 3.7 Indexing

**What it is.** A separate data structure that lets you find rows without scanning everything.

**The key insight for data engineering: analytical systems mostly don't use indexes.** They use *data skipping* instead. Know which mechanism belongs to which system:

| System | Mechanism | How it works |
|---|---|---|
| RDS/Aurora (OLTP) | **B-tree index** | Balanced tree, O(log n) point lookup. Also hash, GiST, GIN (Postgres), full-text |
| DynamoDB | **LSI / GSI** | Local Secondary Index (same partition key, different sort key, strongly consistent); Global Secondary Index (any key, own capacity, eventually consistent) |
| Redshift | **Sort keys + zone maps** | Min/max per 1MB block → skip blocks. No traditional indexes at all |
| Parquet | **Row-group statistics + column indexes** | Min/max per row group → predicate pushdown skips row groups |
| Iceberg | **Manifest-level column stats + partition metadata** | Skips whole *files* before opening them |
| OpenSearch | **Inverted index** | Term → list of document IDs. This is what makes full-text search fast |
| Hive/Glue | **Partition index** | Speeds up partition metadata retrieval |

**Trade-off to state in an exam or interview:** every index speeds reads and slows writes (each write must update every index) and costs storage. OLTP accepts that trade; OLAP refuses it and uses cheap statistics instead.

**Practise locally:**
```sql
-- Postgres
EXPLAIN ANALYZE SELECT * FROM orders WHERE customer_id = 'abc';  -- Seq Scan
CREATE INDEX idx_orders_customer ON orders(customer_id);
EXPLAIN ANALYZE SELECT * FROM orders WHERE customer_id = 'abc';  -- Index Scan
```
Seeing the plan change from `Seq Scan` to `Index Scan` — and the timing drop — is worth more than reading ten pages about it.

---

## 4. Networking and isolation

### 4.1 VPC (Virtual Private Cloud)

**What it is.** Your own logically isolated network inside AWS, defined by a CIDR block (e.g. `10.0.0.0/16` = 65,536 addresses). Nothing gets in or out unless you say so.

**What it's truly used for in data engineering.** Three things: (1) putting RDS, Redshift, MSK, OpenSearch and EMR somewhere not on the public internet; (2) letting Glue/Lambda reach those private resources; (3) keeping S3 traffic off the internet (and off your NAT bill) with endpoints.

**Anatomy:**
- **CIDR block** — the address range. Pick `10.0.0.0/16` and never think about it again.
- **Subnets** — a slice of the CIDR, pinned to **one Availability Zone**. A subnet cannot span AZs.
- **Public subnet** — has a route to an **Internet Gateway (IGW)**.
- **Private subnet** — no IGW route. Reaches the internet only via a **NAT Gateway** sitting in a public subnet (outbound only).
- **Internet Gateway** — horizontally scaled, free, allows in+out.
- **NAT Gateway** — outbound only, **~$0.045/hr + data processing ≈ $32+/month**. This is the most common surprise bill for learners. Delete it when you're done, or avoid it with endpoints.

**The standard data-platform layout you'll build:**
```
VPC 10.0.0.0/16
├── Public  10.0.1.0/24  (us-east-1a)   ← IGW route, NAT GW lives here
├── Public  10.0.2.0/24  (us-east-1b)
├── Private 10.0.11.0/24 (us-east-1a)   ← Glue, Lambda, EMR, MSK
├── Private 10.0.12.0/24 (us-east-1b)
├── Data    10.0.21.0/24 (us-east-1a)   ← RDS, Redshift (no internet route at all)
└── Data    10.0.22.0/24 (us-east-1b)
```

**Configure locally.** You can't run a VPC locally, but you can reason about it: `docker network create --subnet 172.20.0.0/16 mynet` gives you the same mental model of isolated networks and per-container addressing.

---

### 4.2 Route tables

**What they are.** A set of rules attached to a subnet saying "traffic for destination X goes to target Y." Longest-prefix match wins.

**What they're truly used for.** They are *the* thing that makes a subnet public or private. There is no "public" checkbox — a subnet is public if and only if its route table has `0.0.0.0/0 → igw-xxxx`.

**Reading one:**

| Destination | Target | Meaning |
|---|---|---|
| `10.0.0.0/16` | `local` | Traffic inside the VPC. Always present, cannot be removed |
| `0.0.0.0/0` | `igw-abc` | Everything else → internet. **This makes the subnet public** |
| `0.0.0.0/0` | `nat-abc` | Everything else → NAT. Private subnet with outbound access |
| `pl-63a5400a` | `vpce-abc` | S3 prefix list → **Gateway endpoint**. Free, keeps S3 traffic private |

**The #1 troubleshooting scenario on the exam:** "My Glue job in a private subnet can't reach S3 / times out." Cause: no S3 gateway endpoint and no NAT. Fix: add the S3 gateway endpoint to that subnet's route table. Free, and the correct answer nearly every time.

---

### 4.3 Availability Zones (AZs) and Regions

**What they are.** A **Region** (`us-east-1`) is a geographic area. An **AZ** (`us-east-1a`) is one or more discrete data centres inside it with independent power, cooling and networking, connected to other AZs by low-latency (<2ms), high-bandwidth private fibre.

**What they're truly used for.** AZs are the unit of *fault isolation*. Spreading across AZs survives a data-centre failure; spreading across Regions survives a regional failure (and serves distant users).

**How each service uses AZs:**
- **S3** — automatically replicates across ≥3 AZs. Nothing to configure (except One Zone-IA, which deliberately doesn't).
- **RDS Multi-AZ** — synchronous standby in another AZ, automatic failover.
- **Redshift** — a provisioned cluster is single-AZ (use relocation / Multi-AZ RA3 for HA); Serverless handles it.
- **MSK** — you choose 2 or 3 AZs; replication factor should equal AZ count so a broker loss doesn't lose data.
- **OpenSearch** — Multi-AZ with standby, plus dedicated master nodes in 3 AZs.
- **EMR** — a cluster lives in **one** AZ (nodes must be close for shuffle performance). This is a legitimate design trade-off, not an oversight.

**Gotcha:** AZ names are randomised per account. Your `us-east-1a` is not my `us-east-1a`. Use **AZ IDs** (`use1-az1`) when it matters across accounts.

---

### 4.4 Security groups, NACLs, and VPC endpoints

**Security group** — stateful virtual firewall on an ENI (instance/RDS/Lambda). Allow rules only; return traffic is automatically permitted. You can reference *another security group* as a source — this is the clean pattern: `rds-sg` allows port 5432 from `glue-sg`, no IP addresses anywhere.

**NACL** — stateless firewall on a **subnet**. Allow *and* deny rules, evaluated by rule number, and you must write both inbound and outbound rules because it doesn't remember connections. Use it only for coarse blocks (e.g. blacklist an IP range).

| | Security Group | NACL |
|---|---|---|
| Level | ENI / instance | Subnet |
| State | Stateful | Stateless |
| Rules | Allow only | Allow + Deny |
| Evaluation | All rules | In number order, first match wins |
| Default | Deny all in, allow all out | Allow all both ways |

**VPC endpoints** — reach AWS services privately, without an IGW or NAT.
- **Gateway endpoint** — S3 and DynamoDB only. Works via a route-table entry. **Free.** Always add these.
- **Interface endpoint (PrivateLink)** — an ENI with a private IP in your subnet, for almost every other service (Glue, Kinesis, Secrets Manager, KMS, CloudWatch Logs, STS…). ~$0.01/hr each plus data. Costs money, so add only what you need.

**Exam framing:** "data must never traverse the public internet" → VPC endpoints (+ an endpoint policy, + a bucket policy with `aws:SourceVpce` condition).

```bash
aws ec2 create-vpc-endpoint --vpc-id vpc-xxx \
  --service-name com.amazonaws.us-east-1.s3 \
  --route-table-ids rtb-private-a rtb-private-b   # gateway, free
```

---

## 5. Processing and query engines

### 5.1 Amazon Athena

**What it is.** Serverless interactive SQL over data in S3, built on **Trino/Presto**. No infrastructure. You pay **$5 per TB scanned** (Athena engine v3), with a 10MB minimum per query.

**What it's truly used for.** Ad-hoc exploration of the lake, one-off analysis, powering QuickSight dashboards over S3, and — underrated — running `CTAS` and `INSERT INTO` as a lightweight ETL engine so you don't need Spark for simple transforms.

**Differences.**

| | Athena | Redshift | EMR/Spark |
|---|---|---|---|
| Model | Serverless, per-query | Cluster (or serverless RPUs) | Cluster/serverless jobs |
| Best for | Ad-hoc, infrequent, unpredictable | High concurrency BI, sub-second dashboards | Complex transforms, ML, non-SQL, huge shuffles |
| Cost model | Per TB scanned | Per hour / per RPU-second | Per hour / per vCPU-second |
| Startup | Instant | Always on (or seconds for serverless) | Seconds to minutes |
| When it's wrong | 200 analysts hammering it all day | Occasional queries on cold data | Simple SQL aggregation |

**Cutting your Athena bill by 90% — the four moves, in order of impact:**
1. **Convert CSV/JSON to Parquet.** Typically 30–90% less scanned, immediately.
2. **Partition** and always filter on the partition column.
3. **`SELECT` only the columns you need.** `SELECT *` defeats columnar storage entirely.
4. **Compress** (Snappy for speed, ZSTD for ratio) and **compact small files**.

Also: use `LIMIT` for exploration (note it doesn't always reduce scan), set **workgroup data-scan limits** as a hard guardrail, and use **`approx_distinct()`** instead of `COUNT(DISTINCT)` when approximate is fine.

**Key features to know:**
- **CTAS** — `CREATE TABLE ... AS SELECT` with `format='PARQUET'`, `partitioned_by`, `bucketed_by`. Your cheapest ETL tool.
- **`INSERT INTO`** — incremental appends.
- **Workgroups** — separate query isolation, cost limits, result locations, and per-team CloudWatch metrics.
- **Federated queries** — Lambda-based connectors to RDS, DynamoDB, DocumentDB, Redshift, CloudWatch Logs. Join lake data to operational data without moving it.
- **Athena for Spark** — PySpark notebooks in Athena, serverless.
- **Query result reuse** — cache results up to 7 days; free re-reads.

```bash
aws athena start-query-execution \
  --query-string "SELECT order_status, count(*) FROM silver.orders GROUP BY 1" \
  --work-group nilecart-wg \
  --result-configuration OutputLocation=s3://nilecart-lake-$ACCT/athena-results/
```

**Configure locally.** Athena *is* Trino. Run the real thing:
```bash
docker run -d -p 8080:8080 --name trino trinodb/trino:latest
docker exec -it trino trino
```
Or, faster for a laptop, **DuckDB** — it reads Parquet from local disk and from S3, with near-identical SQL:
```sql
SELECT order_status, count(*) FROM read_parquet('silver/orders/**/*.parquet') GROUP BY 1;
```
Develop and debug queries in DuckDB (free, instant), then run the final version in Athena. This habit alone will save you most of your Athena bill.

---

### 5.2 AWS Glue

**What it is.** Not one service — a family. Know which is which, because the exam distinguishes them:

- **Glue Data Catalog** — a managed Hive metastore. Databases, tables, schemas, partitions, and where the data lives. Athena, Redshift Spectrum, EMR and Flink all read it. **This is the most important piece**: it's the shared vocabulary of your whole lake.
- **Glue Crawlers** — scan S3 (or JDBC sources), infer schema and partitions, and populate the Catalog. Great for discovery; risky for production, because a crawler can *change your schema* unexpectedly. In production, prefer explicitly-defined tables.
- **Glue ETL jobs** — serverless Spark (PySpark or Scala), or Python shell for small non-Spark scripts, or Ray for Python-native scale.
- **Glue Studio** — visual, drag-and-drop job builder that generates the code.
- **Glue DataBrew** — no-code data prep for analysts (250+ built-in transforms). Answer to "business users need to clean data without writing code."
- **Glue Data Quality** — rules (DQDL) evaluated on your data, **built on Deequ**. Answer to "validate data quality with minimal custom code."
- **Glue Schema Registry** — Avro/JSON/Protobuf schemas with compatibility enforcement for Kinesis/MSK/Flink producers.
- **Glue Workflows / Triggers** — light orchestration inside Glue.

**What it's truly used for.** Glue is the default answer whenever a question says "serverless ETL with minimal operational overhead." EMR is the answer when it says "fine-grained control," "specific Spark/Hadoop versions," "Hive/HBase/Presto ecosystem," or "long-running cluster / cost optimisation with Spot."

**Concepts inside a Glue job:**
- **DPU (Data Processing Unit)** = 4 vCPU + 16GB. Worker types: `G.1X` (1 DPU, default, most jobs), `G.2X` (2 DPU, memory-heavy), `G.4X`/`G.8X` (very large), `G.025X` (streaming, tiny).
- **DynamicFrame vs DataFrame.** A DynamicFrame is Glue's schema-flexible wrapper — it handles *choice types* (a column that's sometimes int, sometimes string) via `ResolveChoice`, and can `Relationalize` nested JSON into flat tables. A Spark DataFrame requires one fixed schema. Convert freely: `dyf.toDF()` / `DynamicFrame.fromDF(df, glueContext, "name")`. **Use DynamicFrame for messy ingestion, DataFrame for everything else** (better optimiser, more functions).
- **Job bookmarks** — Glue remembers what it already processed (by file timestamp or JDBC key) so reruns are incremental. Essential and heavily examined. States: enable / disable / pause. If a rerun processes everything again, bookmarks are off.
- **Flex execution** — up to 34% cheaper on non-urgent jobs, using spare capacity.
- **Auto Scaling** — set max workers, Glue adds/removes them per stage.

**A real Glue job skeleton:**
```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "TARGET_TABLE"])
sc = SparkContext(); glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext); job.init(args["JOB_NAME"], args)

dyf = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [args["SOURCE_PATH"]], "recurse": True},
    format="csv", format_options={"withHeader": True},
    transformation_ctx="src",           # <-- required for job bookmarks to work
)
dyf = ResolveChoice.apply(dyf, choice="make_struct")

df = (dyf.toDF()
      .withColumn("order_purchase_ts", F.to_timestamp("order_purchase_timestamp"))
      .withColumn("price", F.col("price").cast("double"))
      .dropDuplicates(["order_id"])
      .filter(F.col("order_id").isNotNull()))

df.writeTo(f"glue_catalog.{args['TARGET_TABLE']}").append()
job.commit()   # <-- commits the bookmark; forget this and bookmarks never advance
```

**Job parameters you should always set** (in the console or CFN):
```
--datalake-formats            iceberg
--enable-job-insights         true
--enable-metrics              true
--enable-continuous-cloudwatch-log  true
--job-bookmark-option         job-bookmark-enable
--conf  spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
```

**Configure locally.** AWS publishes a Glue container image with the exact libraries:
```bash
docker run -it -v ~/.aws:/home/glue_user/.aws -v $PWD:/home/glue_user/workspace/ \
  -e AWS_PROFILE=awsde -e DISABLE_SSL=true \
  -p 4040:4040 -p 18080:18080 \
  --name glue_local public.ecr.aws/glue/aws-glue-libs:5 \
  pyspark
```
This gives you `awsglue` imports, `GlueContext`, and the Spark UI at `localhost:4040`. **Develop every Glue job here first.** A Glue job that fails after 8 minutes of cluster startup costs you money and 8 minutes; the same failure locally costs 3 seconds.

---

### 5.3 Amazon EMR

**What it is.** Managed Hadoop/Spark. AWS provisions EC2 instances, installs the open-source stack (Spark, Hive, Presto/Trino, HBase, Flink, Hudi, Iceberg, JupyterHub, Livy), and manages the cluster lifecycle.

**Three deployment models — know when each is right:**

| | EMR on EC2 | EMR Serverless | EMR on EKS |
|---|---|---|---|
| You manage | Cluster sizing, scaling, lifecycle | Nothing | The EKS cluster |
| Startup | 5–10 min | Seconds | Seconds (pods) |
| Best for | Long-running, Spot cost optimisation, full ecosystem access, custom bootstrap | Intermittent Spark/Hive jobs | Sharing a K8s cluster across teams, containerised platform standard |
| Cost | Per instance-hour | Per vCPU/GB-second used | EKS + per-pod resources |

**Node types (EMR on EC2) — an exam favourite:**
- **Primary (master)** node — runs YARN ResourceManager, HDFS NameNode. **One** (or three, in a high-availability cluster). If it dies in a single-master cluster, the cluster dies.
- **Core** nodes — run tasks *and* store HDFS data. Because they hold data, removing them risks data loss, so **do not use Spot for core nodes** in anything important.
- **Task** nodes — compute only, no HDFS. Perfectly disposable → **use Spot here** for 60–90% savings. This is the standard EMR cost-optimisation answer.

**Other must-knows:**
- **Instance fleets vs instance groups.** Fleets let you specify a target capacity and a list of acceptable instance types across AZs, with Spot allocation strategies — much better Spot availability. Groups are one type per role.
- **Managed scaling** — EMR adds/removes nodes based on YARN metrics.
- **Transient vs long-running clusters.** Transient (`--auto-terminate`) spins up, runs steps, shuts down. This is what you want for batch and what keeps the bill sane.
- **EMRFS** — the S3 connector that makes S3 look like a filesystem to Hadoop. Use S3 for persistence, HDFS only for intermediate shuffle/scratch.
- **Bootstrap actions** run on every node before applications start — install extra libraries here.
- **Steps** — units of work submitted to the cluster.
- **EMR Studio / Notebooks** for interactive development.

**Configure in AWS (Serverless — the cheap way you'll actually use):**
```bash
aws emr-serverless create-application \
  --name bigwave-spark --release-label emr-7.2.0 --type SPARK \
  --initial-capacity '{"DRIVER":{"workerCount":1,"workerConfiguration":{"cpu":"2vCPU","memory":"4GB"}},
                       "EXECUTOR":{"workerCount":2,"workerConfiguration":{"cpu":"4vCPU","memory":"16GB"}}}' \
  --maximum-capacity '{"cpu":"32vCPU","memory":"128GB"}' \
  --auto-stop-configuration '{"enabled":true,"idleTimeoutMinutes":5}'

aws emr-serverless start-job-run \
  --application-id 00xxxx --execution-role-arn arn:aws:iam::$ACCT:role/EMRServerlessRole \
  --job-driver '{"sparkSubmit":{"entryPoint":"s3://bucket/src/job.py",
      "sparkSubmitParameters":"--conf spark.executor.cores=4 --conf spark.executor.memory=14g"}}'
```
`autoStopConfiguration` is non-negotiable — without it you pay for idle capacity.

**The one paid burst (EMR on EC2, ~2 hours, ~$2):** create a 3-node transient cluster so you can SSH in, run `yarn node -list`, open the Spark History Server, see the master/core/task split, and watch a Spot task node get reclaimed. That experience is worth the two dollars.

**Configure locally.** Spark in Docker with a real master/worker split, which is the same mental model as primary/core:
```bash
docker run -d --name spark-master -p 8080:8080 -p 7077:7077 \
  -e SPARK_MODE=master bitnami/spark:3.5
docker run -d --name spark-worker --link spark-master \
  -e SPARK_MODE=worker -e SPARK_MASTER_URL=spark://spark-master:7077 \
  -e SPARK_WORKER_CORES=2 -e SPARK_WORKER_MEMORY=2G bitnami/spark:3.5
```
Spark master UI at `localhost:8080`.

---

### 5.4 Apache Spark and PySpark (big data workloads)

**What it is.** A distributed compute engine. You write transformations on a **DataFrame**; Spark builds a **DAG** of stages, splits data into **partitions**, and runs **tasks** (one per partition) across **executors** on a cluster.

**PySpark** is the Python API. It's what you'll write 95% of the time.

**The architecture vocabulary (get this exactly right — it's the source of most tuning confusion):**
- **Driver** — runs your `main()`, builds the DAG, schedules tasks, collects results. Single point of failure. `collect()` on a huge DataFrame kills the driver — this is the classic OOM.
- **Executor** — a JVM process on a worker node holding cores and memory.
- **Core / slot** — one core runs one task at a time. `spark.executor.cores=4` → 4 concurrent tasks per executor.
- **Partition** — a chunk of the data. Parallelism = min(number of partitions, total cores).
- **Stage** — a set of tasks with no shuffle between them. A new stage starts at every shuffle boundary.
- **Shuffle** — redistributing data across the network, e.g. for `groupBy`, `join`, `distinct`, `repartition`. **Shuffles are the expensive thing.** Almost all Spark tuning is "shuffle less, or shuffle smaller."

**Lazy evaluation.** Transformations (`select`, `filter`, `join`, `withColumn`) build the plan and do nothing. **Actions** (`count`, `collect`, `show`, `write`) trigger execution. Catalyst then optimises the whole plan at once — which is why filtering early costs nothing extra and why chaining is fine.

**Narrow vs wide transformations.** Narrow (`map`, `filter`) — each output partition depends on one input partition, no network. Wide (`groupBy`, `join`) — depends on many, requires a shuffle. Know which is which.

**The tuning moves that actually matter, in order:**

1. **Broadcast join for small tables.** If one side is <~100MB, ship it to every executor instead of shuffling both sides.
   ```python
   from pyspark.sql.functions import broadcast
   fact.join(broadcast(dim_products), "product_id")
   ```
   Or `spark.sql.autoBroadcastJoinThreshold=104857600`.
2. **Adaptive Query Execution (AQE)** — on by default in Spark 3+. Re-optimises at runtime: coalesces shuffle partitions, switches join strategies, handles skew.
   ```python
   spark.conf.set("spark.sql.adaptive.enabled", "true")
   spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
   spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
   ```
3. **Handle skew.** One key with 40% of the rows means one task runs for an hour while 199 finish in seconds. Symptom: a stage where max task time ≫ median. Fix: AQE skew join, or **salting** (append a random suffix to the hot key, join, then aggregate away the salt).
4. **`repartition` vs `coalesce`.** `repartition(n)` does a full shuffle, can increase or decrease, gives even sizes. `coalesce(n)` merges partitions without a shuffle — cheap, but only decreases and can leave uneven partitions. Use `coalesce` before writing to reduce file count; use `repartition` to fix skew or increase parallelism.
5. **`cache()` / `persist()`** only when a DataFrame is reused across multiple actions. Caching everything wastes memory and can be slower.
6. **Avoid Python UDFs.** A Python UDF serialises every row between the JVM and a Python process. Use built-in functions; if you must, use **pandas UDFs** (Arrow-based, vectorised, ~10–100× faster).
7. **Predicate and projection pushdown** — happen automatically with Parquet/Iceberg. Filter and select early to make them work.
8. **Target ~128MB per partition** on read and write.

**Reading a Spark UI** (`localhost:4040`) — the skill that separates people who "know Spark" from people who use it:
- *Jobs* tab: which action is slow.
- *Stages* tab: look at task duration distribution. Big max-vs-median gap = skew.
- *SQL* tab: the physical plan. Look for `BroadcastHashJoin` (good) vs `SortMergeJoin` (shuffle) and `Exchange` nodes (shuffles).
- *Storage* tab: what's cached and whether it fits in memory.

**Configure locally.**
```bash
pip install pyspark==3.5.1
pyspark --master 'local[4]' --driver-memory 4g
```
`local[4]` gives you 4 threads and a real Spark UI at `localhost:4040`, with real stages, shuffles and skew. Everything you need to learn tuning is available on a laptop with a 1GB file.

---

### 5.5 Kubernetes and Amazon EKS

**What it is.** Kubernetes is a container orchestrator: you declare desired state ("3 replicas of this image"), and it continuously reconciles reality to match. **EKS** is the managed control plane.

**What it's truly used for in data engineering.** Two things:
1. **EMR on EKS / Spark on Kubernetes** — running Spark where Kubernetes, not YARN, is the resource manager. Companies that already standardised on K8s want their data workloads on the same substrate.
2. Running **containerised data services**: Airflow, dbt, Flink Operator, custom ingestion apps, Kafka Connect.

**Vocabulary, mapped to what you already know:**

| Kubernetes | Rough equivalent |
|---|---|
| **Cluster** | The whole EMR/Spark cluster |
| **Node** | An EC2 instance (or Fargate) |
| **Pod** | The smallest deployable unit — one or more containers sharing network/storage. A Spark executor = one pod |
| **Deployment** | Declares N replicas of a pod, handles rolling updates |
| **Service** | Stable network endpoint + load balancing across pods |
| **Namespace** | Logical partition of the cluster (per team/environment) |
| **ConfigMap / Secret** | Config and credentials injected into pods |
| **Operator / CRD** | Extends K8s with domain logic (e.g. the Spark Operator understands `SparkApplication`) |

**IRSA (IAM Roles for Service Accounts)** is the piece a data engineer must know: it maps a Kubernetes service account to an IAM role via an OIDC provider, so a Spark pod gets scoped AWS credentials **without** node-level IAM roles or hardcoded keys. (EKS Pod Identity is the newer, simpler alternative.) This is the "how does my Spark job on EKS read S3 securely" answer.

**Configure in AWS:**
```bash
eksctl create cluster --name bigwave-eks --region us-east-1 \
  --nodegroup-name workers --node-type m5.xlarge \
  --nodes 2 --nodes-min 2 --nodes-max 6 --with-oidc --managed

# register the namespace with EMR
eksctl create iamidentitymapping --cluster bigwave-eks \
  --namespace spark --service-name "emr-containers"

aws emr-containers create-virtual-cluster --name bigwave-vc \
  --container-provider '{"id":"bigwave-eks","type":"EKS",
     "info":{"eksInfo":{"namespace":"spark"}}}'
```
**Warning:** an EKS cluster costs **$0.10/hour for the control plane** (~$73/month) *plus* the EC2 nodes. Do this project in one focused session and `eksctl delete cluster` at the end.

**Configure locally.** Full local Kubernetes, free:
```bash
brew install kind kubectl helm            # or the Linux equivalents
kind create cluster --name local-k8s
kubectl get nodes
# Spark Operator
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm install spark-op spark-operator/spark-operator --namespace spark --create-namespace
kubectl apply -f spark-pi.yaml            # a SparkApplication CRD
kubectl logs -f spark-pi-driver -n spark
```
Do **all** your Kubernetes learning in `kind` or `minikube`. Only move to EKS to prove you can, then delete it.

---

### 5.6 Apache Hive (and the Hive metastore)

**What it is.** Two separate things that share a name, and conflating them is a common mistake:
1. **Hive** the query engine — SQL (HiveQL) compiled to MapReduce/Tez jobs. Largely superseded by Spark SQL and Trino for speed.
2. **The Hive Metastore (HMS)** — the metadata service that stores table definitions, schemas, partitions and S3/HDFS locations. **This is the part that still runs everything.** The **AWS Glue Data Catalog is a managed, serverless, Hive-Metastore-compatible implementation.**

**What it's truly used for today.** You'll meet Hive mainly as (a) the *table format* your legacy data is in, (b) the *metastore protocol* Spark/Trino/Flink speak, and (c) migration scenarios on the exam: "we have an on-premises Hive metastore, how do we move to AWS?" → migrate to the **Glue Data Catalog** (AWS provides a Glue-job-based migration path), or point EMR at an external metastore in RDS.

**Hive table vs Iceberg table** — the comparison worth writing a blog post about:

| | Hive table | Iceberg table |
|---|---|---|
| Where partitions live | Metastore + S3 directory names | Manifest files |
| Finding files | S3 `LIST` per partition (slow, and eventually-consistent problems historically) | Read the manifest — no listing |
| Schema change | Positional — renaming a column can silently corrupt reads | Field IDs — safe |
| Concurrent writes | Unsafe | Atomic, optimistic concurrency |
| Partition change | Rewrite everything | Partition evolution, no rewrite |

**Configure in AWS.** On EMR, tell Hive/Spark to use Glue as the metastore:
```json
[{"Classification":"hive-site","Properties":{
   "hive.metastore.client.factory.class":
     "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory"}},
 {"Classification":"spark-hive-site","Properties":{
   "hive.metastore.client.factory.class":
     "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory"}}]
```

**Configure locally.**
```bash
docker run -d -p 9083:9083 --name hms \
  -e SERVICE_NAME=metastore apache/hive:4.0.0
# point Spark at it
pyspark --conf spark.hadoop.hive.metastore.uris=thrift://localhost:9083 \
        --conf spark.sql.catalogImplementation=hive
```
Then run `spark.sql("CREATE TABLE ... PARTITIONED BY (dt STRING)")` and go look at what appears in the metastore's Postgres tables. Seeing the `TBLS` and `PARTITIONS` rows is the moment "metastore" stops being an abstraction.

---

## 6. Streaming services

### 6.1 Amazon Kinesis Data Streams (KDS)

**What it is.** A durable, replayable, ordered log of records. Producers write, multiple independent consumers read at their own pace. Data is retained 24 hours by default, configurable up to 365 days.

**What it's truly used for.** The **buffer and fan-out point** of a streaming architecture. It decouples fast, bursty producers from slower consumers, lets several teams consume the same stream independently, and — because it's replayable — lets you reprocess after a bug.

**Shards — the central concept:**
- A **shard** is a unit of capacity *and* the unit of ordering.
- Per shard: **1 MB/sec or 1,000 records/sec in**, **2 MB/sec out** (shared across consumers) — or 2 MB/sec *per consumer* with Enhanced Fan-Out.
- Each record has a **partition key**. Kinesis hashes it (MD5) to pick a shard. **Ordering is guaranteed within a shard, not across shards.**
- **This is the design decision that matters.** Partition key = `driver_id` → all events for one driver are ordered, which you usually want. Partition key = a constant → everything on one shard, and you've built a bottleneck. Partition key = high-cardinality-but-skewed (e.g. `city_id` where 60% of trips are in one city) → **hot shard**: that shard throttles while others idle. Symptom: `ProvisionedThroughputExceededException` on some shards only. Fix: a composite key like `city_id#random(0..9)`, or switch to On-Demand.

**Capacity modes:**
- **Provisioned** — you set shard count, pay per shard-hour, and must resharding (split/merge) yourself. Cheaper at steady, known load.
- **On-Demand** — scales automatically up to 200 MB/s, pays per GB. ~5× the per-GB cost but no capacity management. **Use this for learning.**

**Consumers:**
- **Shared throughput (`GetRecords`)** — all consumers share the 2 MB/s per shard, polling model.
- **Enhanced Fan-Out (EFO)** — each consumer gets its own dedicated 2 MB/s, pushed via HTTP/2, ~70ms latency. Answer to "multiple consumers are contending / latency is too high," at extra cost.
- **KCL (Kinesis Client Library)** handles checkpointing (in DynamoDB), load balancing across workers, and resharding. **Lambda** is the easy consumer: an event-source mapping polls the stream and invokes your function per batch.

**The metric that tells you everything: `GetRecords.IteratorAgeMilliseconds`.** It's how far behind real-time your consumer is. Rising iterator age = you're falling behind. Alarm on it. This is a near-guaranteed exam question.

**Delivery semantics:** at-least-once. Your consumer **must be idempotent** — a record can be delivered twice (e.g. after a failed checkpoint).

**Configure in AWS:**
```bash
aws kinesis create-stream --stream-name pulseride-trips \
  --stream-mode-details StreamMode=ON_DEMAND
aws kinesis put-record --stream-name pulseride-trips \
  --partition-key "driver-42" --data "$(echo '{"trip_id":1}' | base64)"
aws kinesis describe-stream-summary --stream-name pulseride-trips
```
Python producer with batching (always use `put_records`, not `put_record`, in real code):
```python
import boto3, json, uuid
k = boto3.client("kinesis")
records = [{"Data": json.dumps(ev).encode(), "PartitionKey": ev["driver_id"]} for ev in events]
for i in range(0, len(records), 500):                 # 500 = API max per call
    resp = k.put_records(StreamName="pulseride-trips", Records=records[i:i+500])
    if resp["FailedRecordCount"]:
        ...  # retry ONLY the failed ones, with exponential backoff — partial failure is normal
```
That partial-failure retry loop is the thing most tutorials skip and every real system needs.

**Configure locally.** LocalStack implements the Kinesis API:
```bash
docker run -d -p 4566:4566 -e SERVICES=kinesis,firehose,dynamodb localstack/localstack
aws --endpoint-url=http://localhost:4566 kinesis create-stream --stream-name test --shard-count 2
```

---

### 6.2 Amazon Data Firehose (formerly Kinesis Data Firehose)

**What it is.** A fully managed delivery stream: point it at a source, point it at a destination, and it buffers, optionally transforms, compresses, encrypts and delivers. **No shards, no consumers, no code, no scaling.**

**What it's truly used for.** Getting streaming data *into storage* with zero operational effort. It is the single most common "land raw events in S3" answer on the exam.

**Destinations:** S3, Redshift (via S3 + COPY), OpenSearch (provisioned and serverless), Splunk, Snowflake, generic HTTP endpoints, Iceberg tables in S3.

**Differences — Firehose vs Kinesis Data Streams. This is *the* comparison to memorise:**

| | Kinesis Data Streams | Amazon Data Firehose |
|---|---|---|
| Purpose | Buffer + replay + fan-out | Deliver to a destination |
| Storage/replay | Yes, 24h–365d | **No** — once delivered, it's gone |
| Consumers | Many, independent, custom code | One configured destination |
| Latency | ~200ms | **Minimum 60 seconds** (buffer interval) |
| Scaling | Shards you manage (or On-Demand) | Fully automatic |
| Transform | Your consumer code | An optional Lambda |
| Ordering | Guaranteed per shard | **Not guaranteed** |
| Price | Per shard-hour / per GB | Per GB ingested |

**Rules of thumb:** "real-time processing, custom logic, multiple consumers, replay" → **KDS**. "Just get it into S3/Redshift/OpenSearch reliably, near-real-time is fine" → **Firehose**. And very often: **both** — KDS as the stream, with Firehose as one of its consumers for archival. That's exactly what you build in Project 2.

**Key features:**
- **Buffer hints** — size (1–128 MB) and interval (60–900 s). Delivery fires on whichever hits first. Bigger buffers = fewer, larger files = cheaper Athena queries but more latency. This is a real trade-off to discuss in your blog.
- **Data transformation Lambda** — must return each record with `recordId`, `result` (`Ok`/`Dropped`/`ProcessingFailed`) and base64 `data`. Failed records go to an S3 error prefix.
- **Format conversion** — JSON → **Parquet or ORC** natively, using a Glue Catalog table for the schema. Free performance win; turn it on.
- **Dynamic partitioning** — derive S3 prefixes from record contents with JQ expressions, e.g. `city=!{partitionKeyFromQuery:city}/dt=!{timestamp:yyyy-MM-dd}/`.
- **Compression** — GZIP/Snappy/ZIP (note: use Snappy/Parquet if Athena will read it).
- **Error handling** — S3 backup of source records, and a separate error prefix. Always configure both.

```bash
aws firehose create-delivery-stream \
  --delivery-stream-name pulseride-raw \
  --delivery-stream-type KinesisStreamAsSource \
  --kinesis-stream-source-configuration \
      KinesisStreamARN=arn:aws:kinesis:us-east-1:$ACCT:stream/pulseride-trips,RoleARN=arn:aws:iam::$ACCT:role/FirehoseRole \
  --extended-s3-destination-configuration file://firehose-s3.json
```

---

### 6.3 Kinesis Data Analytics → Amazon Managed Service for Apache Flink

**Name it correctly.** "Amazon Kinesis Data Analytics" was renamed **Amazon Managed Service for Apache Flink (MSF)** in 2023. The SQL-based version (KDA for SQL) is deprecated; everything is Flink now. Expect the exam to use the new name and old study material to use the old one.

**What it is.** Managed Apache Flink: you supply a Flink application (Java, Scala, Python/PyFlink, or SQL via **Studio notebooks** built on Zeppelin), AWS runs it with automatic checkpointing, snapshots, scaling and recovery.

**What it's truly used for.** Stateful stream processing: windowed aggregations, streaming joins, pattern detection (CEP), anomaly detection, enrichment against reference data. Anything where "what happened in the last 5 minutes, grouped by X" must be answered continuously.

**Key concepts:**
- **KPU (Kinesis Processing Unit)** = 1 vCPU + 4 GB + 50 GB storage. You set parallelism and parallelism-per-KPU.
- **Checkpoints** — periodic state snapshots for fault recovery (automatic, configurable interval).
- **Snapshots (savepoints)** — manual, durable state copies you take before deploying a new version so the app resumes where it left off.
- **Studio notebooks** — interactive Flink SQL/Python against live streams. The best way to *develop* a Flink job; you then "deploy as application."

**Configure locally — do this first, always.** MSF gives poor feedback loops; local Flink gives you a UI and instant iteration. Using the `docker-compose.yml` from §2.2:
```python
# PyFlink: 5-minute tumbling window on event time
from pyflink.table import EnvironmentSettings, TableEnvironment

t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
t_env.execute_sql("""
CREATE TABLE trips (
  trip_id   STRING,
  driver_id STRING,
  city      STRING,
  fare      DOUBLE,
  event_ts  TIMESTAMP(3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '30' SECOND
) WITH (
  'connector' = 'kinesis',
  'stream'    = 'pulseride-trips',
  'aws.region'= 'us-east-1',
  'scan.stream.initpos' = 'LATEST',
  'format'    = 'json'
)""")

t_env.execute_sql("""
CREATE TABLE city_stats (
  window_start TIMESTAMP(3), city STRING, trips BIGINT, revenue DOUBLE,
  PRIMARY KEY (window_start, city) NOT ENFORCED
) WITH ('connector'='dynamodb','table-name'='pulseride_city_stats','aws.region'='us-east-1')""")

t_env.execute_sql("""
INSERT INTO city_stats
SELECT window_start, city, COUNT(*), SUM(fare)
FROM TABLE(TUMBLE(TABLE trips, DESCRIPTOR(event_ts), INTERVAL '5' MINUTES))
GROUP BY window_start, city""")
```
The `WATERMARK ... - INTERVAL '30' SECOND` line is the whole late-data story in one clause: "I'll wait 30 seconds for stragglers, then close the window."

---

### 6.4 The Kinesis family, summarised

| Service | One-line job |
|---|---|
| **Kinesis Data Streams** | The replayable log. Buffer and fan out. |
| **Amazon Data Firehose** | The delivery pipe. Land it in S3/Redshift/OpenSearch, no code. |
| **Managed Service for Apache Flink** | The brain. Windowed, stateful computation over the stream. |
| **Kinesis Video Streams** | Same idea for video/audio (out of DEA-C01 scope, but know it exists). |

---

### 6.5 Apache Flink

**What it is.** The open-source stateful stream processor underneath MSF. True record-at-a-time streaming (not micro-batch), with event-time semantics, managed state, and exactly-once guarantees via distributed checkpointing (the Chandy–Lamport algorithm).

**Flink vs Spark Structured Streaming** — a genuine interview question:

| | Flink | Spark Structured Streaming |
|---|---|---|
| Model | True streaming, record at a time | Micro-batch (Continuous mode is experimental) |
| Latency | Milliseconds | ~100ms–seconds |
| Event time / watermarks | First-class, mature | Supported, less flexible |
| State backend | RocksDB, huge state OK | Bounded by executor memory + checkpoint |
| Batch too? | Yes (unified API) | Yes (its origin) |
| Best fit | Low-latency, complex event processing, large state | Teams already on Spark; unified batch+stream ETL |

**Architecture:** JobManager (coordination, checkpointing) + TaskManagers (execution, holding **task slots**). Parallelism = slots consumed.

---

### 6.6 Apache Kafka

**What it is.** A distributed, partitioned, replicated commit log. Producers append to **topics**; consumers read at their own offset. Kafka is the de-facto standard for event streaming outside AWS.

**Vocabulary (and the Kinesis translation):**

| Kafka | Kinesis | Meaning |
|---|---|---|
| Topic | Stream | Named channel |
| **Partition** | **Shard** | Unit of parallelism and ordering |
| Broker | (hidden) | A server holding partitions |
| Offset | Sequence number | Position of a record in a partition |
| Consumer group | KCL application | A set of consumers sharing the work; each partition goes to exactly one member |
| Replication factor | (automatic, 3 AZs) | How many copies of each partition |
| ISR (in-sync replicas) | — | Replicas caught up with the leader |
| Retention | Retention period | How long records are kept |

**Concepts Kinesis doesn't have, that the exam contrasts:**
- **Replication factor and `min.insync.replicas`.** With RF=3 and `min.insync.replicas=2` and `acks=all`, a write is acknowledged only when 2 replicas have it — you survive one broker loss with no data loss. This is the durability knob.
- **Log compaction** — retain only the latest value per key, forever. Perfect for changelog/CDC topics and materialising current state.
- **Consumer groups and rebalancing** — add a consumer and partitions are reassigned. Consumer count > partition count means idle consumers.
- **Exactly-once semantics** via idempotent producers (`enable.idempotence=true`) + transactions.
- **Consumer lag** — the Kafka equivalent of iterator age; the number to monitor.

**Kafka vs Kinesis — how to choose (and what the exam wants):**

| Choose Kinesis when | Choose MSK/Kafka when |
|---|---|
| You want minimal ops and deep AWS integration | You need Kafka API compatibility (existing apps, Kafka Connect ecosystem) |
| Retention ≤ 365 days is enough | You need log compaction or unlimited/tiered retention |
| Throughput fits shard model | You need very high throughput at lower per-GB cost |
| Team is small | You need multi-cloud/hybrid portability |

**Configure locally.** The `bitnami/kafka` compose service in §2.2, then:
```bash
docker exec -it kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic meter-readings --partitions 3 --replication-factor 1
docker exec -it kafka kafka-console-producer.sh --bootstrap-server localhost:9092 --topic meter-readings
docker exec -it kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group my-group     # <-- shows LAG per partition. Stare at this.
```

---

### 6.7 Amazon MSK

**What it is.** Managed Kafka: AWS runs the brokers, handles patching, replaces failed brokers and manages ZooKeeper/KRaft. You get real Kafka endpoints and use standard Kafka clients.

**Configuration that matters:**
- **Broker count must be a multiple of the AZ count.** 3 AZs → 3, 6, 9 brokers.
- **Replication factor** should equal the AZ count (3) for AZ-failure tolerance.
- **Authentication:** IAM access control (**preferred on AWS** — no passwords, uses IAM policies), SASL/SCRAM (credentials in Secrets Manager), mTLS, or unauthenticated (never).
- **Encryption:** TLS in transit (between clients and brokers, and between brokers), KMS at rest.
- **Tiered storage** — offload older segments to cheap storage for long retention.
- **MSK is always inside your VPC** — there's no public endpoint by default. Clients must be in the VPC or reach it via PrivateLink/VPN.

**Configure in AWS:**
```bash
aws kafka create-cluster-v2 --cluster-name metrogrid-msk \
  --serverless '{"vpcConfigs":[{"subnetIds":["subnet-a","subnet-b"],"securityGroupIds":["sg-x"]}],
                 "clientAuthentication":{"sasl":{"iam":{"enabled":true}}}}'
aws kafka get-bootstrap-brokers --cluster-arn <arn>
```
Client config for IAM auth:
```properties
security.protocol=SASL_SSL
sasl.mechanism=AWS_MSK_IAM
sasl.jaas.config=software.amazon.msk.auth.iam.IAMLoginModule required;
sasl.client.callback.handler.class=software.amazon.msk.auth.iam.IAMClientCallbackHandler
```

---

### 6.8 MSK Serverless

**What it is.** MSK without brokers to size. You create a cluster, get bootstrap servers, and pay per GB in/out plus partition-hours. It scales automatically.

**Differences vs provisioned MSK:**

| | Provisioned | Serverless |
|---|---|---|
| Capacity | You choose broker type/count/storage | Automatic |
| Auth | IAM, SASL/SCRAM, mTLS, plaintext | **IAM only** |
| Cost | Per broker-hour (always on, ~$150+/mo for a small 3-broker cluster) | Per GB + per partition-hour + a cluster-hour charge |
| Limits | Very high | Caps on partitions and throughput per cluster |
| MSK Connect | Supported | Supported |
| Best for | Steady high throughput | Variable/unknown throughput, dev, learning |

**Use Serverless for Project 3.** But note it still bills for cluster existence — **delete it the same day.**

---

### 6.9 MSK Connect

**What it is.** Managed **Kafka Connect** — the standard framework for moving data in and out of Kafka with configuration instead of code.

**Two connector types:**
- **Source connectors** pull from an external system into Kafka. The big one: **Debezium** for CDC from Postgres/MySQL — it reads the database's write-ahead log and emits every insert/update/delete as an event. This is how you build real-time replication from OLTP to your lake, and it's an important exam pattern.
- **Sink connectors** push from Kafka to an external system: S3 sink (Confluent's, writes Parquet/JSON partitioned by time), OpenSearch sink, JDBC sink, Redshift.

**What it's truly used for.** Eliminating the "I'll just write a consumer" boilerplate, with built-in offset management, scaling (tasks), dead-letter queues and schema handling.

**Setup outline:** upload the connector plugin ZIP to S3 → `create-custom-plugin` → create a service execution IAM role → `create-connector` with the connector config, worker count and auto-scaling.

**Configure locally.** Run Kafka Connect in Docker next to your local Kafka and register a Debezium connector against your local Postgres:
```bash
curl -X POST localhost:8083/connectors -H "Content-Type: application/json" -d '{
  "name":"pg-cdc",
  "config":{"connector.class":"io.debezium.connector.postgresql.PostgresConnector",
            "database.hostname":"postgres","database.port":"5432",
            "database.user":"postgres","database.password":"pw","database.dbname":"nilecart",
            "topic.prefix":"nilecart","plugin.name":"pgoutput"}}'
```
Then `UPDATE` a row in Postgres and watch the change event appear on the Kafka topic. That moment makes CDC click permanently.

---

### 6.10 Amazon OpenSearch Service

**What it is.** Managed OpenSearch (the Elasticsearch fork): a distributed search and analytics engine built on an **inverted index**, plus OpenSearch Dashboards (the Kibana fork) for visualisation.

**What it's truly used for in data engineering.** Three jobs nothing else does as well:
1. **Full-text search** — relevance-ranked search over documents.
2. **Log and observability analytics** — the classic destination for application/infra logs.
3. **Real-time operational dashboards** — sub-second aggregations over recent data, updated continuously. This is why it's the natural sink for a Firehose stream.

**Not a data warehouse.** For historical, large-scale analytical SQL, Redshift/Athena win on cost and correctness. OpenSearch wins on freshness, search, and ad-hoc log slicing.

**Vocabulary — this is where your "nodes, clusters, shards" question lands:**
- **Cluster** — the whole thing (in OpenSearch terms, a *domain*).
- **Node** — one instance. Roles: **data** (holds shards, does the work), **dedicated master** (cluster state only — use 3 in production for a stable quorum), **ingest** (pre-processing pipelines), **UltraWarm/cold** (cheaper S3-backed tiers for older data), **coordinating**.
- **Index** — like a table.
- **Shard** — an index is split into **primary shards**; each has **replica shards** on other nodes. Shards are the unit of distribution *and* parallelism.
  - **Shard sizing rule: 10–50 GB per shard.** Too many small shards ("oversharding") wastes heap and slows the cluster — this is the most common OpenSearch failure and a likely exam distractor.
  - Primary shard count is **fixed at index creation** — you can't change it without reindexing. Replica count *can* change any time.
  - Formula: `primary_shards ≈ total_index_size_GB / 30`, rounded up.
- **ISM (Index State Management)** — lifecycle policies to roll over indices, move them hot → UltraWarm → cold, then delete.

**Provisioned domain vs Serverless collection:**

| | Provisioned domain | Serverless collection |
|---|---|---|
| You manage | Instance types, node counts, shards, storage | Nothing |
| Scaling | Manual (or Auto-Tune) | Automatic (OCUs) |
| Cost | Per instance-hour, always on (~$50+/mo minimum realistic) | Per **OCU-hour**, min 2 OCUs indexing + 2 search ≈ **$0.24/hr ≈ $175/mo if left on** |
| Control | Full — plugins, custom shard strategy, UltraWarm | Limited |
| Types | General | `SEARCH`, `TIMESERIES`, `VECTORSEARCH` |
| Best for | Steady load, cost-predictable, fine control | Spiky/unknown workloads |

**Neither is cheap if left running.** In Project 2 you build a `t3.small.search` single-node domain for a few hours, take screenshots, and delete it.

**Configure in AWS:**
```bash
aws opensearch create-domain --domain-name pulseride \
  --engine-version OpenSearch_2.13 \
  --cluster-config InstanceType=t3.small.search,InstanceCount=1 \
  --ebs-options EBSEnabled=true,VolumeType=gp3,VolumeSize=10 \
  --node-to-node-encryption-options Enabled=true \
  --encryption-at-rest-options Enabled=true \
  --domain-endpoint-options EnforceHTTPS=true
```
Index template with sensible shard settings:
```json
PUT _index_template/trips
{ "index_patterns":["trips-*"],
  "template":{"settings":{"number_of_shards":1,"number_of_replicas":1,
              "index.refresh_interval":"30s"},
              "mappings":{"properties":{
                 "event_ts":{"type":"date"},
                 "city":{"type":"keyword"},
                 "fare":{"type":"double"},
                 "notes":{"type":"text"}}}}}
```
Note `keyword` vs `text`: `keyword` is exact-match and aggregatable (use for city, status, IDs); `text` is analysed for full-text search and *not* aggregatable. Getting this wrong is the most common OpenSearch modelling mistake.

**Configure locally.** Free, and identical API:
```bash
docker run -d -p 9200:9200 -p 9600:9600 \
  -e "discovery.type=single-node" -e "OPENSEARCH_INITIAL_ADMIN_PASSWORD=Str0ng!Pass1" \
  opensearchproject/opensearch:2.13.0
docker run -d -p 5601:5601 -e 'OPENSEARCH_HOSTS=["http://host.docker.internal:9200"]' \
  opensearchproject/opensearch-dashboards:2.13.0
curl -k -u admin:'Str0ng!Pass1' https://localhost:9200/_cat/shards?v      # see shards
curl -k -u admin:'Str0ng!Pass1' https://localhost:9200/_cat/nodes?v       # see nodes
```
`_cat/shards` and `_cat/nodes` are exactly the "nodes, clusters, shards" picture you asked about, and you can see it for free right now.

---

## 7. Orchestration, compute glue, and APIs

### 7.1 AWS Step Functions

**What it is.** A serverless workflow engine. You define a state machine in **ASL (Amazon States Language)** JSON: states, transitions, retries, error handling, parallelism.

**What it's truly used for.** Coordinating a pipeline across services — "crawl, then transform, then validate, then load, and if validation fails, notify and stop." It gives you **visual execution history**, per-state retry/catch, and no server to run. It's the AWS-native answer to "orchestrate this ETL with minimal overhead."

**Standard vs Express workflows:**

| | Standard | Express |
|---|---|---|
| Duration | Up to 1 year | Up to 5 minutes |
| Execution model | Exactly-once | At-least-once |
| Rate | 2,000/s | 100,000/s |
| History | Full, in the console | CloudWatch Logs only |
| Price | Per state transition | Per request + duration |
| Use for | ETL pipelines (**your case**) | High-volume event processing |

**Patterns you'll actually use:**
- **`.sync` integrations** — `arn:aws:states:::glue:startJobRun.sync` blocks until the Glue job finishes and fails the state if the job fails. Without `.sync` you fire-and-forget and lose all error handling. **This is the single most useful thing to know about Step Functions.**
- **`Retry`** with `IntervalSeconds`, `MaxAttempts`, `BackoffRate` — exponential backoff for free.
- **`Catch`** routing failures to an SNS notification state.
- **`Map` state** (including **Distributed Map**, up to 10,000 parallel child executions over S3 objects) — parallel processing of a list.
- **`Choice`** for branching on data-quality results.

**Step Functions vs MWAA (Airflow) vs Glue Workflows** — an exam comparison:
- **Step Functions**: serverless, per-transition pricing, great AWS service integration, JSON/ASL definition, no Python DAGs.
- **MWAA (Airflow)**: Python DAGs, huge operator ecosystem, complex dependencies/backfills, but you pay for an always-on environment (~$350+/mo) and manage versions. Answer when the question says "existing Airflow DAGs" or "complex dependency management with Python."
- **Glue Workflows**: simple, free, but Glue-only.

**Example (the Project 1 pipeline):**
```json
{
  "Comment": "NileCart daily batch",
  "StartAt": "IngestBronze",
  "States": {
    "IngestBronze": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Parameters": {"JobName": "nilecart-bronze-to-silver",
                     "Arguments": {"--RUN_DATE.$": "$.run_date"}},
      "Retry": [{"ErrorEquals": ["States.TaskFailed"], "IntervalSeconds": 30,
                 "MaxAttempts": 2, "BackoffRate": 2.0}],
      "Catch": [{"ErrorEquals": ["States.ALL"], "Next": "NotifyFailure"}],
      "Next": "DataQuality"
    },
    "DataQuality": {
      "Type": "Task",
      "Resource": "arn:aws:states:::states:startExecution.sync:2",
      "Parameters": {"StateMachineArn": "${DQStateMachine}", "Input.$": "$"},
      "Next": "QualityGate"
    },
    "QualityGate": {
      "Type": "Choice",
      "Choices": [{"Variable": "$.Output.dq_passed", "BooleanEquals": true, "Next": "BuildGold"}],
      "Default": "NotifyFailure"
    },
    "BuildGold": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Parameters": {"JobName": "nilecart-silver-to-gold"},
      "Next": "NotifySuccess"
    },
    "NotifySuccess": {"Type": "Task", "Resource": "arn:aws:states:::sns:publish",
      "Parameters": {"TopicArn": "${AlertTopic}", "Message.$": "$"}, "End": true},
    "NotifyFailure": {"Type": "Task", "Resource": "arn:aws:states:::sns:publish",
      "Parameters": {"TopicArn": "${AlertTopic}", "Subject": "NileCart pipeline FAILED",
                     "Message.$": "$"}, "Next": "Fail"},
    "Fail": {"Type": "Fail"}
  }
}
```

**Configure locally.** AWS ships a Step Functions Local container:
```bash
docker run -d -p 8083:8083 amazon/aws-stepfunctions-local
aws stepfunctions --endpoint-url http://localhost:8083 create-state-machine \
  --name test --definition file://sm.json --role-arn arn:aws:iam::012345678901:role/DummyRole
```

---

### 7.2 AWS Lambda

**What it is.** Run a function in response to an event, with no server. Up to **15 minutes**, up to 10 GB memory, 10 GB ephemeral `/tmp`, 512 MB–10 GB deployment via container image (or 250 MB unzipped as a zip).

**What it's truly used for in data pipelines:**
- **Firehose transformation** — reshape/enrich records in flight.
- **Kinesis/DynamoDB Streams consumer** — event-source mapping, batched.
- **S3 event trigger** — "a file landed, start the pipeline."
- **Lightweight API backends** behind API Gateway.
- **Small glue tasks** in Step Functions (validation, deciding a branch, calling an API).

**Where Lambda is the *wrong* answer** — worth knowing because the exam tests the boundary: jobs over 15 minutes, large Spark-scale transformations, anything needing >10 GB memory, or long-running stateful stream processing. Those are Glue/EMR/Flink.

**Concepts:**
- **Concurrency** — reserved (a cap/guarantee for this function) vs provisioned (pre-warmed, no cold start). Account default is 1,000 concurrent.
- **Cold starts** — first invocation initialises the runtime. Mitigate with provisioned concurrency, smaller packages, or SnapStart (Java).
- **Event-source mapping for Kinesis** — batch size, batch window, parallelisation factor (up to 10 concurrent invocations *per shard*), `BisectBatchOnFunctionError`, `MaximumRetryAttempts`, and an **on-failure destination (SQS/SNS)** so poison-pill records don't block the shard forever. That last one is a real exam scenario: "one bad record is blocking my whole Kinesis consumer" → bisect + DLQ.
- **Layers** for shared dependencies; **Powertools for AWS Lambda** for structured logging, tracing and metrics.
- Put functions **in a VPC** only when they need private resources — it adds an ENI and needs endpoints/NAT for AWS API access.

```python
import base64, json
def handler(event, context):
    out = []
    for r in event["records"]:
        payload = json.loads(base64.b64decode(r["data"]))
        try:
            payload["fare_usd"] = round(payload["fare"] * 0.19, 2)
            payload["ingest_ts"] = context.aws_request_id
            out.append({"recordId": r["recordId"], "result": "Ok",
                        "data": base64.b64encode(json.dumps(payload).encode()).decode()})
        except Exception:
            out.append({"recordId": r["recordId"], "result": "ProcessingFailed",
                        "data": r["data"]})
    return {"records": out}
```

**Configure locally.** AWS SAM gives you real Lambda runtimes in Docker:
```bash
sam init --runtime python3.12 --name my-fn
sam local invoke MyFunction -e events/kinesis.json
sam local start-api          # local API Gateway + Lambda
```

---

### 7.3 Amazon SNS (and SQS, and EventBridge)

**SNS** — publish/subscribe. One message → many subscribers (email, SMS, HTTPS, Lambda, SQS, Firehose). Push-based, no persistence.
**What it's truly used for:** pipeline alerting ("the job failed"), and fan-out to multiple processors.
- **Standard** (at-least-once, best-effort order, unlimited throughput) vs **FIFO** (exactly-once, strict order, 300 TPS, can only deliver to SQS FIFO).
- **Message filtering** — subscribers set a filter policy on message attributes, so you don't need a topic per event type.
- Always set a **DLQ** on subscriptions.

**SQS** — a queue. One message → one consumer. Pull-based, persists up to 14 days.
**What it's truly used for:** buffering and decoupling, absorbing bursts, retry with a DLQ.
- Standard (at-least-once, best-effort order) vs FIFO (exactly-once, ordered by message group ID).
- **Visibility timeout** — how long a received message is hidden from other consumers. Must exceed your processing time or you get duplicate processing.
- **Long polling** (`WaitTimeSeconds=20`) — cheaper and lower-latency than short polling.
- **DLQ** after N failed receives.

**The fan-out pattern to know:** SNS topic → multiple SQS queues → independent consumers. Combines pub/sub with durability and per-consumer retry.

**EventBridge** — an event bus with content-based routing rules, schema registry, scheduling (cron), and 200+ SaaS/AWS sources. Use it for **scheduling pipelines** (replacing CloudWatch Events) and for routing AWS service events (e.g. "Glue job state change → notify").

| | SNS | SQS | EventBridge |
|---|---|---|---|
| Pattern | Pub/sub push | Queue pull | Event bus with routing rules |
| Filtering | Message attributes | None | Rich content-based on the whole event |
| Targets | ~10 types | Consumers poll | 30+ AWS targets |
| Best for | Alerts, fan-out | Buffering, decoupling | Scheduling, service-event routing, SaaS integration |

```bash
aws sns create-topic --name nilecart-alerts
aws sns subscribe --topic-arn arn:aws:sns:us-east-1:$ACCT:nilecart-alerts \
  --protocol email --notification-endpoint mukhyolakunle@gmail.com
# then confirm via the email link
```

---

### 7.4 APIs and Amazon API Gateway

**What it is.** A managed front door for APIs: routing, authentication, throttling, caching, request/response transformation, and usage plans.

**What it's truly used for in data engineering.**
1. **Ingestion endpoint** — let external partners/devices POST events. API Gateway can write **directly to Kinesis** with a service integration and *no Lambda at all* (lower cost, lower latency, fewer moving parts). That's a nice exam answer and a nice blog detail.
2. **Serving layer** — expose curated data (from DynamoDB or Athena) as a REST API for applications.

**Types:** REST API (full features: caching, usage plans, request validation, WAF), HTTP API (cheaper, faster, fewer features — JWT auth, no caching), WebSocket API (bidirectional).
**Auth:** IAM (SigV4), Cognito user pools, Lambda authorizers, API keys + usage plans (throttling/quotas, not security).

**Also know:** REST vs GraphQL (AppSync) vs gRPC; pagination, idempotency keys, rate limiting, and versioning — all standard "consuming third-party APIs" concerns you'll hit when you pull the weather API in Project 3.

**Configure locally.** `sam local start-api`, or Postman/`httpie` against a local FastAPI app to practise the client side.

---

## 8. Security and governance

### 8.1 IAM

**What it is.** The authorisation system for every AWS API call. Nothing happens without an IAM decision.

**The pieces:**
- **Principal** — who is calling (user, role, service).
- **Policy** — a JSON document of `Effect / Action / Resource / Condition` statements.
- **Role** — a set of permissions plus a **trust policy** saying who may assume it. **Services use roles.** Your Glue job, Lambda, EMR cluster, Redshift cluster and Step Functions state machine each need one.
- **Identity-based** policies attach to users/roles; **resource-based** policies attach to the resource (S3 bucket policy, SNS topic policy, KMS key policy, Lambda resource policy).

**Evaluation logic — memorise this order:**
1. **Explicit `Deny` anywhere → denied.** Always wins, full stop.
2. Otherwise, an explicit `Allow` in an applicable policy → allowed.
3. Otherwise → **implicit deny** (the default).
And the request must survive every layer: SCPs (organisation), permission boundaries, session policies, identity policies, resource policies.

**The role a Glue job actually needs (least privilege, not `AdministratorAccess`):**
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Sid": "ReadBronze", "Effect": "Allow",
     "Action": ["s3:GetObject", "s3:ListBucket"],
     "Resource": ["arn:aws:s3:::nilecart-lake-123456789012",
                  "arn:aws:s3:::nilecart-lake-123456789012/bronze/*"]},
    {"Sid": "WriteSilverGold", "Effect": "Allow",
     "Action": ["s3:PutObject", "s3:DeleteObject", "s3:GetObject"],
     "Resource": ["arn:aws:s3:::nilecart-lake-123456789012/silver/*",
                  "arn:aws:s3:::nilecart-lake-123456789012/gold/*"]},
    {"Sid": "Catalog", "Effect": "Allow",
     "Action": ["glue:GetTable", "glue:GetTables", "glue:GetDatabase", "glue:GetDatabases",
                "glue:CreateTable", "glue:UpdateTable", "glue:GetPartitions",
                "glue:BatchCreatePartition"],
     "Resource": ["arn:aws:glue:us-east-1:123456789012:catalog",
                  "arn:aws:glue:us-east-1:123456789012:database/nilecart_*",
                  "arn:aws:glue:us-east-1:123456789012:table/nilecart_*/*"]},
    {"Sid": "KMS", "Effect": "Allow",
     "Action": ["kms:Decrypt", "kms:GenerateDataKey"],
     "Resource": "arn:aws:kms:us-east-1:123456789012:key/abcd-1234"},
    {"Sid": "Logs", "Effect": "Allow",
     "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
     "Resource": "arn:aws:logs:us-east-1:123456789012:log-group:/aws-glue/*"}
  ]
}
```
With the trust policy:
```json
{"Version":"2012-10-17","Statement":[{"Effect":"Allow",
  "Principal":{"Service":"glue.amazonaws.com"},"Action":"sts:AssumeRole"}]}
```
**Write this by hand once.** Understanding why each statement is there — and watching the job fail when you remove one — teaches more IAM than any course.

**Advanced bits worth knowing:** condition keys (`aws:SourceVpce`, `aws:PrincipalOrgID`, `s3:prefix`), **permission boundaries** (a ceiling on what a role *can* be granted), **SCPs** (org-wide guardrails), **cross-account access** via role assumption, and **IAM Access Analyzer** to find over-broad grants.

**Configure locally.** LocalStack has a rough IAM implementation, but the honest answer is: use the **IAM Policy Simulator** in the console, and read CloudTrail's `AccessDenied` entries. Those two tools are how you debug IAM in real life.

---

### 8.2 KMS, Secrets Manager, Macie

**KMS** — managed encryption keys. AWS-managed keys (free, no control), **customer-managed keys (CMKs)** (you set the key policy, rotate, audit in CloudTrail — the answer whenever a question mentions controlling or auditing keys), and imported/custom key stores. **Envelope encryption**: KMS encrypts a data key, the data key encrypts your data. Use **S3 Bucket Keys** to cut KMS call costs.

**Secrets Manager vs Parameter Store** — a recurring exam pair:

| | Secrets Manager | SSM Parameter Store |
|---|---|---|
| Automatic rotation | **Yes**, built-in for RDS/Redshift/DocumentDB | No (roll your own) |
| Cost | ~$0.40/secret/month + API calls | Standard tier free |
| Cross-account | Yes, via resource policy | Advanced tier |
| Use for | DB credentials, API keys needing rotation | Config values, non-rotating settings |

**Macie** — ML-based discovery of sensitive data (PII, credentials) in S3. Answer to "identify PII across our data lake automatically."

---

### 8.3 AWS Lake Formation

**What it is.** A permissions layer on top of the Glue Data Catalog and S3 that gives you **database/table/column/row/cell-level** access control, granted in SQL-like terms (`GRANT SELECT ON table TO principal`) instead of S3 prefix policies.

**What it's truly used for — and why it exists.** Without Lake Formation, controlling access to a lake means writing S3 bucket policies with prefix conditions. That's coarse (you can't hide a *column*), brittle, and unmanageable across teams. Lake Formation moves the decision to the catalog: Athena, Redshift Spectrum, EMR, Glue and QuickSight all check it.

**How it works:**
1. You **register** an S3 location with Lake Formation, giving it a service role.
2. Lake Formation now **vends temporary, scoped credentials** to query engines instead of them using their own S3 permissions.
3. You grant permissions on catalog resources to IAM principals.

**Key features:**
- **Column-level security** — grant `SELECT` on a subset of columns. Hide `customer_email` from analysts.
- **Row-level security** via **data filters** — e.g. `region = 'SP'` so a regional analyst sees only their rows.
- **Cell-level** = column filter + row filter combined.
- **LF-Tags (tag-based access control)** — the scalable model. Tag resources (`Sensitivity=PII`, `Domain=Sales`) and grant on tags rather than on thousands of individual tables. This is the answer to "how do we manage permissions at scale."
- **Cross-account data sharing** without copying data.
- **Governed tables** — an older LF feature; for new work, prefer **Iceberg**.

**The classic gotcha:** the default `IAMAllowedPrincipals` grant makes Lake Formation behave like plain IAM (backwards compatibility). **Until you revoke it, your fine-grained permissions do nothing.** That trips up nearly everyone, including on the exam.

```bash
aws lakeformation register-resource --resource-arn arn:aws:s3:::nilecart-lake-$ACCT \
  --use-service-linked-role
aws lakeformation grant-permissions \
  --principal DataLakePrincipalIdentifier=arn:aws:iam::$ACCT:role/AnalystRole \
  --resource '{"TableWithColumns":{"DatabaseName":"nilecart_silver","Name":"customers",
               "ExcludedColumnNames":["customer_email","customer_zip_code_prefix"]}}' \
  --permissions SELECT
```

**Configure locally.** No local equivalent — Lake Formation is AWS-only. It's cheap (no charge for the service itself), so practise it directly in the account, using two IAM roles and Athena to prove that one can see a column and the other can't. That before/after screenshot is your blog post.

---

## 9. Infrastructure as Code

### 9.1 AWS CloudFormation

**What it is.** Declarative infrastructure: a YAML/JSON template describes resources; CloudFormation creates, updates and deletes them as a **stack**, tracking state and rolling back on failure.

**What it's truly used for.** Reproducibility. You can delete your entire project to stop the billing and recreate it identically tomorrow. For a learner on a budget, **IaC isn't a best practice — it's the thing that makes aggressive teardown safe.**

**Anatomy:**
```yaml
AWSTemplateFormatVersion: '2010-09-09'
Description: NileCart lake foundation

Parameters:
  ProjectName: { Type: String, Default: nilecart }
  Environment: { Type: String, Default: dev, AllowedValues: [dev, prod] }

Mappings:
  EnvConfig:
    dev:  { GlueWorkers: 2 }
    prod: { GlueWorkers: 10 }

Conditions:
  IsProd: !Equals [!Ref Environment, prod]

Resources:
  DataLakeBucket:
    Type: AWS::S3::Bucket
    DeletionPolicy: Delete          # Retain in prod; Delete for a learning account
    Properties:
      BucketName: !Sub '${ProjectName}-lake-${AWS::AccountId}'
      VersioningConfiguration: { Status: Enabled }
      BucketEncryption:
        ServerSideEncryptionConfiguration:
          - BucketKeyEnabled: true
            ServerSideEncryptionByDefault: { SSEAlgorithm: aws:kms }
      PublicAccessBlockConfiguration:
        BlockPublicAcls: true
        BlockPublicPolicy: true
        IgnorePublicAcls: true
        RestrictPublicBuckets: true
      LifecycleConfiguration:
        Rules:
          - Id: AbortIncompleteMPU
            Status: Enabled
            AbortIncompleteMultipartUpload: { DaysAfterInitiation: 7 }

  BronzeDatabase:
    Type: AWS::Glue::Database
    Properties:
      CatalogId: !Ref AWS::AccountId
      DatabaseInput:
        Name: !Sub '${ProjectName}_bronze'

Outputs:
  BucketName:
    Value: !Ref DataLakeBucket
    Export: { Name: !Sub '${ProjectName}-lake-bucket' }   # other stacks !ImportValue this
```

**Concepts to know:**
- **Intrinsic functions:** `!Ref`, `!GetAtt`, `!Sub`, `!Join`, `!ImportValue`, `!FindInMap`, `!If`.
- **Change sets** — a dry run showing exactly what will be created/modified/**replaced** before you apply. Always use them on anything you care about.
- **Nested stacks vs cross-stack references.** Nested = parent template owns children (`AWS::CloudFormation::Stack`). Cross-stack = independent stacks sharing values via `Export`/`ImportValue`. Note you cannot delete a stack whose exports are in use — which is actually a useful safety net.
- **`DeletionPolicy`** (`Delete` / `Retain` / `Snapshot`) and **`UpdateReplacePolicy`**.
- **Drift detection** — find resources someone changed by hand in the console.
- **StackSets** — deploy across accounts/regions.
- **Custom resources / Lambda-backed** for things CFN doesn't support natively.

```bash
aws cloudformation deploy --template-file infra/01-foundation.yaml \
  --stack-name nilecart-foundation \
  --parameter-overrides ProjectName=nilecart Environment=dev \
  --capabilities CAPABILITY_NAMED_IAM
aws cloudformation delete-stack --stack-name nilecart-foundation   # your teardown
```

**CloudFormation vs CDK vs Terraform:**
- **CloudFormation** — native, no state file to manage, free, **on the exam**. Verbose.
- **CDK** — write TypeScript/Python that *synthesises* CloudFormation. Loops, conditionals, reusable constructs. Best developer experience on AWS.
- **Terraform** — multi-cloud, HCL, huge provider ecosystem, but **you manage state** (S3 backend + DynamoDB lock table). The industry job-market standard.

Do the exam prep in CloudFormation, and build one project in Terraform for your CV.

**Configure locally.** Validate and lint before deploying:
```bash
aws cloudformation validate-template --template-body file://infra/01-foundation.yaml
pip install cfn-lint && cfn-lint infra/*.yaml
sam local ...            # for serverless bits
docker run --rm -v $PWD:/tmp localstack/localstack   # LocalStack supports basic CFN
```

---

## 10. Observability, quality, and BI

### 10.1 Amazon QuickSight

**What it is.** Serverless BI: dashboards, ad-hoc analysis, ML-powered insights, embeddable.

**What it's truly used for.** The consumption layer — where the business finally sees the data you moved. It connects to Athena, Redshift, RDS, S3, OpenSearch and more.

**Key concepts:**
- **SPICE** (Super-fast Parallel In-memory Calculation Engine) — QuickSight's in-memory columnar cache. **Import** data into SPICE for fast dashboards and no repeated Athena scan costs; or use **Direct Query** for always-live data at the cost of hitting the source every time. This trade-off is the main QuickSight exam concept: *SPICE = fast + cheap queries + stale by refresh interval; Direct Query = live + slow + charges per query.*
- **Editions:** Standard vs **Enterprise** (row-level security, VPC connections, Active Directory, encryption with CMK, embedding). Row-level security is Enterprise-only.
- **Row-level security** via a rules dataset mapping users/groups to allowed values.
- **Datasets vs data sources**; **calculated fields**; **parameters and controls** for interactivity.
- **ML Insights** — anomaly detection, forecasting, natural-language narratives.
- **Q** — natural-language questions over your data.

**Cost note:** Enterprise authors are ~$24/user/month, readers ~$3 (or pay-per-session). Start with the 30-day free trial and the single-author Standard tier for your project, and cancel the subscription in teardown — **an unused QuickSight subscription keeps billing.**

**Configure locally.** No local QuickSight. Use **Metabase** or **Apache Superset** in Docker to build the same dashboards for free while learning the concepts:
```bash
docker run -d -p 3000:3000 --name metabase metabase/metabase
```
Point it at DuckDB/Postgres, build the dashboard, then rebuild it once in QuickSight for the screenshot.

---

### 10.2 Deequ (and Glue Data Quality)

**What it is.** **Deequ** is an open-source library from Amazon for "unit tests for data" — it runs on Spark and computes metrics/constraints over large datasets. **PyDeequ** is the Python wrapper. **AWS Glue Data Quality** is the managed service built on Deequ, using a rules language called **DQDL**.

**What it's truly used for.** Stopping bad data before it reaches the gold layer and your dashboards. The failure mode it prevents is the worst one in data engineering: a pipeline that succeeds while producing wrong numbers, discovered three weeks later by a VP.

**Three modes to know:**
1. **Constraint verification** — assert explicit rules and pass/fail.
2. **Profiling** — compute statistics over a dataset to *discover* what the rules should be.
3. **Anomaly detection** — compare today's metrics to a stored history and flag drift (e.g. "row count dropped 60% versus the 7-day average"). This is Deequ's distinctive feature and worth highlighting in your blog.

**PyDeequ on Glue/EMR:**
```python
from pydeequ.checks import Check, CheckLevel
from pydeequ.verification import VerificationSuite, VerificationResult

check = (Check(spark, CheckLevel.Error, "orders silver checks")
    .hasSize(lambda s: s > 90000)
    .isComplete("order_id")
    .isUnique("order_id")
    .isContainedIn("order_status",
        ["delivered","shipped","canceled","invoiced","processing",
         "unavailable","created","approved"])
    .isNonNegative("price")
    .hasMin("price", lambda x: x >= 0)
    .satisfies("order_delivered_ts >= order_purchase_ts",
               "delivery after purchase", lambda x: x >= 0.99))

result = VerificationSuite(spark).onData(df).addCheck(check).run()
df_result = VerificationResult.checkResultsAsDataFrame(spark, result)
df_result.show(truncate=False)

if result.status != "Success":
    df_result.filter("constraint_status = 'Failure'").show(truncate=False)
    raise Exception("Data quality gate failed")   # fail the job → Step Functions catches it
```
Run it with `--extra-jars s3://.../deequ-2.0.7-spark-3.5.jar` and `--additional-python-modules pydeequ`.

**Glue Data Quality (the no-code equivalent), in DQDL:**
```
Rules = [
    RowCount > 90000,
    IsComplete "order_id",
    IsUnique "order_id",
    ColumnValues "order_status" in ["delivered","shipped","canceled","invoiced",
                                    "processing","unavailable","created","approved"],
    ColumnValues "price" >= 0,
    Completeness "customer_id" > 0.99,
    ColumnCorrelation "price" "freight_value" > 0.1
]
```

**Deequ vs Great Expectations** — a good blog comparison: Deequ is Spark-native, JVM-based, built for very large data, with anomaly detection against a metrics repository. Great Expectations is Python-native, has a richer ecosystem, better docs/data-docs output, and works with pandas/SQL/Spark. Use Deequ when you're already on Spark/Glue and on AWS; GX when you want portability and human-readable documentation.

**Configure locally.**
```bash
pip install pydeequ
export SPARK_VERSION=3.5
pyspark --packages com.amazon.deequ:deequ:2.0.7-spark-3.5
```

---

### 10.3 Amazon CloudWatch

**What it is.** The metrics, logs, and alarms service.

**The three pillars:**
- **Metrics** — numeric time series. AWS services publish them free at 5-minute granularity (1-minute with detailed monitoring). You publish **custom metrics** via `put_metric_data` or, better, **Embedded Metric Format (EMF)** — write a specially-structured JSON log line and CloudWatch extracts metrics from it, no extra API call.
- **Logs** — log groups → log streams. **Logs Insights** is a query language over them:
  ```
  fields @timestamp, @message
  | filter @message like /ERROR/
  | stats count() by bin(5m)
  ```
  Set a **retention policy** on every log group — the default is "never expire," and that's a slow, silent bill.
- **Alarms** — thresholds on a metric with `EvaluationPeriods` and `DatapointsToAlarm`, actioning SNS. **Composite alarms** combine several with AND/OR to cut noise. **Anomaly detection** alarms learn a normal band instead of a fixed threshold.

**The metrics a data engineer must alarm on:**

| Service | Metric | Why |
|---|---|---|
| Kinesis Data Streams | `GetRecords.IteratorAgeMilliseconds` | Consumer falling behind |
| Kinesis Data Streams | `WriteProvisionedThroughputExceeded` | Hot shard / under-provisioned |
| Firehose | `DeliveryToS3.DataFreshness` | Delivery lagging |
| Glue | `glue.driver.aggregate.numFailedTasks`, job duration | Failures, runaway jobs |
| Lambda | `Errors`, `Throttles`, `IteratorAge`, `Duration` p99 | Health and cost |
| Step Functions | `ExecutionsFailed`, `ExecutionsTimedOut` | Pipeline health |
| Redshift | `PercentageDiskSpaceUsed`, `QueryDuration`, `WLMQueueLength` | Capacity |
| MSK | `MaxOffsetLag`, `CpuUser`, `KafkaDataLogsDiskUsed` | Lag and capacity |
| OpenSearch | `ClusterStatus.red/yellow`, `JVMMemoryPressure`, `FreeStorageSpace` | Cluster health |
| S3 | `4xxErrors`, `BucketSizeBytes` | Permissions, growth |

**Dashboards** — build one per project. It's also a great blog screenshot.

**Configure locally.** No CloudWatch locally, but the *practice* transfers: run Prometheus + Grafana in Docker, emit metrics from your local jobs, and build the same dashboard.
```bash
docker run -d -p 3000:3000 grafana/grafana
docker run -d -p 9090:9090 prom/prometheus
```

---

### 10.4 AWS CloudTrail

**What it is.** An audit log of API calls. **Who** did **what**, **when**, from **which IP**, and whether it succeeded.

**CloudTrail vs CloudWatch — say this out loud until it sticks:**
> **CloudTrail = who did what (audit/API activity). CloudWatch = how it's performing (metrics/logs/alarms).**

**Event types:**
- **Management events** — control-plane operations (`CreateBucket`, `RunInstances`, `CreateStream`). **On by default**, free for the first copy, 90 days of Event History.
- **Data events** — data-plane operations (`s3:GetObject`, `s3:PutObject`, `lambda:Invoke`, `dynamodb:GetItem`). **Off by default, high volume, charged.** Turn them on selectively for sensitive prefixes. Answer to "who read this file?"
- **Insights events** — detects unusual API call-rate patterns.

**What it's truly used for.**
1. Compliance/audit — the "prove who accessed PII" requirement.
2. **Debugging IAM.** When something is denied, the CloudTrail entry tells you the exact principal, action and resource. This is the fastest IAM debugging tool that exists.
3. Security investigation.

**The setup to build in Project 5:** organisation trail → S3 bucket (with a lifecycle policy) → Glue table over the CloudTrail JSON → **query your own audit logs with Athena.** It's a genuinely impressive portfolio piece and directly exercises Domain 4.
```sql
SELECT useridentity.arn, eventname, count(*) AS calls
FROM cloudtrail_logs
WHERE eventsource = 's3.amazonaws.com'
  AND errorcode = 'AccessDenied'
  AND dt >= '2026-08-01'
GROUP BY 1, 2 ORDER BY calls DESC;
```
Also enable **CloudTrail Lake** if you want SQL without building the Glue table yourself.

---

## 11. Architecture diagrams

**Why this is a real skill, not decoration.** In an interview you will be asked to draw your pipeline on a whiteboard. In an exam question, mentally sketching the flow is often how you eliminate two of the four options. And on a blog, the diagram is what makes someone read the post.

**Tools, in the order I'd use them:**
1. **draw.io / diagrams.net** — free, has the full official AWS icon set, exports SVG/PNG, and the `.drawio` file is version-controllable. Start here.
2. **Python `diagrams` library** — diagrams as code, so they live in your repo and update with the architecture. Perfect for a portfolio.
   ```bash
   pip install diagrams && sudo apt-get install -y graphviz
   ```
   ```python
   from diagrams import Diagram, Cluster, Edge
   from diagrams.aws.storage import S3
   from diagrams.aws.analytics import Glue, Athena, RedshiftDenseComputeNode, Quicksight
   from diagrams.aws.database import RDS
   from diagrams.aws.integration import StepFunctions, SNS
   from diagrams.aws.management import Cloudwatch

   with Diagram("NileCart Lakehouse", filename="docs/p1_architecture",
                show=False, direction="LR"):
       src = RDS("RDS Postgres\n(OLTP)")
       with Cluster("Data Lake (S3)"):
           bronze = S3("bronze/")
           silver = S3("silver/ (Iceberg)")
           gold   = S3("gold/ (Iceberg)")
       etl = Glue("Glue ETL\n(PySpark)")
       orch = StepFunctions("Step Functions")
       athena = Athena("Athena")
       rs = RedshiftDenseComputeNode("Redshift Serverless")
       qs = Quicksight("QuickSight")

       src >> Edge(label="DMS / JDBC") >> bronze >> etl >> silver >> etl >> gold
       gold >> athena >> qs
       gold >> rs >> qs
       orch >> Edge(style="dashed") >> etl
       orch >> Edge(style="dashed", label="on failure") >> SNS("SNS alerts")
       Cloudwatch("CloudWatch") << Edge(style="dotted") << etl
   ```
3. **AWS Application Composer** (in the console) — visually design serverless architectures and get CloudFormation out.
4. **cfn-diagram / former2** — generate a diagram from an existing CloudFormation template or live account.

**What a good data architecture diagram shows** (and most don't):
- Direction of data flow, with arrows labelled by *mechanism* ("DMS CDC", "Firehose, 60s buffer").
- **VPC and subnet boundaries** as containers — this is what separates a junior diagram from a senior one.
- Where data is at rest vs in motion, and where it's encrypted.
- The orchestration/control plane in a different line style from the data plane.
- Failure paths (DLQs, alerts), not just the happy path.

Make **two diagrams per project**: a one-glance "logical" view for the blog headline, and a detailed "physical" view with VPCs, subnets, IAM roles and endpoints for the README.

---

## 12. Nodes, clusters, and shards — the same idea in five services

You asked about this specifically, and it's worth one table because the *concept* is identical everywhere: **split the data, spread it over machines, replicate for safety.** Only the vocabulary changes.

| Service | Cluster | Node | Unit of partitioning | Replication | Can you change it later? |
|---|---|---|---|---|---|
| **Kinesis Data Streams** | The stream | Hidden (AWS-managed) | **Shard** (1MB/s in, 2MB/s out) | 3 AZs, automatic | Yes — split/merge shards, or use On-Demand |
| **Kafka / MSK** | Broker cluster | **Broker** | **Partition** | Replication factor (set to 3) | Partitions: increase only (and it breaks key ordering). Brokers: yes |
| **OpenSearch** | Domain | **Data / master / ingest node** | **Shard** (10–50 GB each) | Replica shards | **Primary shards: no** (needs reindex). Replicas: yes |
| **Redshift** | Cluster | **Leader + compute nodes** | **Slice** (per node) | Managed storage (RA3) | Yes — resize (elastic or classic) |
| **EMR / Spark** | EMR cluster | **Primary / core / task** | **Partition** (of the RDD/DataFrame) | HDFS replication ×3 (S3 for persistence) | Yes — `repartition`/`coalesce`, add/remove nodes |
| **EKS / Kubernetes** | K8s cluster | **Node** (EC2/Fargate) | **Pod** | Deployment replicas | Yes — scale anytime |

**The three questions that transfer to every one of them:**
1. **How is a record assigned to a partition/shard?** (Hash of a key, usually.) → determines ordering and skew.
2. **What is the throughput or size limit per unit?** → determines how many you need.
3. **Can you change the count later, and what breaks if you do?** → determines how carefully you must choose up front.

Answer those three for any distributed system and you can reason about it before you've read the docs.

---

## 13. Exam-day quick reference

**Phrases → answers.** These mappings resolve a large share of DEA-C01 questions:

| Question says… | Think… |
|---|---|
| "Least operational overhead" / "serverless" | Glue, Athena, Firehose, Lambda, Step Functions, EMR Serverless |
| "Fine-grained control over Spark/Hadoop versions" | EMR |
| "Near real-time" (seconds–minutes) | Firehose, or micro-batch |
| "Real-time" (sub-second) + custom logic | KDS + Flink/Lambda |
| "Multiple independent consumers" / "replay" | Kinesis Data Streams (or MSK) |
| "Just deliver to S3/Redshift/OpenSearch" | Firehose |
| "Kafka API compatibility" / "existing Kafka apps" | MSK |
| "Row-level updates/deletes on S3" / "ACID on the lake" / "GDPR delete" | **Iceberg** |
| "Column-level or row-level access to lake tables" | **Lake Formation** |
| "Reduce Athena cost" | Parquet + partition + column pruning + compression |
| "Query planning slow, huge number of partitions" | **Partition projection** |
| "Millions of small files" | Compaction (`OPTIMIZE`), coarser partitions, bigger Firehose buffer |
| "Who accessed this data?" | **CloudTrail data events** |
| "Consumer falling behind" | `IteratorAgeMilliseconds` alarm |
| "Data never traverses the internet" | **VPC endpoints** (gateway for S3, interface for the rest) |
| "Automatically discover PII" | **Macie** |
| "Rotate database credentials" | **Secrets Manager** |
| "Validate data quality with minimal code" | **Glue Data Quality** (Deequ) |
| "Analytics on Aurora with no pipeline" | **Zero-ETL to Redshift** |
| "Existing Airflow DAGs" | **MWAA** |
| "Unknown/changing S3 access patterns" | **S3 Intelligent-Tiering** |
| "Cannot be deleted for N years" | **S3 Object Lock, Compliance mode** |
| "Spark job: one task takes forever" | **Data skew** → AQE skew join or salting |
| "Small dimension table join is slow" | **Broadcast join** (Spark) / **DISTSTYLE ALL** (Redshift) |
