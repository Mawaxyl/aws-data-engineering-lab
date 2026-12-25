# Project 1 — The Batch Lakehouse
## CityMove Analytics · account `825100876987` · eu-west-1 (Ireland)

**Written:** 2 December 2026
**Prereq:** P0 complete — VPC `vpc-0ef6d0eb9ae1c5477`, SSO profile `cm-dev`, budgets live
**Budget for this project:** under **$3** all-in. Most of that is Glue job runtime.

---

## 1. The business problem (read this properly — it drives every technical choice)

> **CityMove Analytics** sells a demand-and-revenue dashboard to city transport authorities.
>
> The data arrives as monthly trip-record files from the city's taxi regulator. The ops team needs three things:
>
> 1. **Daily trip volume and revenue by pickup zone** — the core of the dashboard.
> 2. **The effect of the new congestion charge** on trips into the central business district. The charge started in January 2025, and the regulator added a new column to the files to carry it. The older files do not have that column.
> 3. **A history they can trust.** The regulator *re-publishes corrected files* for past months, sometimes two or three months later. The current process appends every file it is given, so a re-publish silently double-counts that month's revenue. Finance caught it last quarter. It cannot happen again.

Three business requirements, three technical consequences:

| Business requirement | What it forces you to build | Concept it teaches |
|---|---|---|
| Daily revenue by zone | A curated aggregate table, joined to a zone dimension | Partitioning, join strategy, gold layer |
| New column from Jan 2025 | A table format that tolerates a schema change mid-history | **Schema evolution** |
| Re-published files must not double-count | An **upsert** (`MERGE`), not an append | **ACID transactions, idempotency** |

**That third row is the whole reason Apache Iceberg exists in this project.** Not because it's fashionable. Because a plain Hive-style table physically cannot do a correct upsert, and your finance team found out the hard way.

When you write the blog post, lead with the double-counting. Everyone writes "I used Iceberg." Almost nobody writes "here is the invoice that made Iceberg necessary."

---

## 2. The data

**Source:** NYC Taxi & Limousine Commission (TLC) Trip Record Data — the most-used public dataset in data engineering, free, no signup, no API key, published monthly with a ~2-month lag.

- **Page:** https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- **File pattern:** `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet`
- **Zone dimension:** `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv`
- **Data dictionary:** `https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf`
- **Latest month available right now:** `2026-09`

### Which files you download, and why exactly these

| File | Rows (approx) | Why this one |
|---|---|---|
| `yellow_tripdata_2024-12.parquet` | ~3.6M | **Does NOT have `cbd_congestion_fee`.** This is your "old schema" month. |
| `yellow_tripdata_2025-01.parquet` | ~3.5M | **First month WITH `cbd_congestion_fee`.** The schema change happens right here. |
| `yellow_tripdata_2025-02.parquet` | ~3.4M | Second new-schema month, so partitioning has something to partition. |
| `taxi_zone_lookup.csv` | 265 | The dimension table. 265 rows — a deliberately tiny table, so you can see what Spark does with a small join. |

**Total: about 150 MB, ~10.5 million rows.** Big enough that Spark is doing real work and a bad query actually costs you money. Small enough that a Glue job finishes in 3–5 minutes and the whole project stays under $3.

Later in Phase 3 you add `2025-03` through `2025-06` to prove the pipeline scales and to make the re-publish test realistic. Don't download them yet.

> **The single most valuable property of this dataset for your purposes:** the regulator really did add a column in January 2025 (`cbd_congestion_fee`, for the Manhattan congestion charge). You are not simulating schema drift with a contrived example. It is in the real files, and you will hit the real error it causes.

---

## 3. Target architecture

```
                         ┌─────────────────────────────────────────┐
  TLC CloudFront CDN ───▶ │  your laptop  (download + verify)       │
  (public, no auth)       └──────────────────┬──────────────────────┘
                                             │ aws s3 cp
                                             ▼
  ╔══════════════════════════════════════════════════════════════════════════╗
  ║  BRONZE  —  s3://citymove-raw-825100876987/                              ║
  ║  tlc/yellow/ingest_month=2024-12/yellow_tripdata_2024-12.parquet         ║
  ║  tlc/yellow/ingest_month=2025-01/...                                     ║
  ║  tlc/zones/taxi_zone_lookup.csv                                          ║
  ║  Immutable. Exactly as the regulator sent it. Never edited, never deleted.║
  ╚═══════════════════════════════╤══════════════════════════════════════════╝
                                  │
                   ┌──────────────┴───────────────┐
                   │  Glue Crawler                │   infers schema + partitions
                   │  citymove-raw-yellow-crawler │
                   └──────────────┬───────────────┘
                                  ▼
                   ┌──────────────────────────────┐
                   │  AWS Glue Data Catalog       │   the metastore.
                   │  db: citymove_raw            │   No data. Only table definitions.
                   └──────────────┬───────────────┘
                                  │
         ┌────────────────────────┴─────────────────────────┐
         ▼                                                  ▼
  ┌─────────────┐                             ┌──────────────────────────────┐
  │   Athena    │  ad-hoc SQL                  │  Glue ETL job (PySpark)      │
  │  (Trino)    │  ◀── this is where you SEE   │  citymove-silver-trips       │
  └─────────────┘      the schema break        │  Glue 5.0 · 2× G.1X          │
                                               └──────────┬───────────────────┘
                                                          │  1. read + normalise
                                                          │  2. ◀ Glue Data Quality
                                                          │       (DQDL ruleset)
                                                          │  3. MERGE INTO  ← ACID
                                                          ▼
  ╔══════════════════════════════════════════════════════════════════════════╗
  ║  SILVER  —  s3://citymove-lake-825100876987/silver/trips/                ║
  ║  Apache ICEBERG table  ·  citymove_silver.trips                          ║
  ║  PARTITIONED BY month(pickup_ts)   ← hidden partitioning                 ║
  ║  One row per trip. Deduplicated by surrogate key. Re-runnable.           ║
  ║  Carries snapshots → time travel, rollback, schema evolution.            ║
  ╚═══════════════════════════════╤══════════════════════════════════════════╝
                                  │  Glue ETL job: citymove-gold-daily-zone
                                  ▼
  ╔══════════════════════════════════════════════════════════════════════════╗
  ║  GOLD  —  s3://citymove-lake-825100876987/gold/daily_zone_revenue/       ║
  ║  Iceberg  ·  citymove_gold.daily_zone_revenue                            ║
  ║  trip_date × pickup_zone → trips, revenue, avg_fare, congestion_fee_total ║
  ║  ~250k rows. This is what the dashboard reads.                           ║
  ╚═══════════════════════════════╤══════════════════════════════════════════╝
                                  ▼
                           Athena  /  (QuickSight in P8)

  ───────────────────────── cross-cutting ─────────────────────────
  Step Functions  citymove-p1-batch       orchestrates crawler → DQ → silver → gold
  SNS             citymove-p1-alerts      email on any failure
  CloudWatch      /aws-glue/jobs/output   logs, DPU metrics, one alarm
  CloudFormation  p1-lakehouse.yaml       the whole thing as code, in Phase 6
  IAM             CityMoveGlueServiceRole least-privilege, built up by discovery
```

**Note what is NOT in this architecture:** no EMR, no Kinesis, no MSK, no Redshift, no NAT Gateway. Those come in P2–P9. P1 is deliberately the cheapest possible shape of a complete, production-honest batch pipeline. Everything here is serverless and everything here is pay-per-use.

---

## 4. Service inventory — what you will actually touch

| Service | What you do with it in P1 | DEA-C01 domain |
|---|---|---|
| **Amazon S3** | 3 buckets, prefix design, lifecycle rules, storage classes, gateway endpoint from P0 | 2 — Data Store Management |
| **AWS Glue Data Catalog** | 3 databases, crawler-created and DDL-created tables | 2 |
| **AWS Glue Crawler** | schema + partition inference, the single-schema option, scheduling | 1 — Ingestion & Transformation |
| **AWS Glue ETL (PySpark)** | 2 jobs, Glue 5.0, worker sizing, bookmarks, job parameters | 1 |
| **Apache Iceberg** | table creation, hidden partitioning, MERGE, time travel, schema evolution, compaction | 2 |
| **Amazon Athena** | workgroup, result location, DDL, DML, `$snapshots`, `OPTIMIZE`, `VACUUM`, bytes scanned | 1, 2 |
| **AWS Glue Data Quality** | DQDL ruleset, the quality gate pattern, publishing results to CloudWatch | 3 — Data Operations |
| **AWS Step Functions** | state machine, `.sync` integrations, async polling loop, Retry, Catch | 1, 3 |
| **Amazon SNS** | topic, email subscription, failure notification | 3 |
| **Amazon CloudWatch** | Glue log groups, Spark UI, one metric alarm | 3 |
| **AWS IAM** | service role, trust policy, resource-scoped S3 policy, `PassRole` | 4 — Security & Governance |
| **AWS CloudFormation** | the entire stack as one template, deployed into a clean namespace | 1 |
| **PySpark / Apache Spark** | DataFrame API, Spark SQL, partitioning, broadcast joins, the Spark UI | 1 |

That is **13 services and roughly 60% of DEA-C01 Domains 1 and 2**, in one project, for under $3.

---

## 5. The six phases

Each phase is a self-contained session with a clean stopping point. If you only have an hour, do one phase. If you have a weekend morning, do two or three. **Do not start a phase you cannot finish**, because the stopping points are where I've put the "nothing is running, nothing is billing" checks.

| Phase | What you build | Time | Cost added | Stops at |
|---|---|---|---|---|
| **1** | Buckets, prefix layout, lifecycle, data landed in bronze | 50 min | ~$0.01 | Data in S3, verified, nothing running |
| **2** | Glue role, database, crawler, Athena workgroup, first SQL — **and the schema break** | 70 min | ~$0.20 | A catalog you can query, and one deliberate, understood failure |
| **3** | The Iceberg silver table + the PySpark Glue job + MERGE + time travel | 90 min | ~$1.00 | `citymove_silver.trips` correct and re-runnable |
| **4** | Glue Data Quality — DQDL ruleset, the gate, the quarantine path | 60 min | ~$0.40 | A job that refuses to publish bad data |
| **5** | Gold table, Step Functions orchestration, SNS alerts, CloudWatch alarm | 80 min | ~$0.50 | One click runs the whole pipeline end to end |
| **6** | CloudFormation for all of it, teardown, blog post, portfolio entry | 90 min | ~$0.30 | Stack deletes clean. Repo tells the story. |

**Total: about 7 hours of focused work, spread over as many sessions as you like.**

I am writing the guides **two phases ahead, not all six at once.** That is deliberate, and P0 is why: the v1 guide I wrote for P0 was wrong in five places because I had guessed what your account would look like instead of waiting to see it. The same risk applies here — what the Glue console offers you, which Glue versions appear in the dropdown, and exactly how the crawler handles those two schemas are all things I'd rather react to than predict. Phases 1 and 2 are attached now. Phase 3 gets written when you tell me Phase 2 is done and what you saw.

---

## 6. Cost model — line by line

I would rather over-explain this than have you surprised. Prices are eu-west-1, December 2026.

| Item | Unit price | Your usage | Cost |
|---|---|---|---|
| S3 Standard storage | $0.023/GB-month | ~1 GB (150 MB bronze + silver + gold + metadata) | **$0.02/mo** |
| S3 PUT requests | $0.005 / 1,000 | ~3,000 (Spark writes many small files) | **$0.02** |
| S3 GET requests | $0.0004 / 1,000 | ~20,000 | **$0.01** |
| Glue Crawler | $0.44 / DPU-hour, 2 DPU, **minimum billed duration per run** (see note 1) | 5 runs | **~$0.75** |
| Glue ETL job (Glue 5.0) | $0.44 / DPU-hour, 1-minute minimum | 2× G.1X (2 DPU) × ~4 min × 15 runs | **$0.88** |
| Glue Data Quality | billed as Glue ETL DPU-hours | included above | **$0.00** |
| Athena | $5 / TB scanned, 10 MB minimum per query | ~60 queries × ~200 MB | **$0.06** |
| Step Functions | $0.025 / 1,000 state transitions, first 4,000/mo free | ~200 | **$0.00** |
| SNS email | first 1,000 notifications free | ~20 | **$0.00** |
| CloudWatch Logs | 5 GB/mo ingest free | ~200 MB | **$0.00** |
| **Total** | | | **≈ $2.50** |

Prices checked against the AWS Glue and Athena pricing pages on 3 December 2026. Both pages state rates without naming a region, and both warn that pricing varies by region — so treat every figure above as an estimate and let Cost Explorer be the authority. Verifying my arithmetic against your own bill after Phase 2 is a five-minute habit worth having.

### The three things that could actually hurt you

1. **The Glue crawler's minimum billed duration.** A crawler run that finishes in 45 seconds does **not** cost you 45 seconds. AWS has long applied a per-run minimum — historically documented as 10 minutes — which at 2 DPU works out to about **$0.15 a run** however fast it finishes. The current pricing page states only the $0.44/DPU-hour rate and no longer spells the minimum out, so treat $0.15 as an estimate and **check your own Glue line in Cost Explorer after Phase 2** rather than trusting my arithmetic. Either way the conclusion is the same: running a crawler "just to check" eight times costs real money. **Set it to on demand, never a schedule, and run it only when the S3 layout has actually changed.** In Phase 5 you stop using crawlers entirely for silver and gold, because Iceberg maintains its own metadata.

2. **A Glue job you leave in a retry loop.** Glue retries a failed job automatically. Default `MaxRetries` on a console-created job is 0, but if you set it to 3 and the job fails at minute 8 each time, that's 4 × 8 min × 2 DPU = $0.47 for nothing. **Keep `MaxRetries` at 0 for the whole of P1.** You want to see failures, not have them papered over.

3. **`SELECT *` on the bronze table in Athena with no partition filter.** 150 MB is only $0.0008, so right now it's harmless — which is exactly why it's the right time to build the habit. Every Athena query you write in this project gets a partition predicate, and you check "Data scanned" in the console every single time. When the table is 2 TB in P6, the habit will already be there.

   One correction to a thing everybody believes: **failed Athena queries are free, but cancelled ones are not.** A cancelled query is billed for whatever it had already scanned when it stopped. So hitting Cancel caps the damage, it doesn't undo it — which is why the workgroup's hard scan cap in Phase 2 matters more than your reflexes do.

### Your existing safety net, unchanged

- `citymove-daily-tripwire` — $2/day
- `citymove-monthly` — $30, with the forecast alert
- Cost Anomaly Detection monitor

A full day of P1 work should show about **$0.50** in Cost Explorer. If you see $2, something is running that shouldn't be. The usual suspect is a Glue job in a retry loop or a Glue interactive session you forgot to stop.

> **New rule for P1:** Glue **interactive sessions** (the notebook experience in Glue Studio) **default to 5 DPU** — that is **$2.20 an hour** — with a 2-DPU minimum, and they bill *while idle*, not only while a cell is running. Open one on a Friday, forget the tab, and Monday's invoice is the lesson. They are by far the easiest way to spend $20 by accident in this project.
>
> If you open one: set the worker count to the 2-DPU minimum, set `--idle-timeout 15`, and **stop it deliberately** rather than closing the browser tab. Phase 3 shows the exact settings. `aws glue list-sessions` is in both verify scripts for this reason.
>
> For most of P1 you don't need them at all — you'll develop against local files in the Glue Docker image, for free.

---

## 7. Local development — free, fast, and where you should actually write the code

Every minute you spend debugging a typo by submitting a Glue job is 2 DPU-minutes you paid for and about 90 seconds of cold-start you waited for. Don't do that.

AWS publishes the exact Glue runtime as a Docker image. You develop and test on your laptop against local files for free, then submit the finished script.

```bash
docker pull public.ecr.aws/glue/aws-glue-libs:5
```

That image contains the same Spark, the same Python, the same Glue libraries and the same preloaded Iceberg, Hudi and Delta Lake jars as Glue 5.0 in the cloud. Phase 3 walks through using it. The headline:

```bash
docker run -it --rm \
  -v ~/.aws:/home/hadoop/.aws \
  -v "$PWD":/home/hadoop/workspace/ \
  -e AWS_PROFILE=cm-dev \
  --name glue_local \
  public.ecr.aws/glue/aws-glue-libs:5 \
  spark-submit /home/hadoop/workspace/src/glue_silver_trips.py
```

**Which Glue version to use.** As of now the dropdown offers 5.0, 5.1 and 6.0:

| Glue version | Spark | Python | Iceberg |
|---|---|---|---|
| 5.0 | 3.5 | 3.11 | 1.7.1 |
| 5.1 | 3.5 | 3.11 | 1.10.0 |
| 6.0 | 4.1.1 | 3.13 | 1.11.0 |

**Use 5.0 for all of P1.** Not because it's better — because every blog post, Stack Overflow answer and AWS doc example you will search for while debugging was written against it, and in a learning project the value of matching the documentation beats the value of being current. Once the pipeline works end to end in Phase 6, bump the job to 6.0 and see what breaks. Spark 4 changed some default behaviours. *That* is a blog post almost nobody has written.

---

## 8. What "done" looks like

By the end of Phase 6 you can hand someone a link and they can see:

- [ ] A public repo with the whole pipeline as code, plus a `NOTES.md` of every error and its real cause
- [ ] `citymove_gold.daily_zone_revenue` answering all three of the business questions in section 1
- [ ] Proof the pipeline is **idempotent**: run it twice on the same input, row counts identical
- [ ] Proof of **time travel**: a query of the table as it was before the last run
- [ ] Proof of **schema evolution**: one table spanning the December-2024 and January-2025 schemas, with no backfill and no reload
- [ ] A **failing** data quality run that stopped bad rows from reaching gold, and the SNS email it sent
- [ ] `cloudformation delete-stack` leaving $0.00 behind
- [ ] Two blog posts: *"The invoice that made me adopt Iceberg"* and *"Why my Athena query returned HIVE_PARTITION_SCHEMA_MISMATCH"*
- [ ] An architecture diagram that matches what you actually built

---

## 9. Start here

Open **`P1-PHASE-1-land-the-data.md`**.

Before you do, two things from P0 that are now due:

1. **Cost allocation tags.** Billing → Cost allocation tags → activate `project`, `owner`, `env`. It has been well over 24 hours since the VPC was tagged, so they will be there now. Do this before you create P1's resources, or P1's first day of spend won't be attributable.
2. **`aws sso login --profile cm-dev`.** Your token is long expired.

```bash
aws sso login --profile cm-dev
aws sts get-caller-identity --profile cm-dev
```

Expect an ARN containing `AWSReservedSSO_DataEngineer_`. If you get `Token has expired`, that is the system working as designed.
