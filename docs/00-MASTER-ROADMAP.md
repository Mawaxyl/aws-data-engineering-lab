# AWS Data Engineering — Portfolio Program & Master Roadmap

**For:** Mukthar
**Goal:** Pass AWS Certified Data Engineer – Associate (DEA-C01) *and* have five real, blog-worthy systems you can defend in an interview.
**Assumption I made (you skipped the setup questions):** budget-conscious, serverless-first, teardown after every session. Everything below is designed to cost under ~$15/month if you follow the teardown steps. Where a provisioned/cluster version teaches you something the serverless one hides (nodes, shards, brokers), I flag it as an **optional paid burst** with an hour-scale cost.

---

## 0. Exam reality check (verified Aug 2026)

DEA-C01 is 65 questions (50 scored, 15 unscored), passing score 720/1000, compensatory scoring. Four domains:

| Domain | Weight | What it really tests |
|---|---|---|
| 1. Data Ingestion and Transformation | **34%** | Glue, Kinesis, MSK, Lambda, EMR/Spark, Step Functions, DMS, AppFlow, orchestration, idempotency, error handling |
| 2. Data Store Management | **26%** | S3 + storage classes, Redshift, DynamoDB, RDS/Aurora, Iceberg/S3 Tables, partitioning, compression, schema evolution, cataloging |
| 3. Data Operations and Support | **22%** | CloudWatch, CloudTrail, Athena, QuickSight, data quality (Deequ / Glue Data Quality), troubleshooting, cost tuning |
| 4. Data Security and Governance | **18%** | IAM, KMS, Lake Formation, VPC/endpoints, Macie, Secrets Manager, encryption in transit/at rest, logging & audit |

**Reading the weights correctly:** ingestion + storage = 60% of the exam. That's why Projects 1 and 2 are the heaviest, and why I put Lake Formation and IAM *inside* every project instead of as a bolt-on at the end.

**Naming trap you must know:** "Kinesis Data Analytics" is the old name. The service is now **Amazon Managed Service for Apache Flink** (MSF). Old exam dumps and half the internet still say KDA. Same for "Kinesis Data Firehose" → officially **Amazon Data Firehose**. The exam has been updated; blogs haven't.

---

## 1. The five projects

Each project is a fictional but realistic business with a real public dataset. You build it, tear it down, and write a blog post about it.

### Project 1 — **NileCart Retail Lakehouse** (batch)
*A Brazilian e-commerce marketplace needs daily sales, delivery-SLA and seller-performance reporting.*

- **Data:** Olist Brazilian E-Commerce Public Dataset (Kaggle, ~100k orders, 9 CSVs with real foreign keys)
- **Shape:** OLTP (RDS Postgres) → CDC/batch extract → S3 raw → Glue/Spark → **Iceberg** tables (ACID, partitioning, schema evolution, time travel) → Athena + Redshift Serverless → QuickSight
- **Services:** S3, Glue (Crawler, Catalog, ETL, Data Quality), Athena, Iceberg, RDS, DMS, Step Functions, Lambda, SNS, CloudWatch, CloudTrail, IAM, KMS, Lake Formation, Redshift Serverless, QuickSight, CloudFormation, VPC/subnets/route tables/AZs, Deequ (via EMR Serverless)
- **Why first:** it covers Domains 1, 2 and 4 in one system, and it's the project hiring managers understand instantly.
- **Duration:** ~3 weeks part-time. **Cost if torn down:** ~$3–8.

### Project 2 — **PulseRide Streaming Telemetry** (streaming, Kinesis family)
*A ride-hailing company needs sub-minute driver positions, surge pricing signals and trip anomaly alerts.*

- **Data:** NYC TLC Trip Record Data (Parquet), **replayed as a live stream** by a Python producer — this is the trick that turns a batch dataset into a streaming one.
- **Shape:** Producer → **Kinesis Data Streams** (shards, partition keys, hot-shard problem) → two branches: (a) **Amazon Data Firehose** → S3 raw + dynamic partitioning, (b) **Managed Service for Apache Flink** (windowing, watermarks, state) → aggregates → DynamoDB + Firehose → **OpenSearch Service** dashboards
- **Services:** Kinesis Data Streams, Kinesis Producer/Consumer libs, Amazon Data Firehose, Managed Service for Apache Flink (PyFlink + SQL), Lambda (Firehose transform), DynamoDB, OpenSearch (both **provisioned domain** and **Serverless collection** — you build both to feel the difference), API Gateway, EventBridge, CloudWatch metrics/alarms, SNS, IAM, VPC
- **Concepts:** shards vs partitions, at-least-once vs exactly-once, event time vs processing time, tumbling/sliding/session windows, checkpointing, backpressure, iterator age.
- **Duration:** ~3 weeks. **Cost if torn down:** ~$5–12 (OpenSearch provisioned is the expensive bit — 4 hours only).

### Project 3 — **MetroGrid IoT on Kafka/MSK** (streaming, Kafka family)
*A smart-meter utility ingests device readings and must land them in a lakehouse plus a transactional store.*

- **Data:** Synthetic smart-meter generator (I give you the script) + weather data from Open-Meteo API for enrichment.
- **Shape:** Producers → **MSK Serverless** (topics, partitions, consumer groups, offsets) → **MSK Connect** (S3 sink connector, Debezium source connector from RDS) → Flink on MSF reading Kafka → Iceberg on S3 → Athena
- **Services:** Amazon MSK (Serverless primary; **provisioned cluster as a 3-hour paid burst** so you actually see brokers, AZ placement, replication factor, ISR), MSK Connect, Schema Registry (Glue Schema Registry), Debezium CDC, RDS, Flink, Iceberg, Lake Formation, PrivateLink/VPC endpoints, IAM auth for Kafka (SASL/IAM), Secrets Manager
- **Concepts:** Kafka vs Kinesis (the #1 exam comparison), partitions vs shards, retention, replication factor, ISR, consumer lag, log compaction, exactly-once with idempotent producers.
- **Duration:** ~2.5 weeks. **Cost if torn down:** ~$10–25 (MSK is the priciest thing in this program; MSK Serverless bills per hour of cluster existence, so tear it down *the same day*).

### Project 4 — **BigWave Analytics on EMR + Kubernetes** (big data workloads)
*A media company processes hundreds of GB of clickstream logs and needs cost-optimised Spark.*

- **Data:** Common Crawl news sample or Amazon Reviews (multi-GB) from the AWS Registry of Open Data — free, in-region S3, no download needed.
- **Shape:** Raw → **EMR Serverless** PySpark jobs → Iceberg → Athena; then the *same job* re-run on **EMR on EKS** so you learn Kubernetes-hosted Spark; Hive metastore vs Glue Catalog comparison; **Deequ** for large-scale data quality
- **Services:** EMR Serverless, EMR on EC2 (one 2-hour burst: master/core/task nodes, instance fleets, Spot), **EMR on EKS**, Amazon EKS, Kubernetes (namespaces, pods, service accounts, IRSA), Spark/PySpark tuning (partitions, shuffle, broadcast joins, AQE, skew), Hive, Deequ, Glue Catalog, Step Functions, Athena, S3 storage classes + lifecycle
- **Concepts:** cluster vs serverless, node types, executors vs cores, OLAP file formats, predicate pushdown, small-file problem, compaction.
- **Duration:** ~3 weeks. **Cost if torn down:** ~$8–20.

### Project 5 — **The Control Plane** (governance, IaC, observability, cost)
*Not a new pipeline — you industrialise the previous four.*

- **Shape:** Everything from Projects 1–4 redeployed from **CloudFormation** (and one Terraform variant), a shared VPC network stack, Lake Formation fine-grained access (column + row-level, LF-Tags), CloudTrail data events → Athena queries over your own audit logs, CloudWatch dashboards + composite alarms + SNS, AWS Budgets, and a **generated architecture diagram set** for every project.
- **Services:** CloudFormation (nested stacks, parameters, outputs, exports, change sets, drift detection), Terraform, Lake Formation, IAM (roles, trust policies, permission boundaries, condition keys), KMS, CloudTrail, CloudWatch, SNS, Budgets, Cost Explorer, VPC (subnets, route tables, IGW/NAT, gateway vs interface endpoints, security groups vs NACLs), Macie, Secrets Manager
- **Duration:** ~2 weeks. **Cost:** ~$2.

---

## 2. Coverage matrix — every item you listed

| Your item | P1 | P2 | P3 | P4 | P5 | Handbook § |
|---|:--:|:--:|:--:|:--:|:--:|---|
| Batch | ● | | | ● | | 2.1 |
| Streaming | | ● | ● | | | 2.2 |
| EMR | | | | ● | | 5.3 |
| Glue | ● | ○ | ○ | ○ | | 5.2 |
| Kinesis (all) | | ● | | | | 6.1–6.4 |
| Lake Formation | ● | | ○ | | ● | 8.3 |
| Spark / Apache Spark | ● | | | ● | | 5.4 |
| PySpark | ● | | | ● | | 5.4 |
| Step Functions | ● | ○ | | ● | ● | 7.1 |
| RDS | ● | | ● | | | 3.2 |
| Kubernetes / EKS | | | | ● | | 5.5 |
| CloudFormation | ● | ● | ● | ● | ● | 9.1 |
| Lambda | ● | ● | ○ | | | 7.2 |
| Deequ | ● | | | ● | | 10.2 |
| SNS | ● | ● | | | ● | 7.3 |
| CloudTrail | | | | | ● | 10.4 |
| CloudWatch | ● | ● | ● | ● | ● | 10.3 |
| AWS service diagrams | ● | ● | ● | ● | ● | 11 |
| VPC / route tables / AZ | ● | ○ | ● | ● | ● | 4.1–4.4 |
| IAM | ● | ● | ● | ● | ● | 8.1 |
| Athena | ● | | ● | ● | | 5.1 |
| Iceberg | ● | | ● | ● | | 3.5 |
| ACID | ● | | ● | | | 3.4 |
| Partitioning | ● | ● | ● | ● | | 3.6 |
| Indexing | ● | | | | | 3.7 |
| Hive | | | | ● | | 5.6 |
| S3 | ● | ● | ● | ● | ● | 3.1 |
| Redshift | ● | | | | | 3.3 |
| QuickSight | ● | ○ | | | | 10.1 |
| Flink / Apache Flink | | ● | ● | | | 6.5 |
| API / API Gateway | | ● | ○ | | | 7.4 |
| Big data workloads | | | | ● | | 5.4 |
| Kafka / Apache Kafka | | | ● | | | 6.6 |
| OLAP vs OLTP | ● | | ● | ● | | 2.3 |
| Kinesis Data Streams | | ● | | | | 6.1 |
| Kinesis Data Firehose | | ● | | | | 6.2 |
| Kinesis Data Analytics | | ● | | | | 6.3 |
| Amazon MSK / MSK Connect / MSK Serverless | | | ● | | | 6.7–6.9 |
| OpenSearch (server + serverless) | | ● | | | | 6.10 |
| Nodes, Clusters, Shards | | ● | ● | ● | | 12 |

● = primary  ○ = secondary appearance

---

## 3. Prerequisites — do these before Project 1

**Day 0 checklist (about 3 hours):**

1. **AWS account with a hard cost guardrail.**
   - Create account → immediately enable MFA on root → create an IAM user `mukthar-admin` in an `Admins` group with `AdministratorAccess` → never use root again.
   - Billing console → **Billing preferences** → turn on "Receive Free Tier alerts" and "Receive Billing alerts".
   - **AWS Budgets** → create a monthly cost budget of $20 with alerts at 50%/80%/100% to your email. Do this *first*, not later.
   - Cost Explorer → enable (takes 24h to populate).

2. **Local toolchain.** On your machine:
   ```bash
   # AWS CLI v2
   curl "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o awscliv2.zip
   unzip awscliv2.zip && sudo ./aws/install
   aws --version

   # Core tools
   python3 -m venv ~/.venvs/awsde && source ~/.venvs/awsde/bin/activate
   pip install boto3 pandas pyarrow duckdb awswrangler pyspark==3.5.1 great-expectations
   # Docker (for local Postgres, Kafka, Flink, LocalStack, Spark)
   # Terraform + AWS SAM + eksctl + kubectl for later projects
   ```

3. **Configure credentials properly** (this is an exam topic too):
   ```bash
   aws configure --profile awsde
   export AWS_PROFILE=awsde
   aws sts get-caller-identity   # must return your IAM user ARN
   ```

4. **Pick one region and stay there.** Use `us-east-1` — cheapest, every service launches there first, and all the public datasets (Registry of Open Data) live there so S3 transfer is free. Mixing regions is the #1 cause of mysterious costs and "service not available" errors.

5. **Create the shared foundation stack** (Project 5's VPC template, deployed early — Project 1 guide gives you the file).

6. **Set up your GitHub repo now**, not at the end:
   ```
   aws-data-engineering-portfolio/
   ├── 00-shared-infra/
   ├── 01-nilecart-lakehouse/
   ├── 02-pulseride-streaming/
   ├── 03-metrogrid-kafka/
   ├── 04-bigwave-emr/
   ├── 05-control-plane/
   ├── docs/            # architecture diagrams (.drawio + .png)
   └── blog/            # markdown drafts
   ```
   Every project folder gets: `README.md`, `infra/` (CFN/Terraform), `src/`, `data/`, `screenshots/`, `teardown.sh`.

---

## 4. Cost discipline — the rules that keep this under $15/month

1. **Every project has a `teardown.sh` and you run it the same day.** Not "tomorrow."
2. **The four things that will silently bankrupt you:** NAT Gateway (~$32/mo just existing), MSK provisioned (~$150/mo), OpenSearch provisioned domain (~$50/mo), Redshift provisioned cluster (~$180/mo). Use **VPC endpoints instead of NAT**, MSK Serverless, OpenSearch Serverless (or a `t3.small.search` single node for ≤4 hours), Redshift **Serverless** with a 8-RPU minimum and auto-pause.
3. **Kinesis Data Streams:** use **On-Demand** for learning (no idle shard cost pattern to forget about) OR provisioned 1 shard. Either way delete the stream.
4. **Glue jobs:** set `--number-of-workers 2`, worker type `G.1X`, and **always set a job timeout** (default is 48 hours — a hung job is a real bill).
5. **EMR:** Serverless only, except one deliberate 2-hour EC2-cluster burst in Project 4.
6. **S3:** your data is small, but add a lifecycle rule to expire `raw/` after 30 days anyway — it's an exam concept and good hygiene.
7. **Check `Cost Explorer` every Monday.** 5 minutes. If something is >$1/day that you didn't expect, kill it.
8. **Practice locally first.** Every Spark job, every Flink job, every dbt-style transform — get it working in Docker on your laptop, *then* run it once on AWS. The handbook gives you the local equivalent for every service.

---

## 5. Suggested schedule (12 weeks, ~10 hrs/week)

| Week | Work | Blog output |
|---|---|---|
| 0 | Prereqs, handbook §1–4, shared VPC stack | "Setting up an AWS account you won't regret" |
| 1–3 | Project 1 (NileCart Lakehouse) | 3 posts: ingestion, Iceberg/ACID, serving layer |
| 4–6 | Project 2 (PulseRide Streaming) | 3 posts: KDS & shards, Flink windows, OpenSearch |
| 7–8 | Project 3 (MetroGrid Kafka/MSK) | 2 posts: Kafka vs Kinesis, CDC with Debezium |
| 9–10 | Project 4 (BigWave EMR/EKS) | 2 posts: Spark tuning, EMR on EKS |
| 11 | Project 5 (Control Plane) | 2 posts: Lake Formation, CloudFormation patterns |
| 12 | Portfolio website + exam cram + practice exams | Launch post |

Book the exam **now** for the end of week 12. A booked date is the only thing that makes this schedule real.

---

## 6. What's in the rest of this pack

- `01-CONCEPTS-HANDBOOK.md` — every service and concept you listed: what it is, what it's *truly* for, how it differs from its neighbours, how to configure it in AWS, and how to run an equivalent locally.
- `02-PROJECT-1-GUIDE.md` — the full step-by-step build for NileCart.
- `03-BLOG-AND-WEBSITE-PLAN.md` — post templates, publishing workflow, and the portfolio site.
- Projects 2–5 guides follow.
