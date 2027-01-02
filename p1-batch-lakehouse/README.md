# P1 — Governed lakehouse for NYC taxi trips

> Part of the **CityMove Analytics** AWS data engineering lab.
> **Status:** 🟡 In progress, phases 1 to 3 of 7 done · **Used so far:** S3, Glue, Spark, Iceberg, Athena, IAM

---

## 1. Business problem

CityMove reports taxi trips and revenue to city authorities. Two things make the numbers hard to
trust: the monthly files change shape over time, and corrected files are sent again, which can
count the same revenue twice.

## 2. Architecture

Solid boxes are built. Dashed boxes are planned.

```mermaid
flowchart LR
  src[NYC TLC files] --> raw[(S3 raw<br/>original files)]
  raw --> crawl[Glue crawler]
  crawl --> cat[Glue Data Catalog]
  cat --> ath[Athena SQL]
  raw --> ath
  raw --> job[Glue Spark job]
  job --> silver[(Clean trips<br/>Iceberg)]
  silver --> ath
  silver -.-> gold[(Daily revenue<br/>per zone)]
  classDef planned stroke-dasharray: 5 5
  class gold planned
```

## 3. Progress

| Phase | What it delivers | Status |
| --- | --- | --- |
| 1 | Raw files stored safely in S3 | ✅ Done |
| 2 | Raw files queryable with SQL | ✅ Done |
| 3 | One clean trips table, using Iceberg and Spark | ✅ Done |
| 4 | Automatic data quality checks | ⚪ Next |
| 5 | Revenue table and scheduled pipeline | ⚪ Planned |
| 6 | Access rules, warehouse and dashboard: Lake Formation, Redshift, Quick Sight | ⚪ Planned |
| 7 | Everything rebuilt from CloudFormation | ⚪ Planned |

## 4. The data

| Source | Size | What it is |
| --- | --- | --- |
| [NYC TLC yellow taxi trips](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | 10,721,140 trips, 172.7 MiB | December 2024 to February 2025, Parquet |
| Taxi zone lookup (same page) | 265 zones | Turns zone numbers into names, CSV |

## 5. Results so far

**Which pickup zones earned the most in January 2025?**

| Zone | Trips | Revenue | Average per trip |
| --- | --- | --- | --- |
| JFK Airport | 146,137 | $10,573,147 | $72 |
| LaGuardia Airport* | 89,657 | $5,711,220 | $64 |
| Midtown Center | 169,977 | $3,892,581 | $23 |

*One 1.6-mile trip was recorded as $863,380. It is left out here. The quality checks in Phase 4
are there to catch rows like this.

**Reading less data costs less.** Athena charges by data read, and each query asks for January revenue:

| Filter | Data read |
| --- | --- |
| Raw files, by folder (`ingest_month`) | 5.64 MB |
| Raw files, by pickup date | 41.54 MB |
| **Clean Iceberg table, by pickup date** | **5.57 MB** |

**Loading the same files twice changes nothing.** The clean table holds 10,721,134 trips after one
run and after two.

## 6. What the data taught me

- A congestion fee column appears in January 2025, so the months do not have the same columns.
- Athena shows the missing column as blank, with no warning.
- Rows that look like duplicates are often a charge and its reversal. Deleting one breaks revenue.
- There is no trip ID, so I tested which columns identify a trip on all 10.7 million rows.

Full findings, decisions and errors: [`NOTES.md`](./NOTES.md)

## 7. Security

| Question | Answer |
| --- | --- |
| Are the buckets public? | No. All public access is blocked |
| Is the data encrypted? | Yes, at rest with SSE-S3 |
| Can the pipeline change the original files? | No. The Glue role can read the raw bucket but not write to it |
| Who can give Glue its role? | My everyday login can pass this one role, and only to Glue |

## 8. Run it

From `p1-batch-lakehouse`, in Git Bash, after `aws sso login`:

| Step | Command |
| --- | --- |
| Settings | `source scripts/p1-env.sh` |
| Download the data | `bash scripts/p1-00-download-data.sh` |
| Create the buckets | `bash scripts/p1-01-create-buckets.sh` |
| Upload | `bash scripts/p1-02-upload-raw.sh` |
| Check phase 1 | `bash scripts/p1-verify-phase1.sh` |
| Create the Glue role (admin login) | `bash scripts/p1-04-iam-glue-role.sh` |
| Create the Athena workgroup | `bash scripts/p1-06-athena-workgroup.sh` |
| Check phase 2 | `bash scripts/p1-verify-phase2.sh` |
| Create the Spark job | `bash scripts/p1-07-silver-job.sh` |

I created the database and crawler in the console. The queries are in [`sql/`](./sql/).

## 9. Cost

Under $1 so far by my estimate. The exact figure will be added from Cost Explorer.
