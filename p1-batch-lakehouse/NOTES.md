# P1 — working notes

The rule: the moment something fails, paste the **verbatim** error here with a timestamp.
Once you've fixed it, add the actual cause underneath. Don't tidy it up — the mess is the
value. Every "what broke" section and every LinkedIn gotcha comes out of this file.

---

## Template

### <date> — <short description>

**What I ran**
```
```

**Error, verbatim**
```
```

**What I thought was wrong**

**What was actually wrong**

**How I'd spot it faster next time**

---

# In my own words

**Phase 1.** I downloaded the Parquet files and put them in their folders. I read them before
uploading, to understand the columns and how the rows are grouped into blocks. Then I created
the S3 buckets, set up one folder per month, and uploaded the files.

**Phase 2.** I gave Glue a role with the policies it needs to read my raw files. Then I created
the database, and after that the crawler, which read the files and created the table. The
partitions came from the S3 folder names, so `ingest_month` became a column I could use in SQL
when I queried the table in Athena.

**An error I learned from**
- **What happened:** the verification script reported errors on things that were correct.
- **What I thought was wrong:** the resources I had built.
- **What was actually wrong:** the script. The table has one partition key, `ingest_month`,
  and three partitions, one per month. The script misread that count.
- **How I'd spot it faster next time:** check the resource directly in AWS before changing it.
  If AWS shows it is correct, fix the script.

---

# What I built and found

## Phase 1: raw files in S3 (26 Dec 2026)

**Goal:** store the regulator's original files safely, so I can always rebuild from them.

**What I built**
- `citymove-raw`: the original files. Old versions are kept, so an overwrite can be undone.
- `citymove-lake`: for the clean data (Phase 3 onwards).
- `citymove-ops`: temporary files, mostly deleted automatically.
- All three are private and encrypted, in eu-west-1.

**What I loaded:** 10,721,140 trips (172.7 MiB) and a lookup file of 265 taxi zones.

| Month | Trips | Columns |
|---|---|---|
| 2024-12 | 3,668,371 | 19 |
| 2025-01 | 3,475,226 | 20 |
| 2025-02 | 3,577,543 | 20 |

**What I found by reading the files before uploading**

1. **The files change shape.** `cbd_congestion_fee` is missing in December 2024 and present
   from January 2025. This is schema drift.
2. **Some values are impossible.** One trip is recorded as 328,827 miles long.
3. **The February file is only partly in date order.** It has 4 row groups (blocks) and some
   cover the same dates. That makes queries read more. It does not mean trips are duplicated.

## Phase 2: SQL on the raw files (27 Dec 2026)

**Goal:** query the files with SQL without copying them into a database.

**What I built, in this order**
1. A role for Glue. It can read the raw bucket but not write to it. Tested with the IAM
   policy simulator.
2. Permission (`iam:PassRole`) for my everyday login to give that role to Glue, and only Glue.
3. A database, `citymove_raw`, and a crawler that created the `yellow` table.
4. The `zones` table, which I defined myself in SQL. It has four known columns, so a
   crawler was not needed.
5. An Athena workgroup that stops any query reading more than 1 GB.

**How I checked it:** the trip counts in Athena match the original files exactly.

**What I found**

1. **Athena hides the missing column.** The table has 20 columns but December has 19.
   Athena returned a blank fee total for December with no warning. That is right here, but
   a column renamed by mistake would look the same.

2. **The month a trip arrived is not always the month it happened.**

   | How I chose January | Total | Data read |
   |---|---|---|
   | By file: `ingest_month = '2025-01'` | $89,005,026.80 | 5.64 MB |
   | By pickup date | $89,005,350.57 | 41.54 MB |

   The totals differ by $323.77. January's file has 22 trips from other months, and 32
   January trips are in the other two files. Pickup date gives the correct answer. Filtering
   by file is cheaper because Athena skips the other folders (partition pruning).

3. **Rows that look like duplicates may not be.** Two rows had the same pickup time and
   distance, but one was +$88.44 and the other -$88.44: probably a charge and its reversal.
   Deleting either would make revenue wrong.

4. **One bad row changed a business result.** A 5-minute, 1.6-mile trip from LaGuardia on
   20 January is recorded as $863,380.37. It inflated LaGuardia's revenue by about 15%.

**Business question: which pickup zones earned the most in January 2025?**

| Zone | Trips | Revenue | Average per trip |
|---|---|---|---|
| JFK Airport | 146,137 | $10,573,147 | $72 |
| LaGuardia Airport, without the bad row | 89,657 | $5,711,220 | $64 |
| Midtown Center | 169,977 | $3,892,581 | $23 |

JFK earned more than Midtown with fewer trips, because each trip is worth about three times
as much. The ranking stays the same with or without the bad row.

**Cost:** the crawler run used 0.109 DPU-hours. Actual charge: <check Cost Explorer>

## What Phases 3 and 4 need to fix

| Problem | Fix |
|---|---|
| Months have different columns | One controlled column list, using Iceberg |
| Trips are stored by arrival month | Organise them by pickup date |
| A re-sent file could count trips twice | Update existing trips instead of adding them again |
| Impossible values reach the results | Quality checks before the data is used |

## Decision for Phase 3: what identifies a trip?

The files have no trip ID, so I have to choose columns that identify one.

**My first choice:** vendor, pickup time, drop-off time, pickup zone, distance, payment type.

**Tested on all 10,721,140 trips:**

| Columns | Rows that would be merged by mistake |
|---|---|
| My first choice | 174,998 |
| My first choice, plus "is it a reversal?" | 2 |
| The same, without payment type | 6 |

Nearly all of the 174,998 were a charge and its reversal, which must both be kept.

**Final choice:** vendor, pickup time, drop-off time, pickup zone, distance, and whether the
total is negative.

- **Payment type is left out** because it can be corrected later. It differs in 9,083 of the
  184,081 charge and reversal pairs.
- **Drop-off zone is left out** for the same reason. It differs in 20,971 pairs.
- **Fare and total are left out** because they are what a corrected file would change.

---

# Errors and what caused them

### 26 Dec 2026: the checker could not find my folders

**Message**
```
WARN  found 0 partition prefixes, expected 3
```
**What was actually wrong:** the files were fine. The script passed a single `/` to AWS, and
Git Bash on Windows changed it into a Windows path.

**Fix:** work out the folder names from the full file paths.

**How I'd spot it faster next time:** list the bucket with `aws s3 ls`. If the files are
there, suspect the checker.

### 27 Dec 2026: could not create the Glue role

**Message**
```
An error occurred (ValidationError) when calling the CreateRole operation:
Value at 'description' failed to satisfy constraint
```
**What was actually wrong:** the description contained a long dash, which IAM does not accept.

**Fix:** use a normal hyphen.

**How I'd spot it faster next time:** the message names the field, `description`.
`ValidationError` means the input is wrong. A permission problem says `AccessDenied`.

### 27 Dec 2026: the checker counted my partitions wrongly

**Message**
```
FAIL  3
0 partitions registered but 3 months are in S3
```
**What was actually wrong:** the table was fine. AWS sends long lists in pages and gave a
count for each page: 3, then 0. The script read that as one value.

**Fix:** add the pages together.

**How I'd spot it faster next time:** the next line listed all three months. If two lines of
the same check disagree, suspect the checker.
