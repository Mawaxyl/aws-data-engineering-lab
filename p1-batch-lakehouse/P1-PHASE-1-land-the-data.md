# P1 · Phase 1 — Land the data
## Bronze layer: three S3 buckets, hardened, with the raw TLC files in them

**Time:** ~50 minutes · **Cost added:** about **$0.01/month** · **Compute provisioned:** none

**By the end of this phase** you will have three properly configured buckets, 10.5 million trip records in bronze, and — the part that actually matters — you will have *already found* the schema problem that would otherwise ambush you in Phase 2.

---

## Before you start — three minutes

### 1. Authenticate

```bash
aws sso login --profile cm-dev
aws sts get-caller-identity --profile cm-dev
```

The ARN must contain `AWSReservedSSO_DataEngineer_`. If you get `Token has expired`, that is the 4-hour session doing its job.

### 2. Activate cost allocation tags — the outstanding item from P0

**Billing and Cost Management → Cost allocation tags → User-defined cost allocation tags.**

Tick **`project`**, **`owner`**, **`env`** → **Activate**.

They will be listed now, because the VPC has been tagged for well over 24 hours. Do this *before* creating P1's buckets, because activation is not retroactive — spend before activation is never attributable to a tag. Activate them and P1's cost shows up as `project = p1` in Cost Explorer from day one, which is how you'll be able to say "this project cost $2.41" instead of "AWS cost $2.41."

**Screenshot this page with the three tags showing Active.** It's the image for your cost-governance blog post, and it's the kind of detail that makes a portfolio look like it was built by someone who has had to answer a finance question.

### 3. Make the project folder in your repo

```bash
cd ~/aws-data-engineering-lab/p1-batch-lakehouse
mkdir -p data/yellow data/zones data/reference infra src sql screenshots scripts
```

Then drop in the five files that came with this guide:

```bash
# from wherever you saved them
cp p1-env.sh p1-00-download-data.sh p1-01-create-buckets.sh \
   p1-02-upload-raw.sh p1-03-inspect-schemas.py \
   ~/aws-data-engineering-lab/p1-batch-lakehouse/scripts/
```

**Add `data/` to `.gitignore` right now, before your first commit:**

```bash
cd ~/aws-data-engineering-lab
printf '\n# P1 — raw data is 150MB+ and is reproducible from the CDN\np1-batch-lakehouse/data/\n' >> .gitignore
```

> **Why this matters more than it looks.** Git stores every version of every file forever. Commit a 50 MB Parquet file once and your repo is 50 MB larger permanently, even after you delete the file — the blob stays in the history. Do it three times and `git clone` takes minutes. **Data never goes in Git.** Code that fetches data goes in Git. That distinction is one of the clearest signals of whether someone has worked on a real data team.

---

## Step 1a — Download the data (10 min, mostly waiting)

```bash
cd ~/aws-data-engineering-lab/p1-batch-lakehouse
source scripts/p1-env.sh
bash scripts/p1-00-download-data.sh
```

Expected output, roughly:

```
account=825100876987  region=eu-west-1  profile=cm-dev
raw=citymove-raw-825100876987
lake=citymove-lake-825100876987
ops=citymove-ops-825100876987

==> downloading into /c/Users/.../p1-batch-lakehouse/data

  [get ] yellow_tripdata_2024-12.parquet
         ######################################### 100.0%
         57M
  [get ] yellow_tripdata_2025-01.parquet
         ...
```

### What you just downloaded, and why those exact three months

| File | What it is |
|---|---|
| `yellow_tripdata_2024-12.parquet` | ~3.6M December trips. **The last month without `cbd_congestion_fee`.** |
| `yellow_tripdata_2025-01.parquet` | ~3.5M January trips. **The first month with it** — congestion charging started 5 January 2025. |
| `yellow_tripdata_2025-02.parquet` | ~3.4M February trips. A second new-schema month, so the table has something to partition. |
| `taxi_zone_lookup.csv` | 265 rows. `LocationID → Borough, Zone, service_zone`. Your dimension table. |

The two PDFs land in `data/reference/`. **Open the yellow data dictionary now and skim it.** Two minutes. You want to have seen that `payment_type = 2` is cash and `RatecodeID = 2` is the JFK flat fare *before* you write a transformation that quietly treats them as ordinary numbers.

### If a download fails

- **403 or 404** — check the month exists on the TLC page. Data is published with a ~2-month lag; the newest month available right now is `2026-09`.
- **A file that's only a few KB** — the CDN returned an HTML error page and `curl` saved it. The script uses `--fail` to prevent this, but if you see a tiny `.parquet`, delete it and re-run.
- **Corporate network blocking CloudFront** — download the three files by clicking the links on the TLC page in a browser and move them into `data/yellow/`. The script skips anything already present.

---

## Step 1b — Read the files before AWS ever sees them (10 min)
### This is the most valuable step in the phase. Do not skip it.

```bash
pip install pyarrow
python scripts/p1-03-inspect-schemas.py
```

You'll get, for each file: the full column list with types, the row count, the row-group count, and then a **schema diff**, and then the row-group statistics.

### What to look for, in order

**1. The column list.** Nineteen or twenty columns. Note the inconsistent naming the regulator uses — `VendorID` and `PULocationID` in CamelCase, `trip_distance` and `total_amount` in snake_case, `Airport_fee` with a capital A in some months. That mess is normal and it is exactly why Phase 3's first transformation step is to lowercase every column name.

**2. The schema diff.** You should see something like:

```
  column                      2024-12     2025-01     2025-02
──────────────────────────────────────────────────────────────
  cbd_congestion_fee      --- MISSING         yes         yes

  Columns that are NOT in every file: cbd_congestion_fee
```

**Stop and look at that for a moment.** You have just found, in ten seconds and for zero dollars, the thing that will break a Hive-style table. Nobody told you. You read the file.

If the script reports *additional* drifting columns or a type clash — `airport_fee` vs `Airport_fee`, or `passenger_count` as `int64` in one file and `double` in another — note exactly what it says. That's real information about your data and I'll account for it in the Phase 3 script. The TLC page itself warns there "may be minor changes in the near future to standardize the parquet schema across all years and datasets," so some drift beyond `cbd_congestion_fee` is plausible.

**3. The row-group statistics.** For each row group you get `min`, `max` and `null_count` per column. Two possible shapes, and which one you see tells you something real:

- **Narrow, non-overlapping date ranges per row group** (row group 0 covers 1–3 January, row group 1 covers 3–6 January…) means the file is roughly sorted by time. A `WHERE pickup_ts = '2025-01-15'` predicate can then skip nearly every row group. **This is a good file.**
- **Every row group spanning the whole month** means the data is unsorted. Every row group's min/max matches any date predicate in the month, so *nothing can be pruned* — the engine reads all of it. Partitioning by month wouldn't help either, because the whole file is one month already.

That second case is the thing to internalise: **partitioning alone does not make queries fast. Sort order is what makes the statistics useful.** It's why Phase 3 sets `WRITE ORDERED BY pickup_ts` on the silver table.

Also notice `trip_distance` with a negative minimum, and `total_amount` with a negative minimum. **Negative fares, in the official regulator feed.** They're refunds and voided trips. That is not a bug in your download — it's what the data is, and it's the reason Phase 4 exists.

### Save the evidence

```bash
python scripts/p1-03-inspect-schemas.py > screenshots/phase1-schema-inspection.txt
```

Screenshot the **SCHEMA DIFF** block. That image opens the blog post.

---

## Step 1c — Create one bucket in the console (10 min)

Same philosophy as P0: **console once to learn the vocabulary, then script it.** The console teaches you what AWS calls things, which is what the exam tests. The script teaches you what's actually happening, which is what the job tests.

**S3 → Create bucket.** Check the region in the top right says **Ireland eu-west-1** before you touch anything.

| Field | Value | What it actually means |
|---|---|---|
| Bucket type | **General purpose** | Directory buckets are S3 Express One Zone — single-AZ, ~10× the price, millisecond latency. Wrong for a lake. |
| Bucket name | `citymove-raw-825100876987` | **Globally unique across every AWS account on earth.** Hence the account suffix. Also: DNS-compatible, so lowercase, no underscores, 3–63 chars. |
| Object Ownership | **ACLs disabled (recommended)** | Turns off the legacy per-object ACL system entirely. Access is then decided only by IAM and bucket policy — one model instead of two. |
| Block Public Access | **all four boxes ticked** | Belt and braces. Two of these block ACL-based exposure, two block policy-based. |
| Bucket Versioning | **Enable** | This is what makes bronze genuinely immutable. See the box below. |
| Tags | `project=p1`, `owner=mukthar`, `env=lab` | Cost attribution. You just activated these. |
| Default encryption | **SSE-S3 (SSE-S3)** | Free. SSE-KMS costs per request and is P7's topic. |
| Bucket Key | **Enable** | Costs nothing now, cuts KMS request charges if you ever switch. |
| Object Lock | **Disable** | WORM compliance storage. Genuinely immutable — you cannot delete the object even as root until the retention expires. Overkill here, and dangerous in a lab: you could create objects you literally cannot remove and cannot stop paying for. |

> ### Why versioning on bronze is not optional
>
> "Bronze is immutable" is a *convention* until something enforces it. Without versioning, the first time you run `aws s3 sync` with the arguments the wrong way round, or the regulator publishes a corrupted file over a good one, the original is gone and your replay source is gone with it.
>
> With versioning on, every overwrite creates a new version and keeps the old one. `aws s3api list-object-versions` shows you the history, and you can restore any of it.
>
> **And why it is OFF on the lake bucket:** Spark rewrites silver and gold files on every run, and Iceberg's `OPTIMIZE` rewrites them again. With versioning on, every one of those superseded files is retained and billed forever, invisible to `aws s3 ls`. People discover this through a surprise invoice. The lifecycle rule in the script (`NoncurrentVersionExpiration: 90 days`) is the other half of using versioning responsibly — it keeps history for a quarter, then reaps it.

**Create bucket.** Then look at the bucket list and notice: no size, no object count, no cost. An empty bucket is free and infinite. You have provisioned nothing.

**Screenshot the bucket's Properties tab** showing Versioning: Enabled and Default encryption: SSE-S3.

---

## Step 1d — Create all three from the script (5 min)

Now delete nothing — the script is idempotent and will simply re-assert the settings on the bucket you just made, and create the other two.

```bash
bash scripts/p1-01-create-buckets.sh
```

```
==> buckets
  [have] s3://citymove-raw-825100876987      ← the one you made by hand
  [make] s3://citymove-lake-825100876987
  [make] s3://citymove-ops-825100876987

==> versioning on the raw bucket only
  [done] s3://citymove-raw-825100876987 versioning = Enabled

==> lifecycle rules
  [done] citymove-raw-825100876987
  [done] citymove-lake-825100876987
  [done] citymove-ops-825100876987

==> prefix skeleton
  [done] s3://citymove-ops-825100876987/athena-results/
  ...
==> done. Running cost of the above: $0.00
```

### Read the script, don't just run it

Open `scripts/p1-01-create-buckets.sh` and find these four things. Each is a decision, not boilerplate:

**1. `LocationConstraint`.**
```bash
aws s3api create-bucket --bucket "$B" --region eu-west-1 \
  --create-bucket-configuration "LocationConstraint=eu-west-1"
```
Every region *requires* this except `us-east-1`, which *rejects* it. S3 predates the concept of regions, and `us-east-1` is the original endpoint, so it's the default and cannot be named. It's a genuine wart, it's a recurring exam question, and it's why so many scripts mysteriously fail when moved between regions.

**2. The three bucket roles.** Notice why there are exactly three, and why the boundaries are where they are:

| Bucket | Posture | Versioned | Lifecycle |
|---|---|---|---|
| `citymove-raw-*` | nothing may ever delete from it; only ingestion writes | **yes** | reap old versions at 90d |
| `citymove-lake-*` | Glue rewrites constantly | no | multipart hygiene only |
| `citymove-ops-*` | nothing here is precious | no | **expire everything, 3–14 days** |

Buckets are the unit a bucket policy applies to, so things with *different security postures* belong in different buckets. Silver and gold have the same posture as each other, so they share one. This is the actual design principle; "one bucket per layer" is cargo cult.

**3. The abort-incomplete-multipart-upload rule.**
```json
{"ID":"abort-incomplete-multipart-uploads","AbortIncompleteMultipartUpload":{"DaysAfterInitiation":7}}
```
S3 uploads anything over ~100 MB in parts. If an upload dies halfway, the parts that arrived **stay in the bucket, bill you monthly, and do not appear in `aws s3 ls` or in the console's object list.** The only ways to see them are `aws s3api list-multipart-uploads` and a storage-lens report. Teams discover this years later with gigabytes of invisible spend. This one rule, on every bucket you ever create, is free and prevents it. Almost nobody sets it.

**4. The zero-byte prefix markers.**
```bash
aws s3api put-object --bucket "$OPS_BUCKET" --key "athena-results/"
```
These exist only so the console *displays* the intended layout. S3 has no directories — `athena-results/` is a zero-byte object whose key ends in a slash, and the console renders it as a folder. They're documentation, not structure, and the real prefixes come into being the moment real objects are written. Knowing this is the difference between understanding S3 and using S3.

---

## Step 1e — Land the data (5 min)

```bash
bash scripts/p1-02-upload-raw.sh
```

```
==> landing trip files in s3://citymove-raw-825100876987/tlc/yellow/
  [put ] ingest_month=2024-12
  [put ] ingest_month=2025-01
  [put ] ingest_month=2025-02

==> landing the zone dimension
  [put ] tlc/zones/taxi_zone_lookup.csv
```

### The layout, and why every character of it is deliberate

```
s3://citymove-raw-825100876987/
  tlc/yellow/ingest_month=2024-12/yellow_tripdata_2024-12.parquet
  tlc/yellow/ingest_month=2025-01/yellow_tripdata_2025-01.parquet
  tlc/yellow/ingest_month=2025-02/yellow_tripdata_2025-02.parquet
  tlc/zones/taxi_zone_lookup.csv
```

**`ingest_month=2025-01`, not `2025-01` and not `january`.** The `key=value` directory naming is the **Hive-style partitioning convention**. It is a *convention*, and that's the whole point — the Glue crawler, Athena, Spark, Hive, Presto and every other engine in the ecosystem all look for `key=value` and turn `key` into a partition column with `value` as its value. Name the directory `january` and it becomes an opaque prefix: no partition column, no pruning, and a crawler that reports one unpartitioned table.

**`ingest_month`, not `pickup_month`.** This is a subtle and important distinction. `ingest_month` describes *when the file arrived*, which is a fact about your pipeline. `pickup_month` would describe *when the trips happened*, which is a fact about the data — and it isn't true, because December's file contains a handful of trips with January timestamps and vice versa. Partitioning bronze by ingest time is almost always right: it matches how files arrive, it makes "reprocess the file we got in January" expressible, and it never lies.

In silver you'll partition by **event time** (`month(pickup_ts)`), because that's what queries filter on. Bronze by arrival, silver by event. That's the pattern.

**The zone file has no partition prefix.** It's a dimension — one current version, no history. Giving it a partition key it doesn't need would be cargo cult.

---

## Step 1f — Verify (5 min)

```bash
bash scripts/p1-verify-phase1.sh
```

This runs about 35 read-only checks: buckets exist in the right region, all four public-access blocks on, encryption on, ACLs disabled, lifecycle rules present, raw versioned and the others deliberately not, every expected file present and over 10 MB, partition prefixes correct, no NAT Gateways, budgets alive, no Glue jobs or interactive sessions running, and the actual storage cost.

**Expect `FAIL 0`.**

```
────────────────────────────────────────────
  PASS 35   WARN 0   FAIL 0
────────────────────────────────────────────

Phase 1 is done. Bronze is landed, versioned, encrypted and private.
Running cost from here: about $0.01/month. No compute is provisioned.
```

> **If something FAILs, check it by hand before you change anything.** The P0 verifier reported two perfectly healthy settings as broken because of a boolean-comparison bug of mine — the AWS CLI renders JSON `true` as `True` in `--output text`, and my comparison was against `"true"`. I've lowercased every boolean in this one, but verifiers are code and code has bugs. Confirm with a direct `aws s3api get-...` call before you "fix" working infrastructure. That instinct — *verify the verifier* — is worth more than the script.

---

## Step 1g — Look at it in the console (5 min)

**S3 → `citymove-raw-825100876987` → `tlc/` → `yellow/`.**

Four things to notice, each of which is a concept rather than a UI detail:

**1. The folders aren't folders.** You see `ingest_month=2024-12/`. There is no such directory. The console split the key `tlc/yellow/ingest_month=2024-12/yellow_tripdata_2024-12.parquet` on `/` and drew you a tree. The key is one string.

**2. Switch on "Show versions"** (toggle at the top of the object list). Each object has a **Version ID**. Re-run `p1-02-upload-raw.sh` and come back: you'll have two versions of each file, the old one marked non-current. **That is bronze's immutability, made real.** Try it — it's instructive, it costs a fraction of a cent, and the lifecycle rule reaps the extra versions in 90 days.

**3. Management tab → Lifecycle rules.** Your rules are there in the UI. Read how the console describes them versus how the JSON expressed them; that translation is a skill in itself.

**4. Metrics tab → Total bucket size.** Probably still 0 B. **S3 storage metrics are delivered through CloudWatch once a day.** This is your second encounter with the "Available ≠ finished, and the console may be showing you a snapshot" lesson from P0's subnet associations. When the console shows you a number, ask when it was measured.

---

## Step 1h — Write it down and commit (5 min)

### `p1-batch-lakehouse/NOTES.md`

Append this, filled in with what you actually saw:

```markdown
### 2 Dec — P1 Phase 1, bronze landed

Buckets (eu-west-1, account 825100876987):
  citymove-raw-825100876987    versioned, SSE-S3, PAB all on, ACLs disabled
  citymove-lake-825100876987   not versioned (Spark rewrites would accumulate)
  citymove-ops-825100876987    lifecycle expires results 7d / temp 3d / logs 14d

Data: yellow_tripdata 2024-12, 2025-01, 2025-02  +  taxi_zone_lookup.csv
Rows: <paste the total from the inspect script>
Size: <paste>

FINDING — schema drift is real, and I found it before AWS did.
  cbd_congestion_fee is absent from 2024-12 and present from 2025-01.
  NYC congestion charging started 5 Jan 2025; the regulator added the column.
  Found by reading the Parquet footer with pyarrow: free, instant, authoritative.
  A crawler would have cost $0.15, taken 10 minutes and GUESSED.
  Predicted consequence: HIVE_PARTITION_SCHEMA_MISMATCH in Athena on any
  query spanning the boundary. To be confirmed in Phase 2.

FINDING — negative values in the official regulator feed.
  trip_distance min = <paste>,  total_amount min = <paste>
  Refunds and voided trips. Not a download error. This is why Phase 4 exists.

OBSERVATION — row group statistics
  <sorted / unsorted — say which, and what that implies for pruning>

Lesson: read the file before you build the pipeline. Every time, every dataset.

Running cost: ~$0.01/month. No compute provisioned.
```

### Commit

```bash
cd ~/aws-data-engineering-lab
git add -A
git commit -m "P1 Phase 1: bronze layer — 3 hardened buckets, TLC data landed

- citymove-raw (versioned), citymove-lake, citymove-ops, all eu-west-1
- SSE-S3, all public access blocked, ACLs disabled, lifecycle on all three
- Hive-style ingest_month= partitioning on bronze
- 10.5M yellow taxi trips, 2024-12 to 2025-02, + 265-row zone dimension
- Found cbd_congestion_fee schema drift by reading the Parquet footer,
  before involving a crawler

Co-Authored-By: Claude Opus 5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01Q7tofyojw7BZbr5Hfs4idm"
git push
```

---

## Phase 1 stopping point — the safety check

**Nothing is running. Nothing can run away with your bill.** Specifically:

- [ ] `p1-verify-phase1.sh` shows `FAIL 0`
- [ ] No NAT Gateways (the verifier checks)
- [ ] No Glue jobs, no Glue interactive sessions (the verifier checks)
- [ ] S3 holds ~160 MB → **$0.004/month**
- [ ] Cost allocation tags `project`/`owner`/`env` are Active
- [ ] `data/` is in `.gitignore` and the repo is still small (`du -sh ~/aws-data-engineering-lab/.git`)

You can walk away here for a week and the running cost is less than a cent.

### Screenshots to keep in `screenshots/`

| File | What it shows | Used in |
|---|---|---|
| `phase1-cost-allocation-tags.png` | the three tags Active | cost governance post |
| `phase1-bucket-properties.png` | versioning + encryption | the S3 hardening post |
| `phase1-schema-diff.png` | `cbd_congestion_fee --- MISSING` | **the Iceberg post. This is the money shot.** |
| `phase1-s3-partition-layout.png` | the `ingest_month=` prefixes | the partitioning post |
| `phase1-verify-pass.png` | PASS 35 / FAIL 0 | the repo README |

---

## What you actually learned (worth being explicit about)

1. **S3 is a flat key-value store.** Folders are a console rendering of key prefixes. Renaming a prefix is a copy-and-delete of every object, which is why Iceberg — which never renames — is faster than Hive-style commit protocols.
2. **`key=value` directory naming is the Hive partitioning convention**, and it's how every engine in the ecosystem discovers partitions.
3. **Bronze partitions by arrival time, silver by event time.** Different facts, different purposes.
4. **Versioning is what makes "immutable" true**, and it's a liability on a bucket that gets rewritten.
5. **Incomplete multipart uploads bill invisibly.** One lifecycle rule, free, on every bucket, forever.
6. **Reading the Parquet footer is free, instant and authoritative.** A crawler is slow, costs money, and guesses. Inspect first, always.
7. **Sort order, not partitioning, is what makes column statistics able to skip data.**
8. **`LocationConstraint` is required everywhere except `us-east-1`.**

---

## Next

**`P1-PHASE-2-catalog-and-athena.md`** — a Glue IAM role built by discovery, a database, a crawler, an Athena workgroup with a scan cap, and then a deliberate, fully-explained failure: you will run a query that spans December and January and watch it break, and you will know exactly why before you run it.

Tell me when Phase 1 is done and what the inspect script reported — particularly whether it found drift beyond `cbd_congestion_fee` — and I'll have Phase 3's Glue job written against your actual schema rather than my assumption of it.
