# P1 · Phase 2 — The catalog, Athena, and one deliberate failure
## Make the pile of files into a table, then prove why that isn't good enough

**Time:** ~70 minutes · **Cost added:** about **$0.50**, nearly all of it crawler runs · **Compute left running:** none

**By the end of this phase** you will have a queryable catalog, an Athena workgroup that cannot run an expensive query, a Glue service role that physically cannot corrupt your bronze layer — and you will have deliberately broken a query in a way you predicted in Phase 1, which is the real point.

---

## Before you start

```bash
cd ~/aws-data-engineering-lab/p1-batch-lakehouse
aws sso login --profile cm-dev
source scripts/p1-env.sh
bash scripts/p1-verify-phase1.sh
```

**`FAIL 0` before continuing.** Phase 2 builds on every one of those settings.

Copy in the new files that came with this guide:

```bash
cp p1-04-iam-glue-role.sh p1-05-catalog.sh p1-06-athena-workgroup.sh \
   p1-verify-phase2.sh  scripts/
cp glue-trust-policy.json glue-s3-policy.json \
   dataengineer-passrole-policy.json  infra/
cp phase2-01-explore-bronze.sql phase2-02-the-schema-break.sql \
   phase2-03-zones-ddl.sql  sql/
```

---

## Step 2a — Why the first thing we do is IAM (read this, it's 4 minutes)

You cannot create a crawler without a role for it to use, so IAM comes first. But there's a more interesting reason to slow down here.

### Try it as `cm-dev` and watch it fail

```bash
aws iam create-role --role-name test-delete-me \
  --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"glue.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
```

```
An error occurred (AccessDenied) when calling the CreateRole operation:
User: arn:aws:sts::825100876987:assumed-role/AWSReservedSSO_DataEngineer_xxxx/mukthar
is not authorized to perform: iam:CreateRole on resource: ...
```

**This is not a misconfiguration. This is PowerUserAccess working exactly as designed.**

`PowerUserAccess` is, in essence:

```json
{
  "Effect": "Allow",
  "NotAction": ["iam:*", "organizations:*", "account:*"],
  "Resource": "*"
}
```

Allow everything **except** IAM, Organizations and Account. Plus a small allow-list for `iam:ListRoles`, `iam:CreateServiceLinkedRole` and a couple of read calls.

**Why that exclusion exists.** An identity that can modify IAM can grant itself anything. It can attach `AdministratorAccess` to its own role. Any permission boundary you put on it becomes advisory. So the one thing a "power user" must not have is the ability to change the permission system — otherwise "power user" and "administrator" are the same thing with different names.

This is the **privilege escalation boundary**, and it is the single most important idea in IAM. DEA-C01 Domain 4 tests it in a dozen disguises.

So: the IAM step runs as `cm-admin`, once, and then you go back to `cm-dev` for everything else. That friction is the design, not a flaw in it.

```bash
# clean up the failed test if it somehow succeeded
aws iam delete-role --role-name test-delete-me 2>/dev/null || true
```

---

## Step 2b — The Glue service role (15 min)

### Why a service role at all?

A crawler is not run by you. You click "run"; AWS Glue — a service in a different account — reads your S3 bucket and writes to your catalog. It needs credentials to do that, and you are not going to give an AWS service your credentials.

So you create a **role**: a set of permissions with no password and no keys, which a named principal is allowed to borrow temporarily. The **trust policy** says who may borrow it. The **permission policies** say what they can do while they have it.

```
     trust policy                      permission policies
   "who may assume me"                "what I can do"
   ────────────────────               ──────────────────────
   glue.amazonaws.com        +        AWSGlueServiceRole (managed)
                                      CityMoveLakeS3Access (inline)
```

Both halves are required, and they are evaluated at different moments. This two-sided structure is the same thing you met in P0 step 8's cross-account role, where the trust policy lived in the target account and the `AssumeRole` permission in the source. **Same mechanism, different scope.** Once you see that, IAM roles stop being mysterious.

### Do it in the console first

Sign in with `cm-admin` via your access portal: `https://citymove-platform.awsapps.com/start`

**IAM → Roles → Create role.**

| Step | Choice | What's happening |
|---|---|---|
| Trusted entity type | **AWS service** | writes a trust policy with a `Service` principal rather than an account or a user |
| Use case | **Glue** | fills in `glue.amazonaws.com` |
| Permissions | tick **`AWSGlueServiceRole`** | the AWS-managed baseline |
| Role name | `CityMoveGlueServiceRole` | |
| Tags | `project=p1`, `owner=mukthar`, `env=lab` | |

**Create role.** Now open it and look at the **Trust relationships** tab:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": { "Service": "glue.amazonaws.com" },
    "Action": "sts:AssumeRole"
  }]
}
```

That's the whole thing. Six lines, and it is what makes a service role a service role.

### Now the part nobody warns you about

Open the **Permissions** tab → `AWSGlueServiceRole` → **JSON**. Find the S3 statement. It says, in effect:

```json
{
  "Effect": "Allow",
  "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
  "Resource": ["arn:aws:s3:::aws-glue-*/*", "arn:aws:s3:::aws-glue-*"]
}
```

**`aws-glue-*`.** Your buckets are called `citymove-raw-*`, `citymove-lake-*`, `citymove-ops-*`.

So the AWS-managed Glue policy gives your role **zero access to your own data.** Attach it, run a crawler, and you get:

```
Crawler failed: Access Denied (Service: Amazon S3; Status Code: 403)
```

This catches essentially everyone once. The managed policy covers the Glue API, CloudWatch Logs, and EC2 network interfaces (so Glue can place ENIs in your VPC) — but for your data buckets you must write the policy yourself. Which is correct: AWS cannot guess which buckets you intend Glue to touch.

### Add the custom policy, as a script

```bash
aws sso login --profile cm-admin
export AWS_PROFILE=cm-admin
source scripts/p1-env.sh
bash scripts/p1-04-iam-glue-role.sh
```

The script is idempotent — it finds the role you just made in the console and adds the inline policy.

### Read `infra/glue-s3-policy.json`. The important thing is what it omits.

```json
{ "Sid": "BronzeIsReadOnly",
  "Action": ["s3:GetObject", "s3:GetObjectVersion"],
  "Resource": "arn:aws:s3:::citymove-raw-825100876987/*" },

{ "Sid": "LakeIsReadWrite",
  "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
  "Resource": "arn:aws:s3:::citymove-lake-825100876987/*" }
```

**There is no `s3:PutObject` on the raw bucket.** Not for the crawler, not for the Glue jobs in Phase 3, not for anything in this pipeline.

> "Bronze is immutable" was a convention in Phase 1. It is now an **enforcement**. The pipeline cannot overwrite bronze even if a future version of your code tries to, because the credentials it runs under do not permit it.
>
> This is what "least privilege" actually means in practice, and it's a much better answer in an interview than reciting the definition: *"the role that reads raw has no write permission on raw, so a bug in my transformation cannot destroy my replay source."*

Also note `s3:ListBucket` and `s3:GetBucketLocation` are on the **bucket** ARN (no `/*`), while the object actions are on `bucket/*`. Two different resource shapes, and mixing them up is the second most common S3 policy error after the `aws-glue-*` surprise. `s3:ListBucket` on `bucket/*` silently grants nothing, and your crawler finds no files.

### Verify, properly

The script prints the role's policies. But there's a better tool — the IAM policy simulator, which answers "would this principal be allowed to do this?" without actually doing it:

```bash
ROLE_ARN="arn:aws:iam::${ACCT}:role/CityMoveGlueServiceRole"

# Should be allowed
aws iam simulate-principal-policy --policy-source-arn "$ROLE_ARN" \
  --action-names s3:GetObject \
  --resource-arns "arn:aws:s3:::${RAW_BUCKET}/tlc/yellow/x.parquet" \
  --query 'EvaluationResults[0].EvalDecision' --output text

# Should be DENIED — this is the one that matters
aws iam simulate-principal-policy --policy-source-arn "$ROLE_ARN" \
  --action-names s3:PutObject \
  --resource-arns "arn:aws:s3:::${RAW_BUCKET}/tlc/yellow/x.parquet" \
  --query 'EvaluationResults[0].EvalDecision' --output text
```

Expect `allowed` then `implicitDeny`.

**Screenshot that pair.** "I proved my pipeline cannot write to its own source of truth" is a far stronger portfolio claim than "I attached a policy," and the simulator output is the proof. Most people have never used it.

---

## Step 2c — `iam:PassRole` for your `DataEngineer` identity (10 min)

Still as `cm-admin`.

### The problem you are about to have

Back on `cm-dev`, when you try to create the crawler:

```
AccessDenied: User ... is not authorized to perform: iam:PassRole
on resource: arn:aws:iam::825100876987:role/CityMoveGlueServiceRole
```

### Why `PassRole` exists — this is worth really understanding

Creating a Glue job means telling Glue *"run this code, using this role."* You are handing a set of permissions to a service.

If anyone who could create a Glue job could name **any** role, then:

1. `cm-dev` has `PowerUserAccess` — no IAM, no admin.
2. `cm-dev` creates a Glue job whose script is `aws iam attach-role-policy --policy-arn AdministratorAccess ...`
3. `cm-dev` tells the job to run as `OrganizationAdminRole`.
4. The job runs. **`cm-dev` is now an administrator.**

`iam:PassRole` is the permission that closes that hole. It is not about what the *role* can do — it is about whether **you** are allowed to hand that role to a service. Which is exactly why it lives under `iam:` and is therefore excluded from `PowerUserAccess`.

**This is the most commonly misunderstood permission in AWS, and it comes up constantly in DEA-C01 Domain 4.** If you can explain the escalation above, you can answer any PassRole question on the exam.

### Grant it, narrowly

Because `cm-dev` comes from IAM Identity Center, you don't attach a policy to a role — you add an **inline policy to the permission set**, and Identity Center pushes it to every account the permission set is assigned to.

**IAM Identity Center → Permission sets → `DataEngineer` → Inline policy → Edit.**

Paste this (your account id is already substituted in `infra/dataengineer-passrole-policy.rendered.json`, which the script generated):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "PassOnlyTheGlueRoleAndOnlyToGlue",
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": "arn:aws:iam::825100876987:role/CityMoveGlueServiceRole",
      "Condition": {
        "StringEquals": { "iam:PassedToService": "glue.amazonaws.com" }
      }
    },
    {
      "Sid": "ReadTheRoleSoTheConsoleCanShowIt",
      "Effect": "Allow",
      "Action": ["iam:GetRole", "iam:ListRoles", "iam:ListAttachedRolePolicies",
                 "iam:ListRolePolicies", "iam:GetRolePolicy"],
      "Resource": "*"
    }
  ]
}
```

**Save**, then **Provision to AWS accounts** if it prompts you.

### Three things in that policy, each deliberate

1. **`Resource` is one specific role ARN**, not `*`. `"Resource": "*"` on `iam:PassRole` is effectively granting administrator, and it is depressingly common in real accounts. If you ever see it in a code review, that is the finding.

2. **`iam:PassedToService` restricts the *destination*.** Even with this grant, `cm-dev` cannot pass that role to EC2, or Lambda, or SageMaker. Only to Glue. Without the condition, someone could pass the Glue role to an EC2 instance they control and then use the instance's credentials to read your buckets interactively — a quieter escalation than the one above, and a real technique.

3. **The read actions are separate and scoped to `iam:`** reads only. The Glue console needs to list roles to populate its dropdown; without `iam:ListRoles` the console shows an empty list and you conclude the role wasn't created.

### Switch back to `cm-dev` and stay there

```bash
aws sso login --profile cm-dev
export AWS_PROFILE=cm-dev
source scripts/p1-env.sh
aws sts get-caller-identity
```

ARN must say `AWSReservedSSO_DataEngineer_`. **The rest of P1 runs as `cm-dev`.** The 1-hour admin session will expire by itself, which is the point of having set it to 1 hour.

---

## Step 2d — The three databases (5 min)

```bash
bash scripts/p1-05-catalog.sh
```

This creates `citymove_raw`, `citymove_silver`, `citymove_gold` and then creates and runs the crawlers. Read on before you let the crawler part finish — the options matter.

### What a Glue "database" is, precisely

**It is a namespace for table definitions.** There is no server, no storage, no connection string, no endpoint, no password. It is a folder in a metadata store.

This trips people up because the word "database" is doing a lot of lifting. The mental model that works:

```
Glue Data Catalog   ← ONE per account per region. The metastore.
  └── database      ← a namespace. citymove_raw, citymove_silver, citymove_gold
        └── table   ← columns, types, S3 location, format, partition keys
              └── partition  ← a partition value + the S3 prefix holding it
```

Three databases exist for the same reason the medallion layers exist: so a permission can be granted at the layer boundary. In P7 you'll use Lake Formation to grant analysts `SELECT` on `citymove_gold` and nothing else. If everything lived in one database that grant would be impossible without listing tables one by one.

---

## Step 2e — The crawler (15 min, 3 of them waiting)

### What a crawler is, and when it is the wrong tool

A crawler is a managed Spark job that reads a sample of objects under an S3 prefix, infers a schema and a format, finds Hive-style partitions, and writes a table definition into the catalog.

**It is the right tool when** the source is untyped (CSV, JSON), the schema is genuinely unknown, or new partitions appear over time and something has to register them.

**It is the wrong tool when** you already know the schema — which, after Phase 1, you do. It costs ~$0.15 a run, takes ten minutes, and it *guesses*. We're running it anyway because (a) you need to be able to configure one competently, it's squarely on the exam, and (b) what it guesses about our two schemas is this phase's entire lesson.

**It is unnecessary for Iceberg tables**, which maintain their own metadata. From Phase 3 onward you stop using crawlers for silver and gold entirely. Notice how large an operational saving that is.

### The options, and what each one actually does

Look at `scripts/p1-05-catalog.sh` or walk the console at **Glue → Crawlers → Create crawler**.

| Option | Our value | What it does, and the trap |
|---|---|---|
| **Data source** | `s3://citymove-raw-*/tlc/yellow/` | Point at the *parent* of the `ingest_month=` prefixes. Point it at one partition and you get a table with no partitioning. |
| **Subsequent crawler runs** | `Crawl all sub-folders` | `Crawl new sub-folders only` is far cheaper on a big bucket, **but it will not notice a schema change inside a folder it already crawled** — which is precisely our case. |
| **IAM role** | `CityMoveGlueServiceRole` | this is the dropdown that needs `iam:ListRoles` |
| **Target database** | `citymove_raw` | |
| **Table name prefix** | *(empty)* | with none, the table is named after the folder: `yellow` |
| **Schema change policy → Update** | `Update the table definition` | |
| **Schema change policy → Delete** | **`Ignore the change and don't update`** | The alternative, `Delete tables and partitions`, will **remove columns from your table definition** the first time a file arrives without one. Never use it on a feed you don't control. |
| **Frequency** | **On demand** | A schedule costs ~$0.15 per firing whether anything changed or not. Hourly = $107/month to discover nothing happened. |
| **Advanced → Create a single schema for each S3 path** | **leave OFF for the first run** | This is `CombineCompatibleSchemas`. Off, the crawler decides for itself. **What it decides is the lesson.** |

### Run it

```bash
bash scripts/p1-05-catalog.sh
```

Takes 2–3 minutes of wall clock. Bills more than that: a crawler run has a **minimum billed duration**, long documented as 10 minutes, so at 2 DPU × $0.44/DPU-hour it's roughly **$0.15 per crawler, ~$0.30 for the pair** — however fast it finished.

> The current AWS Glue pricing page states the $0.44/DPU-hour rate but no longer spells out the per-run minimum, so $0.15 is **my arithmetic, not AWS's published figure.** After this phase, go and look: Cost Explorer → Service = AWS Glue → group by Usage type. Comparing an estimate against an invoice is a five-minute habit, and it's how you stop being surprised by cloud bills.

The script then reports what was created, including a per-partition column count, and prints a boxed message telling you which outcome you got.

### What to look at the moment it finishes

```bash
# How many tables? More than 2 means the crawler split your schemas.
aws glue get-tables --database-name citymove_raw --query 'TableList[].Name' --output text

# THE question: do the partitions agree on a schema?
aws glue get-partitions --database-name citymove_raw --table-name yellow \
  --query 'Partitions[].[Values[0], length(StorageDescriptor.Columns)]' --output table

# What does the TABLE schema say?
aws glue get-table --database-name citymove_raw --name yellow \
  --query 'length(Table.StorageDescriptor.Columns)' --output text
```

If the per-partition counts are `2024-12 → 19` and `2025-01 → 20`, **you have the mismatch and the next step will break beautifully.**

### One more thing to notice

```bash
aws glue get-table --database-name citymove_raw --name yellow \
  --query 'Table.Parameters' --output json
```

You'll see `recordCount`, `averageRecordSize`, `objectCount`, `sizeKey`, `compressionType`, `classification`. **The crawler wrote statistics into the catalog.** Athena's planner uses them for join ordering. This is one genuine advantage a crawler has over hand-written DDL — your DDL has no statistics unless you run `ANALYZE`.

---

## Step 2f — Athena, with a guardrail (10 min)

```bash
bash scripts/p1-06-athena-workgroup.sh
```

Then **Athena → Query editor**, and set the **workgroup selector in the top right** to `citymove`. This is easy to forget, and queries run in `primary` have no scan cap and write results wherever `primary` points.

### What a workgroup is for

Three things: where results go, a **per-query bytes-scanned cap**, and CloudWatch metrics. Plus `EnforceWorkGroupConfiguration: true`, which stops a client overriding any of it.

Our cap is **1 GiB**. The entire dataset is 160 MB, so you will never legitimately hit it — which means hitting it is a *signal that you wrote something wrong*, not an inconvenience. Athena cancels the query at that point.

> **Get this detail right, because almost everyone has it backwards.** On the Athena pricing page:
>
> - **Failed queries are free.** A query that errors costs nothing.
> - **Cancelled queries are billed for the data scanned up to the moment they were cancelled.**
>
> So the cap doesn't make a bad query free — it makes it cost **at most 1 GiB ≈ $0.005**. That's the real benefit: a hard ceiling on the damage any single query can do. And it means hitting Cancel yourself caps the damage rather than undoing it, so cancel the instant you see the scan climbing.
>
> This is the Athena analogue of your $2/day budget. It doesn't warn you, it stops you. For a learning account that's the right trade: you would much rather a query die at half a cent than discover a $400 scan on a Tuesday.

### Run the exploration queries

Open **`sql/phase2-01-explore-bronze.sql`** and work down it one statement at a time. Don't paste the whole file.

**After every query, read the "Data scanned" figure.** That is the habit this phase is really building.

The three to pay attention to are 6a, 6b and 6c:

| Query | Filter | Data scanned |
|---|---|---|
| 6a | none | all three months |
| 6b | `WHERE ingest_month = '2025-01'` | **one file** |
| 6c | `WHERE tpep_pickup_datetime >= ...` | **all three months again** |

**Query 6c is the lesson.** It returns the correct answer and scans everything, because nothing tells Athena that January pickup times live in the `ingest_month=2025-01` partition. The partition column is `ingest_month`; the predicate is on `tpep_pickup_datetime`. They are different columns, and the engine cannot know they correlate.

Write the three numbers in `NOTES.md`.

> At this scale 6c costs $0.0008 instead of $0.0003. On a 2 TB table it's $10 instead of $0.15, **every time anyone loads the dashboard**. The query passes code review because it's correct. This is how organisations end up with five-figure Athena bills.
>
> Iceberg's hidden partitioning makes 6c prune correctly *without the caller knowing the layout*. That isn't a convenience feature — it is the difference between a lake people can use safely and one where every query needs tribal knowledge.

Then run query 7, the data-quality reconnaissance. Look hard at `earliest_pickup` and `latest_pickup`. There's a good chance the January file contains timestamps from 2008 or 2090 — meter clock errors and vendor backfills, in the official regulator feed for the largest taxi market on earth. **Every count in that query becomes a DQDL rule in Phase 4**, with thresholds you measured rather than guessed.

---

## Step 2g — Break it on purpose (10 min)
### The centre of this phase

Open **`sql/phase2-02-the-schema-break.sql`** and work through it.

The query that matters is the obvious business question:

```sql
SELECT ingest_month,
       count(*)                          AS trips,
       round(sum(total_amount), 2)        AS revenue,
       round(sum(cbd_congestion_fee), 2)  AS congestion_charge
FROM citymove_raw.yellow
GROUP BY ingest_month
ORDER BY ingest_month;
```

You will get one of four outcomes. **All four are worth having.** The SQL file explains each in full; the summary:

| | What you see | What it means |
|---|---|---|
| **A** | `HIVE_PARTITION_SCHEMA_MISMATCH` | The jackpot. Table says 20 columns, a partition says 19, Athena refuses to guess. |
| **B** | Succeeds, `2024-12` shows `NULL` | **More dangerous than A.** Correct here by luck. A *renamed* column would give you silent NULLs and revenue wrong by millions, with no failure ever. |
| **C** | More than two tables in `citymove_raw` | The crawler split the schemas. Your "table" is two tables and every query needs a `UNION` someone has to maintain. |
| **D** | Works cleanly, one table | The crawler combined them. Good — modern Glue is better at this than it used to be. **Verify by hand** with `get-partitions` rather than assuming. |

**Copy the exact error text, or the exact NULL-bearing result, into `NOTES.md` and screenshot it.**

### Why this phase exists at all

The outcome you got isn't really the point. The point is the structural fact underneath all four:

> **A Hive-style table stores a schema on the table *and* a schema on every partition. There is no single authority. Whether a query works depends on whether a tool's guesses happened to agree.**

You can repair it. `sql/phase2-02` walks the four repairs:

1. **Re-crawl with `CombineCompatibleSchemas`** — ~$0.30 and ten minutes, every time the schema changes, and it does nothing for a renamed or retyped column.
2. **`ALTER TABLE ADD COLUMNS`** — hand-maintaining a schema a third party controls, forever. And it updates the *table* schema while leaving existing *partition* schemas alone, so it can leave you exactly where you started.
3. **Hand-written DDL, no crawler** — genuinely better: the schema is in Git and reviewed. Still no atomic writes, no row-level updates, and you must *notice* the change before something breaks.
4. **A table format with one authoritative schema.**

```sql
ALTER TABLE citymove_silver.trips ADD COLUMN cbd_congestion_fee double;
```

One metadata commit. No data rewritten. No crawler. No per-partition anything. Old files don't contain the new column's ID, so the reader returns NULL for them **by specification rather than by luck.**

That's Phase 3.

### If you want to see fix 1 work (optional, ~$0.30)

```bash
bash scripts/p1-05-catalog.sh --reset     # drop the tables (NO data is deleted)
bash scripts/p1-05-catalog.sh --combine   # re-crawl with CombineCompatibleSchemas
```

Then re-run the breaking query. Worth doing once, because watching the Hive-world fix succeed *and still feel fragile* is what makes the Iceberg argument land. Note the cost before you decide.

> **`--reset` is also a free lesson in what the catalog is.** It drops the tables and then prints the S3 listing, unchanged. **Dropping a catalog table deletes metadata, not data.** Prove it to yourself — it's the single clearest demonstration of the separation of storage and metadata, and it's the answer to a surprising number of exam questions.

---

## Step 2h — The zone dimension, by DDL (10 min)

Open **`sql/phase2-03-zones-ddl.sql`**. Edit the account id in the `LOCATION` if yours differs, then run it.

This drops whatever the crawler made and defines the table by hand. Three reasons, and they're the general argument for DDL over crawlers:

1. It's 265 rows of CSV with a header. A crawler costs ~$0.15 to tell you something you can read in a text editor.
2. **The schema lives in Git**, reviewed, and doesn't change because a tool guessed.
3. CSV SerDes have a specific, important trap that you should meet deliberately.

### The trap

Every column is declared `string`, including `locationid`, which is plainly an integer. That isn't laziness:

**`OpenCSVSerde` can only produce strings.** Declare a column `int` and you get no error at `CREATE` time — you get `HIVE_BAD_DATA` at `SELECT` time, or silently wrong values.

The alternative, `LazySimpleSerDe` (what you get from `ROW FORMAT DELIMITED FIELDS TERMINATED BY ','`), *does* respect declared types — but has no concept of quoting, so a quoted value containing a comma is split into two fields and **every column after it shifts by one. Silently.**

So the real choice for CSV is:

| | Quoting | Types |
|---|---|---|
| `OpenCSVSerde` | handled correctly | **everything is a string** |
| `LazySimpleSerDe` | **breaks on quoted commas** | respected |

That is a genuinely bad choice, and it is one of the strongest practical arguments for **converting CSV to Parquet at the bronze boundary and never querying CSV again.** Parquet carries its own types in the file.

### Then answer the business question

The last queries in that file join trips to zones and produce the actual deliverable — trips and revenue by borough and zone. Two things to notice:

- **`CAST` on both sides of the join.** `pulocationid` is an int from Parquet; `locationid` is a string from `OpenCSVSerde`. Join without casting and Athena either refuses or coerces in a way you didn't choose.
- **`LEFT JOIN`, not `INNER`.** An inner join silently *drops* trips whose zone isn't in the dimension, and your revenue total quietly shrinks. Always left-join a fact to a dimension, then count the NULLs on the dimension side. Whatever that count is becomes a `ReferentialIntegrity` rule in Phase 4.

---

## Step 2i — Verify, write up, commit

```bash
bash scripts/p1-verify-phase2.sh
```

About 30 checks. Two of them use `iam:SimulatePrincipalPolicy`, which `cm-dev` can't call — they degrade to `WARN` with an explanation rather than failing. If you want them green, re-run once as `cm-admin`.

**Expect `FAIL 0`.** A `WARN` about partitions disagreeing on the schema is *correct* if you haven't run `--combine` — that's the finding, not a fault.

### `NOTES.md`

```markdown
### <date> — P1 Phase 2, catalog and Athena

IAM
  CityMoveGlueServiceRole — glue.amazonaws.com trust,
    AWSGlueServiceRole (managed) + CityMoveLakeS3Access (inline)
  AWSGlueServiceRole grants S3 only to aws-glue-* buckets. Ours are not
    called that, so without the inline policy the crawler 403s. Caught this
    before running it, not after.
  Inline policy has NO s3:PutObject on citymove-raw. Bronze immutability is
    now ENFORCED, not just intended. Proved it with
    `aws iam simulate-principal-policy` → implicitDeny.
  cm-dev (PowerUserAccess) cannot create roles: NotAction iam:*. Not a bug —
    it is the privilege-escalation boundary. Used cm-admin for IAM only.
  Added iam:PassRole on exactly one role ARN, conditioned on
    iam:PassedToService = glue.amazonaws.com, to the DataEngineer permission
    set. Without the condition you can pass the Glue role to EC2 and read
    the buckets interactively.

Catalog
  citymove_raw / citymove_silver / citymove_gold
  crawlers: citymove-raw-yellow-crawler, citymove-raw-zones-crawler
  ON DEMAND, no schedule. ~$0.15 per run (minimum billed duration, 2 DPU) —
    my estimate; verified against Cost Explorer: $<paste real figure>
  Crawler runs this phase: <N>  →  ~$<N * 0.147>

THE FINDING — outcome <A/B/C/D>
  Table schema columns: <N>
  Per-partition column counts:
    2024-12 → <N>
    2025-01 → <N>
    2025-02 → <N>
  Exact error / result:
    <paste verbatim>
  Root cause: a Hive-style table keeps a schema on the table AND on each
  partition, with no single authority. Whether a query works depends on
  whether the crawler's guesses agreed.

Athena
  workgroup `citymove`, results → ops bucket (7-day lifecycle),
  BytesScannedCutoffPerQuery = 1 GiB, EnforceWorkGroupConfiguration = true
  Cancelled queries are free, so the cap costs nothing when it fires.

  PARTITION PRUNING measured:
    no filter                      <N> MB scanned
    WHERE ingest_month = '2025-01' <N> MB scanned
    WHERE tpep_pickup_datetime ... <N> MB scanned   ← full scan, correct answer
  The third one is the expensive habit almost everyone has.

DATA QUALITY RECON (2025-01)
  rows <N>, negative fare <N>, zero distance <N>, absurd distance <N>,
  null passengers <N>, dropoff <= pickup <N>
  earliest pickup <ts>, latest pickup <ts>   ← <comment on the silly ones>
  trips with unknown zone <N>
  All of these become DQDL rules in Phase 4, with measured thresholds.

LESSON — OpenCSVSerde returns only strings; LazySimpleSerDe respects types
  but breaks on quoted commas. Convert CSV to Parquet at the bronze boundary.

LESSON — `--reset` dropped both tables and S3 was untouched. The catalog
  holds metadata, not data.
```

### Commit

```bash
cd ~/aws-data-engineering-lab
git add -A
git commit -m "P1 Phase 2: Glue catalog, crawler, Athena workgroup, and the schema break

- CityMoveGlueServiceRole: least privilege, no write permission on bronze
- iam:PassRole scoped to one role ARN + iam:PassedToService condition
- 3 Glue databases, 2 on-demand crawlers (no schedule — \~$0.15/run)
- Athena workgroup with a 1 GiB per-query scan cap, enforced
- zones defined by DDL rather than crawler; OpenCSVSerde all-strings gotcha
- Reproduced the cbd_congestion_fee schema break predicted in Phase 1

Co-Authored-By: Claude Opus 5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01Q7tofyojw7BZbr5Hfs4idm"
git push
```

---

## Phase 2 stopping point

- [ ] `p1-verify-phase2.sh` → `FAIL 0`
- [ ] Both crawlers `READY`, **no schedule**
- [ ] No Glue interactive sessions open
- [ ] Athena workgroup `citymove` selected in the console, cap enforced
- [ ] Nothing is running. Ongoing cost still ~$0.01/month for storage.

### Screenshots for the repo

| File | Shows |
|---|---|
| `phase2-trust-policy.png` | the six-line trust policy |
| `phase2-policy-simulator-deny.png` | **`implicitDeny` on PutObject to bronze** |
| `phase2-crawler-config.png` | on-demand, delete behaviour = ignore |
| `phase2-partition-schema-mismatch.png` | **the error, verbatim** |
| `phase2-data-scanned-comparison.png` | the three pruning numbers side by side |
| `phase2-athena-workgroup.png` | the enforced 1 GiB cap |

---

## What you actually learned

1. **`PowerUserAccess` excludes `iam:*` because an identity that can edit IAM can make itself admin.** That's the privilege-escalation boundary.
2. **`iam:PassRole` governs whether *you* may hand a role to a service**, not what the role can do. `"Resource": "*"` on PassRole is effectively granting admin.
3. **`iam:PassedToService`** stops a granted role being passed somewhere you didn't intend.
4. **A role is two policies evaluated at two moments** — trust ("who may assume me") and permissions ("what I can do"). Same shape as cross-account `AssumeRole`.
5. **`AWSGlueServiceRole` grants S3 access only to `aws-glue-*` buckets.** Your custom policy is mandatory, not optional.
6. **`s3:ListBucket` goes on the bucket ARN; object actions go on `bucket/*`.** Mixing them up silently grants nothing.
7. **Omitting a permission is stronger than documenting an intention.** No `PutObject` on bronze = bronze cannot be corrupted by your own code.
8. **A Glue database is a metadata namespace.** No server, no storage, no connection string.
9. **Crawlers bill at $0.44/DPU-hour with a minimum billed duration per run (~$0.15 at 2 DPU), and they guess.** Use them for unknown schemas and appearing partitions; use DDL when you know the schema; use neither for Iceberg.
10. **`DeleteBehavior: DELETE_FROM_DATABASE` will remove columns from your table** when a file arrives without one. Never on an uncontrolled feed.
11. **A predicate on a non-partition column cannot prune**, however correlated it is. That's the leaky abstraction Iceberg's hidden partitioning fixes.
12. **A Hive-style table has no single authoritative schema.** Table-level and partition-level schemas diverge, and whether your query works is luck.
13. **A silent wrong answer is worse than a loud failure.** Outcome B is more dangerous than outcome A.
14. **`OpenCSVSerde` returns only strings; `LazySimpleSerDe` breaks on quoted commas.** Convert CSV to Parquet at the boundary.
15. **`LEFT JOIN` fact to dimension, then count the NULLs.** An inner join silently shrinks your revenue.
16. **Dropping a catalog table deletes no data.** Metadata and storage are separate.

---

## Next

Tell me:

1. **Which outcome (A / B / C / D)** you got, and the **exact** error text or result.
2. The **per-partition column counts** from `aws glue get-partitions`.
3. Whether the Phase 1 inspect script found drift **beyond** `cbd_congestion_fee` — any type clash, or `Airport_fee` vs `airport_fee`.
4. The three **Data scanned** numbers from queries 6a/6b/6c.
5. The **data quality recon** numbers from query 7.

Then I'll write **Phase 3** — the Iceberg silver table and the PySpark Glue job — against your actual schema and your actual data quality, rather than against my assumption of them.

That's not me being cautious for its own sake. P0's first guide was wrong in five places because I predicted your account instead of looking at it. Five numbers from you and Phase 3's job will run first time.
