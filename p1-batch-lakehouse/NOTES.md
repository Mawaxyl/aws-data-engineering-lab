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

### 26 Dec 2026 — P1 Phase 1, raw data landed in S3

**Built:** three buckets in eu-west-1: citymove-raw (versioned), citymove-lake, citymove-ops.
**Loaded:** 3 months of yellow taxi trips + the zone lookup. 10,721,140 rows, 172.7 MiB.

| Month | Rows | Columns |
|---|---|---|
| 2024-12 | 3,668,371 | 19 |
| 2025-01 | 3,475,226 | 20 |
| 2025-02 | 3,577,543 | 20 |

**Finding 1, schema drift:** cbd_congestion_fee is missing in 2024-12 and present from
2025-01. No type clashes.

**Finding 2, bad values (2025-02 file):** trip_distance up to 228,782.51 miles;
total_amount from -1,832.85 to 132,555.41. Input for the Phase 4 quality rules.

**Finding 3, partly sorted (2025-02 file):** 4 row groups. 0 and 1 are in date order,
2 covers the whole month, 3 overlaps 1 and 2. Overlap affects how much is read, not
whether results are correct, and it does not mean duplicates.

### 26 Dec 2026 — verifier warned "found 0 partition prefixes, expected 3"

**What was actually wrong:** the data was fine. The script passed `--delimiter "/"`, and
Git Bash on Windows turns a lone "/" into a Windows path before aws.exe sees it.

**Fix:** work the folder names out from the object keys instead.

**How I'd spot it faster next time:** compare the warning with `aws s3 ls`. If the files
are there, suspect the checker.
