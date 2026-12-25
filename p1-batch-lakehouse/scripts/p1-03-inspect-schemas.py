#!/usr/bin/env python3
"""
p1-03-inspect-schemas.py — look at the raw Parquet files before AWS ever sees them.

    python scripts/p1-03-inspect-schemas.py

Reads every yellow_tripdata_*.parquet under $DATA_DIR/yellow/ and prints:

  1. each file's schema, row count and physical size
  2. a DIFF of the schemas against each other
  3. the row-group statistics of one file, so you can see with your own eyes
     the min/max values that make predicate pushdown possible

Needs only pyarrow:  pip install pyarrow
Reads nothing from AWS. Costs nothing. Takes about 5 seconds.

Why this script exists
----------------------
Everyone's first instinct is to upload the files and let a crawler tell them
what is in there. That is backwards. A crawler costs money, takes ten minutes
and *guesses*. Reading the Parquet footer is free, instant and authoritative —
the schema is literally written in the file.

Do this before you build anything, on every dataset, for the rest of your
career. It is the single highest-value five minutes in any ingestion project.
"""

import os
import sys
import glob

try:
    import pyarrow.parquet as pq
except ImportError:
    sys.exit("pyarrow is not installed.  Run:  pip install pyarrow")


DATA_DIR = os.environ.get("DATA_DIR") or os.path.expanduser(
    "~/aws-data-engineering-lab/p1-batch-lakehouse/data"
)
YELLOW_DIR = os.path.join(DATA_DIR, "yellow")


def human(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:,.1f} {unit}"
        n /= 1024.0
    return str(n)


def rule(char: str = "─", width: int = 78) -> None:
    print(char * width)


def main() -> int:
    paths = sorted(glob.glob(os.path.join(YELLOW_DIR, "yellow_tripdata_*.parquet")))
    if not paths:
        print(f"No parquet files found in {YELLOW_DIR}")
        print("Run scripts/p1-00-download-data.sh first.")
        return 1

    schemas: dict[str, dict[str, str]] = {}

    # ----------------------------------------------------------- per file
    for p in paths:
        name = os.path.basename(p)
        month = name.replace("yellow_tripdata_", "").replace(".parquet", "")
        pf = pq.ParquetFile(p)
        md = pf.metadata
        arrow_schema = pf.schema_arrow

        schemas[month] = {f.name: str(f.type) for f in arrow_schema}

        print()
        rule("═")
        print(f"  {name}")
        rule("═")
        print(f"  rows          {md.num_rows:,}")
        print(f"  columns       {md.num_columns}")
        print(f"  row groups    {md.num_row_groups}")
        print(f"  file size     {human(os.path.getsize(p))}")
        print(f"  created by    {md.created_by}")
        print()
        print(f"  {'#':>3}  {'column':<26} {'type':<22} {'nullable'}")
        rule()
        for i, f in enumerate(arrow_schema):
            print(f"  {i:>3}  {f.name:<26} {str(f.type):<22} {f.nullable}")

    # ------------------------------------------------------ schema diff
    print()
    rule("═")
    print("  SCHEMA DIFF — this is the point of the exercise")
    rule("═")

    months = list(schemas)
    all_cols: list[str] = []
    for m in months:
        for c in schemas[m]:
            if c not in all_cols:
                all_cols.append(c)

    width = max(len(c) for c in all_cols) + 2
    header = f"  {'column':<{width}}" + "".join(f"{m:>12}" for m in months)
    print(header)
    rule()

    drifting: list[str] = []
    type_clash: list[str] = []

    for c in all_cols:
        present = [c in schemas[m] for m in months]
        types = {schemas[m][c] for m in months if c in schemas[m]}

        if not all(present):
            drifting.append(c)
            marks = "".join(f"{('yes' if p else '--- MISSING'):>12}" for p in present)
            print(f"  {c:<{width}}{marks}")
        elif len(types) > 1:
            type_clash.append(c)
            marks = "".join(f"{schemas[m][c]:>12}" for m in months)
            print(f"  {c:<{width}}{marks}   <-- TYPE DIFFERS")

    if not drifting and not type_clash:
        print("  (no differences — every file has identical columns and types)")

    print()
    if drifting:
        print(f"  Columns that are NOT in every file: {', '.join(drifting)}")
        print()
        print("  This is schema drift, and it is real — not a contrived example.")
        print("  The regulator added a column part-way through the history.")
        print()
        print("  What it will do to you:")
        print("    * A Glue crawler may create SEPARATE TABLES per schema, or one")
        print("      table whose per-partition schemas disagree.")
        print("    * Athena will then fail a query that spans both partitions with")
        print("      HIVE_PARTITION_SCHEMA_MISMATCH.")
        print("    * Spark reading the prefix without mergeSchema will silently use")
        print("      ONE file's schema for all of them, and drop the new column.")
        print()
        print("  All three are the same root cause: a Hive-style table has no single")
        print("  authoritative schema. Iceberg does. That is Phase 3.")

    if type_clash:
        print(f"  Columns whose TYPE differs between files: {', '.join(type_clash)}")
        print("  Type drift is worse than missing columns — it corrupts silently.")
        print("  Cast explicitly in the bronze->silver step. Never rely on inference.")

    # ------------------------------------- row group stats on the last file
    print()
    rule("═")
    print(f"  ROW GROUP STATISTICS — {os.path.basename(paths[-1])}")
    rule("═")
    print("  These min/max values are why a columnar format can skip data without")
    print("  reading it. Athena and Spark read this footer, compare it to your")
    print("  WHERE clause, and discard whole row groups untouched.")
    print()

    pf = pq.ParquetFile(paths[-1])
    md = pf.metadata
    interesting = [
        "tpep_pickup_datetime",
        "trip_distance",
        "total_amount",
        "PULocationID",
    ]
    names = [md.schema.column(i).name for i in range(md.num_columns)]

    for col in interesting:
        if col not in names:
            continue
        idx = names.index(col)
        print(f"  {col}")
        for rg in range(min(md.num_row_groups, 4)):
            st = md.row_group(rg).column(idx).statistics
            if st is None:
                print(f"    row group {rg}:  (no statistics written)")
                continue
            print(
                f"    row group {rg}:  rows={md.row_group(rg).num_rows:>9,}  "
                f"min={st.min}  max={st.max}  nulls={st.null_count}"
            )
        if md.num_row_groups > 4:
            print(f"    ... and {md.num_row_groups - 4} more row groups")
        print()

    # ---------------------------------------------------------- the point
    rule("═")
    print("  WHAT TO WRITE DOWN IN NOTES.md")
    rule("═")
    print(f"  * months inspected        {', '.join(months)}")
    print(f"  * total rows              {sum(pq.ParquetFile(p).metadata.num_rows for p in paths):,}")
    print(f"  * columns per file        {', '.join(str(len(schemas[m])) for m in months)}")
    print(f"  * drifting columns        {', '.join(drifting) if drifting else 'none'}")
    print(f"  * type clashes            {', '.join(type_clash) if type_clash else 'none'}")
    print()
    print("  Screenshot the SCHEMA DIFF block. It is the opening image of the")
    print("  blog post, and it is the evidence that you found the problem by")
    print("  reading the data rather than by waiting for a 3am pipeline failure.")
    print()
    return 0


if __name__ == "__main__":
    sys.exit(main())
