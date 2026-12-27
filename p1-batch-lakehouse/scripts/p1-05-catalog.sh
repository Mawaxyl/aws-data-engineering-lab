#!/usr/bin/env bash
#
# p1-05-catalog.sh — Glue databases and the crawler.
#
#   source scripts/p1-env.sh
#   bash scripts/p1-05-catalog.sh              # crawler with DEFAULT settings
#   bash scripts/p1-05-catalog.sh --combine    # re-configure with CombineCompatibleSchemas
#   bash scripts/p1-05-catalog.sh --reset      # drop the crawled tables, start again
#
# Runs as cm-dev. Creating databases and crawlers needs no IAM permissions.
#
# COST: creating a crawler is free. RUNNING one costs $0.44/DPU-hour at
# 2 DPU, and a crawler run has a MINIMUM BILLED DURATION — long documented
# as 10 minutes, which works out at roughly $0.15 per run however fast it
# actually finishes. This script runs TWO crawlers, so about $0.30 per
# invocation. Budget three invocations for this phase (the comparison is
# the point) and don't run it idly after that.
#
# Verify that estimate against your own bill in Cost Explorer. The pricing
# page currently states the rate but not the minimum, so $0.15 is my
# arithmetic, not AWS's published figure.

set -euo pipefail

: "${DB_RAW:?source scripts/p1-env.sh first}"
: "${RAW_BUCKET:?}" ; : "${GLUE_ROLE:?}" ; : "${ACCT:?}"

MODE="${1:-default}"
CRAWLER="citymove-raw-yellow-crawler"
ZONE_CRAWLER="citymove-raw-zones-crawler"
ROLE_ARN="arn:aws:iam::${ACCT}:role/${GLUE_ROLE}"

TAGS="{\"project\":\"${PROJECT}\",\"owner\":\"${OWNER}\",\"env\":\"${ENVIRONMENT}\"}"

# ===========================================================================
if [[ "$MODE" == "--reset" ]]; then
  echo "==> dropping crawled tables so the next crawl starts clean"
  for T in $(aws glue get-tables --database-name "$DB_RAW" \
               --query 'TableList[].Name' --output text 2>/dev/null || true); do
    echo "  [drop] ${DB_RAW}.${T}"
    aws glue delete-table --database-name "$DB_RAW" --name "$T"
  done
  echo
  echo "  Nothing in S3 was touched. The catalog holds metadata only —"
  echo "  dropping a table deletes a row in a metadata store, not a byte of data."
  echo "  Verify for yourself:"
  echo "      aws s3 ls s3://${RAW_BUCKET}/${RAW_YELLOW_PREFIX}/ --recursive"
  echo
  echo "Now re-run:  bash scripts/p1-05-catalog.sh   (or --combine)"
  exit 0
fi

# ===========================================================================
echo "==> databases"
for DB_PAIR in \
  "${DB_RAW}|Bronze - raw TLC files exactly as the regulator sent them" \
  "${DB_SILVER}|Silver - cleansed, deduplicated, Iceberg" \
  "${DB_GOLD}|Gold - curated aggregates for the dashboard" ; do
  DB="${DB_PAIR%%|*}" ; DESC="${DB_PAIR#*|}"
  if aws glue get-database --name "$DB" >/dev/null 2>&1; then
    echo "  [have] ${DB}"
  else
    echo "  [make] ${DB}"
    aws glue create-database \
      --database-input "{\"Name\":\"${DB}\",\"Description\":\"${DESC}\"}" >/dev/null
  fi
done
echo
echo "    Three databases, but only ONE catalog. A Glue 'database' is a"
echo "    namespace for table definitions — there is no server, no storage,"
echo "    no connection string. It is a folder for metadata."
echo

# ===========================================================================
# Crawler configuration, as a JSON string.
#
# DEFAULT MODE — no Grouping block. The crawler decides for itself whether
# the two schemas are similar enough to be one table. Whatever it decides
# IS the lesson, so we let it decide.
#
# --combine MODE — TableGroupingPolicy=CombineCompatibleSchemas forces one
# table whose schema is the union of what it found, and
# Partitions.AddOrUpdateBehavior=InheritFromTable makes every partition
# adopt the table's schema instead of keeping its own.
# ===========================================================================
if [[ "$MODE" == "--combine" ]]; then
  CONFIG='{"Version":1.0,"CrawlerOutput":{"Partitions":{"AddOrUpdateBehavior":"InheritFromTable"}},"Grouping":{"TableGroupingPolicy":"CombineCompatibleSchemas"}}'
  echo "==> crawler mode: COMBINE COMPATIBLE SCHEMAS"
  echo "    one table, union schema, partitions inherit from the table"
else
  CONFIG='{"Version":1.0}'
  echo "==> crawler mode: DEFAULT"
  echo "    the crawler decides. Whatever it decides is the lesson."
fi
echo

create_or_update_crawler () {
  local NAME="$1" PATHS="$2"

  local SPEC
  SPEC=$(cat <<JSON
{
  "Name": "${NAME}",
  "Role": "${ROLE_ARN}",
  "DatabaseName": "${DB_RAW}",
  "Targets": { "S3Targets": [ { "Path": "${PATHS}" } ] },
  "SchemaChangePolicy": { "UpdateBehavior": "UPDATE_IN_DATABASE", "DeleteBehavior": "LOG" },
  "RecrawlPolicy": { "RecrawlBehavior": "CRAWL_EVERYTHING" },
  "Configuration": "${CONFIG//\"/\\\"}"
}
JSON
)

  if aws glue get-crawler --name "$NAME" >/dev/null 2>&1; then
    echo "  [edit] ${NAME}"
    # update-crawler takes the same shape minus a few fields
    aws glue update-crawler --cli-input-json "$SPEC" >/dev/null
  else
    echo "  [make] ${NAME}"
    aws glue create-crawler --cli-input-json "$SPEC" \
      --tags "$TAGS" >/dev/null
  fi
}

create_or_update_crawler "$CRAWLER"      "s3://${RAW_BUCKET}/${RAW_YELLOW_PREFIX}/"
create_or_update_crawler "$ZONE_CRAWLER" "s3://${RAW_BUCKET}/${RAW_ZONES_PREFIX}/"
echo
echo "    SchemaChangePolicy  UPDATE_IN_DATABASE / LOG"
echo "      New or changed columns update the table. Columns that vanish from"
echo "      S3 are only LOGGED, not deleted from the table. DELETE_FROM_DATABASE"
echo "      would silently drop columns from your table definition the first"
echo "      time a file arrived without one. Never use it on a feed you do"
echo "      not control."
echo
echo "    RecrawlPolicy  CRAWL_EVERYTHING"
echo "      Re-reads every object every run. CRAWL_NEW_FOLDERS_ONLY is much"
echo "      cheaper on a big bucket, but it will not notice a schema change"
echo "      inside a folder it has already seen — which is precisely our case."
echo

# ===========================================================================
echo "==> running the crawlers (~2-3 min; billed at the 10-minute minimum)"
echo

for C in "$CRAWLER" "$ZONE_CRAWLER"; do
  STATE=$(aws glue get-crawler --name "$C" --query 'Crawler.State' --output text)
  if [[ "$STATE" != "READY" ]]; then
    echo "  [skip] ${C} is ${STATE} — already running"
    continue
  fi
  echo "  [run ] ${C}"
  aws glue start-crawler --name "$C"
done

echo
echo "  waiting..."
for C in "$CRAWLER" "$ZONE_CRAWLER"; do
  for _ in $(seq 1 60); do
    STATE=$(aws glue get-crawler --name "$C" --query 'Crawler.State' --output text)
    [[ "$STATE" == "READY" ]] && break
    printf "."
    sleep 10
  done
  echo
  LAST=$(aws glue get-crawler --name "$C" \
           --query 'Crawler.LastCrawl.[Status,ErrorMessage]' --output text)
  echo "  [done] ${C}  →  ${LAST}"
done

# ===========================================================================
echo
echo "==> what the crawler actually created"
echo

TABLES=$(aws glue get-tables --database-name "$DB_RAW" \
           --query 'TableList[].Name' --output text)
NT=$(echo "$TABLES" | wc -w | tr -d ' ')

echo "  ${NT} table(s) in ${DB_RAW}:  ${TABLES}"
echo

if (( NT > 2 )); then
  echo "  ┌──────────────────────────────────────────────────────────────────┐"
  echo "  │  MORE THAN TWO TABLES.                                           │"
  echo "  │  The crawler judged the December and January schemas too          │"
  echo "  │  different to be one table, and SPLIT them. This is outcome A     │"
  echo "  │  in the guide. Read step 2g.                                      │"
  echo "  └──────────────────────────────────────────────────────────────────┘"
  echo
fi

for T in $TABLES; do
  echo "  ── ${DB_RAW}.${T}"
  aws glue get-table --database-name "$DB_RAW" --name "$T" \
    --query 'Table.[StorageDescriptor.Location,TableType,Parameters.classification,Parameters.recordCount]' \
    --output text | sed 's/^/     /'
  echo "     columns:    $(aws glue get-table --database-name "$DB_RAW" --name "$T" \
                            --query 'length(Table.StorageDescriptor.Columns)' --output text)"
  echo "     partitions: $(aws glue get-table --database-name "$DB_RAW" --name "$T" \
                            --query 'Table.PartitionKeys[].Name' --output text)"

  NP=$(aws glue get-partitions --database-name "$DB_RAW" --table-name "$T" \
         --query 'length(Partitions)' --output text 2>/dev/null | awk '{t+=$1} END {print t+0}')
  echo "     partition values found: ${NP}"

  # --- the crucial check: do the partitions all agree on a schema?
  if [[ "$NP" =~ ^[0-9]+$ ]] && (( NP > 1 )); then
    COUNTS=$(aws glue get-partitions --database-name "$DB_RAW" --table-name "$T" \
               --query 'Partitions[].[Values[0],length(StorageDescriptor.Columns)]' \
               --output text 2>/dev/null || true)
    echo "     per-partition column counts:"
    echo "$COUNTS" | sed 's/^/        /'
    DISTINCT=$(echo "$COUNTS" | awk '{print $2}' | sort -u | wc -l | tr -d ' ')
    if (( DISTINCT > 1 )); then
      echo
      echo "     ┌───────────────────────────────────────────────────────────┐"
      echo "     │  THE PARTITIONS DISAGREE ABOUT THE SCHEMA.                │"
      echo "     │  This is outcome B. An Athena query spanning them will    │"
      echo "     │  fail with HIVE_PARTITION_SCHEMA_MISMATCH.                │"
      echo "     │  Go and make it happen. Step 2g of the guide.             │"
      echo "     └───────────────────────────────────────────────────────────┘"
    else
      echo "     (all partitions agree on ${DISTINCT} schema — outcome C)"
    fi
  fi
  echo
done

echo "==> crawler cost this run: ~\$0.30 (two crawlers x 10-min minimum x 2 DPU)"
echo
echo "Next: scripts/p1-06-athena-workgroup.sh, then step 2g of the guide."
