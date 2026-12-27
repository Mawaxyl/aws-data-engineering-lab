#!/usr/bin/env bash
#
# p1-verify-phase2.sh — prove Phase 2 is done.
#
#   source scripts/p1-env.sh
#   bash scripts/p1-verify-phase2.sh
#
# Read-only. Costs nothing. A couple of checks need IAM read permissions
# that PowerUserAccess does not grant; those degrade to WARN with an
# explanation rather than failing.

set -uo pipefail

PASS=0 ; WARN=0 ; FAIL=0
ok   () { printf "  \033[32mPASS\033[0m  %s\n" "$1" ; PASS=$((PASS+1)) ; }
warn () { printf "  \033[33mWARN\033[0m  %s\n" "$1" ; WARN=$((WARN+1)) ; }
bad  () { printf "  \033[31mFAIL\033[0m  %s\n" "$1" ; FAIL=$((FAIL+1)) ; }
hdr  () { printf "\n\033[1m%s\033[0m\n" "$1" ; }
lower () { tr '[:upper:]' '[:lower:]' ; }

# AWS sends long lists in pages, and with --output text a count is printed once
# PER PAGE. Three partitions can come back as "3" then "0". This adds them up.
add_pages () { awk '{ for (i=1;i<=NF;i++) t+=$i } END { print t+0 }' ; }

: "${DB_RAW:?source scripts/p1-env.sh first}"
CRAWLER="citymove-raw-yellow-crawler"
# zones has no crawler: its four columns are known, so it is defined with
# CREATE EXTERNAL TABLE in Athena instead.

# ===========================================================================
hdr "The Glue service role"

ROLE_JSON=$(aws iam get-role --role-name "$GLUE_ROLE" --output json 2>/dev/null || true)
if [[ -z "$ROLE_JSON" ]]; then
  warn "cannot read role ${GLUE_ROLE} — PowerUserAccess excludes most of iam:*."
  warn "  re-run as cm-admin to check this section, or trust the Glue console."
else
  ok "role ${GLUE_ROLE} exists"

  TRUST=$(aws iam get-role --role-name "$GLUE_ROLE" \
            --query 'Role.AssumeRolePolicyDocument.Statement[].Principal.Service' \
            --output text 2>/dev/null | lower)
  [[ "$TRUST" == *glue.amazonaws.com* ]] \
    && ok "trust policy allows glue.amazonaws.com" \
    || bad "trust policy does NOT allow glue.amazonaws.com (got: ${TRUST})"

  MANAGED=$(aws iam list-attached-role-policies --role-name "$GLUE_ROLE" \
              --query 'AttachedPolicies[].PolicyName' --output text 2>/dev/null)
  [[ "$MANAGED" == *AWSGlueServiceRole* ]] \
    && ok "AWSGlueServiceRole attached" \
    || bad "AWSGlueServiceRole not attached (got: ${MANAGED})"

  INLINE=$(aws iam list-role-policies --role-name "$GLUE_ROLE" \
             --query 'PolicyNames' --output text 2>/dev/null)
  [[ "$INLINE" == *CityMoveLakeS3Access* ]] \
    && ok "inline policy CityMoveLakeS3Access present" \
    || bad "inline S3 policy missing — Glue cannot reach your buckets"

  # --- the important one: bronze must be read-only to the pipeline
  ROLE_ARN=$(echo "$ROLE_JSON" | grep -o '"Arn": *"[^"]*"' | head -1 | cut -d'"' -f4)
  SIM=$(aws iam simulate-principal-policy \
          --policy-source-arn "$ROLE_ARN" \
          --action-names "s3:PutObject" \
          --resource-arns "arn:aws:s3:::${RAW_BUCKET}/tlc/yellow/x.parquet" \
          --query 'EvaluationResults[0].EvalDecision' --output text 2>/dev/null || echo "unavailable")
  case "$SIM" in
    *[dD]eny*)    ok "role CANNOT write to bronze — immutability is enforced, not promised" ;;
    allowed)      bad "role CAN write to bronze. Remove s3:PutObject on ${RAW_BUCKET}." ;;
    unavailable)  warn "iam:SimulatePrincipalPolicy not permitted — re-run as cm-admin to check this" ;;
    *)            warn "policy simulation returned '${SIM}'" ;;
  esac

  SIM2=$(aws iam simulate-principal-policy \
           --policy-source-arn "$ROLE_ARN" \
           --action-names "s3:PutObject" \
           --resource-arns "arn:aws:s3:::${LAKE_BUCKET}/silver/trips/x.parquet" \
           --query 'EvaluationResults[0].EvalDecision' --output text 2>/dev/null || echo "unavailable")
  case "$SIM2" in
    allowed)      ok "role CAN write to the lake bucket" ;;
    unavailable)  warn "cannot simulate lake write — re-run as cm-admin" ;;
    *)            bad "role cannot write to the lake bucket (${SIM2}) — Phase 3 will fail" ;;
  esac
fi

# ===========================================================================
hdr "Databases"

# silver and gold are created in the phases that fill them.
for DB in "$DB_RAW"; do
  if aws glue get-database --name "$DB" >/dev/null 2>&1; then
    ok "database ${DB}"
  else
    bad "database ${DB} missing"
  fi
done

# ===========================================================================
hdr "Crawlers"

for C in "$CRAWLER"; do
  CJ=$(aws glue get-crawler --name "$C" --output json 2>/dev/null || true)
  if [[ -z "$CJ" ]]; then
    bad "crawler ${C} does not exist"
    continue
  fi

  STATE=$(aws glue get-crawler --name "$C" --query 'Crawler.State' --output text)
  [[ "$STATE" == "READY" ]] \
    && ok "${C} is READY (not running — not billing)" \
    || bad "${C} is ${STATE} — a running crawler bills at the 10-min minimum"

  LASTSTAT=$(aws glue get-crawler --name "$C" \
               --query 'Crawler.LastCrawl.Status' --output text 2>/dev/null || echo "NEVER")
  case "$LASTSTAT" in
    SUCCEEDED) ok "${C} last run SUCCEEDED" ;;
    NEVER|None) warn "${C} has never run" ;;
    *)         bad "${C} last run ${LASTSTAT} — check Crawler.LastCrawl.ErrorMessage" ;;
  esac

  SCHED=$(aws glue get-crawler --name "$C" \
            --query 'Crawler.Schedule.ScheduleExpression' --output text 2>/dev/null || echo "None")
  [[ "$SCHED" == "None" || -z "$SCHED" ]] \
    && ok "${C} has NO schedule (on-demand only — ~\$0.15 per run saved)" \
    || warn "${C} is SCHEDULED (${SCHED}) — each firing costs ~\$0.15 whether anything changed or not"
done

# ===========================================================================
hdr "The yellow table"

TJ=$(aws glue get-table --database-name "$DB_RAW" --name yellow --output json 2>/dev/null || true)
if [[ -z "$TJ" ]]; then
  bad "table ${DB_RAW}.yellow does not exist — did the crawler name it something else?"
  echo "        tables present: $(aws glue get-tables --database-name "$DB_RAW" \
                                    --query 'TableList[].Name' --output text 2>/dev/null)"
else
  ok "table ${DB_RAW}.yellow exists"

  NCOL=$(aws glue get-table --database-name "$DB_RAW" --name yellow \
           --query 'length(Table.StorageDescriptor.Columns)' --output text)
  (( NCOL >= 18 )) \
    && ok "yellow has ${NCOL} data columns" \
    || bad "yellow has only ${NCOL} columns — expected 19 or 20"

  PK=$(aws glue get-table --database-name "$DB_RAW" --name yellow \
         --query 'Table.PartitionKeys[].Name' --output text)
  [[ "$PK" == "ingest_month" ]] \
    && ok "partition key is ingest_month" \
    || bad "partition keys are '${PK}' — expected exactly 'ingest_month'"

  NP=$(aws glue get-partitions --database-name "$DB_RAW" --table-name yellow \
         --query 'length(Partitions)' --output text 2>/dev/null | add_pages)
  NWANT=$(echo "$MONTHS" | wc -w | tr -d ' ')
  [[ "$NP" == "$NWANT" ]] \
    && ok "${NP} partitions registered, matching ${NWANT} months in S3" \
    || bad "${NP} partitions registered but ${NWANT} months are in S3"

  # --- do the partitions agree on a schema?
  COUNTS=$(aws glue get-partitions --database-name "$DB_RAW" --table-name yellow \
             --query 'Partitions[].length(StorageDescriptor.Columns)' --output text 2>/dev/null || true)
  DISTINCT=$(echo "$COUNTS" | tr '\t' '\n' | sort -u | grep -c . || true)
  if (( DISTINCT <= 1 )); then
    ok "all partitions agree on the schema (${COUNTS// /, } columns)"
  else
    ok "schema drift visible, as expected (columns per month: $(echo $COUNTS))"
    echo "        December has no cbd_congestion_fee. Athena returns NULL for it."
    echo "        Phase 3 fixes this with one controlled Iceberg schema."
  fi

  CLS=$(aws glue get-table --database-name "$DB_RAW" --name yellow \
          --query 'Table.Parameters.classification' --output text 2>/dev/null)
  [[ "$CLS" == "parquet" ]] \
    && ok "classification = parquet" \
    || warn "classification = '${CLS}' — the crawler did not recognise Parquet"
fi

# ===========================================================================
hdr "The zones table"

ZJ=$(aws glue get-table --database-name "$DB_RAW" --name zones --output json 2>/dev/null || true)
if [[ -z "$ZJ" ]]; then
  bad "table ${DB_RAW}.zones does not exist — run sql/phase2-03-zones-ddl.sql"
else
  ok "table ${DB_RAW}.zones exists"
  ZCOL=$(aws glue get-table --database-name "$DB_RAW" --name zones \
           --query 'length(Table.StorageDescriptor.Columns)' --output text)
  [[ "$ZCOL" == "4" ]] \
    && ok "zones has 4 columns" \
    || warn "zones has ${ZCOL} columns — expected 4"

  SKIP=$(aws glue get-table --database-name "$DB_RAW" --name zones \
           --query 'Table.Parameters."skip.header.line.count"' --output text 2>/dev/null)
  [[ "$SKIP" == "1" ]] \
    && ok "skip.header.line.count = 1 (the CSV header is excluded)" \
    || warn "skip.header.line.count = '${SKIP}' — the header row may appear as data"
fi

# ===========================================================================
hdr "Athena"

WJ=$(aws athena get-work-group --work-group "$ATHENA_WORKGROUP" --output json 2>/dev/null || true)
if [[ -z "$WJ" ]]; then
  bad "workgroup ${ATHENA_WORKGROUP} does not exist"
else
  ok "workgroup ${ATHENA_WORKGROUP} exists"

  OUT=$(aws athena get-work-group --work-group "$ATHENA_WORKGROUP" \
          --query 'WorkGroup.Configuration.ResultConfiguration.OutputLocation' --output text)
  [[ "$OUT" == *"${OPS_BUCKET}"* ]] \
    && ok "results go to the ops bucket (lifecycle expires them at 7 days)" \
    || bad "results go to '${OUT}' — should be s3://${OPS_BUCKET}/athena-results/"

  ENF=$(aws athena get-work-group --work-group "$ATHENA_WORKGROUP" \
          --query 'WorkGroup.Configuration.EnforceWorkGroupConfiguration' \
          --output text | lower)
  [[ "$ENF" == "true" ]] \
    && ok "EnforceWorkGroupConfiguration = true (clients cannot override the cap)" \
    || bad "EnforceWorkGroupConfiguration = ${ENF} — the scan cap is decoration"

  CAP=$(aws athena get-work-group --work-group "$ATHENA_WORKGROUP" \
          --query 'WorkGroup.Configuration.BytesScannedCutoffPerQuery' --output text)
  if [[ "$CAP" =~ ^[0-9]+$ ]]; then
    ok "per-query scan cap: $(( CAP / 1024 / 1024 )) MiB"
  else
    bad "no per-query scan cap set"
  fi
fi

# ===========================================================================
hdr "Nothing is running"

for C in "$CRAWLER"; do
  S=$(aws glue get-crawler --name "$C" --query 'Crawler.State' --output text 2>/dev/null || echo "READY")
  [[ "$S" == "READY" ]] || bad "${C} is ${S}"
done
ok "no crawlers in flight"

SESS=$(aws glue list-sessions --query 'length(Ids)' --output text 2>/dev/null | add_pages)
[[ "$SESS" == "0" ]] \
  && ok "no Glue interactive sessions (these bill WHILE IDLE)" \
  || bad "${SESS} Glue interactive session(s) open — stop them now"

NAT=$(aws ec2 describe-nat-gateways \
        --filter "Name=state,Values=available,pending" \
        --query 'length(NatGateways)' --output text 2>/dev/null | add_pages)
[[ "$NAT" == "0" ]] && ok "no NAT Gateways" || bad "${NAT} NAT Gateway(s) running"

# ===========================================================================
hdr "What Phase 2 cost you"

for C in "$CRAWLER"; do
  N=$(aws glue get-crawler-metrics --crawler-name-list "$C" \
        --query 'CrawlerMetricsList[0].TablesCreated' --output text 2>/dev/null || echo 0)
  LASTRUN=$(aws glue get-crawler --name "$C" \
              --query 'Crawler.LastCrawl.StartTime' --output text 2>/dev/null || echo "-")
  printf "  %-34s tables created: %-4s last run: %s\n" "$C" "$N" "$LASTRUN"
done

echo
echo "  Crawlers bill at \$0.44 per DPU-hour, and a crawler run has a MINIMUM"
echo "  BILLED DURATION — a 40-second crawl is not a 40-second bill. AWS has"
echo "  long documented that minimum as 10 minutes, which at 2 DPU is about"
echo "  \$0.15 a run. The current pricing page states only the rate, so treat"
echo "  \$0.15 as an estimate."
echo
echo "  DO NOT take my arithmetic on faith. Go and read your own bill:"
echo "    Cost Explorer -> Service = AWS Glue -> group by Usage type"
echo "    (24h lag; the tag filter project = p1 works now that you activated it)"
echo
echo "  Comparing an estimate to an invoice is a five-minute habit that will"
echo "  save you a great deal more than five minutes over a career."

# ===========================================================================
printf "\n\033[1m────────────────────────────────────────────\033[0m\n"
printf "  PASS %d   WARN %d   FAIL %d\n" "$PASS" "$WARN" "$FAIL"
printf "\033[1m────────────────────────────────────────────\033[0m\n\n"

if (( FAIL == 0 )); then
  echo "Phase 2 done. You have a queryable catalog and — more valuably — you"
  echo "have seen with your own eyes why a Hive-style table is not a table."
  echo
  echo "Next: Phase 3, the clean Iceberg table."
  exit 0
else
  echo "Fix the FAILs before Phase 3. Phase 3 writes data, so a wrong IAM"
  echo "policy there costs you a failed job run rather than a failed read."
  exit 1
fi
