#!/usr/bin/env bash
#
# p1-07-silver-job.sh - create the Glue Spark job that builds the clean table.
#
#   source scripts/p1-env.sh
#   bash scripts/p1-07-silver-job.sh
#
# Creates the job but does NOT run it, so this costs nothing.
# Safe to run again: it uploads the latest code and updates the job.

set -euo pipefail

: "${ACCT:?source scripts/p1-env.sh first}"
: "${OPS_BUCKET:?}" ; : "${RAW_BUCKET:?}" ; : "${LAKE_BUCKET:?}" ; : "${GLUE_ROLE:?}"

JOB="citymove-silver-trips"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SCRIPT="s3://${OPS_BUCKET}/glue-scripts/silver_trips.py"
ROLE_ARN="arn:aws:iam::${ACCT}:role/${GLUE_ROLE}"

# 1. Glue runs the copy in S3, not the one on this laptop.
echo "==> uploading the code"
( cd "$HERE" && aws s3 cp src/silver_trips.py "$SCRIPT" --only-show-errors )
echo "  [done] ${SCRIPT}"

# 2. The job's settings.
#    G.1X x 2   one worker plans the job, one does the work (the minimum)
#    Timeout    stop after 20 minutes, so a stuck job cannot run up a bill
#    MaxRetries 0, so a failure is seen and fixed, not repeated
SETTINGS=$(cat <<JSON
  "Role": "${ROLE_ARN}",
  "Command": { "Name": "glueetl", "ScriptLocation": "${SCRIPT}", "PythonVersion": "3" },
  "GlueVersion": "5.0",
  "WorkerType": "G.1X",
  "NumberOfWorkers": 2,
  "Timeout": 20,
  "MaxRetries": 0,
  "ExecutionProperty": { "MaxConcurrentRuns": 1 },
  "DefaultArguments": {
    "--datalake-formats": "iceberg",
    "--TempDir": "s3://${OPS_BUCKET}/glue-temp/",
    "--raw_path": "s3://${RAW_BUCKET}/tlc/yellow/",
    "--lake_bucket": "${LAKE_BUCKET}"
  }
JSON
)

echo "==> job ${JOB}"
if aws glue get-job --job-name "$JOB" >/dev/null 2>&1; then
  aws glue update-job --job-name "$JOB" --job-update "{ ${SETTINGS} }" >/dev/null
  echo "  [updated]"
else
  aws glue create-job --cli-input-json "{ \"Name\": \"${JOB}\",
    \"Tags\": { \"project\": \"${PROJECT}\", \"owner\": \"${OWNER}\", \"env\": \"${ENVIRONMENT}\" },
    ${SETTINGS} }" >/dev/null
  echo "  [created]"
fi

echo
aws glue get-job --job-name "$JOB" \
  --query 'Job.{Name:Name,Glue:GlueVersion,Worker:WorkerType,Workers:NumberOfWorkers,TimeoutMin:Timeout}' \
  --output table
echo
echo "The job has not run yet. Start it from the Glue console: ETL jobs > ${JOB} > Run"
