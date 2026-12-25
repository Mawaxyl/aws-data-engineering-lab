#!/usr/bin/env bash
#
# p1-06-athena-workgroup.sh — an Athena workgroup with a hard scan cap.
#
#   source scripts/p1-env.sh
#   bash scripts/p1-06-athena-workgroup.sh
#
# Idempotent. Creating a workgroup is free; you pay only per query.

set -euo pipefail

: "${ATHENA_WORKGROUP:?source scripts/p1-env.sh first}"
: "${OPS_BUCKET:?}"

RESULTS="s3://${OPS_BUCKET}/athena-results/"

# 1 GiB. At $5/TB that caps any single query at about half a cent.
# Our whole dataset is 160 MB, so you will never legitimately hit this —
# which means hitting it is a signal, not an inconvenience.
CAP=1073741824

CONFIG=$(cat <<JSON
{
  "ResultConfiguration": { "OutputLocation": "${RESULTS}" },
  "EnforceWorkGroupConfiguration": true,
  "PublishCloudWatchMetricsEnabled": true,
  "BytesScannedCutoffPerQuery": ${CAP},
  "RequesterPaysEnabled": false,
  "EngineVersion": { "SelectedEngineVersion": "AUTO" }
}
JSON
)

echo "==> workgroup ${ATHENA_WORKGROUP}"

if aws athena get-work-group --work-group "$ATHENA_WORKGROUP" >/dev/null 2>&1; then
  echo "  [have] ${ATHENA_WORKGROUP} — updating configuration"
  aws athena update-work-group \
    --work-group "$ATHENA_WORKGROUP" \
    --configuration-updates "{
        \"ResultConfigurationUpdates\": { \"OutputLocation\": \"${RESULTS}\" },
        \"EnforceWorkGroupConfiguration\": true,
        \"PublishCloudWatchMetricsEnabled\": true,
        \"BytesScannedCutoffPerQuery\": ${CAP}
      }" >/dev/null
else
  echo "  [make] ${ATHENA_WORKGROUP}"
  aws athena create-work-group \
    --name "$ATHENA_WORKGROUP" \
    --description "CityMove P1 — capped at 1 GiB scanned per query" \
    --configuration "$CONFIG" \
    --tags "Key=project,Value=${PROJECT}" \
           "Key=owner,Value=${OWNER}" \
           "Key=env,Value=${ENVIRONMENT}" >/dev/null
fi

echo
aws athena get-work-group --work-group "$ATHENA_WORKGROUP" \
  --query 'WorkGroup.Configuration.[ResultConfiguration.OutputLocation,BytesScannedCutoffPerQuery,EnforceWorkGroupConfiguration,PublishCloudWatchMetricsEnabled]' \
  --output table

echo
echo "  EnforceWorkGroupConfiguration = true is the one that matters."
echo "  Without it, a user can override the result location and the scan cap"
echo "  from their own client, and your guardrail is decoration."
echo
echo "  BytesScannedCutoffPerQuery = 1 GiB. Athena CANCELS a query that"
echo "  exceeds it, so the worst any single query can cost you is 1 GiB of"
echo "  scan, about half a cent."
echo
echo "  Note the detail most people get backwards: FAILED Athena queries are"
echo "  free, but CANCELLED ones are billed for whatever they had already"
echo "  scanned. The cap does not make a bad query free — it puts a hard"
echo "  ceiling on it. Same idea as your \$2/day budget: it does not warn"
echo "  you, it stops you."
echo
echo "  Set the console to use this workgroup:"
echo "    Athena -> Query editor -> Workgroup dropdown (top right) -> ${ATHENA_WORKGROUP}"
echo "  Or from the CLI, every time:"
echo "    aws athena start-query-execution --work-group ${ATHENA_WORKGROUP} ..."
echo
echo "Next: step 2f of the guide — your first queries."
