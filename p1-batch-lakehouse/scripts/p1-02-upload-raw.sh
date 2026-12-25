#!/usr/bin/env bash
#
# p1-02-upload-raw.sh — land the downloaded files in the bronze bucket.
#
#   source scripts/p1-env.sh
#   bash scripts/p1-02-upload-raw.sh
#
# Idempotent: aws s3 cp overwrites, and because the raw bucket is versioned
# a re-run creates a new version rather than destroying the old one.
# Cost: ~$0.01 in PUT requests for 150 MB.

set -euo pipefail

: "${RAW_BUCKET:?source scripts/p1-env.sh first}"
: "${MONTHS:?}" ; : "${DATA_DIR:?}"

echo "==> landing trip files in s3://${RAW_BUCKET}/${RAW_YELLOW_PREFIX}/"
echo
echo "    Layout:  ${RAW_YELLOW_PREFIX}/ingest_month=YYYY-MM/<file>.parquet"
echo
echo "    'ingest_month=' is Hive-style partition naming. The Glue crawler"
echo "    recognises the key=value convention and turns ingest_month into a"
echo "    partition column automatically. Name the directory 'december' and"
echo "    it becomes an opaque prefix with no partitioning at all."
echo

for M in ${MONTHS}; do
  SRC="${DATA_DIR}/yellow/yellow_tripdata_${M}.parquet"

  if [[ ! -s "${SRC}" ]]; then
    echo "  !! missing: ${SRC}"
    echo "     run scripts/p1-00-download-data.sh first"
    exit 1
  fi

  DEST="s3://${RAW_BUCKET}/${RAW_YELLOW_PREFIX}/ingest_month=${M}/yellow_tripdata_${M}.parquet"
  echo "  [put ] ingest_month=${M}"
  aws s3 cp "${SRC}" "${DEST}" --only-show-errors
done

echo
echo "==> landing the zone dimension"
aws s3 cp "${DATA_DIR}/zones/taxi_zone_lookup.csv" \
          "s3://${RAW_BUCKET}/${RAW_ZONES_PREFIX}/taxi_zone_lookup.csv" \
          --only-show-errors
echo "  [put ] ${RAW_ZONES_PREFIX}/taxi_zone_lookup.csv"
echo
echo "    Note the zone file is NOT under an ingest_month= prefix. It is a"
echo "    dimension, not a fact — one current version, no history. Giving it"
echo "    a partition key it does not need would be cargo-culting."
echo

echo "==> what is actually in the bucket now"
echo
aws s3 ls "s3://${RAW_BUCKET}/" --recursive --human-readable --summarize \
  | grep -v '^\s*$'

echo
echo "Next: bash scripts/p1-verify-phase1.sh"
