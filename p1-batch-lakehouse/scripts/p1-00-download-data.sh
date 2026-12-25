#!/usr/bin/env bash
#
# p1-00-download-data.sh — fetch the NYC TLC trip records to your laptop.
#
#   source scripts/p1-env.sh
#   bash scripts/p1-00-download-data.sh
#
# Downloads nothing it already has, so it is safe to re-run.
# Touches no AWS resource and costs nothing.

set -euo pipefail

CDN="https://d37ci6vzurychx.cloudfront.net"
: "${MONTHS:?source scripts/p1-env.sh first}"
: "${DATA_DIR:?source scripts/p1-env.sh first}"

mkdir -p "${DATA_DIR}/yellow" "${DATA_DIR}/zones" "${DATA_DIR}/reference"

echo "==> downloading into ${DATA_DIR}"
echo

# ---------------------------------------------------------------- trip files
for M in ${MONTHS}; do
  F="yellow_tripdata_${M}.parquet"
  OUT="${DATA_DIR}/yellow/${F}"

  if [[ -s "${OUT}" ]]; then
    echo "  [have] ${F}  ($(du -h "${OUT}" | cut -f1))"
    continue
  fi

  echo "  [get ] ${F}"
  # --fail      → non-zero exit on 404 instead of saving an HTML error page
  # --location  → follow redirects
  # --output    → write to a temp name, move on success, so a half file is
  #               never left looking complete
  curl --fail --location --progress-bar \
       --output "${OUT}.part" \
       "${CDN}/trip-data/${F}"
  mv "${OUT}.part" "${OUT}"
  echo "         $(du -h "${OUT}" | cut -f1)"
done

echo

# ------------------------------------------------------------ zone dimension
ZONES="${DATA_DIR}/zones/taxi_zone_lookup.csv"
if [[ -s "${ZONES}" ]]; then
  echo "  [have] taxi_zone_lookup.csv"
else
  echo "  [get ] taxi_zone_lookup.csv"
  curl --fail --location --silent --show-error \
       --output "${ZONES}.part" "${CDN}/misc/taxi_zone_lookup.csv"
  mv "${ZONES}.part" "${ZONES}"
fi

# ------------------------------------------------------------- documentation
# Keep the data dictionary beside the data. In six months you will not
# remember what RatecodeID = 99 means, and neither will anyone reading
# your repo.
for DOC in data_dictionary_trip_records_yellow trip_record_user_guide; do
  OUT="${DATA_DIR}/reference/${DOC}.pdf"
  if [[ ! -s "${OUT}" ]]; then
    echo "  [get ] ${DOC}.pdf"
    curl --fail --location --silent --show-error \
         --output "${OUT}" \
         "https://www.nyc.gov/assets/tlc/downloads/pdf/${DOC}.pdf" || \
      echo "         (skipped — not critical)"
  fi
done

echo
echo "==> what you now have"
echo
ls -lh "${DATA_DIR}/yellow/" | tail -n +2 | awk '{printf "  %-42s %s\n", $9, $5}'
echo
printf "  %-42s %s\n" "taxi_zone_lookup.csv" "$(du -h "${ZONES}" | cut -f1)"
echo "  zone rows: $(( $(wc -l < "${ZONES}") - 1 ))"
echo
TOTAL=$(du -sh "${DATA_DIR}" | cut -f1)
echo "==> total on disk: ${TOTAL}"
echo
echo "Next: bash scripts/p1-01-create-buckets.sh"
