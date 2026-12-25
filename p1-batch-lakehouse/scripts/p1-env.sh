#!/usr/bin/env bash
# source scripts/p1-env.sh   — Project 1 settings. Safe to source repeatedly.
#
# Everything in P1 reads these. Nothing is hard-coded in the other scripts,
# so the whole project can be re-pointed at a different account or region
# by editing this one file.

export AWS_REGION="eu-west-1"
export AWS_DEFAULT_REGION="eu-west-1"
export AWS_PROFILE="${AWS_PROFILE:-cm-dev}"

export OWNER="mukthar"
export ENVIRONMENT="lab"
export PROJECT="p1"

# --- identity -----------------------------------------------------------
ACCT="$(aws sts get-caller-identity --query Account --output text 2>/dev/null || true)"
export ACCT

if [[ -z "$ACCT" ]]; then
  echo "!! Not authenticated."
  echo "   Run:  aws sso login --profile ${AWS_PROFILE}"
  return 1 2>/dev/null || exit 1
fi

# --- buckets ------------------------------------------------------------
# S3 bucket names are GLOBALLY unique across every AWS account on earth,
# so the account id is appended to guarantee availability.
export RAW_BUCKET="citymove-raw-${ACCT}"
export LAKE_BUCKET="citymove-lake-${ACCT}"
export OPS_BUCKET="citymove-ops-${ACCT}"

# --- prefixes -----------------------------------------------------------
export RAW_YELLOW_PREFIX="tlc/yellow"
export RAW_ZONES_PREFIX="tlc/zones"
export SILVER_PREFIX="silver/trips"
export GOLD_PREFIX="gold/daily_zone_revenue"
export QUARANTINE_PREFIX="quarantine/trips"

# --- catalog ------------------------------------------------------------
export DB_RAW="citymove_raw"
export DB_SILVER="citymove_silver"
export DB_GOLD="citymove_gold"
export GLUE_ROLE="CityMoveGlueServiceRole"
export ATHENA_WORKGROUP="citymove"

# --- the months this project ingests -----------------------------------
# 2024-12 is the LAST month WITHOUT cbd_congestion_fee.
# 2025-01 is the FIRST month WITH it.  That boundary is the whole lesson.
export MONTHS="2024-12 2025-01 2025-02"

# Phase 3 adds these to prove the pipeline scales. Don't download yet.
export MONTHS_EXTRA="2025-03 2025-04 2025-05 2025-06"

# --- local paths --------------------------------------------------------
export DATA_DIR="${DATA_DIR:-$HOME/aws-data-engineering-lab/p1-batch-lakehouse/data}"

echo "account=${ACCT}  region=${AWS_REGION}  profile=${AWS_PROFILE}"
echo "raw=${RAW_BUCKET}"
echo "lake=${LAKE_BUCKET}"
echo "ops=${OPS_BUCKET}"
