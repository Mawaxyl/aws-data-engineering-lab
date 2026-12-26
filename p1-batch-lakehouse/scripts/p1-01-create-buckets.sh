#!/usr/bin/env bash
#
# p1-01-create-buckets.sh — the three S3 buckets P1 needs, hardened.
#
#   source scripts/p1-env.sh
#   bash scripts/p1-01-create-buckets.sh
#
# Idempotent: re-running re-asserts every setting and creates nothing twice.
# Cost: $0.00. An empty bucket is free.

set -euo pipefail

: "${AWS_REGION:?source scripts/p1-env.sh first}"
: "${RAW_BUCKET:?}" ; : "${LAKE_BUCKET:?}" ; : "${OPS_BUCKET:?}"

# ---------------------------------------------------------------------------
make_bucket () {
  local B="$1"

  if aws s3api head-bucket --bucket "$B" >/dev/null 2>&1; then
    echo "  [have] s3://${B}"
  else
    echo "  [make] s3://${B}"
    # eu-west-1 REQUIRES LocationConstraint. us-east-1 rejects it.
    # That asymmetry is a genuine AWS wart and a frequent exam question.
    aws s3api create-bucket \
      --bucket "$B" \
      --region "$AWS_REGION" \
      --create-bucket-configuration "LocationConstraint=${AWS_REGION}" >/dev/null
  fi

  # --- block every form of public access -----------------------------------
  # On by default for buckets created since April 2023, but asserted here
  # because "it defaults to safe" is not the same as "I verified it is safe".
  aws s3api put-public-access-block --bucket "$B" \
    --public-access-block-configuration \
    "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

  # --- default encryption, SSE-S3 ------------------------------------------
  # SSE-S3 (AES256) is free. SSE-KMS costs per request and is P7's topic.
  # BucketKeyEnabled cuts KMS request costs if you ever switch to KMS, and
  # costs nothing to set now.
  aws s3api put-bucket-encryption --bucket "$B" \
    --server-side-encryption-configuration \
    '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"},"BucketKeyEnabled":true}]}'

  # --- ownership: disable ACLs entirely ------------------------------------
  # Bucket-owner-enforced means object ACLs are ignored and access is decided
  # purely by IAM and bucket policy. One access model instead of two.
  aws s3api put-bucket-ownership-controls --bucket "$B" \
    --ownership-controls 'Rules=[{ObjectOwnership=BucketOwnerEnforced}]'

  # --- tags ----------------------------------------------------------------
  aws s3api put-bucket-tagging --bucket "$B" \
    --tagging "TagSet=[{Key=project,Value=${PROJECT}},{Key=owner,Value=${OWNER}},{Key=env,Value=${ENVIRONMENT}}]"
}

echo "==> buckets"
make_bucket "$RAW_BUCKET"
make_bucket "$LAKE_BUCKET"
make_bucket "$OPS_BUCKET"
echo

# ---------------------------------------------------------------------------
echo "==> versioning on the raw bucket only"
# This is what makes bronze genuinely immutable. Without it, "immutable by
# convention" means "mutable the first time someone runs the wrong aws s3 sync".
aws s3api put-bucket-versioning --bucket "$RAW_BUCKET" \
  --versioning-configuration Status=Enabled
echo "  [done] s3://${RAW_BUCKET} versioning = Enabled"
echo
echo "  Deliberately NOT versioned: lake and ops."
echo "  Spark rewrites files constantly; versioning them would quietly store"
echo "  every intermediate version forever and bill you for all of it."
echo

# ---------------------------------------------------------------------------
echo "==> lifecycle rules"

# ---- raw: keep current objects forever, tidy old versions and dead uploads
aws s3api put-bucket-lifecycle-configuration --bucket "$RAW_BUCKET" \
  --lifecycle-configuration '{
    "Rules": [
      {
        "ID": "abort-incomplete-multipart-uploads",
        "Status": "Enabled",
        "Filter": {"Prefix": ""},
        "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}
      },
      {
        "ID": "expire-noncurrent-versions-after-90d",
        "Status": "Enabled",
        "Filter": {"Prefix": ""},
        "NoncurrentVersionExpiration": {"NoncurrentDays": 90}
      }
    ]
  }'
echo "  [done] ${RAW_BUCKET}"

# ---- lake: just the multipart hygiene rule
aws s3api put-bucket-lifecycle-configuration --bucket "$LAKE_BUCKET" \
  --lifecycle-configuration '{
    "Rules": [
      {
        "ID": "abort-incomplete-multipart-uploads",
        "Status": "Enabled",
        "Filter": {"Prefix": ""},
        "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}
      }
    ]
  }'
echo "  [done] ${LAKE_BUCKET}"

# ---- ops: nothing here is precious. Expire it.
aws s3api put-bucket-lifecycle-configuration --bucket "$OPS_BUCKET" \
  --lifecycle-configuration '{
    "Rules": [
      {
        "ID": "expire-athena-results-7d",
        "Status": "Enabled",
        "Filter": {"Prefix": "athena-results/"},
        "Expiration": {"Days": 7}
      },
      {
        "ID": "expire-glue-temp-3d",
        "Status": "Enabled",
        "Filter": {"Prefix": "glue-temp/"},
        "Expiration": {"Days": 3}
      },
      {
        "ID": "expire-glue-logs-14d",
        "Status": "Enabled",
        "Filter": {"Prefix": "glue-logs/"},
        "Expiration": {"Days": 14}
      },
      {
        "ID": "abort-incomplete-multipart-uploads",
        "Status": "Enabled",
        "Filter": {"Prefix": ""},
        "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}
      }
    ]
  }'
echo "  [done] ${OPS_BUCKET}"
echo
echo "  The abort-incomplete-multipart rule is the one nobody sets and"
echo "  everybody should. A failed 5 GB upload leaves its parts in the bucket,"
echo "  billing monthly, invisible to 'aws s3 ls'. This rule reaps them."
echo

# ---------------------------------------------------------------------------
echo "==> prefix skeleton"
# S3 has no directories, so these are zero-byte marker objects purely so the
# console shows the intended layout before any real data exists. They are
# documentation, not structure.
for P in \
  "${OPS_BUCKET}/athena-results/" \
  "${OPS_BUCKET}/glue-scripts/" \
  "${OPS_BUCKET}/glue-temp/" \
  "${OPS_BUCKET}/glue-logs/" \
  "${OPS_BUCKET}/dq-results/" \
  "${LAKE_BUCKET}/silver/" \
  "${LAKE_BUCKET}/gold/" \
  "${LAKE_BUCKET}/quarantine/" ; do
  aws s3api put-object --bucket "${P%%/*}" --key "${P#*/}" >/dev/null
  echo "  [done] s3://${P}"
done

echo
echo "==> done. Running cost of the above: \$0.00"
echo
echo "Next: bash scripts/p1-02-upload-raw.sh"
