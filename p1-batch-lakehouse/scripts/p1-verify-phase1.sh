#!/usr/bin/env bash
#
# p1-verify-phase1.sh — prove Phase 1 is actually done.
#
#   source scripts/p1-env.sh
#   bash scripts/p1-verify-phase1.sh
#
# Read-only. Costs nothing. Exits non-zero if anything FAILs, so it works
# in CI later.
#
# Every boolean read with `--output text` is lowercased before comparison.
# The AWS CLI renders JSON true/false as Python-style True/False in text
# output, which is exactly the bug that produced two false FAILs in the
# P0 verifier. Learn it once.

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

: "${RAW_BUCKET:?source scripts/p1-env.sh first}"

# ===========================================================================
hdr "Identity and region"

WHO=$(aws sts get-caller-identity --output json 2>/dev/null || true)
if [[ -z "$WHO" ]]; then
  bad "not authenticated — run: aws sso login --profile ${AWS_PROFILE}"
  echo ; echo "Nothing else can be checked. Stopping." ; exit 1
fi

THIS_ACCT=$(echo "$WHO" | grep -o '"Account": *"[0-9]*"' | grep -o '[0-9]\{12\}')
ARN=$(echo "$WHO" | grep -o '"Arn": *"[^"]*"' | cut -d'"' -f4)

[[ "$THIS_ACCT" == "$ACCT" ]] \
  && ok "account ${THIS_ACCT}" \
  || bad "account mismatch: env says ${ACCT}, caller is ${THIS_ACCT}"

case "$ARN" in
  *AWSReservedSSO*) ok "identity is an SSO role, not an IAM user" ;;
  *:root)           bad "you are signed in as ROOT. Stop. Use: aws sso login --profile cm-dev" ;;
  *user/*)          warn "identity is an IAM user — P0 said no IAM users: ${ARN}" ;;
  *)                ok "identity: ${ARN##*/}" ;;
esac

[[ "$AWS_REGION" == "eu-west-1" ]] \
  && ok "region eu-west-1" \
  || bad "region is ${AWS_REGION}, expected eu-west-1"

[[ ! -f "$HOME/.aws/credentials" ]] \
  && ok "$HOME/.aws/credentials does not exist (no long-lived keys)" \
  || warn "$HOME/.aws/credentials exists — check it holds nothing real"

# ===========================================================================
hdr "Buckets exist, in the right region"

for B in "$RAW_BUCKET" "$LAKE_BUCKET" "$OPS_BUCKET"; do
  if aws s3api head-bucket --bucket "$B" >/dev/null 2>&1; then
    LOC=$(aws s3api get-bucket-location --bucket "$B" \
            --query 'LocationConstraint' --output text 2>/dev/null)
    if [[ "$LOC" == "eu-west-1" ]]; then
      ok "s3://${B} in eu-west-1"
    else
      bad "s3://${B} is in '${LOC}', not eu-west-1"
    fi
  else
    bad "s3://${B} does not exist or is not reachable"
  fi
done

# ===========================================================================
hdr "Bucket hardening"

for B in "$RAW_BUCKET" "$LAKE_BUCKET" "$OPS_BUCKET"; do
  SHORT="${B%-*}"

  # --- public access block: all four flags must be true
  # `--output text` returns the four booleans tab-separated as True/False,
  # so: lowercase, squash whitespace to single spaces, then look for "false".
  PAB=$(aws s3api get-public-access-block --bucket "$B" \
          --query 'PublicAccessBlockConfiguration.[BlockPublicAcls,IgnorePublicAcls,BlockPublicPolicy,RestrictPublicBuckets]' \
          --output text 2>/dev/null | lower | tr -s '[:space:]' ' ' | sed 's/ *$//')
  if [[ -z "$PAB" ]]; then
    bad "${SHORT}: no public access block configured at all"
  elif [[ "$PAB" == *false* ]]; then
    bad "${SHORT}: a public-access block is OFF → ${PAB}"
  else
    ok "${SHORT}: all four public-access blocks on"
  fi

  # --- default encryption
  ENC=$(aws s3api get-bucket-encryption --bucket "$B" \
          --query 'ServerSideEncryptionConfiguration.Rules[0].ApplyServerSideEncryptionByDefault.SSEAlgorithm' \
          --output text 2>/dev/null || echo "none")
  [[ "$ENC" == "AES256" || "$ENC" == "aws:kms" ]] \
    && ok "${SHORT}: default encryption ${ENC}" \
    || bad "${SHORT}: no default encryption (got '${ENC}')"

  # --- ACLs disabled
  OWN=$(aws s3api get-bucket-ownership-controls --bucket "$B" \
          --query 'OwnershipControls.Rules[0].ObjectOwnership' \
          --output text 2>/dev/null || echo "none")
  [[ "$OWN" == "BucketOwnerEnforced" ]] \
    && ok "${SHORT}: ACLs disabled (BucketOwnerEnforced)" \
    || warn "${SHORT}: ObjectOwnership is '${OWN}' — ACLs still evaluated"

  # --- lifecycle present
  LC=$(aws s3api get-bucket-lifecycle-configuration --bucket "$B" \
         --query 'length(Rules)' --output text 2>/dev/null || echo "0")
  [[ "$LC" =~ ^[0-9]+$ && "$LC" -ge 1 ]] \
    && ok "${SHORT}: ${LC} lifecycle rule(s)" \
    || bad "${SHORT}: no lifecycle rules — incomplete uploads will bill forever"

  # --- abort-incomplete-multipart specifically
  MPU=$(aws s3api get-bucket-lifecycle-configuration --bucket "$B" \
          --query 'Rules[?AbortIncompleteMultipartUpload!=null] | length(@)' \
          --output text 2>/dev/null || echo "0")
  [[ "$MPU" =~ ^[0-9]+$ && "$MPU" -ge 1 ]] \
    && ok "${SHORT}: abort-incomplete-multipart rule present" \
    || warn "${SHORT}: no abort-incomplete-multipart rule"

  # --- no public bucket policy
  POL=$(aws s3api get-bucket-policy-status --bucket "$B" \
          --query 'PolicyStatus.IsPublic' --output text 2>/dev/null | lower || echo "false")
  [[ "$POL" == "false" || -z "$POL" ]] \
    && ok "${SHORT}: bucket policy is not public" \
    || bad "${SHORT}: BUCKET POLICY IS PUBLIC"

  # --- tags for cost allocation
  TAGS=$(aws s3api get-bucket-tagging --bucket "$B" \
           --query 'TagSet[].Key' --output text 2>/dev/null | lower || echo "")
  if [[ "$TAGS" == *project* && "$TAGS" == *owner* && "$TAGS" == *env* ]]; then
    ok "${SHORT}: tagged project/owner/env"
  else
    warn "${SHORT}: missing one of project/owner/env tags (got: ${TAGS:-none})"
  fi
done

# ===========================================================================
hdr "Versioning — raw yes, the others deliberately no"

RAWVER=$(aws s3api get-bucket-versioning --bucket "$RAW_BUCKET" \
           --query 'Status' --output text 2>/dev/null || echo "none")
[[ "$RAWVER" == "Enabled" ]] \
  && ok "raw bucket versioning = Enabled (bronze is immutable)" \
  || bad "raw bucket versioning = '${RAWVER}' — bronze is NOT protected"

for B in "$LAKE_BUCKET" "$OPS_BUCKET"; do
  V=$(aws s3api get-bucket-versioning --bucket "$B" \
        --query 'Status' --output text 2>/dev/null || echo "none")
  if [[ "$V" == "Enabled" ]]; then
    warn "${B%-*}: versioning is ON — Spark rewrites will accumulate versions and bill"
  else
    ok "${B%-*}: versioning off, as intended"
  fi
done

# ===========================================================================
hdr "The data itself"

for M in ${MONTHS}; do
  KEY="${RAW_YELLOW_PREFIX}/ingest_month=${M}/yellow_tripdata_${M}.parquet"
  SZ=$(aws s3api head-object --bucket "$RAW_BUCKET" --key "$KEY" \
         --query 'ContentLength' --output text 2>/dev/null || echo "0")
  if [[ "$SZ" =~ ^[0-9]+$ ]] && (( SZ > 10000000 )); then
    ok "ingest_month=${M}  $(( SZ / 1024 / 1024 )) MB"
  elif [[ "$SZ" == "0" ]]; then
    bad "ingest_month=${M}  MISSING"
  else
    bad "ingest_month=${M}  only ${SZ} bytes — truncated or an HTML error page"
  fi
done

ZSZ=$(aws s3api head-object --bucket "$RAW_BUCKET" \
        --key "${RAW_ZONES_PREFIX}/taxi_zone_lookup.csv" \
        --query 'ContentLength' --output text 2>/dev/null || echo "0")
if [[ "$ZSZ" =~ ^[0-9]+$ ]] && (( ZSZ > 1000 )); then
  ok "zone lookup present (${ZSZ} bytes)"
else
  bad "zone lookup missing or empty"
fi

# --- partition prefixes present and nothing unexpected
# Works the folder names out from the object keys. An earlier version passed
# --delimiter "/", but Git Bash on Windows rewrites a lone "/" argument into a
# Windows path, so AWS was asked to split on the wrong text and found nothing.
FOUND=$(aws s3api list-objects-v2 --bucket "$RAW_BUCKET" \
          --prefix "${RAW_YELLOW_PREFIX}/" \
          --query 'Contents[].Key' --output text 2>/dev/null \
        | tr -d '\r' | tr '\t' '\n' | sed 's|/[^/]*$|/|' | sort -u)
NFOUND=$(echo "$FOUND" | tr '\t' '\n' | grep -c 'ingest_month=' || true)
NWANT=$(echo "$MONTHS" | wc -w | tr -d ' ')
[[ "$NFOUND" == "$NWANT" ]] \
  && ok "${NFOUND} ingest_month= partition prefixes, as expected" \
  || warn "found ${NFOUND} partition prefixes, expected ${NWANT}"

for P in $FOUND; do
  [[ "$P" == *"ingest_month="* ]] \
    || warn "unexpected prefix under ${RAW_YELLOW_PREFIX}/: ${P} (crawler will not treat this as a partition)"
done

# ===========================================================================
hdr "Cost guardrails still in place"

NAT=$(aws ec2 describe-nat-gateways --region "$AWS_REGION" \
        --filter "Name=state,Values=available,pending" \
        --query 'length(NatGateways)' --output text 2>/dev/null | add_pages)
[[ "$NAT" == "0" ]] \
  && ok "no NAT Gateways (would be ~\$33/month each)" \
  || bad "${NAT} NAT Gateway(s) RUNNING — delete now"

BUD=$(aws budgets describe-budgets --account-id "$ACCT" \
        --query 'length(Budgets)' --output text 2>/dev/null || echo "unknown")
if [[ "$BUD" =~ ^[0-9]+$ ]] && (( BUD >= 2 )); then
  ok "${BUD} budgets configured"
elif [[ "$BUD" == "unknown" ]]; then
  warn "could not read budgets (PowerUserAccess may not include budgets:Describe*)"
else
  bad "only ${BUD} budget(s) — the \$2/day tripwire is your only safety net"
fi

# Nothing in P1 Phase 1 should be running compute at all.
GJ=$(aws glue get-job-runs --region "$AWS_REGION" --job-name citymove-silver-trips \
       --query "length(JobRuns[?JobRunState=='RUNNING'])" --output text 2>/dev/null | add_pages)
[[ "$GJ" == "0" ]] \
  && ok "no Glue job runs in flight" \
  || bad "${GJ} Glue job run(s) RUNNING"

SESS=$(aws glue list-sessions --region "$AWS_REGION" \
         --query "length(Ids)" --output text 2>/dev/null | add_pages)
[[ "$SESS" == "0" ]] \
  && ok "no Glue interactive sessions open" \
  || bad "${SESS} Glue interactive session(s) OPEN — these bill while idle. Stop them."

# ===========================================================================
hdr "Storage footprint"

TOTAL=$(aws s3api list-objects-v2 --bucket "$RAW_BUCKET" \
          --query 'sum(Contents[].Size)' --output text 2>/dev/null | add_pages)
if [[ "$TOTAL" =~ ^[0-9]+$ ]] && (( TOTAL > 0 )); then
  MB=$(( TOTAL / 1024 / 1024 ))
  COST=$(awk -v m="$MB" 'BEGIN{printf "%.4f", m/1024*0.023}')
  ok "raw bucket holds ${MB} MB → \$${COST}/month"
else
  warn "raw bucket appears empty"
fi

# ===========================================================================
printf "\n\033[1m────────────────────────────────────────────\033[0m\n"
printf "  PASS %d   WARN %d   FAIL %d\n" "$PASS" "$WARN" "$FAIL"
printf "\033[1m────────────────────────────────────────────\033[0m\n\n"

if (( FAIL == 0 )); then
  echo "Phase 1 is done. Bronze is landed, versioned, encrypted and private."
  echo "Running cost from here: about \$0.01/month. No compute is provisioned."
  echo
  echo "Next: P1-PHASE-2-catalog-and-athena.md"
  exit 0
else
  echo "Fix the FAILs before Phase 2. Phase 2 builds on all of them."
  echo
  echo "If a FAIL looks wrong, check it by hand before changing anything —"
  echo "the P0 verifier had a real bug that reported two healthy settings as"
  echo "broken. Verifiers are code, and code has bugs."
  exit 1
fi
