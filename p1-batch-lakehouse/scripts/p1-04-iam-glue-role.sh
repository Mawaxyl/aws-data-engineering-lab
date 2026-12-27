#!/usr/bin/env bash
#
# p1-04-iam-glue-role.sh — the Glue service role.
#
#   aws sso login --profile cm-admin
#   export AWS_PROFILE=cm-admin
#   source scripts/p1-env.sh
#   bash scripts/p1-04-iam-glue-role.sh
#
# MUST run as cm-admin, not cm-dev.
#   cm-dev has PowerUserAccess, whose policy is "allow everything EXCEPT
#   iam:*, organizations:*, account:*". So cm-dev cannot create a role.
#   That is not a misconfiguration — it is PowerUserAccess working correctly,
#   and it is why your DataEngineer identity cannot grant itself privileges.
#
# Idempotent. Costs nothing — IAM is free.

set -euo pipefail

: "${ACCT:?source scripts/p1-env.sh first}"
: "${GLUE_ROLE:?}"

INFRA="$(cd "$(dirname "${BASH_SOURCE[0]}")/../infra" && pwd)"
TMP="$(mktemp -d)"
# aws.exe is a Windows program and cannot open Git Bash paths like /c/Users/...
# cygpath -m turns them into C:/Users/..., which both sides understand.
if command -v cygpath >/dev/null 2>&1; then
  INFRA="$(cygpath -m "$INFRA")"
  TMP="$(cygpath -m "$TMP")"
fi
trap 'rm -rf "$TMP"' EXIT

# ---------------------------------------------------------------- guard rail
CALLER=$(aws sts get-caller-identity --query Arn --output text)
if [[ "$CALLER" != *AdminAccess* && "$CALLER" != *Admin* ]]; then
  echo "!! You appear to be running as: ${CALLER}"
  echo
  echo "   This script creates an IAM role, which PowerUserAccess cannot do."
  echo "   Run:"
  echo "       aws sso login --profile cm-admin"
  echo "       export AWS_PROFILE=cm-admin"
  echo "       source scripts/p1-env.sh"
  echo "       bash scripts/p1-04-iam-glue-role.sh"
  echo
  read -r -p "   Continue anyway? [y/N] " yn
  [[ "$yn" == "y" || "$yn" == "Y" ]] || exit 1
fi

# -------------------------------------------------------------- the role
echo "==> role ${GLUE_ROLE}"

if aws iam get-role --role-name "$GLUE_ROLE" >/dev/null 2>&1; then
  echo "  [have] ${GLUE_ROLE}"
else
  echo "  [make] ${GLUE_ROLE}"
  aws iam create-role \
    --role-name "$GLUE_ROLE" \
    --assume-role-policy-document "file://${INFRA}/glue-trust-policy.json" \
    --description "CityMove P1 - Glue crawlers and ETL jobs" \
    --max-session-duration 7200 \
    --tags "Key=project,Value=${PROJECT}" "Key=owner,Value=${OWNER}" "Key=env,Value=${ENVIRONMENT}" \
    >/dev/null
fi

# ------------------------------------------- the AWS-managed Glue policy
# AWSGlueServiceRole grants: the whole Glue Data Catalog API, CloudWatch
# Logs writes, EC2 network-interface calls (so Glue can put ENIs in your
# VPC), and S3 access ONLY to buckets whose name starts with "aws-glue-".
# Your buckets are not called that. Hence the custom policy below. This
# surprises everyone exactly once.
echo "==> attaching AWSGlueServiceRole"
aws iam attach-role-policy \
  --role-name "$GLUE_ROLE" \
  --policy-arn "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
echo "  [done]"

# -------------------------------------------------- the custom S3 policy
echo "==> inline S3 policy (scoped to your three buckets)"
sed "s/ACCOUNT_ID/${ACCT}/g" "${INFRA}/glue-s3-policy.json" > "${TMP}/s3.json"

aws iam put-role-policy \
  --role-name "$GLUE_ROLE" \
  --policy-name "CityMoveLakeS3Access" \
  --policy-document "file://${TMP}/s3.json"
echo "  [done]"
echo
echo "    Read that policy. The important thing is what it DOES NOT say:"
echo "    there is no s3:PutObject on citymove-raw. Bronze is read-only to"
echo "    the entire pipeline. 'Immutable by convention' is a promise;"
echo "    'no write permission' is an enforcement."
echo

# ------------------------------------- PassRole for the DataEngineer set
echo "==> PassRole policy document prepared for the DataEngineer permission set"
sed "s/ACCOUNT_ID/${ACCT}/g" "${INFRA}/dataengineer-passrole-policy.json" \
  > "${TMP}/passrole.json"
cp "${TMP}/passrole.json" "${INFRA}/dataengineer-passrole-policy.rendered.json"
echo "  [done] infra/dataengineer-passrole-policy.rendered.json"
echo
echo "    This one you attach BY HAND, in IAM Identity Center, because it"
echo "    modifies a permission set rather than a role. Step 2c of the guide."
echo

# ------------------------------------------------------------- summarise
echo "==> what the role now has"
echo
echo "  ARN:  $(aws iam get-role --role-name "$GLUE_ROLE" --query 'Role.Arn' --output text)"
echo
echo "  Managed policies:"
aws iam list-attached-role-policies --role-name "$GLUE_ROLE" \
  --query 'AttachedPolicies[].PolicyName' --output text | tr '\t' '\n' | sed 's/^/    /'
echo
echo "  Inline policies:"
aws iam list-role-policies --role-name "$GLUE_ROLE" \
  --query 'PolicyNames' --output text | tr '\t' '\n' | sed 's/^/    /'
echo
echo "  Trust policy:"
aws iam get-role --role-name "$GLUE_ROLE" \
  --query 'Role.AssumeRolePolicyDocument.Statement[0].Principal' --output json | sed 's/^/    /'
echo
echo "Next: step 2c of the guide (PassRole), then scripts/p1-05-catalog.sh"
