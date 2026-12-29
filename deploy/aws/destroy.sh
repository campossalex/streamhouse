#!/usr/bin/env bash
# destroy.sh — remove everything deploy.sh created: the instance and its disk (all the
# workshop's data), the security group and the SSH key pair. One command, no prompt.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

resolve_region

echo "==> Preflight checks"
check_terraform
check_aws || true
if [ ! -f "$AWS_DIR/terraform.tfstate" ]; then
  pf_info "No Terraform state in deploy/aws: nothing was deployed from this folder."
  exit 0
fi
echo "    ${PF_FAIL} failed, ${PF_WARN} warning(s)."
[ "$PF_FAIL" -gt 0 ] && { echo "ERROR: fix the failed checks above, then run destroy.sh again."; exit 1; }

echo ""
echo "==> Destroying the instance, its disk, the security group and the key pair in $REGION..."
tf init -input=false >/dev/null
# allowed_cidrs is required but unused for a destroy, if deploy.sh never wrote it.
if [ -f "$VARS_FILE" ]; then
  tf destroy -input=false -auto-approve
else
  tf destroy -input=false -auto-approve -var "region=$REGION" -var 'allowed_cidrs=["127.0.0.1/32"]'
fi

rm -f "$AWS_DIR"/*-key.pem "$AWS_DIR/known_hosts" "$VARS_FILE"
echo ""
echo "==> Done: nothing of the deployment is left in AWS."
