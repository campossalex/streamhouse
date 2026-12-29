# Shared by deploy.sh and destroy.sh. Sourced, not run.

AWS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$AWS_DIR/../.." && pwd)"
# What deploy.sh decided (region, allowed IP), so destroy.sh and a redeploy reuse it.
VARS_FILE="$AWS_DIR/deploy.auto.tfvars.json"
TF_IMAGE=hashicorp/terraform:1.17.3

PF_FAIL=0
PF_WARN=0
pf_ok()   { printf '    \033[32mOK\033[0m    %s\n' "$1"; }
pf_info() { printf '    \033[36mINFO\033[0m  %s\n' "$1"; }
pf_warn() { printf '    \033[33mWARN\033[0m  %s\n' "$1"; PF_WARN=$((PF_WARN + 1)); }
pf_fail() { printf '    \033[31mFAIL\033[0m  %s\n' "$1"; PF_FAIL=$((PF_FAIL + 1)); }

# Terraform itself if installed, else its official image (Docker only needed then). The
# image gets the AWS CLI's current credentials as environment variables, so profiles,
# SSO and assumed roles all work, and nothing from ~/.aws is mounted.
tf() {
  if command -v terraform >/dev/null 2>&1; then
    (cd "$AWS_DIR" && terraform "$@")
  else
    local creds
    creds="$(aws configure export-credentials --format env-no-export)" || return 1
    docker run --rm -i --user "$(id -u):$(id -g)" -e HOME=/tmp \
      --env-file <(printf '%s\n' "$creds"; echo "AWS_REGION=$REGION") \
      -v "$AWS_DIR:/work" -w /work "$TF_IMAGE" "$@"
  fi
}

resolve_region() {
  REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-}}"
  [ -z "$REGION" ] && [ -f "$VARS_FILE" ] && REGION="$(jq -r '.region // empty' "$VARS_FILE")"
  [ -z "$REGION" ] && REGION="$(aws configure get region 2>/dev/null || true)"
  REGION="${REGION:-eu-central-1}"
}

check_aws() {
  if ! command -v aws >/dev/null 2>&1; then
    pf_fail "The AWS CLI is not installed: https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html"
    return 1
  fi
  local who
  if who="$(aws sts get-caller-identity --query Arn --output text 2>/dev/null)"; then
    pf_ok "AWS credentials: $who (region $REGION)"
  else
    pf_fail "The AWS CLI has no working credentials: run 'aws configure' or 'aws sso login', or set AWS_PROFILE."
    return 1
  fi
}

check_terraform() {
  if command -v terraform >/dev/null 2>&1; then
    pf_ok "Terraform $(terraform version -json 2>/dev/null | jq -r .terraform_version)"
  elif docker info >/dev/null 2>&1; then
    pf_ok "Terraform not installed: using the $TF_IMAGE image through Docker."
  else
    pf_fail "Neither Terraform nor a running Docker: install Terraform (https://developer.hashicorp.com/terraform/install) or start Docker."
  fi
}

ssh_opts() {
  local key; key="$(tf output -raw ssh_key_file 2>/dev/null || true)"
  key="$AWS_DIR/$(basename "${key:-streamhouse-key.pem}")"
  echo "-i $key -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=$AWS_DIR/known_hosts -o ConnectTimeout=8 -o ServerAliveInterval=30"
}
