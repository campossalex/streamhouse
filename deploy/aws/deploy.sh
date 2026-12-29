#!/usr/bin/env bash
# deploy.sh — the whole workshop stack on one EC2 instance, in one command.
#
#   deploy/aws/deploy.sh --services-only    create (or update) the instance, upload this
#                                           folder, run ./start.sh --services-only there:
#                                           a workshop, attendees start from Lab 1
#   deploy/aws/deploy.sh                    the same with plain ./start.sh: a demo, every
#                                           lab job submitted and tiering started
#   deploy/aws/deploy.sh --check            the preflight checks only
#
#   EXTRA_CIDRS="198.51.100.0/24 203.0.113.9/32" deploy/aws/deploy.sh
#                                           also let these in (attendees, a venue)
#
# --services-only and --reset go to start.sh on the instance. Run it again to upload your
# changes and rerun start.sh: the instance stays. On a stack with jobs running, rerun with
# --services-only (or --reset): plain start.sh would submit every job a second time.
# The instance is reachable only from this machine's public IP. Tear down: destroy.sh.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

CHECK_ONLY=0
START_ARGS=()
for a in "$@"; do
  case "$a" in
    --check) CHECK_ONLY=1 ;;
    -h|--help) sed -n '2,/^set -euo/{/^#/p;}' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    # Checked here, not by start.sh, which would refuse it only once the instance exists.
    --services-only|--reset) START_ARGS+=("$a") ;;
    *) echo "ERROR: unknown option '$a' (see --help)" >&2; exit 2 ;;
  esac
done

resolve_region

# ── Preflight ─────────────────────────────────────────────────────────────────

echo "==> Preflight checks (this machine, and the AWS account)"

for c in curl jq ssh rsync; do
  command -v "$c" >/dev/null 2>&1 || pf_fail "'$c' is not installed."
done
check_terraform
if check_aws; then
  # TF_VAR_instance_type, else what the last deploy used, else the default.
  INSTANCE_TYPE="${TF_VAR_instance_type:-$(jq -r '.instance_type // empty' "$VARS_FILE" 2>/dev/null || true)}"
  INSTANCE_TYPE="${INSTANCE_TYPE:-m7g.2xlarge}"
  if [ -n "$(aws ec2 describe-instance-type-offerings --region "$REGION" --location-type region \
        --filters "Name=instance-type,Values=$INSTANCE_TYPE" --query 'InstanceTypeOfferings[0]' --output text 2>/dev/null | grep -v None)" ]; then
    pf_ok "Instance type $INSTANCE_TYPE is offered in $REGION."
  else
    pf_fail "Instance type $INSTANCE_TYPE is not offered in $REGION: set TF_VAR_instance_type or AWS_REGION."
  fi
  if [ "$(aws ec2 describe-vpcs --region "$REGION" --filters Name=isDefault,Values=true \
        --query 'length(Vpcs)' --output text 2>/dev/null)" = "1" ]; then
    pf_ok "$REGION has a default VPC."
  else
    pf_fail "$REGION has no default VPC, which this deployment uses: create one with 'aws ec2 create-default-vpc --region $REGION'."
  fi
  # Standard On-Demand instances: a vCPU quota per region (L-1216C47A).
  quota="$(aws service-quotas get-service-quota --region "$REGION" --service-code ec2 --quota-code L-1216C47A \
           --query 'Quota.Value' --output text 2>/dev/null || true)"
  vcpus="$(aws ec2 describe-instance-types --region "$REGION" --instance-types "$INSTANCE_TYPE" \
           --query 'InstanceTypes[0].VCpuInfo.DefaultVCpus' --output text 2>/dev/null || true)"
  if [ -n "$quota" ] && [ -n "$vcpus" ] && [ "${quota%.*}" -lt "$vcpus" ] 2>/dev/null; then
    pf_fail "Your On-Demand vCPU quota in $REGION is ${quota%.*}; $INSTANCE_TYPE needs $vcpus. Ask for more in Service Quotas."
  elif [ -n "$vcpus" ]; then
    pf_ok "$INSTANCE_TYPE: $vcpus vCPUs, within your quota${quota:+ (${quota%.*})}."
  fi
fi

MY_IP="$(curl -sf -m 10 https://checkip.amazonaws.com | tr -d '[:space:]' || true)"
if [[ "$MY_IP" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  pf_ok "This machine's public IP: $MY_IP. Only it can reach the instance."
else
  pf_fail "Could not find this machine's public IP (https://checkip.amazonaws.com)."
fi

EXTRA=()
for c in ${EXTRA_CIDRS:-}; do
  if [[ "$c" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+/[0-9]+$ ]] && [ "$c" != "0.0.0.0/0" ]; then EXTRA+=("$c")
  else pf_fail "EXTRA_CIDRS: '$c' is not a CIDR like 198.51.100.0/24 (and 0.0.0.0/0 is refused)."; fi
done
[ ${#EXTRA[@]} -gt 0 ] && pf_info "Also let in: ${EXTRA[*]}"

echo "    ${PF_FAIL} failed, ${PF_WARN} warning(s)."
if [ "$PF_FAIL" -gt 0 ]; then
  echo ""; echo "ERROR: fix the failed checks above, then run deploy.sh again."; exit 1
fi
[ "$CHECK_ONLY" = "1" ] && exit 0

# ── Terraform ─────────────────────────────────────────────────────────────────

jq -n --arg region "$REGION" --arg ip "$MY_IP/32" --arg type "$INSTANCE_TYPE" --arg extra "${EXTRA[*]:-}" \
  '{region: $region, allowed_cidrs: ([$ip] + ($extra | split(" ") | map(select(. != ""))) | unique), instance_type: $type}' > "$VARS_FILE"

echo ""
echo "==> Creating the instance ($INSTANCE_TYPE in $REGION)..."
tf init -input=false -upgrade >/dev/null
tf apply -input=false -auto-approve
IP="$(tf output -raw public_ip)"
SSH="ssh $(ssh_opts)"

# ── Wait for SSH and Docker ───────────────────────────────────────────────────

echo ""
echo -n "==> Waiting for the instance to finish installing Docker "
for i in $(seq 1 90); do
  if $SSH "ubuntu@$IP" test -f /var/lib/streamhouse-ready 2>/dev/null; then echo " OK"; break; fi
  [ "$i" = 90 ] && { echo " TIMEOUT"; echo "See: $SSH ubuntu@$IP sudo tail /var/log/cloud-init-output.log"; exit 1; }
  echo -n "."; sleep 10
done

# ── Upload the project ───────────────────────────────────────────────
# This folder as it is now, uncommitted changes included. lib/ is left out: start.sh
# downloads the JARs on the instance, faster than uploading them.

echo "==> Uploading the project"
rsync -az --delete -e "$SSH" \
  --exclude .git --exclude .idea --exclude .env --exclude '/lib/' --exclude .DS_Store \
  --exclude 'deploy/aws/.terraform*' --exclude 'deploy/aws/*.tfstate*' --exclude 'deploy/aws/*.pem' \
  --exclude 'deploy/aws/known_hosts' --exclude 'deploy/aws/*.tfvars.json' \
  "$ROOT_DIR/" "ubuntu@$IP:streamhouse/"

# Docker Compose reads .env. PUBLIC_HOST is the address the browser uses (CloudBeaver needs
# it); your own .env, if there is one (TM_PROCESS_SIZE, PRELOAD_DDL), goes along with it.
{ [ -f "$ROOT_DIR/.env" ] && grep -v '^[[:space:]]*PUBLIC_HOST=' "$ROOT_DIR/.env" || true; echo "PUBLIC_HOST=$IP"; } \
  | $SSH "ubuntu@$IP" 'umask 077 && cat > streamhouse/.env'

# ── start.sh on the instance ──────────────────────────────────────────────────

echo "==> Running ./start.sh ${START_ARGS[*]:-} on the instance"
TTY=""; [ -t 0 ] && TTY=-t   # a terminal: keep start.sh's colors and progress dots
$SSH $TTY "ubuntu@$IP" "cd streamhouse && ./start.sh ${START_ARGS[*]:-}" || {
  echo ""; echo "start.sh failed on the instance: see above. Connect with: $SSH ubuntu@$IP"; exit 1; }

cat <<EOF

══════════════════════════════════════════════════════════════
  Streamhouse on AWS — $INSTANCE_TYPE in $REGION, open to $MY_IP${EXTRA[*]:+ and ${EXTRA[*]}} only
══════════════════════════════════════════════════════════════
  Environment home  →  http://$IP
  Flink SQL editor  →  http://$IP:8084
  Flink Web UI      →  http://$IP:8081
  CloudBeaver       →  http://$IP:8978
  MinIO Console     →  http://$IP:9001
  Kafbat UI (Kafka) →  http://$IP:8082
  Grafana           →  http://$IP:3000
  Fluss MCP server  →  http://$IP:8090/mcp
  SSH               →  $SSH ubuntu@$IP

  The instance costs money while it runs. Remove everything:
    deploy/aws/destroy.sh
  Your IP changed? Run deploy.sh --services-only: it updates the firewall and
  submits no jobs.
══════════════════════════════════════════════════════════════
EOF
