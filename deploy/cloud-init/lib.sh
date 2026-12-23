#!/bin/bash
# What the control plane's and the nodes' boot scripts share. The Terraform and Pulumi
# examples make each VM's user data from three parts, in this order: the variables of
# that VM (KIB_CLOUD, KIB_VERSION, ...), this file, then server.sh or node.sh.
#
# Variables every role reads:
#   KIB_CLOUD          aws, azure or gcp
#   KIB_CLUSTER        the cluster's name
#   KIB_VERSION        the kib release (0.5.36), installed from GitHub
#   KIB_SHA256         optional: the tarball's SHA-256, else the release's SHA256SUMS is trusted
#   KIB_DOWNLOAD_URL   optional: where kib-VERSION-linux-amd64.tar.gz and SHA256SUMS are
#                      (default: the GitHub release; a mirror while the repository is private)
#   KIB_POD_NETWORK    pods get A.B.N.0/24 per node (default 10.90)
#   KIB_SERVICE_NETWORK  service addresses A.B.0.0/16 (default 10.96)
#   KIB_SERVERS        the servers' private addresses, comma-separated
# and where the secrets are, per cloud:
#   aws:   KIB_REGION, KIB_SECRET_PREFIX (Secrets Manager names: PREFIXca-crt, ...)
#   azure: KIB_VAULT_NODE (ca-crt, join-key), KIB_VAULT_SERVER (token, ca-key, sa-key),
#          KIB_AZURE_CLIENT_ID (the VM's user-assigned identity), KIB_ROUTE_TABLE_ID
#   gcp:   KIB_PROJECT, KIB_SECRET_PREFIX (Secret Manager names)
#   local: KIB_SECRET_DIR, a directory shared by the VMs (deploy/test.sh's containers)

set -euo pipefail
exec > >(tee -a /var/log/kib-boot.log) 2>&1
echo "kib boot: $(date -u +%FT%TZ) role ${0##*/} cloud ${KIB_CLOUD}"

KIB_POD_NETWORK=${KIB_POD_NETWORK:-10.90}
KIB_SERVICE_NETWORK=${KIB_SERVICE_NETWORK:-10.96}
KIB_SHA256=${KIB_SHA256:-}
KIB_DOWNLOAD_URL=${KIB_DOWNLOAD_URL:-https://github.com/pszymkowiak/kib/releases/download/v${KIB_VERSION}}
export DEBIAN_FRONTEND=noninteractive

log() { echo "kib boot: $*" >&2; }

# Retries a command until it succeeds, with a pause: the network, the metadata service and
# the cloud's permissions (a role just granted) take a moment at first boot.
retry() {
  local n=0
  until "$@"; do
    n=$((n + 1))
    if [ "$n" -ge 60 ]; then
      log "giving up on: $*"
      return 1
    fi
    sleep 5
  done
}

# kib, crun from the distribution, and what kib calls (ip, iptables, openssl).
install_kib() {
  retry apt-get update -q
  retry apt-get install -yq --no-install-recommends crun iproute2 iptables ca-certificates curl jq openssl
  local tmp tarball sum
  tmp=$(mktemp -d)
  tarball="kib-${KIB_VERSION}-linux-amd64.tar.gz"
  retry curl -fsSL -o "$tmp/$tarball" "${KIB_DOWNLOAD_URL}/${tarball}"
  if [ -n "$KIB_SHA256" ]; then
    sum=$KIB_SHA256
  else
    retry curl -fsSL -o "$tmp/SHA256SUMS" "${KIB_DOWNLOAD_URL}/SHA256SUMS"
    sum=$(awk -v f="$tarball" '$2 == f || $2 == "*" f {print $1}' "$tmp/SHA256SUMS")
  fi
  if [ -z "$sum" ] || ! echo "$sum  $tmp/$tarball" | sha256sum -c -; then
    log "the checksum of $tarball does not match: kib not installed"
    exit 1
  fi
  tar -xzf "$tmp/$tarball" -C "$tmp" kib
  install -m 0755 "$tmp/kib" /usr/local/bin/kib
  rm -rf "$tmp"
  mkdir -p /etc/kib
  chmod 0700 /etc/kib
  /usr/local/bin/kib version
  case "$(/usr/local/bin/kib --help 2>&1 || true)" in
    *--join-key-file*) ;;
    *)
      log "kib $KIB_VERSION does not know join keys: these recipes need 0.5.68 or later"
      exit 1
      ;;
  esac
}

private_ip() {
  ip -4 route get 1.1.1.1 | awk '{for (i = 1; i < NF; i++) if ($i == "src") {print $(i + 1); exit}}'
}

# The cloud's metadata service and secret store.

aws_imds_token() {
  curl -fsS -X PUT -H "X-aws-ec2-metadata-token-ttl-seconds: 300" http://169.254.169.254/latest/api/token
}

aws_meta() {
  curl -fsS -H "X-aws-ec2-metadata-token: $(aws_imds_token)" "http://169.254.169.254/latest/meta-data/$1"
}

azure_token() {
  curl -fsS -H Metadata:true "http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=$1&client_id=${KIB_AZURE_CLIENT_ID}" | jq -r .access_token
}

gcp_meta() {
  curl -fsS -H Metadata-Flavor:Google "http://metadata.google.internal/computeMetadata/v1/$1"
}

gcp_token() {
  gcp_meta instance/service-accounts/default/token | jq -r .access_token
}

# The vault a secret lives in on Azure: what nodes read in one, the rest in the other, so a
# node's identity reads neither the CA's key nor the administrator's token.
azure_vault() {
  case "$1" in
    ca-crt | join-key) echo "$KIB_VAULT_NODE" ;;
    *) echo "$KIB_VAULT_SERVER" ;;
  esac
}

# Prints a secret's value, or fails when it has none yet.
secret_get() {
  local out
  case "$KIB_CLOUD" in
    aws)
      out=$(aws --region "$KIB_REGION" secretsmanager get-secret-value --secret-id "${KIB_SECRET_PREFIX}$1" --query SecretString --output text 2> /dev/null) || return 1
      ;;
    azure)
      out=$(curl -fsS -H "Authorization: Bearer $(azure_token https://vault.azure.net)" \
        "https://$(azure_vault "$1").vault.azure.net/secrets/$1?api-version=7.4" | jq -r .value) || return 1
      ;;
    gcp)
      out=$(curl -fsS -H "Authorization: Bearer $(gcp_token)" \
        "https://secretmanager.googleapis.com/v1/projects/${KIB_PROJECT}/secrets/${KIB_SECRET_PREFIX}$1/versions/latest:access" | jq -r .payload.data | base64 -d) || return 1
      ;;
    local)
      out=$(cat "$KIB_SECRET_DIR/$1" 2> /dev/null) || return 1
      ;;
  esac
  [ -n "$out" ] && [ "$out" != null ] || return 1
  printf '%s\n' "$out"
}

# Stores the content of a file as a secret's new value.
secret_put() {
  case "$KIB_CLOUD" in
    aws)
      aws --region "$KIB_REGION" secretsmanager put-secret-value --secret-id "${KIB_SECRET_PREFIX}$1" --secret-string "file://$2" > /dev/null
      ;;
    azure)
      jq -Rs '{value: .}' "$2" | curl -fsS -X PUT -H "Authorization: Bearer $(azure_token https://vault.azure.net)" \
        -H 'Content-Type: application/json' --data-binary @- "https://$(azure_vault "$1").vault.azure.net/secrets/$1?api-version=7.4" > /dev/null
      ;;
    gcp)
      base64 -w0 "$2" | jq -Rs '{payload: {data: .}}' | curl -fsS -X POST -H "Authorization: Bearer $(gcp_token)" \
        -H 'Content-Type: application/json' --data-binary @- \
        "https://secretmanager.googleapis.com/v1/projects/${KIB_PROJECT}/secrets/${KIB_SECRET_PREFIX}$1:addVersion" > /dev/null
      ;;
    local)
      install -m 0600 "$2" "$KIB_SECRET_DIR/$1"
      ;;
  esac
}

# Waits for a secret (the first server writes them), then writes it to a file only root reads.
secret_fetch() {
  local name=$1 file=$2 n=0
  until secret_get "$name" > "$file.tmp"; do
    n=$((n + 1))
    if [ "$n" -ge 360 ]; then
      log "no secret $name after 30 minutes"
      exit 1
    fi
    [ $((n % 12)) -eq 1 ] && log "waiting for the secret $name (written by the first server)"
    sleep 5
  done
  install -m 0600 "$file.tmp" "$file"
  rm -f "$file.tmp"
}

# What each cloud needs before pods can reach each other across nodes. kib's own pod network
# routes each node's pod range to that node's address; the cloud's network must carry it.
cloud_prepare() {
  case "$KIB_CLOUD" in
    aws)
      # The AWS CLI (Secrets Manager, the instance's own attributes); Ubuntu 24.04 has it as a snap.
      command -v aws > /dev/null || retry snap install aws-cli --classic
      export PATH=$PATH:/snap/bin
      # Pod addresses are not the instance's own: without this, EC2 drops them. The nodes share
      # one subnet, where EC2 delivers to the instance a route points at.
      retry aws --region "$KIB_REGION" ec2 modify-instance-attribute --instance-id "$(aws_meta instance-id)" --no-source-dest-check
      ;;
    gcp)
      # This VM's pod range is its alias IP range, which the VPC routes to it. The guest agent
      # would make the whole range local to the host (for alias IPs of the host's own use),
      # which would take the pods' traffic away from the bridge.
      mkdir -p /etc/default
      if ! grep -q '^\[IpForwarding\]' /etc/default/instance_configs.cfg 2> /dev/null; then
        printf '[IpForwarding]\nip_aliases = false\n' >> /etc/default/instance_configs.cfg
      fi
      systemctl restart google-guest-agent 2> /dev/null || true
      KIB_POD_CIDR=$(retry gcp_meta instance/network-interfaces/0/ip-aliases/0)
      ip route del local "$KIB_POD_CIDR" table local 2> /dev/null || true
      log "pod range from the alias IP range: $KIB_POD_CIDR"
      ;;
    azure | local) ;;
  esac
}

# The node's pod range, on Azure: a route in the subnet's route table to this VM (the VNet
# forwards nothing else to it). Waits for the range the server assigns to this Node.
# Runs at every boot (kib-routes.service), as the range may change when the Node is made again.
azure_route_script() {
  cat > /usr/local/sbin/kib-route << 'EOF'
#!/bin/bash
# Publishes (or with "delete", removes) this node's pod range in the Azure route table.
set -euo pipefail
# shellcheck source=/dev/null
. /etc/kib/deploy.env
token() { curl -fsS -H Metadata:true "http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https://management.azure.com/&client_id=${KIB_AZURE_CLIENT_ID}" | jq -r .access_token; }
node=$(hostname)
# A node shows its own certificate, which reads its Node; a server's agent has the token.
auth=(--cert /var/lib/kib/node.pem)
[ ! -s /etc/kib/token ] || auth=(-H "Authorization: Bearer $(cat /etc/kib/token)")
cidr=""
for i in $(seq 1 120); do
  for s in ${KIB_SERVERS//,/ }; do
    cidr=$(curl -fsS --max-time 5 --cacert /etc/kib/ca.pem "${auth[@]}" "https://$s:6443/api/v1/nodes/$node" | jq -r '.spec.podCIDR // empty') && break
  done
  [ -n "$cidr" ] && break
  [ "${1:-}" = delete ] && [ "$i" -ge 3 ] && exit 0
  sleep 5
done
[ -n "$cidr" ] || { echo "kib-route: no podCIDR for $node"; exit 1; }
name="kib-pods-${cidr//[.\/]/-}"
url="https://management.azure.com${KIB_ROUTE_TABLE_ID}/routes/${name}?api-version=2023-09-01"
if [ "${1:-}" = delete ]; then
  curl -fsS -X DELETE -H "Authorization: Bearer $(token)" "$url" > /dev/null || true
  echo "kib-route: $name removed"
else
  ip=$(ip -4 route get 1.1.1.1 | awk '{for (i = 1; i < NF; i++) if ($i == "src") {print $(i + 1); exit}}')
  jq -n --arg p "$cidr" --arg ip "$ip" '{properties: {addressPrefix: $p, nextHopType: "VirtualAppliance", nextHopIpAddress: $ip}}' |
    curl -fsS -X PUT -H "Authorization: Bearer $(token)" -H 'Content-Type: application/json' --data-binary @- "$url" > /dev/null
  echo "kib-route: $cidr via $ip"
fi
EOF
  chmod 0755 /usr/local/sbin/kib-route
  cat > /etc/systemd/system/kib-routes.service << 'EOF'
[Unit]
Description=kib: this node's pod range in the Azure route table
After=network-online.target kib-node.service kib-serve.service
Wants=network-online.target

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/kib-route
Restart=on-failure
RestartSec=30

[Install]
WantedBy=multi-user.target
EOF
}

# The variables of this VM, for the scripts that run after boot.
save_env() {
  local v
  : > /etc/kib/deploy.env
  for v in "${!KIB_@}"; do
    printf '%s=%q\n' "$v" "${!v}" >> /etc/kib/deploy.env
  done
  chmod 0600 /etc/kib/deploy.env
}

# Pods must not reach the metadata service: it hands out this VM's identity, which reads the
# join key (and on servers the administrator's token and the CA's key). Pods of the host network still can.
metadata_block() {
  local rule="FORWARD -s ${KIB_POD_NETWORK}.0.0/16 -d 169.254.169.254/32 -j DROP"
  cat > /etc/systemd/system/kib-metadata-block.service << EOF2
[Unit]
Description=kib: pods do not reach the cloud's metadata service
Before=kib-node.service kib-serve.service

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/sh -c 'iptables -C $rule 2> /dev/null || iptables -I $rule'

[Install]
WantedBy=multi-user.target
EOF2
  systemctl daemon-reload
  systemctl enable --now kib-metadata-block.service
}
