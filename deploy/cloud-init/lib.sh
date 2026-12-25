#!/bin/bash
# What the control plane's and the nodes' boot scripts share. The Terraform and Pulumi
# examples make each VM's user data from three parts, in this order: the variables of
# that VM (KIB_CLOUD, KIB_VERSION, ...), this file, then server.sh or node.sh.
#
# Variables every role reads:
#   KIB_CLOUD          aws, azure or gcp
#   KIB_CLUSTER        the cluster's name
#   KIB_VERSION        the kib release (0.5.72), installed from GitHub
#   KIB_TELEMETRY      off: kib sends no usage statistics (default on, TELEMETRY.md)
#   KIB_SERVER_PODS    on: the servers run applications too (default off: their Nodes are tainted)
#   KIB_GROUP_FROM_ZERO  on (gcp): the group may have no VM; the server says how many it should
#                      have (kib-gcp-size), for a CPU under KIB_CPU_TARGET percent (default 60)
#   KIB_SERVER_CPUS, KIB_NODE_CPUS   gcp: the CPUs a type that shares them sustains (e2-small 0.5)
#   KIB_SHA256         optional: the tarball's SHA-256, else the release's SHA256SUMS is trusted
#   KIB_DOWNLOAD_URL   optional: where kib-VERSION-linux-amd64.tar.gz and SHA256SUMS are
#                      (default: the GitHub release)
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

# This machine's Node: its name up to the first dot (Google's have the zone and the project
# behind, too long for a label), without the capitals Azure gives a scale set's machines.
KIB_NODE_NAME=$(hostname)
KIB_NODE_NAME=${KIB_NODE_NAME%%.*}
KIB_NODE_NAME=${KIB_NODE_NAME,,}
KIB_POD_NETWORK=${KIB_POD_NETWORK:-10.90}
KIB_SERVICE_NETWORK=${KIB_SERVICE_NETWORK:-10.96}
KIB_SHA256=${KIB_SHA256:-}
KIB_TELEMETRY=${KIB_TELEMETRY:-on}
KIB_SERVER_PODS=${KIB_SERVER_PODS:-off}
KIB_GROUP_FROM_ZERO=${KIB_GROUP_FROM_ZERO:-off}
KIB_CPU_TARGET=${KIB_CPU_TARGET:-60}
KIB_SERVER_CPUS=${KIB_SERVER_CPUS:-0}
KIB_NODE_CPUS=${KIB_NODE_CPUS:-0}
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
      # which would take the pods' traffic away from the bridge. Google's images come with the
      # setting, on.
      mkdir -p /etc/default
      local agent=/etc/default/instance_configs.cfg
      if grep -qs '^ip_aliases' "$agent"; then
        sed -i 's/^ip_aliases.*/ip_aliases = false/' "$agent"
      elif grep -qs '^\[IpForwarding\]' "$agent"; then
        sed -i 's/^\[IpForwarding\].*/&\nip_aliases = false/' "$agent"
      else
        printf '[IpForwarding]\nip_aliases = false\n' >> "$agent"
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
# "delete RANGE" removes that of another node, whose machine is gone (kib-azure-nodes).
set -euo pipefail
# shellcheck source=/dev/null
. /etc/kib/deploy.env
token() { curl -fsS -H Metadata:true "http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https://management.azure.com/&client_id=${KIB_AZURE_CLIENT_ID}" | jq -r .access_token; }
# A node shows its own certificate, which reads its Node; a server's agent has the token.
auth=(--cert /var/lib/kib/node.pem)
[ ! -s /etc/kib/token ] || auth=(-H "Authorization: Bearer $(cat /etc/kib/token)")
# Azure answers 429 to machines that write the same route table at once, as those of a group
# that grows or shrinks do: again after 1 to 5 s, for about two minutes.
route() {
  local n
  for n in $(seq 1 40); do
    curl -fsS --max-time 20 -X "$1" -H "Authorization: Bearer $(token)" -H 'Content-Type: application/json' "${@:2}" "$url" > /dev/null && return 0
    sleep $((RANDOM % 5 + 1))
  done
  echo "kib-route: $1 $name: given up after $n tries"
  return 1
}
node=$KIB_NODE_NAME
cidr=${2:-}
for i in $(seq 1 120); do
  [ -n "$cidr" ] && break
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
  route DELETE && echo "kib-route: $name removed"
else
  ip=$(ip -4 route get 1.1.1.1 | awk '{for (i = 1; i < NF; i++) if ($i == "src") {print $(i + 1); exit}}')
  route PUT --data-binary "$(jq -n --arg p "$cidr" --arg ip "$ip" '{properties: {addressPrefix: $p, nextHopType: "VirtualAppliance", nextHopIpAddress: $ip}}')"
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

# On the servers of an Azure cluster: a machine deleted from the scale set (scale-in, autoscale,
# by hand) goes at once, whatever its termination notification says, and cannot drain itself. Its
# Node would stay NotReady and its pods be replaced after 5 minutes only. As a cloud controller
# does, this deletes the Node (kib then replaces its pods) and the route of a machine that is no
# longer there: missing from the group's list, then answered 404 by its own name, so that a failed
# or partial list deletes nothing.
azure_nodes_script() {
  cat > /usr/local/sbin/kib-azure-nodes << 'EOF'
#!/bin/bash
set -uo pipefail
# shellcheck source=/dev/null
. /etc/kib/deploy.env
vms="https://management.azure.com${KIB_ROUTE_TABLE_ID%%/providers/*}/providers/Microsoft.Compute/virtualMachines"
v="api-version=2024-07-01"
token() { curl -fsS --max-time 5 -H Metadata:true "http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https://management.azure.com/&client_id=${KIB_AZURE_CLIENT_ID}" | jq -r .access_token; }
arm() { curl -sS --max-time 20 -H "Authorization: Bearer $t" "$@"; }
api() { curl -fsS --max-time 10 --cacert /etc/kib/ca.pem -H "Authorization: Bearer $(cat /etc/kib/token)" "$@"; }
while sleep 10; do
  t=$(token) || continue
  names="" url="$vms?$v"
  while [ -n "$url" ]; do
    if ! page=$(arm -f "$url") || ! more=$(jq -er 'if (.value | type) == "array" then [.value[].name] | join("\n") else empty end' <<< "$page"); then
      continue 2
    fi
    names="$names$more"$'\n'
    url=$(jq -r '.nextLink // empty' <<< "$page")
  done
  nodes=$(api "https://127.0.0.1:6443/api/v1/nodes?labelSelector=kib.io/azure-vm" |
    jq -r '.items[] | "\(.metadata.name) \(.metadata.labels["kib.io/azure-vm"]) \(.spec.podCIDR // "")"') || continue
  while read -r node vm cidr; do
    [ -n "$node" ] || continue
    grep -qxiF "$vm" <<< "$names" && continue
    [ "$(arm -o /dev/null -w '%{http_code}' "$vms/$vm?$v")" = 404 ] || continue
    echo "kib-azure-nodes: the machine $vm is gone: its Node $node is deleted"
    # Another server may have done it already.
    api -X DELETE "https://127.0.0.1:6443/api/v1/nodes/$node" > /dev/null 2>&1
    [ -z "$cidr" ] || /usr/local/sbin/kib-route delete "$cidr" < /dev/null &
  done <<< "$nodes"
done
EOF
  chmod 0755 /usr/local/sbin/kib-azure-nodes
  cat > /etc/systemd/system/kib-azure-nodes.service << 'EOF'
[Unit]
Description=kib: delete the Nodes of machines the scale set deleted
After=kib-serve.service

[Service]
ExecStart=/usr/local/sbin/kib-azure-nodes
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF
}

# On Google Cloud, with a group that starts from nothing (KIB_GROUP_FROM_ZERO=on): the server
# writes to Cloud Monitoring how many VMs the group should have, and the group's autoscaler
# follows it. Google cannot scale a group from zero on a CPU, which an empty group has not.
# The number is what is missing beside this server for the CPU and memory its pods and the group's
# use, and for the pods' requests, packed one by one. What a VM of the group uses for itself, its
# system and the DaemonSets, goes with it: that is room it has not, not work for the others.
gcp_size_script() {
  cat > /usr/local/sbin/kib-gcp-size << 'EOF'
#!/bin/bash
set -uo pipefail
# shellcheck source=/dev/null
. /etc/kib/deploy.env
series="https://monitoring.googleapis.com/v3/projects/${KIB_PROJECT}/timeSeries"
api() { curl -fsS --max-time 10 --cacert /etc/kib/ca.pem -H "Authorization: Bearer $(cat /etc/kib/token)" "https://127.0.0.1:6443$1"; }
token() { curl -fsS --max-time 5 -H Metadata-Flavor:Google "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token" | jq -r .access_token; }
d=$(mktemp -d)
trap 'rm -rf "$d"' EXIT
echo '{}' > "$d/before"
said=""
while :; do
  sleep "${KIB_GROUP_SIZE_EVERY:-60}" & wait $!
  api /api/v1/nodes > "$d/nodes" || continue
  api '/api/v1/pods?fieldSelector=status.phase!=Succeeded,status.phase!=Failed' > "$d/pods" || continue
  # What each machine's kib counts: CPU seconds since it began, with the time, and memory; of each pod too.
  for n in $(jq -r '.items[].metadata.name' "$d/nodes"); do
    api "/api/v1/nodes/$n/proxy/metrics/resource" 2> /dev/null | awk -v n="$n" -v t="$(date +%s%3N)" '
      /^node_cpu_usage_seconds_total /{c = $2; if (NF > 2) t = $3} /^node_memory_working_set_bytes /{m = $2}
      /^pod_(cpu_usage_seconds_total|memory_working_set_bytes)\{/{
        split($0, q, "\""); split(q[5], v, " "); k = q[2] "/" q[4]; seen[k]
        if ($0 ~ /^pod_cpu/) pc[k] = v[2]; else pm[k] = v[2]}
      END {
        if (c == "") exit
        printf "{\"%s\": {\"cpu\": %s, \"at\": %s, \"mem\": %s, \"pods\": {", n, c, t, m
        for (k in seen) {printf "%s\"%s\": {\"cpu\": %s, \"mem\": %s}", sep, k, pc[k] + 0, pm[k] + 0; sep = ", "}
        print "}}}"}'
  done | jq -s 'add // {}' > "$d/now"
  want=$(jq -n --slurpfile nodes "$d/nodes" --slurpfile pods "$d/pods" --slurpfile now "$d/now" --slurpfile before "$d/before" \
    --argjson server_cpus "${KIB_SERVER_CPUS:-0}" --argjson node_cpus "${KIB_NODE_CPUS:-0}" --argjson target "${KIB_CPU_TARGET:-60}" '
    def q: tostring | capture("^(?<n>[0-9.]+(e[0-9]+)?)(?<u>[A-Za-z]*)$") | (.n | tonumber) *
      ({"": 1, m: 0.001, k: 1e3, M: 1e6, G: 1e9, T: 1e12, Ki: 1024, Mi: 1048576, Gi: 1073741824, Ti: 1099511627776}[.u] // 1);
    def asks($r): [(.spec.containers | map(.resources.requests[$r] // 0 | q) | add // 0),
      (.spec.initContainers // [] | map(.resources.requests[$r] // 0 | q) | max // 0)] | max;
    $now[0] as $now | $before[0] as $before
    | ($nodes[0].items | map({name: .metadata.name, server: (.metadata.labels | has("node-role.kubernetes.io/control-plane")),
        cpu: (.status.allocatable.cpu | q), mem: (.status.allocatable.memory | q), pods: (.status.allocatable.pods // 110 | q)})
      # What it can go on using: less than it shows, for a type that shares its CPUs.
      | map(.lasts = ((if .server then $server_cpus else $node_cpus end) as $c | if $c > 0 then $c else .cpu end))) as $n
    | ($n | map(select(.server))) as $servers | ($n | map(select(.server | not))) as $group
    | (($group + $servers)[0] | .lasts = (if $node_cpus > 0 then $node_cpus else .cpu end)) as $one
    | ($pods[0].items | map({name: "\(.metadata.namespace)/\(.metadata.name)", node: .spec.nodeName, cpu: asks("cpu"), mem: asks("memory"),
        daemon: any(.metadata.ownerReferences[]?; .kind == "DaemonSet"),
        waits: any(.status.conditions[]?; .type == "PodScheduled" and .status == "False" and (.message // "" | contains("Insufficient")))})) as $all
    | ($all | map(select(.daemon)) | group_by(.node) | map({cpu: map(.cpu) | add, mem: map(.mem) | add, pods: length})
        | {cpu: (map(.cpu) | max // 0), mem: (map(.mem) | max // 0), pods: (map(.pods) | max // 0)}) as $daemons
    | def room: {cpu: (.cpu - $daemons.cpu), mem: (.mem - $daemons.mem), pods: (.pods - $daemons.pods)};
    def fits($p): .cpu >= $p.cpu and .mem >= $p.mem and .pods >= 1;
    def with($p): {cpu: (.cpu - $p.cpu), mem: (.mem - $p.mem), pods: (.pods - 1)};
    # The pods a machine can hold at all, the largest first, each in the first with room for it.
    ($one | room) as $empty
    | ($all | map(. as $p | select(.daemon | not) | select($empty | fits($p))) | sort_by(-.cpu / $one.cpu - .mem / $one.mem)) as $p
    | (reduce $p[] as $p ($servers | map(room); ([range(length) as $i | select(.[$i] | fits($p)) | $i] | first) as $i
        | if $i == null then . + [$empty | with($p)] else .[$i] |= with($p) end) | length - ($servers | length)) as $packed
    # What each machine uses, and its pods of it, a burst counted as a full machine, not as several.
    | ($all | map(select(.daemon) | {(.name): true}) | add // {}) as $own
    | ($n | map(. as $m | $now[.name] // empty | . as $e | $before[$m.name] as $b
        | ($e.pods // {} | with_entries(select($own[.key] | not))) as $p
        | (if $b and $e.at > $b.at and $e.cpu >= $b.cpu then ($e.at - $b.at) / 1000 else null end) as $s
        | (if $s then [($e.cpu - $b.cpu) / $s, $m.lasts] | min else 0 end) as $c
        | {server: $m.server, lasts: $c, mem: $e.mem, pods: {
            lasts: (if $s then [([$p | to_entries[] | [.value.cpu - ($b.pods[.key].cpu // 0), 0] | max] | add // 0) / $s, $c] | min else 0 end),
            mem: ([([$p[].mem] | add // 0), $e.mem] | min)}})) as $use
    # The memory a VM of the group has for pods: its system holds a quarter of a small one.
    | ($use | map(select(.server | not) | .mem - .pods.mem) | (add // 0) / ([length, 1] | max)) as $system
    # Missing beside the servers for no machine to go over this share, in VMs of the group.
    | def vms($r; $share; $room): (($use | map(if .server then .[$r] else .pods[$r] end) | add // 0)
        - ($servers | map(.[$r]) | add // 0) * $share) / $room;
    [ 0,
      vms("lasts"; $target / 100; $one.lasts * $target / 100),
      vms("mem"; 0.8; [$one.mem * 0.8 - $system, $one.mem * 0.4] | max),
      $packed,
      # Pods spread so that one has no place, though all would fit: a machine more.
      (if any($p[]; .waits) then ($group | length) + 1 else 0 end)
    ] | max * 1000 | round / 1000 | ceil') || continue
  mv "$d/now" "$d/before"
  [ -n "$want" ] || continue
  [ "$want" = "$said" ] || echo "kib-gcp-size: $want VMs beside the server"
  said=$want
  jq -n --arg c "${KIB_CLUSTER//-/_}" --arg g "${KIB_CLUSTER}-nodes" --arg p "$KIB_PROJECT" --arg v "$want" --arg t "$(date -u +%FT%TZ)" '{timeSeries: [{
    metric: {type: "custom.googleapis.com/kib/\($c)/group_size", labels: {group_name: $g}}, resource: {type: "global", labels: {project_id: $p}},
    metricKind: "GAUGE", valueType: "INT64", points: [{interval: {endTime: $t}, value: {int64Value: $v}}]}]}' |
    curl -fsS --max-time 10 -X POST -H "Authorization: Bearer $(token)" -H 'Content-Type: application/json' --data-binary @- "$series" > /dev/null
done
EOF
  chmod 0755 /usr/local/sbin/kib-gcp-size
  cat > /etc/systemd/system/kib-gcp-size.service << 'EOF'
[Unit]
Description=kib: tell Google Cloud how many VMs the group should have
After=kib-serve.service

[Service]
ExecStart=/usr/local/sbin/kib-gcp-size
Restart=always
RestartSec=10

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
