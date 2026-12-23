#!/bin/bash
# shellcheck shell=bash disable=SC2154
# A group node's first boot (after lib.sh and the group's variables): kib from the release,
# the CA and the join key from the cloud's secret store, then `kib node` against every server
# (kib nodes move to the next one on failure: no load balancer between nodes and servers).
#
# Variables of its own:
#   KIB_DRAIN_TIMEOUT  seconds a leaving node waits for its pods to go (default 90)
#   aws:  KIB_ASG_NAME, KIB_LIFECYCLE_HOOK (the termination hook kib-lifecycle answers)
#
# A node leaving the group (scale-in, instance replaced) drains itself and deletes its Node:
# kib has no cloud controller to notice a VM is gone, and a Node left behind stays NotReady,
# its pods evicted only after 5 minutes. See kib-drain below, and deploy/README.md.

install_kib
cloud_prepare
ip=$(private_ip)
secret_fetch ca-crt /etc/kib/ca.pem
secret_fetch join-key /etc/kib/join-key

# Not node-role.kubernetes.io/...: a node may not give itself a role.
labels="kib.io/group=${KIB_CLUSTER}-nodes"
if [ "$KIB_CLOUD" = azure ]; then
  # Which machine this is, for the servers to delete its Node once it is gone (kib-azure-nodes).
  labels="$labels,kib.io/azure-vm=$(retry curl -fsS -H Metadata:true "http://169.254.169.254/metadata/instance/compute/name?api-version=2021-02-01&format=text")"
fi

servers=""
for s in ${KIB_SERVERS//,/ }; do
  servers="${servers:+$servers,}https://$s:6443"
done
{
  echo "server: \"$servers\""
  echo "name: $KIB_NODE_NAME"
  echo "dir: /var/lib/kib"
  echo "join-key-file: /etc/kib/join-key"
  echo "ca-file: /etc/kib/ca.pem"
  echo "address: $ip"
  echo "cluster-cidr: ${KIB_POD_NETWORK}.0.0/16"
  echo "labels: \"$labels\""
  if [ -n "${KIB_POD_CIDR:-}" ]; then
    echo "pod-cidr: $KIB_POD_CIDR"
  fi
  echo "telemetry: $KIB_TELEMETRY"
  echo "log:"
  echo "  level: info"
  echo "  color: never"
} > /etc/kib/node.toon

# As packaging/systemd/kib-node.service.
cat > /etc/systemd/system/kib-node.service << 'EOF'
[Unit]
Description=kib node agent (runs this machine's pods)
Documentation=https://github.com/pszymkowiak/kib
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/local/bin/kib node --config /etc/kib/node.toon
Restart=always
RestartSec=2
LimitNOFILE=1048576
# Pods keep running when the agent restarts: it takes them back.
KillMode=process
Delegate=yes
StateDirectory=kib

[Install]
WantedBy=multi-user.target
EOF

# The drain of a leaving node: cordoned, its pods evicted through the eviction API (their
# PodDisruptionBudgets apply; DaemonSet and static pods stay), a wait for them to stop, then
# the Node deleted, with the agent frozen first: it would register the Node again.
cat > /usr/local/sbin/kib-drain << 'EOF'
#!/bin/bash
set -uo pipefail
# shellcheck source=/dev/null
. /etc/kib/deploy.env
[ -e /run/kib-drained ] && exit 0
node=$KIB_NODE_NAME
deadline=$(($(date +%s) + ${KIB_DRAIN_TIMEOUT:-90}))
api() {
  local method=$1 path=$2 s
  shift 2
  for s in ${KIB_SERVERS//,/ }; do
    # As the node itself: its certificate reaches its Node and its pods, nothing more.
    curl -fsS --max-time 10 --cacert /etc/kib/ca.pem --cert /var/lib/kib/node.pem \
      -X "$method" "https://$s:6443$path" "$@" && return 0
  done
  return 1
}
echo "kib-drain: $node leaves the cluster"
if ! api PATCH "/api/v1/nodes/$node" -H 'Content-Type: application/merge-patch+json' -d '{"spec":{"unschedulable":true}}' > /dev/null; then
  echo "kib-drain: no server answers; the Node stays (NotReady, its pods evicted after 5 minutes)"
  exit 0
fi
# Pods that would leave: not owned by a DaemonSet, not mirror pods of static pods.
movable='.items[] | select(([.metadata.ownerReferences[]?.kind] | index("DaemonSet")) | not)
  | select(.metadata.annotations["kubernetes.io/config.mirror"] == null)'
while [ "$(date +%s)" -lt "$deadline" ]; do
  pods=$(api GET "/api/v1/pods?fieldSelector=spec.nodeName=$node") || break
  left=$(jq -r "[$movable] | length" <<< "$pods")
  [ "$left" = 0 ] && break
  jq -r "$movable | select(.metadata.deletionTimestamp == null) | \"\(.metadata.namespace) \(.metadata.name)\"" <<< "$pods" |
    while read -r ns name; do
      api POST "/api/v1/namespaces/$ns/pods/$name/eviction" -H 'Content-Type: application/json' \
        -d "{\"apiVersion\":\"policy/v1\",\"kind\":\"Eviction\",\"metadata\":{\"name\":\"$name\",\"namespace\":\"$ns\"}}" > /dev/null ||
        echo "kib-drain: $ns/$name not evicted yet (a disruption budget?)"
    done
  sleep 5
done
pid=$(systemctl show -p MainPID --value kib-node)
[ -n "$pid" ] && [ "$pid" != 0 ] && kill -STOP "$pid"
[ -x /usr/local/sbin/kib-route ] && /usr/local/sbin/kib-route delete
api DELETE "/api/v1/nodes/$node" > /dev/null && echo "kib-drain: Node $node deleted"
touch /run/kib-drained
EOF
chmod 0755 /usr/local/sbin/kib-drain

# Run on the way down: ordered after kib-node, so stopped before it, while the network is up.
cat > /etc/systemd/system/kib-drain.service << 'EOF'
[Unit]
Description=kib: drain this node and delete its Node when the machine shuts down
After=network-online.target kib-node.service
Wants=network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/true
ExecStop=/usr/local/sbin/kib-drain
TimeoutStopSec=180

[Install]
WantedBy=multi-user.target
EOF

units="kib-node.service kib-drain.service"
case "$KIB_CLOUD" in
  azure)
    azure_route_script
    # A VM deleted by the scale set is not shut down first: its Terminate scheduled event
    # (the scale set's termination notification) is the warning, acknowledged once drained.
    cat > /usr/local/sbin/kib-azure-events << 'EOF'
#!/bin/bash
set -uo pipefail
url="http://169.254.169.254/metadata/scheduledevents?api-version=2020-07-01"
me=$(curl -fsS -H Metadata:true "http://169.254.169.254/metadata/instance/compute/name?api-version=2021-02-01&format=text")
while sleep 5; do
  ev=$(curl -fsS -H Metadata:true "$url") || continue
  id=$(jq -r --arg me "$me" '.Events[] | select(.EventType == "Terminate" or .EventType == "Preempt") | select(.Resources | index($me)) | .EventId' <<< "$ev" | head -1)
  [ -n "$id" ] || continue
  /usr/local/sbin/kib-drain
  curl -fsS -H Metadata:true -X POST -d "{\"StartRequests\":[{\"EventId\":\"$id\"}]}" "$url" > /dev/null
  exit 0
done
EOF
    cat > /etc/systemd/system/kib-azure-events.service << 'EOF'
[Unit]
Description=kib: drain this node when the scale set is about to delete it
After=kib-node.service

[Service]
ExecStart=/usr/local/sbin/kib-azure-events
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF
    chmod 0755 /usr/local/sbin/kib-azure-events
    units="$units kib-routes.service kib-azure-events.service"
    ;;
  aws)
    # The group's termination lifecycle hook holds the instance in Terminating:Wait; the
    # instance sees it in its metadata, drains, and lets the termination go on.
    cat > /usr/local/sbin/kib-lifecycle << 'EOF'
#!/bin/bash
set -uo pipefail
# shellcheck source=/dev/null
. /etc/kib/deploy.env
export PATH=$PATH:/snap/bin
meta() {
  local t
  t=$(curl -fsS -X PUT -H "X-aws-ec2-metadata-token-ttl-seconds: 60" http://169.254.169.254/latest/api/token) &&
    curl -fsS -H "X-aws-ec2-metadata-token: $t" "http://169.254.169.254/latest/meta-data/$1"
}
while sleep 5; do
  [ "$(meta autoscaling/target-lifecycle-state 2> /dev/null)" = Terminated ] || continue
  /usr/local/sbin/kib-drain
  aws --region "$KIB_REGION" autoscaling complete-lifecycle-action --lifecycle-action-result CONTINUE \
    --auto-scaling-group-name "$KIB_ASG_NAME" --lifecycle-hook-name "$KIB_LIFECYCLE_HOOK" --instance-id "$(meta instance-id)"
  exit 0
done
EOF
    cat > /etc/systemd/system/kib-lifecycle.service << 'EOF'
[Unit]
Description=kib: drain this node when the Auto Scaling group terminates it
After=kib-node.service

[Service]
ExecStart=/usr/local/sbin/kib-lifecycle
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF
    chmod 0755 /usr/local/sbin/kib-lifecycle
    units="$units kib-lifecycle.service"
    ;;
esac

metadata_block
save_env
systemctl daemon-reload
# shellcheck disable=SC2086
systemctl enable $units
# shellcheck disable=SC2086
systemctl start --no-block $units
log "kib node started, servers $servers"
# The key has served once the node has its certificate, which it renews by itself.
for _ in $(seq 1 360); do
  if [ -s /var/lib/kib/node.pem ]; then
    rm -f /etc/kib/join-key
    log "this node has its own certificate"
    break
  fi
  sleep 5
done
