#!/bin/bash
# Runs the boot scripts of deploy/cloud-init in containers, with no cloud: three control-plane
# "VMs" (Raft) and one node, booted by systemd in Ubuntu 24.04, sharing a directory as the
# secret store (KIB_CLOUD=local). Checks that server 1 makes the secrets, the others and
# the node take them, the three servers elect a leader, the node joins with the join key and
# holds neither it nor the administrator's token afterwards, and kib-drain deletes its Node.
# Then the group grows and shrinks: machines join at once with one server stopped, a Deployment
# spreads on them, two leave together and it stays available. A machine without the cluster's
# key, with a wrong one, or with a Raft certificate of its own making, is refused by every
# server. Needs docker; kib comes from KIB_DOWNLOAD_URL, else the GitHub release (KIB_VERSION)
# fetched with gh and served to the containers from this host.
#
#   deploy/test.sh            run, then remove the containers, network and image
#   KEEP=1 deploy/test.sh     leave them running to look around
#   GROW=3 deploy/test.sh     how many machines the group grows by
set -euo pipefail
cd "$(dirname "$0")"
version=${KIB_VERSION:-0.5.68}
grow=${GROW:-3}
tag=kib-deploy-test:local
net=kib-deploy-test
logs=$(mktemp -d)
names="kdt-server-1 kdt-server-2 kdt-server-3 kdt-node-1"
more=""
for i in $(seq 2 $((grow + 1))); do more="$more kdt-node-$i"; done

srv=""
cleanup() {
  [ -n "$srv" ] && kill "$srv" 2> /dev/null
  if [ -z "${KEEP:-}" ]; then
    # shellcheck disable=SC2086
    docker rm -f -v $names $more > /dev/null 2>&1 || true
    docker network rm "$net" > /dev/null 2>&1 || true
    docker volume rm kdt-secrets > /dev/null 2>&1 || true
    docker rmi "$tag" > /dev/null 2>&1 || true
  fi
}
trap cleanup EXIT
cleanup

docker build -q -t "$tag" - << 'EOF' > /dev/null
FROM ubuntu:24.04
RUN apt-get update -q && DEBIAN_FRONTEND=noninteractive apt-get install -yq --no-install-recommends systemd systemd-sysv dbus iproute2 \
  crun iptables ca-certificates curl jq openssl && rm -rf /var/lib/apt/lists/* \
  && systemctl mask systemd-binfmt.service proc-sys-fs-binfmt_misc.automount
CMD ["/sbin/init"]
EOF
docker network create --subnet 172.31.250.0/24 "$net" > /dev/null
docker volume create kdt-secrets > /dev/null
if [ -z "${KIB_DOWNLOAD_URL:-}" ]; then
  gh release download "v$version" -R pszymkowiak/kib -D "$logs" -p "kib-$version-linux-amd64.tar.gz" -p SHA256SUMS
  python3 -m http.server -b 172.31.250.1 -d "$logs" 8099 > /dev/null 2>&1 &
  srv=$!
  KIB_DOWNLOAD_URL=http://172.31.250.1:8099
fi
# The state directory on a volume: kib's overlay mounts cannot sit on the container's overlayfs.
# The nodes' host names have capitals, as those of an Azure scale set.
run() {
  docker run -d --name "$1" --hostname "${1/node/NODE}" --network "$net" --ip "$2" --privileged --cgroupns=private \
    --add-host us.i.posthog.com:127.0.0.1 --tmpfs /run --tmpfs /run/lock -v kdt-secrets:/secrets -v /var/lib/kib "$tag" > /dev/null
}
run kdt-server-1 172.31.250.11
run kdt-server-2 172.31.250.12
run kdt-server-3 172.31.250.13
run kdt-node-1 172.31.250.21
sleep 3

common="KIB_CLOUD='local'
KIB_CLUSTER='kdt'
KIB_VERSION='$version'
KIB_TELEMETRY='off'
KIB_DOWNLOAD_URL='$KIB_DOWNLOAD_URL'
KIB_SECRET_DIR='/secrets'
KIB_SERVERS='172.31.250.11,172.31.250.12,172.31.250.13'"
boot() {
  local name=$1 role=$2 vars=$3
  { echo '#!/bin/bash'; echo "$common"; echo "$vars"; cat cloud-init/lib.sh "cloud-init/$role.sh"; } |
    docker exec -i "$name" bash -c 'cat > /root/user-data && chmod +x /root/user-data && /root/user-data' > "$logs/$name.log" 2>&1 &
  booting="$booting $!"
}
booting=""
peers="1=172.31.250.11:6443,2=172.31.250.12:6443,3=172.31.250.13:6443"
for i in 1 2 3; do
  boot "kdt-server-$i" server "KIB_RAFT_ID='$i'
KIB_RAFT_PEERS='$peers'
KIB_API_HOST='kib.example.test'"
done
boot kdt-node-1 node ""
# shellcheck disable=SC2086
wait $booting
for n in $names; do
  echo "== $n: $(tail -1 "$logs/$n.log")"
done

# jq of the containers (installed by the boot script), not the host's.
jq() {
  docker exec -i kdt-server-1 jq "$@"
}
api() {
  local path=$1
  shift
  docker exec kdt-server-1 curl -fsS --cacert /etc/kib/ca.pem -H "Authorization: Bearer $(docker exec kdt-server-1 cat /etc/kib/token)" "$@" "https://172.31.250.12:6443$path"
}
ok=1
for _ in $(seq 1 60); do
  nodes=$(api /api/v1/nodes 2> /dev/null | jq -r '.items[] | "\(.metadata.name) \(.status.conditions[] | select(.type == "Ready") | .status) \(.spec.podCIDR)"' || true)
  [ "$(grep -c ' True ' <<< "$nodes")" = 4 ] && break
  sleep 2
done
echo "== nodes (through server 2):"
echo "$nodes"
[ "$(grep -c ' True ' <<< "$nodes")" = 4 ] || ok=0
echo "== raft:"
api /raft/v1/status | jq -c . || ok=0
echo "== the node is itself, through each server (its Node, every Secret, a server's Node):"
as_node() { docker exec kdt-node-1 curl -s -m 10 -o /dev/null -w '%{http_code}' --cacert /etc/kib/ca.pem --cert /var/lib/kib/node.pem "$@" || true; }
for i in 11 12 13; do
  u=https://172.31.250.$i:6443/api/v1
  got="$(as_node "$u/nodes/kdt-node-1") $(as_node "$u/secrets") $(as_node -X PATCH -H 'Content-Type: application/merge-patch+json' -d '{"status":{}}' "$u/nodes/kdt-server-1/status")"
  echo "172.31.250.$i: $got"
  [ "$got" = "200 403 403" ] || ok=0
done
left=$(docker exec kdt-node-1 ls /etc/kib)
echo "left in its /etc/kib: $(tr '\n' ' ' <<< "$left")"
if grep -qE '^(token|join-key)$' <<< "$left"; then ok=0; fi
echo "== a pod on the node:"
# From a registry that does not limit anonymous pulls as Docker Hub does.
api /api/v1/namespaces/default/pods -H 'Content-Type: application/json' -d '{"apiVersion":"v1","kind":"Pod","metadata":{"name":"hello"},"spec":{"containers":[{"name":"c","image":"public.ecr.aws/docker/library/busybox:1.36","command":["sleep","3600"]}]}}' > /dev/null || ok=0
phase=""
for _ in $(seq 1 60); do
  phase=$(api /api/v1/namespaces/default/pods/hello | jq -r '"\(.status.phase) \(.spec.nodeName)"')
  [ "${phase%% *}" = Running ] && break
  sleep 2
done
echo "hello: $phase"
[ "${phase%% *}" = Running ] || ok=0
echo "== kib-drain on kdt-node-1:"
docker exec kdt-node-1 /usr/local/sbin/kib-drain || ok=0
sleep 2
if api /api/v1/nodes/kdt-node-1 > /dev/null 2>&1; then
  echo "the Node kdt-node-1 is still there"
  ok=0
else
  echo "the Node kdt-node-1 is gone"
fi
if api /api/v1/namespaces/default/pods/hello > /dev/null 2>&1; then
  echo "the pod hello is still there"
  ok=0
else
  echo "the pod hello was evicted"
fi

# The Nodes of the group that are Ready.
ready() {
  api "/api/v1/nodes?labelSelector=kib.io/group=kdt-nodes" 2> /dev/null |
    jq '[.items[] | select(.status.conditions[] | select(.type == "Ready") | .status == "True")] | length' || echo 0
}
available() { api /apis/apps/v1/namespaces/default/deployments/web 2> /dev/null | jq '.status.availableReplicas // 0' || echo 0; }

echo "== who may join (each server asked):"
docker exec kdt-server-1 bash -c 'cd /root && openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout forged.key -out forged.pem -days 1 -subj "/O=system:masters/CN=kib-raft-2" 2> /dev/null'
node='{"apiVersion":"v1","kind":"Node","metadata":{"name":"intruder"}}'
for i in 11 12 13; do
  u=https://172.31.250.$i:6443
  # curl of server 1, the credentials an outsider could have.
  ask() { docker exec kdt-server-1 curl -sk -m 5 -o /dev/null -w '%{http_code}' "$@" || true; }
  got="$(ask -X POST -H 'Content-Type: application/json' -d "$node" $u/api/v1/nodes)"
  got="$got $(ask -X POST -H 'Authorization: Bearer wrong' -H 'Content-Type: application/json' -d "$node" $u/api/v1/nodes)"
  got="$got $(ask --cert /root/forged.pem --key /root/forged.key $u/api/v1/secrets)"
  got="$got $(ask -X POST -d x $u/raft/v1/messages)"
  got="$got $(ask --cert /root/forged.pem --key /root/forged.key -X POST -d x $u/raft/v1/messages)"
  echo "172.31.250.$i: no key, wrong key, forged certificate, Raft without one, Raft with a forged one: $got"
  # 000: the server ended the TLS handshake.
  [[ $got =~ ^401\ 401\ (401|000)\ 403\ (403|000)$ ]] || ok=0
done

echo "== the group grows from 0 to $grow at once, server 1 stopped:"
docker rm -f -v kdt-node-1 > /dev/null # as the cloud deletes a machine that left
i=2
for n in $more; do
  run "$n" "172.31.250.$((20 + i))"
  i=$((i + 1))
done
sleep 3
for n in $more; do
  [ "$(docker inspect -f '{{.State.Running}}' "$n")" = true ] || {
    echo "$n did not start, which is this host's doing (fs.inotify.max_user_instances?): $(docker logs "$n" 2>&1 | tail -1)"
    exit 1
  }
done
docker exec kdt-server-1 systemctl stop kib-serve
began=$(date +%s)
booting=""
for n in $more; do boot "$n" node ""; done
# shellcheck disable=SC2086
wait $booting
while [ "$(ready)" -lt "$grow" ] && [ $(($(date +%s) - began)) -lt 180 ]; do sleep 1; done
echo "$(ready) Ready $(($(date +%s) - began)) s after their first boot began (packages and kib installed)"
[ "$(ready)" = "$grow" ] || ok=0
docker exec kdt-server-1 systemctl start kib-serve

pods=$((grow * 3))
api /apis/apps/v1/namespaces/default/deployments -H 'Content-Type: application/json' -d '{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"web"},"spec":{"replicas":'$pods',"selector":{"matchLabels":{"app":"web"}},"template":{"metadata":{"labels":{"app":"web"}},"spec":{"terminationGracePeriodSeconds":2,"containers":[{"name":"c","image":"public.ecr.aws/docker/library/busybox:1.36","command":["sleep","3600"]}]}}}}' > /dev/null || ok=0
api /apis/policy/v1/namespaces/default/poddisruptionbudgets -H 'Content-Type: application/json' -d '{"apiVersion":"policy/v1","kind":"PodDisruptionBudget","metadata":{"name":"web"},"spec":{"maxUnavailable":1,"selector":{"matchLabels":{"app":"web"}}}}' > /dev/null || ok=0
for _ in $(seq 60); do [ "$(available)" = "$pods" ] && break; sleep 1; done
echo "$pods pods asked, $(available) available, per machine: $(api '/api/v1/pods?labelSelector=app=web' | jq -c '[.items[].spec.nodeName] | group_by(.) | map({(.[0]): length}) | add')"
[ "$(available)" = "$pods" ] || ok=0

echo "== the group shrinks to 1, its machines drained at once (a budget of 1 pod missing):"
began=$(date +%s)
low=$pods
leaving=${more#* kdt-node-2}
draining=""
for n in $leaving; do
  docker exec "$n" /usr/local/sbin/kib-drain > "$logs/$n.drain" 2>&1 &
  draining="$draining $!"
done
while [ $(($(date +%s) - began)) -lt 150 ]; do
  now=$(available)
  [ "$now" -lt "$low" ] && low=$now
  alive=0
  for p in $draining; do kill -0 "$p" 2> /dev/null && alive=1; done
  [ "$alive" = 0 ] && break
  sleep 0.5
done
for _ in $(seq 60); do [ "$(available)" = "$pods" ] && break; sleep 1; done
echo "$(ready) Ready after $(($(date +%s) - began)) s, $(available) of $pods available, never under $low"
[ "$(ready)" = 1 ] && [ "$(available)" = "$pods" ] && [ "$low" -ge $((pods - 1)) ] || ok=0
echo "== raft at the end:"
api /raft/v1/status | jq -c '{leader, term}' || ok=0
if [ "$ok" = 1 ]; then
  echo PASS
else
  echo FAIL
  exit 1
fi
