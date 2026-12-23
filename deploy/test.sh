#!/bin/bash
# Runs the boot scripts of deploy/cloud-init in containers, with no cloud: three control-plane
# "VMs" (Raft) and one node, booted by systemd in Ubuntu 24.04, sharing a directory as the
# secret store (KIB_CLOUD=local). Checks that server 1 makes the secrets, the others and
# the node take them, the three servers elect a leader, the node joins with the join key and
# holds neither it nor the administrator's token afterwards, and kib-drain deletes its Node.
# Needs docker; kib comes from KIB_DOWNLOAD_URL, else the GitHub release (KIB_VERSION) fetched
# with gh and served to the containers from this host.
#
#   deploy/test.sh            run, then remove the containers, network and image
#   KEEP=1 deploy/test.sh     leave them running to look around
set -euo pipefail
cd "$(dirname "$0")"
version=${KIB_VERSION:-0.5.68}
tag=kib-deploy-test:local
net=kib-deploy-test
logs=$(mktemp -d)
names="kdt-server-1 kdt-server-2 kdt-server-3 kdt-node-1"

srv=""
cleanup() {
  [ -n "$srv" ] && kill "$srv" 2> /dev/null
  if [ -z "${KEEP:-}" ]; then
    # shellcheck disable=SC2086
    docker rm -f -v $names > /dev/null 2>&1 || true
    docker network rm "$net" > /dev/null 2>&1 || true
    docker volume rm kdt-secrets > /dev/null 2>&1 || true
    docker rmi "$tag" > /dev/null 2>&1 || true
  fi
}
trap cleanup EXIT
cleanup

docker build -q -t "$tag" - << 'EOF' > /dev/null
FROM ubuntu:24.04
RUN apt-get update -q && DEBIAN_FRONTEND=noninteractive apt-get install -yq --no-install-recommends systemd systemd-sysv dbus iproute2 && rm -rf /var/lib/apt/lists/* \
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
run() {
  docker run -d --name "$1" --hostname "$1" --network "$net" --ip "$2" --privileged --cgroupns=private \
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
api /api/v1/namespaces/default/pods -H 'Content-Type: application/json' -d '{"apiVersion":"v1","kind":"Pod","metadata":{"name":"hello"},"spec":{"containers":[{"name":"c","image":"busybox:1.36","command":["sleep","3600"]}]}}' > /dev/null || ok=0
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
if [ "$ok" = 1 ]; then
  echo PASS
else
  echo FAIL
  exit 1
fi
