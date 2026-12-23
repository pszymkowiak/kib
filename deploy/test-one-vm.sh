#!/bin/bash
# One VM that grows and comes back to one, in containers, with no cloud: a server that runs
# applications (KIB_SERVER_PODS=on), then machines that join as Azure's rule on CPU adds them,
# then machines that vanish without a word, as Azure removes them. kib-azure-nodes runs as on
# Azure, on a pretended one (a curl that answers for it from a list of machines). Then the same
# as Google Cloud does it: kib-gcp-size writes how many machines are needed, this script adds
# them as the group's autoscaler would, and shuts them down cleanly, which drains them.
# The clouds' own part, when to add or remove, is in deploy/terraform/{azure,gcp}/tests, and
# the numbers of kib-gcp-size in deploy/test-group-size.py. Needs what deploy/test.sh does.
#
#   deploy/test-one-vm.sh     run, then remove the containers, network and image
#   KEEP=1, GROW=4            as for deploy/test.sh
set -euo pipefail
cd "$(dirname "$0")"
version=${KIB_VERSION:-0.5.68}
grow=${GROW:-4}
tag=kib-one-vm-test:local
net=kib-one-vm-test
logs=$(mktemp -d)
machines=""
for i in $(seq "$grow"); do machines="$machines kd1-node-$i"; done
srv=""
cleanup() {
  [ -n "$srv" ] && kill "$srv" 2> /dev/null
  if [ -z "${KEEP:-}" ]; then
    # shellcheck disable=SC2086
    docker rm -f -v kd1-server $machines > /dev/null 2>&1 || true
    docker network rm "$net" > /dev/null 2>&1 || true
    docker volume rm kd1-secrets > /dev/null 2>&1 || true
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
docker network create --subnet 172.31.251.0/24 "$net" > /dev/null
docker volume create kd1-secrets > /dev/null
if [ -z "${KIB_DOWNLOAD_URL:-}" ]; then
  gh release download "v$version" -R pszymkowiak/kib -D "$logs" -p "kib-$version-linux-amd64.tar.gz" -p SHA256SUMS
  python3 -m http.server -b 172.31.251.1 -d "$logs" 8098 > /dev/null 2>&1 &
  srv=$!
  KIB_DOWNLOAD_URL=http://172.31.251.1:8098
fi
# Named as the clouds name theirs: Azure's have capitals, Google's the zone and project behind.
run() {
  docker run -d --stop-signal SIGRTMIN+3 --name "$1" --hostname "${1/node/NODE}.zone.c.project.internal" --network "$net" --ip "$2" --privileged --cgroupns=private \
    --add-host us.i.posthog.com:127.0.0.1 --tmpfs /run --tmpfs /run/lock -v kd1-secrets:/secrets -v /var/lib/kib "$tag" > /dev/null
  sleep 2
  [ "$(docker inspect -f '{{.State.Running}}' "$1")" = true ] || {
    echo "$1 did not start, which is this host's doing (fs.inotify.max_user_instances?): $(docker logs "$1" 2>&1 | tail -1)"
    exit 1
  }
}
boot() {
  { printf '%s\n' '#!/bin/bash' "KIB_CLOUD='local'" "KIB_CLUSTER='kd1'" "KIB_VERSION='$version'" "KIB_TELEMETRY='off'" \
    "KIB_DOWNLOAD_URL='$KIB_DOWNLOAD_URL'" "KIB_SECRET_DIR='/secrets'" "KIB_SERVERS='172.31.251.11'" "$3"
    cat cloud-init/lib.sh "cloud-init/$2.sh"; } |
    docker exec -i "$1" bash -c 'cat > /root/user-data && chmod +x /root/user-data && /root/user-data' > "$logs/$1.log" 2>&1
}
jq() { docker exec -i kd1-server jq "$@"; }
api() {
  local path=$1
  shift
  docker exec kd1-server /usr/bin/curl -fsS --cacert /etc/kib/ca.pem -H "Authorization: Bearer $token" "$@" "https://172.31.251.11:6443$path"
}
web=/apis/apps/v1/namespaces/default/deployments/web
available() { api $web 2> /dev/null | jq '.status.availableReplicas // 0' || echo 0; }
nodes() { api /api/v1/nodes 2> /dev/null | jq '[.items[] | select(any(.status.conditions[]; .type == "Ready" and .status == "True"))] | length' || echo 0; }
where() { api '/api/v1/pods?labelSelector=app=web' | jq -c '[.items[] | select(.metadata.deletionTimestamp == null) | .spec.nodeName] | group_by(.) | map({(.[0]): length}) | add'; }
# until SECONDS COMMAND WANTED: waits for the command to print it.
until_is() {
  local end=$(($(date +%s) + $1))
  while [ "$("$2")" != "$3" ]; do
    [ "$(date +%s)" -lt "$end" ] || return 1
    sleep 0.5
  done
}
ok=1
fail() { echo "FAILED: $*"; ok=0; }
patch() { api "$1" -X PATCH -H 'Content-Type: application/merge-patch+json' -d "$2" > /dev/null; }

echo "== one VM, which runs everything:"
run kd1-server 172.31.251.11
boot kd1-server server "KIB_SERVER_PODS='on'"
token=$(docker exec kd1-server cat /etc/kib/token)
until_is 60 nodes 1 || fail "the server is not Ready"
api /apis/apps/v1/namespaces/default/deployments -H 'Content-Type: application/json' -d '{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"web"},"spec":{"replicas":4,"selector":{"matchLabels":{"app":"web"}},"template":{"metadata":{"labels":{"app":"web"}},"spec":{"terminationGracePeriodSeconds":2,"containers":[{"name":"c","image":"public.ecr.aws/docker/library/busybox:1.36","command":["sleep","3600"]}]}}}}' > /dev/null
until_is 60 available 4 || fail "its applications do not run"
echo "$(nodes) Ready, $(available) of 4 pods available: $(where)"

# The pretended Azure: the machines are the lines of /azure-vms, /azure-down makes it fail.
docker exec -i kd1-server bash -c 'touch /azure-vms; cat > /usr/local/bin/curl; chmod +x /usr/local/bin/curl' << 'EOF'
#!/bin/bash
case "$*" in
*169.254.169.254/* | *metadata.google.internal/*) echo '{"access_token":"none"}' ;;
*monitoring.googleapis.com/*) jq -r '.timeSeries[0] | select(.metric.type == "custom.googleapis.com/kib/kd1/group_size").points[0].value.int64Value' > /gcp-size ;;
# Every container counts this whole host's use: a tenth of a CPU for each instead.
*/proxy/metrics/resource*) awk -v t="$(date +%s)" 'BEGIN {printf "node_cpu_usage_seconds_total %f %d000\nnode_memory_working_set_bytes 1e+08\n", t / 10, t}' ;;
*management.azure.com/*)
  [ ! -e /azure-down ] || exit 22
  if [[ "$*" =~ /virtualMachines/([^?]+) ]]; then
    grep -qxF "${BASH_REMATCH[1]}" /azure-vms && printf 200 || printf 404
  else
    jq -Rn '{value: [inputs | {name: .}]}' < /azure-vms
  fi ;;
*) exec /usr/bin/curl "$@" ;;
esac
EOF
{ sed -n '/^azure_nodes_script() {/,/^}/p' cloud-init/lib.sh; echo azure_nodes_script; } | docker exec -i kd1-server bash -s
docker exec kd1-server bash -c 'printf "%s\n" KIB_AZURE_CLIENT_ID=none KIB_ROUTE_TABLE_ID=/subscriptions/0/resourceGroups/kd1/providers/x >> /etc/kib/deploy.env
printf "#!/bin/sh\necho \"\$@\" >> /routes-gone\n" > /usr/local/sbin/kib-route; chmod +x /usr/local/sbin/kib-route
systemctl daemon-reload; systemctl start kib-azure-nodes'

join() {
  local i=$1 n=kd1-node-$1
  run "$n" "172.31.251.$((20 + i))"
  docker exec kd1-server sh -c "echo VM_$i >> /azure-vms"
  boot "$n" node ""
}
echo "== the server is busy: one machine more"
began=$(date +%s)
join 1
until_is 60 nodes 2 || fail "the first machine is not Ready"
patch $web '{"spec":{"replicas":8}}'
until_is 60 available 8 || fail "the pods added do not run"
echo "$(nodes) Ready after $(($(date +%s) - began)) s, $(available) of 8 pods available: $(where)"

echo "== the group is busy: up to $grow machines beside the server"
booting=""
for i in $(seq 2 "$grow"); do
  join "$i" &
  booting="$booting $!"
done
for p in $booting; do wait "$p" || fail "a machine did not boot"; done
until_is 60 nodes $((grow + 1)) || fail "not all machines are Ready"
pods=$(((grow + 1) * 4))
patch $web "{\"spec\":{\"replicas\":$pods}}"
until_is 60 available "$pods" || fail "the pods added do not run"
echo "$(nodes) Ready, $(available) of $pods pods available: $(where)"
[ "$(where | jq length)" = $((grow + 1)) ] || fail "a machine has no pod"
for i in $(seq "$grow"); do patch "/api/v1/nodes/kd1-node-$i" "{\"metadata\":{\"labels\":{\"kib.io/azure-vm\":\"VM_$i\"}}}"; done

echo "== Azure does not answer: no Node is deleted"
docker exec kd1-server touch /azure-down
sleep 12
[ "$(nodes)" = $((grow + 1)) ] || fail "a Node is gone"
docker exec kd1-server rm /azure-down
echo "$(nodes) Ready"

echo "== nothing to do any more: Azure removes the machines one by one, without a word"
left() { api /api/v1/nodes 2> /dev/null | jq '.items | length'; }
for i in $(seq "$grow"); do
  began=$(date +%s)
  docker rm -f -v "kd1-node-$i" > /dev/null
  docker exec kd1-server sed -i "/^VM_$i\$/d" /azure-vms
  until_is 40 left $((grow + 1 - i)) || fail "the Node kd1-node-$i is still there"
  until_is 60 available "$pods" || fail "$(available) of $pods pods available"
  echo "$(left) left, $(available) of $pods pods available again after $(($(date +%s) - began)) s: $(where)"
done
[ "$(where)" = "{\"kd1-server\":$pods}" ] || fail "not all pods came back to the server"
sleep 1
[ "$(docker exec kd1-server sort -u /routes-gone | wc -l)" = "$grow" ] || fail "a route is left"

echo "== as on Google Cloud: the server says how many machines are needed"
{ sed -n '/^gcp_size_script() {/,/^}/p' cloud-init/lib.sh; echo gcp_size_script; } | docker exec -i kd1-server bash -s
docker exec kd1-server bash -c 'systemctl stop kib-azure-nodes
printf "%s\n" KIB_PROJECT=none KIB_GROUP_SIZE_EVERY=2 >> /etc/kib/deploy.env; systemctl daemon-reload; systemctl start kib-gcp-size'
size() { docker exec kd1-server cat /gcp-size 2> /dev/null || echo none; }
# steady WANTED: what it says, three times in a row.
steady() { until_is 60 size "$1" && sleep 3 && [ "$(size)" = "$1" ] && sleep 3 && [ "$(size)" = "$1" ]; }
patch $web '{"spec":{"replicas":9}}'
api /apis/policy/v1/namespaces/default/poddisruptionbudgets -H 'Content-Type: application/json' -d '{"apiVersion":"policy/v1","kind":"PodDisruptionBudget","metadata":{"name":"web"},"spec":{"maxUnavailable":1,"selector":{"matchLabels":{"app":"web"}}}}' > /dev/null
steady 0 || fail "$(size) machines asked for with nothing to do"
echo "nothing to do: $(size)"
cpu=$(api /api/v1/nodes/kd1-server | jq -r '.status.allocatable.cpu | if endswith("m") then .[:-1] | tonumber else tonumber * 1000 end * 6 / 10 | floor')
big=/apis/apps/v1/namespaces/default/deployments/big
api /apis/apps/v1/namespaces/default/deployments -H 'Content-Type: application/json' -d '{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"big"},"spec":{"replicas":3,"selector":{"matchLabels":{"app":"big"}},"template":{"metadata":{"labels":{"app":"big"}},"spec":{"terminationGracePeriodSeconds":2,"containers":[{"name":"c","image":"public.ecr.aws/docker/library/busybox:1.36","command":["sleep","3600"],"resources":{"requests":{"cpu":"'"$cpu"'m"}}}]}}}}' > /dev/null
bigs() { api $big | jq '.status.availableReplicas // 0'; }
steady 2 || fail "$(size) machines asked for, 2 needed"
echo "three pods that ask for 60% of a machine each: $(size)"
began=$(date +%s)
booting=""
for i in 1 2; do
  join "$i" &
  booting="$booting $!"
done
for p in $booting; do wait "$p" || fail "a machine did not boot"; done
until_is 60 bigs 3 || fail "$(bigs) of the 3 run"
echo "$(nodes) Ready, all 3 run after $(($(date +%s) - began)) s"
steady 2 || fail "$(size) machines asked for once the pods run, 2 needed"
# Three more, on the machines that will leave: there has to be something to drain.
patch /api/v1/nodes/kd1-server '{"spec":{"unschedulable":true}}'
patch $web '{"spec":{"replicas":12}}'
until_is 60 available 12 || fail "$(available) of 12 pods available"
patch /api/v1/nodes/kd1-server '{"spec":{"unschedulable":false}}'
echo "web: $(where)"
where | jq -e '."kd1-server" == 9' > /dev/null || fail "the new pods are not on the new machines"
patch $big '{"spec":{"replicas":1}}'
steady 0 || fail "$(size) machines asked for, none needed"
echo "one of the three left: $(size). The machines are shut down, one by one:"
low=12
for i in 1 2; do
  began=$(date +%s)
  docker stop -t 100 "kd1-node-$i" > /dev/null &
  stopping=$!
  while kill -0 $stopping 2> /dev/null; do
    now=$(available)
    [ "$now" -ge "$low" ] || low=$now
    sleep 0.3
  done
  docker rm -v "kd1-node-$i" > /dev/null
  until_is 10 left $((3 - i)) || fail "the Node kd1-node-$i is still there"
  echo "$(left) left after $(($(date +%s) - began)) s, $(available) of 12 pods available: $(where)"
done
until_is 60 available 12 || fail "$(available) of 12 pods available"
until_is 60 bigs 1 || fail "the pod left does not run"
[ "$low" -ge 11 ] || fail "only $low of 12 pods at a time"
echo "never under $low of 12 pods"
if [ "$ok" = 1 ]; then
  echo PASS
else
  echo FAIL
  exit 1
fi
