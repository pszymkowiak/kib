#!/usr/bin/env bash
# One machine, then more, then one less, as a user does it: containers with systemd
# (hack/demo/Dockerfile) stand for bare Debian machines; kib is installed on the first with the
# README's line, opened to the others, and each of them joins with the command the install
# script printed. Fails if the first pods stopped, if a machine does not reach the service, or
# if a pod is not running at the end.
# Usage: hack/demo/grow.sh [MACHINES, 4 by default]     (needs docker; the release is the latest)
set -u
N=${1:-4}; cd "$(dirname "$0")" || exit 1
I=https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh
D=$(mktemp -d); fails=0; t0=$(date +%s)
say() { echo "[$(($(date +%s) - t0)) s] $*"; }
ko() { echo "FAIL $*"; fails=$((fails + 1)); }
k() { docker exec -e KUBECONFIG=/etc/kib/admin.kubeconfig kibgrow1 kubectl "$@"; }
ready() { k get nodes --no-headers 2> /dev/null | grep -c ' Ready '; }
pods() { k get pods -o jsonpath='{range .items[*]}{.metadata.uid} {.status.containerStatuses[0].containerID}{"\n"}{end}' | sort; }
clean() {
  docker ps -aq --filter label=kib.grow=1 | xargs -r docker rm -fv > /dev/null 2>&1
  docker network rm kibgrow > /dev/null 2>&1
}
clean; trap 'clean; rm -rf "$D"' EXIT
docker build -q -t kibdemo:base . > /dev/null && docker network create kibgrow > /dev/null || exit 1
for i in $(seq "$N"); do
  docker run -d --privileged --cgroupns=private --network kibgrow --label kib.grow=1 --name "kibgrow$i" --hostname "machine$i" --tmpfs /run --tmpfs /run/lock \
    -v /var/lib/kib --add-host us.i.posthog.com:127.0.0.1 kibdemo:base > /dev/null
done
sleep 3; t0=$(date +%s)
up=$(docker ps -q --filter label=kib.grow=1 | wc -l)
[ "$up" = "$N" ] || { echo "$up containers of $N run: systemd takes several inotify instances in each (fs.inotify.max_user_instances)"; exit 1; }
docker exec kibgrow1 sh -c "curl -fsSL $I | sh" > "$D/install" 2>&1 || { tail -5 "$D/install"; exit 1; }
for _ in $(seq 60); do [ "$(ready)" = 1 ] && break; sleep 0.5; done
k create deployment web --image=nginx --replicas=3 > /dev/null; k expose deployment web --port=80 > /dev/null
k rollout status deployment/web --timeout=60s > /dev/null || ko "the first pods"
say "one machine, 3 pods: $(k get nodes --no-headers | tr -s ' ')"
before=$(pods)
docker exec kibgrow1 sh -c "curl -fsSL $I | KIB_TLS=self-signed KIB_RECONFIGURE=1 sh" > "$D/open" 2>&1 || ko "opened to the others"
join=$(grep -o 'curl .*KIB_ROLE=node.*' "$D/open" | tail -1 | sed 's/sudo //')
[ -n "$join" ] || { echo "no command to join with:"; tail -15 "$D/open"; exit 1; }
say "opened to the others"
for i in $(seq 2 "$N"); do docker exec "kibgrow$i" sh -c "$join" > "$D/join$i" 2>&1 & done; wait
for _ in $(seq 120); do [ "$(ready)" = "$N" ] && break; sleep 0.5; done
[ "$(ready)" = "$N" ] && say "$N machines Ready" || ko "$(ready) machines Ready of $N"
[ "$before" = "$(pods)" ] && say "the first 3 pods never stopped" || ko "the first pods changed"
k scale deployment web --replicas=$((N * 6)) > /dev/null; k rollout status deployment/web --timeout=120s > /dev/null || ko "$((N * 6)) pods"
say "$((N * 6)) pods, by machine: $(k get pods -o wide --no-headers | awk '{ print $7 }' | sort | uniq -c | awk '{ printf "%s ", $1 }')"
ip=$(k get service web -o jsonpath='{.spec.clusterIP}'); reach=0
for i in $(seq "$N"); do
  [ "$(docker exec "kibgrow$i" curl -s -o /dev/null -m 5 -w '%{http_code}' "http://$ip")" = 200 ] && reach=$((reach + 1))
done
[ "$reach" = "$N" ] && say "the service answers on each machine" || ko "the service answers on $reach machines of $N"
if [ "$N" -gt 1 ]; then
  k drain "machine$N" --ignore-daemonsets --delete-emptydir-data --timeout=60s > /dev/null 2>&1; docker rm -fv "kibgrow$N" > /dev/null; k delete node "machine$N" > /dev/null
  k rollout status deployment/web --timeout=120s > /dev/null || ko "the pods without machine$N"
  [ "$(k get pods --no-headers | grep -c ' Running ')" = $((N * 6)) ] && say "one machine taken away: $(ready) Ready, $((N * 6)) pods Running" || ko "pods missing without machine$N"
fi
[ "$fails" = 0 ] && echo PASS || echo "$fails failed"
exit "$fails"
