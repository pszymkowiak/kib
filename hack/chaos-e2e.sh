#!/usr/bin/env bash
# Failures at bad moments, in a cluster of three nodes of its own (`kib cluster create --docker
# --nodes 3`), deleted at the end: kib killed (SIGKILL) while pods start, stop and pull their
# image, the control plane killed in the middle of a scale, a node killed outright and started
# again (its /run lost, as at a reboot), and a node cut from the others' network for a while.
# After each: every pod wanted runs and is ready, no two pods share an address, the service
# answers, and no node keeps a container or a network namespace of a pod it no longer has.
# Needs Docker and kubectl. A few minutes, images pulled. Files in target/chaos-e2e.
#   hack/chaos-e2e.sh [KIB]    KIB: a static kib binary (default: the musl release build)
set -euo pipefail
cd "$(dirname "$0")/.."
KIB=$(realpath "${1:-target/x86_64-unknown-linux-musl/release/kib}")
CLUSTER=${CLUSTER:-chaos-e2e}
N1=kib-$CLUSTER-1 N2=kib-$CLUSTER-2 N3=kib-$CLUSTER-3
WORK=$PWD/target/$CLUSTER
mkdir -p "$WORK"
export KUBECONFIG=$WORK/kubeconfig KIB_TELEMETRY=0
fails=0
ok() { echo "ok    $1"; }
bad() { echo "FAIL  $1"; fails=$((fails + 1)); }
within() { # seconds command...
  local end=$((SECONDS + $1))
  shift
  until "$@" > /dev/null 2>&1; do
    [ $SECONDS -lt $end ] || return 1
    sleep 0.5
  done
}
if "$KIB" cluster list | grep -qw "$CLUSTER"; then echo "a cluster $CLUSTER exists already"; exit 1; fi
trap '"$KIB" cluster delete "$CLUSTER" > /dev/null 2>&1 || true' EXIT

# The node image of this binary, where kib is not the container's PID 1 but started again when
# it ends (unless /hold says 1), as systemd does: its pods outlive it.
cp "$KIB" "$WORK/kib"
sed 's|^exec /usr/local/bin/kib.*|echo 0 > /hold; while :; do /usr/local/bin/kib "$@"; sleep 0.2; while [ "$(cat /hold)" = 1 ]; do sleep 0.2; done; done|' hack/node/entrypoint.sh > "$WORK/entrypoint.sh"
chmod 755 "$WORK/entrypoint.sh"
docker build -q -t "kib-node:$CLUSTER" -f hack/node/Dockerfile "$WORK" > /dev/null
"$KIB" cluster create "$CLUSTER" --docker --nodes 3 --image "kib-node:$CLUSTER" --no-switch > "$WORK/create.log" 2>&1 || { cat "$WORK/create.log"; exit 1; }
"$KIB" cluster kubeconfig "$CLUSTER" > "$KUBECONFIG"

# A web server of six replicas, its service, and a client on node 1 (the control plane's).
# Pods leave a node that is not ready after 5 seconds, not 300, for the test to be short.
kubectl apply -f - > /dev/null <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  replicas: 6
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      terminationGracePeriodSeconds: 2
      tolerations:
      - {key: node.kubernetes.io/not-ready, operator: Exists, effect: NoExecute, tolerationSeconds: 5}
      - {key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute, tolerationSeconds: 5}
      containers:
      - name: web
        image: docker.io/library/busybox:1.37
        command: [sh, -c, 'mkdir -p /w && hostname > /w/index.html && exec httpd -f -p 8080 -h /w']
        readinessProbe: {httpGet: {path: /, port: 8080}, periodSeconds: 1}
---
apiVersion: v1
kind: Service
metadata: {name: web}
spec: {selector: {app: web}, ports: [{port: 80, targetPort: 8080}]}
---
apiVersion: v1
kind: Pod
metadata: {name: client}
spec:
  nodeName: $N1
  terminationGracePeriodSeconds: 0
  containers: [{name: c, image: docker.io/library/busybox:1.37, command: [sleep, infinity]}]
YAML

kill_kib() { docker exec "$1" pkill -KILL -f '^/usr/local/bin/kib (node|serve)' || true; }
hold_kib() { docker exec "$1" sh -c "echo 1 > /hold"; kill_kib "$1"; }
free_kib() { docker exec "$1" sh -c "echo 0 > /hold"; }
ready_count() { kubectl get pods -l app=web -o jsonpath='{range .items[*]}{.metadata.deletionTimestamp}{" "}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' 2>/dev/null | grep -c '^ True$' || true; }
# Pods not being deleted: those of a lost node stay terminating until it is back (as with kubelet).
live_count() { kubectl get pods -l app=web -o jsonpath='{range .items[*]}{.metadata.deletionTimestamp}{"\n"}{end}' 2>/dev/null | grep -c '^$' || true; }
terminating() { kubectl get pods -A -o jsonpath='{range .items[*]}{.metadata.deletionTimestamp}{" "}{.metadata.name}{"\n"}{end}' 2>/dev/null | grep -v '^ ' || true; }
all_pods() { [ "$(live_count)" = "$1" ] && [ "$(ready_count)" = "$1" ]; }
nodes_ready() { [ "$(kubectl get nodes --no-headers 2>/dev/null | grep -c ' Ready ')" = 3 ]; }

# What a node has that the API no longer gives it: containers (crun) and network namespaces
# of pods that are not on it, or not at all.
leftovers() { # node
  local uids ids
  uids=$(kubectl get pods -A -o jsonpath="{range .items[?(@.spec.nodeName==\"$1\")]}{.metadata.uid}{\"\n\"}{end}")
  ids=$(docker exec "$1" crun list 2>/dev/null | awk 'NR>1 {print $1}' | grep -o -E '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}' | sort -u)
  for u in $ids; do grep -qx "$u" <<< "$uids" || echo "container of pod $u"; done
  # Each pod's netns is /run/netns/kibN, N its octet in /var/lib/kib/pods/UID/kib/octet.
  local owned
  owned=$(docker exec "$1" sh -c 'for d in /var/lib/kib/pods/*/; do [ -f $d/kib/octet ] && echo "$(basename $d) $(cat $d/kib/octet)"; done' 2>/dev/null)
  for ns in $(docker exec "$1" ls /run/netns 2>/dev/null | grep -E '^kib[0-9]+$'); do
    local o=${ns#kib} u
    u=$(awk -v o="$o" '$2==o {print $1}' <<< "$owned" | head -1)
    if [ -z "$u" ]; then echo "netns $ns of no pod"; continue; fi
    grep -qx "$(sed -E 's/^(.{8})(.{4})(.{4})(.{4})(.{12})$/\1-\2-\3-\4-\5/' <<< "$u")" <<< "$uids" || grep -qx "$u" <<< "$uids" || echo "netns $ns of pod $u, gone"
  done
}

# The state after a failure: every pod wanted ready, addresses unique, the service answering,
# nothing left behind. Leftovers get the time kib gives its clean-up (it runs every 30 s).
check() { # name replicas [lost node: its pods may stay terminating, its leftovers wait for it]
  local name=$1 want=$2 lost=${3:-}
  if within 120 all_pods "$want"; then ok "$name: $want pods ready"; else bad "$name: ready $(ready_count) of $want: $(kubectl get pods -l app=web --no-headers -o wide | awk '{print $1,$2,$3,$7}' | tr '\n' ';')"; fi
  local ips dup
  ips=$(kubectl get pods -A -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.spec.hostNetwork}{" "}{.status.podIP}{"\n"}{end}' | grep -v '^true' | awk '{print $1}')
  dup=$(sort <<< "$ips" | uniq -d)
  if [ -z "$dup" ]; then ok "$name: addresses unique"; else bad "$name: an address twice: $dup"; fi
  local answers=0
  for _ in $(seq 20); do kubectl exec client -- wget -q -T 2 -O - http://web > /dev/null 2>&1 && answers=$((answers + 1)); done
  if [ "$answers" = 20 ]; then ok "$name: service answers 20 of 20"; else bad "$name: service answers $answers of 20"; fi
  local left=""
  for _ in $(seq 24); do
    left=$(for n in $N1 $N2 $N3; do [ "$n" = "$lost" ] || leftovers "$n" | sed "s/^/$n: /"; done)
    [ -n "$lost" ] || left="$left$(terminating | sed 's/^/still terminating: /')"
    [ -z "$left" ] && break
    sleep 5
  done
  if [ -z "$left" ]; then ok "$name: nothing left behind"; else bad "$name: left: $(tr '\n' ';' <<< "$left")"; fi
}

within 120 all_pods 6 || { bad "web did not start: $(kubectl get pods -o wide --no-headers | tr '\n' ';')"; exit 1; }
within 60 kubectl exec client -- true || { bad "no client"; exit 1; }
check "start" 6

# 1. kib killed on a worker while pods start: three times in the first seconds of a scale-up.
kubectl scale deploy web --replicas 14 > /dev/null
for t in 0.5 1 2; do sleep $t; kill_kib $N2; done
check "kib killed while pods start" 14

# 2. kib killed while pods stop, and down while they are deleted.
kubectl scale deploy web --replicas 4 > /dev/null
sleep 0.5; kill_kib $N3; sleep 1; hold_kib $N2; sleep 5; free_kib $N2
check "kib killed while pods stop" 4

# 3. kib killed while an image downloads, and the pod deleted while kib is down.
cat > "$WORK/pull.yaml" <<YAML
apiVersion: v1
kind: Pod
metadata: {name: pull}
spec:
  nodeName: $N3
  terminationGracePeriodSeconds: 0
  containers: [{name: p, image: "IMAGE", command: [sleep, infinity]}]
YAML
sed 's|IMAGE|docker.io/library/python:3.13-slim|' "$WORK/pull.yaml" | kubectl apply -f - > /dev/null
sleep 2; kill_kib $N3
if within 180 kubectl wait --for=condition=Ready pod/pull --timeout=1s; then ok "a pull cut by kib's death starts its pod"; else bad "the pod of a cut pull: $(kubectl get pod pull --no-headers)"; fi
kubectl delete pod pull --wait=false > /dev/null
sed 's|IMAGE|docker.io/library/node:22-slim|' "$WORK/pull.yaml" | kubectl apply -f - > /dev/null
sleep 2; hold_kib $N3; kubectl delete pod pull --wait=false > /dev/null; sleep 2; free_kib $N3
if within 60 sh -c '! kubectl get pod pull > /dev/null 2>&1'; then ok "a pod deleted while kib was down in its pull is gone"; else bad "the pod deleted in its pull: $(kubectl get pod pull --no-headers)"; fi
check "kib killed in a pull" 4

# 4. The control plane killed in the middle of a scale: the API, then the state, come back.
kubectl scale deploy web --replicas 9 > /dev/null
sleep 1; kill_kib $N1
if within 60 kubectl get --raw /readyz; then ok "the API is back"; else bad "the API did not come back"; fi
within 60 nodes_ready || bad "nodes not ready after the control plane's restart: $(kubectl get nodes --no-headers | tr '\n' ';')"
check "control plane killed" 9

# 5. A node killed outright (its kib, its pods, its /run), then started again, as after a reboot.
before3=$(kubectl get pods -l app=web -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | grep -c -x "$N3" || true)
docker kill "$N3" > /dev/null
if within 120 sh -c "kubectl get node $N3 --no-headers | grep -q NotReady"; then ok "the killed node is not ready"; else bad "the killed node: $(kubectl get node $N3 --no-headers)"; fi
check "node killed ($before3 of its pods moved)" 9 "$N3"
docker start "$N3" > /dev/null
if within 120 sh -c "kubectl get node $N3 --no-headers | grep -q ' Ready '"; then ok "the node started again is ready"; else bad "the node started again: $(kubectl get node $N3 --no-headers)"; fi
kubectl scale deploy web --replicas 12 > /dev/null
check "node back" 12

# 6. A node cut from the others for a while (its link up, every packet dropped), then joined
# again. A pod there that tolerates a lost node for ever stays, not ready meanwhile (out of the
# services), ready again once its node is back.
kubectl apply -f - > /dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: stays, labels: {app: stays}}
spec:
  nodeName: $N2
  terminationGracePeriodSeconds: 0
  tolerations: [{key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute}]
  containers:
  - name: s
    image: docker.io/library/busybox:1.37
    command: [sh, -c, 'mkdir -p /w && echo ok > /w/index.html && exec httpd -f -p 8080 -h /w']
    readinessProbe: {httpGet: {path: /, port: 8080}, periodSeconds: 1}
YAML
within 60 kubectl wait --for=condition=Ready pod/stays --timeout=1s || bad "stays did not start"
stays_ready() { kubectl get pod stays -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}'; }
net() { docker exec "$N2" sh -c "iptables $1 INPUT -i eth0 -j DROP && iptables $1 OUTPUT -o eth0 -j DROP"; }
net -I
if within 90 sh -c "kubectl get node $N2 --no-headers | grep -q NotReady"; then ok "the cut node is not ready"; else bad "the cut node: $(kubectl get node $N2 --no-headers)"; fi
if within 15 sh -c "[ \"\$(kubectl get pod stays -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}')\" = False ]"; then ok "a pod of the lost node is not ready"; else bad "the pod of the lost node: Ready $(stays_ready)"; fi
check "node cut (its pods moved)" 12 "$N2"
net -D
if within 90 sh -c "kubectl get node $N2 --no-headers | grep -q ' Ready '"; then ok "the joined node is ready"; else bad "the joined node: $(kubectl get node $N2 --no-headers)"; fi
if within 30 sh -c "[ \"\$(kubectl get pod stays -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}')\" = True ]"; then ok "the pod tolerating it is ready again"; else bad "the pod tolerating the loss: Ready $(stays_ready)"; fi
check "node cut and joined" 12

restarts=$(kubectl get pods -A -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.containerStatuses[*].restartCount}{"\n"}{end}' | awk '$2 > 0')
[ -z "$restarts" ] && ok "no container restarted" || echo "note  restarted: $(tr '\n' ';' <<< "$restarts")"
if [ "$fails" = 0 ]; then echo "all passed"; else echo "$fails failed"; exit 1; fi
