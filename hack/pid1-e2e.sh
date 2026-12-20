#!/usr/bin/env bash
# A linuxserver.io image (s6-overlay) runs with its command as PID 1 (docs/pid1.md): in a
# cluster of its own (`kib cluster create --docker`), deleted at the end. Checks that the
# image works and stops, that a command as PID 1 keeps what kib's init gives (log, exit code,
# stop signal, terminal), and that kib killed with SIGKILL takes it back over. Needs Docker
# and kubectl. About a minute, images pulled. Its files stay in target/pid1-e2e, its node
# image as kib-node:CLUSTER.
#   hack/pid1-e2e.sh [KIB]    KIB: a static kib binary (default: the musl release build)
set -euo pipefail
cd "$(dirname "$0")/.."
KIB=$(realpath "${1:-target/x86_64-unknown-linux-musl/release/kib}")
CLUSTER=${CLUSTER:-pid1-e2e}
NODE=kib-$CLUSTER-1
WORK=$PWD/target/$CLUSTER
mkdir -p "$WORK"
export KUBECONFIG=$WORK/kubeconfig KIB_TELEMETRY=0
fails=0
ok() { echo "ok    $1"; }
bad() { echo "FAIL  $1"; fails=$((fails + 1)); }
is() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1: got '$2', expected '$3'"; fi; }
within() { # seconds command...
  local end=$((SECONDS + $1))
  shift
  until "$@" > /dev/null 2>&1; do
    [ $SECONDS -lt $end ] || return 1
    sleep 0.2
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
"$KIB" cluster create "$CLUSTER" --docker --image "kib-node:$CLUSTER" > "$WORK/create.log" 2>&1 || { cat "$WORK/create.log"; exit 1; }

kubectl apply -f - > /dev/null <<'YAML'
apiVersion: v1
kind: Pod
metadata: {name: ssh}
spec:
  containers:
  - name: ssh
    image: lscr.io/linuxserver/openssh-server:latest
    env: [{name: PUID, value: "1000"}, {name: PGID, value: "1000"}]
    readinessProbe: {tcpSocket: {port: 2222}, periodSeconds: 1}
---
apiVersion: v1
kind: Pod
metadata: {name: ssh-userns}
spec:
  hostUsers: false
  containers:
  - name: ssh
    image: lscr.io/linuxserver/openssh-server:latest
    readinessProbe: {tcpSocket: {port: 2222}, periodSeconds: 1}
---
apiVersion: v1
kind: Pod
metadata: {name: usual}
spec:
  containers:
  - {name: c, image: "alpine:3.22", command: [sleep, "10000"]}
---
apiVersion: v1
kind: Pod
metadata: {name: asked, annotations: {kib.io/command-pid1: "true"}}
spec:
  restartPolicy: Never
  terminationGracePeriodSeconds: 5
  containers:
  # They say what they get, and end with 7 on SIGUSR1.
  - name: stays
    image: alpine:3.22
    command: &loop [sh, -c, "read pid _ < /proc/self/stat; echo pid=$pid; echo err >&2; trap 'echo USR1; exit 7' USR1; i=0; while :; do i=$((i+1)); echo n=$i; sleep 0.2; done"]
  - {name: ends, image: "alpine:3.22", command: *loop}
  - {name: burst, image: "alpine:3.22", command: [sh, -c, "seq 1 50000; exit 3"]}
  - {name: tty, image: "alpine:3.22", tty: true, command: [sh, -c, "tty; exit 4"]}
  - name: dropped
    image: alpine:3.22
    command: [sh, -c, "read pid _ < /proc/self/stat; echo pid=$pid uid=$(id -u)"]
    securityContext: {runAsUser: 1000, allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}, seccompProfile: {type: RuntimeDefault}}
YAML

if kubectl wait --for=condition=Ready pod/ssh pod/ssh-userns pod/usual --timeout=90s > /dev/null; then
  ok "linuxserver/openssh-server is ready, in a user namespace too"
else
  bad "linuxserver/openssh-server: $(kubectl logs ssh --tail 3 2>&1)"
fi
is "its PID 1 is s6's" "$(kubectl exec ssh -- cat /proc/1/cmdline | tr '\0' ' ' | cut -d' ' -f1)" /package/admin/s6/command/s6-svscan
is "kib's init stays PID 1 of a usual container" "$(kubectl exec usual -- cat /proc/1/cmdline | tr -d '\0')" /.kib/init

code() { kubectl get pod asked -o "jsonpath={.status.containerStatuses[?(@.name=='$1')].state.terminated.exitCode}"; }
ended() { [ -n "$(code "$1")" ]; }
for c in burst tty dropped; do within 20 ended $c || bad "$c did not end"; done
is "exit codes" "$(code burst) $(code tty) $(code dropped)" "3 4 0"
is "every line of a burst, the last ones too" "$(kubectl logs asked -c burst | md5sum)" "$(seq 1 50000 | md5sum)"
is "a terminal" "$(kubectl logs asked -c tty | tr -d '\r')" /dev/pts/0
is "a user without capabilities" "$(kubectl logs asked -c dropped)" "pid=1 uid=1000"
is "the log is in CRI format" "$(docker exec "$NODE" sh -c 'grep -hE "pid=|err$" /var/log/pods/default_asked_*/stays/console.log' | cut -d' ' -f2- | sort | tr '\n' ,)" "stderr F err,stdout F pid=1,"

# kib killed; one of the containers ends while it is down.
pid_of() { docker exec "$NODE" cat "/var/lib/kib/pods/$(kubectl get pod "$1" -o jsonpath='{.metadata.uid}')/c/$2/pid"; }
before="$(pid_of ssh ssh) $(pid_of asked stays) $(pid_of usual c)"
ends=$(pid_of asked ends)
docker exec "$NODE" sh -c "echo 1 > /hold; pkill -KILL -f '^/usr/local/bin/kib serve'; sleep 0.5; kill -USR1 $ends; sleep 1"
is "the exit code of one that ends while kib is down is written" "$(docker exec "$NODE" sh -c 'cat /var/lib/kib/pods/*/c/ends/kib/exit')" 7
docker exec "$NODE" sh -c 'echo 0 > /hold'
within 20 kubectl get pods || bad "kib did not come back"
sleep 2
is "the others are the same processes" "$(pid_of ssh ssh) $(pid_of asked stays) $(pid_of usual c)" "$before"
is "none restarted" "$(kubectl get pods -o 'jsonpath={.items[*].status.containerStatuses[*].restartCount}' | tr -d '0 ')" ""
n=$(kubectl logs asked -c stays --tail 1 | cut -d= -f2)
sleep 1
m=$(kubectl logs asked -c stays --tail 1 | cut -d= -f2)
lines=$(kubectl logs asked -c stays | grep '^n=')
if [ "$m" -gt "$n" ] && [ "$(wc -l <<< "$lines")" = "$(tail -1 <<< "$lines" | cut -d= -f2)" ]; then ok "its log went on, no line lost"; else bad "its log: $n, then $m"; fi

kubectl annotate pod asked kib.io/signal-stays=USR1@1 > /dev/null
within 10 ended stays || bad "kib.io/signal did not end it"
is "a signal reaches it, its exit code read by the kib that took it back" "$(code stays)" 7
begun=$(date +%s%N)
kubectl delete pod ssh > /dev/null
took=$((($(date +%s%N) - begun) / 1000000))
if [ $took -lt 25000 ]; then ok "s6 stops its services and ends in its grace period ($took ms)"; else bad "openssh-server took $took ms to stop"; fi
kubectl delete pod --all > /dev/null
is "no holder is left" "$(docker exec "$NODE" sh -c 'pgrep -fc "^/usr/local/bin/kib pid1-hold" || true')" 0
if [ $fails != 0 ]; then
  docker logs "$NODE" 2>&1 | tail -30
  echo "$fails failed"
  exit 1
fi
echo "all passed"
