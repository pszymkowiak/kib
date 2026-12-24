#!/usr/bin/env bash
# Sidecars (init containers with restartPolicy: Always) are followed again once kib, killed with
# SIGKILL, is back: taken back by pid, probed, exec'd into, restarted when they end, then or while
# kib was down, and stopped with SIGTERM when the containers are done or the pod is deleted. In a
# cluster of its own (`kib cluster create --docker`), deleted at the end. Needs Docker and kubectl.
# About a minute. Its files stay in target/sidecars-e2e.
#   hack/sidecars-e2e.sh [KIB]    KIB: a static kib binary (default: the musl release build)
set -euo pipefail
cd "$(dirname "$0")/.."
KIB=$(realpath "${1:-target/x86_64-unknown-linux-musl/release/kib}")
CLUSTER=${CLUSTER:-sidecars-e2e}
NODE=kib-$CLUSTER-1
WORK=$PWD/target/$CLUSTER
mkdir -p "$WORK"
KUBECONFIG=$(mktemp)
export KUBECONFIG KIB_TELEMETRY=0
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
soon() { if within "$2" "${@:3}"; then ok "$1"; else bad "$1"; fi; }
if "$KIB" cluster list | grep -qw "$CLUSTER"; then echo "a cluster $CLUSTER exists already"; exit 1; fi
cleanup() {
  "$KIB" cluster delete "$CLUSTER" > /dev/null 2>&1 || true
  docker image rm "kib-node:$CLUSTER" > /dev/null 2>&1 || true
  rm -f "$KUBECONFIG"
}
trap cleanup EXIT

# The node image of this binary, where kib is not the container's PID 1 but started again when
# it ends (unless /hold says 1), as systemd does: its pods outlive it.
cp "$KIB" "$WORK/kib"
sed 's|^exec /usr/local/bin/kib.*|echo 0 > /hold; while :; do /usr/local/bin/kib "$@"; sleep 0.2; while [ "$(cat /hold)" = 1 ]; do sleep 0.2; done; done|' hack/node/entrypoint.sh > "$WORK/entrypoint.sh"
chmod 755 "$WORK/entrypoint.sh"
docker build -q -t "kib-node:$CLUSTER" -f hack/node/Dockerfile "$WORK" > /dev/null
"$KIB" cluster create "$CLUSTER" --docker --image "kib-node:$CLUSTER" > "$WORK/create.log" 2>&1 || { cat "$WORK/create.log"; exit 1; }

# The sidecar says when it gets SIGTERM, on the node too (the volume outlives its log), and ends
# with 7 on SIGUSR1. The main container ends with 0 on SIGUSR1.
pod() { # name restartPolicy
  kubectl apply -f - > /dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  restartPolicy: $2
  terminationGracePeriodSeconds: 10
  volumes: [{name: told, hostPath: {path: /told, type: DirectoryOrCreate}}]
  initContainers:
  - name: side
    image: alpine:3.22
    restartPolicy: Always
    command: [sh, -c, "trap 'echo TERM > /told/$1; exit 0' TERM; trap 'exit 7' USR1; touch /tmp/ok; while :; do sleep 0.1; done"]
    readinessProbe: {exec: {command: [cat, /tmp/ok]}, periodSeconds: 1, failureThreshold: 1}
    volumeMounts: [{name: told, mountPath: /told}]
  containers:
  - name: main
    image: alpine:3.22
    command: [sh, -c, "trap 'exit 0' USR1 TERM; while :; do sleep 0.1; done"]
YAML
}
pods="lives ends done both gone over"
pod lives Always; pod ends Always; pod both Always; pod gone Always; pod done Never; pod over Never
# shellcheck disable=SC2086
kubectl wait --for=condition=Ready $(printf 'pod/%s ' $pods) --timeout=90s > /dev/null || { kubectl get pods; exit 1; }

side() { kubectl get pod "$1" -o "jsonpath={.status.initContainerStatuses[0].$2}"; }
main() { kubectl get pod "$1" -o "jsonpath={.status.containerStatuses[0].$2}"; }
says() { [ "$("$1" "$2" "$3")" = "$4" ]; }
phase() { [ "$(kubectl get pod "$1" -o 'jsonpath={.status.phase}')" = "$2" ]; }
told() { docker exec "$NODE" cat "/told/$1" 2>/dev/null || echo nothing; }
pid_of() { docker exec "$NODE" cat "/var/lib/kib/pods/$(kubectl get pod "$1" -o jsonpath='{.metadata.uid}')/c/$2/pid"; }

# kib killed. While it is down: the sidecar of `ends` ends, both containers of `both`, the main
# one of `over`, whose sidecar ends too.
before="$(pid_of lives side) $(pid_of lives main)"
ends_main=$(pid_of ends main)
usr1="$(pid_of ends side) $(pid_of both side) $(pid_of both main) $(pid_of over side) $(pid_of over main)"
docker exec "$NODE" sh -c "echo 1 > /hold; pkill -KILL -f '^/usr/local/bin/kib serve'; sleep 0.5; kill -USR1 $usr1; sleep 1; echo 0 > /hold"
within 20 kubectl get --raw /readyz || bad "kib did not come back"
sleep 2

is "the running ones are the same processes" "$(pid_of lives side) $(pid_of lives main)" "$before"
is "none of them is said to have restarted" "$(side lives restartCount) $(main lives restartCount)" "0 0"
is "kubectl exec into a sidecar taken back" "$(kubectl exec lives -c side -- echo hi 2>&1)" hi
docker exec "$NODE" crun exec "$(docker exec "$NODE" crun list -q | grep "$(kubectl get pod lives -o jsonpath='{.metadata.uid}').*side")" rm /tmp/ok || bad "cannot remove the probe's file"
soon "its readiness probe runs: it fails" 5 says side lives ready false
docker exec "$NODE" sh -c "kill -USR1 ${before% *}"
soon "it is restarted when it ends" 15 says side lives restartCount 1
is "with its exit code" "$(side lives lastState.terminated.exitCode)" 7
soon "and is ready again" 15 says side lives ready true

# Another name of the same image is another image, as under kubelet.
kubectl patch pod lives -p '{"spec":{"initContainers":[{"name":"side","image":"docker.io/library/alpine:3.22"}]}}' > /dev/null
soon "a sidecar whose image is changed is restarted" 15 says side lives restartCount 2
is "told to stop first" "$(told lives) $(side lives lastState.terminated.exitCode)" "TERM 0"
is "and why" "$(side lives lastState.terminated.message)" "Init container side definition changed"
soon "from the new one" 15 says side lives image docker.io/library/alpine:3.22
soon "ready again" 15 says side lives ready true
is "the main container is the same process" "$(pid_of lives main) $(main lives restartCount)" "${before#* } 0"

soon "one that ended while kib was down is restarted" 15 says side ends restartCount 1
is "with its exit code" "$(side ends lastState.terminated.exitCode)" 7
soon "and is ready again" 15 says side ends ready true
is "its pod's main container is the same process" "$(pid_of ends main) $(main ends restartCount)" "$ends_main 0"

soon "all ended while kib was down: the sidecar is restarted" 15 says side both ready true
soon "and the main container" 15 says main both ready true
is "once each, in the same sandbox" "$(side both restartCount) $(main both restartCount) $(side both lastState.terminated.exitCode) $(main both lastState.terminated.exitCode)" "1 1 7 0"

soon "all over while kib was down: the pod Succeeded" 15 phase over Succeeded
is "its sidecar's exit code told, not run again" "$(side over state.terminated.exitCode) $(side over restartCount)" "7 0"

docker exec "$NODE" sh -c "kill -USR1 $(pid_of 'done' main)"
soon "the main container done: the pod Succeeded" 15 phase 'done' Succeeded
soon "its sidecar is stopped" 15 says side 'done' state.terminated.exitCode 0
is "with SIGTERM" "$(told 'done')" TERM

# Deleted once kib is back.
kubectl delete pod gone > /dev/null
is "a deleted pod's sidecar gets SIGTERM" "$(told gone)" TERM

# An image changed, and kib killed while the container stops for it: it ends with 0 by its policy
# Never, and is not done.
kubectl run late --image=alpine:3.22 --restart=Never --command -- sh -c "trap 'sleep 2; exit 0' TERM; while :; do sleep 0.1; done" > /dev/null
soon "a pod whose container takes 2 s to stop" 15 phase late Running
kubectl set image pod/late late=docker.io/library/alpine:3.22 > /dev/null
soon "is told to, for its new image" 15 sh -c "kubectl get events -o 'jsonpath={.items[*].message}' | grep -q 'Container late definition changed, will be restarted'"
docker exec "$NODE" sh -c "echo 1 > /hold; pkill -KILL -f '^/usr/local/bin/kib serve'; sleep 3; echo 0 > /hold"
within 20 kubectl get --raw /readyz || bad "kib did not come back"
soon "ended while kib was down: started again from the new one" 15 says main late image docker.io/library/alpine:3.22
is "once, its exit code told" "$(main late restartCount) $(main late lastState.terminated.exitCode)" "1 0"
docker logs "$NODE" > "$WORK/node.log" 2>&1
is "no pod was started anew" "$(grep -c 'pods/default/.*: starting' "$WORK/node.log")" 7
if [ $fails != 0 ]; then
  echo "$fails failed (the node's log: $WORK/node.log)"
  exit 1
fi
echo "all passed"
