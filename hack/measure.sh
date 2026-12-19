#!/bin/bash
# Start time and memory of kib's pods: one busybox pod, then 20, then 6 nginx.
# Needs root, crun and kubectl. Usage: hack/measure.sh KIB_BINARY
KIB=${1:?kib binary}
DIR=$(mktemp -d "${TMPDIR:-/tmp}/kib-mem.XXXX"); K="kubectl -s http://127.0.0.1:8080 -n default"
"$KIB" serve --dir "$DIR" > "$DIR/kib.log" 2>&1 & KPID=$!
cleanup() {
  kill $KPID 2> /dev/null
  for c in $(crun list 2> /dev/null | awk -v d="$DIR" 'index($4, d) {print $1}'); do crun delete -f "$c" > /dev/null 2>&1; done
  for m in "$DIR"/pods/*/rootfs; do umount -l "$m" 2> /dev/null; done
  for n in $(ip netns list | grep -o '^kib[0-9]*'); do ip netns del "$n"; done
  rm -rf "$DIR"
}
trap cleanup EXIT
until curl -sf http://127.0.0.1:8080/healthz > /dev/null; do sleep 0.05; done
ms() { echo $(( ($(date +%s%N) - $1) / 1000000 )); }
pod() { printf 'apiVersion: v1\nkind: Pod\nmetadata: {name: %s}\nspec:\n  containers:\n  - {name: c, image: busybox, command: [sleep, "3600"]}\n' "$1"; }
running() { [ "$($K get pods --no-headers 2> /dev/null | grep -c ' Running ')" = "$1" ]; }
# warm the image cache, then measure on a cached image
pod warm | $K apply -f - > /dev/null; until running 1; do sleep 0.05; done; $K delete pod warm --wait=false > /dev/null
until [ "$($K get pods --no-headers 2> /dev/null | wc -l)" = 0 ]; do sleep 0.05; done
t=$(date +%s%N); pod one | $K apply -f - > /dev/null; until running 1; do sleep 0.01; done; echo "1 pod, apply to Running: $(ms $t) ms"
t=$(date +%s%N); for i in $(seq 20); do pod "p$i"; echo ---; done | $K apply -f - > /dev/null; until running 21; do sleep 0.01; done; echo "20 more pods, apply to all Running: $(ms $t) ms"
rss() { local s=0; for p in $(crun ps "$1" 2> /dev/null | tail -n +2); do s=$((s + $(awk '/VmRSS/{print $2}' /proc/$p/status 2> /dev/null || echo 0))); done; echo $s; }
pss() { local s=0; for p in $(crun ps "$1" 2> /dev/null | tail -n +2); do s=$((s + $(awk '/^Pss:/{print $2}' /proc/$p/smaps_rollup 2> /dev/null || echo 0))); done; echo $s; }
ids=$(crun list | awk -v d="$DIR" 'index($4, d) && $3 == "running" {print $1}')
tot=0; ptot=0; n=0; for id in $ids; do tot=$((tot + $(rss "$id"))); ptot=$((ptot + $(pss "$id"))); n=$((n + 1)); done
echo "busybox sleep pods: $n, per pod RSS $((tot / n)) kB, PSS $((ptot / n)) kB"
echo "kib with $n pods: RSS $(awk '/VmRSS/{print $2}' /proc/$KPID/status) kB, threads $(awk '/Threads/{print $2}' /proc/$KPID/status)"
$K delete pods --all --wait=false > /dev/null; until [ "$($K get pods --no-headers 2> /dev/null | wc -l)" = 0 ]; do sleep 0.1; done
sed -n '/^apiVersion: apps/,/^---/p' "$(dirname "$0")/e2e.sh" | grep -v '^---' | sed 's/replicas: 2/replicas: 6/' | $K apply -f - > /dev/null
until [ "$($K get deploy web -o jsonpath='{.status.readyReplicas}')" = 6 ]; do sleep 0.1; done
sleep 1
ids=$(crun list | awk -v d="$DIR" 'index($4, d) && $3 == "running" {print $1}')
for id in $ids; do echo "nginx pod: RSS $(rss "$id") kB, PSS $(pss "$id") kB ($(crun ps "$id" | tail -n +2 | wc -l) processes)"; done
echo "kib with 6 nginx pods: RSS $(awk '/VmRSS/{print $2}' /proc/$KPID/status) kB"
