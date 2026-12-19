#!/usr/bin/env bash
# The control plane and 3 simulated nodes as local processes (no root, no
# containers), then hack/bench: for comparing changes to kib quickly.
# Usage: hack/local-bench.sh KIB_BINARY PODS [CONCURRENCY]
set -u
KIB=${1:?kib binary}; N=${2:-100000}; C=${3:-128}
DIR=$(mktemp -d "${TMPDIR:-/tmp}/kib-bench.XXXX"); PORT=18080
${KIB_WRAP:-} "$KIB" server --dir "$DIR" --listen 127.0.0.1:$PORT ${SERVER_ARGS:-} > "$DIR/server.log" 2>&1 & SP=$!; [ -n "${KIB_WRAP:-}" ] && { sleep 1; SP=$(pgrep -f "$KIB server --dir $DIR" | grep -v $SP | tail -1); }
if [ -n "${SIM_NODES:-}" ]; then
  # One agent standing for SIM_NODES nodes, as kwok does.
  "$KIB" node --simulate --nodes "$SIM_NODES" --name sim --server http://127.0.0.1:$PORT --labels type=kwok --taints kwok.x-k8s.io/node=fake:NoSchedule \
    --max-pods 10000000 ${SIM_WORKERS:+--workers $SIM_WORKERS} --port 19001 --dir "$DIR/sim" > "$DIR/sim-1.log" 2>&1 &
  WANT=$SIM_NODES
else
for i in 1 2 3; do
  "$KIB" node --simulate --name sim-$i --server http://127.0.0.1:$PORT --labels type=kwok --taints kwok.x-k8s.io/node=fake:NoSchedule \
    --max-pods 10000000 ${SIM_WORKERS:+--workers $SIM_WORKERS} --port $((19000 + i)) --dir "$DIR/sim-$i" > "$DIR/sim-$i.log" 2>&1 &
done
  WANT=3
fi
trap 'kill $(jobs -p) 2> /dev/null; rm -rf "$DIR"' EXIT
printf 'apiVersion: v1\nkind: Config\nclusters: [{name: l, cluster: {server: "http://127.0.0.1:%s"}}]\nusers: [{name: l, user: {}}]\ncontexts: [{name: l, context: {cluster: l, user: l}}]\ncurrent-context: l\n' $PORT > "$DIR/kubeconfig"
for _ in $(seq 200); do curl -sf http://127.0.0.1:$PORT/healthz > /dev/null && break; sleep 0.05; done; curl -sf http://127.0.0.1:$PORT/healthz > /dev/null || { echo "the server did not start"; cat "$DIR/server.log"; exit 1; }
t0=$(date +%s.%N)
until [ "$(KUBECONFIG=$DIR/kubeconfig kubectl get nodes --no-headers 2> /dev/null | grep -c ' Ready ')" -ge "$WANT" ]; do sleep 0.5; done
echo "$WANT nodes Ready in $(echo "$(date +%s.%N) - $t0" | bc) s"
peak=0; ( while kill -0 $SP 2> /dev/null; do r=$(awk '/VmRSS/{print $2}' /proc/$SP/status); [ "$r" -gt "$peak" ] && peak=$r && echo $peak > "$DIR/peak"; sleep 0.5; done ) &
t0=$(awk '/^cpu /{print $2+$3+$4+$7+$8, $5+$6}' /proc/stat)
/usr/bin/time -f "bench client CPU user %U s, sys %S s" -o "$DIR/client" "$(dirname "$0")/bench/bench" -kubeconfig "$DIR/kubeconfig" -pods "$N" -concurrency "$C" ${BENCH_ARGS:-} -cleanup=false -node-selector type=kwok -tolerate kwok.x-k8s.io/node=fake 2> "$DIR/progress"
t1=$(awk '/^cpu /{print $2+$3+$4+$7+$8, $5+$6}' /proc/stat)
sims=0; for i in 1 2 3; do p=$(pgrep -f "name sim(-$i)? --server http://127.0.0.1:$PORT" | head -1); [ -n "$p" ] && sims=$(awk -v s=$sims '{print s + ($14 + $15) / 100}' /proc/$p/stat); done
grep 'kib: store' "$DIR/server.log" | tail -4
echo "machine busy $(echo $t0 $t1 | awk '{print ($3 - $1) / 100}') CPU-s; sims $sims CPU-s; $(cat "$DIR/client")"
io=$(awk '/syscr|syscw/{printf "%s %s ", $1, $2}' /proc/$SP/io)
echo "server $io minflt $(awk '{print $10}' /proc/$SP/stat)"
echo "server threads by system time (s): $(for t in /proc/$SP/task/*; do awk -v n="$(cat $t/comm)" '{printf "%s %.2f %.2f\n", n, $15/100, $14/100}' $t/stat; done | awk '{s[$1] += $2; u[$1] += $3; c[$1]++} END {for (k in s) printf "%s x%d sys %.1f user %.1f; ", k, c[k], s[k], u[k]}')"
cs=$(cat /proc/$SP/task/*/status 2> /dev/null | awk '/voluntary_ctxt_switches/{v += $2} END {print v}')
echo "context switches $cs, server RSS now $(awk '/VmRSS/{print $2}' /proc/$SP/status) kB, peak $(cat "$DIR/peak") kB, CPU user $(awk "{print \$14/100}" /proc/$SP/stat) s, sys $(awk "{print \$15/100}" /proc/$SP/stat) s"
