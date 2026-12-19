#!/usr/bin/env bash
# Runs hack/bench against the current kubeconfig while sampling the memory of
# the containers whose name matches FILTER every 5 s, into OUT.mem; stops the
# run if the machine falls under 1.5 GiB available, rather than let it swap
# itself to death. Prints the bench's JSON result and the peak per container.
# Usage: hack/bench/run.sh FILTER OUT bench-args...
set -u
FILTER=$1; OUT=$2; shift 2
cd "$(dirname "$0")"
# Without the 3 simulated nodes Ready the pods would wait forever.
ready=$(kubectl get nodes -l type=kwok --no-headers 2> /dev/null | grep -c ' Ready ')
[ "$ready" -ge 3 ] || { echo "only $ready simulated nodes Ready" >&2; exit 1; }
./bench "$@" > "$OUT.json" 2> "$OUT.log" & B=$!
: > "$OUT.mem"
while kill -0 $B 2> /dev/null; do
  avail=$(awk '/MemAvailable/{print int($2/1024)}' /proc/meminfo)
  echo "$(date +%s) avail=${avail}MiB $(docker stats --no-stream --format '{{.Name}}={{.MemUsage}}' | grep -E "$FILTER" | awk '{print $1}' | tr '\n' ' ')" >> "$OUT.mem"
  if [ "$avail" -lt 1536 ]; then echo "only ${avail} MiB left: stopping the run" >> "$OUT.log"; kill $B; fi
  sleep 5
done
wait $B; echo "bench exit $?" >> "$OUT.log"
cat "$OUT.json"
# Peak per container, in MiB.
awk '{for (i = 3; i <= NF; i++) { split($i, a, "="); v = a[2]; n = v + 0; if (v ~ /GiB/) n *= 1024; if (v ~ /KiB/) n /= 1024; if (n > p[a[1]]) p[a[1]] = n } } END { for (c in p) printf "peak %s %.0f MiB\n", c, p[c] }' "$OUT.mem" | sort
awk '{sub("avail=", "", $2); v = $2 + 0; if (min == "" || v < min) min = v} END {print "lowest available " min " MiB"}' "$OUT.mem"
