#!/usr/bin/env bash
# Checkpoints for the comparison curve: hack/bench/run.sh at 10, 100, 1000 and
# 10000 pods (or SIZES), PASSES times each, against the current kubeconfig.
# Appends one CSV line per pass to OUT.csv:
#   label,pods,pass,create_s,scheduled_s,running_s,delete_s,errors,peak_mib
# where peak_mib is the highest memory of the container matching PEAK.
# Usage: hack/bench/ramp.sh LABEL FILTER PEAK OUT
set -u
LABEL=$1; FILTER=$2; PEAK=$3; OUT=$4
SIZES=${SIZES:-10 100 1000 10000}; PASSES=${PASSES:-3}
cd "$(dirname "$0")"
[ -f "$OUT.csv" ] || echo "label,pods,pass,create_s,scheduled_s,running_s,delete_s,errors,peak_mib" > "$OUT.csv"
for n in $SIZES; do
  for p in $(seq "$PASSES"); do
    r=$OUT-$LABEL-$n-$p
    ./run.sh "$FILTER" "$r" -pods "$n" -concurrency 128 -timeout 20m -node-selector type=kwok -tolerate kwok.x-k8s.io/node=fake > /dev/null
    peak=$(awk -v c="$PEAK" '{for (i = 3; i <= NF; i++) { split($i, a, "="); if (a[1] != c) continue; v = a[2]; n = v + 0; if (v ~ /GiB/) n *= 1024; if (v ~ /KiB/) n /= 1024; if (n > m) m = n } } END { printf "%.0f", m }' "$r.mem")
    python3 -c 'import json,sys; r=json.load(open(sys.argv[1])); print(",".join(str(x) for x in [sys.argv[2], r["pods"], sys.argv[3], round(r["create_seconds"],3), round(r["all_scheduled_seconds"],3), round(r["all_running_seconds"],3), round(r.get("delete_seconds",0),3), r["errors"], sys.argv[4]]))' "$r.json" "$LABEL" "$p" "$peak" >> "$OUT.csv"
    tail -1 "$OUT.csv"
  done
done
