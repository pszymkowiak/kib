#!/usr/bin/env bash
# kib against the packaged Kubernetes distributions, each on its own fresh Azure machine
# of the same size, measured by the same script (hack/compare/run.sh): install size and
# time, time to a Ready node, memory, CPU and processes at rest, real pods, 1,000 and 10,000
# pods on 100 kwok nodes, applications (nginx with a Service, a rolling update, PostgreSQL
# with a volume, a Job, a CronJob), at rest again after them, and density (max-pods 250).
#
#   hack/compare.sh up        make the machines (one per distribution), copy the tools
#   hack/compare.sh run [DIST...]  every measure, all machines (or those) at once; fetch
#                             the results. Needs fresh machines: at rest is measured first.
#   hack/compare.sh curve [DIST...]  10 to 100,000 pods on 1,000 kwok nodes, on every machine
#   hack/compare.sh report    docs/compare.md, the curve, the README's table
#   hack/compare.sh down      delete the resource group (and stop paying)
#
# Settings: KIB_CMP_GROUP (kib-compare), KIB_CMP_LOCATION (eastus),
# KIB_CMP_SIZE (Standard_D4as_v6), KIB_CMP_DISTS (kib k3s k0s microk8s kubeadm kind).
set -euo pipefail
cd "$(dirname "$0")/.."
G=${KIB_CMP_GROUP:-kib-compare}
L=${KIB_CMP_LOCATION:-eastus}
SIZE=${KIB_CMP_SIZE:-Standard_D4as_v6}
read -ra DISTS <<< "${KIB_CMP_DISTS:-kib k3s k0s microk8s kubeadm kind}"
OUT=$PWD/.kib/compare
KEY=$OUT/id_ed25519
SSH_OPTS=(-o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$OUT/known_hosts" -o ConnectTimeout=15 -o ServerAliveInterval=30 -i "$KEY")

ip_of() { az vm show -d -g "$G" -n "cmp-$1" --query publicIps -o tsv; }
on() { local d=$1; shift; ssh "${SSH_OPTS[@]}" "kib@$(cat "$OUT/$d.ip")" "$@"; }
put() { local d=$1; shift; scp -q "${SSH_OPTS[@]}" "$@" "kib@$(cat "$OUT/$d.ip"):"; }

build() {
  cargo build --release --target x86_64-unknown-linux-musl -q
  cp target/x86_64-unknown-linux-musl/release/kib "$OUT/kib"
  (cd hack/bench && CGO_ENABLED=0 go build -o "$OUT/bench" .)
}

up() {
  mkdir -p "$OUT"
  [ -f "$KEY" ] || ssh-keygen -q -t ed25519 -N '' -C kib-compare -f "$KEY"
  build
  local me; me=$(curl -fsS https://api.ipify.org)
  echo "group $G in $L, ${#DISTS[@]} x $SIZE; SSH from $me only"
  az group create -n "$G" -l "$L" -o none
  az network vnet create -g "$G" -n net --address-prefixes 10.30.0.0/16 --subnet-name vms --subnet-prefixes 10.30.0.0/24 -o none
  az network nsg create -g "$G" -n nsg -o none
  az network nsg rule create -g "$G" --nsg-name nsg -n ssh --priority 100 --source-address-prefixes "$me/32" \
    --destination-port-ranges 22 --access Allow --protocol Tcp -o none
  az network vnet subnet update -g "$G" --vnet-name net -n vms --network-security-group nsg -o none
  for d in "${DISTS[@]}"; do
    az vm create -g "$G" -n "cmp-$d" --size "$SIZE" --image Ubuntu2404 --admin-username kib --ssh-key-values "$KEY.pub" \
      --vnet-name net --subnet vms --nsg "" --public-ip-sku Standard --os-disk-size-gb 64 --storage-sku Premium_LRS -o none &
  done
  wait
  for d in "${DISTS[@]}"; do
    ip_of "$d" > "$OUT/$d.ip"
    for _ in $(seq 30); do on "$d" true 2> /dev/null && break; sleep 5; done
    put "$d" hack/compare/run.sh "$OUT/bench" "$OUT/kib" &
  done
  wait
  echo "ready: ${DISTS[*]}; next: $0 run (and $0 down when done)"
}

run() {
  local only=("$@"); [ ${#only[@]} -gt 0 ] || only=("${DISTS[@]}")
  for d in "${only[@]}"; do
    # set -e holds in the subshell: a run that ends in failure must still have its results fetched.
    ( rc=0; on "$d" "sudo ./run.sh $d" > "$OUT/$d.out" 2>&1 || rc=$?; echo "$d finished ($rc)"
      for f in results.txt results.txt.bench results.txt.density run.log; do
        scp -q "${SSH_OPTS[@]}" "kib@$(cat "$OUT/$d.ip"):$f" "$OUT/$d.${f#results.}" 2> /dev/null || true
      done ) &
  done
  wait
  echo "results in $OUT/<dist>.txt"
}

# The curve's sizes on every machine (or those named) at once, after run: the clusters are up.
curve() {
  local only=("$@"); [ ${#only[@]} -gt 0 ] || only=("${DISTS[@]}")
  for d in "${only[@]}"; do
    ( rc=0; on "$d" "sudo ./run.sh $d curve" > "$OUT/$d.curve.out" 2>&1 || rc=$?; echo "$d finished ($rc)"
      for f in results.txt results.txt.curve; do
        scp -q "${SSH_OPTS[@]}" "kib@$(cat "$OUT/$d.ip"):$f" "$OUT/$d.${f#results.}" 2> /dev/null || true
      done
      scp -q "${SSH_OPTS[@]}" "kib@$(cat "$OUT/$d.ip"):run.log" "$OUT/$d.curve.log" 2> /dev/null || true ) &
  done
  wait
}

# docs/compare.md, the curve, and the README's table between its compare markers.
report() {
  mkdir -p docs
  python3 hack/compare/report.py "$OUT" "${DISTS[@]}" > docs/compare.md
  python3 hack/compare/curve.py "$OUT" docs/compare-curve "${DISTS[@]}"
  python3 hack/compare/report.py --readme "$OUT" "${DISTS[@]}" > "$OUT/readme.md"
  python3 - "$OUT/readme.md" <<'P'
import re, sys
t = open(sys.argv[1]).read()
r = open("README.md").read()
block = "<!-- compare -->\n" + t + "<!-- /compare -->"
if "<!-- compare -->" in r:
    r = re.sub(r"<!-- compare -->.*?<!-- /compare -->", lambda m: block, r, flags=re.S)
else:
    r += "\n## kib against packaged Kubernetes\n\n" + block + "\n"
open("README.md", "w").write(r)
P
  echo "docs/compare.md and README.md written"
}

case "${1:-}" in
  up) up ;;
  run) shift; run "$@" ;;
  curve) shift; curve "$@" ;;
  report) report ;;
  ssh) on "$2" ;;
  down) az group delete -n "$G" --yes --no-wait; echo "deleting group $G" ;;
  *) sed -n '2,17p' "$0"; exit 2 ;;
esac
