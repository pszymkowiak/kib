#!/usr/bin/env bash
# Each chart of hack/helm-bench.sh installed once, quickly (4 min at most), and on failure
# what keeps it from working: the pods not ready, with their containers' states.
#   KUBECONFIG=... hack/helm-probe.sh OUT [chart...]
set -uo pipefail
OUT=${1:?out file}; shift
HELM=${HELM:-helm}
source <(sed -n '/^repos()/,/^repos$/p;/^spec()/,/^}/p' "$(dirname "$0")/helm-bench.sh")
CHARTS=("$@")
[ ${#CHARTS[@]} -eq 0 ] && CHARTS=(argo-cd ingress-nginx kube-prometheus-stack cert-manager external-secrets keda kyverno cloudnative-pg vault headlamp)
for c in "${CHARTS[@]}"; do
  read -r rel chart ns extra <<< "$(spec "$c")"
  t0=$(date +%s)
  if out=$($HELM install "$rel" "$chart" -n "$ns" --create-namespace $extra --wait --timeout 4m 2>&1); then
    echo "OK   $c $(( $(date +%s) - t0 ))s" >> "$OUT"
  else
    echo "FAIL $c $(( $(date +%s) - t0 ))s: $(echo "$out" | grep -i error | tr '\n' ' ' | cut -c1-300)" >> "$OUT"
    kubectl -n "$ns" get pods -o json 2>/dev/null | python3 -c '
import json,sys
for p in json.load(sys.stdin)["items"]:
    for cs in p["status"].get("containerStatuses",[])+p["status"].get("initContainerStatuses",[]):
        if not cs.get("ready") and "terminated" not in cs.get("state",{}) or cs.get("state",{}).get("terminated",{}).get("exitCode",0)!=0:
            print("     ", p["metadata"]["name"], cs["name"], json.dumps(cs.get("state"))[:250])' >> "$OUT"
  fi
done
