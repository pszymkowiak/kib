#!/usr/bin/env bash
# The most used Helm charts on a cluster: each installed with --wait (timed), then checked
# to work, not only to run; twice (the second time with the images cached), uninstalled
# between. One line per chart and pass in OUT (TSV: pass chart seconds result detail).
#   KUBECONFIG=... hack/helm-bench.sh OUT [chart...]
set -uo pipefail
OUT=${1:?out file}; shift
HELM=${HELM:-helm}
CHARTS=("$@")
[ ${#CHARTS[@]} -eq 0 ] && CHARTS=(argo-cd ingress-nginx kube-prometheus-stack cert-manager external-secrets keda kyverno cloudnative-pg vault headlamp)
repos() {
  $HELM repo add argo https://argoproj.github.io/argo-helm
  $HELM repo add ingress-nginx https://kubernetes.github.io/ingress-nginx
  $HELM repo add prometheus-community https://prometheus-community.github.io/helm-charts
  $HELM repo add jetstack https://charts.jetstack.io
  $HELM repo add external-secrets https://charts.external-secrets.io
  $HELM repo add kedacore https://kedacore.github.io/charts
  $HELM repo add kyverno https://kyverno.github.io/kyverno/
  $HELM repo add cnpg https://cloudnative-pg.github.io/charts
  $HELM repo add hashicorp https://helm.releases.hashicorp.com
  $HELM repo add headlamp https://kubernetes-sigs.github.io/headlamp/
  $HELM repo update
} > /dev/null 2>&1
repos
# chart -> "release repo/chart namespace extra-args"
spec() {
  case $1 in
    argo-cd) echo "argocd argo/argo-cd argocd --set configs.params.server\.insecure=true" ;;
    ingress-nginx) echo "ingress-nginx ingress-nginx/ingress-nginx ingress-nginx --set controller.service.type=NodePort --set controller.admissionWebhooks.enabled=true" ;;
    kube-prometheus-stack) echo "kps prometheus-community/kube-prometheus-stack monitoring --set nodeExporter.enabled=false --set grafana.adminPassword=bench --set kubeControllerManager.enabled=false --set kubeScheduler.enabled=false --set kubeProxy.enabled=false --set kubeEtcd.enabled=false" ;;
    cert-manager) echo "cert-manager jetstack/cert-manager cert-manager --set crds.enabled=true" ;;
    external-secrets) echo "external-secrets external-secrets/external-secrets external-secrets" ;;
    keda) echo "keda kedacore/keda keda" ;;
    kyverno) echo "kyverno kyverno/kyverno kyverno" ;;
    cloudnative-pg) echo "cnpg cnpg/cloudnative-pg cnpg-system" ;;
    vault) echo "vault hashicorp/vault vault --set server.dev.enabled=true --set injector.enabled=true" ;;
    headlamp) echo "headlamp headlamp/headlamp headlamp" ;;
  esac
}
# What shows the chart works; prints "ok detail" or "fail detail".
check() {
  case $1 in
    argo-cd)
      kubectl apply -f - > /dev/null 2>&1 <<'Y'
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata: {name: guestbook, namespace: argocd}
spec:
  project: default
  source: {repoURL: "https://github.com/argoproj/argocd-example-apps.git", targetRevision: HEAD, path: guestbook}
  destination: {server: "https://kubernetes.default.svc", namespace: guestbook}
  syncPolicy: {automated: {}, syncOptions: [CreateNamespace=true]}
Y
      for _ in $(seq 60); do
        s=$(kubectl -n argocd get application guestbook -o jsonpath='{.status.sync.status}/{.status.health.status}' 2>/dev/null)
        [ "$s" = Synced/Healthy ] && { echo "ok guestbook $s"; return; }; sleep 5
      done; echo "fail guestbook $s" ;;
    ingress-nginx)
      kubectl create ns ingtest > /dev/null 2>&1; kubectl -n ingtest create deployment echo --image=traefik/whoami:v1.10 > /dev/null 2>&1
      kubectl -n ingtest expose deployment echo --port=80 > /dev/null 2>&1; kubectl -n ingtest rollout status deploy/echo --timeout=120s > /dev/null 2>&1
      kubectl -n ingtest create ingress echo --class=nginx --rule="echo.test/*=echo:80" > /dev/null 2>&1 || { echo "fail ingress refused"; return; }
      bad=$(kubectl -n ingtest create ingress bad --class=nginx --rule="echo.test/*=echo:80" 2>&1)
      port=$(kubectl -n ingress-nginx get svc ingress-nginx-controller -o jsonpath='{.spec.ports[?(@.name=="http")].nodePort}')
      ip=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
      for _ in $(seq 30); do r=$(curl -s -m 3 -H 'Host: echo.test' "http://$ip:$port/" | grep -c Hostname); [ "$r" = 1 ] && break; sleep 2; done
      [ "$r" = 1 ] && echo "ok routed; duplicate host: $(echo "$bad" | grep -qi denied && echo refused-by-webhook || echo accepted)" || echo "fail no answer through the controller" ;;
    kube-prometheus-stack)
      for _ in $(seq 60); do
        n=$(kubectl get --raw "/api/v1/namespaces/monitoring/services/http:prometheus-operated:9090/proxy/api/v1/query?query=up" 2>/dev/null | python3 -c 'import json,sys; d=json.load(sys.stdin); r=[x for x in d["data"]["result"] if x["value"][1]=="1"]; j={x["metric"].get("job") for x in r}; print(len(r) if {"apiserver","kubelet"} <= j else 0)' 2>/dev/null)
        # The API server and the nodes (kubelet, cAdvisor, probes) among them.
        [ -n "$n" ] && [ "$n" -gt 9 ] && { echo "ok prometheus: $n targets up"; return; }; sleep 5
      done; echo "fail prometheus targets up: ${n:-none}" ;;
    cert-manager)
      printf 'apiVersion: cert-manager.io/v1\nkind: ClusterIssuer\nmetadata: {name: bench-ss}\nspec: {selfSigned: {}}\n---\napiVersion: cert-manager.io/v1\nkind: Certificate\nmetadata: {name: bench, namespace: cert-manager}\nspec: {secretName: bench, dnsNames: [bench.test], issuerRef: {name: bench-ss, kind: ClusterIssuer}}\n' | kubectl apply -f - > /dev/null 2>&1
      kubectl -n cert-manager wait --for=condition=Ready certificate/bench --timeout=120s > /dev/null 2>&1 && echo "ok certificate issued" || echo "fail certificate not issued" ;;
    external-secrets)
      printf 'apiVersion: external-secrets.io/v1\nkind: ClusterSecretStore\nmetadata: {name: fake}\nspec: {provider: {fake: {data: [{key: k, value: from-the-store}]}}}\n---\napiVersion: external-secrets.io/v1\nkind: ExternalSecret\nmetadata: {name: es, namespace: external-secrets}\nspec: {refreshInterval: 10s, secretStoreRef: {name: fake, kind: ClusterSecretStore}, target: {name: synced}, data: [{secretKey: v, remoteRef: {key: k}}]}\n' | kubectl apply -f - > /dev/null 2>&1
      for _ in $(seq 30); do v=$(kubectl -n external-secrets get secret synced -o jsonpath='{.data.v}' 2>/dev/null | base64 -d 2>/dev/null); [ "$v" = from-the-store ] && { echo "ok secret synced"; return; }; sleep 3; done; echo "fail no secret" ;;
    keda)
      kubectl create ns kedatest > /dev/null 2>&1; kubectl -n kedatest create deployment w --image=traefik/whoami:v1.10 --replicas=0 > /dev/null 2>&1
      printf 'apiVersion: keda.sh/v1alpha1\nkind: ScaledObject\nmetadata: {name: w, namespace: kedatest}\nspec: {scaleTargetRef: {name: w}, minReplicaCount: 0, triggers: [{type: cron, metadata: {timezone: UTC, start: "0 * * * *", end: "59 * * * *", desiredReplicas: "2"}}]}\n' | kubectl apply -f - > /dev/null 2>&1
      for _ in $(seq 40); do r=$(kubectl -n kedatest get deploy w -o jsonpath='{.status.readyReplicas}' 2>/dev/null); [ "${r:-0}" -ge 1 ] && { echo "ok scaled from 0 to ${r}"; return; }; sleep 3; done; echo "fail not scaled (${r:-0} ready)" ;;
    kyverno)
      # Kyverno 1.20 takes CEL policies only (ValidatingPolicy); ClusterPolicy is read-only.
      printf 'apiVersion: policies.kyverno.io/v1\nkind: ValidatingPolicy\nmetadata: {name: need-team}\nspec:\n  validationActions: [Deny]\n  matchConstraints:\n    resourceRules: [{apiGroups: [""], apiVersions: [v1], operations: [CREATE, UPDATE], resources: [pods]}]\n    namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: kytest}}\n  validations: [{expression: "has(object.metadata.labels) && '"'team'"' in object.metadata.labels", message: "a team label is required"}]\n' | kubectl apply -f - > /dev/null 2>&1
      kubectl create ns kytest > /dev/null 2>&1
      # Kyverno adds the policy's rule to its webhook once the policy is ready.
      for _ in $(seq 30); do kubectl get validatingwebhookconfiguration kyverno-resource-validating-webhook-cfg -o jsonpath='{.webhooks[*].name}' 2>/dev/null | grep -q 'vpol.validate' && break; sleep 2; done
      bad=$(kubectl -n kytest run nolabel --image=busybox:1.36 --restart=Never -- true 2>&1)
      good=$(kubectl -n kytest run withlabel --image=busybox:1.36 --restart=Never --labels=team=a -- true 2>&1)
      echo "$bad" | grep -q 'team label is required' && echo "$good" | grep -q created && echo "ok policy enforced" || echo "fail policy: $(echo "$bad" | head -1 | cut -c1-100)" ;;
    cloudnative-pg)
      printf 'apiVersion: postgresql.cnpg.io/v1\nkind: Cluster\nmetadata: {name: pg, namespace: cnpg-system}\nspec: {instances: 1, storage: {size: 1Gi}}\n' | kubectl apply -f - > /dev/null 2>&1
      for _ in $(seq 60); do s=$(kubectl -n cnpg-system get cluster pg -o jsonpath='{.status.phase}' 2>/dev/null); [ "$s" = "Cluster in healthy state" ] && break; sleep 5; done
      q=$(kubectl -n cnpg-system exec pg-1 -c postgres -- psql -tAc 'select 40+2' 2>&1 | tail -1)
      [ "$q" = 42 ] && echo "ok postgres answers" || echo "fail cluster: ${s:-none}; query: $q" ;;
    vault)
      for _ in $(seq 10); do
        out=$(kubectl -n vault exec vault-0 -- vault status -format=json 2>&1)
        s=$(echo "$out" | python3 -c 'import json,sys; d=json.load(sys.stdin); print("sealed" if d["sealed"] else "unsealed")' 2>/dev/null)
        [ "$s" = unsealed ] && break; sleep 2
      done
      [ "$s" = unsealed ] && echo "ok vault unsealed (dev)" || echo "fail vault: $(echo "$out" | tail -1 | cut -c1-120)" ;;
    headlamp)
      c=$(kubectl get --raw "/api/v1/namespaces/headlamp/services/http:headlamp:80/proxy/" 2>/dev/null | grep -c -i headlamp)
      [ "$c" -ge 1 ] && echo "ok UI served" || echo "fail UI not served" ;;
  esac
}
for pass in cold warm; do
  for c in "${CHARTS[@]}"; do
    read -r rel chart ns extra <<< "$(spec "$c")"
    t0=$(date +%s.%N)
    if $HELM install "$rel" "$chart" -n "$ns" --create-namespace $extra --wait --timeout 10m > /tmp/helm-bench-$$.log 2>&1; then
      secs=$(python3 -c "import time; print(round(time.time()-$t0,1))")
      res=$(check "$c")
    else
      secs=$(python3 -c "import time; print(round(time.time()-$t0,1))")
      res="fail install: $(grep -m1 -i error /tmp/helm-bench-$$.log | cut -c1-150)"
      # The whole of it beside OUT: helm's log, and the namespace's events (a failed hook's pod is
      # deleted with it, its events stay: where its time went, pull included).
      { cat /tmp/helm-bench-$$.log; echo "--- events in $ns"; kubectl -n "$ns" get events --sort-by=.lastTimestamp 2>&1; } > "$OUT.$pass-$c.fail.log"
    fi
    printf '%s\t%s\t%s\t%s\n' "$pass" "$c" "$secs" "$res" | tee -a "$OUT"
    # prometheus-operator 0.96 puts a status-cleanup finalizer on its Prometheus and Alertmanager,
    # and helm deletes the operator in the same pass: nothing takes the finalizer off, on
    # Kubernetes 1.37 (kind) as on kib, and the next install finds them still being deleted.
    # The custom resources go first, while the operator still runs.
    [ "$c" = kube-prometheus-stack ] && kubectl -n "$ns" delete prometheus,alertmanager --all --timeout 60s > /dev/null 2>&1
    $HELM uninstall "$rel" -n "$ns" --wait --timeout 5m > /dev/null 2>&1
    # The release's CRDs go away in the background: the next install waits until they are gone.
    for _ in $(seq 60); do
      kubectl get crd -o jsonpath='{range .items[*]}{.metadata.annotations.meta\.helm\.sh/release-name}{"\n"}{end}' 2>/dev/null | grep -qx "$rel" || break; sleep 2
    done
    kubectl delete ns ingtest kedatest guestbook kytest --ignore-not-found --wait=false > /dev/null 2>&1
  done
done
rm -f /tmp/helm-bench-$$.log
