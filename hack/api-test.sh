#!/usr/bin/env bash
# Drives a running kib with kubectl: apply, get, scale, re-apply, logs, delete.
# Usage: hack/api-test.sh [kubectl] [server]
K="${1:-kubectl} -s ${2:-http://127.0.0.1:8080}"
cat > /tmp/kib-web.yaml <<Y
apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  replicas: 2
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      containers:
      - name: web
        image: nginx:alpine
        env: [{name: KIB, value: "1"}]
        resources: {limits: {cpu: "1", memory: 128Mi}}
Y
step() { echo; echo "== $*"; }
step nodes; $K get nodes
step apply; $K apply -f /tmp/kib-web.yaml
step "rollout status (60 s at most)"; $K rollout status deploy/web --timeout=60s
step "deployments and pods"; $K get deploy,pods -o wide
step "scale to 3"; $K scale deploy/web --replicas=3; sleep 2; $K get pods -l app=web
step "apply a changed template"; sed -i 's/128Mi/256Mi/' /tmp/kib-web.yaml; $K apply -f /tmp/kib-web.yaml
$K get deploy web -o jsonpath='replicas={.spec.replicas} generation={.metadata.generation} container={.spec.template.spec.containers[0]}'; echo
step "rollout status after the change"; $K rollout status deploy/web --timeout=60s; $K get pods -o wide
step "logs of one pod"; $K logs "$($K get pods -o name | head -1)" | tail -5
step delete; $K delete deploy web; sleep 2; $K get pods
