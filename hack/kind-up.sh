#!/usr/bin/env bash
# The Kubernetes side of the benchmark: kind with 3 nodes (hack/kind.yaml),
# the control plane schedulable like kib-1, kwok v0.8.0 and the 3 simulated
# nodes of hack/kwok-nodes.yaml. Kubeconfig in .kib/kind-kubeconfig.
set -euo pipefail
cd "$(dirname "$0")/.."
KWOK=https://github.com/kubernetes-sigs/kwok/releases/download/v0.8.0
kind delete cluster --name bench > /dev/null 2>&1 || true
kind create cluster --name bench --config hack/kind.yaml
# The API server at its container's address (in kubeadm's certificate), not through
# docker-proxy and the published port.
ip=$(docker inspect bench-control-plane --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
mkdir -p .kib && kind get kubeconfig --name bench | sed "s|server: https://127.0.0.1:[0-9]*|server: https://$ip:6443|" > .kib/kind-kubeconfig
export KUBECONFIG=$PWD/.kib/kind-kubeconfig
kubectl taint nodes bench-control-plane node-role.kubernetes.io/control-plane:NoSchedule-
kubectl apply -f $KWOK/kwok.yaml
# The Stages need kwok's CRDs registered first.
kubectl wait --for=condition=Established crd/stages.kwok.x-k8s.io --timeout=60s
kubectl apply -f $KWOK/stage-fast.yaml
kubectl -n kube-system rollout status deploy/kwok-controller --timeout=180s
kubectl apply -f hack/kwok-nodes.yaml
kubectl wait --for=condition=Ready node --all --timeout=120s
