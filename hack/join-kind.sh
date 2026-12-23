#!/usr/bin/env bash
# kib as a worker of a kubeadm cluster, the way it would join one: a kind cluster with
# Calico as its CNI (no kindnet) and kube-proxy, and a kib node in a container beside it,
# authenticated as system:node:kib-w by a client certificate of the cluster's CA (its own
# kubelet.conf), its pods' networks made by Calico's CNI plugin, Services by kube-proxy.
#   hack/join-kind.sh up | down
# Kubeconfig of the cluster: .kib/join-kubeconfig.
# KIND_IMAGE=kindest/node:v1.35.0: against that Kubernetes. The kib node must say a version no newer
# than the API server's, checked at the end. NAME and NODE: other names, beside another run.
set -euo pipefail
cd "$(dirname "$0")/.."
NAME=${NAME:-join}; NODE=${NODE:-kib-w}; CALICO=${CALICO:-v3.33.1}; OUT=$PWD/.kib/join
case "${1:-up}" in
  down)
    docker rm -f $NODE > /dev/null 2>&1 || true
    kind delete cluster --name $NAME > /dev/null 2>&1 || true
    exit 0 ;;
esac
mkdir -p "$OUT"
kind delete cluster --name $NAME > /dev/null 2>&1 || true
cat > "$OUT/kind.yaml" <<'K'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
networking:
  disableDefaultCNI: true
  podSubnet: 10.244.0.0/16
nodes:
  - role: control-plane
  - role: worker
K
kind create cluster --name $NAME --config "$OUT/kind.yaml" ${KIND_IMAGE:+--image "$KIND_IMAGE"}
cp_ip=$(docker inspect $NAME-control-plane --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
kind get kubeconfig --name $NAME | sed "s|server: https://127.0.0.1:[0-9]*|server: https://$cp_ip:6443|" > .kib/join-kubeconfig
export KUBECONFIG=$PWD/.kib/join-kubeconfig
# Calico, VXLAN where nodes are on different subnets (as the home cluster has it).
curl -sSfL "https://raw.githubusercontent.com/projectcalico/calico/$CALICO/manifests/calico.yaml" \
  | sed -e 's/value: "Always"/value: "Never"/' > "$OUT/calico.yaml"
kubectl apply -f "$OUT/calico.yaml" > /dev/null
kubectl -n kube-system set env daemonset/calico-node CALICO_IPV4POOL_VXLAN=CrossSubnet CALICO_IPV4POOL_IPIP=Never > /dev/null
kubectl -n kube-system rollout status daemonset/calico-node --timeout=300s
# The kib node's identity: CN system:node:kib-w, O system:nodes, signed by the cluster CA, as
# kubeadm join's TLS bootstrap would get it; a kubeconfig of it, as kubelet.conf.
docker cp -q $NAME-control-plane:/etc/kubernetes/pki/ca.crt "$OUT/ca.crt"
docker cp -q $NAME-control-plane:/etc/kubernetes/pki/ca.key "$OUT/ca.key"
chmod 600 "$OUT/ca.key"
printf 'keyUsage=digitalSignature\nextendedKeyUsage=clientAuth\n' > "$OUT/ext"
openssl ecparam -name prime256v1 -genkey -noout -out "$OUT/n.key" 2> /dev/null
openssl req -new -key "$OUT/n.key" -subj "/O=system:nodes/CN=system:node:$NODE" -out "$OUT/n.csr"
openssl x509 -req -in "$OUT/n.csr" -CA "$OUT/ca.crt" -CAkey "$OUT/ca.key" -CAcreateserial -days 30 -extfile "$OUT/ext" -out "$OUT/n.crt" 2> /dev/null
b64() { base64 -w0 "$1"; }
cat > "$OUT/kubelet.conf" <<K
apiVersion: v1
kind: Config
clusters: [{name: $NAME, cluster: {server: "https://$cp_ip:6443", certificate-authority-data: $(b64 "$OUT/ca.crt")}}]
users: [{name: node, user: {client-certificate-data: $(b64 "$OUT/n.crt"), client-key-data: $(b64 "$OUT/n.key")}}]
contexts: [{name: node, context: {cluster: $NAME, user: node}}]
current-context: node
K
chmod 600 "$OUT/kubelet.conf"
# The kib node image of what is built now.
cargo build --release --target x86_64-unknown-linux-musl -q
cp target/x86_64-unknown-linux-musl/release/kib hack/node/kib
docker build -q -t kib-node:dev hack/node > /dev/null
docker rm -f $NODE > /dev/null 2>&1 || true
docker run -d --name $NODE --hostname $NODE --network kind --privileged --cgroupns=private --init --tmpfs /run --tmpfs /tmp \
  -v "$OUT/kubelet.conf:/etc/kubernetes/kubelet.conf:ro" ${KIB_MANIFESTS:+-v "$KIB_MANIFESTS:/etc/kubernetes/manifests"} -e KIB_TELEMETRY=0 kib-node:dev \
  node --kubeconfig /etc/kubernetes/kubelet.conf --name $NODE --cni-conf-dir /etc/cni/net.d --cni-bin-dir /opt/cni/bin --no-proxy ${KIB_NODE_ARGS:-} > /dev/null
for _ in $(seq 120); do kubectl get node $NODE > /dev/null 2>&1 && break; sleep 1; done
kubectl -n kube-system rollout status daemonset/calico-node --timeout=300s
kubectl get nodes -o wide
# kubelet's rule (the version skew policy): never newer than the API server.
minor() { sed -E 's/^v1\.([0-9]+).*/\1/'; }
server=$(kubectl get --raw /version | python3 -c 'import json, sys; print(json.load(sys.stdin)["gitVersion"])')
node=$(kubectl get node $NODE -o jsonpath='{.status.nodeInfo.kubeletVersion}')
echo "API server $server, kib node $node"
[ "$(minor <<< "$node")" -le "$(minor <<< "$server")" ] || { echo "FAIL: the node says it is newer than its API server"; exit 1; }
