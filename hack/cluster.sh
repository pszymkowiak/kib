#!/usr/bin/env bash
# A kib cluster of N nodes in Docker, the way kind makes a Kubernetes one:
# each node is a privileged container; node 1 runs the control plane too.
# TLS with a CA of its own and a bearer token; a kubeconfig in .kib/kubeconfig.
# `sim N` adds N simulated nodes (like kwok's: label type=kwok, taint
# kwok.x-k8s.io/node=fake:NoSchedule, a million pods each), one per container.
# KIB_SERVERS=3: the first three nodes are all control planes sharing the state by Raft
# (docs/ha.md); the leader runs the controllers, the others pass writes on to it.
# The nodes join with a join key (docs/join-keys.md) and are held to what a node may do;
# KIB_JOIN=token gives them the administrator's token instead, as before 0.5.68.
# KIB_NODE_ARGS: more flags for every node (--insecure-registries r:5000...).
# Usage: hack/cluster.sh up [N] | sim [N] | down
set -euo pipefail
cd "$(dirname "$0")/.."
N=${2:-3}; NET=kib; OUT=$PWD/.kib; PORT=${KIB_PORT:-16443}
# A fixed network, so the server's certificate can name its address and clients on this
# host reach it directly: through the published port every byte goes through docker-proxy.
SUBNET=${KIB_SUBNET:-172.29.0}
down() {
  # Only this script's (kib.cluster=1): `kib cluster create NAME` labels its own with its name.
  for c in $(docker ps -aq --filter label=kib.cluster=1); do docker rm -f "$c" > /dev/null; done
  docker volume ls -q --filter label=kib.cluster=1 | xargs -r docker volume rm > /dev/null
  # Volumes of older runs had no label: `docker volume create` keeps such a one as it is.
  docker volume ls -q | grep -E '^kib-[0-9]+$' | xargs -r docker volume rm > /dev/null 2>&1 || true
  docker network rm $NET > /dev/null 2>&1 || true
}
case "${1:-up}" in
  down) down; exit 0 ;;
  sim)
    nodes=($(docker ps --filter label=kib.cluster=1 --format '{{.Names}}' | sort))
    if [ -n "${KIB_SIM_NODES:-}" ]; then
      # One agent for KIB_SIM_NODES nodes sim-00000..., on the second container, as kwok.
      c=${nodes[1]:-${nodes[0]}}
      docker exec -d "$c" sh -c "exec kib node --simulate --nodes $KIB_SIM_NODES --name sim --workers 48 --server https://kib-1:6443 --token-file /etc/kib/token --ca-file /etc/kib/ca.pem \
        --labels type=kwok --taints kwok.x-k8s.io/node=fake:NoSchedule --max-pods 1000 --port 10251 --dir /tmp/sim > /tmp/sim.log 2>&1"
      export KUBECONFIG=$OUT/kubeconfig
      for _ in $(seq 300); do [ "$(kubectl get nodes -l type=kwok --no-headers 2> /dev/null | grep -c ' Ready ')" -ge "$KIB_SIM_NODES" ] && break; sleep 1; done
      kubectl get nodes -l type=kwok --no-headers | awk '{print $2}' | sort | uniq -c
      exit 0
    fi
    for i in $(seq 1 "$N"); do
      c=${nodes[$(( (i - 1) % ${#nodes[@]} ))]}
      docker exec -d "$c" sh -c "exec kib node --simulate --name sim-$i --server https://kib-1:6443 --token-file /etc/kib/token --ca-file /etc/kib/ca.pem \
        --labels type=kwok --taints kwok.x-k8s.io/node=fake:NoSchedule --max-pods 1000000 --port $((10250 + i)) --dir /tmp/sim-$i > /tmp/sim-$i.log 2>&1"
    done
    export KUBECONFIG=$OUT/kubeconfig
    for _ in $(seq 100); do [ "$(kubectl get nodes -l type=kwok --no-headers 2> /dev/null | grep -c ' Ready ')" = "$N" ] && break; sleep 0.2; done
    kubectl get nodes
    exit 0 ;;
  up) ;;
  *) echo "usage: $0 up [N] | sim [N] | down"; exit 2 ;;
esac
down
cargo build --release --target x86_64-unknown-linux-musl -q
cp "${CARGO_TARGET_DIR:-target}/x86_64-unknown-linux-musl/release/kib" hack/node/kib
docker build -q -t kib-node:dev hack/node > /dev/null
mkdir -p "$OUT"
if [ ! -f "$OUT/ca.pem" ]; then
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout "$OUT/ca-key.pem" -out "$OUT/ca.pem" -days 3650 -subj /CN=kib-ca -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" 2> /dev/null
  head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$OUT/token"
fi
[ -f "$OUT/join-key" ] || echo "$(openssl rand -hex 3).$(openssl rand -hex 8)" > "$OUT/join-key"
# The server's certificate, for its names and both of its addresses.
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout "$OUT/server-key.pem" -out "$OUT/server.csr" -subj /CN=kib-1 2> /dev/null
SERVERS=${KIB_SERVERS:-1}
alt=""
for i in $(seq 1 "$N"); do alt="$alt,DNS:kib-$i,IP:$SUBNET.$((i + 1))"; done
printf 'subjectAltName=DNS:localhost,DNS:kubernetes,DNS:kubernetes.default,DNS:kubernetes.default.svc,DNS:kubernetes.default.svc.cluster.local,IP:127.0.0.1,IP:10.96.0.1%s\nbasicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nauthorityKeyIdentifier=keyid\n' "$alt" > "$OUT/ext"
# One service account key for every server (each takes the tokens of the others).
[ -f "$OUT/sa.key" ] || openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 2> /dev/null | openssl pkcs8 -topk8 -nocrypt -outform DER -out "$OUT/sa.key"
openssl x509 -req -in "$OUT/server.csr" -CA "$OUT/ca.pem" -CAkey "$OUT/ca-key.pem" -CAcreateserial -out "$OUT/server.pem" -days 3650 -extfile "$OUT/ext" 2> /dev/null
chmod 600 "$OUT"/*key.pem "$OUT/token" "$OUT/sa.key" "$OUT/join-key"
docker network create --label kib.cluster=1 --subnet $SUBNET.0/24 $NET > /dev/null
for i in $(seq 1 "$N"); do docker volume create --label kib.cluster=1 kib-$i > /dev/null; done
common=(-d -e KIB_STORE_STATS=${KIB_STORE_STATS:-} --label kib.cluster=1 --network $NET --privileged --cgroupns=private --init --tmpfs /run --tmpfs /tmp -v "$OUT:/etc/kib:ro")
tls=(--token-file /etc/kib/token --ca-file /etc/kib/ca.pem)
signer=(--cluster-signing-cert-file /etc/kib/ca.pem --cluster-signing-key-file /etc/kib/ca-key.pem)
raft=()
servers=https://kib-1:6443
if [ "$SERVERS" -gt 1 ]; then
  servers=$(for i in $(seq 1 "$SERVERS"); do printf 'https://kib-%s:6443,' "$i"; done); servers=${servers%,}
  peers=$(for i in $(seq 1 "$SERVERS"); do printf '%s=kib-%s:6443,' "$i" "$i"; done)
  raft=(--raft-peers "${peers%,}" --service-account-key-file /etc/kib/sa.key --control-plane-size "$SERVERS" --repair-after "${KIB_REPAIR_AFTER:-5m}")
fi
join=(--join-key-file /etc/kib/join-key --ca-file /etc/kib/ca.pem)
[ "${KIB_JOIN:-key}" = token ] && join=("${tls[@]}")
for i in $(seq 1 "$N"); do
  publish=(); [ "$i" = 1 ] && publish=(-p 127.0.0.1:$PORT:6443)
  if [ "$i" -le "$SERVERS" ]; then
    # A replicated server that loses the lead exits to start over from the committed state:
    # Docker starts it again.
    id=(); [ "$SERVERS" -gt 1 ] && id=(--raft-id "$i") && publish+=(--restart on-failure)
    docker run "${common[@]}" --name kib-$i --hostname kib-$i --ip $SUBNET.$((i + 1)) -v kib-$i:/var/lib/kib "${publish[@]}" kib-node:dev \
      serve --listen 0.0.0.0:6443 --log-sync ${KIB_LOG_SYNC:-fsync} --tls-cert /etc/kib/server.pem --tls-key /etc/kib/server-key.pem "${tls[@]}" "${signer[@]}" "${raft[@]}" "${id[@]}" \
      --name kib-$i --labels node-role.kubernetes.io/control-plane= ${KIB_NODE_ARGS:-} > /dev/null
  else
    if [ "$i" = $((SERVERS + 1)) ]; then
      # The servers answer: the key the nodes to come join with.
      for _ in $(seq 100); do
        docker exec kib-1 sh -c 'kib token create "$(cat /etc/kib/join-key)" --ttl 0 --description hack/cluster.sh --server https://kib-1:6443 --token-file /etc/kib/token --ca-file /etc/kib/ca.pem' > /dev/null 2>&1 && break
        sleep 0.2
      done
    fi
    # With replicated servers, the other nodes may be promoted to the control plane.
    promote=()
    if [ "$SERVERS" -gt 1 ]; then
      promote=(--control-plane-args "--listen 0.0.0.0:6443 --dir /var/lib/kib/server --log-sync ${KIB_LOG_SYNC:-fsync} --tls-cert /etc/kib/server.pem --tls-key /etc/kib/server-key.pem ${tls[*]} ${signer[*]} --service-account-key-file /etc/kib/sa.key --control-plane-size $SERVERS --repair-after ${KIB_REPAIR_AFTER:-5m}")
    fi
    docker run "${common[@]}" --name kib-$i --hostname kib-$i --ip $SUBNET.$((i + 1)) -v kib-$i:/var/lib/kib kib-node:dev \
      node --server "$servers" "${join[@]}" --name kib-$i "${promote[@]}" ${KIB_NODE_ARGS:-} > /dev/null
  fi
done
cat > "$OUT/kubeconfig" <<K
apiVersion: v1
kind: Config
clusters: [{name: kib, cluster: {server: "https://$SUBNET.2:6443", certificate-authority-data: $(base64 -w0 < "$OUT/ca.pem")}}]
users: [{name: kib, user: {token: $(cat "$OUT/token")}}]
contexts: [{name: kib, context: {cluster: kib, user: kib}}]
current-context: kib
K
chmod 600 "$OUT/kubeconfig"
export KUBECONFIG=$OUT/kubeconfig
for _ in $(seq 100); do [ "$(kubectl get nodes --no-headers 2> /dev/null | grep -c ' Ready ')" = "$N" ] && break; sleep 0.2; done
# A node does not call itself a candidate for the control plane: the administrator does.
[ "$SERVERS" -gt 1 ] && for i in $(seq $((SERVERS + 1)) "$N"); do kubectl label node "kib-$i" node-role.kubernetes.io/control-plane-candidate= > /dev/null; done
kubectl get nodes -o wide
echo "export KUBECONFIG=$OUT/kubeconfig"
