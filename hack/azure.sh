#!/usr/bin/env bash
# The million-pod benchmark on Azure, on machines sized for 22,000 pods/s:
#   - kib-cp:   the control plane (kib server), 32 vCPU
#   - kib-load: the load generator (hack/bench, client-go), 16 vCPU
#   - kib-sim:  a scale set of simulated-node agents, 2 x 8 vCPU, 5,000 nodes each
# in one resource group and virtual network, accelerated networking, SSH open to
# your current public address only. Run it from this repository, after `az login`.
#
#   hack/azure.sh up            make the group, network and machines, install kib
#   hack/azure.sh run [PODS]    start the cluster and run the benchmark (default 1000000)
#   hack/azure.sh push          copy a new build of kib and the bench to the machines
#   hack/azure.sh ssh [cp|load] a shell on a machine
#   hack/azure.sh down          delete the whole resource group (and stop paying)
#
# Settings (environment): KIB_AZ_GROUP (kib-bench), KIB_AZ_LOCATION (westeurope),
# KIB_AZ_CP_SIZE (Standard_D32as_v6), KIB_AZ_LOAD_SIZE (Standard_D16as_v6),
# KIB_AZ_SIM_SIZE (Standard_D8as_v6), KIB_AZ_SIMS (2), KIB_AZ_SIM_NODES (10000 in all),
# KIB_LOG_SYNC (buffered; fsync for the durable figure), KIB_AZ_CONCURRENCY (256).
# The subscription needs quota for the vCPUs: 32 + 16 + 2 x 8 = 64 by default, in the
# family of the sizes chosen (DASv6 here); check with `az vm list-usage -l LOCATION`.
set -euo pipefail
cd "$(dirname "$0")/.."
G=${KIB_AZ_GROUP:-kib-bench}
L=${KIB_AZ_LOCATION:-westeurope}
CP_SIZE=${KIB_AZ_CP_SIZE:-Standard_D32as_v6}
LOAD_SIZE=${KIB_AZ_LOAD_SIZE:-Standard_D16as_v6}
SIM_SIZE=${KIB_AZ_SIM_SIZE:-Standard_D8as_v6}
SIMS=${KIB_AZ_SIMS:-2}
SIM_NODES=${KIB_AZ_SIM_NODES:-10000}
SYNC=${KIB_LOG_SYNC:-buffered}
CONC=${KIB_AZ_CONCURRENCY:-256}
IMAGE=Ubuntu2404
USER_NAME=kib
OUT=$PWD/.kib/azure
KEY=$OUT/id_ed25519
SSH_OPTS=(-o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$OUT/known_hosts" -o ConnectTimeout=15 -i "$KEY")

need() { command -v "$1" > /dev/null || { echo "$0 needs $1${2:+ ($2)}" >&2; exit 2; }; }
ip_of() { az vm show -d -g "$G" -n "$1" --query "$2" -o tsv; }
on() { local host=$1; shift; ssh "${SSH_OPTS[@]}" "$USER_NAME@$host" "$@"; }
# A scale-set instance has no public address: reached through the load generator.
on_sim() { local ip=$1; shift; ssh "${SSH_OPTS[@]}" -o ProxyCommand="ssh ${SSH_OPTS[*]} -W %h:%p $USER_NAME@$LOAD_IP" "$USER_NAME@$ip" "$@"; }
put() { local host=$1; shift; scp -q "${SSH_OPTS[@]}" "$@" "$USER_NAME@$host:"; }
put_sim() { local ip=$1; shift; scp -q "${SSH_OPTS[@]}" -o ProxyCommand="ssh ${SSH_OPTS[*]} -W %h:%p $USER_NAME@$LOAD_IP" "$@" "$USER_NAME@$ip:"; }
sim_ips() { az vmss nic list -g "$G" --vmss-name kib-sim --query '[].ipConfigurations[0].privateIPAddress' -o tsv; }

build() {
  need cargo; need go
  cargo build --release --target x86_64-unknown-linux-musl -q
  (cd hack/bench && CGO_ENABLED=0 go build -o "$OUT/bench" .)
  cp target/x86_64-unknown-linux-musl/release/kib "$OUT/kib"
}

up() {
  need az "https://learn.microsoft.com/cli/azure/install-azure-cli"; need ssh; need openssl
  mkdir -p "$OUT"
  [ -f "$KEY" ] || ssh-keygen -q -t ed25519 -N '' -C kib-bench -f "$KEY"
  build
  local me; me=$(curl -fsS https://api.ipify.org)
  echo "group $G in $L; SSH allowed from $me"
  az group create -n "$G" -l "$L" -o none
  az network vnet create -g "$G" -n kib-net --address-prefixes 10.20.0.0/16 --subnet-name nodes --subnet-prefixes 10.20.0.0/24 -o none
  az network nsg create -g "$G" -n kib-nsg -o none
  az network nsg rule create -g "$G" --nsg-name kib-nsg -n ssh --priority 100 --source-address-prefixes "$me/32" --destination-port-ranges 22 --access Allow --protocol Tcp -o none
  az network vnet subnet update -g "$G" --vnet-name kib-net -n nodes --network-security-group kib-nsg -o none
  local common=(--image "$IMAGE" --admin-username "$USER_NAME" --ssh-key-values "$KEY.pub" --vnet-name kib-net --subnet nodes
    --nsg "" --accelerated-networking true --os-disk-size-gb 64 -o none)
  # The control plane at a fixed address, for its certificate.
  az vm create -g "$G" -n kib-cp --size "$CP_SIZE" --private-ip-address 10.20.0.4 --public-ip-sku Standard "${common[@]}" &
  az vm create -g "$G" -n kib-load --size "$LOAD_SIZE" --private-ip-address 10.20.0.5 --public-ip-sku Standard "${common[@]}" &
  az vmss create -g "$G" -n kib-sim --vm-sku "$SIM_SIZE" --instance-count "$SIMS" --image "$IMAGE" --admin-username "$USER_NAME" \
    --ssh-key-values "$KEY.pub" --vnet-name kib-net --subnet nodes --nsg kib-nsg --accelerated-networking true --lb "" \
    --orchestration-mode Uniform --upgrade-policy-mode Manual -o none &
  wait
  # A CA, the server's certificate for its private address, a token: all made here.
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout "$OUT/ca-key.pem" -out "$OUT/ca.pem" -days 30 -subj /CN=kib-ca -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" 2> /dev/null
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout "$OUT/server-key.pem" -out "$OUT/server.csr" -subj /CN=kib-cp 2> /dev/null
  printf 'subjectAltName=DNS:kib-cp,IP:10.20.0.4,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nauthorityKeyIdentifier=keyid\n' > "$OUT/ext"
  openssl x509 -req -in "$OUT/server.csr" -CA "$OUT/ca.pem" -CAkey "$OUT/ca-key.pem" -CAcreateserial -out "$OUT/server.pem" -days 30 -extfile "$OUT/ext" 2> /dev/null
  head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$OUT/token"
  chmod 600 "$OUT"/*key.pem "$OUT/token"
  cat > "$OUT/kubeconfig" <<K
apiVersion: v1
kind: Config
clusters: [{name: kib, cluster: {server: "https://10.20.0.4:6443", certificate-authority-data: $(base64 -w0 < "$OUT/ca.pem")}}]
users: [{name: kib, user: {token: $(cat "$OUT/token")}}]
contexts: [{name: kib, context: {cluster: kib, user: kib}}]
current-context: kib
K
  CP_IP=$(ip_of kib-cp publicIps); LOAD_IP=$(ip_of kib-load publicIps)
  put "$CP_IP" "$OUT/kib" "$OUT/server.pem" "$OUT/server-key.pem" "$OUT/token"
  put "$LOAD_IP" "$OUT/bench" "$OUT/kubeconfig" "$OUT/kib"
  for ip in $(sim_ips); do put_sim "$ip" "$OUT/kib" "$OUT/ca.pem" "$OUT/token"; done
  echo "ready: control plane $CP_IP, load $LOAD_IP, simulated-node agents $(sim_ips | tr '\n' ' ')"
  echo "next: $0 run    (and $0 down when done: the machines cost money while they exist)"
}

run() {
  local pods=${1:-1000000}
  CP_IP=$(ip_of kib-cp publicIps); LOAD_IP=$(ip_of kib-load publicIps)
  # A fresh control plane: state on the local disk, which is what the log writes to.
  on "$CP_IP" "sudo systemctl stop kib-server 2> /dev/null; sudo systemctl reset-failed kib-server 2> /dev/null; sudo rm -rf /var/lib/kib; sudo mkdir -p /var/lib/kib && sudo systemd-run --unit kib-server --collect -p LimitNOFILE=1048576 -E KIB_STORE_STATS=${KIB_STORE_STATS:-} \
    /home/$USER_NAME/kib server --dir /var/lib/kib --listen 0.0.0.0:6443 --log-sync $SYNC --tls-cert /home/$USER_NAME/server.pem \
    --tls-key /home/$USER_NAME/server-key.pem --token-file /home/$USER_NAME/token > /dev/null"
  sleep 2
  local ips; ips=($(sim_ips)); local per=$(( SIM_NODES / ${#ips[@]} )); local i=0
  for ip in "${ips[@]}"; do
    on_sim "$ip" "sudo systemctl stop kib-sim 2> /dev/null; sudo systemctl reset-failed kib-sim 2> /dev/null; sudo systemd-run --unit kib-sim --collect -p LimitNOFILE=1048576 /home/$USER_NAME/kib node --simulate --nodes $per --name sim$i \
      --workers 48 --server https://10.20.0.4:6443 --token-file /home/$USER_NAME/token --ca-file /home/$USER_NAME/ca.pem \
      --labels type=kwok --taints kwok.x-k8s.io/node=fake:NoSchedule --max-pods 1000 --port 10250 --dir /tmp/sim > /dev/null"
    i=$((i + 1))
  done
  echo "waiting for $SIM_NODES simulated nodes"
  for ip in "${ips[@]}"; do
    # Each agent says so once all its nodes are registered.
    on_sim "$ip" "for _ in \$(seq 600); do sudo journalctl -u kib-sim --no-pager | grep -q 'simulated nodes .* registered' && exit 0; sleep 1; done; echo 'agent not ready' >&2; exit 1"
  done
  sleep 15 # their first leases and statuses
  echo "running $pods pods, concurrency $CONC, log $SYNC"
  on "$LOAD_IP" "ulimit -n 1048576 2> /dev/null; /usr/bin/time -f 'client CPU user %U s, sys %S s' ./bench -kubeconfig kubeconfig -pods $pods -concurrency $CONC -cleanup=false \
    -timeout 2h -node-selector type=kwok -tolerate kwok.x-k8s.io/node=fake" | tee "$OUT/result-$pods.txt"
  on "$CP_IP" "ps -o rss=,times= -C kib | awk '{printf \"server RSS %d MiB, CPU %d s\\n\", \$1 / 1024, \$2}'; nproc" | tee -a "$OUT/result-$pods.txt"
  echo "result in $OUT/result-$pods.txt"
}

# A new build of kib and the bench on the machines that are there.
push() {
  build
  CP_IP=$(ip_of kib-cp publicIps); LOAD_IP=$(ip_of kib-load publicIps)
  on "$CP_IP" "sudo systemctl stop kib-server 2> /dev/null; true"; put "$CP_IP" "$OUT/kib"
  put "$LOAD_IP" "$OUT/bench" "$OUT/kib"
  for ip in $(sim_ips); do on_sim "$ip" "sudo systemctl stop kib-sim 2> /dev/null; true"; put_sim "$ip" "$OUT/kib"; done
  echo "pushed"
}

case "${1:-}" in
  up) up ;;
  push) push ;;
  run) run "${2:-}" ;;
  ssh) need az; h=$(ip_of "kib-${2:-cp}" publicIps); ssh "${SSH_OPTS[@]}" "$USER_NAME@$h" ;;
  down) need az; az group delete -n "$G" --yes --no-wait; echo "deleting group $G" ;;
  *) sed -n '2,22p' "$0"; exit 2 ;;
esac
