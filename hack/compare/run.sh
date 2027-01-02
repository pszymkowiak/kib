#!/usr/bin/env bash
# One distribution of Kubernetes, installed and measured on a fresh Ubuntu 24.04 machine,
# the same way for each: run as root, from a directory holding `bench` (hack/bench) and,
# for kib, `kib`.
#
#   sudo ./run.sh kib|k3s|k0s|microk8s|kubeadm|kind
#
#   sudo ./run.sh DIST curve|density|tuned|resume   (see below; on a cluster that is up)
#
# Writes results.txt (`key value` lines) and run.log here. Every step is timed and marked
# ok or failed, a failed one with its reason (NAME_error); a failed step does not stop the
# run, unless the cluster did not come up (install, start, API, node Ready): then `aborted`
# names the step and nothing after it is run, so that no figure is taken from a cluster
# that is not there.
set -uo pipefail
cd "$(dirname "$0")" || exit 1
DIST=$1
OUT=$PWD/results.txt
LOG=$PWD/run.log
KC=$PWD/kubeconfig
export KUBECONFIG=$KC PATH=$PWD:/usr/local/bin:$PATH DEBIAN_FRONTEND=noninteractive
[ -n "${2:-}" ] || { : > "$OUT"; : > "$LOG"; }
K8S_MINOR=v1.37
# KIB_CMP_PODS=N: a short run, for a machine lent for an hour (.github/workflows/benchmark.yml):
# N real pods and what they cost, the applications, at rest again; no kwok nodes.
PODS=${KIB_CMP_PODS:-}

put() { echo "$1 $2" | tee -a "$OUT"; }
now() { date +%s.%N; }
# The cgroups (v2) that hold everything the distribution runs, its pods included, and nothing
# else: its services, and where its kubelet (or kib) puts the containers. Measuring what is in
# them, rather than the machine's totals, keeps out the measuring tools (bench, kubectl and
# kwok, in the ssh session's and kwok's own cgroups) and the rest of Ubuntu (snapd's refreshes,
# unattended-upgrades...), whose noise is larger than kib.
dist_cgroups() {
  local pats c p
  case $DIST in
    kib) pats=(system.slice/kib.service 'kib-*') ;;
    k3s) pats=(system.slice/k3s.service kubepods kubepods.slice) ;;
    k0s) pats=(system.slice/k0scontroller.service kubepods kubepods.slice) ;;
    microk8s) pats=('system.slice/snap.microk8s.*.service' kubepods kubepods.slice) ;;
    kubeadm) pats=(system.slice/kubelet.service system.slice/containerd.service kubepods kubepods.slice) ;;
    # The node is a Docker container: its scope holds the node's systemd, kubelet, containerd and pods.
    kind) pats=(system.slice/docker.service system.slice/containerd.service 'system.slice/docker-*.scope') ;;
  esac
  for p in "${pats[@]}"; do for c in /sys/fs/cgroup/$p; do [ -d "$c" ] && echo "$c"; done; done
}
# Every process in those cgroups, nested ones included.
dist_pids() { dist_cgroups | while read -r c; do find "$c" -name cgroup.procs -exec cat {} + 2> /dev/null; done | sort -un; }
# The sum of a field of smaps_rollup (Pss_Anon: by default, Pss:) over the distribution's
# processes, in MiB: proportional set size, so a page shared by several of them counts once.
dist_pss() {
  local f=${1:-Pss_Anon:}
  dist_pids | while read -r p; do awk -v f="$f" '$1==f{print $2}' "/proc/$p/smaps_rollup" 2> /dev/null; done |
    awk '{s+=$1} END{printf "%d", s/1024}'
}
# The anonymous memory the kernel charged to those cgroups (memory.stat), in MiB; empty when
# a cgroup has no memory accounting, so that nothing is mistaken for a measurement.
dist_cg_anon() {
  local c s=0 a n=0
  while read -r c; do n=$(( n + 1 ))
    a=$(awk '$1=="anon"{print $2}' "$c/memory.stat" 2> /dev/null); [ -n "$a" ] || return 0
    s=$(( s + a ))
  done < <(dist_cgroups)
  if [ $n -gt 0 ]; then echo $(( s / 1048576 )); fi
}
# CPU time of those cgroups, in microseconds (cpu.stat is there with or without the cpu controller).
dist_cpu_usec() {
  local c s=0 u
  while read -r c; do u=$(awk '$1=="usage_usec"{print $2}' "$c/cpu.stat" 2> /dev/null); s=$(( s + ${u:-0} )); done < <(dist_cgroups)
  echo $s
}
# CPU time the whole machine spent busy, in seconds (all cores, from /proc/stat).
cpu_busy() { awk '/^cpu /{printf "%.2f", ($2+$3+$4+$7+$8) / 100}' /proc/stat; }
disk_used() { df -m --output=used / | tail -1 | tr -d ' '; }
# step NAME CMD...: run CMD, record NAME_s (seconds) and NAME (ok|failed); when it fails,
# NAME_error: the last error line of its output (and the line after it), as its reason.
step() {
  local name=$1; shift; local t0 n0 rc; t0=$(now); n0=$(wc -l < "$LOG")
  echo "== $name: $*" >> "$LOG"
  "$@" >> "$LOG" 2>&1; rc=$?
  if [ $rc = 0 ]; then put "$name" ok; else
    put "$name" failed
    put "${name}_error" "$(tail -n +$(( n0 + 2 )) "$LOG" | grep -v '^[a-z0-9_]* [-0-9.]*$' | awk 'NF' |
      awk 'tolower($0) ~ /error|fail|panic|refused|timed out|not found|denied|no such/ {m=NR} {l[NR]=$0} END{if (!m) m=NR; s=l[m]; if (m<NR) s=s " " l[m+1]; print s}' |
      tr -s ' \t' ' ' | cut -c1-300)"
  fi
  put "${name}_s" "$(echo "$(now) - $t0" | bc | xargs printf '%.2f')"
  return $rc
}
# The cluster did not come up: what follows would only fail, and its figures mean nothing.
abort() { put aborted "$1"; echo "aborted: $1 failed, nothing after it was run" >> "$LOG"; exit 1; }
# While CMD runs: the highest anonymous memory of the distribution's cgroups above the start
# (PEAK_NAME_peak_mib, sampled every second), and the CPU time the whole machine spent busy
# (PEAK_NAME_cpu_s: the client and kwok included, the same for every distribution; a pod's
# cgroup takes its CPU time away when it is removed, so the cgroups' own would undercount
# the distributions whose pods are not under one parent, kib's). Recorded only when CMD succeeds.
peak() {
  local f before c0; before=$(dist_cg_anon); c0=$(cpu_busy); f=$(mktemp)
  (while :; do dist_cg_anon >> "$f"; sleep 1; done) & local p=$!
  "$@"; local rc=$?; kill $p 2> /dev/null; wait $p 2> /dev/null
  if [ $rc = 0 ]; then
    [ -n "$before" ] && [ -s "$f" ] && put "${PEAK_NAME}_peak_mib" $(( $(sort -n "$f" | tail -1) - before ))
    put "${PEAK_NAME}_cpu_s" "$(echo "$(cpu_busy) - $c0" | bc)"
  fi
  rm -f "$f"; return $rc
}
# The distribution at rest, figures named PREFIX_*: its processes' anonymous memory and
# proportional set size, their number, the CPU its cgroups use over 60 s, which processes
# hold the memory, and the processes started since the baseline that are outside its cgroups
# (Ubuntu's own, as a check that nothing of the distribution was missed).
rest_measure() {
  local P=$1 pids u0
  sync; echo 3 > /proc/sys/vm/drop_caches; sleep 5
  pids=$(dist_pids); [ -n "$pids" ] || { echo "no process in the cgroups of $DIST: $(dist_cgroups | xargs)"; return 1; }
  echo "cgroups: $(dist_cgroups | xargs)"
  put "${P}_anon_mib" "$(dist_pss Pss_Anon:)"
  put "${P}_pss_mib" "$(dist_pss Pss:)"
  put "${P}_cg_anon_mib" "$(dist_cg_anon)"
  put "${P}_procs" "$(echo "$pids" | wc -l)"
  u0=$(dist_cpu_usec); sleep 60
  put "${P}_cpu_pct" "$(echo "($(dist_cpu_usec) - $u0) / 600000" | bc -l | xargs printf '%.2f')"
  # Anonymous MiB by command name (and how many processes), largest first.
  put "${P}_by_proc" "$(for p in $(dist_pids); do
      a=$(awk '$1=="Pss_Anon:"{print $2}' "/proc/$p/smaps_rollup" 2> /dev/null); [ -n "$a" ] && echo "$(cat "/proc/$p/comm") $a"
    done | awk '{m[$1]+=$2; n[$1]++} END{for (c in m) printf "%d %s(%d)\n", m[c]/1024, c, n[c]}' | sort -rn | head -15 | awk '{printf "%s:%s ", $2, $1}')"
  put "${P}_outside" "$(for p in /proc/[0-9]*; do p=${p#/proc/}; [ "$p" -gt "$BASE_PID" ] || continue
      grep -q "^$p\$" <<< "$pids" && continue; grep -q 'user.slice\|kwok.service' "/proc/$p/cgroup" 2> /dev/null && continue
      cat "/proc/$p/comm" 2> /dev/null; done | sort | uniq -c | awk '{printf "%s(%d) ", $2, $1}')"
}
retry() { local n=$1; shift; for _ in $(seq "$n"); do "$@" 2> /dev/null && return 0; sleep 2; done; return 1; }

kubectl_bin() {
  [ -x /usr/local/bin/kubectl ] && return
  curl -fsSLo /usr/local/bin/kubectl "https://dl.k8s.io/release/$(curl -fsSL https://dl.k8s.io/release/stable.txt)/bin/linux/amd64/kubectl"
  chmod +x /usr/local/bin/kubectl
}

# ---- install and start, until the API answers ----

install_kib() {
  apt-get install -yq crun iproute2 iptables > /dev/null
  install -m 755 kib /usr/local/bin/kib
  mkdir -p /etc/kib /var/lib/kib
  # A CA, and the server's certificate it signs (a self-signed leaf is refused as a CA).
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 30 -subj /CN=kib-ca -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -keyout /etc/kib/ca-key.pem -out /etc/kib/ca.pem 2> /dev/null
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj /CN=kib -keyout /etc/kib/key.pem -out /etc/kib/csr 2> /dev/null
  printf 'subjectAltName=IP:127.0.0.1,IP:10.96.0.1,DNS:localhost,DNS:kubernetes.default.svc\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n' > /etc/kib/ext
  openssl x509 -req -in /etc/kib/csr -CA /etc/kib/ca.pem -CAkey /etc/kib/ca-key.pem -CAcreateserial -days 30 \
    -extfile /etc/kib/ext -out /etc/kib/cert.pem 2> /dev/null
  head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > /etc/kib/token
}
start_kib() {
  systemd-run --unit kib -E KIB_AUTO_UPDATE=0 -p LimitNOFILE=1048576 /usr/local/bin/kib serve --dir /var/lib/kib --listen 127.0.0.1:6443 \
    --tls-cert /etc/kib/cert.pem --tls-key /etc/kib/key.pem --token-file /etc/kib/token --ca-file /etc/kib/ca.pem
  cat > "$KC" <<K
apiVersion: v1
kind: Config
clusters: [{name: kib, cluster: {server: "https://127.0.0.1:6443", certificate-authority-data: $(base64 -w0 < /etc/kib/ca.pem)}}]
users: [{name: kib, user: {token: $(cat /etc/kib/token)}}]
contexts: [{name: kib, context: {cluster: kib, user: kib}}]
current-context: kib
K
}

install_k3s() { curl -fsSL https://get.k3s.io -o k3s-install.sh && INSTALL_K3S_SKIP_START=true sh k3s-install.sh; }
start_k3s() { systemctl start k3s && retry 60 test -s /etc/rancher/k3s/k3s.yaml && cp /etc/rancher/k3s/k3s.yaml "$KC"; }

install_k0s() { curl -fsSL https://get.k0s.sh | sh && k0s install controller --single; }
start_k0s() { k0s start && retry 90 sh -c "k0s kubeconfig admin > '$KC' 2> /dev/null"; }

# A fresh Ubuntu image is still seeding snapd, and often refreshing snapd itself ("Waiting
# for automatic snapd restart"), when the machine comes up; a download from the snap store
# can also break off (the first run's failed after 38 minutes with an EOF). So: wait for the
# seeding, hold automatic refreshes for the length of the run (a refresh of microk8s in the
# middle of a measure would restart it), and try the install up to 4 times.
install_microk8s() {
  snap wait system seed.loaded || return 1
  snap refresh --hold=48h > /dev/null 2>&1 || echo "snap refresh --hold not supported: automatic refreshes stay on"
  local i
  for i in 1 2 3 4; do
    timeout 1200 snap install microk8s --classic && break
    echo "snap install microk8s: attempt $i of 4 failed (exit $?)"
    snap abort --last=install > /dev/null 2>&1; snap changes | tail -5
    [ $i = 4 ] && return 1
    sleep 60; snap wait system seed.loaded
  done
  microk8s stop
}
# Started again right after its install stopped it, its containerd sometimes fails once.
start_microk8s() { { microk8s start || { sleep 3; microk8s start; }; } && microk8s status --wait-ready > /dev/null && microk8s config > "$KC"; }

install_kubeadm() {
  apt-get install -yq containerd > /dev/null
  mkdir -p /etc/containerd && containerd config default > /etc/containerd/config.toml
  sed -i 's/SystemdCgroup = false/SystemdCgroup = true/' /etc/containerd/config.toml && systemctl restart containerd
  modprobe overlay; modprobe br_netfilter
  sysctl -q -w net.bridge.bridge-nf-call-iptables=1 net.ipv4.ip_forward=1
  mkdir -p /etc/apt/keyrings
  curl -fsSL "https://pkgs.k8s.io/core:/stable:/$K8S_MINOR/deb/Release.key" | gpg --dearmor --yes -o /etc/apt/keyrings/kubernetes.gpg
  echo "deb [signed-by=/etc/apt/keyrings/kubernetes.gpg] https://pkgs.k8s.io/core:/stable:/$K8S_MINOR/deb/ /" > /etc/apt/sources.list.d/kubernetes.list
  apt-get update -q > /dev/null && apt-get install -yq kubelet kubeadm > /dev/null
  kubeadm config images pull > /dev/null
}
start_kubeadm() {
  kubeadm init --pod-network-cidr=10.244.0.0/16 > /dev/null && cp /etc/kubernetes/admin.conf "$KC" &&
    kubectl taint nodes --all node-role.kubernetes.io/control-plane- &&
    kubectl apply -f https://github.com/flannel-io/flannel/releases/latest/download/kube-flannel.yml
}

install_kind() {
  apt-get install -yq docker.io > /dev/null
  curl -fsSLo /usr/local/bin/kind https://github.com/kubernetes-sigs/kind/releases/latest/download/kind-linux-amd64 && chmod +x /usr/local/bin/kind
  docker pull -q "$(kind version | awk '{print "kindest/node:" $2}')" > /dev/null 2>&1 || true
}
start_kind() { kind create cluster --wait 0s && kind get kubeconfig > "$KC"; }

# max-pods 250 on the one node, the way each distribution takes kubelet settings.
maxpods_kib() {
  systemctl stop kib && systemctl reset-failed kib 2> /dev/null
  systemd-run --unit kib -E KIB_AUTO_UPDATE=0 -p LimitNOFILE=1048576 /usr/local/bin/kib serve --dir /var/lib/kib --listen 127.0.0.1:6443 \
    --tls-cert /etc/kib/cert.pem --tls-key /etc/kib/key.pem --token-file /etc/kib/token --ca-file /etc/kib/ca.pem --max-pods 250
}
# Each idempotent: `run.sh DIST density` may follow a run that set it already.
maxpods_k3s() {
  mkdir -p /etc/rancher/k3s && { grep -q max-pods=250 /etc/rancher/k3s/config.yaml 2> /dev/null ||
    echo 'kubelet-arg: ["max-pods=250"]' >> /etc/rancher/k3s/config.yaml; } && systemctl restart k3s
}
maxpods_k0s() {
  { grep -q max-pods=250 /etc/systemd/system/k0scontroller.service ||
    sed -i 's|controller --single=true|controller --single=true --kubelet-extra-args=--max-pods=250|' /etc/systemd/system/k0scontroller.service; } &&
    systemctl daemon-reload && systemctl restart k0scontroller
}
maxpods_microk8s() {
  { grep -q -- --max-pods=250 /var/snap/microk8s/current/args/kubelet || echo '--max-pods=250' >> /var/snap/microk8s/current/args/kubelet; } &&
    snap restart microk8s.daemon-kubelite
}
maxpods_kubeadm() { sed -i '/^maxPods:/d' /var/lib/kubelet/config.yaml && echo 'maxPods: 250' >> /var/lib/kubelet/config.yaml && systemctl restart kubelet; }
maxpods_kind() {
  docker exec kind-control-plane sh -c "sed -i '/^maxPods:/d' /var/lib/kubelet/config.yaml && echo 'maxPods: 250' >> /var/lib/kubelet/config.yaml && systemctl restart kubelet"
}

# The distribution's own version (its command's), and the API server's gitVersion.
dist_version() {
  case $DIST in
    kib) kib --version | awk '{print $2}' ;;
    k3s) k3s --version | awk 'NR==1{print $3}' ;;
    k0s) k0s version ;;
    microk8s) snap list microk8s | awk 'NR==2{print $2 " (snap revision " $3 ", " $4 ")"}' ;;
    kubeadm) kubeadm version -o short ;;
    kind) kind version | awk '{print $2}' ;;
  esac
}
server_version() { kubectl get --raw /version | python3 -c 'import json, sys; print(json.load(sys.stdin)["gitVersion"])'; }

api_up() { retry 150 kubectl get --raw /readyz; }
node_ready() { retry 150 sh -c 'kubectl get nodes --no-headers 2> /dev/null | grep -q .' && kubectl wait --for=condition=Ready node --all --timeout=300s; }
sa_ready() { retry 150 kubectl get serviceaccount default -n default; }

# A default StorageClass where the distribution has none (kubeadm, k0s; microk8s's addon).
storage() {
  grep -q true <<< "$(kubectl get storageclass -o jsonpath='{.items[*].metadata.annotations.storageclass\.kubernetes\.io/is-default-class}')" && return
  if [ "$DIST" = microk8s ]; then microk8s enable hostpath-storage; return; fi
  kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/master/deploy/local-path-storage.yaml &&
    kubectl patch storageclass local-path -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'
}

# ---- workloads ----

real_pods() { ./bench -pods "${PODS:-80}" -concurrency 16 -timeout 10m | tee -a "$OUT.bench" && ! grep -q '"timed_out":true' "$OUT.bench"; }

KWOK_NODES=100
kwok_up() {
  local r=https://github.com/kubernetes-sigs/kwok/releases/latest/download
  curl -fsSLo /usr/local/bin/kwok $r/kwok-linux-amd64 && chmod +x /usr/local/bin/kwok
  # How fake nodes become Ready and fake pods Running: kwok's "fast" stages.
  curl -fsSLo /etc/kwok-stages.yaml $r/stage-fast.yaml
  systemctl stop kwok 2> /dev/null; systemctl reset-failed kwok 2> /dev/null
  # Nodes of an earlier kwok_up go first: the run's 100 (kwok-001...) left there made 1,100
  # Ready for the curve's wait for 1,000, which failed on every machine of the first run.
  kubectl delete nodes -l type=kwok --wait=true --timeout=5m > /dev/null 2>&1
  systemd-run --unit kwok -E KUBECONFIG="$KC" /usr/local/bin/kwok --kubeconfig "$KC" --config /etc/kwok-stages.yaml --manage-all-nodes=false \
    --manage-nodes-with-annotation-selector=kwok.x-k8s.io/node=fake --manage-nodes-with-label-selector= \
    --cidr=10.0.0.1/16 --node-ip=10.0.0.1 --node-lease-duration-seconds=40
  for i in $(seq -w 1 $KWOK_NODES); do cat <<N
---
apiVersion: v1
kind: Node
metadata:
  name: kwok-$i
  annotations: {node.alpha.kubernetes.io/ttl: "0", kwok.x-k8s.io/node: fake}
  labels: {type: kwok, kubernetes.io/hostname: kwok-$i, kubernetes.io/os: linux, kubernetes.io/arch: amd64}
spec:
  taints: [{key: kwok.x-k8s.io/node, value: fake, effect: NoSchedule}]
status:
  allocatable: {cpu: "32", memory: 256Gi, pods: "150"}
  capacity: {cpu: "32", memory: 256Gi, pods: "150"}
N
  done | kubectl apply -f - > /dev/null || return 1
  # Ready within a second per 2 nodes, 3 minutes at least; the count is logged either way.
  local ready=0 end=$(( $(date +%s) + (KWOK_NODES / 2 > 180 ? KWOK_NODES / 2 : 180) ))
  while [ "$(date +%s)" -lt $end ]; do
    ready=$(kubectl get nodes -l type=kwok --no-headers 2> /dev/null | grep -c ' Ready')
    [ "$ready" -eq $KWOK_NODES ] && break; sleep 5
  done
  echo "kwok nodes Ready: $ready of $KWOK_NODES"
  [ "$ready" -eq $KWOK_NODES ] || { echo "error: only $ready of $KWOK_NODES kwok nodes Ready"; return 1; }
}
kwok_ready() { kubectl get nodes -l type=kwok --no-headers 2> /dev/null | grep -c ' Ready'; }
kwok_pods() { ./bench -pods "$1" -concurrency 64 -timeout "${BENCH_TIMEOUT:-20m}" -node-selector type=kwok -tolerate kwok.x-k8s.io/node=fake | tee -a "$OUT.bench"; }

apps() {
  kubectl apply -f - <<'Y'
apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  replicas: 3
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      containers:
      - name: web
        image: nginx:1.27-alpine
        ports: [{containerPort: 80}]
        readinessProbe: {httpGet: {path: /, port: 80}, periodSeconds: 2}
---
apiVersion: v1
kind: Service
metadata: {name: web}
spec:
  selector: {app: web}
  ports: [{port: 80, targetPort: 80}]
Y
}
web_ready() { kubectl rollout status deploy/web --timeout=300s; }
# A client pod reaches the Service by its address, then by its DNS name.
curl_pod() {
  local name=$1 url=$2
  kubectl run "$name" --image=curlimages/curl:8.11.1 --restart=Never --command -- curl -fsS -m 10 -o /dev/null "$url" &&
    kubectl wait --for=jsonpath='{.status.phase}'=Succeeded "pod/$name" --timeout=180s
}
svc_ip() { curl_pod curl-ip "http://$(kubectl get svc web -o jsonpath='{.spec.clusterIP}')/"; }
svc_dns() { curl_pod curl-dns http://web.default.svc.cluster.local/; }
rollout() { kubectl set image deploy/web web=nginx:1.28-alpine && kubectl rollout status deploy/web --timeout=300s; }
scale() { kubectl scale deploy/web --replicas=20 && kubectl rollout status deploy/web --timeout=300s; }

postgres() {
  kubectl apply -f - <<'Y'
apiVersion: v1
kind: Service
metadata: {name: pg}
spec: {clusterIP: None, selector: {app: pg}, ports: [{port: 5432}]}
---
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: pg}
spec:
  serviceName: pg
  replicas: 1
  selector: {matchLabels: {app: pg}}
  template:
    metadata: {labels: {app: pg}}
    spec:
      containers:
      - name: pg
        image: postgres:17-alpine
        env: [{name: POSTGRES_PASSWORD, value: bench}, {name: PGDATA, value: /data/pg}]
        ports: [{containerPort: 5432}]
        readinessProbe: {tcpSocket: {port: 5432}, periodSeconds: 2}
        volumeMounts: [{name: data, mountPath: /data}]
  volumeClaimTemplates:
  - metadata: {name: data}
    spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
Y
  kubectl rollout status statefulset/pg --timeout=600s
}

job() {
  kubectl apply -f - <<'Y'
apiVersion: batch/v1
kind: Job
metadata: {name: pi}
spec:
  completions: 5
  parallelism: 5
  template:
    spec:
      restartPolicy: Never
      containers: [{name: pi, image: busybox:1.37, command: [sh, -c, "echo done"]}]
Y
  kubectl wait --for=condition=Complete job/pi --timeout=300s
}
cronjob() {
  kubectl apply -f - <<'Y'
apiVersion: batch/v1
kind: CronJob
metadata: {name: tick}
spec:
  schedule: "* * * * *"
  jobTemplate:
    spec:
      template:
        spec:
          restartPolicy: Never
          containers: [{name: tick, image: busybox:1.37, command: [sh, -c, date]}]
Y
  retry 60 sh -c "kubectl get jobs -o jsonpath='{.items[*].status.succeeded}' | grep -q 1"
}

# ---- the run ----

# Everything the measures made removed (kwok nodes included), and until their pods are gone.
cleanup() {
  systemctl stop kwok 2> /dev/null; systemctl reset-failed kwok 2> /dev/null
  kubectl delete namespace bench --wait=false > /dev/null 2>&1
  kubectl delete deploy/web svc/web statefulset/pg svc/pg job/pi cronjob/tick pod/curl-ip pod/curl-dns --ignore-not-found --wait=false > /dev/null 2>&1
  kubectl delete pvc --all --wait=false > /dev/null 2>&1
  kubectl delete nodes -l type=kwok --wait=false > /dev/null 2>&1
  # By namespace and name prefix: a bare "pi-" also matched k3s's helm-install-gateway-api-crd.
  retry 300 sh -c '[ "$(kubectl get pods -A --no-headers 2> /dev/null |
    awk '\''$1 == "bench" || ($1 == "default" && $2 ~ /^(web|pg|pi|tick|curl)-/)'\'' | wc -l)" = 0 ]' ||
    { echo "error: the measures' pods were still there after 10 minutes"; return 1; }
}
# At rest again after every measure, all it made removed: 2 minutes of quiet, then as at rest.
rest_after() { cleanup && sleep 120 && rest_measure rest_after; }

# The node's max-pods raised, and the node back Ready with 250 pods allocatable.
maxpods() {
  "maxpods_$DIST" || return 1
  sleep 20; api_up > /dev/null && kubectl wait --for=condition=Ready node --all --timeout=300s || return 1
  retry 90 sh -c "[ \"\$(kubectl get node $NODE -o jsonpath='{.status.allocatable.pods}')\" = 250 ]" ||
    { echo "error: node $NODE allocates $(kubectl get node "$NODE" -o jsonpath='{.status.allocatable.pods}') pods, not 250"; return 1; }
}
# As many real pods as the node takes, max-pods raised to 250 (a node's pod network is a /24:
# 254 addresses): up to 245 on the node, the cluster's own included, and what each one costs
# the distribution's processes (anonymous memory, PSS shared pages split, and processes).
density() {
  local a0 p0 have N r
  sed -i '/^density/d' "$OUT"; : > "$OUT.density"
  NODE=$(kubectl get nodes -l 'type!=kwok' -o jsonpath='{.items[0].metadata.name}')
  # A short run's pods fit in what every distribution allows as installed (110).
  [ -n "$PODS" ] || step density_maxpods maxpods || return
  sleep 30; sync; echo 3 > /proc/sys/vm/drop_caches; sleep 5
  a0=$(dist_pss Pss_Anon:); p0=$(dist_pids | wc -l)
  have=$(kubectl get pods -A --no-headers --field-selector spec.nodeName="$NODE" | wc -l)
  N=${PODS:-$(( 245 - have ))}; put density_pods $N
  PEAK_NAME=density step density_run peak bash -o pipefail -c "./bench -pods $N -concurrency 32 -timeout 20m -cleanup=false | tee -a '$OUT.density'"
  sleep 30; sync; echo 3 > /proc/sys/vm/drop_caches; sleep 5
  r=$(kubectl get pods -n bench --no-headers | grep -c Running); put density_running "$r"
  put density_node_pods "$(kubectl get pods -A --no-headers --field-selector spec.nodeName="$NODE",status.phase=Running | wc -l)"
  put density_anon_mib "$(dist_pss Pss_Anon:)"; put density_pss_mib "$(dist_pss Pss:)"
  if [ "$r" -gt 0 ]; then
    put density_anon_per_pod_mib "$(echo "($(dist_pss Pss_Anon:) - $a0) / $r" | bc -l | xargs printf '%.2f')"
    put density_procs_per_pod "$(echo "($(dist_pids | wc -l) - $p0) / $r" | bc -l | xargs printf '%.2f')"
  fi
  kubectl delete namespace bench > /dev/null 2>&1
}

# The modes below need the cluster the run made.
if [ -n "${2:-}" ] && grep -q '^aborted' "$OUT"; then
  echo "$DIST did not come up ($(grep '^aborted' "$OUT")): nothing to measure"; exit 1
fi
# `run.sh DIST curve`: on a cluster that is up, 10 to 100,000 pods on 1,000 kwok nodes, for
# the curve: each size its own namespace, created, scheduled, Running, then deleted.
if [ "${2:-}" = curve ]; then
  BASE_PID=$(cat base.pid 2> /dev/null || echo 999999)
  sed -i '/^curve/d' "$OUT"; : > "$OUT.curve"
  echo "==== curve" >> "$LOG"
  kubectl delete namespace bench --wait=true --timeout=10m > /dev/null 2>&1
  KWOK_NODES=1000 step curve_nodes kwok_up
  for n in 10 100 1000 10000 100000; do
    put "curve${n}_nodes_ready" "$(kwok_ready)"
    PEAK_NAME=curve$n step "curve_$n" peak bash -o pipefail -c "./bench -pods $n -concurrency 64 -timeout 60m \
      -node-selector type=kwok -tolerate kwok.x-k8s.io/node=fake | tee -a '$OUT.curve'"
  done
  exit 0
fi
# `run.sh DIST density`: the density measure alone, on a cluster that is up.
if [ "${2:-}" = density ]; then
  BASE_PID=$(cat base.pid 2> /dev/null || echo 999999)
  echo "==== density" >> "$LOG"
  density; exit 0
fi
# `run.sh kubeadm tuned`: kube-scheduler (and the controller manager) allowed 500 requests
# a second instead of 50, then 10,000 and 100,000 pods on 1,000 kwok nodes, as the curve.
if [ "${2:-}" = tuned ]; then
  BASE_PID=$(cat base.pid 2> /dev/null || echo 999999)
  sed -i '/^tuned/d' "$OUT"; : > "$OUT.tuned"
  echo "==== tuned" >> "$LOG"
  for m in kube-scheduler kube-controller-manager; do
    f=/etc/kubernetes/manifests/$m.yaml
    grep -q -- --kube-api-qps "$f" || sed -i "s|    - $m$|    - $m\n    - --kube-api-qps=500\n    - --kube-api-burst=1000|" "$f"
  done
  sleep 20; retry 60 sh -c 'kubectl -n kube-system get pods -l component=kube-scheduler -o jsonpath="{.items[0].spec.containers[0].command}" | grep -q kube-api-qps=500'
  kubectl -n kube-system wait --for=condition=Ready pod -l component=kube-scheduler --timeout=120s > /dev/null
  KWOK_NODES=1000 step tuned_nodes kwok_up
  for n in 10000 100000; do
    PEAK_NAME=tuned$n step "tuned_$n" peak bash -o pipefail -c "./bench -pods $n -concurrency 64 -timeout 60m \
      -node-selector type=kwok -tolerate kwok.x-k8s.io/node=fake | tee -a '$OUT.tuned'"
  done
  exit 0
fi
# `run.sh DIST resume`: the cluster is up already; redo the steps from the kwok nodes on.
if [ "${2:-}" = resume ]; then
  BASE_PID=$(cat base.pid 2> /dev/null || echo 999999)
  echo "==== resume" >> "$LOG"
  sed -i '/^kwok\|^web\|^svc\|^rollout\|^scale\|^postgres\|^job\|^cronjob\|^apps\|^total\|^rest_after\|^density/d' "$OUT"
  kubectl delete namespace bench --wait=false > /dev/null 2>&1
  kubectl delete deploy/web svc/web statefulset/pg svc/pg job/pi cronjob/tick pod/curl-ip pod/curl-dns --ignore-not-found > /dev/null 2>&1
else
apt-get update -q > /dev/null; apt-get install -yq bc curl > /dev/null
kubectl_bin
sync; echo 3 > /proc/sys/vm/drop_caches
BASE_PID=$(cat /proc/sys/kernel/ns_last_pid); BASE_DISK=$(disk_used); echo "$BASE_PID" > base.pid
# How the figures are measured, for report.py (2: memory of the distribution's cgroups and processes).
put method 2
put cpu "$(awk -F': ' '/^model name/{print $2; exit}' /proc/cpuinfo)"
put dist "$DIST"; put vm "$(nproc) vCPU, $(free -g | awk '/^Mem/{print $2}') GiB"

step install "install_$DIST" || abort install
put disk_mib $(( $(disk_used) - BASE_DISK ))
T0=$(now)
step start "start_$DIST" || abort start
step api_up api_up || abort api_up
step node_ready node_ready || abort node_ready
step sa_ready sa_ready || abort sa_ready
put ready_s "$(echo "$(now) - $T0" | bc | xargs printf '%.2f')"
put dist_version "$(dist_version 2> /dev/null)"
put server_version "$(server_version 2> /dev/null)"

# At rest: the fresh cluster, its default add-ons up, 2 minutes after its node is Ready.
sleep 120
step rest rest_measure rest

step storage storage
PEAK_NAME=real${PODS:-80} step "real_pods_${PODS:-80}" peak real_pods || [ -z "$PODS" ] || abort "real_pods_$PODS"
fi
if [ -z "$PODS" ]; then
  step kwok_nodes kwok_up
  for n in 1000 10000; do PEAK_NAME=kwok$n step "kwok_pods_$n" peak kwok_pods $n; done
fi

C_APPS=$(cpu_busy)
step web apps
step web_ready web_ready
step svc_ip svc_ip
step svc_dns svc_dns
step rollout rollout
step scale_20 scale
step postgres postgres
step job job
step cronjob cronjob
put apps_cpu_s "$(echo "$(cpu_busy) - $C_APPS" | bc)"
put total_anon_mib "$(dist_pss Pss_Anon:)"

step rest_after rest_after
density
echo "done" >> "$LOG"
