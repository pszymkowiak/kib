<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/logo-dark.png">
    <img src="docs/logo-light.png" width="220" alt="kib">
  </picture>
</p>

# kib

**Simply start small. Grow when you need to.**

**Kubernetes for your homelab and small clusters, in one static binary.** The same API
(kubectl, Helm, operators all work), without the stack of components and the memory they eat.

One static binary for Linux, x86-64 and arm64 (9 MB at 0.5.70, against 133 MB for kubelet,
containerd and its shim) · Kubernetes v1.37.3 conformance: **462 of 462** tests
passed · runs a whole cluster, or joins your kubeadm cluster in place of kubelet and containerd · Apache-2.0.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/stats-dark.png">
    <img src="docs/stats-light.png" width="800" alt="kib against the best of k3s, k0s, MicroK8s, kubeadm and kind, measure by measure: 100% Kubernetes conformance (462 of 462 tests); 97% less memory at rest; 98% less CPU at rest; 96% less time to a Ready node; 98% less time to schedule 10,000 pods; 94% fewer processes; 89% less disk; 73% less memory per pod; install takes 9.3 s for kib against 1.8 s for k3s">
  </picture>
</p>

<sub>Each percentage is against the best of the five on that measure, rounded down, computed
from [docs/compare.md](docs/compare.md) by `hack/compare/stats.py`.</sub>

<p align="center">
  <img src="docs/compare.gif" width="800" alt="Animated bar charts, one measure at a time: kib against k3s, k0s, MicroK8s, kubeadm and kind (start to a Ready node, memory and CPU at rest, 80 pods Running, 10,000 pods scheduled), then kib's node agent and inits against kubelet, containerd and its shims on a homelab (memory per pod). The figures are in docs/compare.md and docs/benchmarks.md.">
</p>

<sub>Every bar is a measured figure, read from [docs/compare.md](docs/compare.md) and
[docs/benchmarks.md](docs/benchmarks.md) by `hack/compare/gif.py`; each scene's footer names
its source, the kib version and the date.</sub>

<p align="center">
  <img src="docs/demo.gif" width="800" alt="A terminal on a bare Debian 13: one line installs kib, kubectl shows the node Ready, a Deployment of three nginx pods is rolled out, and ps lists all of kib's processes with their memory">
</p>

<sub>A real terminal, in real time (kib 0.5.67; a container with systemd stands for the machine, images
come from Docker Hub): `hack/demo/record.py`.</sub>

## Why

Kubernetes is too heavy and too complex for a homelab. A kubeadm cluster is etcd,
kube-apiserver, kube-controller-manager, kube-scheduler and CoreDNS, plus on every node
kubelet, kube-proxy and containerd, which keeps a shim and a pause process per pod. On a real
homelab node of a kubeadm cluster, kubelet, containerd and their shims took **1,616 MiB for 38
pods**. That cluster has since moved to kib, and its five nodes take **144 to 204 MiB for 34 to 46
pods** each: **90 % less per pod**, kib's own process in every container included (kib 0.5.70,
2026-12-25; [figures below](#numbers)).

kib is all of it in one binary (one process with `kib serve`): API server, store (no etcd), scheduler, controllers, node
agent, service proxy and cluster DNS. Pods are containers run by
[crun](https://github.com/containers/crun), with kib itself as their init: no containerd, no
shim (but for images that must be PID 1 themselves: [docs/pid1.md](docs/pid1.md)), no pause container. And it is still Kubernetes: kib passes every conformance test of
Kubernetes v1.37.3, your kubectl and Helm charts work unchanged (ten popular ones checked,
[below](#works-with-your-kubernetes)), and what you learn on it is Kubernetes.

## Quick start

Linux, with cgroup v2 and overlayfs (on Windows, in WSL 2: [docs/install.md](docs/install.md#windows)). One line installs kib as a service, control plane and
node on this host: the latest release, its signature and checksum verified, `crun`,
`iproute2` and `iptables` from the distribution, the systemd units started
([docs/install.md](docs/install.md): joining nodes, TLS, uninstall):

```sh
curl -fsSL https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh | sudo sh
sudo kubectl --kubeconfig /etc/kib/admin.kubeconfig get nodes
```

Or by hand, as root; the state directory must not be on an overlayfs (as `/tmp` is inside
most containers). The binary, from the [latest release](https://github.com/pszymkowiak/kib/releases)
(here for x86-64; on arm64, `linux-arm64`):

```sh
VERSION=0.5.73
curl -LO https://github.com/pszymkowiak/kib/releases/download/v$VERSION/kib-$VERSION-linux-amd64.tar.gz
curl -LO https://github.com/pszymkowiak/kib/releases/download/v$VERSION/SHA256SUMS
sha256sum -c --ignore-missing SHA256SUMS
tar xzf kib-$VERSION-linux-amd64.tar.gz && sudo install kib /usr/local/bin/
sudo apt install crun iproute2 iptables        # Debian, Ubuntu
```

A cluster of one machine, this machine its node. `kib cluster create` makes its CA and token,
starts `kib serve` on a free port of 127.0.0.1 and makes its context, `kib-kib`, the current
one in your kubeconfig (yours, under sudo):

```sh
sudo kib cluster create
kubectl create deployment web --image=nginx --replicas=2
kubectl get pods -o wide
sudo kib cluster delete                         # stops it, removes its state and its context
```

Or, with docker or podman instead of root and crun on the host, nodes in containers, as kind
makes them: `kib cluster create dev --nodes 3`, and `--servers 3` for three control planes
sharing the state by Raft ([docs/cluster.md](docs/cluster.md)). A real cluster, with TLS and
a token, systemd units, nodes joining it: [docs/running.md](docs/running.md). `kib` with no
arguments prints every command and option.

Or as a package, x86-64 or arm64, from kib's signed repositories, updated with the rest of the
system:

```sh
# Debian, Ubuntu
curl -fsSL https://pszymkowiak.github.io/kib/kib.gpg | sudo gpg --dearmor -o /usr/share/keyrings/kib.gpg
echo "deb [signed-by=/usr/share/keyrings/kib.gpg] https://pszymkowiak.github.io/kib/apt stable main" | sudo tee /etc/apt/sources.list.d/kib.list
sudo apt update && sudo apt install kib
# Fedora 41 and later (RHEL, Rocky, Alma: packaging/README.md)
sudo dnf config-manager addrepo --from-repofile=https://pszymkowiak.github.io/kib/rpm/kib.repo
sudo dnf install kib
# then, the control plane and a node on this machine
sudo systemctl enable --now kib-server kib-node
```

On macOS, `brew install pszymkowiak/tap/kib` (Linux too): the client commands, clusters in docker or
podman, and the control plane, as the node needs Linux. The
[release](https://github.com/pszymkowiak/kib/releases) also has `.apk` and Arch packages
([packaging/README.md](packaging/README.md)).

### Start small, grow

One machine is a whole cluster. When it is full, open it to others, then run on each new
machine the command this prints:

```sh
curl -fsSL https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh | sudo KIB_TLS=self-signed KIB_RECONFIGURE=1 sh
```

It writes `/etc/kib/*.toon` again: settings of your own are kept beside, in `.bak`, to put back
(usage statistics turned off stay off). The pods already there keep running, new ones go to the new machines,
and Services answer on all of them. To take a machine away: `kubectl drain`, then `kubectl
delete node`. And it is Kubernetes at every size: the same kubectl, Helm charts and operators.

Checked with `hack/demo/grow.sh 8` (kib 0.5.67, 2026-12-22; containers with systemd on one PC
stand for the machines): one machine with three pods, seven more Ready 14 s after the command
was run on them, the first pods never stopped, 48 pods spread over the eight, the Service
answering on each, and all 48 Running again after one machine was taken away.

In a cloud, the cloud does it: one VM that runs everything and a scale set of 0 to 4 beside it,
filled under load and emptied after, in one Terraform file for
[Azure](deploy/examples/azure-one-vm/main.tf) or [Google Cloud](deploy/examples/gcp-one-vm/main.tf)
([how, and what to know first](deploy/README.md#from-one-vm-azure-google-cloud); [what it
costs](#the-smallest-cluster-that-grows-against-aks)). With VMs of 2 GiB on a real Azure
(2026-12-23), one became five in 24 minutes of load and was one again 49 minutes after it, 4
requests failed of two a second; on a real Google Cloud, in 3 and 13 minutes, and none failed.

The new machines run pods; the control plane stays on the first. To have three, with the objects
there are and the pods left running: `sudo kib promote` on it, then on two of the others
([docs/ha.md](docs/ha.md#growing-from-one-server-to-several)).

## Works with your Kubernetes

- **Your tools.** kubectl, Helm and client-go talk to kib's API server (`kib server`, or
  `kib serve` for server and node in one process) as to any cluster: discovery, watch,
  server-side apply, protobuf, RBAC, CRDs, admission webhooks, the aggregation layer, exec,
  attach, logs and port-forward.
- **Your cluster.** `kib node --kubeconfig /etc/kubernetes/kubelet.conf` joins an existing
  kubeadm (kube-apiserver) cluster in place of kubelet and containerd: the cluster's CNI
  (Calico) with `--cni-conf-dir`, CSI drivers (Longhorn), and static pods with
  `--pod-manifest-path`, so a kubeadm control plane (etcd, kube-apiserver,
  controller-manager, scheduler) runs under kib. kib refuses to start beside a running
  kubelet unless told `--take-over`.
- **The version it says.** The API server says `v1.37.0-kib.<version>`: it serves the stable
  API of Kubernetes 1.37 and passes its conformance suite; what 1.37 has and kib does not is
  in [docs/limits.md](docs/limits.md#what-kubernetes-136-and-137-bring-that-kib-lacks). A node
  says the version of the API server it joins when that is older (`v1.35.0-kib.<version>` in
  a 1.35 cluster): a kubelet must not be newer than its API server.
- **Proven on a real cluster.** All five nodes of a homelab (Debian 13, kubeadm
  1.35, Calico, Longhorn, CloudNativePG) run `kib node`, the control plane among them
  ([figures below](#in-place-of-kubelet-on-a-homelab)).

| Compatibility | Result |
|---|---|
| Kubernetes v1.37.3 conformance suite (`hack/conformance.sh`: every `[Conformance]` test, 433 parallel and 29 serial, none skipped, RBAC enforced) | **462 / 462 passed (100 %)**, on every release from kib 0.5.28 to 0.5.70 (2026-12-17 to 25) |
| Ten widely used Helm charts (`hack/helm-bench.sh`: argo-cd, ingress-nginx, kube-prometheus-stack, cert-manager, external-secrets, keda, kyverno, cloudnative-pg, vault, headlamp), each installed and checked to work, cold and with images cached | **10 / 10 charts, 20 / 20 installs** |

## Numbers

Measured, never estimated; each table names what, where, when and with which kib.

### Cold start: an HTTP request to a service scaled to zero

No pod is running; a request comes in, a pod starts and answers it, as on Cloud Run. Knative
Serving 1.24.2 with the same settings on kib 0.5.53 and on Kubernetes 1.37.0 (kind), one node
each on the same machine, images already on the node. From the request to its answer, median
of 15, measured on 2026-12-19
([docs/benchmarks.md](docs/benchmarks.md#cold-start-with-knative)):

| Cold HTTP request | Kubernetes | kib | |
|---|---|---|---|
| Small Go service | 629 ms | 114 ms | **−82 %** (5.5× faster) |
| Node.js server | 639 ms | 129 ms | **−80 %** (5.0× faster) |

Once the pod runs, both answer in 1 to 1.5 ms, Kubernetes 0.2 ms sooner.

### Memory, against k3s and kind

One node of each on the same machine, at the same time, in a container; the memory of all its
processes, pods included, at rest and then with 60 pods that do nothing. Measured on 2026-12-22
([docs/benchmarks.md](docs/benchmarks.md#memory-of-one-node-against-k3s-and-kind)); kubeadm is in
the next table, on real nodes, and all of them on cloud machines [further down](#against-packaged-kubernetes):

| Memory of one node | kib 0.5.65 | k3s v1.37.3 | kind, Kubernetes v1.37.0 | kib against k3s | kib against kind |
|---|---|---|---|---|---|
| At rest, with what it installs by default | 38 MiB | 1,078 MiB | 890 MiB | **−96 %** | **−95 %** |
| With 60 pods more | 124 MiB | 1,574 MiB | 1,293 MiB | **−92 %** | **−90 %** |
| Per pod added | 1.4 MiB | 8.3 MiB | 6.7 MiB | **−82 %** | **−78 %** |

### In place of kubelet on a homelab

The five nodes of a homelab, each running `kib node`, against a kubelet node of the same cluster
before it moved (38 pods, 81 shims); Debian 13, kubeadm 1.35. Kubelet's figures are of
2026-12-16; kib's of 2026-12-25, at 0.5.70, 2 hours after the update, which left the containers
running with the init of the release that started them
([docs/benchmarks.md](docs/benchmarks.md#in-place-of-kubelet-on-a-real-cluster)):

| | kib, 46 pods | kib, 39 pods | kib, 36 pods | kib, 34 pods | kib, control plane, 39 pods | kubelet + containerd, 38 pods |
|---|---|---|---|---|---|---|
| Node agent | 24 MiB | 22 MiB | 27 MiB | 22 MiB | 29 MiB | 427 MiB (kubelet 188, containerd 239) |
| In the containers: kib's init, containerd's shims | 135 MiB | 126 MiB | 156 MiB | 182 MiB | 115 MiB | 1,147 MiB (81 shims) |
| Together, as measured | 159 MiB | 148 MiB | 183 MiB | 204 MiB | 144 MiB | 1,616 MiB |
| Per pod | 3.5 MiB | 3.8 MiB | 5.1 MiB | 6.0 MiB | 3.7 MiB | 42 MiB |
| **Memory saved per pod** | **−92 %** | **−91 %** | **−88 %** | **−86 %** | **−91 %** |  |
| Agent CPU (average; kib's over its first 2 hours) | 1.4 % of a core | 2.5 % | 2.8 % | 3.6 % | 1.9 % | 69 % (kubelet 10 %, containerd 59 %, over 20 days) |
| **CPU saved** | **−98 %** | **−96 %** | **−96 %** | **−95 %** | **−97 %** |  |
| Binaries | 9 MB |  |  |  |  | 133 MB (kubelet, containerd, shim): **−93 %** |

A busybox pod (image already on the node), from `kubectl apply` to Running as kubectl sees
it, polled every 50 ms from another node; measured on 2026-12-16, recorded at kib 0.5.21:

| Pod start | kubelet (2 nodes) | kib (2 nodes) | |
|---|---|---|---|
| One pod, median of 10 | 1.85 s | 0.40 s | **−78 %** (4.6× faster) |
| 20 pods at once | 4.05 s | 2.45 s | **−40 %** |

Moving the control plane from kubelet to kib left the API down 10 s in all; since then,
upgrades and restarts of kib leave etcd and kube-apiserver running and the API answering
throughout (checked every second over three upgrades).

### Against packaged Kubernetes

Each distribution alone on a fresh Azure VM, installed as its documentation says and measured
by the same script (`hack/compare.sh`); the versions, the date and every figure are in
[docs/compare.md](docs/compare.md).

<!-- compare -->
kib's figure as a percentage of each distribution's (smaller is better; 50% = half), on identical Azure VMs (4 vCPU, 15 GiB, Ubuntu 24.04); – where either figure was not measured. Every figure, how it is measured, and what failed: [docs/compare.md](docs/compare.md).

| | k3s | k0s | microk8s | kubeadm | kind |
|---|---:|---:|---:|---:|---:|
| Install, download included (s) | 525% | 443% | <1% | 26% | 27% |
| Disk used by the install (MiB) | 10% | 3% | 3% | <1% | 2% |
| Start to a Ready node (s) | 4% | 2% | 2% | 2% | <1% |
| Memory at rest, fresh: anonymous, of its processes (MiB) | 2% | 3% | 2% | 3% | 2% |
| Memory at rest, fresh: PSS of its processes (MiB) | 2% | 2% | 2% | 2% | 2% |
| CPU at rest, fresh (100% = one vCPU of 4) (%) | 1% | 2% | <1% | <1% | <1% |
| Processes at rest, fresh | 6% | 6% | 4% | 4% | 3% |
| Memory at rest after the measures: anonymous, of its processes (MiB) | 9% | 18% | 12% | 18% | 17% |
| 80 real pods: all Running (s) | 5% | 9% | 11% | 6% | 14% |
| 1,000 pods, 100 kwok nodes: created (s) | 8% | 5% | 12% | 19% | 17% |
| 1,000 pods: all scheduled (s) | 2% | 2% | 2% | 2% | 2% |
| 1,000 pods: all Running (kwok's pace) (s) | 27% | 22% | 25% | 26% | 26% |
| 1,000 pods: CPU used, machine (CPU·s) | 6% | 3% | 5% | 8% | 7% |
| 10,000 pods, 100 kwok nodes: created (s) | 15% | – | 20% | 25% | 23% |
| 10,000 pods: all scheduled (s) | 2% | 2% | 2% | 2% | 2% |
| 10,000 pods: all Running (kwok's pace) (s) | 26% | 26% | 26% | 26% | 26% |
| 10,000 pods: CPU used, machine (CPU·s) | 7% | 5% | 7% | 10% | 10% |
| 10,000 pods: anonymous memory growth of its processes, peak (MiB) | 38% | 41% | 33% | 46% | 44% |
| Applications (below): CPU used, machine (CPU·s) | 27% | 25% | 24% | 31% | 27% |
| Density: time until all Running (s) | 19% | 19% | 13% | 17% | 22% |
| Density: anonymous memory of its processes, per pod (MiB) | 18% | 21% | 23% | 26% | 22% |
| Density: its processes, per pod | 67% | 67% | 67% | 67% | 67% |
| Density: CPU used, machine (CPU·s) | 17% | 18% | 13% | 20% | 21% |


<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/compare-curve-dark.svg">
  <img alt="Seconds until 10 to 100,000 pods are scheduled, per distribution; the figures are in docs/compare.md" src="docs/compare-curve-light.svg">
</picture>

<!-- /compare -->

Read with these in mind:
- kib was measured as one server, without the Raft replication of several control planes
  (measured apart: [docs/ha.md](docs/ha.md)).
- The Kubernetes schedulers bind at most 50 pods a second as shipped (`--kube-api-qps=50`):
  hence their 198 to 201 s for 10,000 pods.
- kib's install includes `apt install crun`.

What it costs, managed Kubernetes against kib on the same VMs, priced December 2026
([docs/cost.md](docs/cost.md), computed from the earlier comparison run of 2026-12-12, kib 0.2.0): with many small pods (a 4 vCPU node holds 58 pods on EKS, 110
on GKE, 250 on kib), the pods of 50 EKS nodes cost $8,534 a month there and $2,031 on 12 kib
nodes (−76 %), those of 50 GKE nodes $6,242 and $2,714 on 22 kib nodes (−57 %); when memory
is what fills the nodes, kib saves only the control plane's fee ($73 a month).

#### The smallest cluster that grows, against AKS

On Azure, at rest, each with a load balancer, a public address and a 32 GiB disk per VM (East US,
list prices of December 2026, 730 hours; [how it is counted](docs/cost.md#the-smallest-cluster-that-grows)):

| | VMs at rest | $ a month |
|---|---|---:|
| **kib**: [one VM and an empty scale set](deploy/examples/azure-one-vm/main.tf) | 1 × Standard_B1ms (1 vCPU, 2 GiB) | **42** |
| AKS Free, on the smallest size we saw Azure accept | 1 × Standard_B2s (2 vCPU, 4 GiB) | 58 |
| AKS Standard (with an SLA), on the same one | 1 × Standard_B2s | 131 |
| AKS Free, with the two nodes of 4 vCPU its documentation asks for | 2 × Standard_D4as_v6 | 298 |

AKS refuses a VM of 2 GiB; on such a one kib leaves 1.3 GiB to the applications, its own process
holds 34 MiB. On the same VM both cost the same, and Microsoft runs AKS's control plane: kib's is
on your VM, with no SLA.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/cost-pod-bound-dark.svg">
  <img alt="Dollars a month by node count, managed Kubernetes and kib, for workloads of many small pods; the figures are in docs/cost.md" src="docs/cost-pod-bound-light.svg">
</picture>

## Features

- **The Kubernetes API**, served and stored by kib: workloads and their controllers, RBAC,
  CRDs with CEL validation, admission webhooks and policies, Pod Security, the aggregation layer, service
  account tokens, CertificateSigningRequests, ResourceQuotas. Nodes join with a key that lets them
  in and nothing more, and are held to their own pods: [docs/join-keys.md](docs/join-keys.md).
- **Pods as crun containers** with kib as their init: images pulled and unpacked once per
  node, overlays per pod, probes, crash-loop back-off, restarts that leave pods running,
  privileged containers, seccomp, user namespaces: [docs/architecture.md](docs/architecture.md).
- **Networking**: kib's own pod network, or the cluster's CNI; Services with ClusterIPs,
  NodePorts and a node-local proxy; cluster DNS: [docs/architecture.md](docs/architecture.md).
- **Storage**: hostPath, local, NFS and CSI volumes (Longhorn checked): [docs/limits.md](docs/limits.md).
- **Several control planes**: three or five servers sharing the state by Raft, with election
  and self-repair; a leader killed is replaced in 1.1 to 2.0 s (46 kills), no acknowledged
  write lost: [docs/running.md](docs/running.md#several-control-planes-with-election-and-self-repair),
  what was tested in [docs/ha.md](docs/ha.md).
- **`kib cluster`**: local clusters as kind makes them, from the binary alone: one node on
  this host, or nodes in docker or podman containers, with one or three control planes
  (three nodes Ready in 3.1 s on a laptop): [docs/cluster.md](docs/cluster.md).
- **Self-healing**: pods, namespaces and volumes that stay Terminating in Kubernetes, and
  the pods of a lost node: [docs/self-healing.md](docs/self-healing.md).
- **Autoscaling and gang scheduling**: the HorizontalPodAutoscaler (autoscaling/v2, scale
  to zero) and PodGroups of the `gang` policy: [docs/architecture.md](docs/architecture.md).
- **GPU nodes**, opt-in: kubelet's device plugin registration and CDI devices
  ([docs/devices.md](docs/devices.md)); checkpoints of running containers with CRIU
  ([docs/checkpoints.md](docs/checkpoints.md)).
- **Annotations** a pod sets to ask its node for more: a signal, memory QoS, CPU burst, disk
  I/O limits, its restart counts reset, liveness probes paused: [docs/annotations.md](docs/annotations.md).
- **Manifests in YAML, JSON, TOML or TOON**, applied and converted by `kib apply` and
  `kib convert`, read by the API server: [docs/formats.md](docs/formats.md).
- **Logs** by level and module, text or JSON: [docs/logs.md](docs/logs.md).
- **Metrics**: the API server's `/metrics`, and kubelet's pages on each node (cAdvisor,
  probes, resource, Summary API) for Prometheus and metrics-server: [docs/metrics.md](docs/metrics.md).
- **Extensions**, opt-in: rollouts on a change of configuration, StatefulSet claims that
  follow their templates, staggered CronJobs: [docs/extensions.md](docs/extensions.md).
- **`kib tui`**: a terminal view of a cluster (kib or any Kubernetes) and its everyday actions.
- **Self-update**, daily and on by default, to Ed25519-signed releases, health-checked and
  rolled back if the new version does not report healthy; `auto-update: off` turns it off:
  [docs/update.md](docs/update.md).
- **Telemetry**, anonymous, on by default; **`kib telemetry off` stops it**. A usage report once a
  day, and one event the first time a cluster reaches a milestone (first pod running, first
  Deployment, ...): versions, kinds of hardware, sizes in ranges, counts, well-known public
  projects and images. Nothing you named, no private image, no address, no content. Every
  field is in [TELEMETRY.md](TELEMETRY.md).

## Status and limits

kib runs all five nodes of a homelab (the first since 2026-12-16), the control plane among
them, and it passes the full Kubernetes v1.37.3 conformance suite. It is young, its releases are frequent,
and it has no stable version yet. What to know before relying on it:

- Containers share the host kernel: not fit for tenants who do not trust each other.
- One control plane by default; three or five with `--raft-peers`.
- Services go through a proxy in userspace on each node, not kube-proxy's kernel rules (but
  in a cluster that has a NetworkPolicy); no block-mode volumes yet.
- Nodes are Linux only (cgroup v2, overlayfs, crun). On macOS the client
  tools and the control plane run, tried on macOS 15 by the CI; `kib cluster` (nodes in
  containers) has not been tried on a Mac yet.

Every limit, in detail: [docs/limits.md](docs/limits.md). What is tested, and how:
[docs/testing.md](docs/testing.md).

## Development

```sh
cargo build --release --target x86_64-unknown-linux-musl   # the binary must be static
cargo test --release                                        # the unit tests
kib cluster create dev --nodes 3   # a kib cluster of 3 nodes in docker, as kind makes one
hack/cluster.sh up 3          # the same from the repository's scripts
hack/conformance.sh           # the Kubernetes conformance suite, against hack/cluster.sh's
hack/helm-bench.sh OUT        # ten Helm charts, installed and checked
hack/compare.sh up|run|report # kib against k3s, k0s, MicroK8s, kubeadm and kind, on Azure
python3 hack/compare/gif.py   # docs/compare.gif, from docs/compare.md and docs/benchmarks.md
python3 hack/demo/record.py   # docs/demo.gif, a real terminal: kib installed, its first pods
hack/demo/grow.sh 4           # one machine, then four, then three, with install.sh
```

More in [docs/testing.md](docs/testing.md); releases and packages in
[packaging/README.md](packaging/README.md).

## License

Apache-2.0: see [LICENSE](LICENSE).
