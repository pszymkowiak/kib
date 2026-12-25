# Measurements: pod start, cold start, memory, and kib in place of kubelet

## Start time and memory

Measured with `hack/measure.sh` on the i7-8700 of [testing.md](testing.md) (Debian 13, kernel 6.12,
crun 1.8.1), with the image already pulled; recorded with kib 0.1.0 on 2026-12-12:

- One busybox pod from `kubectl apply` to Running: 92 ms. Twenty more at
  once: 318 ms.
- An idle busybox pod: 0.4 MB PSS (3.5 MB RSS, most of it the pages of the
  kib init and busybox binaries, shared by every pod).
- An nginx pod: 9.6 MB PSS (44 MB RSS). nginx starts one worker per CPU it
  sees, here 12, whatever the pod's CPU limit.
- kib itself: 5.8 MB RSS with 21 pods (23 threads).

The Firecracker version of kib, before this one, cost about 49 MB RSS per
pod whatever it ran (the guest kernel's fixed cost), on an Azure VM with
nested KVM.

## Cold start with Knative

An HTTP request to a service with no pod: Knative's activator holds it, the autoscaler scales
the Deployment from 0 to 1, the pod (the application and Knative's queue-proxy) starts and the
request is answered. Measured on 2026-12-19 with the code released as kib 0.5.53, which is the
first version Knative works on.

- **Clusters:** `kib cluster create --docker` (crun) and `kind` with Kubernetes 1.37.0
  (containerd, runc), one node each, on one machine (Ryzen 9 7940HS, WSL2, Docker 29.10), with
  nothing else deployed than Knative Serving 1.24.2 and Kourier 1.24.2.
- **Services:** `ghcr.io/knative/helloworld-go`, and an HTTP server of one line on
  `node:22-alpine`; images already on the node. `window` 6 s, `scale-to-zero-grace-period` 5 s,
  so as to get back to zero sooner.
- **Method:** 15 requests per service and cluster, the two clusters in turn, each sent 2 s after
  the last pod was gone; timed by the client, on a new connection, to the end of the answer.
  Warm: the fastest of the 5 requests that follow, median over the 15.

| | Kubernetes (min to max) | kib (min to max) | |
|---|---|---|---|
| Go, cold | 629 ms (590 to 670) | 114 ms (101 to 189) | **−82 %** |
| Node.js, cold | 639 ms (622 to 677) | 129 ms (109 to 139) | **−80 %** |
| Go, warm | 1.07 ms | 1.29 ms | +21 % |
| Node.js, warm | 1.21 ms | 1.42 ms | +17 % |

Not measured: clusters under load, images to be pulled first, and Cloud Run itself.

## Memory of one node, against k3s and kind

Measured on 2026-12-22 with kib 0.5.65, on one machine (Ryzen 9 7940HS, WSL2, Docker 29.10):

| Memory of one node | kib 0.5.65 | k3s v1.37.3 | kind, Kubernetes v1.37.0 | kib against k3s | kib against kind |
|---|---|---|---|---|---|
| At rest, with what it installs by default | 38 MiB | 1,078 MiB | 890 MiB | **−96 %** | **−95 %** |
| With 60 pods more | 124 MiB | 1,574 MiB | 1,293 MiB | **−92 %** | **−90 %** |
| Per pod added | 1.4 MiB | 8.3 MiB | 6.7 MiB | **−82 %** | **−78 %** |

- **Clusters:** one node each, control plane and node together, at the same time: kib in its node
  image, `rancher/k3s:v1.37.3-k3s1`, `kindest/node:v1.37.0` (kubeadm in a container). Each with what
  it installs by default: CoreDNS, metrics-server, Traefik and a storage provisioner for k3s; CoreDNS and a
  storage provisioner for kind; kib has its DNS in its binary, and no more.
- **Method:** the sum of `Pss` in `/proc/PID/smaps_rollup` over every process of the container, its
  pods' included. At rest: 60 s after the node is Ready and its pods run. Then a Deployment of 60
  pods of the pause image, and 30 s after all run; per pod: the growth divided by 60.
- **Processes per pod:** 2 for kib (its init and the pod's own), 3 for the others.
- One run of each. Transparent huge pages were on `madvise`: a machine that gives them to every
  process (`always`) may show more for each.

## In place of kubelet on a real cluster

The five nodes of a homelab (Debian 13, kubeadm 1.35, Calico, Longhorn, CloudNativePG) run
`kib node` in place of kubelet and containerd, the control plane among them: kib runs its etcd,
kube-apiserver, controller-manager and scheduler as static pods. Measured on 2026-12-25 (all five
at kib 0.5.70), each node against kubelet's stack on a node of the same cluster before it moved
(38 pods, 81 shims, on 2026-12-16):

| | kib, 46 pods | kib, 39 pods | kib, 36 pods | kib, 34 pods | kib, control plane, 39 pods | kubelet + containerd, 38 pods |
|---|---|---|---|---|---|---|
| Node agent | 24 MiB | 22 MiB | 27 MiB | 22 MiB | 29 MiB | 427 MiB (kubelet 188, containerd 239) |
| In the containers: kib's init, containerd's shims | 135 MiB | 126 MiB | 156 MiB | 182 MiB | 115 MiB | 1,147 MiB (81 shims) |
| Together, as measured | 159 MiB | 148 MiB | 183 MiB | 204 MiB | 144 MiB | 1,616 MiB |
| Per pod | 3.5 MiB | 3.8 MiB | 5.1 MiB | 6.0 MiB | 3.7 MiB | 42 MiB |
| **Memory saved per pod** | **−92 %** | **−91 %** | **−88 %** | **−86 %** | **−91 %** |  |
| Agent CPU (average; kib's over its first 2 hours) | 1.4 % of a core | 2.5 % | 2.8 % | 3.6 % | 1.9 % | 69 % (kubelet 10 %, containerd 59 %, over 20 days) |
| **CPU saved** | **−98 %** | **−96 %** | **−96 %** | **−95 %** | **−97 %** |  |
| Binaries | 8 MB |  |  |  |  | 133 MB (kubelet, containerd, shim): **−93 %** |

Over the five nodes: 838 MiB for 194 pods, 4.3 MiB per pod, 90 % less than kubelet's stack. How to read it:

- **Memory** is the resident memory (RSS) of the processes, added up, on both sides. It counts the
  pages they share once for each: the 713 MiB of kib's inits are 557 MiB with those pages split
  between them (PSS). kubelet's shims were not measured that way.
- **kubelet's stack** was recorded as 1,616 MiB in all; its three parts, as recorded, add up to 1,574.
  Against that sum kib's saving is the same 90 %.
- **The agent had started 2 hours before.** It may take more after days.
- **The inits were those of earlier releases**, 2.4 to 2.6 MiB each (PSS), as an update leaves the
  containers running. Started by 0.5.65, they took 1.1 to 1.4 MiB.
- **CPU** is the agent's average since it started, its first count of every volume's files included.
- **What changed since 0.5.65**, read the same way on 2026-12-22, 9 to 20 minutes after an update:
  the agents took 241 MiB in all and now take 124. The inits took 842 MiB and now take 713, but
  hardly less once shared pages are split between them (578 MiB, then 557): that part is no saving.

The control plane under kib: moving it from kubelet left the API down 10 s in
all (it answered 3 s after kib started, its images pulled ahead with `kib pull
--manifests`); since then, upgrades and restarts of kib leave etcd and
kube-apiserver running and the API answering throughout (checked every second
over three upgrades).

Pods come up faster too. A busybox pod (image already on the node), from
`kubectl apply` to Running as kubectl sees it (polled every 50 ms from another
node, the same for all), on each node of the same cluster (measured on 2026-12-16, recorded at
kib 0.5.21):

| Pod start | kubelet (2 nodes) | kib (2 nodes) | |
|---|---|---|---|
| One pod, median of 10 | 1.85 s | 0.40 s | **−78 %** (4.6× faster) |
| 20 pods at once | 4.05 s | 2.45 s | **−40 %** |

The memory comes from the per-pod cost: kubelet keeps a containerd shim and
a pause process per pod, kib none (the container's init is kib itself, and
crun exits once the container runs). The CPU is each service's own since it
started (systemd's CPUUsageNSec), pulls and log handling included.

What a real cluster found that the tests had not, all fixed: probes to the
`host` they name, privileged containers with the node's devices, readiness kept
across a restart of kib, a claim waiting to be bound instead of an empty
directory, groups not set again with capabilities dropped, a working directory
the user may not enter, hard links with an absolute target in an image, no
swap for containers, OOMKilled, image GC, pull back-off, and kib refusing to
start beside kubelet.
