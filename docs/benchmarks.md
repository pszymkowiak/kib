# Measurements: pod start, memory, and kib in place of kubelet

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

## In place of kubelet on a real cluster

Three of the five nodes of a homelab (Debian 13, kubeadm 1.35, Calico, Longhorn,
CloudNativePG) run `kib node` in place of kubelet and containerd, the control
plane among them: kib runs its etcd, kube-apiserver, controller-manager and
scheduler as static pods. Measured on 2026-12-16 (recorded in the repository at kib 0.5.26),
each node's agent against
kubelet's stack on a kubelet node of the same cluster (38 pods, 81 shims):

| | kib, 77 pods | kib, 65 pods | kib, control plane, 25 pods | kubelet + containerd, 38 pods |
|---|---|---|---|---|
| Node agent memory (RSS) | 67 MiB | 45 MiB | 48 MiB | 1,616 MiB (kubelet 188, containerd 239, shims 1,147) |
| Per pod | 0.9 MiB | 0.7 MiB | 1.9 MiB | 42 MiB |
| **Memory saved per pod** | **−98 %** | **−98 %** | **−95 %** | |
| Agent CPU (average) | 4 % of a core | 3 % | 2 % | 69 % (kubelet 10 %, containerd 59 %, over 20 days) |
| **CPU saved** | **−94 %** | **−95 %** | **−97 %** | |
| Binaries | 6 MB | | | 133 MB (kubelet, containerd, shim): **−95 %** |

Over the three nodes: 160 MiB for 167 pods, where kubelet's stack would take
about 3 GiB more (1.25 and 0.75 GiB measured before on the two workers), and
about two cores of CPU given back to the workloads.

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
