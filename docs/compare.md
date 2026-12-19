# kib against packaged Kubernetes

Each distribution alone on a fresh Azure VM (Standard_D4as_v6: 4 vCPU, 15 GiB, Ubuntu 24.04, Premium SSD), installed as its documentation says and measured by the same script, `hack/compare/run.sh`. Reproduce: `hack/compare.sh up && hack/compare.sh run && hack/compare.sh curve && hack/compare.sh report`.

Versions: kib 0.5.34 (API server v1.35.0-kib.0.5.34), k3s v1.37.3+k3s1, k0s v1.37.4+k0s.0, microk8s v1.35.6 (snap revision 9072, 1.35/stable), kubeadm v1.37.4, kind v0.33.0 (API server v1.37.0).

## How it is measured

- **Every figure** comes from a step of `run.sh` recorded `ok`; a step that fails is shown as
  *failed*, its reason listed under the tables ("Not measured, and why"). When the cluster
  does not come up (install, start, API, node Ready), nothing after is run and its column is
  *not run*. A value that is missing or negative is *not measured*. Nothing is estimated.
- **The distribution's processes**: those in its cgroups (v2), found by path, nested cgroups
  included: kib: `kib.service` and its containers' `kib-*`; k3s: `k3s.service`; k0s:
  `k0scontroller.service`; MicroK8s: `snap.microk8s.*.service`; kubeadm: `kubelet.service`,
  `containerd.service`; kind: `docker.service`, `containerd.service` and the node container's
  `docker-*.scope`; and for all but kind (whose pods are inside its node), `kubepods`/`kubepods.slice`,
  where the kubelet puts the pods. The measuring tools (bench, kubectl, kwok) and Ubuntu's own
  services are in other cgroups and left out; the processes started since the fresh machine
  that are outside these cgroups are listed in the raw results (`rest_outside`) as a check.
- **Memory at rest**: 2 minutes after the node is Ready, before any measure, the cluster with its
  default add-ons; after a cache drop, the sum over its processes of `Pss_Anon` (anonymous
  memory: heap, stacks; a page shared by several processes split between them) from
  `/proc/PID/smaps_rollup`; the PSS row is `Pss` (file pages of binaries and libraries included,
  split the same way). **After the measures**: the same, once everything the measures made
  is deleted (kwok nodes included) and 2 minutes of quiet.
- **CPU at rest**: the CPU time (`usage_usec` of `cpu.stat`) its cgroups used over 60 s, right
  after the memory, as a percentage of one vCPU (the machine has 4: 400% is all of it).
- **Processes at rest**: the number of processes in its cgroups (its containers' included).
- **Install**: k3s, k0s by their install scripts; MicroK8s by snap (after snapd's seeding, its
  automatic refreshes held during the run); kubeadm with containerd and flannel from the
  Ubuntu and pkgs.k8s.io packages; kind with Docker; kib: the binary plus crun. Time from the
  start of the install to its end, download included; disk: `df`'s used space above the fresh
  machine's. **Start to a Ready node**: from the start command to the node `Ready`.
- **Pods**: created by client-go (`hack/bench`), 16 (real) or 64 (kwok) at a time; "all Running"
  is from the first create to the last pod seen Running through a watch. kwok plays 100
  kubelets, so the API server, scheduler and controllers do all the work. "All scheduled"
  (every pod bound to a node) is the control plane's figure, as in the k8s-1m test; "all
  Running" also waits for kwok, which sets about 25 pods a second Running whatever the cluster:
  where a scheduler is faster than that (kib), kwok is what the Running figure measures.
- **CPU used, machine**: busy time of all cores from `/proc/stat` during the step, in
  CPU-seconds; it includes the client creating the pods and kwok, the same for every
  distribution. (A pod's cgroup takes its CPU time with it when it is removed, so the
  cgroups' own figure would undercount the distributions whose pods are not under one parent.)
- **Memory growth, peak**: the anonymous memory charged to its cgroups (`anon` of `memory.stat`),
  sampled every second during the step, highest value minus the value at its start.
- **Density**: max-pods raised to 250 (a node's pod network is a /24, 254 addresses) the way
  each distribution sets kubelet options, the node checked to allocate 250 pods, then real
  pods (pause image) up to 245 on the node, its own pods included. Pods Running on the node:
  counted 30 s after; per pod: the growth of its processes' `Pss_Anon` and of their number,
  divided by the pods Running.
- **The schedulers of the Kubernetes distributions** bind at most 50 pods a second: kube-scheduler
  ships with `--kube-api-qps=50`, so 10,000 pods take 200 s on all of them. It can be raised;
  the figures are what each distribution does as installed.
- Where there is no default StorageClass (kubeadm, k0s, MicroK8s), local-path-provisioner or
  MicroK8s's hostpath-storage is installed first, outside the timings.
- Every distribution keeps its default add-ons (CoreDNS, metrics-server, Traefik for k3s...):
  they are what a user of it runs.

## Figures

Smaller is better.

| | kib | k3s | k0s | microk8s | kubeadm | kind |
|---|---:|---:|---:|---:|---:|---:|
| Install, download included (s) | 9.3 | 1.8 | 2.1 | 1,292 | 35.7 | 34.9 |
| Disk used by the install (MiB) | 8.0 | 78.0 | 260 | 289 | 1,051 | 347 |
| Start to a Ready node (s) | 0.5 | 13.4 | 25.1 | 28.5 | 26.3 | 48.8 |
| Memory at rest, fresh: anonymous, of its processes (MiB) | 12.0 | 623 | 466 | 483 | 449 | 529 |
| Memory at rest, fresh: PSS of its processes (MiB) | 18.0 | 1,035 | 966 | 804 | 862 | 1,082 |
| CPU at rest, fresh (100% = one vCPU of 4) (%) | 0.06 | 4.47 | 3.59 | 10.61 | 7.11 | 8.00 |
| Processes at rest, fresh | 1 | 18 | 18 | 26 | 26 | 35 |
| Memory at rest after the measures: anonymous, of its processes (MiB) | 173 | 1,899 | 958 | 1,405 | 967 | 1,035 |
| 80 real pods: all Running (s) | 1.7 | 31.7 | 18.4 | 15.5 | 29.5 | 12.7 |
| 1,000 pods, 100 kwok nodes: created (s) | 0.4 | 4.9 | 7.1 | 3.0 | 1.9 | 2.2 |
| 1,000 pods: all scheduled (s) | 0.4 | 18.2 | 21.8 | 19.0 | 18.7 | 18.8 |
| 1,000 pods: all Running (kwok's pace) (s) | 4.8 | 18.2 | 21.8 | 19.1 | 18.8 | 18.8 |
| 1,000 pods: CPU used, machine (CPU·s) | 3.9 | 70.2 | 122 | 84.8 | 50.4 | 57.0 |
| 10,000 pods, 100 kwok nodes: created (s) | 3.6 | 24.1 | failed | 18.1 | 14.4 | 15.8 |
| 10,000 pods: all scheduled (s) | 3.6 | 198 | 201 | 198 | 198 | 198 |
| 10,000 pods: all Running (kwok's pace) (s) | 52.1 | 198 | 201 | 198 | 198 | 198 |
| 10,000 pods: CPU used, machine (CPU·s) | 44.2 | 614 | 919 | 657 | 424 | 461 |
| 10,000 pods: anonymous memory growth of its processes, peak (MiB) | 462 | 1,210 | 1,132 | 1,390 | 1,006 | 1,060 |
| Applications (below): CPU used, machine (CPU·s) | 11.6 | 42.3 | 46.0 | 48.1 | 38.0 | 42.4 |
| Density, max-pods 250: pods Running on the node (pods) | 245 | 242 | 245 | 245 | 245 | 245 |
| Density: time until all Running (s) | 8.3 | 44.0 | 42.9 | 62.4 | 50.1 | 37.8 |
| Density: anonymous memory of its processes, per pod (MiB) | 1.20 | 6.49 | 5.83 | 5.20 | 4.61 | 5.37 |
| Density: its processes, per pod | 2.00 | 3.00 | 3.00 | 3.00 | 3.00 | 3.00 |
| Density: CPU used, machine (CPU·s) | 23.6 | 140 | 129 | 179 | 118 | 113 |

## kib in percent of each

kib's figure divided by the distribution's: 10% means kib needs a tenth; – where either was not measured.

| | k3s | k0s | microk8s | kubeadm | kind |
|---|---:|---:|---:|---:|---:|
| Install, download included | 525% | 443% | <1% | 26% | 27% |
| Disk used by the install | 10% | 3% | 3% | <1% | 2% |
| Start to a Ready node | 4% | 2% | 2% | 2% | <1% |
| Memory at rest, fresh: anonymous, of its processes | 2% | 3% | 2% | 3% | 2% |
| Memory at rest, fresh: PSS of its processes | 2% | 2% | 2% | 2% | 2% |
| CPU at rest, fresh (100% = one vCPU of 4) | 1% | 2% | <1% | <1% | <1% |
| Processes at rest, fresh | 6% | 6% | 4% | 4% | 3% |
| Memory at rest after the measures: anonymous, of its processes | 9% | 18% | 12% | 18% | 17% |
| 80 real pods: all Running | 5% | 9% | 11% | 6% | 14% |
| 1,000 pods, 100 kwok nodes: created | 8% | 5% | 12% | 19% | 17% |
| 1,000 pods: all scheduled | 2% | 2% | 2% | 2% | 2% |
| 1,000 pods: all Running (kwok's pace) | 27% | 22% | 25% | 26% | 26% |
| 1,000 pods: CPU used, machine | 6% | 3% | 5% | 8% | 7% |
| 10,000 pods, 100 kwok nodes: created | 15% | – | 20% | 25% | 23% |
| 10,000 pods: all scheduled | 2% | 2% | 2% | 2% | 2% |
| 10,000 pods: all Running (kwok's pace) | 26% | 26% | 26% | 26% | 26% |
| 10,000 pods: CPU used, machine | 7% | 5% | 7% | 10% | 10% |
| 10,000 pods: anonymous memory growth of its processes, peak | 38% | 41% | 33% | 46% | 44% |
| Applications (below): CPU used, machine | 27% | 25% | 24% | 31% | 27% |
| Density: time until all Running | 19% | 19% | 13% | 17% | 22% |
| Density: anonymous memory of its processes, per pod | 18% | 21% | 23% | 26% | 22% |
| Density: its processes, per pod | 67% | 67% | 67% | 67% | 67% |
| Density: CPU used, machine | 17% | 18% | 13% | 20% | 21% |

## From 10 to 100,000 pods

Seconds until every pod is scheduled, on 1,000 kwok nodes; "> 60 min" where it was not done in an hour.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="compare-curve-dark.svg">
  <img alt="The same figures as the table below, as a curve" src="compare-curve-light.svg">
</picture>

| | kib | k3s | k0s | microk8s | kubeadm | kind |
|---|---:|---:|---:|---:|---:|---:|
| 10 pods | 0.03 | 2.77 | 1.12 | 0.18 | 0.07 | 0.07 |
| 100 pods | 0.09 | 1.15 | 2.16 | 0.86 | 0.59 | 0.53 |
| 1,000 pods | 0.37 | 18.08 | 21.67 | 18.17 | 19.77 | 19.92 |
| 10,000 pods | 3.54 | 198 | 198 | 198 | 198 | 198 |
| 100,000 pods | 34.35 | 2,018 | 2,055 | 2,027 | 1,998 | 1,998 |

| | kib | k3s | k0s | microk8s | kubeadm | kind |
|---|---:|---:|---:|---:|---:|---:|
| 10,000 pods: CPU used, machine (CPU·s) | 49.0 | 776 | 1,819 | 921 | 632 | 612 |
| 100,000 pods: CPU used, machine (CPU·s) | 2,396 | 10,023 | 13,258 | 10,047 | 6,380 | 6,952 |
| 10,000 pods: anonymous memory growth of its processes, peak (MiB) | 409 | 1,373 | 1,165 | 1,475 | 1,027 | 1,022 |
| 100,000 pods: anonymous memory growth of its processes, peak (MiB) | 5,450 | 10,963 | 10,020 | 12,365 | 7,788 | 8,297 |

## Applications

Seconds from `kubectl apply` to done, or failed.

| | kib | k3s | k0s | microk8s | kubeadm | kind |
|---|---:|---:|---:|---:|---:|---:|
| nginx Deployment, 3 replicas, Ready | 3.0 | 3.0 | 3.0 | 3.4 | 3.8 | 3.3 |
| a pod reaches the Service by its IP | 1.4 | 3.1 | 4.0 | 4.2 | 4.0 | 4.0 |
| a pod reaches the Service by its DNS name | 0.3 | 2.0 | 2.0 | 3.2 | 2.0 | 2.0 |
| rolling update to a new image | 8.2 | 5.0 | 5.0 | 6.9 | 6.1 | 5.0 |
| scale to 20 replicas | 2.6 | 3.0 | 4.0 | 4.1 | 4.6 | 4.0 |
| PostgreSQL StatefulSet with a volume, Ready | 4.4 | 11.0 | 16.0 | 12.8 | 13.5 | 10.0 |
| Job, 5 completions | 2.6 | 6.0 | 5.5 | 7.2 | 8.5 | 6.8 |
| CronJob, first run done | 53.2 | 51.2 | 59.4 | 30.8 | 53.5 | 43.2 |

## Not measured, and why

- **k0s**: 10,000 pods, 100 kwok nodes: created: kwok_pods_10000: 1 creates failed: rpc error: code = Unavailable desc = etcdserver: failed to insert row: database is locked
