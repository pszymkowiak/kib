# What it costs

A month (730 h) of on-demand VMs, 4 vCPU / 16 GiB, managed Kubernetes against kib on the same VMs.

Measured (hack/compare.sh, at rest): a Kubernetes worker's own components (kubelet, containerd, kube-proxy, CNI) use **150 MiB**; a kib node agent **13 MiB**, and the kib server, on one of the nodes, **193 MiB** (after 100,000 pods came and went). Managed control planes run off the nodes, paid by the fee.

## memory-bound

| Cloud | Nodes | Managed: nodes | Managed: $/month | kib: nodes | kib: $/month | Saved $/month | Saved |
|---|---:|---:|---:|---:|---:|---:|---:|
| AWS (EKS) | 5 | 5 | 919 | 5 | 846 | 73 | 8% |
| AWS (EKS) | 15 | 15 | 2,611 | 15 | 2,538 | 73 | 3% |
| AWS (EKS) | 50 | 50 | 8,534 | 50 | 8,461 | 73 | 1% |
| GCP (GKE) | 5 | 5 | 690 | 5 | 617 | 73 | 11% |
| GCP (GKE) | 15 | 15 | 1,924 | 15 | 1,851 | 73 | 4% |
| GCP (GKE) | 50 | 50 | 6,242 | 50 | 6,169 | 73 | 1% |
| Azure (AKS Standard) | 5 | 5 | 737 | 5 | 664 | 73 | 10% |
| Azure (AKS Standard) | 15 | 15 | 2,066 | 15 | 1,993 | 73 | 4% |
| Azure (AKS Standard) | 50 | 50 | 6,716 | 50 | 6,643 | 73 | 1% |

## pod-bound

| Cloud | Nodes | Managed: nodes | Managed: $/month | kib: nodes | kib: $/month | Saved $/month | Saved |
|---|---:|---:|---:|---:|---:|---:|---:|
| AWS (EKS) | 5 | 5 | 919 | 2 | 338 | 581 | 63% |
| AWS (EKS) | 15 | 15 | 2,611 | 4 | 677 | 1,934 | 74% |
| AWS (EKS) | 50 | 50 | 8,534 | 12 | 2,031 | 6,503 | 76% |
| GCP (GKE) | 5 | 5 | 690 | 3 | 370 | 320 | 46% |
| GCP (GKE) | 15 | 15 | 1,924 | 7 | 864 | 1,060 | 55% |
| GCP (GKE) | 50 | 50 | 6,242 | 22 | 2,714 | 3,527 | 57% |
| Azure (AKS Standard) | 5 | 5 | 737 | 5 | 664 | 73 | 10% |
| Azure (AKS Standard) | 15 | 15 | 2,066 | 15 | 1,993 | 73 | 4% |
| Azure (AKS Standard) | 50 | 50 | 6,716 | 50 | 6,643 | 73 | 1% |

## The smallest cluster that grows

On Azure, a cluster that is as small as it can be at rest and that a scale set makes larger under
load. East US, on-demand, 730 hours, Azure Retail Prices API on 2026-12-23:

| $ a month | kib, one VM | AKS Free, one node | AKS Standard, one node | kib or AKS Free, one VM of 8 GiB | AKS Free, two nodes of 4 vCPU |
|---|---:|---:|---:|---:|---:|
| VMs | 15.11 (1 × B1ms) | 30.37 (1 × B2s) | 30.37 (1 × B2s) | 66.28 (1 × D2as_v6) | 265.72 (2 × D4as_v6) |
| Disks, 32 GiB Premium SSD (P4) | 5.28 | 5.28 | 5.28 | 5.28 | 10.56 |
| Load balancer, Standard, up to 5 rules | 18.25 | 18.25 | 18.25 | 18.25 | 18.25 |
| Public IPv4 address | 3.65 | 3.65 | 3.65 | 3.65 | 3.65 |
| Control plane | on the VM | 0 | 73.00 | on the VM, or 0 | 0 |
| **Total** | **42.29** | **57.55** | **130.55** | **93.46** | **298.18** |

- A VM more is $20.39 (B1ms), $35.65 (B2s) or $71.56 (D2as_v6) for a full month, VM and disk,
  whichever adds it; the scale set itself is free.
- **B1ms and B2s are burstable**: they sustain 20% of a CPU, and of two at 20% each, and more only
  on credits saved while idle. For a steady load compare sizes with a CPU of their own.
- **One node or two?** Microsoft's documentation asks for at least two nodes in the system pool, of
  4 vCPU or more, and none of the B series
  ([system node pools](https://learn.microsoft.com/azure/aks/use-system-pools)). Azure accepts less:
  its validation of a template passed one node of 2 vCPU and 4 GiB (B2s), and refused those of
  1 vCPU or of 1 to 2 GiB (`SystemPoolSkuTooLow`: B1ms, F1s, B2ats_v2, B2ts_v2). Two newer sizes of
  2 vCPU and 4 GiB went past that check and stopped at our account's quota: with them AKS Free
  would be $54.63 (B2als_v2), or $51.71 on ARM (B2pls_v2). 2026-12-23; nothing was created.
- **Memory left for the pods**, on 2 vCPU and 8 GiB (7,934 MiB seen by Linux). AKS sets 25% of it
  aside, 1,983 MiB, and evicts pods under 100 MiB free
  ([its rule](https://learn.microsoft.com/azure/aks/node-resource-reservations)); its system pods
  come on top. kib sets nothing aside: with the control plane and five small pods on such a VM
  (Google Cloud's e2-standard-2, kib 0.5.67), 7,330 MiB were still available, and the kib process,
  control plane and node agent together, held 33 MiB. On a B1ms (1,893 MiB seen by Linux), the same
  left 1,374 MiB and held 34 MiB. Nothing set aside also means that a pod
  without a memory limit can take the control plane down: set limits.
- **Not the same service**: AKS runs its control plane apart from your VMs, repairs and upgrades it,
  and Standard has an SLA. With kib's one VM, that VM is the control plane: while it is down nothing
  is scheduled, and its disk is the cluster.
- AKS's disk is 128 GiB unless a smaller one is asked for ($19.71 instead of $5.28); the table
  counts the smaller one. Key Vault, which kib's example uses for its secrets, is billed per
  10,000 operations: cents.

## Read before using these figures

- **kib is counted with one control plane, not three**: managed Kubernetes includes a highly
  available control plane (and its SLA, on EKS, GKE and AKS Standard). kib runs three or five
  servers sharing the state by Raft ([ha.md](ha.md)), but these figures do not count them: a
  fair production comparison adds the VMs of two more servers to kib's side. No SLA comes with
  kib.
- **memory-bound**: about 140 MiB a node of 16 GiB is under 1%: below a hundred nodes it saves no
  node, so what is saved is the managed fee, a few percent of the bill and less as it grows.
- **pod-bound**: the saving comes from max-pods: a node of the managed services holds at most
  58 (EKS with the VPC CNI on this size) or 110 (GKE) pods, a kib node 250; AKS's default
  overlay network already allows 250, so on Azure this scenario saves only what memory-bound
  does. It matters only for workloads of many small pods, and EKS's prefix delegation raises
  its limit too.
- Prices are on-demand list prices (December 2026); reservations and spot change the totals, not
  the ratios. Azure's from its Retail Prices API; AWS's and GCP's from price aggregators.

Sources: [EKS pricing](https://aws.amazon.com/eks/pricing/), [GKE pricing](https://cloud.google.com/kubernetes-engine/pricing),
[AKS tiers](https://learn.microsoft.com/azure/aks/free-standard-pricing-tiers), Azure Retail Prices API (prices.azure.com),
[m7a.xlarge](https://calculator.holori.com/aws/ec2/m7a.xlarge/us-east-1), [n2d-standard-4](https://calculator.holori.com/gcp/vm/n2d-standard-4).
