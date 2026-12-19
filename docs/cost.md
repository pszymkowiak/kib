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
