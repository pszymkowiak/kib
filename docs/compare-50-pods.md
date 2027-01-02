# kib against packaged Kubernetes, 50 real pods, on GitHub's machines

Measured on 2027-01-02 by [this run](https://github.com/pszymkowiak/kib/actions/runs/53292534165): each distribution alone on a machine GitHub lends (4 vCPU, 15 GiB, Ubuntu 24.04), cleared of its own container tools, installed as its documentation says and measured by the same script, `hack/compare/run.sh`, 3 times over, each time on another machine. Anyone can run it again: `.github/workflows/benchmark.yml`. No node and no pod is simulated.

Versions: kib 0.5.74, k3s v1.37.4+k3s1, k0s v1.37.4+k0s.0, microk8s v1.35.6 (snap revision 9072, 1.35/stable), kubeadm v1.37.4, kind v0.33.0.

## Figures

The median of the runs. Smaller is better.

| | kib | k3s | k0s | microk8s | kubeadm | kind |
|---|---:|---:|---:|---:|---:|---:|
| Install, download included (s) | 4.15 | 1.94 | 2.92 | 31.3 | 17.4 | 11.3 |
| Disk used by the install (MiB) | 12 | 77 | 261 | 284 | 1,052 | 347 |
| Start to a Ready node (s) | 0.57 | 11.0 | 21.3 | 25.2 | 20.7 | 38.1 |
| Memory at rest, fresh: anonymous, of its processes (MiB) | 5 | 627 | 444 | 476 | 447 | 539 |
| Memory at rest, fresh: PSS of its processes (MiB) | 13 | 1,055 | 944 | 795 | 861 | 1,093 |
| CPU at rest, fresh (100% = one vCPU) (%) | 0.11 | 4.36 | 4.05 | 10.5 | 7.67 | 8.97 |
| Processes at rest, fresh | 1 | 18 | 18 | 26 | 26 | 35 |
| 50 real pods: all Running, their image pulled (s) | 0.60 | 6.03 | 10.3 | 7.88 | 8.19 | 7.18 |
| 50 real pods: CPU used, machine (CPU·s) | 2.42 | 29.2 | 51.8 | 47.1 | 42.8 | 44.6 |
| 50 more, the image there: all Running (s) | 0.38 | 4.43 | 6.62 | 7.39 | 5.76 | 8.38 |
| Memory with 50 pods running: anonymous, of its processes (MiB) | 20 | 1,029 | 813 | 857 | 803 | 930 |
| Memory with 50 pods running: PSS of its processes (MiB) | 29 | 1,472 | 1,358 | 1,206 | 1,265 | 1,506 |
| Applications (below): CPU used, machine (CPU·s) | 8.77 | 30.9 | 41.4 | 51.5 | 40.6 | 41.1 |
| Memory at rest after the measures: anonymous, of its processes (MiB) | 13 | 735 | 542 | 619 | 559 | 630 |

How each is measured is in [compare.md](compare.md#how-it-is-measured), but for the pods: as many as every distribution takes as installed (a node allows 110), 50 at first, their image to be pulled, then, those gone and the applications too, 50 again. The memory with the pods running is that of all the distribution's processes, the pods' included, 30 s after the last one runs.

## kib in percent of each

kib's median divided by the distribution's: 10% means kib needs a tenth.

| | k3s | k0s | microk8s | kubeadm | kind |
|---|---:|---:|---:|---:|---:|
| Install, download included (s) | 214% | 142% | 13% | 24% | 37% |
| Disk used by the install (MiB) | 16% | 5% | 4% | 1% | 3% |
| Start to a Ready node (s) | 5% | 3% | 2% | 3% | 1% |
| Memory at rest, fresh: anonymous, of its processes (MiB) | <1% | 1% | 1% | 1% | <1% |
| Memory at rest, fresh: PSS of its processes (MiB) | 1% | 1% | 2% | 2% | 1% |
| CPU at rest, fresh (100% = one vCPU) (%) | 3% | 3% | 1% | 1% | 1% |
| Processes at rest, fresh | 6% | 6% | 4% | 4% | 3% |
| 50 real pods: all Running, their image pulled (s) | 10% | 6% | 8% | 7% | 8% |
| 50 real pods: CPU used, machine (CPU·s) | 8% | 5% | 5% | 6% | 5% |
| 50 more, the image there: all Running (s) | 8% | 6% | 5% | 7% | 4% |
| Memory with 50 pods running: anonymous, of its processes (MiB) | 2% | 2% | 2% | 2% | 2% |
| Memory with 50 pods running: PSS of its processes (MiB) | 2% | 2% | 2% | 2% | 2% |
| Applications (below): CPU used, machine (CPU·s) | 28% | 21% | 17% | 22% | 21% |
| Memory at rest after the measures: anonymous, of its processes (MiB) | 2% | 2% | 2% | 2% | 2% |

## Applications

Seconds from `kubectl apply` to done, the median; images are pulled.

| | kib | k3s | k0s | microk8s | kubeadm | kind |
|---|---:|---:|---:|---:|---:|---:|
| nginx Deployment, 3 replicas, Ready | 1.26 | 3.37 | 2.61 | 3.56 | 3.85 | 3.67 |
| a pod reaches the Service by its IP | 0.84 | 4.05 | 3.03 | 4.10 | 4.06 | 4.06 |
| a pod reaches the Service by its DNS name | 0.26 | 2 | 2 | 2 | 2 | 2 |
| rolling update to a new image | 1.55 | 4.99 | 5.02 | 5.01 | 4.97 | 4.98 |
| scale to 20 replicas | 0.46 | 2.11 | 3.29 | 3.21 | 4.17 | 4.11 |
| PostgreSQL StatefulSet with a volume, Ready | 4.50 | 10.0 | 9.86 | 11 | 11 | 8 |
| Job, 5 completions | 1.14 | 5.01 | 4.66 | 6.05 | 6.21 | 5.91 |

## From the lowest to the highest

| | kib | k3s | k0s | microk8s | kubeadm | kind |
|---|---:|---:|---:|---:|---:|---:|
| Install, download included (s) | 3 to 4.22 | 1.70 to 2.47 | 2.35 to 3.46 | 15.0 to 35.0 | 16.7 to 19.6 | 8.60 to 308 |
| Disk used by the install (MiB) | 12 | 77 to 78 | 261 | 177 to 284 | 1,052 | 347 |
| Start to a Ready node (s) | 0.43 to 0.58 | 10.7 to 14.1 | 18.2 to 21.5 | 24.3 to 985 | 17.6 to 21.4 | 36.3 to 40.9 |
| Memory at rest, fresh: anonymous, of its processes (MiB) | 5 | 609 to 636 | 443 to 473 | 472 to 506 | 446 to 448 | 532 to 599 |
| Memory at rest, fresh: PSS of its processes (MiB) | 13 to 14 | 1,038 to 1,064 | 942 to 972 | 792 to 827 | 858 to 862 | 1,085 to 1,153 |
| CPU at rest, fresh (100% = one vCPU) (%) | 0.10 to 0.12 | 4 to 4.57 | 2.76 to 4.11 | 9.40 to 11.8 | 6.85 to 8.39 | 7.18 to 10.5 |
| Processes at rest, fresh | 1 | 18 | 18 | 26 | 26 | 35 |
| 50 real pods: all Running, their image pulled (s) | 0.50 to 0.65 | 5.33 to 18.0 | 10.2 to 20.2 | 7.47 to 8.93 | 7.73 to 17.0 | 5.05 to 7.54 |
| 50 real pods: CPU used, machine (CPU·s) | 1.45 to 2.46 | 29.0 to 37.5 | 32.8 to 52.6 | 37.9 to 65.1 | 28.4 to 45.5 | 28.1 to 46.3 |
| 50 more, the image there: all Running (s) | 0.23 to 0.39 | 4.31 to 5.76 | 4.53 to 6.74 | 6.57 to 9.58 | 5.05 to 6.26 | 5.09 to 8.48 |
| Memory with 50 pods running: anonymous, of its processes (MiB) | 20 | 1,019 to 1,037 | 807 to 816 | 843 to 869 | 797 to 805 | 914 to 938 |
| Memory with 50 pods running: PSS of its processes (MiB) | 29 | 1,464 to 1,476 | 1,353 to 1,363 | 1,193 to 1,209 | 1,256 to 1,267 | 1,488 to 1,509 |
| Applications (below): CPU used, machine (CPU·s) | 8.68 to 9.75 | 26.9 to 37.8 | 25.4 to 43.5 | 42.3 to 63.6 | 25.7 to 42.8 | 33.9 to 43.7 |
| Memory at rest after the measures: anonymous, of its processes (MiB) | 13 | 716 to 748 | 534 to 549 | 607 to 621 | 557 to 563 | 628 to 633 |
| nginx Deployment, 3 replicas, Ready (s) | 0.96 to 4.22 | 2.81 to 3.44 | 2.49 to 2.66 | 2.45 to 4.59 | 2.02 to 3.94 | 2.26 to 3.83 |
| a pod reaches the Service by its IP (s) | 0.62 to 2.01 | 4.04 to 4.07 | 3.03 to 3.05 | 3.15 to 4.19 | 3.05 to 4.07 | 3.04 to 4.07 |
| a pod reaches the Service by its DNS name (s) | 0.17 to 0.27 | 2 to 2.01 | 2 to 2.01 | 1.99 to 2.01 | 2 to 2.02 | 2 |
| rolling update to a new image (s) | 1.38 to 3.44 | 4.97 to 5.99 | 3.99 to 5.99 | 3.95 to 5.95 | 3.96 to 4.98 | 3.99 to 5 |
| scale to 20 replicas (s) | 0.31 to 0.55 | 2.10 to 3.07 | 3.12 to 3.31 | 3.09 to 5.25 | 3.01 to 4.18 | 2.29 to 4.63 |
| PostgreSQL StatefulSet with a volume, Ready (s) | 4.23 to 5.84 | 9.98 to 11.0 | 9.01 to 9.91 | 11.0 to 12.0 | 9.03 to 11.0 | 7.86 to 10.5 |
| Job, 5 completions (s) | 1.02 to 1.92 | 4.95 to 7.05 | 4.22 to 5.25 | 5.13 to 6.18 | 4.29 to 6.23 | 5.16 to 5.99 |

One of microk8s's 3 starts took 985 s to a Ready node, for a reason not found; the median leaves it out.

GitHub gives one processor or another, which the times depend on: AMD EPYC 7763 64-Core Processor: kib 2, k0s 2, microk8s 1, kubeadm 2, kind 1; AMD EPYC 9V45 96-Core Processor: k0s 1, kubeadm 1; AMD EPYC 9V74 80-Core Processor: k3s 1; INTEL(R) XEON(R) PLATINUM 8573C: microk8s 1; Intel(R) Xeon(R) 6973P-C: kind 1; Intel(R) Xeon(R) 6975P-C: kib 1, k3s 2, microk8s 1; Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz: kind 1.

