#!/usr/bin/env python3
"""What a cluster costs a month on AWS, GCP and Azure, managed Kubernetes (EKS, GKE, AKS)
against kib on the same VMs, from the figures hack/compare.sh measured.
   cost.py DIR OUT_PREFIX     writes OUT_PREFIX.md and OUT_PREFIX-<scenario>-<mode>.svg

Two scenarios, because where the saving comes from depends on the workload:
  memory-bound  the pods fill the nodes' memory: kib saves the memory its agent does not use
                (the control plane's and each node's components) and the managed fee
  pod-bound     many small pods: a node holds max-pods of them (EKS's VPC CNI: 58 on a
                4 vCPU node; GKE: 110; AKS: 250 with its default Azure CNI Overlay), kib 250
"""
import json, math, os, sys

d, prefix = sys.argv[1], sys.argv[2]
HOURS = 730  # a month, as the clouds bill it

# On-demand Linux prices of a 4 vCPU / 16 GiB AMD VM, December 2026, and the fee of the
# managed control plane (per cluster). Sources in the output.
CLOUDS = {
    "AWS":   dict(vm="m7a.xlarge", vm_h=0.2318, fee_h=0.10, managed="EKS", max_pods=58),
    "GCP":   dict(vm="n2d-standard-4", vm_h=0.169, fee_h=0.10, managed="GKE", max_pods=110),
    "Azure": dict(vm="Standard_D4as_v6", vm_h=0.182, fee_h=0.10, managed="AKS Standard", max_pods=250),
}
NODE_MIB = 16384
KIB_MAX_PODS = 250

def read(x):
    r = {}
    for f in (f"{x}.main.txt", f"{x}.curvemeta.txt", f"{x}.final.txt", f"{x}.txt"):
        p = os.path.join(d, f)
        for line in open(p) if os.path.exists(p) else []:
            k, _, v = line.strip().partition(" ")
            r[k] = v
    return r

def by_proc(r):
    out = {}
    for item in r.get("rest_by_proc", "").split():
        name, _, mib = item.rpartition(":")
        out[name.split("(")[0]] = float(mib)
    return out

K, B = read("kubeadm"), read("kib")
kp, bp = by_proc(K), by_proc(B)
# A worker's own components on Kubernetes (what every node runs), from kubeadm's at rest:
NODE_PARTS = ("kubelet", "containerd", "containerd-shim", "containerd-shim-runc-v2", "kube-proxy", "flanneld", "pause")
k8s_node = sum(v for n, v in kp.items() if n.startswith(NODE_PARTS))
k8s_total = float(K.get("rest_anon_mib", 0) or 0)
# kib's server, after the 100,000-pod curve (the most it held at rest), on one of the nodes;
# a node runs only the agent: kib's footprint fresh, as measured at rest before any load.
kib_total = float(B.get("rest_anon_mib", 0) or 0)
kib_node = float(os.environ.get("KIB_NODE_MIB", "13"))

def nodes_kib(n, cloud, scenario):
    c = CLOUDS[cloud]
    if scenario == "pod-bound":
        pods = n * c["max_pods"]
        return max(1, math.ceil(pods / KIB_MAX_PODS))
    usable_k8s = n * (NODE_MIB - k8s_node)
    return max(1, math.ceil((usable_k8s + kib_total) / (NODE_MIB - kib_node)))

def month(cloud, n, kib):
    c = CLOUDS[cloud]
    return (n * c["vm_h"] + (0 if kib else c["fee_h"])) * HOURS

rows = []
md = [f"# What it costs\n\nA month ({HOURS} h) of on-demand VMs, 4 vCPU / 16 GiB, managed Kubernetes against kib on the same VMs.\n\n"
      f"Measured (hack/compare.sh, at rest): a Kubernetes worker's own components (kubelet, containerd, kube-proxy, CNI) use "
      f"**{k8s_node:.0f} MiB**; a kib node agent **{kib_node:.0f} MiB**, and the kib server, on one of the nodes, **{kib_total:.0f} MiB** "
      f"(after 100,000 pods came and went). Managed control planes run off the nodes, paid by the fee.\n\n"]
for scenario in ("memory-bound", "pod-bound"):
    md.append(f"## {scenario}\n\n")
    md.append("| Cloud | Nodes | Managed: nodes | Managed: $/month | kib: nodes | kib: $/month | Saved $/month | Saved |\n|---|---:|---:|---:|---:|---:|---:|---:|\n")
    for cloud in CLOUDS:
        for n in (5, 15, 50):
            nk = nodes_kib(n, cloud, scenario)
            a, b = month(cloud, n, False), month(cloud, nk, True)
            md.append(f"| {cloud} ({CLOUDS[cloud]['managed']}) | {n} | {n} | {a:,.0f} | {nk} | {b:,.0f} | {a - b:,.0f} | {100 * (a - b) / a:.0f}% |\n")
            rows.append(dict(scenario=scenario, cloud=cloud, nodes=n, managed=a, kib=b, kib_nodes=nk))
    md.append("\n")
md.append("""## Read before using these figures

- **kib runs one control plane, not three**: managed Kubernetes includes a highly available
  control plane (and its SLA, on EKS, GKE and AKS Standard). kib has no HA yet; a fair
  production comparison adds kib's two standby servers when it has them.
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
""")
open(prefix + ".md", "w").write("".join(md))

# Curves: $/month against the managed cluster's node count, 1 to 60, one chart per scenario,
# managed (solid) and kib (dashed) per cloud.
SLOTS = [("#257de0", "#338ced"), ("#f47230", "#e76624"), ("#00b894", "#00a888")]
MODES = {"light": dict(bg="#ffffff", text="#191919", muted="#666666", grid="#e6e6e6"),
         "dark": dict(bg="#191919", text="#efefef", muted="#9c9c9c", grid="#333333")}
W, H, L, R, T, Bm = 760, 420, 70, 170, 40, 52
NS = list(range(1, 61))
for scenario in ("memory-bound", "pod-bound"):
    series = []
    for i, cloud in enumerate(CLOUDS):
        series.append((cloud, CLOUDS[cloud]["managed"], i, False, [month(cloud, n, False) for n in NS]))
        series.append((cloud, "kib", i, True, [month(cloud, nodes_kib(n, cloud, scenario), True) for n in NS]))
    top = max(max(v) for *_, v in series)
    step = 10 ** math.floor(math.log10(top)); top = math.ceil(top / step) * step
    X = lambda n: L + (n - 1) / (NS[-1] - 1) * (W - L - R)
    Y = lambda v: T + (1 - v / top) * (H - T - Bm)
    for mode, c in MODES.items():
        out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" font-family="-apple-system,Segoe UI,Helvetica,Arial,sans-serif" font-size="12">',
               f'<rect width="{W}" height="{H}" fill="{c["bg"]}"/>',
               f'<text x="{L}" y="22" fill="{c["text"]}" font-size="14" font-weight="600">$ a month, {scenario}: managed Kubernetes (solid) and kib (dashed)</text>']
        for k in range(0, 6):
            v = top * k / 5
            out.append(f'<line x1="{L}" x2="{W - R}" y1="{Y(v):.1f}" y2="{Y(v):.1f}" stroke="{c["grid"]}"/>')
            out.append(f'<text x="{L - 8}" y="{Y(v) + 4:.1f}" fill="{c["muted"]}" text-anchor="end">${v:,.0f}</text>')
        for n in (1, 5, 15, 30, 50, 60):
            out.append(f'<text x="{X(n):.1f}" y="{H - Bm + 18}" fill="{c["muted"]}" text-anchor="middle">{n}</text>')
        out.append(f'<text x="{(L + W - R) / 2:.1f}" y="{H - 12}" fill="{c["muted"]}" text-anchor="middle">nodes of the managed cluster (kib: as many as the same pods need)</text>')
        ends = []
        for cloud, name, i, dashed, vals in series:
            col = SLOTS[i][0 if mode == "light" else 1]
            path = " ".join(f"{'M' if j == 0 else 'L'}{X(n):.1f},{Y(v):.1f}" for j, (n, v) in enumerate(zip(NS, vals)))
            dash = 'stroke-dasharray="6 4"' if dashed else ""
            out.append(f'<path d="{path}" fill="none" stroke="{col}" stroke-width="2" {dash} stroke-linejoin="round"/>')
            for n, v in zip(NS, vals):
                if n in (5, 15, 50):
                    out.append(f'<circle cx="{X(n):.1f}" cy="{Y(v):.1f}" r="4" fill="{col}" stroke="{c["bg"]}" stroke-width="2"><title>{cloud} {name}, {n} nodes: ${v:,.0f}/month</title></circle>')
            ends.append([Y(vals[-1]), f"{cloud} {name}", vals[-1]])
        ends.sort()
        for k in range(1, len(ends)):
            ends[k][0] = max(ends[k][0], ends[k - 1][0] + 14)
        for y, label, v in ends:
            out.append(f'<text x="{W - R + 10}" y="{y + 4:.1f}" fill="{c["text"]}">{label} ${v:,.0f}</text>')
        out.append("</svg>")
        open(f"{prefix}-{scenario}-{mode}.svg", "w").write("\n".join(out))
json.dump(rows, open(prefix + ".json", "w"), indent=1)
print(f"k8s node parts {k8s_node:.0f} MiB, kib {kib_total:.0f} MiB")
