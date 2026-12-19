#!/usr/bin/env python3
"""From the results of hack/compare.sh: docs/compare.md (every figure), and with --readme
the README's table, kib as a percentage of each distribution.
   report.py DIR DIST...            > docs/compare.md
   report.py --readme DIR DIST...   the README section

A figure is shown only when the step that measures it is recorded ok and its value is a
measurement (present, a number, not negative); anything else is shown as "failed" (the
step failed: its reason is listed under the tables), "not run" (the cluster never came up,
or the step was not reached) or "not measured" (no value was recorded). Nothing is
estimated or carried over from another run."""
import json, os, re, sys

readme = sys.argv[1] == "--readme"
args = sys.argv[2:] if readme else sys.argv[1:]
d, dists = args[0], args[1:]


def read_kv(path):
    r = {}
    for line in open(path) if os.path.exists(path) else []:
        k, _, v = line.rstrip("\n").partition(" ")
        if k:
            r[k] = v.strip()
    return r


def read_json(path):
    out = []
    for line in open(path) if os.path.exists(path) else []:
        if line.startswith("{"):
            try:
                out.append(json.loads(line))
            except ValueError:
                pass
    return out


R = {x: read_kv(os.path.join(d, f"{x}.txt")) for x in dists}
B = {x: read_json(os.path.join(d, f"{x}.txt.bench")) for x in dists}
D = {x: read_json(os.path.join(d, f"{x}.txt.density")) for x in dists}
CURVE = {x: {b["pods"]: b for b in read_json(os.path.join(d, f"{x}.txt.curve")) if "pods" in b} for x in dists}


class Miss(str):
    """Why a cell holds no figure: "failed", "not run" or "not measured", and the note."""
    def __new__(cls, label, why=""):
        m = str.__new__(cls, label)
        m.why = why
        return m


UP = ["install", "start", "api_up", "node_ready", "sa_ready"]
ERR = re.compile(r"error|fail|panic|refused|timed out|not found|denied|no such", re.I)


def reason(x, step):
    """Why a step failed: as run.sh recorded it, else from its section of the run's log."""
    if R[x].get(f"{step}_error"):
        return R[x][f"{step}_error"]
    lines, on = [], False
    for p in (f"{x}.run.log", f"{x}.curve.log"):
        for line in open(os.path.join(d, p), errors="replace") if os.path.exists(os.path.join(d, p)) else []:
            if line.startswith("== "):
                on = line.startswith(f"== {step}:")
                continue
            if on and line.strip() and not re.fullmatch(r"[a-z0-9_]+ [-0-9.]*", line.strip()):
                lines.append(" ".join(line.split()))
    if not lines:
        return "no reason recorded"
    m = max((i for i, l in enumerate(lines) if ERR.search(l)), default=len(lines) - 1)
    return " ".join(lines[m:m + 2])[:300]


def aborted(x):
    """The step at which the cluster did not come up, if it did not: nothing after it counts."""
    if R[x].get("aborted"):
        return R[x]["aborted"]
    return next((s for s in UP if R[x].get(s) == "failed"), None)


def gate(x, steps):
    """None when every step is ok, else the Miss for the first that is not."""
    a = aborted(x)
    for s in steps:
        if a and s not in UP[:UP.index(a) + 1]:
            return Miss("not run", f"the cluster did not come up ({a} failed)")
        st = R[x].get(s)
        if st == "ok":
            continue
        if st is None:
            if not R[x]:
                return Miss("not run", "no results")
            return Miss("not run", f"step {s} has no result")
        return Miss("failed", f"{s} failed: {reason(x, s)}")
    return None


# The figures run.sh measures differently since method 2 (memory peaks: of the distribution's
# cgroups, no longer the machine's `free`): from older results they are not shown.
METHOD = "2"
CHANGED = re.compile(r".*_peak_mib")


def num(x, key, steps=()):
    """A recorded figure, or the Miss saying why there is none."""
    g = gate(x, steps)
    if g is not None:
        return g
    if CHANGED.fullmatch(key) and R[x].get("method") != METHOD:
        return Miss("not measured", f"{key} is from an older run.sh, which measured it machine-wide")
    v = R[x].get(key)
    if v is None or v == "":
        return Miss("not measured", f"{key} not recorded")
    try:
        f = float(v)
    except ValueError:
        return Miss("not measured", f"{key} is not a number: {v!r}")
    if f < 0:
        return Miss("not measured", f"{key} is negative ({v}): not a measurement")
    return f


# What each bench figure needs to be a measurement: every pod created, scheduled or Running.
NEEDS = {"create_seconds": "errors", "all_scheduled_seconds": "scheduled", "all_running_seconds": "running"}


def bench_ok(b, key):
    if b.get("timed_out"):
        return f"timed out ({b.get('scheduled', 0)} of {b.get('pods')} scheduled, {b.get('running', 0)} Running)"
    if key not in b:
        return f"{key} not in the result"
    need = NEEDS.get(key)
    if need == "errors" and b.get("errors"):
        return f"{b['errors']} creates failed: {b.get('first_error', '')}"
    if need in ("scheduled", "running") and b.get(need) != b.get("pods"):
        return f"{b.get(need)} of {b.get('pods')} pods {need}"
    return None


def bench(x, pods, key, step):
    g = gate(x, [step])
    if g is not None:
        return g
    for b in B[x]:
        if b.get("pods") == pods:
            bad = bench_ok(b, key)
            return Miss("failed", f"{step}: {bad}") if bad else float(b[key])
    return Miss("not measured", f"no result of {pods} pods in {x}.txt.bench")


def dens(x, key):
    g = gate(x, ["density_maxpods", "density_run"])
    if g is not None:
        return g
    if not D[x]:
        return Miss("not measured", f"no result in {x}.txt.density")
    bad = bench_ok(D[x][-1], key)
    return Miss("failed", f"density_run: {bad}") if bad else float(D[x][-1][key])


APPS = [("web_ready", "nginx Deployment, 3 replicas, Ready"), ("svc_ip", "a pod reaches the Service by its IP"),
        ("svc_dns", "a pod reaches the Service by its DNS name"), ("rollout", "rolling update to a new image"),
        ("scale_20", "scale to 20 replicas"), ("postgres", "PostgreSQL StatefulSet with a volume, Ready"),
        ("job", "Job, 5 completions"), ("cronjob", "CronJob, first run done")]

# (label, getter, unit, digits); smaller is better for all.
M = [
    ("Install, download included", lambda x: num(x, "install_s", ["install"]), "s", 1),
    ("Disk used by the install", lambda x: num(x, "disk_mib", ["install"]), "MiB", 1),
    ("Start to a Ready node", lambda x: num(x, "ready_s", UP[:4]), "s", 1),
    ("Memory at rest, fresh: anonymous, of its processes", lambda x: num(x, "rest_anon_mib", ["rest"]), "MiB", 1),
    ("Memory at rest, fresh: PSS of its processes", lambda x: num(x, "rest_pss_mib", ["rest"]), "MiB", 1),
    ("CPU at rest, fresh (100% = one vCPU of 4)", lambda x: num(x, "rest_cpu_pct", ["rest"]), "%", 2),
    ("Processes at rest, fresh", lambda x: num(x, "rest_procs", ["rest"]), "", 0),
    ("Memory at rest after the measures: anonymous, of its processes", lambda x: num(x, "rest_after_anon_mib", ["rest_after"]), "MiB", 1),
    ("80 real pods: all Running", lambda x: bench(x, 80, "all_running_seconds", "real_pods_80"), "s", 1),
    ("1,000 pods, 100 kwok nodes: created", lambda x: bench(x, 1000, "create_seconds", "kwok_pods_1000"), "s", 1),
    ("1,000 pods: all scheduled", lambda x: bench(x, 1000, "all_scheduled_seconds", "kwok_pods_1000"), "s", 1),
    ("1,000 pods: all Running (kwok's pace)", lambda x: bench(x, 1000, "all_running_seconds", "kwok_pods_1000"), "s", 1),
    ("1,000 pods: CPU used, machine", lambda x: num(x, "kwok1000_cpu_s", ["kwok_pods_1000"]), "CPU·s", 1),
    ("10,000 pods, 100 kwok nodes: created", lambda x: bench(x, 10000, "create_seconds", "kwok_pods_10000"), "s", 1),
    ("10,000 pods: all scheduled", lambda x: bench(x, 10000, "all_scheduled_seconds", "kwok_pods_10000"), "s", 1),
    ("10,000 pods: all Running (kwok's pace)", lambda x: bench(x, 10000, "all_running_seconds", "kwok_pods_10000"), "s", 1),
    ("10,000 pods: CPU used, machine", lambda x: num(x, "kwok10000_cpu_s", ["kwok_pods_10000"]), "CPU·s", 1),
    ("10,000 pods: anonymous memory growth of its processes, peak", lambda x: num(x, "kwok10000_peak_mib", ["kwok_pods_10000"]), "MiB", 1),
    ("Applications (below): CPU used, machine", lambda x: num(x, "apps_cpu_s", ["web"] + [k for k, _ in APPS]), "CPU·s", 1),
    ("Density, max-pods 250: pods Running on the node", lambda x: num(x, "density_node_pods", ["density_maxpods", "density_run"]), "pods", 0),
    ("Density: time until all Running", lambda x: dens(x, "all_running_seconds"), "s", 1),
    ("Density: anonymous memory of its processes, per pod", lambda x: num(x, "density_anon_per_pod_mib", ["density_maxpods", "density_run"]), "MiB", 2),
    ("Density: its processes, per pod", lambda x: num(x, "density_procs_per_pod", ["density_maxpods", "density_run"]), "", 2),
    ("Density: CPU used, machine", lambda x: num(x, "density_cpu_s", ["density_maxpods", "density_run"]), "CPU·s", 1),
]
vm = next((R[x]["vm"] for x in dists if "vm" in R[x]), "?")
others = [x for x in dists if x != "kib"]
NOTES = {}  # dist -> {reason: [labels]}


def fmt(v, digits=1, x=None, label=None):
    if isinstance(v, Miss):
        if x is not None:
            NOTES.setdefault(x, {}).setdefault(v.why, []).append(label)
        return str(v)
    return f"{v:,.0f}" if abs(v) >= 100 or digits == 0 else f"{v:.{digits}f}"


def table(cols, rows):
    out = "| | " + " | ".join(cols) + " |\n|---|" + "---:|" * len(cols) + "\n"
    return out + "".join(f"| {r[0]} | " + " | ".join(r[1:]) + " |\n" for r in rows)


def pct(k, o):
    if isinstance(k, Miss) or isinstance(o, Miss) or o <= 0:
        return "–"
    return f"{100 * k / o:.0f}%" if k / o >= 0.01 else "<1%"


# Counts that are not costs (pods Running) are left out of the percentages.
COSTS = [(lab, f, unit) for lab, f, unit, _ in M if unit != "pods"]

if readme:
    rows = [[f"{lab}" + (f" ({unit})" if unit else "")] + [pct(f("kib"), f(x)) for x in others] for lab, f, unit in COSTS]
    print(f"kib's figure as a percentage of each distribution's (smaller is better; 50% = half), on identical Azure VMs "
          f"({vm}, Ubuntu 24.04); – where either figure was not measured. Every figure, how it is measured, and what failed: "
          f"[docs/compare.md](docs/compare.md).\n")
    print(table(others, rows))
    print('\n<picture>\n  <source media="(prefers-color-scheme: dark)" srcset="docs/compare-curve-dark.svg">\n'
          '  <img alt="Seconds until 10 to 100,000 pods are scheduled, per distribution; the figures are in docs/compare.md" src="docs/compare-curve-light.svg">\n</picture>\n')
    sys.exit()


def version(x):
    dv, sv = R[x].get("dist_version", ""), R[x].get("server_version", "")
    if dv and sv and sv not in dv:
        return f"{x} {dv} (API server {sv})"
    if dv or sv:
        return f"{x} {dv or sv}"
    return f"{x}: not recorded"


out = [f"# kib against packaged Kubernetes\n\nEach distribution alone on a fresh Azure VM (Standard_D4as_v6: {vm}, Ubuntu 24.04, "
       "Premium SSD), installed as its documentation says and measured by the same script, `hack/compare/run.sh`. "
       "Reproduce: `hack/compare.sh up && hack/compare.sh run && hack/compare.sh curve && hack/compare.sh report`.\n\n"
       "Versions: " + ", ".join(version(x) for x in dists) + ".\n"]
out.append("""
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
""")
out.append("\n## Figures\n\nSmaller is better.\n\n")
out.append(table(dists, [[f"{lab}" + (f" ({unit})" if unit else "")] + [fmt(f(x), dg, x, lab) for x in dists] for lab, f, unit, dg in M]))
if "kib" in dists and others:
    out.append("\n## kib in percent of each\n\nkib's figure divided by the distribution's: 10% means kib needs a tenth; – where either was not measured.\n\n")
    out.append(table(others, [[f"{lab}"] + [pct(f("kib"), f(x)) for x in others] for lab, f, unit in COSTS]))

SIZES = (10, 100, 1000, 10000, 100000)
if any(CURVE.values()) or any(R[x].get("curve_nodes") for x in dists):
    out.append("\n## From 10 to 100,000 pods\n\nSeconds until every pod is scheduled, on 1,000 kwok nodes; "
               "\"> 60 min\" where it was not done in an hour.\n\n"
               '<picture>\n  <source media="(prefers-color-scheme: dark)" srcset="compare-curve-dark.svg">\n'
               '  <img alt="The same figures as the table below, as a curve" src="compare-curve-light.svg">\n</picture>\n\n')

    def cv(x, n):
        lab = f"curve, {n:,} pods"
        g = gate(x, [f"curve_{n}"])
        if g is not None:
            return fmt(g, x=x, label=lab)
        b = CURVE[x].get(n)
        if not b:
            return fmt(Miss("not measured", f"no result of {n:,} pods in {x}.txt.curve"), x=x, label=lab)
        if b.get("timed_out") or b.get("scheduled") != b.get("pods"):
            return f"> 60 min ({b.get('scheduled', 0):,} scheduled)"
        return fmt(float(b["all_scheduled_seconds"]), 2)

    def cn(x, n, key):
        lab = f"curve, {n:,} pods: " + ("CPU used" if key == "cpu_s" else "memory growth, peak")
        v = num(x, f"curve{n}_{key}", [f"curve_{n}"])
        if not isinstance(v, Miss) and not CURVE[x].get(n):
            v = Miss("not measured", f"no result of {n:,} pods in {x}.txt.curve")
        return fmt(v, x=x, label=lab)

    out.append(table(dists, [[f"{n:,} pods"] + [cv(x, n) for x in dists] for n in SIZES]))
    out.append("\n" + table(dists, [[f"{n:,} pods: CPU used, machine (CPU·s)"] + [cn(x, n, "cpu_s") for x in dists] for n in (10000, 100000)]
                            + [[f"{n:,} pods: anonymous memory growth of its processes, peak (MiB)"] + [cn(x, n, "peak_mib") for x in dists] for n in (10000, 100000)]))
    # The kwok nodes: the curve is meant on 1,000 Ready ones; say where that was not verified.
    short = []
    for x in dists:
        if aborted(x) or not CURVE[x]:
            continue
        counts = [R[x].get(f"curve{n}_nodes_ready") for n in SIZES]
        if R[x].get("curve_nodes") == "ok":
            continue
        known = [c for c in counts if c not in (None, "")]
        short.append(f"{x}: " + (f"kwok nodes Ready before each size: {', '.join(known)} of 1,000" if known
                                 else "not all 1,000 kwok nodes were Ready when the wait ended (the count was not recorded)"))
    if short:
        out.append("\nThe pods were scheduled on fewer than 1,000 Ready kwok nodes, or on an unverified number, for: "
                   + "; ".join(short) + ".\n")

out.append("\n## Applications\n\nSeconds from `kubectl apply` to done, or failed.\n\n")
out.append(table(dists, [[lab] + [fmt(num(x, f"{k}_s", [k]), 1, x, lab) for x in dists] for k, lab in APPS]))

# Why each missing figure is missing, per distribution; a cluster that never came up in one line.
if NOTES:
    out.append("\n## Not measured, and why\n\n")
    for x in dists:
        if x not in NOTES:
            continue
        a = aborted(x)
        if a:
            t = R[x].get(f"{a}_s")
            out.append(f"- **{x}**: {a} failed" + (f" after {float(t):,.0f} s" if t else "") +
                       f", so the cluster never came up and no figure after it is shown: {reason(x, a)}\n")
            continue
        for why, labels in NOTES[x].items():
            out.append(f"- **{x}**: {'; '.join(dict.fromkeys(labels))}: {why}\n")
print("".join(out), end="")
