#!/usr/bin/env python3
"""From short runs of hack/compare/run.sh (KIB_CMP_PODS), several of each distribution, a page:
the median of each figure, its lowest and highest, and kib's as a percentage of the others'.
   runs.py DIR PODS DIST...            docs/compare-50-pods.md; DIR holds DIST-N/results.txt*
   runs.py --readme DIR PODS DIST...   the README's table

A figure counts only when the step that measures it is recorded ok; how many runs it stands on
is said when it is not all of them, and what failed is listed under the tables."""
import datetime, glob, json, os, statistics, sys

readme = sys.argv[1] == "--readme"
d, pods, *dists = sys.argv[1 + readme:]
pods = int(pods)


def read(path):
    r, n = {}, 0
    for line in open(os.path.join(path, "results.txt")) if os.path.exists(os.path.join(path, "results.txt")) else []:
        k, _, v = line.rstrip("\n").partition(" ")
        r[k] = v.strip()
    for name, steps in (("bench", [f"real_pods_{pods}"]), ("density", ["density_run"])):
        f = os.path.join(path, f"results.txt.{name}")
        for line in open(f) if os.path.exists(f) else []:
            if line.startswith("{"):
                b = json.loads(line)
                if b.get("running") == b.get("pods") == pods and not b.get("timed_out"):
                    r[f"{name}_running_s"] = str(b["all_running_seconds"])
    return r


RUNS = {x: [read(p) for p in sorted(glob.glob(os.path.join(d, f"{x}-[0-9]*")))] for x in dists}
APPS = [("web_ready", "nginx Deployment, 3 replicas, Ready"), ("svc_ip", "a pod reaches the Service by its IP"),
        ("svc_dns", "a pod reaches the Service by its DNS name"), ("rollout", "rolling update to a new image"),
        ("scale_20", "scale to 20 replicas"), ("postgres", "PostgreSQL StatefulSet with a volume, Ready"),
        ("job", "Job, 5 completions")]
# (label, unit, key, the step it needs); smaller is better for all.
M = [("Install, download included", "s", "install_s", "install"), ("Disk used by the install", "MiB", "disk_mib", "install"),
     ("Start to a Ready node", "s", "ready_s", "node_ready"),
     ("Memory at rest, fresh: anonymous, of its processes", "MiB", "rest_anon_mib", "rest"),
     ("Memory at rest, fresh: PSS of its processes", "MiB", "rest_pss_mib", "rest"),
     ("CPU at rest, fresh (100% = one vCPU)", "%", "rest_cpu_pct", "rest"), ("Processes at rest, fresh", "", "rest_procs", "rest"),
     (f"{pods} real pods: all Running, their image pulled", "s", "bench_running_s", f"real_pods_{pods}"),
     (f"{pods} real pods: CPU used, machine", "CPU·s", f"real{pods}_cpu_s", f"real_pods_{pods}"),
     (f"{pods} more, the image there: all Running", "s", "density_running_s", "density_run"),
     (f"Memory with {pods} pods running: anonymous, of its processes", "MiB", "density_anon_mib", "density_run"),
     (f"Memory with {pods} pods running: PSS of its processes", "MiB", "density_pss_mib", "density_run"),
     ("Applications (below): CPU used, machine", "CPU·s", "apps_cpu_s", "web"),
     ("Memory at rest after the measures: anonymous, of its processes", "MiB", "rest_after_anon_mib", "rest_after")]


def values(x, key, step):
    out = []
    for r in RUNS[x]:
        try:
            v = float(r.get(key, "")) if r.get(step) == "ok" else -1
        except ValueError:
            v = -1
        if v >= 0:
            out.append(v)
    return out


def num(v):
    return f"{v:,.0f}" if v >= 100 or v == int(v) else f"{v:.1f}" if v >= 10 else f"{v:.2f}"


def cell(x, key, step):
    v = values(x, key, step)
    return num(statistics.median(v)) if v else "not measured"


def spread(x, key, step):
    v = values(x, key, step)
    if not v:
        return "not measured"
    t = num(min(v)) + (f" to {num(max(v))}" if num(min(v)) != num(max(v)) else "")
    return t + (f", {len(v)} of {len(RUNS[x])} runs" if len(v) < len(RUNS[x]) else "")


def pct(x, key, step):
    k, o = values("kib", key, step), values(x, key, step)
    if not k or not o or not statistics.median(o):
        return "–"
    q = 100 * statistics.median(k) / statistics.median(o)
    return f"{q:.0f}%" if q >= 1 else "<1%"


def table(cols, rows):
    return "| | " + " | ".join(cols) + " |\n|---|" + "---:|" * len(cols) + "\n" + "".join("| " + " | ".join(r) + " |\n" for r in rows)


def lab(m):
    return m[0] + (f" ({m[1]})" if m[1] else "")


def seen(x, key):
    return sorted({r[key] for r in RUNS[x] if r.get(key)})


others = [x for x in dists if x != "kib"]
RATES = [[lab(m)] + [pct(x, *m[2:]) for x in others] for m in M]
FIGURES = table(dists, [[lab(m)] + [cell(x, *m[2:]) for x in dists] for m in M])
if readme:
    print(FIGURES.replace("Applications (below)", "Applications"))
    sys.exit()
env = os.environ.get
run = f"{env('GITHUB_SERVER_URL')}/{env('GITHUB_REPOSITORY')}/actions/runs/{env('GITHUB_RUN_ID')}" if env("GITHUB_RUN_ID") else None
most = max(map(len, RUNS.values()))
print(f"# kib against packaged Kubernetes, {pods} real pods, on GitHub's machines\n")
print(f"Measured on {datetime.date.today()}" + (f" by [this run]({run})" if run else "") + ": each distribution alone on a machine GitHub lends (" +
      ", ".join(sorted({v for x in dists for v in seen(x, "vm")})) + ", Ubuntu 24.04), cleared of its own container tools, installed as its documentation "
      f"says and measured by the same script, `hack/compare/run.sh`, {most} times over, each time on another machine. Anyone can run it again: "
      "`.github/workflows/benchmark.yml`. No node and no pod is simulated.\n")
print("Versions: " + ", ".join(f"{x} {' / '.join(seen(x, 'dist_version')) or 'not recorded'}" for x in dists) + ".\n")
print("## Figures\n\nThe median of the runs. Smaller is better.\n")
print(FIGURES)
print("How each is measured is in [compare.md](compare.md#how-it-is-measured), but for the pods: as many as every distribution takes as "
      f"installed (a node allows 110), {pods} at first, their image to be pulled, then, those gone and the applications too, {pods} again. The memory "
      "with the pods running is that of all the distribution's processes, the pods' included, 30 s after the last one runs.\n")
if "kib" in dists and others:
    print("## kib in percent of each\n\nkib's median divided by the distribution's: 10% means kib needs a tenth.\n")
    print(table(others, RATES))
print("## Applications\n\nSeconds from `kubectl apply` to done, the median; images are pulled.\n")
print(table(dists, [[t] + [cell(x, f"{k}_s", k) for x in dists] for k, t in APPS]))
print("## From the lowest to the highest\n")
print(table(dists, [[lab(m)] + [spread(x, *m[2:]) for x in dists] for m in M] + [[t + " (s)"] + [spread(x, f"{k}_s", k) for x in dists] for k, t in APPS]))
for x in dists:
    v = values(x, "ready_s", "node_ready")
    if v and max(v) > 5 * statistics.median(v):
        print(f"One of {x}'s {len(v)} starts took {num(max(v))} s to a Ready node, for a reason not found; the median leaves it out.\n")
print("GitHub gives one processor or another, which the times depend on: " +
      "; ".join(f"{c}: " + ", ".join(f"{x} {n}" for x in dists if (n := sum(r.get('cpu') == c for r in RUNS[x]))) for c in sorted({v for x in dists for v in seen(x, 'cpu')})) + ".\n")
bad = [f"- **{x}**, run {n}: " + ("no results" if not r else f"{k} failed: {r.get(k + '_error', 'no reason recorded')}")
       for x in dists for n, r in enumerate(RUNS[x], 1) for k in ([""] if not r else [k for k, v in r.items() if v == "failed"])]
bad += [f"- **{x}**: no run" for x in dists if not RUNS[x]]
if bad:
    print("## What failed\n\n" + "\n".join(bad))
