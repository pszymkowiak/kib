#!/usr/bin/env python3
"""How many VMs kib-gcp-size (cloud-init/lib.sh) asks Google Cloud for, on cases made by hand:
its jq program, taken from the script, run on nodes, pods and usage written here. Needs jq."""
import json
import os
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(here, "cloud-init", "lib.sh")) as f:
    script = f.read().split("gcp_size_script() {", 1)[1]
tmp = tempfile.TemporaryDirectory()
X = tmp.name
prog = os.path.join(X, "size.jq")
with open(prog, "w") as f:
    f.write(script.split("--argjson target \"${KIB_CPU_TARGET:-60}\" '", 1)[1].split("') || continue", 1)[0])


def node(n, server=False, cpu="2", mem="8Gi"):
    labels = {"node-role.kubernetes.io/control-plane": ""} if server else {}
    return {"metadata": {"name": n, "labels": labels}, "status": {"allocatable": {"cpu": cpu, "memory": mem, "pods": "110"}}}


def pod(cpu=None, mem=None, node="s", waits=False, ds=False, msg="0/1 nodes are available: 1 Insufficient cpu."):
    r = {k: v for k, v in (("cpu", cpu), ("memory", mem)) if v}
    return {
        "metadata": {"namespace": "default", "name": "p", "ownerReferences": [{"kind": "DaemonSet" if ds else "ReplicaSet"}]},
        "spec": {"nodeName": node, "containers": [{"resources": {"requests": r}} if r else {}]},
        "status": {"conditions": [{"type": "PodScheduled", "status": "False", "message": msg}] if waits else []},
    }


# `used` CPUs and `mem` bytes on each machine, of which `own` are its system's, the rest its pods'.
def want(nodes, pods, used, mem=1e9, target=60, server_cpus=0, node_cpus=0, own=(0, 0)):
    def seen(cpu, u):
        work = {"cpu": 10 + (cpu - 100) * (u - own[0]) / u if u else 10, "mem": mem - own[1]}
        return {"cpu": cpu, "at": (cpu > 100) * 60000, "mem": mem, "pods": {"default/work": work}}
    now = {n["metadata"]["name"]: seen(100 + 60 * u, u) for n, u in zip(nodes, used)}
    before = {n["metadata"]["name"]: seen(100, u) for n, u in zip(nodes, used)}
    a = ["jq", "-n", "--argjson", "target", str(target), "--argjson", "server_cpus", str(server_cpus), "--argjson", "node_cpus", str(node_cpus)]
    for k, v in (("nodes", {"items": nodes}), ("pods", {"items": pods}), ("now", now), ("before", before)):
        with open(f"{X}/{k}.json", "w") as f:
            json.dump(v, f)
        a += ["--slurpfile", k, f"{X}/{k}.json"]
    r = subprocess.run(a + ["-f", prog], capture_output=True, text=True)
    return r.stdout.strip() or r.stderr[:300]


s = node("s", True)
small = [node("s", True, mem="1959Mi")] + [node(f"g{i}", mem="1959Mi") for i in range(1, 5)]
micro = [node("s", True, mem="970Mi"), node("g1", mem="970Mi")]
mib = 2**20
g = [node(f"g{i}") for i in range(1, 5)]
label = "0/1 nodes are available: 1 node(s) didn't match"
bad = 0
for name, exp, got in [
    ("nothing to do", 0, want([s], [pod()] * 5, [0.05])),
    ("CPU of the only VM at 55%, target 60", 0, want([s], [], [1.1])),
    ("CPU of the only VM full", 1, want([s], [], [2])),
    ("two VMs full", 3, want([s, g[0]], [], [2, 2])),
    ("five VMs idle", 0, want([s] + g, [pod()] * 9, [0.03] * 5)),
    ("memory: 7 of 8 GiB used", 1, want([s], [], [0.05], mem=7 * 2**30)),
    ("three pods of 60%: a VM each", 2, want([s], [pod("1200m")] + [pod("1200m", node=None, waits=True)] * 2, [0.1])),
    ("same, all placed: stays", 2, want([s] + g[:2], [pod("1200m"), pod("1200m", node="g1"), pod("1200m", node="g2")], [0.1] * 3)),
    ("ten pods of 850m", 4, want([s], [pod("850m")] * 10, [0.1])),
    ("a pod larger than any VM does not count", 0, want([s], [pod("4", node=None, waits=True)], [0.1])),
    ("a pod kept out by a label does not add for ever", 0, want([s], [pod("1", node=None, waits=True, msg=label)], [0.1])),
    ("DaemonSet of 1 CPU leaves room for one pod of 900m", 1, want([s], [pod("1", ds=True), pod("900m"), pod("900m")], [0.1])),
    ("requests of memory", 1, want([s], [pod("10m", "5Gi"), pod("10m", "5Gi")], [0.1])),
    ("120 pods without requests", 1, want([s], [pod()] * 120, [0.1])),
    # An e2-small shows 2 CPUs and sustains half of one.
    ("e2-small held at what it sustains", 1, want([s], [pod()], [0.5], server_cpus=0.5, node_cpus=0.5)),
    ("e2-small in a burst, at 2 CPUs", 1, want([s], [pod()], [2], server_cpus=0.5, node_cpus=0.5)),
    ("same, not known to share its CPUs", 0, want([s], [pod()], [0.5])),
    ("e2-small idle", 0, want([s], [pod()], [0.08], server_cpus=0.5, node_cpus=0.5)),
    ("two e2-small held", 3, want([s, g[0]], [pod()] * 2, [0.5, 0.5], server_cpus=0.5, node_cpus=0.5)),
    # What a VM's own system uses goes with it: it holds no other VM.
    ("five idle e2-small, 480 MiB of system each", 0, want(small, [pod()], [0.05] * 5, mem=500 * mib, own=(0.04, 480 * mib), server_cpus=0.5, node_cpus=0.5)),
    ("two idle e2-micro, 430 MiB of system each", 0, want(micro, [pod()], [0.05] * 2, mem=450 * mib, own=(0.04, 430 * mib), server_cpus=0.25, node_cpus=0.25)),
    ("five e2-small held, their system busy too", 5, want(small, [pod()], [0.5] * 5, mem=500 * mib, own=(0.2, 480 * mib), server_cpus=0.5, node_cpus=0.5)),
    ("the same VMs full of pods", 5, want(small, [pod()], [0.05] * 5, mem=1600 * mib, own=(0.04, 480 * mib), server_cpus=0.5, node_cpus=0.5)),
    ("an e2-small beside a server with its own CPUs", 1, want([s], [], [1.5], node_cpus=0.5)),
]:
    ok = str(exp) == got
    bad += not ok
    print("ok  " if ok else "BAD ", name, "->", got, "" if ok else f"(wanted {exp})")
sys.exit(bool(bad))
