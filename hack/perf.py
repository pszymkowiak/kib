#!/usr/bin/env python3
"""What kib costs, measured on this machine: one line of JSON per run, for comparing two builds.

  hack/perf.py [--runs N] [--only node,api,start] [--out FILE] NAME=KIB...
        each KIB (a static linux binary) in turn, N times: A B C, then B C A, then C A B...
  hack/perf.py --compare FILE A B [C...]     medians, each against the one before it, and the noise
  hack/perf.py --noise FILE A                what a build seems to gain on itself (runs of A alone)

The three parts of a run:
  node   a server and a node agent, two processes in one privileged container: their memory and
         CPU at rest, empty, with 60 idle pods, then with 30 more that each serve HTTP and are
         probed every 10 s; the inits' memory; the time from a pod's creation to Running, one by
         one and 20 at once (image there)
  api    a server on this host, over TLS, its log synced (--log-sync fsync), with 100 simulated
         nodes: writes, reads, lists, one change to 200 watchers, 10,000 pods made, scheduled and
         running, its peak memory, and its start again on that state
  start  the binary's size; a server's start on an empty state

A run alone takes under two minutes, most of it waiting; two builds five times each, about seven:
up to --jobs parts are under way at once, but what is timed or loads the machine has it to itself,
once it is quiet (what was timed while others worked is left out), and the CPU at rest is read only
while nothing else here works. Processes are kept on
CPUs of their own: kib on 2-5 (a node of 4 vCPUs), the simulated nodes on 6-7, the client on 8-13.
Needs docker, openssl and go; no root. Files in $KIB_PERF_DIR (default ~/.cache/kib-perf). Sends no usage statistics.
"""
import argparse, concurrent.futures, contextlib, fcntl, hashlib, http.client, json, os, pathlib, random, shutil, signal, ssl, statistics, subprocess, sys, threading, time

ROOT = pathlib.Path(__file__).resolve().parent.parent
DIR = pathlib.Path(os.environ.get("KIB_PERF_DIR", pathlib.Path.home() / ".cache/kib-perf"))
CPUS = {"kib": "2-5", "sim": "6-7", "client": "8-13"}
IMAGE, NET, SUBNET = "kib-perf:local", "kib-perf", "172.31.77"
PAUSE, BUSYBOX = "registry.k8s.io/pause:3.10", "docker.io/library/busybox:1.37"
ENV = {**os.environ, "KIB_TELEMETRY": "0", "DO_NOT_TRACK": "1", "KIB_AUTO_UPDATE": "0"}
IDLE, PROBED = 60, 30  # pods
WINDOW = 60      # seconds of CPU at rest: six of the agent's ten-second rounds, and the status it posts each minute
# What is better when it is higher.
MORE = {"writes_per_s", "gets_per_s", "fanout_events_per_s"}


def run(*a, inp=None, ok=True):
    p = subprocess.run([str(x) for x in a], input=inp, capture_output=True, text=True, env=ENV)
    if ok and p.returncode:
        raise SystemExit(f"{' '.join(map(str, a))[:300]}: {p.returncode}\n{p.stdout[-1000:]}\n{p.stderr[-2000:]}")
    return p.stdout


def prepare():
    """The load generator, the node image, a CA and a token, and the pods' image: made once."""
    DIR.mkdir(parents=True, exist_ok=True)
    run("go", "build", "-C", ROOT / "hack/bench", "-o", DIR / "load", "./load")
    pki = DIR / "pki"
    if not (pki / "server.pem").exists():
        pki.mkdir(exist_ok=True)
        ec = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]
        run("openssl", "req", "-x509", *ec, "-keyout", pki / "ca-key.pem", "-out", pki / "ca.pem", "-days", 3650, "-subj", "/CN=kib-perf",
            "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign")
        run("openssl", "req", *ec, "-keyout", pki / "server-key.pem", "-out", pki / "server.csr", "-subj", "/CN=kib-perf")
        (pki / "ext").write_text(f"subjectAltName=DNS:localhost,IP:127.0.0.1,IP:10.96.0.1," + ",".join(f"IP:{SUBNET}.{i}" for i in range(2, 12)) + f"\nbasicConstraints=CA:FALSE\n"
                                 "keyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nauthorityKeyIdentifier=keyid\n")
        run("openssl", "x509", "-req", "-in", pki / "server.csr", "-CA", pki / "ca.pem", "-CAkey", pki / "ca-key.pem", "-CAcreateserial",
            "-out", pki / "server.pem", "-days", 3650, "-extfile", pki / "ext")
        (pki / "token").write_text(os.urandom(24).hex())


def prepare_node(kib):
    # hack/node's image without a kib: the one measured is mounted in it.
    file = (ROOT / "hack/node/Dockerfile").read_text().split("COPY kib")[0]
    ctx = DIR / "image"
    ctx.mkdir(exist_ok=True)
    run("docker", "build", "-q", "-t", IMAGE, "-f", "-", ctx, inp=file)
    if NET not in run("docker", "network", "ls", "--format", "{{.Name}}").split():
        run("docker", "network", "create", "--subnet", f"{SUBNET}.0/24", NET)
    images = DIR / "images"
    images.mkdir(exist_ok=True)
    for image, there in ((PAUSE, "*pause*.root"), (BUSYBOX, "*busybox*.root")):
        if not any(images.glob(there)):
            run("docker", "run", "--rm", "-v", f"{kib}:/kib:ro", "-v", f"{images}:/d/images", IMAGE, "/kib", "pull", "--dir", "/d", image)


def cpu_times(cpus=None):
    """The time these CPUs (all) have been, and have been idle."""
    total = idle = 0
    for l in open("/proc/stat"):
        f = l.split()
        if f[0].startswith("cpu") and f[0] != "cpu" and (cpus is None or int(f[0][3:]) in cpus):
            v = list(map(int, f[1:9]))
            total += sum(v)
            idle += v[3] + v[4]
    return total, idle


def share(a, b):
    """How much of the time between the two was work, in percent."""
    return 100 * (1 - (b[1] - a[1]) / max(1, b[0] - a[0]))


def busy(seconds):
    a = cpu_times()
    time.sleep(seconds)
    return share(a, cpu_times())


QUIET = 20       # percent of the CPUs at work, at most, before something is timed
SPARE = {0, 1, 14, 15}  # the CPUs nothing here is kept on: others' work goes there first
PATIENCE = 1800  # --patience


def quiet():
    """Waits for the machine to have nothing much to do: false if it never did."""
    end = time.monotonic() + PATIENCE
    while busy(0.7) > QUIET:
        if time.monotonic() > end:
            return False
    return True


class Calm:
    """Whether others left the machine alone, before and while something was timed."""

    def __init__(self, before):
        self.before, self.at = before, cpu_times(SPARE)

    def __bool__(self):
        return self.before and share(self.at, cpu_times(SPARE)) <= 2 * QUIET


TURN = threading.Condition()
WANTED = 0       # who waits for the machine to oneself, or has it


@contextlib.contextmanager
def held(alone):
    """The machine to oneself (alone), or shared with those who only look at what is at rest: these
    let all the others go first, and then look all at once.
    Files' locks, for another perf.py too; `next` keeps the lookers from passing who waits alone."""
    global WANTED
    with TURN:
        if alone:
            WANTED += 1
        else:
            TURN.wait_for(lambda: not WANTED)
    try:
        with locked(alone) as calm:
            yield calm
    finally:
        with TURN:
            WANTED -= alone
            TURN.notify_all()


@contextlib.contextmanager
def locked(alone):
    with open(DIR / "next.lock", "w") as gate, open(DIR / "machine.lock", "w") as machine:
        fcntl.flock(gate, fcntl.LOCK_EX)
        fcntl.flock(machine, fcntl.LOCK_EX if alone else fcntl.LOCK_SH)
        free = int(next(l.split()[1] for l in open("/proc/meminfo") if l.startswith("MemAvailable"))) >> 10
        if free < 6000:
            raise SystemExit(f"only {free} MiB of memory available: not measured")
        if not alone:
            fcntl.flock(gate, fcntl.LOCK_UN)
        yield Calm(quiet()) if alone else None


def request(host, port, path, timeout=5, post=None):
    c = http.client.HTTPSConnection(host, port, timeout=timeout, context=ssl.create_default_context(cafile=DIR / "pki/ca.pem"))
    try:
        c.request("POST" if post else "GET", path, body=post and json.dumps(post),
                  headers={"Authorization": "Bearer " + (DIR / "pki/token").read_text(), "Content-Type": "application/json"})
        r = c.getresponse()
        return r.status, r.read()
    finally:
        c.close()


def until_healthy(host, port, alive=lambda: True, t=30):
    end = time.monotonic() + t
    while time.monotonic() < end and alive():
        try:
            if request(host, port, "/healthz")[0] == 200:
                return
        except OSError:
            pass
        time.sleep(0.0005)
    raise SystemExit("the server did not start")


def load(host, port, *a):
    out = run("taskset", "-c", CPUS["client"], DIR / "load", "-server", f"https://{host}:{port}", "-ca", DIR / "pki/ca.pem", "-token", DIR / "pki/token", *a)
    return json.loads(out)


def tls(where): return ["--tls-cert", f"{where}/server.pem", "--tls-key", f"{where}/server-key.pem", "--token-file", f"{where}/token", "--ca-file", f"{where}/ca.pem"]


# Every process of the container, and its cgroups' figures.
SAMPLE = r"""
cd /proc; for p in [0-9]*; do
  [ -r $p/smaps_rollup ] || continue
  c=$(tr '\0' ' ' < $p/cmdline 2>/dev/null); [ -n "$c" ] || continue
  echo "P $p $c"; grep -E '^(Rss|Pss|Pss_Anon|SwapPss):' $p/smaps_rollup 2>/dev/null; grep -E '^Threads:' $p/status 2>/dev/null
done
echo "M"; cat /sys/fs/cgroup/memory.stat; echo "swap $(cat /sys/fs/cgroup/memory.swap.current)"
"""
CPU = "cd /sys/fs/cgroup; for g in . srv agent; do sed -n \"s|^usage_usec|$g|p\" $g/cpu.stat; done"


def sample(c):
    procs, cur, stat = [], None, {}
    for l in run("docker", "exec", "-i", c, "sh", "-s", inp=SAMPLE).splitlines():
        f = l.split()
        if f[0] == "P":
            cur = {"cmd": " ".join(f[2:])}
            procs.append(cur)
        elif f[0] == "M":
            cur = None
        elif cur is not None:
            cur[f[0].rstrip(":")] = int(f[1])
        elif len(f) == 2:
            stat[f[0]] = int(f[1])
    def of(what): return [p for p in procs if what in p["cmd"] and "Pss" in p]
    return of("/kib server"), of("/kib node"), of("/.kib/init"), stat


def total(ps, *ks): return sum(p.get(k, 0) for p in ps for k in ks)


def cpu(c):
    return {l.split()[0]: int(l.split()[1]) for l in run("docker", "exec", c, "sh", "-c", CPU).splitlines()}


def at_rest(m, name, c):
    with held(alone=False):
        a, t = cpu(c), time.monotonic()
        time.sleep(WINDOW)
        b, t = cpu(c), time.monotonic() - t
    # Thousandths of a core.
    m[f"server_cpu_{name}"], m[f"node_cpu_{name}"] = ((b[g] - a[g]) / t / 1000 for g in ("srv", "agent"))
    m[f"all_cpu_{name}"] = (b["."] - a["."]) / t / 1000
    srv, agent, inits, stat = sample(c)
    if len(srv) != 1 or len(agent) != 1:
        raise SystemExit(f"{len(srv)} servers and {len(agent)} agents in the container")
    for who, p in (("server", srv), ("node", agent)):
        m[f"{who}_mib_{name}"] = total(p, "Pss", "SwapPss") / 1024
        m[f"{who}_anon_mib_{name}"] = total(p, "Pss_Anon", "SwapPss") / 1024
        m[f"{who}_rss_mib_{name}"] = total(p, "Rss") / 1024
        m[f"{who}_threads_{name}"] = total(p, "Threads")
    # What the kernel cannot take back: the processes' own pages, and its own for them.
    m[f"all_mib_{name}"] = (stat["anon"] + stat["shmem"] + stat["kernel"] + stat["swap"]) / 2**20
    m[f"kernel_mib_{name}"] = stat["kernel"] / 2**20
    return inits


def probed():
    """A deployment whose containers serve HTTP, asked by a readiness and a liveness probe."""
    probe = {"httpGet": {"path": "/", "port": 8080}, "periodSeconds": 10}
    c = {"name": "web", "image": BUSYBOX, "imagePullPolicy": "IfNotPresent", "command": ["sh", "-c", "echo ok > /tmp/index.html; exec httpd -f -p 8080 -h /tmp"],
         "readinessProbe": probe, "livenessProbe": probe}
    return {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "probed"}, "spec": {"replicas": PROBED, "selector": {"matchLabels": {"app": "probed"}},
            "template": {"metadata": {"labels": {"app": "probed"}}, "spec": {"containers": [c]}}}}


def node(kib, slot):
    m, h, c = {}, f"{SUBNET}.{slot + 2}", f"kib-perf-{slot}"
    run("docker", "rm", "-fv", c, ok=False)
    run("docker", "run", "-d", "--name", c, "--hostname", "perf", "--network", NET, "--ip", h, "--privileged", "--cgroupns=private", "--init",
        "--cpuset-cpus", CPUS["kib"], "--tmpfs", "/run", "--tmpfs", "/tmp", "--add-host", "us.i.posthog.com:127.0.0.1",
        "-e", "KIB_TELEMETRY=0", "-e", "KIB_AUTO_UPDATE=0", "-v", "/var/lib/kib", "-v", f"{DIR}/images:/var/lib/kib/images", "-v", f"{DIR}/pki:/pki:ro",
        "-v", f"{kib}:/usr/local/bin/kib:ro", IMAGE, "tail", "-f", "/dev/null")
    try:
        run("docker", "exec", "-i", c, "sh", "-s", inp="cd /sys/fs/cgroup; mkdir -p init.scope srv agent /run/netns; "
            "for p in $(cat cgroup.procs); do echo $p > init.scope/cgroup.procs; done 2> /dev/null; "
            "for c in $(cat cgroup.controllers); do echo +$c > cgroup.subtree_control; done 2> /dev/null; true")
        start = lambda g, a: run("docker", "exec", "-d", c, "sh", "-c", f"echo $$ > /sys/fs/cgroup/{g}/cgroup.procs; exec /usr/local/bin/kib {a} > /run/{g}.log 2>&1")
        with held(alone=True) as calm:
            start("srv", f"server --listen 0.0.0.0:6443 --dir /var/lib/kib/server {' '.join(tls('/pki'))}")
            until_healthy(h, 6443)
            at = time.monotonic()
            start("agent", f"node --server https://{h}:6443 --token-file /pki/token --ca-file /pki/ca.pem --name perf")
            while True:
                nodes = json.loads(request(h, 6443, "/api/v1/nodes")[1])["items"]
                if any(x["type"] == "Ready" and x["status"] == "True" for n in nodes for x in n.get("status", {}).get("conditions", [])):
                    break
                if time.monotonic() - at > 30:
                    raise SystemExit("the node is not Ready:\n" + run("docker", "exec", c, "tail", "-20", "/run/agent.log"))
                time.sleep(0.002)
            took = (time.monotonic() - at) * 1000
            if calm:
                m["node_ready_ms"] = took
        time.sleep(6)
        at_rest(m, "empty", c)
        with held(alone=True) as calm:
            took = load(h, 6443, "-image", PAUSE, "-keep", IDLE, "pods")
            if calm:
                m |= took
        time.sleep(10)
        inits = at_rest(m, "60", c)
        if len(inits) != IDLE:
            raise SystemExit(f"{len(inits)} inits for {IDLE} pods")
        for k, n in ((["Pss", "SwapPss"], "init_mib"), (["Pss_Anon", "SwapPss"], "init_anon_mib"), (["Rss"], "init_rss_mib")):
            m[n] = total(inits, *k) / 1024 / IDLE
        m["init_threads"] = total(inits, "Threads") / IDLE
        with held(alone=True) as calm:
            at = time.monotonic()
            deployments = "/apis/apps/v1/namespaces/default/deployments"
            if (r := request(h, 6443, deployments, post=probed()))[0] != 201:
                raise SystemExit(f"the probed deployment: {r}")
            while json.loads(request(h, 6443, deployments + "/probed")[1]).get("status", {}).get("readyReplicas", 0) < PROBED:
                if time.monotonic() - at > 60:
                    raise SystemExit("the probed pods are not Ready:\n" + run("docker", "exec", c, "tail", "-20", "/run/agent.log"))
                time.sleep(0.005)
            took = (time.monotonic() - at) * 1000
            if calm:
                m["probed_ready_ms"] = took
        time.sleep(10)
        at_rest(m, "probed", c)
        m["probed_pod_mib"] = (m["all_mib_probed"] - m["all_mib_60"]) / PROBED
        m["agent_mib_per_probed_pod"] = (m["node_mib_probed"] - m["node_mib_60"]) / PROBED
        m["pod_mib"] = (m["all_mib_60"] - m["all_mib_empty"]) / IDLE
        m["agent_mib_per_pod"] = (m["node_mib_60"] - m["node_mib_empty"]) / IDLE
    finally:
        run("docker", "rm", "-fv", c, ok=False)
    return m


class Server:
    """kib server on this host, with its state in `dir`."""

    def __init__(self, kib, dir, port):
        self.port, self.dir = port, dir
        dir.mkdir(parents=True, exist_ok=True)
        self.log = open(dir / "server.log", "a")
        t = time.monotonic()
        self.p = subprocess.Popen(["taskset", "-c", CPUS["kib"], kib, "server", "--dir", dir, "--listen", f"127.0.0.1:{port}", *tls(DIR / "pki")],
                                  stdout=self.log, stderr=self.log, env=ENV)
        until_healthy("127.0.0.1", port, lambda: self.p.poll() is None)
        self.ms = (time.monotonic() - t) * 1000

    def proc(self, file, key):
        return next(int(l.split()[1]) for l in open(f"/proc/{self.p.pid}/{file}") if l.startswith(key + ":")) / 1024

    def mib(self):
        return self.proc("smaps_rollup", "Pss") + self.proc("smaps_rollup", "SwapPss")

    def cpu(self):
        f = open(f"/proc/{self.p.pid}/stat").read().rsplit(")", 1)[1].split()
        return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")

    def stop(self):
        self.p.send_signal(signal.SIGTERM)
        self.p.wait()
        self.log.close()


def api(kib, slot):
    m, d, port = {}, DIR / "work" / f"api-{slot}", 18443 + slot
    shutil.rmtree(d, ignore_errors=True)
    s, sim = Server(kib, d, port), None
    try:
        time.sleep(3)
        m["api_rest_mib"] = s.mib()
        with held(alone=True) as calm:
            sim = subprocess.Popen(["taskset", "-c", CPUS["sim"], kib, "node", "--simulate", "--nodes", "100", "--name", "sim", "--server", f"https://127.0.0.1:{port}",
                                    "--token-file", DIR / "pki/token", "--ca-file", DIR / "pki/ca.pem", "--labels", "type=kwok", "--taints", "kwok.x-k8s.io/node=fake:NoSchedule",
                                    "--max-pods", "100000", "--port", str(19443 + slot), "--dir", d / "sim"], stdout=open(d / "sim.log", "w"), stderr=subprocess.STDOUT, env=ENV)
            end = time.monotonic() + 30
            while len([n for n in json.loads(request("127.0.0.1", port, "/api/v1/nodes")[1])["items"] if n.get("status", {}).get("conditions")]) < 100:
                if time.monotonic() > end:
                    raise SystemExit("the simulated nodes are not there")
                time.sleep(0.1)
            time.sleep(1)
            c = s.cpu()
            took = load("127.0.0.1", port, "-pods", "10000", "api")
            took["api_cpu_s"] = s.cpu() - c
            if calm:
                m |= took
        m["api_peak_mib"] = s.proc("status", "VmHWM")
        time.sleep(10)
        m["api_after_mib"] = s.mib()
    finally:
        if sim:
            sim.terminate()
            sim.wait()
        s.stop()
    with held(alone=True) as calm:
        s = Server(kib, d, port)
        if calm:
            m["restart_ms"] = s.ms
    try:
        time.sleep(5)
        m["restart_mib"] = s.mib()
    finally:
        s.stop()
    shutil.rmtree(d, ignore_errors=True)
    return m


def start(kib, slot):
    t, m = [], {"binary_mib": os.stat(kib).st_size / 2**20}
    with held(alone=True) as calm:
        for i in range(15):
            d = DIR / "work" / f"start-{slot}"
            shutil.rmtree(d, ignore_errors=True)
            s = Server(kib, d, 18443 + slot)
            t.append(s.ms)
            s.stop()
        if calm:
            m["start_ms"] = statistics.median(t)
    return m


def rows(file): return [json.loads(l) for l in open(file) if l.strip()]


def values(rs, name):
    out = {}
    for r in rs:
        if r["name"] == name:
            for k, v in r["m"].items():
                out.setdefault(k, []).append(v)
    return out


def noise(v, n=5, tries=4000):
    """What two groups of n runs of one build differ by, in percent: 95 times of 100, less than this."""
    if len(v) < 4 or not statistics.median(v):
        return float("nan")
    rnd, d = random.Random(1), []
    for _ in range(tries):
        a, b = (statistics.median(rnd.choices(v, k=n)) for _ in range(2))
        d.append(abs(b - a) / abs(a) * 100 if a else 0)
    return sorted(d)[int(tries * 0.95)]


def compare(file, names, base=None):
    rs = rows(file)
    vs = [values(rs, n) for n in names]
    print(f"{'':22}" + "".join(f"{n[:14] + ' x' + str(max(map(len, v.values()), default=0)):>20}" for n, v in zip(names, vs)) + "      noise")
    for k in vs[0]:
        line, prev, nz = f"{k:22}", None, noise(vs[0][k])
        for v in vs:
            x = statistics.median(v[k]) if k in v else float("nan")
            d = "" if prev is None else f" {(x - prev) / prev * 100:+6.1f}%" if prev else ""
            line += f"{x:>12.2f}{d or '        '}"
            prev = x
        print(line + f"   ±{nz:5.1f}%")


def main():
    global PATIENCE
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--only", default="start,node,api")
    p.add_argument("--out", default=str(DIR / "runs.jsonl"))
    p.add_argument("--compare", metavar="FILE")
    p.add_argument("--noise", metavar="FILE")
    p.add_argument("--jobs", type=int, default=8, help="parts under way at once, most of them waiting (8)")
    p.add_argument("--patience", type=int, default=PATIENCE, metavar="S", help="how long to wait for the machine to be quiet; past it, or if others work meanwhile, that part's times are left out (1800)")
    p.add_argument("what", nargs="+")
    a = p.parse_args()
    PATIENCE = a.patience
    if a.compare or a.noise:
        return compare(a.compare or a.noise, a.what)
    builds = [(n, pathlib.Path(k).resolve()) for n, _, k in (w.partition("=") for w in a.what)]
    for n, k in builds:
        if not os.access(k, os.X_OK):
            raise SystemExit(f"{n}: {k}: no such binary")
    prepare()
    parts = a.only.split(",")
    if "node" in parts:
        prepare_node(builds[0][1])
    began, slots, lock = time.time(), list(range(a.jobs)), threading.Lock()
    lines = {}

    def part(r, n, k, what):
        with lock:
            slot = slots.pop()
        try:
            # A file of its own: two runs of one build at once would share its pages, and seem to
            # take half as much each.
            its = DIR / "work" / f"kib-{slot}"
            its.unlink(missing_ok=True)
            its.parent.mkdir(exist_ok=True)
            shutil.copy(k, its)
            m = {"start": start, "node": node, "api": api}[what](its, slot)
        finally:
            with lock:
                slots.append(slot)
        with lock:
            line = lines.setdefault((r, n), {"time": time.strftime("%FT%T"), "name": n, "sha256": hashlib.sha256(k.read_bytes()).hexdigest()[:12], "run": r, "m": {}, "left": len(parts)})
            line["m"] |= {x: round(v, 3) for x, v in m.items()}
            line["left"] -= 1
            if not line["left"]:
                del line["left"]
                with open(a.out, "a") as f:
                    f.write(json.dumps(line) + "\n")
                print(f"{time.time() - began:5.0f} s  {n}, run {r + 1} of {a.runs}", flush=True)

    with concurrent.futures.ThreadPoolExecutor(a.jobs) as pool:
        jobs = [pool.submit(part, r, n, k, what) for r in range(a.runs) for n, k in builds[r % len(builds):] + builds[:r % len(builds)] for what in parts]
        for j in concurrent.futures.as_completed(jobs):
            if e := j.exception():
                pool.shutdown(cancel_futures=True)
                raise SystemExit(f"stopped: {e}")


if __name__ == "__main__":
    main()
