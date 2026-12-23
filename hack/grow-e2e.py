#!/usr/bin/env python3
"""A control plane grown from one server to three, end to end (docs/ha.md), on four machines:
privileged containers with systemd as init, kib put there by install.sh itself (its downloads
answered from a local build). One installs `KIB_TLS=self-signed`, the others join as nodes with
the command it prints. Then, while pods run and a client writes without a pause:

  1. `kib promote` on the server, then on two of the nodes;
  2. the three servers' lists of every kind compared (names, uids, versions, all of it);
  3. the first machine killed: a new leader, every object and every acknowledged write there,
     the nodes still Ready, the pods' containers the same, an agent started again meanwhile;
  4. the first machine back: one history again; then its server taken out.

  hack/grow-e2e.py KIB       KIB: a static linux binary (cargo build --release --target ...-musl)

Env: KEEP=1 leaves the machines there; GROW_NAME (their prefix, default kib-grow); OBJECTS (300).
Needs docker, kubectl and python3. It removes only what carries its label. Sends no usage
statistics, and its kibs do not update themselves. One run at a time: with eight systemds, a
host's default fs.inotify.max_user_instances (128) is too few, and one of them does not start.
"""
import base64, concurrent.futures, http.client, json, os, pathlib, re, ssl, subprocess, sys, tempfile, threading, time

ROOT = pathlib.Path(__file__).resolve().parent.parent
NAME = os.environ.get("GROW_NAME", "kib-grow")
OBJECTS = int(os.environ.get("OBJECTS", "300"))
IMAGE = "kib-grow-e2e:local"
LABEL = f"kib-grow-e2e={NAME}"
N = 4
M = [f"{NAME}-{i}" for i in range(1, N + 1)]
WORK = pathlib.Path(tempfile.mkdtemp(prefix="kib-grow-"))
T0 = time.monotonic()
failed = []
if len(sys.argv) != 2 or not os.access(sys.argv[1], os.X_OK):
    raise SystemExit(__doc__)
kib = pathlib.Path(sys.argv[1]).resolve()

DOCKERFILE = """FROM debian:trixie
RUN apt-get update -q && apt-get install -yq --no-install-recommends systemd systemd-sysv crun iproute2 iptables ca-certificates openssl procps curl hostname && rm -rf /var/lib/apt/lists/*
# Under WSL a privileged systemd that touches binfmt_misc takes the Windows interoperability of the host away.
RUN ln -s /dev/null /etc/systemd/system/systemd-binfmt.service && ln -s /dev/null /etc/systemd/system/proc-sys-fs-binfmt_misc.automount
# No daily update and no usage statistics, whatever unit kib runs as.
RUN mkdir -p /etc/systemd/system/kib-.service.d && printf '[Service]\\nEnvironment=KIB_AUTO_UPDATE=0 DO_NOT_TRACK=1\\n' > /etc/systemd/system/kib-.service.d/test.conf
# install.sh's downloads come from /rel; an asset missing there is a 404.
RUN printf '#!/bin/bash\\nurl="${@: -1}"; out=-\\nfor ((i=1;i<=$#;i++)); do [ "${!i}" = -o ] && { i=$((i+1)); out="${!i}"; }; done\\ncase $url in *github*) f=/rel/${url##*/}; [ -f "$f" ] || exit 22; [ "$out" = - ] && cat "$f" || cp "$f" "$out" ;; *) exec /usr/bin/curl "$@" ;; esac\\n' > /usr/local/bin/curl && chmod +x /usr/local/bin/curl
STOPSIGNAL SIGRTMIN+3
CMD ["/sbin/init"]
"""


def say(m): print(f"[{time.monotonic() - T0:6.1f} s] {m}", flush=True)


def check(ok, what):
    say(("OK    " if ok else "FAIL  ") + what)
    if not ok:
        failed.append(what)


def run(*a, inp=None, ok=True):
    p = subprocess.run(a, input=inp, capture_output=True, text=True)
    if ok and p.returncode:
        raise SystemExit(f"{' '.join(a)[:200]}: {p.returncode}\n{p.stdout[-1500:]}\n{p.stderr[-1500:]}")
    return p.stdout


def on(m, cmd, ok=True, inp=None): return run("docker", "exec", "-i", m, "bash", "-c", cmd, ok=ok, inp=inp)


def until(what, f, t=90, every=0.1):
    end = time.monotonic() + t
    while time.monotonic() < end:
        try:
            r = f()
            if r:
                return r
        except (OSError, http.client.HTTPException, KeyError, ValueError):
            pass
        time.sleep(every)
    raise SystemExit(f"timed out: {what}")


def clean():
    for kind, rm in (("container", ["rm", "-f"]), ("volume", ["volume", "rm"]), ("network", ["network", "rm"])):
        ids = run("docker", kind, "ls", "-q", *(["-a"] if kind == "container" else []), "--filter", f"label={LABEL}").split()
        if ids:
            run("docker", *rm, *ids)


class Server:
    """The API of machine i, by its port published on this host."""
    def __init__(self, i):
        self.i, self.port, self.token, self.ctx = i, None, None, None

    def req(self, method, path, body=None, timeout=20, ctype="application/json"):
        c = http.client.HTTPSConnection("127.0.0.1", self.port, context=self.ctx, timeout=timeout)
        try:
            c.request(method, path, json.dumps(body) if body is not None else None, {"Authorization": "Bearer " + self.token, "Content-Type": ctype})
            r = c.getresponse()
            data = r.read()
            return r.status, (json.loads(data) if data[:1] in (b"{", b"[") else data.decode())
        finally:
            c.close()

    def status(self): return self.req("GET", "/raft/v1/status")[1]

    def everything(self):
        """Every object of every kind, as this server's own copy has it."""
        kinds = []
        for gv in ["/api/v1"] + ["/apis/" + v["groupVersion"] for g in self.req("GET", "/apis")[1]["groups"] for v in g["versions"]]:
            kinds += [f"{gv}/{r['name']}" for r in self.req("GET", gv)[1]["resources"] if "/" not in r["name"] and "list" in r.get("verbs", [])]
        out = {}
        for k in kinds:
            code, l = self.req("GET", k + "?resourceVersion=0")
            for o in l.get("items") or []:
                out[(k, o["metadata"].get("namespace", ""), o["metadata"]["name"])] = json.dumps(o, sort_keys=True)
        return out


class Writer(threading.Thread):
    """A client that creates ConfigMaps one after the other, going to another server when one
    does not answer, and remembers each write it was told was made."""
    def __init__(self, servers):
        super().__init__(daemon=True)
        self.servers, self.acked, self.last, self.gaps, self.stop, self.again = servers, [], time.monotonic(), [], False, 0
        self.go = threading.Event()
        self.go.set()

    def run(self):
        n, at = 0, 0
        while not self.stop:
            if not self.go.is_set():
                self.go.wait()
                self.last = time.monotonic()
            name = f"write-{n}"
            try:
                code, _ = self.servers[at].req("POST", "/api/v1/namespaces/default/configmaps", {"metadata": {"name": name}, "data": {"n": str(n)}}, timeout=12)
            except (OSError, http.client.HTTPException):
                code = 0
            if code in (201, 409):  # 409: it had been made, and the answer lost
                now = time.monotonic()
                self.again += code == 409
                self.acked.append(name)
                self.gaps.append((now - self.last, now))
                self.last = now
                n += 1
                time.sleep(0.01)
            else:
                at = (at + 1) % len(self.servers)
                time.sleep(0.05)

    def longest(self, since):
        return max([g for g, at in self.gaps if at >= since] + [time.monotonic() - self.last])


def compare(servers, what):
    """The servers' copies, with nothing written but by the control plane and the nodes, once each
    has applied what the leader committed."""
    for _ in range(12):
        with concurrent.futures.ThreadPoolExecutor() as ex:
            alls = list(ex.map(lambda s: s.everything(), servers))
        # What each server computes of itself, not an object of the store.
        alls = [{k: v for k, v in a.items() if "componentstatuses" not in k[0]} for a in alls]
        diff = [{k for k in set(alls[0]) | set(a) if alls[0].get(k) != a.get(k)} for a in alls[1:]]
        # Leases and Nodes change between two servers' answers.
        diff = [{k for k in d if not (k in alls[0] and k in a and k[0].rsplit("/", 1)[1] in ("leases", "nodes", "events"))} for d, a in zip(diff, alls[1:])]
        if not any(diff):
            break
        time.sleep(0.3)
    kinds = len({k[0] for k in alls[0]})
    check(not any(diff), f"{what}: {', '.join(str(len(a)) for a in alls)} objects of {kinds} kinds on servers {[s.i for s in servers]}, the same"
          + (f"; differing: {[sorted(d)[:5] for d in diff]}" if any(diff) else ""))
    return alls[0]


def containers(s):
    """Each running pod's containers: what restarts would change."""
    pods = s.req("GET", "/api/v1/namespaces/default/pods?resourceVersion=0")[1]["items"]
    return {p["metadata"]["name"]: (p["spec"].get("nodeName"), p["metadata"]["uid"], [(c.get("containerID"), c["restartCount"], c["state"].get("running", {}).get("startedAt")) for c in p["status"].get("containerStatuses", [])])
            for p in pods if p["status"].get("phase") == "Running"}


def main():
    version = run(str(kib), "version").split()[1]
    rel = WORK / "rel"
    rel.mkdir()
    run("cp", str(kib), str(rel / "kib"))
    run("tar", "-C", str(rel), "-czf", str(rel / f"kib-{version}-linux-amd64.tar.gz"), "kib")
    (rel / "kib").unlink()
    (rel / "SHA256SUMS").write_text(run("bash", "-c", f"cd {rel} && sha256sum *.tar.gz"))
    run("cp", str(ROOT / "install.sh"), str(rel / "install.sh"))
    clean()
    run("docker", "build", "-q", "-t", IMAGE, "-", inp=DOCKERFILE)
    run("docker", "network", "create", "--label", LABEL, NAME)
    say(f"{N} machines with systemd, kib {version}")
    for m in M:
        run("docker", "volume", "create", "--label", LABEL, m)
        run("docker", "run", "-d", "--label", LABEL, "--name", m, "--hostname", m, "--network", NAME, "--privileged", "--cgroupns=private", "--tmpfs", "/run", "--tmpfs", "/run/lock",
            "-v", f"{m}:/var/lib/kib", "-v", f"{rel}:/rel:ro", "-p", "127.0.0.1::6443", IMAGE)
    for m in M:
        until(f"systemd in {m}", lambda: re.search("running|degraded", on(m, "systemctl is-system-running", ok=False)), every=0.3)

    env = f"DO_NOT_TRACK=1 KIB_VERSION={version}"
    out = on(M[0], f"{env} KIB_TLS=self-signed sh /rel/install.sh 2>&1")
    join = re.search(r"sudo (KIB_ROLE=node .*) sh$", out, re.M).group(1)
    with concurrent.futures.ThreadPoolExecutor() as ex:
        list(ex.map(lambda m: on(m, f"DO_NOT_TRACK=1 {join} sh /rel/install.sh 2>&1"), M[1:]))
    token, ca = on(M[0], "cat /etc/kib/token").strip(), on(M[0], "cat /etc/kib/ca.pem")
    S = [Server(i) for i in range(1, N + 1)]

    def ports():
        for s in S[:3]:
            s.port = int(run("docker", "port", M[s.i - 1], "6443").split(":")[-1])
            s.token, s.ctx = token, ssl.create_default_context(cadata=ca)
    ports()
    ready = lambda s: sorted(n["metadata"]["name"] for n in s.req("GET", "/api/v1/nodes?resourceVersion=0")[1]["items"] if any(c["type"] == "Ready" and c["status"] == "True" for c in n["status"].get("conditions", [])))
    until("four nodes Ready", lambda: len(ready(S[0])) == N)
    say("one server, four nodes Ready (install.sh, and the command it printed)")

    kc = WORK / "kubeconfig"
    kc.write_text(json.dumps({"apiVersion": "v1", "kind": "Config", "current-context": "k", "contexts": [{"name": "k", "context": {"cluster": "k", "user": "k"}}],
        "users": [{"name": "k", "user": {"token": token}}], "clusters": [{"name": "k", "cluster": {"server": f"https://127.0.0.1:{S[0].port}", "certificate-authority-data": base64.b64encode(ca.encode()).decode()}}]}))
    objs = [{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "keep", "namespace": "default"}, "spec": {"replicas": 8, "selector": {"matchLabels": {"app": "keep"}}, "template": {
                "metadata": {"labels": {"app": "keep"}}, "spec": {"containers": [{"name": "c", "image": "registry.k8s.io/e2e-test-images/busybox:1.36.1-1", "command": ["sleep", "1000000"]}]}}}},
            {"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition", "metadata": {"name": "boxes.example.com"}, "spec": {"group": "example.com", "scope": "Namespaced", "names": {"plural": "boxes", "singular": "box", "kind": "Box"},
                "versions": [{"name": "v1", "served": True, "storage": True, "schema": {"openAPIV3Schema": {"type": "object", "x-kubernetes-preserve-unknown-fields": True}}}]}}]
    objs += [{"apiVersion": "v1", "kind": k, "metadata": {"name": f"before-{i}", "namespace": "default"}, "data": {"k": base64.b64encode(str(i).encode()).decode()}} for i in range(OBJECTS // 2) for k in ("ConfigMap", "Secret")]
    k = lambda *a, inp=None: run("kubectl", "--kubeconfig", str(kc), *a, inp=inp)
    k("apply", "--server-side", "-f", "-", inp=json.dumps({"apiVersion": "v1", "kind": "List", "items": objs}))
    until("the CRD's kind", lambda: S[0].req("POST", "/apis/example.com/v1/namespaces/default/boxes", {"apiVersion": "example.com/v1", "kind": "Box", "metadata": {"name": "a-box"}, "size": 3})[0] in (201, 409))
    k("rollout", "status", "deployment/keep", "--timeout=120s")
    pods = containers(S[0])
    before = S[0].everything()
    say(f"before: {len(before)} objects, {len(pods)} pods on {len({p[0] for p in pods.values()})} machines")

    w = Writer(S[:3])
    w.start()
    time.sleep(1)
    for i in range(3):
        t, had = time.monotonic(), len(w.acked)
        # A node that joined without the administrator's token is given it, and the third is anyway.
        cmd = "kib promote"
        if i and not re.search("^token-file:", on(M[i], "cat /etc/kib/node.toon"), re.M):
            check("--token-file" in on(M[i], "kib promote 2>&1", ok=False), f"kib promote on machine {i + 1} asks for the administrator's token, which it does not hold")
            cmd += " --token-file -"
        elif i == 2:
            cmd += " --token-file -"
        out = on(M[i], cmd + " 2>&1", inp=token + "\n")
        took = time.monotonic() - t
        print(f"        $ sudo {cmd}\n" + "\n".join("        " + l for l in out.strip().splitlines()))
        time.sleep(1)
        say(f"kib promote on machine {i + 1}: {took:.1f} s; the client's writes: {len(w.acked) - had} made meanwhile, the longest wait for one {w.longest(t):.2f} s")
    st = S[0].status()
    check(len(st["voters"]) == 3, f"three voters: {[m['addr'] for m in st['members'].values()]}")
    w.go.clear()
    time.sleep(0.3)
    copy = compare(S[:3], "one server grown to three")
    w.go.set()
    lost = [k for k in before if k not in copy and k[0].rsplit("/", 1)[1] not in ("events", "componentstatuses")]
    check(not lost, f"every object from before is there ({len(before)}){': lost ' + str(lost[:5]) if lost else ''}")
    same = [k for k in before if "configmaps" in k[0] or "secrets" in k[0] or "boxes" in k[0]]
    check(all(before[k] == copy.get(k) for k in same), f"the {len(same)} ConfigMaps, Secrets and custom objects are as they were (uid, resourceVersion, data)")
    now = containers(S[0])
    check(now == pods, f"the {len(pods)} pods' containers are the same ones: none restarted")
    again = on(M[1], "kib promote 2>&1")
    check("member 2 already" in again and "3 servers" in again, "kib promote again on machine 2 changes nothing")
    until("the nodes to know the three servers", lambda: all(on(m, "wc -l < /var/lib/kib/servers", ok=False).strip() == "3" for m in M), t=60, every=1)
    say("every node knows the three servers")

    acked = len(w.acked)
    t = time.monotonic()
    run("docker", "kill", M[0])
    lead = until("a new leader", lambda: [s for s in S[1:3] if s.req("GET", "/raft/v1/status", timeout=2)[1].get("role") == "Leader"])[0]
    say(f"machine 1 killed: server {lead.i} leads {time.monotonic() - t:.2f} s later")
    until("writes to go on", lambda: len(w.acked) > acked + 20)
    since = on(M[3], "date +%s; systemctl restart kib-node").split()[0]
    until("the agent of machine 4, set up with the dead server, to register", lambda: "registered with" in on(M[3], f"journalctl -u kib-node --since @{since} -o cat --no-pager"), every=0.5)
    say(f"the agent of machine 4 started again with its first server dead: registered {time.monotonic() - t:.1f} s after the loss")
    time.sleep(3)
    say(f"the client's writes go on, the longest wait for one {w.longest(t):.2f} s")
    w.stop = True
    w.join()
    copy = compare(S[1:3], "the first server lost")
    names = {k[2] for k in copy if k[0] == "/api/v1/configmaps"}
    check(not [n for n in w.acked if n not in names], f"every acknowledged write is there ({len(w.acked)}, {w.again} of them answered after a retry)")
    check(all(before[k] == copy.get(k) for k in same), f"the {len(same)} ConfigMaps, Secrets and custom objects from before are as they were")
    for s in S[1:3]:
        kc3 = WORK / f"kubeconfig-{s.i}"
        kc3.write_text(on(M[s.i - 1], "cat /etc/kib/admin.kubeconfig").replace("127.0.0.1:6443", f"127.0.0.1:{s.port}"))
        there = [n for n, p in pods.items() if p[0] != M[0]]
        with concurrent.futures.ThreadPoolExecutor() as ex:
            said = list(ex.map(lambda n: run("kubectl", "--kubeconfig", str(kc3), "exec", n, "--", "hostname", ok=False).strip(), there))
        check(said == there, f"kubectl exec into the {len(there)} pods left through server {s.i}, with the kubeconfig kib promote made")
    until("the first machine to be NotReady", lambda: M[0] not in ready(lead), t=60, every=0.5)
    after = time.monotonic() - t
    r = ready(lead)
    check(r == M[1:], f"the lost machine is NotReady {after:.0f} s after, the three left are Ready")
    now = containers(lead)
    left = {n: p for n, p in pods.items() if p[0] != M[0]}
    check(all(now.get(n) == p for n, p in left.items()), f"the containers of the {len(left)} pods on them are the same ones")

    run("docker", "start", M[0])
    ports()
    until("server 1 back among the others", lambda: S[0].status().get("role") == "Follower" and S[0].status()["leader"])
    lead.req("POST", "/api/v1/namespaces/default/configmaps", {"metadata": {"name": "after"}})
    until("server 1 caught up", lambda: S[0].req("GET", "/api/v1/namespaces/default/configmaps/after?resourceVersion=0")[0] == 200)
    compare(S[:3], "the first server back")
    code, r = lead.req("DELETE", f"/raft/v1/members/{lead.i}")
    check(code == 409 and "leads" in r["message"], "the leader is not taken out while it runs")
    on(M[0], "systemctl disable --now kib-server")
    code, r = lead.req("DELETE", "/raft/v1/members/1")
    check(code == 200 and sorted(lead.status()["voters"]) == [2, 3], f"server 1 stopped, then taken out: {r}")
    out = on(M[0], "kib promote 2>&1", ok=False)
    check("move it away" in out, "it does not come back with its old state by kib promote")
    on(M[0], "mv /var/lib/kib/state /var/lib/kib/state.old; mv /var/lib/kib/raft-state /var/lib/kib/raft-state.old")
    out = on(M[0], "kib promote 2>&1")
    check("3 servers" in out and sorted(lead.status()["voters"]) == [2, 3, 4], "with that state moved away it joins as a new member, 4")
    compare(S[:3], "the first machine a server again")


try:
    main()
finally:
    if failed or sys.exc_info()[0]:
        for m in M[:3]:
            print(f"--- {m}\n" + run("docker", "exec", m, "journalctl", "-u", "kib-server", "-n", "25", "--no-pager", "-o", "cat", ok=False)[-3500:])
    if not os.environ.get("KEEP"):
        clean()
say(f"{len(failed)} failed" if failed else "all of it passed")
sys.exit(bool(failed))
