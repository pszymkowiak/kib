#!/usr/bin/env python3
"""The first request to a service scaled to zero: no pod runs, a request comes, a pod starts and answers it.
Knative Serving with the same settings on kib and on Kubernetes (kind), one node each on this machine.

  hack/coldstart.py KIB [ROUNDS]    KIB: a static linux binary; 15 rounds unless told. Needs docker, kind, kubectl

Two services, a small one in Go and an HTTP server of one line on Node.js, their images on the node
already. Each request is sent 2 s after the last pod is gone, the two clusters in turn, timed by the
client on a new connection to the end of the answer; warm: the fastest of the 5 that follow."""
import http.client, json, os, statistics, subprocess, sys, tempfile, time

KNATIVE = "1.24.2"
RELEASE = f"releases/download/knative-v{KNATIVE}"
FILES = [f"https://github.com/knative/serving/{RELEASE}/serving-crds.yaml", f"https://github.com/knative/serving/{RELEASE}/serving-core.yaml",
         f"https://github.com/knative-extensions/net-kourier/{RELEASE}/kourier.yaml"]
NAME = "coldstart"
NODE = {"kind": f"{NAME}-control-plane", "kib": f"kib-{NAME}-1"}
# It ends when it is told to: the first process of a container ignores SIGTERM otherwise, for 5 minutes here.
SERVER = "process.on('SIGTERM', () => process.exit()); require('http').createServer((q, r) => r.end('hello')).listen(process.env.PORT)"
SERVICES = {"Go": {"image": "ghcr.io/knative/helloworld-go"}, "Node.js": {"image": "docker.io/library/node:22-alpine", "command": ["node", "-e", SERVER]}}
kib, rounds = os.path.abspath(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 15
tmp = tempfile.mkdtemp(prefix="coldstart-")
ENV = {c: {**os.environ, "KUBECONFIG": f"{tmp}/{c}", "KIB_TELEMETRY": "0", "KIB_AUTO_UPDATE": "0"} for c in NODE}


def run(c, *cmd, feed=None, check=True):
    r = subprocess.run(cmd, env=ENV[c], input=feed, capture_output=True, text=True)
    if check and r.returncode:
        sys.exit(f"{c}: {' '.join(cmd)[:200]}: {r.stderr[-600:]}")
    return r.stdout


def kubectl(c, *a, **kw):
    return run(c, "kubectl", *a, **kw)


def patch(c, ns, what, body):
    kubectl(c, "-n", ns, "patch", what, "--type=merge", "-p", json.dumps(body))


def up(c):
    for n, url in enumerate(FILES):
        kubectl(c, "apply", "--server-side", "-f", url)
        if n == 0:
            kubectl(c, "wait", "--for=condition=Established", "crd", "--all", "--timeout=60s")
    patch(c, "knative-serving", "cm/config-network", {"data": {"ingress-class": "kourier.ingress.networking.knative.dev"}})
    # Without a domain of its own a service is for the cluster alone, and the gateway answers 404 outside it.
    patch(c, "knative-serving", "cm/config-domain", {"data": {"example.com": ""}})
    patch(c, "knative-serving", "cm/config-autoscaler", {"data": {"scale-to-zero-grace-period": "5s"}})
    patch(c, "kourier-system", "svc/kourier", {"spec": {"type": "NodePort"}})
    for ns in ("knative-serving", "kourier-system"):
        kubectl(c, "-n", ns, "wait", "--for=condition=Available", "deploy", "--all", "--timeout=300s")
    for n, container in SERVICES.items():
        template = {"metadata": {"annotations": {"autoscaling.knative.dev/window": "6s"}}, "spec": {"containers": [container]}}
        kubectl(c, "apply", "-f", "-", feed=json.dumps({"apiVersion": "serving.knative.dev/v1", "kind": "Service", "metadata": {"name": slug(n)}, "spec": {"template": template}}))
    kubectl(c, "wait", "--for=condition=Ready", "ksvc", "--all", "--timeout=300s")
    ip = run(c, "docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", NODE[c]).strip()
    port = json.loads(kubectl(c, "-n", "kourier-system", "get", "svc/kourier", "-o", "json"))["spec"]["ports"][0]["nodePort"]
    return ip, port, {n: json.loads(kubectl(c, "get", f"ksvc/{slug(n)}", "-o", "json"))["status"]["url"].split("//")[1] for n in SERVICES}


def slug(n):
    return n.lower().replace(".", "")


def ask(ip, port, host):
    t = time.perf_counter()
    h = http.client.HTTPConnection(ip, port, timeout=60)
    h.request("GET", "/", headers={"Host": host})
    r = h.getresponse()
    r.read()
    t = time.perf_counter() - t
    h.close()
    if r.status != 200:
        sys.exit(f"{host}: HTTP {r.status}")
    return 1000 * t


def main():
    run("kind", "kind", "create", "cluster", "--name", NAME, "--wait", "180s")
    run("kib", kib, "cluster", "create", NAME, "--docker")
    at = {c: up(c) for c in NODE}
    version = {c: json.loads(kubectl(c, "get", "--raw", "/version"))["gitVersion"] for c in NODE}
    cold, warm = {}, {}
    for r in range(rounds):
        for n in SERVICES:
            for c in list(NODE)[::1 if r % 2 else -1]:
                ip, port, hosts = at[c]
                end = time.monotonic() + 180
                while kubectl(c, "get", "pods", "-l", f"serving.knative.dev/service={slug(n)}", "--no-headers", check=False).strip():
                    if time.monotonic() > end:
                        sys.exit(f"{c}: {n} did not get back to zero")
                    time.sleep(0.5)
                time.sleep(2)
                cold.setdefault((n, c), []).append(ask(ip, port, hosts[n]))
                warm.setdefault((n, c), []).append(min(ask(ip, port, hosts[n]) for _ in range(5)))
    print(f"An HTTP request to a service with no pod, Knative Serving {KNATIVE}; Kubernetes {version['kind']} (kind), kib {version['kib'].split('kib.')[-1]}; "
          f"median of {rounds} (lowest to highest).\n\n| | Kubernetes | kib | |\n|---|---|---|---|")
    for what, of in (("cold", cold), ("warm", warm)):
        for n in SERVICES:
            k, o = (statistics.median(of[n, c]) for c in ("kib", "kind"))
            text = [f"{statistics.median(v):.0f} ms ({min(v):.0f} to {max(v):.0f})" if what == "cold" else f"{statistics.median(v):.2f} ms" for v in (of[n, "kind"], of[n, "kib"])]
            print(f"| {n}, {what} | {text[0]} | {text[1]} | {100 * (k / o - 1):+.0f} % |".replace("-", "−"))


try:
    main()
finally:
    subprocess.run(["kind", "delete", "cluster", "--name", NAME], env=ENV["kind"], capture_output=True)
    subprocess.run([kib, "cluster", "delete", NAME], env=ENV["kib"], capture_output=True)
