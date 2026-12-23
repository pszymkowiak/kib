#!/usr/bin/env python3
"""Join keys end to end (docs/join-keys.md), on three machines: privileged containers with systemd
as init, kib put there by install.sh itself (its downloads answered from a local build).

  1. the first installs `KIB_TLS=self-signed` and prints a join command, which holds a join key and
     not the administrator's token; the second joins with it, the third with the token, as before;
  2. pods with Secrets, ConfigMaps, a volume and service account tokens run on the machine that
     joined with the key; logs, exec, port-forward, metrics and the pods' tokens work;
  3. that machine's certificate reads its pods' Secrets, and is refused (403) the other's, another
     Node's status and what an administrator does; the key itself is refused all but asking;
  4. a second machine that says it is the first one, an expired key and a revoked key are refused;
     with a cloud group's key, a machine takes the name of a node that is lost, not of one that lives;
  5. the third machine moves from the token to a join key, its pods' containers the same;
  6. with RENEW=1 (about ten minutes): the node renews its certificate before it expires.

  hack/join-e2e.py KIB       KIB: a static linux binary (cargo build --release --target ...-musl)

Env: KEEP=1 leaves the machines there; JOIN_NAME (their prefix, default kib-join); RENEW=1.
Needs docker, kubectl and python3. It removes only what carries its label. Sends no usage
statistics, and its kibs do not update themselves.
"""
import base64, concurrent.futures, json, os, pathlib, re, subprocess, sys, tempfile, time

ROOT = pathlib.Path(__file__).resolve().parent.parent
NAME = os.environ.get("JOIN_NAME", "kib-join")
IMAGE = "kib-join-e2e:local"
LABEL = f"kib-join-e2e={NAME}"
SERVER, KEYED, TOKENED = M = [f"{NAME}-server", f"{NAME}-1", f"{NAME}-2"]
WORK = pathlib.Path(tempfile.mkdtemp(prefix="kib-join-"))
RENEW = os.environ.get("RENEW") == "1"
T0 = time.monotonic()
failed = []

DOCKERFILE = r"""FROM debian:trixie
RUN apt-get update -q && apt-get install -yq --no-install-recommends systemd systemd-sysv crun iproute2 iptables ca-certificates openssl procps curl hostname && rm -rf /var/lib/apt/lists/*
# Under WSL a privileged systemd that touches binfmt_misc takes the Windows interoperability of the host away.
RUN ln -s /dev/null /etc/systemd/system/systemd-binfmt.service && ln -s /dev/null /etc/systemd/system/proc-sys-fs-binfmt_misc.automount
# No daily update and no usage statistics, whatever unit kib runs as.
RUN mkdir -p /etc/systemd/system/kib-.service.d && printf '[Service]\nEnvironment=KIB_AUTO_UPDATE=0 DO_NOT_TRACK=1\n' > /etc/systemd/system/kib-.service.d/test.conf
# install.sh's downloads come from /rel; an asset missing there is a 404.
RUN printf '#!/bin/bash\nurl="${@: -1}"; out=-\nfor ((i=1;i<=$#;i++)); do [ "${!i}" = -o ] && { i=$((i+1)); out="${!i}"; }; done\ncase $url in *github*) f=/rel/${url##*/}; [ -f "$f" ] || exit 22; [ "$out" = - ] && cat "$f" || cp "$f" "$out" ;; *) exec /usr/bin/curl "$@" ;; esac\n' > /usr/local/bin/curl && chmod +x /usr/local/bin/curl
STOPSIGNAL SIGRTMIN+3
CMD ["/sbin/init"]
"""

# A pod that uses each thing a node fetches for it, in namespace app; {node}: where it runs.
PODS = """
apiVersion: v1
kind: Namespace
metadata: {name: app}
---
apiVersion: v1
kind: Secret
metadata: {name: env, namespace: app}
stringData: {password: from-a-secret}
---
apiVersion: v1
kind: Secret
metadata: {name: files, namespace: app}
stringData: {key: in-a-file}
---
apiVersion: v1
kind: Secret
metadata: {name: others, namespace: app}
stringData: {key: of-the-other-node}
---
apiVersion: v1
kind: Secret
metadata: {name: nobodys, namespace: app}
stringData: {key: of-no-pod}
---
apiVersion: v1
kind: ConfigMap
metadata: {name: settings, namespace: app}
data: {level: from-a-configmap, page: a-page}
---
apiVersion: v1
kind: ServiceAccount
metadata: {name: web, namespace: app}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: reads-pods, namespace: app}
rules: [{apiGroups: [""], resources: [pods], verbs: [get, list]}]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: web, namespace: app}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: reads-pods}
subjects: [{kind: ServiceAccount, name: web, namespace: app}]
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: disk, namespace: app}
spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 16Mi}}}
---
apiVersion: v1
kind: Pod
metadata: {name: web, namespace: app, labels: {app: web}}
spec:
  nodeSelector: {kubernetes.io/hostname: KEYED}
  serviceAccountName: web
  terminationGracePeriodSeconds: 1
  containers:
  - name: c
    image: registry.k8s.io/e2e-test-images/busybox:1.36.1-1
    command: [sh, -c, "echo hello from $HOSTNAME; cp /page/page /tmp/index.html; httpd -f -p 8080 -h /tmp"]
    env: [{name: PASSWORD, valueFrom: {secretKeyRef: {name: env, key: password}}}]
    envFrom: [{configMapRef: {name: settings}}]
    readinessProbe: {httpGet: {path: /, port: 8080}, periodSeconds: 1}
    volumeMounts: [{name: files, mountPath: /files}, {name: page, mountPath: /page}, {name: disk, mountPath: /disk}, {name: vault, mountPath: /vault}]
  volumes:
  - {name: files, secret: {secretName: files}}
  - {name: page, configMap: {name: settings, items: [{key: page, path: page}]}}
  - {name: disk, persistentVolumeClaim: {claimName: disk}}
  - {name: vault, projected: {sources: [{serviceAccountToken: {audience: vault, path: token, expirationSeconds: 600}}]}}
---
apiVersion: v1
kind: Service
metadata: {name: web, namespace: app}
spec: {selector: {app: web}, ports: [{port: 80, targetPort: 8080}]}
---
apiVersion: v1
kind: Pod
metadata: {name: other, namespace: app}
spec:
  nodeSelector: {kubernetes.io/hostname: TOKENED}
  terminationGracePeriodSeconds: 1
  containers:
  - name: c
    image: registry.k8s.io/e2e-test-images/busybox:1.36.1-1
    command: [sh, -c, "until wget -T 2 -qO- http://web.app.svc.cluster.local; do sleep 1; done; echo; sleep infinity"]
    volumeMounts: [{name: files, mountPath: /files}]
  volumes: [{name: files, secret: {secretName: others}}]
""".replace("KEYED", KEYED).replace("TOKENED", TOKENED)


def say(m): print(f"[{time.monotonic() - T0:6.1f} s] {m}", flush=True)


def check(ok, what):
    say(("OK    " if ok else "FAIL  ") + what)
    if not ok:
        failed.append(what)


def run(*a, inp=None, ok=True, err=False):
    p = subprocess.run(a, input=inp, capture_output=True, text=True, timeout=300 if a[1] == "build" else 130)
    if ok and p.returncode:
        raise SystemExit(f"{' '.join(a)[:200]}: {p.returncode}\n{p.stdout[-1500:]}\n{p.stderr[-1500:]}")
    return p.stdout + (p.stderr if err else "")


def on(m, cmd, ok=True): return run("docker", "exec", "-i", m, "bash", "-c", cmd, ok=ok, err=not ok)


def until(what, f, t=90, every=0.2):
    end = time.monotonic() + t
    while time.monotonic() < end:
        r = f()
        if r:
            return r
        time.sleep(every)
    raise SystemExit(f"timed out: {what}")


def clean():
    for kind, rm in (("container", ["rm", "-f"]), ("volume", ["volume", "rm"]), ("network", ["network", "rm"])):
        ids = run("docker", kind, "ls", "-q", *(["-a"] if kind == "container" else []), "--filter", f"label={LABEL}").split()
        if ids:
            run("docker", *rm, *ids)


def main():
    kib = pathlib.Path(sys.argv[1]).resolve()
    version = run(str(kib), "version").split()[1]
    rel = WORK / "rel"
    rel.mkdir()
    run("tar", "-C", str(kib.parent), "-czf", str(rel / f"kib-{version}-linux-amd64.tar.gz"), "--transform", f"s/^{kib.name}$/kib/", kib.name)
    (rel / "SHA256SUMS").write_text(run("bash", "-c", f"cd {rel} && sha256sum *.tar.gz"))
    (rel / "install.sh").write_text((ROOT / "install.sh").read_text())
    clean()
    run("docker", "build", "-q", "-t", IMAGE, "-", inp=DOCKERFILE)
    run("docker", "network", "create", "--label", LABEL, NAME)
    say(f"three machines with systemd, kib {version}")
    for m in M:
        run("docker", "volume", "create", "--label", LABEL, m)
        run("docker", "run", "-d", "--label", LABEL, "--name", m, "--hostname", m, "--network", NAME, "--add-host", "us.i.posthog.com:127.0.0.1", "--privileged", "--cgroupns=private",
            "--tmpfs", "/run", "--tmpfs", "/run/lock", "-v", f"{m}:/var/lib/kib", "-v", f"{rel}:/rel:ro", "-p", "127.0.0.1::6443", IMAGE)
    for m in M:
        until(f"systemd in {m}", lambda: re.search("running|degraded", on(m, "systemctl is-system-running", ok=False)))
    env = f"DO_NOT_TRACK=1 KIB_VERSION={version}"

    # 1. The server, and a machine that joins with what it prints.
    out = on(SERVER, f"{env} KIB_TLS=self-signed sh /rel/install.sh 2>&1")
    admin = on(SERVER, "cat /etc/kib/token").strip()
    said = re.search(r"sudo (KIB_ROLE=node .*) sh$", out, re.M)
    if not said:
        raise SystemExit(out)
    join = said.group(1)
    key = re.search(r"KIB_JOIN_KEY=([a-z0-9]{6}\.[a-z0-9]{16}) ", join)
    check(bool(key) and admin not in out, "install.sh prints a join command with a join key, and nowhere the administrator's token")
    key = key.group(1)
    server = re.search(r"KIB_SERVER=(\S+)", join).group(1)
    ca = re.search(r"KIB_CA=(\S+)", join).group(1)
    if RENEW:
        on(KEYED, "printf '[Service]\\nEnvironment=KIB_NODE_CERT_SECONDS=600\\n' > /etc/systemd/system/kib-.service.d/renew.conf")
    with concurrent.futures.ThreadPoolExecutor() as ex:
        keyed = ex.submit(on, KEYED, f"DO_NOT_TRACK=1 {join} sh /rel/install.sh 2>&1")
        tokened = ex.submit(on, TOKENED, f"{env} KIB_ROLE=node KIB_SERVER={server} KIB_CA={ca} KIB_TOKEN={admin} sh /rel/install.sh 2>&1")
        keyed, tokened = keyed.result(), tokened.result()
    joined = time.time()
    check("this node has its own certificate" in keyed, "a machine joined with the key")
    files = on(KEYED, "ls -l /etc/kib /var/lib/kib/node.pem; stat -c %a /var/lib/kib/node.pem")
    check("token" not in files and "join-key" not in files and files.strip().endswith("600"), "it keeps its certificate, for root alone, and neither the key nor a token")
    who = on(KEYED, "openssl x509 -in /var/lib/kib/node.pem -noout -subject").strip()
    check(re.search(rf"O ?= ?system:nodes, ?CN ?= ?system:node:{KEYED}$", who), f"the certificate is this node's ({who})")

    kubeconfig = WORK / "kubeconfig"
    port = run("docker", "port", SERVER, "6443").split(":")[-1].strip()
    (WORK / "ca.pem").write_bytes(base64.b64decode(ca))
    kubeconfig.write_text(json.dumps({"apiVersion": "v1", "kind": "Config", "clusters": [{"name": "k", "cluster": {"server": f"https://127.0.0.1:{port}", "certificate-authority-data": ca}}],
        "users": [{"name": "k", "user": {"token": admin}}], "contexts": [{"name": "k", "context": {"cluster": "k", "user": "k"}}], "current-context": "k"}))

    def k(*a, inp=None, ok=True): return run("kubectl", "--kubeconfig", str(kubeconfig), *a, inp=inp, ok=ok, err=not ok)
    def ready(): return k("get", "nodes", "--no-headers", ok=False).count(" Ready ")
    until("three nodes Ready", lambda: ready() == 3)
    say("three nodes Ready")
    log = on(TOKENED, "journalctl -u kib-node --no-pager")
    check("is the administrator's" in log and "docs/join-keys.md" in log, "a node with the administrator's token joins, and its log says what that means")
    check("is the administrator's" not in on(KEYED, "journalctl -u kib-node --no-pager"), "the one with a key says nothing of the kind")

    def as_node(method, path, body=None, m=KEYED, who="--cert /var/lib/kib/node.pem"):
        data = f"-H 'Content-Type: {'application/merge-patch+json' if method == 'PATCH' else 'application/json'}' -d '{json.dumps(body)}'" if body is not None else ""
        return on(m, f"/usr/bin/curl -s -m 20 -o /dev/null -w '%{{http_code}}' --cacert /etc/kib/ca.pem {who} -X {method} {data} '{server}{path}'")

    # 2. What a node does for its pods.
    k("apply", "-f", "-", inp=PODS)
    k("wait", "-n", "app", "--for=condition=Ready", "pod/web", "pod/other", "--timeout=120s")
    check(k("get", "pods", "-n", "app", "-o", "jsonpath={range .items[*]}{.metadata.name}={.spec.nodeName} {end}").split() == [f"other={TOKENED}", f"web={KEYED}"], "a pod runs on each")
    def web(cmd, ok=True): return k("exec", "-n", "app", "web", "--", "sh", "-c", cmd, ok=ok)
    check(web("echo $PASSWORD $level; cat /files/key /page/page; echo written > /disk/f && cat /disk/f").split() == ["from-a-secret", "from-a-configmap", "in-a-filea-pagewritten"], "Secrets and ConfigMaps in its environment and files, and a volume, through exec")
    # Its tokens: the API's, with the account's rights and no more, and one for another audience.
    sa = "/var/run/secrets/kubernetes.io/serviceaccount"
    pods_token = f"-H 'Authorization: Bearer {web(f'cat {sa}/token').strip()}'"
    got = [as_node("GET", f"/api/v1/namespaces/app/{p}", who=pods_token) for p in ("pods", "secrets")]
    check(got == ["200", "403"], f"its service account's token has that account's rights: pods {got[0]}, secrets {got[1]}")
    claims = json.loads(base64.urlsafe_b64decode(web("cat /vault/token").split(".")[1] + "=="))
    check(claims["aud"] == ["vault"] and claims["kubernetes.io"]["pod"]["name"] == "web", "a projected token for the audience the pod asks for")
    check(f"hello from web" in k("logs", "-n", "app", "web"), "its logs are read")
    until("the other node's pod reached it", lambda: "a-page" in k("logs", "-n", "app", "other", ok=False), t=30)
    check(True, "the pod of the other node reaches it through its Service")
    check("container_memory" in k("get", "--raw", f"/api/v1/nodes/{KEYED}/proxy/metrics/cadvisor", ok=False), "its metrics are read through the API server")
    events = until("the pod's events", lambda: k("get", "events", "-n", "app", "--field-selector", "involvedObject.name=web", "-o", "jsonpath={.items[*].reason}"))
    check("Started" in events, f"its events are written ({events})")

    # 3. What its certificate reaches, and the key.
    status = {"status": {"conditions": [{"type": "Ready", "status": "False"}]}}
    masters = {"metadata": {"name": "mine"}, "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "cluster-admin"}, "subjects": [{"kind": "User", "name": f"system:node:{KEYED}"}]}
    cases = [
        ("200", "its pod's Secret", "GET", "/api/v1/namespaces/app/secrets/files", None),
        ("403", "the Secret of the other node's pod", "GET", "/api/v1/namespaces/app/secrets/others", None),
        ("403", "a Secret no pod uses", "GET", "/api/v1/namespaces/app/secrets/nobodys", None),
        ("403", "every Secret", "GET", "/api/v1/secrets", None),
        ("403", "a Secret written", "PATCH", "/api/v1/namespaces/app/secrets/files", {"data": {}}),
        ("200", "its own Node's status", "PATCH", f"/api/v1/nodes/{KEYED}/status", {"status": {}}),
        ("403", "another Node's status", "PATCH", f"/api/v1/nodes/{TOKENED}/status", status),
        ("403", "another Node deleted", "DELETE", f"/api/v1/nodes/{SERVER}", None),
        ("403", "a role of the control plane for itself", "PATCH", f"/api/v1/nodes/{KEYED}", {"metadata": {"labels": {"node-role.kubernetes.io/control-plane": ""}}}),
        ("403", "every other node's traffic, by its pods' network", "PATCH", f"/api/v1/nodes/{KEYED}", {"spec": {"podCIDR": "0.0.0.0/0", "podCIDRs": ["0.0.0.0/0"]}}),
        ("403", "the other node's pod", "GET", "/api/v1/namespaces/app/pods/other", None),
        ("403", "a command in the other node's pod", "POST", "/api/v1/namespaces/app/pods/other/exec?command=id", {}),
        ("403", "every pod", "GET", "/api/v1/pods", None),
        ("403", "a pod made", "POST", "/api/v1/namespaces/app/pods", {"metadata": {"name": "x"}, "spec": {"nodeName": KEYED, "containers": [{"name": "c", "image": "busybox"}]}}),
        ("403", "a token of another account", "POST", "/api/v1/namespaces/kube-system/serviceaccounts/default/token", {"spec": {}}),
        ("403", "cluster-admin for itself", "POST", "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings", masters),
        ("403", "a Deployment", "POST", "/apis/apps/v1/namespaces/app/deployments", {"metadata": {"name": "x"}}),
        ("403", "a namespace deleted", "DELETE", "/api/v1/namespaces/app", None),
        ("403", "a join key made", "POST", "/api/v1/namespaces/kube-system/secrets", {"metadata": {"name": "bootstrap-token-aaaaaa"}, "type": "bootstrap.kubernetes.io/token"}),
        ("403", "a server let into the control plane, with the keys they share", "POST", "/raft/v1/members", {"addr": "127.0.0.1:1"}),
        ("403", "a server taken out of it", "DELETE", "/raft/v1/members/1", None),
    ]
    for want, what, method, path, body in cases:
        got = as_node(method, path, body)
        check(got == want, f"the node's certificate, {what}: {got}" + ("" if got == want else f", not {want}"))
    bearer = f"-H 'Authorization: Bearer {key}'"
    got = [as_node("GET", p, who=bearer) for p in ("/apis/certificates.k8s.io/v1/certificatesigningrequests", "/api/v1/secrets", "/api/v1/nodes", "/api/v1/pods", "/apis/apps/v1/deployments")]
    got.append(as_node("POST", "/raft/v1/members", {"addr": "127.0.0.1:1"}, who=bearer))
    check(got == ["200"] + ["403"] * 5, f"the join key itself reads the requests, and no Secret, Node, pod or Deployment, and lets no server in: {' '.join(got)}")

    # 4. Those who may not come in. Each a second node agent, run for a while beside the machine's own.
    def tries(name, key, seconds=6, machine=""):
        d = f"/tmp/{name}-{key[:6]}{machine}"
        return on(TOKENED, f"mkdir -p {d} && echo {key} > {d}/key && KIB_AUTO_UPDATE=0 DO_NOT_TRACK=1 timeout {seconds} kib node --server {server} --ca-file /etc/kib/ca.pem --join-key-file {d}/key --name {name} --dir {d} --port 10299 --simulate 2>&1; ls {d}", ok=False)
    def token(*a): return on(SERVER, "kib token " + " ".join(a) + " 2>&1", ok=False)
    short = on(SERVER, "kib token create --ttl 1s 2> /dev/null").strip()
    gone = on(SERVER, "kib token create --ttl 1h --description gone 2> /dev/null").strip()
    check(gone[:6] in token("list") and "gone" in token("list"), "kib token list shows the keys")
    token("revoke", gone[:6])
    time.sleep(1.2)
    with concurrent.futures.ThreadPoolExecutor() as ex:
        impostor, expired, revoked = ex.map(lambda a: tries(*a), [(KEYED, key), ("late", short), ("sent-away", gone)])
    check("is in the cluster already" in impostor and "node.pem" not in impostor, "a second machine that says it is the first is refused")
    check("join key is refused" in expired and "node.pem" not in expired, "an expired key is refused")
    check("join key is refused" in revoked and "node.pem" not in revoked, "a revoked key is refused")
    check(ready() == 3 and len(k("get", "nodes", "--no-headers").splitlines()) == 3, "the cluster has its three nodes, all Ready")
    # A cloud's group: a machine is made anew under the name of one that died.
    group = on(SERVER, "kib token create --ttl 0 --replace-lost --description a-group 2> /dev/null").strip()
    check(re.search(rf"^{group[:6]} +never +a-group \(replaces lost nodes\)$", token("list"), re.M), "a group's key does not expire, and the list says what else it does")
    uid = lambda: k("get", "node", "vm", "-o", "jsonpath={.metadata.uid}", ok=False)
    check("node.pem" in tries("vm", group, 4), "a machine of the group joins")
    first = uid()
    check("once nothing has been heard of it for 300 s" in tries("vm", group, 4, "-again") and uid() == first, "another under its name is refused while the first was there a moment ago")
    long_ago = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 600))
    k("patch", "node", "vm", "--subresource=status", "-p", json.dumps({"status": {"conditions": [{"type": "Ready", "status": "Unknown", "lastTransitionTime": long_ago + "Z"}]}}))
    k("patch", "lease", "-n", "kube-node-lease", "vm", "--type=merge", "-p", json.dumps({"spec": {"renewTime": long_ago + ".000000Z"}}))
    check("is in the cluster already" in tries("vm", key, 4, "-by-hand") and uid() == first, "the first one lost for ten minutes: refused with another key")
    check("node.pem" in tries("vm", group, 6, "-new") and uid() not in ("", first), "and let in with the group's, as a new Node")
    k("delete", "node", "vm")

    # 5. From the administrator's token to a join key, while a pod runs.
    def container(): return k("get", "pod", "-n", "app", "other", "-o", "jsonpath={.metadata.uid} {.status.containerStatuses[0].containerID} {.status.containerStatuses[0].restartCount}")
    before = container(), k("get", "node", TOKENED, "-o", "jsonpath={.metadata.uid}")
    move = on(SERVER, "kib token create 2> /dev/null").strip()
    out = on(TOKENED, f"{env} KIB_ROLE=node KIB_SERVER={server} KIB_JOIN_KEY={move} KIB_RECONFIGURE=1 sh /rel/install.sh 2>&1")
    check("this node has its own certificate" in out and "token" not in on(TOKENED, "ls /etc/kib"), "the third machine moves to a join key, and the administrator's token leaves it")
    until("its node works again", lambda: "of-the-other-node" in k("exec", "-n", "app", "other", "--", "cat", "/files/key", ok=False), t=30)
    check((container(), k("get", "node", TOKENED, "-o", "jsonpath={.metadata.uid}")) == before, "its Node and its pod's container are the same")
    check(as_node("GET", "/api/v1/secrets", m=TOKENED) == "403" and as_node("GET", "/api/v1/namespaces/app/secrets/others", m=TOKENED) == "200", "it now reaches its own pods' Secrets only")

    # A node starts again without the key; revoking it changes nothing for who joined.
    token("revoke", key[:6])
    on(KEYED, "systemctl restart kib-node")
    k("delete", "pod", "-n", "app", "web", "--wait=true")
    k("apply", "-f", "-", inp=PODS)
    k("wait", "-n", "app", "--for=condition=Ready", "pod/web", "--timeout=60s")
    check(web("cat /disk/f").strip() == "written", "its agent started again and the key revoked, the node runs a new pod with the same volume")

    # 6.
    if RENEW:
        serial = lambda: on(KEYED, "openssl x509 -in /var/lib/kib/node.pem -noout -serial -enddate").replace("\n", " ")
        first = serial()
        say(f"waiting for the certificate, good for 600 s, to be renewed ({first})")
        until("a new certificate", lambda: serial() != first, t=600, every=5)
        took = time.time() - joined
        check(took < 600, f"the node renewed its certificate after {took:.0f} s of 600: {serial()}")
        time.sleep(max(0, joined + 660 - time.time()))
        check(ready() == 3 and "container_memory" in k("get", "--raw", f"/api/v1/nodes/{KEYED}/proxy/metrics/cadvisor", ok=False) and as_node("GET", f"/api/v1/nodes/{KEYED}") == "200", "past the first one's end, the node is Ready with the new one")


try:
    main()
    say("PASS" if not failed else f"FAIL: {len(failed)}\n  " + "\n  ".join(failed))
finally:
    if os.environ.get("KEEP") != "1":
        clean()
sys.exit(1 if failed else 0)
