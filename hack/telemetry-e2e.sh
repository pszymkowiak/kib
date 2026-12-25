#!/usr/bin/env bash
# Telemetry end to end, on this machine only: a local sink stands for PostHog
# (--telemetry-endpoint, --telemetry-key), one `kib serve --simulate` with a fresh
# directory posts its kib_install report there, which must have every section and
# none of the names, images or addresses of what the cluster runs; then one
# kib_milestone event per milestone the cluster reached.
# Usage: hack/telemetry-e2e.sh [path/to/kib]   (needs python3 and curl)
# KEEP=FILE keeps the posted report there (pretty JSON).
set -u
unset DO_NOT_TRACK KIB_TELEMETRY # someone's own opt-out: this test posts to its own sink alone
KIB=${1:-target/release/kib}
D=$(mktemp -d)
API=$((20000 + RANDOM % 10000)); SINK=$((API + 1)); LOGS=$((API + 2))
fails=0
ok() { echo "ok   $1"; }
ko() { echo "FAIL $1${2:+: $2}"; fails=$((fails + 1)); }
cat > "$D/sink.py" <<'PY'
import http.server, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        with open(sys.argv[2], 'ab') as f:
            f.write(self.path.encode() + b' ' + body + b'\n')
        self.send_response(200); self.send_header('Content-Length', '15'); self.end_headers(); self.wfile.write(b'{"status":"Ok"}')
    def log_message(self, *a): pass
http.server.HTTPServer(('127.0.0.1', int(sys.argv[1])), H).serve_forever()
PY
python3 -I "$D/sink.py" $SINK "$D/posted" & sink=$!
"$KIB" serve --simulate --dir "$D/kib" --listen 127.0.0.1:$API --port $LOGS \
  --telemetry-endpoint http://127.0.0.1:$SINK/i/v0/e/ --telemetry-key phc_e2e > "$D/log" 2>&1 & kib=$!
trap 'kill $kib $sink 2> /dev/null; wait 2> /dev/null; rm -rf "$D"' EXIT
for _ in $(seq 50); do curl -sf http://127.0.0.1:$API/readyz > /dev/null && break; sleep 0.2; done
# Something to count, named as a user's things are: a private image, a private CRD group,
# an owner's address in an annotation, a Helm release, a well-known project's CRD.
KIB_TELEMETRY=0 "$KIB" apply --server http://127.0.0.1:$API -f - > /dev/null <<'YAML'
apiVersion: v1
kind: Namespace
metadata: {name: acme-prod}
---
apiVersion: v1
kind: Pod
metadata: {name: secret-db, namespace: acme-prod, labels: {team: payments}, annotations: {acme.com/owner: bob@acme.com}}
spec:
  hostUsers: false
  containers:
  - name: db
    image: registry.corp.example/team/app:1.2
    env: [{name: TOKEN, value: s3cr3t-token}]
    securityContext: {seccompProfile: {type: RuntimeDefault}}
    readinessProbe: {exec: {command: [/bin/acme-check]}}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: acme-web, namespace: acme-prod, labels: {app.kubernetes.io/name: acme-web}}
spec:
  replicas: 2
  selector: {matchLabels: {app: acme-web}}
  template:
    metadata: {labels: {app: acme-web, app.kubernetes.io/name: acme-web}}
    spec:
      containers:
      - name: web
        image: nginx:1.27
        livenessProbe: {httpGet: {port: 80, path: /}}
        resources: {requests: {cpu: 10m}}
---
apiVersion: v1
kind: Service
metadata: {name: acme-web, namespace: acme-prod}
spec: {type: NodePort, selector: {app: acme-web}, ports: [{port: 80}]}
---
apiVersion: v1
kind: Secret
metadata: {name: sh.helm.release.v1.acme-web.v1, namespace: acme-prod, labels: {owner: helm}}
type: helm.sh/release.v1
data: {release: czNjcjN0LXRva2Vu}
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: invoices.billing.acme.internal}
spec:
  group: billing.acme.internal
  scope: Namespaced
  names: {plural: invoices, singular: invoice, kind: Invoice}
  versions: [{name: v1, served: true, storage: true, schema: {openAPIV3Schema: {type: object, x-kubernetes-preserve-unknown-fields: true}}}]
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: certificates.cert-manager.io}
spec:
  group: cert-manager.io
  scope: Namespaced
  names: {plural: certificates, singular: certificate, kind: Certificate}
  versions: [{name: v1, served: true, storage: true, schema: {openAPIV3Schema: {type: object, x-kubernetes-preserve-unknown-fields: true}}}]
YAML
# Clients by family, and paths kib does not serve: an old built-in version, and a version of
# the private CRD group no CRD declares.
curl -s -o /dev/null -A "acme-deployer/3.1" http://127.0.0.1:$API/apis/billing.acme.internal/v9/namespaces/acme-prod/invoices/secret-db
curl -s -o /dev/null -A "kubectl/v1.35.0 (linux/amd64) kubernetes/abcdef0" http://127.0.0.1:$API/apis/batch/v1beta1/cronjobs
curl -s -o /dev/null -A "kubectl/v1.35.0 (linux/amd64) kubernetes/abcdef0" http://127.0.0.1:$API/api/v1/namespaces/acme-prod/pods
grep -q 'telemetry: kib sends anonymous usage statistics' "$D/log" && ok "the first start's notice" || ko "the first start's notice" "$(grep telemetry "$D/log")"
[ -s "$D/kib/telemetry-id" ] && ok "an installation id kept" || ko "an installation id kept"
for _ in $(seq 100); do [ -s "$D/posted" ] && break; sleep 0.2; done
if [ ! -s "$D/posted" ]; then
  ko "kib_install posted" "nothing in 20 s"
else
  path=$(head -1 "$D/posted" | cut -d' ' -f1); body=$(head -1 "$D/posted" | cut -d' ' -f2-)
  [ "$path" = /i/v0/e/ ] && ok "posted to the capture path" || ko "posted to the capture path" "$path"
  echo "$body" > "$D/body.json"
  [ -n "${KEEP:-}" ] && python3 -I -m json.tool "$D/body.json" > "$KEEP"
  size=$(wc -c < "$D/body.json")
  [ "$size" -lt 32768 ] && ok "under 32 KB ($size bytes)" || ko "under 32 KB" "$size bytes"
  python3 -I - "$D/body.json" "$(cat "$D/kib/telemetry-id")" <<'PY' && ok "the payload's fields" || ko "the payload's fields"
import json, sys
b = json.load(open(sys.argv[1])); p = b["properties"]
assert b["event"] == "kib_install" and b["api_key"] == "phc_e2e" and b["distinct_id"] == sys.argv[2].strip(), b
assert p["$process_person_profile"] is False and p["$geoip_disable"] is True and p["$ip"] == "0.0.0.0"
assert p["role"] == "serve" and p["os"] == "linux" and p["kib_version"]
c, u, e = p["cluster"], p["usage"], p["environment"]
assert c["pods"] == "1-10" and c["pods_with_user_namespaces"] == "1-10" and c["pods_with_seccomp"] == "1-10", c
assert p["features"]["simulated"] is True and p["features"]["cni"] == "kib", p["features"]
assert p["features"]["runtime"] == "kib-sim" and p["features"]["config_format"] == "flags", p["features"]
# Workloads, services, Helm, ecosystem, images, pod features.
assert c["workloads"]["deployments"] == "1-10" and c["workloads"]["replicasets"] == "1-10", c["workloads"]
assert c["services_by_type"]["NodePort"] == "1-10" and c["helm_releases"] == "1-10", c
assert c["ecosystem"] == {"projects": ["cert-manager"], "custom_crd_groups": "1-10"}, c["ecosystem"]
assert c["images"]["registries"]["private"] == "1-10" and c["images"]["registries"]["docker_library"] == "1-10", c["images"]
assert c["images"]["public"] == {"nginx": "1-10"} and c["images"]["pinning"]["tag"] == "1-10", c["images"]
f = c["pod_features_percent"]
assert f["user_namespaces"] > 0 and f["liveness_probe"] > 0 and f["readiness_probe"] > 0 and f["requests"] > 0 and f["owned"] > 0, f
assert c["probe_types"]["http"] == "1-10" and c["probe_types"]["exec"] == "1-10", c["probe_types"]
assert c["well_known_labels_percent"]["app.kubernetes.io/name"] > 0, c["well_known_labels_percent"]
assert c["store_objects"] != "0" and c["store_bytes"] != "0" and c["node_runtimes"]["kib-sim"] == "1-10", c
# Clients, gaps, latencies.
assert p["usage"]["api_requests"].get("APPLY Pod", 0) >= 1 and u["api_requests"].get("APPLY Namespace", 0) >= 1, u["api_requests"]
assert u["clients"].get("kib", 0) >= 1 and u["clients"].get("kubectl") == 2 and u["clients"].get("other", 0) >= 1, u["clients"]
assert u["client_versions"] == {"kubectl 1 35": 2}, u["client_versions"]
assert u["compat_gaps"].get("404 LIST batch/v1beta1/cronjobs") == 1 and u["compat_gaps"].get("404 GET other/-/-") == 1, u["compat_gaps"]
assert set(u["api_latency_ms"]["GET"]) == {"p50", "p95", "p99", "count"}, u["api_latency_ms"]
assert u["requests_per_minute"] != "0" and "watches_open" in u, u
# Environment and lifecycle: names from fixed lists only.
assert e["cgroup"] in ("v1", "v2", "none") and e["install_method"] in ("deb", "rpm", "apk", "brew", "install_sh", "binary", "container"), e
assert e["launcher"] in ("cluster_create", "systemd", "container", "shell") and e["filesystem"] != "", e
assert p["lifecycle"]["days_since_install"] == 0, p["lifecycle"]
h = p["hardware"]
assert h["machine"] and h["disk"] and h["cpu_level"] and "-" in p["cpu_threads"] + "-" and "cpus" not in p, h
assert "1-10" in c["node_architectures"].values() and c["cpu_threads"] and c["memory"], c
# The machine's own addresses, disks and interfaces are not in it.
import glob, os, re
body = json.dumps(b)
macs = [open(f).read().strip() for f in glob.glob("/sys/class/net/*/address")]
own = [m for m in macs if m and m != "00:00:00:00:00:00"] + os.popen("ip -o addr 2>/dev/null | awk '{sub(\"/.*\",\"\",$4); print $4}'").read().split()
for f in ["/etc/machine-id", "/sys/class/dmi/id/product_name", "/sys/class/dmi/id/board_name"] + glob.glob("/sys/block/*/device/model"):
    try: own.append(open(f).read().strip())
    except OSError: pass
found = [x for x in own if len(x) > 4 and x in body]
assert not found and not re.search(r"\b(?!0\.0\.0\.0)\d{1,3}(\.\d{1,3}){3}\b", body), found
PY
  leaked=$(for s in secret-db acme registry.corp.example team/app app:1.2 s3cr3t-token czNjcjN0 payments bob@acme.com billing invoices \
      acme-deployer 127.0.0.1 "$D" "$(hostname)"; do grep -qF -- "$s" "$D/body.json" && echo "$s"; done)
  [ -z "$leaked" ] && ok "no name, image, address or path in it" || ko "no name, image, address or path in it" "$leaked"
fi
# The milestones the cluster reached, one event each, once the report has gone.
for _ in $(seq 100); do [ "$(grep -c kib_milestone "$D/posted" 2> /dev/null)" -ge 4 ] && break; sleep 0.2; done
python3 -I - "$D/posted" <<'PY' && ok "milestone events" || ko "milestone events" "$(grep -o '"milestone":"[a-z_]*"' "$D/posted" | tr '\n' ' ')"
import json, sys
ms = [json.loads(l.split(' ', 1)[1]) for l in open(sys.argv[1]) if 'kib_milestone' in l]
names = sorted(m["properties"]["milestone"] for m in ms)
assert {"first_pod_running", "first_deployment", "first_helm_release", "first_crd"} <= set(names) and len(names) == len(set(names)), names
assert all(m["properties"]["$ip"] == "0.0.0.0" and set(m["properties"]) == {"milestone", "kib_version", "role", "days_since_install", "$process_person_profile", "$geoip_disable", "$ip"} for m in ms), ms
PY
"$KIB" telemetry show --dir "$D/kib" --telemetry-key phc_e2e | grep -q '^telemetry: on' && ok "kib telemetry show" || ko "kib telemetry show"
DO_NOT_TRACK=1 "$KIB" telemetry show --dir "$D/kib" | grep -q '^telemetry: off (DO_NOT_TRACK' && ok "DO_NOT_TRACK turns it off" || ko "DO_NOT_TRACK turns it off"
# `kib telemetry off` without a configuration, as on a laptop: kept for this user, and a kib
# already running stops, here before its first report (10 s after its start).
export HOME="$D/home" XDG_STATE_HOME='' XDG_DATA_HOME=''; mkdir -p "$HOME"; unset SUDO_USER
if [ -e /etc/kib/kib.toon ] || [ -e /etc/kib/node.toon ]; then
  echo "skip kib telemetry off (kib is installed here: it would change its configuration)"
else
  posted=$(wc -l < "$D/posted")
  "$KIB" serve --simulate --dir "$D/kib2" --listen 127.0.0.1:$((API + 7)) --port $((LOGS + 7)) \
    --telemetry-endpoint http://127.0.0.1:$SINK/i/v0/e/ --telemetry-key phc_e2e > "$D/log2" 2>&1 & kib2=$!
  sleep 2; "$KIB" telemetry off > /dev/null && ok "kib telemetry off" || ko "kib telemetry off"
  sleep 12; kill $kib2
  "$KIB" version --telemetry-endpoint http://127.0.0.1:$SINK/i/v0/e/ --telemetry-key phc_e2e > /dev/null; sleep 1
  [ "$(grep -c 'nothing more is sent' "$D/log2")" = 1 ] && [ "$(grep -vc kib_milestone "$D/posted")" = "$(head -$posted "$D/posted" | grep -vc kib_milestone)" ] && ok "nothing sent after it, by a running kib nor a command" || ko "nothing sent after it" "$(tail -3 "$D/log2")"
  "$KIB" telemetry show --telemetry-key phc_e2e | grep -q '^telemetry: off (off in ' && ok "shown off" || ko "shown off"
  "$KIB" telemetry on > /dev/null && "$KIB" telemetry show --telemetry-key phc_e2e | grep -q '^telemetry: on' && ok "kib telemetry on" || ko "kib telemetry on"
fi
[ $fails = 0 ] && echo "PASS" || { echo "$fails failed; kib's log:"; tail -20 "$D/log"; exit 1; }
