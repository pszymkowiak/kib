#!/usr/bin/env bash
# End-to-end test: starts kib on a fresh state directory and drives it with
# kubectl, running real containers. Needs root, crun, kubectl, curl and
# openssl, and reaches Docker Hub and example.com.
# Usage: hack/e2e.sh KIB_BINARY
KIB=${1:?usage: hack/e2e.sh KIB_BINARY}
# TMPDIR must not be on an overlayfs: the pods' overlays cannot nest in one.
DIR=$(mktemp -d "${TMPDIR:-/tmp}/kib-e2e.XXXX"); K="kubectl -s http://127.0.0.1:8080 -n default"; fails=0
ok() { echo "ok    $*"; }
bad() { echo "FAIL  $*"; fails=$((fails + 1)); }
is() { [ "$3" = "$2" ] && ok "$1" || bad "$1: wanted '$2', got '$3'"; }
ms() { echo $(( ($(date +%s%N) - $1) / 1000000 )); }
eventually() { # description, seconds, command...
  local d=$1 end=$((SECONDS + $2)); shift 2
  until "$@" > /dev/null 2>&1; do [ $SECONDS -ge $end ] && { bad "$d (still not after the timeout)"; return 1; }; sleep 0.1; done; ok "$d"
}
start() { "$KIB" serve --dir "$DIR" "$@" >> "$DIR/kib.log" 2>&1 & KPID=$!; }
pids() { crun list 2> /dev/null | awk -v d="$DIR" 'index($4, d) && $3 == "running" {print $2}' | sort | tr '\n' ' '; }
ctrs() { pids | wc -w | tr -d ' '; }
ctrs_are() { [ "$(ctrs)" = "$1" ]; }
field() { $K get "$1" -o jsonpath="$2" 2> /dev/null; }
busybox() { # name, restartPolicy, shell command
  printf 'apiVersion: v1\nkind: Pod\nmetadata: {name: %s}\nspec:\n  restartPolicy: %s\n  terminationGracePeriodSeconds: 10\n  containers:\n  - name: c\n    image: busybox\n    env: [{name: FOO, value: bar}]\n    command: ["sh", "-c", %s]\n' "$1" "$2" "$(printf '%s' "$3" | sed 's/\\/\\\\/g; s/"/\\"/g; s/^/"/; s/$/"/')" | $K apply -f - > /dev/null
}
cleanup() {
  kill $KPID 2> /dev/null
  for c in $(crun list 2> /dev/null | awk -v d="$DIR" 'index($4, d) {print $1}'); do crun delete -f "$c" > /dev/null 2>&1; done
  grep -o " ${DIR}[^ ]*" /proc/mounts | sort -r | while read -r m; do umount -l "$m" 2> /dev/null; done
  for n in $(ip netns list | grep -o '^kib[0-9]*'); do ip netns del "$n"; done
  for t in $(ip -br link | grep -oE '^kib[0-9]+(-net)?' | sort -ru); do ip link del "$t" 2> /dev/null; done
  rm -rf "$DIR"
}
trap cleanup EXIT

echo "# start"
start; eventually "kib answers on loopback" 10 curl -sf http://127.0.0.1:8080/healthz
is "one node is registered" 1 "$($K get nodes --no-headers | wc -l)"

echo "# deployment, readiness probe, service"
cat > "$DIR/web.yaml" << 'Y'
apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  replicas: 2
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      terminationGracePeriodSeconds: 10
      containers:
      - name: web
        image: nginx:alpine
        resources: {limits: {cpu: "1", memory: 128Mi}}
        readinessProbe: {httpGet: {path: /, port: 80}, periodSeconds: 1}
---
apiVersion: v1
kind: Service
metadata: {name: web}
spec:
  selector: {app: web}
  ports: [{port: 18080, targetPort: 80}]
Y
t=$(date +%s%N); $K apply -f "$DIR/web.yaml" > /dev/null
eventually "2 pods become ready (first pull of the image)" 120 $K rollout status deploy/web --timeout=1s; echo "      took $(ms $t) ms with the image pull"
IP=$(field pods "{.items[0].status.podIP}"); SVC=http://$(field svc/web "{.spec.clusterIP}"):18080
is "a pod answers on its own IP" 200 "$(curl -s -m 3 -o /dev/null -w '%{http_code}' "http://$IP/")"
is "the service answers at its cluster address, from the node" 200 "$(curl -s -m 3 -o /dev/null -w '%{http_code}' "$SVC/")"
for _ in $(seq 20); do curl -s -m 3 -o /dev/null "$SVC/spread"; done
served=0; for p in $($K get pods -l app=web -o name); do [ "$($K logs "$p" | grep -c 'GET /spread')" -gt 0 ] && served=$((served + 1)); done
is "the service spreads 20 requests over both pods" 2 "$served"
P=$($K get pods -l app=web -o name | head -1)
is "logs carry no init marker and no kernel noise" 0 "$($K logs "$P" | grep -cE '^KIB |anonymous-instance|^\[ +[0-9]')"
is "logs --tail=2 returns 2 lines" 2 "$($K logs "$P" --tail=2 | wc -l)"

echo "# exit codes, restarts, environment, network"
busybox seven Never 'exit 7'; busybox fine Never 'echo FOO=$FOO; id -u; touch /written && echo WROTE'
busybox crash Always 'exit 3'
busybox out Never "nslookup example.com > /dev/null && echo DNS_OK; wget -q -T 5 -O /dev/null http://example.com && echo OUT_OK; wget -q -T 5 -O - $SVC/ | grep -c '<title>'"
eventually "the pod that exits 7 is Failed" 60 sh -c "[ \"\$($K get pod seven -o jsonpath='{.status.phase}')\" = Failed ]"
is "its exit code is 7" 7 "$(field pod/seven '{.status.containerStatuses[0].state.terminated.exitCode}')"
eventually "the pod that exits 0 is Succeeded" 30 sh -c "[ \"\$($K get pod fine -o jsonpath='{.status.phase}')\" = Succeeded ]"
is "env, root user and writable root filesystem" "FOO=bar 0 WROTE" "$($K logs fine | tr -d '\r' | tr '\n' ' ' | sed 's/ $//')"
eventually "a crashing pod is restarted at least twice" 30 sh -c "[ \"\$($K get pod crash -o jsonpath='{.status.containerStatuses[0].restartCount}')\" -ge 2 ]"
eventually "the network pod finishes" 60 sh -c "[ \"\$($K get pod out -o jsonpath='{.status.phase}')\" = Succeeded ]"
is "DNS, outbound HTTP, and the service from inside a pod" "DNS_OK OUT_OK 1" "$($K logs out | tr -d '\r' | tr '\n' ' ' | sed 's/ $//')"
$K delete pod seven fine crash out > /dev/null

echo "# liveness probe"
printf 'apiVersion: v1\nkind: Pod\nmetadata: {name: sick}\nspec:\n  containers:\n  - name: c\n    image: nginx:alpine\n    livenessProbe: {httpGet: {path: /missing, port: 80}, periodSeconds: 1, failureThreshold: 2}\n' | $K apply -f - > /dev/null
eventually "a pod failing its liveness probe is restarted" 30 sh -c "[ \"\$($K get pod sick -o jsonpath='{.status.containerStatuses[0].restartCount}')\" -ge 1 ]"
$K delete pod sick > /dev/null

echo "# graceful stop"
busybox polite Always "trap 'wget -q -T 2 -O /dev/null $SVC/goodbye; exit 0' TERM; while true; do sleep 0.1; done"
eventually "the pod with a TERM handler runs" 30 sh -c "[ \"\$($K get pod polite -o jsonpath='{.status.phase}')\" = Running ]"
sleep 0.5; PID=$(cat "$DIR/pods/$(field pod/polite '{.metadata.uid}')/c/c/pid"); t=$(date +%s%N); $K delete pod polite > /dev/null
eventually "its container is gone well before the 10 s grace period" 5 sh -c "[ -n '$PID' ] && ! kill -0 $PID"; echo "      gone after $(ms $t) ms"
said=0; for p in $($K get pods -l app=web -o name); do said=$((said + $($K logs "$p" | grep 'GET /goodbye' | grep -vc 'request:'))); done
is "the container got its signal and ran its handler" 1 "$said"

echo "# scale"
t=$(date +%s%N); $K scale deploy/web --replicas=6 > /dev/null
eventually "6 pods ready" 60 sh -c "[ \"\$($K get deploy web -o jsonpath='{.status.readyReplicas}')\" = 6 ]"; echo "      2 -> 6 took $(ms $t) ms"
is "6 containers run" 6 "$(ctrs)"

echo "# rolling update under load"
( n=0; bad=0; while [ ! -e "$DIR/stop" ]; do n=$((n + 1)); [ "$(curl -s -m 2 -o /dev/null -w '%{http_code}' "$SVC/")" = 200 ] || bad=$((bad + 1)); done; echo "$n $bad" > "$DIR/load" ) &
LOAD=$!
sleep 0.5; t=$(date +%s%N); $K set env deploy/web RELEASE=2 > /dev/null
eventually "the new template is rolled out" 90 sh -c "$K rollout status deploy/web --timeout=1s && [ \"\$($K get pods -l app=web --no-headers | wc -l)\" = 6 ]"; echo "      rollout of 6 took $(ms $t) ms"
sleep 0.5; touch "$DIR/stop"; wait $LOAD; read -r total failed < "$DIR/load"
is "no request failed during the rollout ($total sent)" 0 "$failed"
eventually "the old containers are gone" 20 ctrs_are 6

echo "# kib dies and comes back"
IP=$($K get pods -l app=web -o jsonpath='{.items[0].status.podIP}')
before=$(pids); kill -9 $KPID; wait $KPID 2> /dev/null
is "pods keep serving while kib is down" 200 "$(curl -s -m 3 -o /dev/null -w '%{http_code}' "http://$IP/")"
start; eventually "kib answers again" 10 curl -sf http://127.0.0.1:8080/healthz; sleep 3
is "the same containers are still running, none restarted" "$before" "$(pids)"
is "the deployment is still there and ready" 6 "$(field deploy/web '{.status.readyReplicas}')"
is "no pod was restarted" 0 "$($K get pods -l app=web -o jsonpath='{range .items[*]}{.status.containerStatuses[0].restartCount}{"\n"}{end}' | grep -vc '^0$')"
eventually "the service answers again" 10 curl -sf -m 2 -o /dev/null "$SVC/"

echo "# delete"
$K delete deploy web > /dev/null; $K delete svc web > /dev/null
eventually "all containers are gone" 20 ctrs_are 0
eventually "all veth devices are gone" 10 sh -c "! ip -br link | grep -q '^kib[1-9]'"
eventually "all network namespaces are gone" 10 sh -c "! ip netns list | grep -q '^kib'"
eventually "all root mounts are gone" 10 sh -c "! grep -q '$DIR' /proc/mounts"
eventually "the service answers no more" 10 sh -c "! curl -s -m 1 -o /dev/null $SVC/"
is "no pod is left" 0 "$($K get pods --no-headers 2> /dev/null | wc -l)"

echo "# TLS and token"
kill $KPID; wait $KPID 2> /dev/null
"$KIB" serve --dir "$DIR" --listen 0.0.0.0:8443 > /dev/null 2>&1; is "refuses a public address without TLS and a token" 1 $?
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout "$DIR/key.pem" -out "$DIR/cert.pem" -days 1 -subj /CN=kib -addext "subjectAltName=IP:127.0.0.1" 2> /dev/null
echo s3cret > "$DIR/token"
start --listen 127.0.0.1:8443 --tls-cert "$DIR/cert.pem" --tls-key "$DIR/key.pem" --token-file "$DIR/token"
eventually "kib answers over HTTPS" 10 curl -sf --cacert "$DIR/cert.pem" https://127.0.0.1:8443/healthz
T="kubectl --server https://127.0.0.1:8443 --certificate-authority $DIR/cert.pem -n default"
is "kubectl with the token lists the node" 1 "$($T --token s3cret get nodes --no-headers 2> /dev/null | wc -l)"
is "a request without the token gets 401" 401 "$(curl -s --cacert "$DIR/cert.pem" -o /dev/null -w '%{http_code}' https://127.0.0.1:8443/api/v1/pods)"
is "a request with a wrong token gets 401" 401 "$(curl -s --cacert "$DIR/cert.pem" -H 'Authorization: Bearer nope' -o /dev/null -w '%{http_code}' https://127.0.0.1:8443/api/v1/pods)"
is "the state survived three restarts" default "$($T --token s3cret get ns -o jsonpath='{.items[0].metadata.name}' 2> /dev/null)"

echo
[ "$fails" = 0 ] && echo "PASS" || { echo "$fails FAILED"; echo "--- kib log"; tail -20 "$DIR/kib.log"; }
exit "$fails"
