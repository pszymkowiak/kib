#!/usr/bin/env bash
# What the upstream NetworkPolicy tests (FOCUS=Netpol hack/conformance.sh) do not look at, on kib's
# own pod network: Services and node ports by the kernel, the client's address kept, probes, DNS let
# out and nothing else, pods isolated from their first moment, kib killed with SIGKILL while others
# knock, labels changed, and no rule left with the last policy. In a cluster of two nodes of its own
# (`kib cluster create --docker`), deleted at the end. Needs Docker and kubectl. About a minute.
# Its files stay in target/netpol-e2e.
#   hack/network-policy-e2e.sh [KIB]    KIB: a static kib binary (default: the musl release build)
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
KIB=$(realpath "${1:-target/x86_64-unknown-linux-musl/release/kib}")
CLUSTER=${CLUSTER:-netpol-e2e}
N=kib-$CLUSTER
IMAGE=registry.k8s.io/e2e-test-images/agnhost:2.66.1
WORK=$PWD/target/$CLUSTER
mkdir -p "$WORK"
KUBECONFIG=$(mktemp)
export KUBECONFIG KIB_TELEMETRY=0
fails=0
is() { # what, got, expected (a pattern)
  # shellcheck disable=SC2053 # a pattern
  if [[ "$2" == $3 ]]; then echo "ok    $1"; else echo "FAIL  $1: got '$2', expected '$3'"; fails=$((fails + 1)); fi
}
if "$KIB" cluster list | grep -w "$CLUSTER" > /dev/null; then echo "a cluster $CLUSTER exists already"; exit 1; fi
cleanup() {
  for i in 1 2; do docker logs "$N-$i" > "$WORK/node-$i.log" 2>&1; done
  "$KIB" cluster delete "$CLUSTER" > /dev/null 2>&1 || true
  docker image rm "kib-node:$CLUSTER" > /dev/null 2>&1 || true
  rm -f "$KUBECONFIG"
}
trap cleanup EXIT

# The node image of this binary, where kib is started again 4 s after it ends: its pods outlive it.
cp "$KIB" "$WORK/kib"
# shellcheck disable=SC2016 # for the node's shell
sed 's|^exec /usr/local/bin/kib.*|while :; do /usr/local/bin/kib "$@"; sleep 4; done|' hack/node/entrypoint.sh > "$WORK/entrypoint.sh"
chmod 755 "$WORK/entrypoint.sh"
docker build -q -t "kib-node:$CLUSTER" -f hack/node/Dockerfile "$WORK" > /dev/null || exit 1
"$KIB" cluster create "$CLUSTER" --docker --nodes 2 --image "kib-node:$CLUSTER" > "$WORK/create.log" 2>&1 || { cat "$WORK/create.log"; exit 1; }

python3 - "$N" "$IMAGE" << 'PY' | kubectl apply -f - > /dev/null
import json, sys
node, image = sys.argv[1:]
def put(kind, name, ns=None, labels={}, **rest):
    print(json.dumps({"apiVersion": "v1", "kind": kind, "metadata": dict({"name": name, "labels": labels}, **({"namespace": ns} if ns else {})), **rest}))
def pod(ns, name, i, labels, args, **spec):
    ports = [{"name": "http", "containerPort": 8080}, {"name": "udp", "containerPort": 8081, "protocol": "UDP"}] if args[0] == "netexec" else []
    c = {"name": "c", "image": image, "args": args, "ports": ports}
    if ports:
        c["readinessProbe"] = {"httpGet": {"path": "/healthz", "port": 8080}, "periodSeconds": 1, "failureThreshold": 2}
    put("Pod", name, ns, labels, spec=dict({"nodeName": f"{node}-{i}", "terminationGracePeriodSeconds": 0, "containers": [c]}, **spec))
put("Namespace", "app", labels={"team": "a"})
put("Namespace", "other", labels={"team": "b"})
for i in (1, 2):
    pod("app", f"web-{i}", i, {"app": "web"}, ["netexec", "--http-port=8080", "--udp-port=8081"])
    pod("app", f"client-{i}", i, {"role": "client"}, ["pause"])
    pod("app", f"stranger-{i}", i, {"role": "stranger"}, ["pause"])
    pod("other", f"client-{i}", i, {"role": "client"}, ["pause"])
    pod("app", f"host-{i}", i, {"role": "stranger"}, ["pause"], hostNetwork=True)
put("Service", "web", "app", spec={"type": "NodePort", "selector": {"app": "web"}, "ports": [{"name": "http", "port": 80, "targetPort": "http"}]})
PY
kubectl wait -A --for=condition=Ready pod --all --timeout=120s > /dev/null || { kubectl get pods -A -o wide; exit 1; }

# NS/POD to ADDRESS:PORT: who answered, and the client it saw; "refused" when nobody did.
ask() { kubectl exec -n "${1%/*}" "${1#*/}" -- sh -c "a=\$(wget -q -T 1 -t 1 -O - http://$2/hostname) && b=\$(wget -q -T 1 -t 1 -O - http://$2/clientip) && echo \"\$a sees \${b%:*}\" || echo refused" 2> /dev/null; }
udp() { kubectl exec -n "${1%/*}" "${1#*/}" -- sh -c "echo hostname | nc -u -w 1 ${2%:*} ${2#*:}" 2> /dev/null; }
opens() { kubectl exec -n "${1%/*}" "${1#*/}" -- sh -c "nc -z -w 1 $2 $3 && echo open || echo refused" 2> /dev/null; }
ip() { kubectl get pod -n "${1%/*}" "${1#*/}" -o jsonpath='{.status.podIP}'; }
node_ip() { kubectl get node "$N-$1" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}'; }
settle() { sleep 0.8; }
policy() { # namespace, name, spec
  echo "{\"apiVersion\":\"networking.k8s.io/v1\",\"kind\":\"NetworkPolicy\",\"metadata\":{\"namespace\":\"$1\",\"name\":\"$2\"},\"spec\":$3}" | kubectl apply -f - 2>&1 | grep -i warning
  settle
}
said() { docker logs "$N-$1" 2>&1 | grep -o 'network policies: \(applied on\|none any more\)' | tail -1; }

VIP=$(kubectl get service -n app web -o jsonpath='{.spec.clusterIP}')
PORT=$(kubectl get service -n app web -o jsonpath='{.spec.ports[0].nodePort}')
W1=$(ip app/web-1) W2=$(ip app/web-2)
is "without a policy, a stranger gets in" "$(ask app/stranger-1 "$W1:8080")" "web-1 sees $(ip app/stranger-1)"
is "and nothing is applied" "$(said 1)$(said 2)" ""

is "no warning when one is written" "$(policy app web '{"podSelector":{"matchLabels":{"app":"web"}},"ingress":[{"from":[{"podSelector":{"matchLabels":{"role":"client"}}}],"ports":[{"port":"http"},{"port":"udp","protocol":"UDP"}]}]}')" ""
from() { # node: what its pods get
  local i=$1 j=$((3 - $1)) own=$W1
  [ "$i" = 1 ] || own=$W2
  for w in "web-1 $W1" "web-2 $W2"; do
    is "client-$i to ${w% *}, its own address seen" "$(ask "app/client-$i" "${w#* }:8080")" "${w% *} sees $(ip "app/client-$i")"
    is "stranger-$i to ${w% *}" "$(ask "app/stranger-$i" "${w#* }:8080")" refused
    is "client-$i of another namespace to ${w% *}" "$(ask "other/client-$i" "${w#* }:8080")" refused
  done
  is "client-$i by the Service" "$(ask "app/client-$i" "$VIP:80")" "web-? sees *"
  is "client-$i by its node's port" "$(ask "app/client-$i" "$(node_ip "$i"):$PORT")" "web-? sees *"
  is "stranger-$i by the Service" "$(ask "app/stranger-$i" "$VIP:80")" refused
  is "stranger-$i by its node's port" "$(ask "app/stranger-$i" "$(node_ip "$i"):$PORT")" refused
  is "stranger-$i by the other node's port" "$(ask "app/stranger-$i" "$(node_ip "$j"):$PORT")" refused
  is "client-$i by UDP" "$(udp "app/client-$i" "$W1:8081")" web-1
  is "stranger-$i by UDP" "$(udp "app/stranger-$i" "$W1:8081")" ""
  is "a host-network pod to the pod of its node" "$(ask "app/host-$i" "$own:8080")" "web-$i sees *"
}
from 1 > "$WORK/from-1" & from 2 > "$WORK/from-2" & wait
cat "$WORK/from-1" "$WORK/from-2"
fails=$((fails + $(cat "$WORK/from-1" "$WORK/from-2" | grep -c '^FAIL')))
is "the kubelet's probes still reach them" "$(kubectl get pod -n app web-1 web-2 -o jsonpath='{.items[*].status.conditions[?(@.type=="Ready")].status}')" "True True"

policy other out '{"podSelector":{},"policyTypes":["Egress"],"egress":[{"to":[{"namespaceSelector":{"matchLabels":{"kubernetes.io/metadata.name":"kube-system"}},"podSelector":{"matchLabels":{"k8s-app":"kube-dns"}}}],"ports":[{"port":53,"protocol":"UDP"},{"port":53}]}]}'
API=$(kubectl get service kubernetes -o jsonpath='{.spec.clusterIP}')
for i in 1 2; do
  is "DNS let out of node $i" "$(kubectl exec -n other "client-$i" -- nslookup web.app.svc.cluster.local 2> /dev/null | awk '/^Address/ { a = $2 } END { print a }')" "$VIP"
  is "no pod" "$(opens "other/client-$i" "$W1" 8080)" refused
  is "nor the API" "$(opens "other/client-$i" "$API" 443)" refused
  is "nor its node" "$(opens "other/client-$i" "$(node_ip "$i")" 10250)" refused
  is "the API for a pod no policy selects" "$(opens "app/stranger-$i" "$API" 443)" open
done

kubectl create namespace late > /dev/null
policy late deny '{"podSelector":{},"policyTypes":["Ingress","Egress"]}'
for i in 1 2 3 4 5 6; do
  echo '{"apiVersion":"v1","kind":"Pod","metadata":{"name":"p'$i'","namespace":"late"},"spec":{"nodeName":"'"$N-$((i % 2 + 1))"'","terminationGracePeriodSeconds":0,"restartPolicy":"Never","containers":[{"name":"c","image":"'$IMAGE'","command":["sh","-c","for i in 1 2 3; do nc -z -w 1 '"$API"' 443 && echo OUT; done; echo end; sleep 60"]}]}}'
done | kubectl apply -f - > /dev/null
kubectl wait -n late --for=condition=Ready pod --all --timeout=60s > /dev/null
sleep 4
is "pods isolated before they start: what got out" "$(for i in 1 2 3 4 5 6; do kubectl logs -n late "p$i"; done | sort | uniq -c | tr -s ' ')" " 6 end"
kubectl delete namespace late --wait=false > /dev/null

# shellcheck disable=SC2016 # for the node's shell
docker exec "$N-2" sh -c 'kill -9 $(pidof kib)'
end=$((SECONDS + 10)) in=0 out=0
while [ $SECONDS -lt $end ]; do
  [ "$(ask app/stranger-1 "$W2:8080")" = refused ] || in=$((in + 1))
  [ "$(ask app/client-1 "$W2:8080")" != refused ] || out=$((out + 1))
done
is "node 2's kib killed: strangers let in, clients refused" "$in $out" "0 0"
kubectl wait --for=condition=Ready node --all --timeout=60s > /dev/null
settle
is "its client once it is back" "$(ask app/client-2 "$W1:8080")" "web-1 sees $(ip app/client-2)"
is "its stranger" "$(ask app/stranger-2 "$W2:8080")" refused

kubectl label pod -n app stranger-1 role=client --overwrite > /dev/null; settle
is "a stranger labelled client" "$(ask app/stranger-1 "$W2:8080")" "web-2 sees *"
kubectl label pod -n app stranger-1 role=stranger --overwrite > /dev/null; settle
is "and stranger again" "$(ask app/stranger-1 "$W2:8080")" refused
kubectl delete networkpolicy -n other --all > /dev/null
policy app web '{"podSelector":{"matchLabels":{"app":"web"}},"ingress":[{"from":[{"namespaceSelector":{"matchLabels":{"team":"c"}}}]}]}'
is "a namespace without the label" "$(ask other/client-1 "$W1:8080")" refused
kubectl label namespace other team=c --overwrite > /dev/null; settle
is "with it" "$(ask other/client-1 "$W2:8080")" "web-2 sees *"

kubectl delete networkpolicy -A --all > /dev/null; settle
is "the last policy deleted" "$(ask app/stranger-2 "$W1:8080")" "web-1 sees *"
is "and the rules with it" "$(said 1), $(said 2)" "network policies: none any more, network policies: none any more"
is "by the Service again" "$(ask app/stranger-2 "$VIP:80")" "web-? sees *"
echo "$fails failed"
[ "$fails" = 0 ]
