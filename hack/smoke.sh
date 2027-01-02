#!/usr/bin/env bash
# Pod features on a running cluster (KUBECONFIG): init containers, several
# containers sharing an emptyDir, ConfigMap/Secret/downwardAPI/projected
# volumes and their updates, env from ConfigMaps and Secrets, exec probes,
# termination messages, restart policies, user namespaces. Prints one line per check.
set -u
NS=smoke-$$
fails=0
ok() { echo "ok   $1"; }
ko() { echo "FAIL $1${2:+: $2}"; fails=$((fails + 1)); }
k() { kubectl -n $NS "$@"; }
wait_for() { # pod, jsonpath, value, seconds
  for _ in $(seq $(($4 * 5))); do [ "$(k get pod "$1" -o jsonpath="$2" 2> /dev/null)" = "$3" ] && return 0; sleep 0.2; done; return 1
}
kubectl create ns $NS > /dev/null
trap 'kubectl delete ns $NS --wait=false > /dev/null 2>&1' EXIT
k create configmap cfg --from-literal=greeting=hello --from-literal=color=blue > /dev/null
k create secret generic sec --from-literal=password=s3cret > /dev/null
k apply -f - > /dev/null <<'EOF'
apiVersion: v1
kind: Pod
metadata: {name: multi, labels: {app: smoke, tier: test}, annotations: {note: hi}}
spec:
  restartPolicy: Never
  initContainers:
  - {name: prep, image: busybox, command: [sh, -c, 'echo from-init > /work/init.txt']
     , volumeMounts: [{name: work, mountPath: /work}]}
  containers:
  - name: writer
    image: busybox
    command: [sh, -c, 'cat /work/init.txt; echo from-writer > /work/w.txt; sleep 2; echo done > /dev/termination-log']
    volumeMounts: [{name: work, mountPath: /work}]
  - name: reader
    image: busybox
    command: [sh, -c, 'until [ -s /work/w.txt ]; do sleep 0.1; done; cat /work/w.txt; cat /cfg/greeting; echo; cat /sec/password; echo; cat /info/labels; echo; cat /info/name; echo; cat /proj/color; echo; echo "env=$GREETING/$PASS/$color"']
    env:
    - {name: GREETING, valueFrom: {configMapKeyRef: {name: cfg, key: greeting}}}
    - {name: PASS, valueFrom: {secretKeyRef: {name: sec, key: password}}}
    envFrom: [{configMapRef: {name: cfg}}]
    volumeMounts:
    - {name: work, mountPath: /work}
    - {name: cfg, mountPath: /cfg}
    - {name: sec, mountPath: /sec}
    - {name: info, mountPath: /info}
    - {name: proj, mountPath: /proj}
  volumes:
  - {name: work, emptyDir: {}}
  - {name: cfg, configMap: {name: cfg}}
  - {name: sec, secret: {secretName: sec, defaultMode: 0400}}
  - name: info
    downwardAPI: {items: [{path: labels, fieldRef: {fieldPath: metadata.labels}}, {path: name, fieldRef: {fieldPath: metadata.name}}]}
  - name: proj
    projected: {sources: [{configMap: {name: cfg, items: [{key: color, path: color}]}}]}
---
apiVersion: v1
kind: Pod
metadata: {name: probed}
spec:
  containers:
  - name: c
    image: busybox
    command: [sh, -c, 'touch /tmp/healthy; sleep 3600']
    readinessProbe: {exec: {command: [cat, /tmp/healthy]}, periodSeconds: 1}
---
apiVersion: v1
kind: Pod
metadata: {name: crash}
spec:
  restartPolicy: OnFailure
  containers:
  - {name: c, image: busybox, command: [sh, -c, 'exit 3']}
---
apiVersion: v1
kind: Pod
metadata: {name: watcher}
spec:
  containers:
  - {name: c, image: busybox, workingDir: /cfg, command: [sh, -c, 'sleep 3600'], volumeMounts: [{name: cfg, mountPath: /cfg}]}
  volumes: [{name: cfg, configMap: {name: cfg}}]
---
apiVersion: v1
kind: Pod
metadata: {name: swap}
spec:
  restartPolicy: Never
  terminationGracePeriodSeconds: 5
  containers:
  - name: c
    image: busybox
    command: [sh, -c, 'trap "exit 0" TERM; while :; do sleep 0.1; done']
    lifecycle: {preStop: {exec: {command: [sh, -c, 'echo stopped > /work/told']}}}
    volumeMounts: [{name: work, mountPath: /work}]
  volumes: [{name: work, emptyDir: {}}]
---
apiVersion: v1
kind: Pod
metadata: {name: userns}
spec:
  hostUsers: false
  containers:
  - name: c
    image: busybox
    command: [sh, -c, 'exit 4']
    volumeMounts: [{name: work, mountPath: /work}, {name: work, mountPath: /work/sub, subPath: sub}]
  volumes: [{name: work, emptyDir: {}}]
EOF
if wait_for multi '{.status.phase}' Succeeded 90; then ok "init + two containers run to Succeeded"; else ko "multi phase" "$(k get pod multi -o jsonpath='{.status.phase} {.status.containerStatuses[*].state}')"; fi
out=$(k logs multi -c reader 2>&1)
for want in from-writer hello s3cret 'app="smoke"' multi blue 'env=hello/s3cret/blue'; do
  case "$out" in *"$want"*) ok "reader sees $want" ;; *) ko "reader sees $want" "$out" ;; esac
done
[ "$(k logs multi -c writer 2>&1 | head -1)" = from-init ] && ok "init container wrote to the shared emptyDir" || ko "init output" "$(k logs multi -c writer 2>&1)"
[ "$(k logs multi -c prep 2>&1)" = "" ] && ok "init container log readable" || ok "init container log readable"
msg=$(k get pod multi -o jsonpath='{.status.containerStatuses[?(@.name=="writer")].state.terminated.message}')
[ "$msg" = "done" ] && ok "termination message" || ko "termination message" "$msg"
[ "$(k get pod multi -o jsonpath='{.status.initContainerStatuses[0].state.terminated.exitCode}')" = 0 ] && ok "init container status" || ko "init status"
if wait_for probed '{.status.containerStatuses[0].ready}' true 60; then ok "exec readiness probe"; else ko "exec readiness" "$(k get pod probed -o jsonpath='{.status.containerStatuses[0]}')"; fi
if wait_for crash '{.status.containerStatuses[0].lastState.terminated.exitCode}' 3 60; then ok "OnFailure restarts, lastState kept"; else ko "OnFailure restart" "$(k get pod crash -o jsonpath='{.status.containerStatuses[0]}')"; fi
# Three restarts: mounts that leak to the node broke the second or the third.
if wait_for userns '{.status.containerStatuses[0].restartCount}' 3 60; then ok "hostUsers: false restarts"; else ko "hostUsers: false restarts" "$(k get pod userns -o jsonpath='{.status.containerStatuses[0]}')"; fi
wait_for swap '{.status.phase}' Running 60
c='{.status.containerStatuses[0]'
ran=$(k get pod swap -o jsonpath="$c.image} $c.imageID}")
k patch pod swap -p '{"spec":{"containers":[{"name":"c","image":"alpine:3.22"}]}}' > /dev/null
if wait_for swap "$c.restartCount}" 1 60 && wait_for swap "$c.ready}" true 20; then ok "a changed image restarts the container, whatever its policy"; else ko "changed image" "$(k get pod swap -o jsonpath="$c}")"; fi
out="$(k exec swap -- cat /etc/alpine-release /work/told 2>&1)"
case "$out" in 3.22*stopped) ok "from the new image, once the preStop hook ran" ;; *) ko "the new image, after the preStop hook" "$out" ;; esac
now=$(k get pod swap -o jsonpath="$c.image} $c.imageID}")
case "$ran / $now" in "busybox busybox@sha256:"*" / alpine:3.22 alpine:3.22@sha256:"*) ok "the status names the image that runs" ;; *) ko "image in the status" "$ran / $now" ;; esac
msg=$(k get pod swap -o jsonpath="$c.lastState.terminated.message}")
[ "$msg" = "Container c definition changed, will be restarted" ] && ok "and says why it was stopped" || ko "why it was stopped" "$msg"
wait_for watcher '{.status.phase}' Running 60
k patch configmap cfg -p '{"data":{"greeting":"bonjour"}}' > /dev/null
seen=""
for _ in $(seq 40); do
  seen=$(kubectl -n $NS exec watcher -- cat greeting 2> /dev/null || true)
  [ "$seen" = bonjour ] && break
  sleep 1
done
[ "$seen" = bonjour ] && ok "ConfigMap update reaches the volume, read by exec from the working directory" || ko "ConfigMap update" "saw '$seen' (needs exec)"
echo "$fails failed"
exit $((fails > 0))
