#!/bin/bash
# The self-update end to end (docs/update.md), in a privileged container with systemd as init:
# kib 0.9.0 as kib-server and kib-node running a pod, a local release server, then
#   1. an update to 0.9.1: signature and SHA-256 verified, the switch, the services restarted,
#      the pod's container still the same process, the API healthy;
#   2. a broken 0.9.2 (exits at start): health fails, rollback to 0.9.1, 0.9.2 skipped;
#   3. 0.9.3 tampered, signed by another key, unsigned: each refused.
# The builds compile in a TEST public key (KIB_UPDATE_PUBKEY), never the release key.
# Each check prints OK or FAIL; it exits 1 if one failed. It sends no usage statistics.
#
#   hack/update-e2e.sh [versioned|replace]   (default versioned: /usr/local/bin/kib-0.9.0 named
#                                             by the units; replace: /usr/bin/kib, as packaged,
#                                             and the daily check rather than `update --now`)
# Env: TAG (image, default kib-update-e2e:local), NAME (container), WORK (scratch dir, whose
# builds are used again), KEEP=1 (leaves the container there).
set -euo pipefail
LAYOUT=${1:-versioned}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
TAG=${TAG:-kib-update-e2e:local}
NAME=${NAME:-kib-update-e2e}
WORK=${WORK:-$(mktemp -d)}
TARGET=x86_64-unknown-linux-musl
rm -rf "$WORK/rel"; mkdir -p "$WORK/bin" "$WORK/rel"
say() { printf '\n=== %s\n' "$*"; }
failed=0
check() { # what, command...
  local what=$1; shift
  if "$@"; then echo "OK    $what"; else echo "FAIL  $what"; failed=$((failed + 1)); fi
}

# A TEST key pair, made here: never the release key.
[ -f "$WORK/test-key.pem" ] || "$ROOT/hack/sign-release.sh" keygen "$WORK/test-key.pem" > /dev/null 2>&1
[ -f "$WORK/other-key.pem" ] || "$ROOT/hack/sign-release.sh" keygen "$WORK/other-key.pem" > /dev/null 2>&1
PUB=$(KIB_SIGNING_KEY=$WORK/test-key.pem "$ROOT/hack/sign-release.sh" pubkey)

# kib at a given version, from this source with Cargo.toml's version changed; "broken" exits
# at the start of server, node and serve (but answers `version`).
build() {
  local v=$1 kind=${2:-}
  local out=$WORK/bin/kib-$v${kind:+-$kind}
  [ -f "$out" ] && return
  rm -rf "$WORK/src" && mkdir -p "$WORK/src"
  tar -C "$ROOT" --exclude=./target --exclude=./.git -cf - . | tar -C "$WORK/src" -xf -
  sed -i "0,/^version = .*/s//version = \"$v\"/" "$WORK/src/Cargo.toml"
  if [ "$kind" = broken ]; then
    sed -i 's|^    let dir = PathBuf::from(a.flag("--dir", "/var/lib/kib"));|&\n    if matches!(cmd.as_str(), "server" \| "node" \| "serve") { die("a broken build for the update test".into()) }|' "$WORK/src/src/main.rs"
    grep -q "a broken build" "$WORK/src/src/main.rs"
  fi
  (cd "$WORK/src" && KIB_UPDATE_PUBKEY=$PUB CARGO_TARGET_DIR=$WORK/target cargo build -q --release --target $TARGET)
  cp "$WORK/target/$TARGET/release/kib" "$out"
}
say "building 0.9.0, 0.9.1, 0.9.2 (broken) with the test key $PUB"
build 0.9.0; build 0.9.1; build 0.9.2 broken

# A release: the archive, SHA256SUMS, and its signature by the key given ("" for none).
release() {
  local v=$1 bin=$2 key=$3 tamper=${4:-}
  local d=$WORK/rel/$v; rm -rf "$d"; mkdir -p "$d/x"
  cp "$bin" "$d/x/kib"
  tar -C "$d/x" -czf "$d/kib-$v-linux-amd64.tar.gz" kib && rm -rf "$d/x"
  (cd "$d" && sha256sum "kib-$v-linux-amd64.tar.gz" > SHA256SUMS)
  [ -n "$key" ] && KIB_SIGNING_KEY=$key "$ROOT/hack/sign-release.sh" "$d" > /dev/null
  [ -n "$tamper" ] && printf 'x' >> "$d/kib-$v-linux-amd64.tar.gz"
  index
}
# GitHub's format, newest first, as the API lists them.
index() {
  (cd "$WORK/rel" && for v in $(ls -d */ 2>/dev/null | tr -d / | sort -rV); do
    printf '{"tag_name":"v%s","draft":false,"prerelease":false,"assets":[' "$v"
    sep=""; for f in $(ls "$v"); do printf '%s{"name":"%s","url":"http://127.0.0.1:8000/%s/%s"}' "$sep" "$f" "$v" "$f"; sep=,; done
    printf ']}\n'
  done | paste -sd, | sed 's/^/[/; s/$/]/') > "$WORK/releases"
  docker exec "$NAME" mkdir -p /srv/rel 2>/dev/null || true
  docker cp "$WORK/releases" "$NAME:/srv/rel/releases" > /dev/null 2>&1 || true
  for v in $(ls "$WORK/rel"); do docker cp "$WORK/rel/$v" "$NAME:/srv/rel/" > /dev/null 2>&1 || true; done
}

say "image $TAG: debian:trixie with systemd as init"
docker build -q -t "$TAG" - > /dev/null <<'EOF'
FROM debian:trixie
RUN apt-get update -q && apt-get install -yq --no-install-recommends systemd systemd-sysv crun iproute2 iptables ca-certificates procps curl python3 && rm -rf /var/lib/apt/lists/*
# Under WSL a privileged systemd that touches binfmt_misc takes the Windows interoperability of the host away.
RUN ln -s /dev/null /etc/systemd/system/systemd-binfmt.service && ln -s /dev/null /etc/systemd/system/proc-sys-fs-binfmt_misc.automount
RUN mkdir -p /etc/systemd/system/kib-.service.d && printf '[Service]\nEnvironment=DO_NOT_TRACK=1\n' > /etc/systemd/system/kib-.service.d/test.conf
ENV DO_NOT_TRACK=1
STOPSIGNAL SIGRTMIN+3
CMD ["/sbin/init"]
EOF
remove() { docker rm -f "$NAME" > /dev/null 2>&1 || true; docker volume rm -f "$NAME-state" > /dev/null 2>&1 || true; }
remove
[ -n "${KEEP:-}" ] || trap remove EXIT
# The state directory on a volume: kib's must not sit on the container's overlayfs.
docker run -d --name "$NAME" --privileged --cgroupns=private --tmpfs /run --tmpfs /run/lock -v "$NAME-state:/var/lib/kib" "$TAG" > /dev/null
ctr() { docker exec -i "$NAME" bash -c "$*"; }
for _ in $(seq 30); do ctr 'systemctl is-system-running 2>/dev/null | grep -qE "running|degraded"' && break; sleep 1; done

if [ "$LAYOUT" = versioned ]; then BIN=/usr/local/bin/kib-0.9.0; else BIN=/usr/bin/kib; fi
docker cp "$WORK/bin/kib-0.9.0" "$NAME:$BIN"
ctr "mkdir -p /etc/kib /srv/rel && ln -sf $BIN /usr/local/sbin/kib"
for u in server node; do
  sed "s|^ExecStart=/usr/bin/kib|ExecStart=$BIN|" "$ROOT/packaging/systemd/kib-$u.service" | docker exec -i "$NAME" tee /etc/systemd/system/kib-$u.service > /dev/null
done
ctr "cat > /etc/kib/kib.toon" <<'EOF'
listen: 127.0.0.1:6443
dir: /var/lib/kib
update-url: http://127.0.0.1:8000/releases
EOF
ctr "cat > /etc/kib/node.toon" <<'EOF'
server: http://127.0.0.1:6443
dir: /var/lib/kib
update-url: http://127.0.0.1:8000/releases
EOF
ctr "cat > /etc/systemd/system/release-server.service" <<'EOF'
[Service]
ExecStart=/usr/bin/python3 -m http.server 8000 --bind 127.0.0.1 --directory /srv/rel
EOF
release 0.9.1 "$WORK/bin/kib-0.9.1" "$WORK/test-key.pem"
if [ "$LAYOUT" = replace ]; then
  # The daily check: its minute set to two minutes from now, before kib starts.
  m=$(( ( $(date -u +%s) / 60 + 2 ) % 1440 ))
  ctr "mkdir -p /var/lib/kib/update && echo '{\"minute\": $m}' > /var/lib/kib/update/state.json"
fi
ctr "systemctl daemon-reload && systemctl start release-server kib-server kib-node"

say "a pod on 0.9.0"
for _ in $(seq 60); do ctr 'curl -sf http://127.0.0.1:6443/api/v1/nodes | grep -q "\"Ready\""' && break; sleep 2; done
ctr "cat > /tmp/pod.yaml" <<'EOF'
apiVersion: v1
kind: Pod
metadata: {name: keep, namespace: default}
spec:
  containers: [{name: c, image: busybox:1.36, command: [sleep, "1000000"]}]
EOF
ctr "kib apply -f /tmp/pod.yaml --server http://127.0.0.1:6443"
for _ in $(seq 90); do ctr 'curl -s http://127.0.0.1:6443/api/v1/namespaces/default/pods/keep | grep -q "\"phase\": *\"Running\""' && break; sleep 2; done
pod() { ctr 'curl -s http://127.0.0.1:6443/api/v1/namespaces/default/pods/keep | python3 -c "import json,sys; p=json.load(sys.stdin); print(\"pod keep:\", p[\"status\"][\"phase\"], \"restarts\", p[\"status\"][\"containerStatuses\"][0][\"restartCount\"])"'; echo "container process: $(ctr 'pgrep -x sleep')"; }
pod; PID0=$(ctr 'pgrep -x sleep')
same_container() { [ "$(ctr 'pgrep -x sleep')" = "$PID0" ]; }
state() {
  ctr 'for u in kib-server kib-node; do echo "$u: $(systemctl is-active $u) pid $(systemctl show -p MainPID --value $u) ExecStart $(systemctl show -p ExecStart --value $u | sed "s/.*path=\([^ ;]*\).*/\1/") running $(readlink /proc/$(systemctl show -p MainPID --value $u)/exe)"; done'
  ctr 'for f in /run/kib/health/*.json; do python3 -c "import json,sys; h=json.load(open(sys.argv[1])); print(\"health:\", h[\"role\"], h[\"version\"], \"pid\", h[\"pid\"], \"ok\" if h[\"ok\"] else \"NOT ok: \"+h[\"why\"])" $f; done'
  echo "readyz: $(ctr 'curl -s -o /dev/null -w %{http_code} http://127.0.0.1:6443/readyz')"
}
state

guard_wait() {
  for _ in $(seq 150); do ctr 'systemctl list-units --all --no-legend "kib-update-guard-*" | grep -q running' || break; sleep 2; done
  say "the guard's log"
  ctr "journalctl --no-pager -o cat --since @$T0 -u 'kib-update-guard-*'" | tail -n 30
}

healthy() { for _ in $(seq 60); do [ "$(ctr 'grep -l "\"ok\":true" /run/kib/health/*.json | wc -l')" = 2 ] && return; sleep 2; done; }
on_version() { # both services healthy, on this version
  healthy; ctr "python3 - $1" << 'EOF'
import glob, json, sys
h = [json.load(open(f)) for f in glob.glob("/run/kib/health/*.json")]
sys.exit(sorted((x["role"], x["version"], x["ok"]) for x in h) != [("node", sys.argv[1], True), ("server", sys.argv[1], True)])
EOF
}
refused() { # why, as kib says it: an update that must not be made
  local out r=0; out=$(ctr "kib update --now 2>&1") || r=$?
  echo "$out" | tail -n 2
  [ $r != 0 ] && grep -q "$1" <<< "$out"
}
check "the services on 0.9.0" on_version 0.9.0
T0=$(ctr 'date +%s')
say "kib update --check"
check "0.9.1 found" ctr "kib update --check | tee /dev/stderr | grep -q 'would update 0.9.0 -> 0.9.1'"
if [ "$LAYOUT" = replace ]; then
  say "waiting for the daily check (in two minutes)"
  for _ in $(seq 120); do ctr 'ls /run/kib/health/*.json | xargs grep -l "\"version\":\"0.9.1\"" | grep -q .' 2>/dev/null && break; sleep 3; done
  sleep 5
  ctr 'journalctl --no-pager -o cat -u kib-server -u kib-node | grep -E "update" | head -20'
else
  say "kib update --now: 0.9.0 -> 0.9.1"
  ctr "kib update --now"
fi
guard_wait
state; pod
check "the services on 0.9.1" on_version 0.9.1
check "the pod's container is the same process ($PID0)" same_container
ctr "ls -l $(dirname $BIN) | grep kib; cat /var/lib/kib/update/history"

say "a broken 0.9.2: update, health fails, rollback"
T0=$(ctr 'date +%s')
release 0.9.2 "$WORK/bin/kib-0.9.2-broken" "$WORK/test-key.pem"
ctr "kib update --now" || true
guard_wait
state; pod
check "the services back on 0.9.1" on_version 0.9.1
check "the pod's container is the same process ($PID0)" same_container
ctr "cat /var/lib/kib/update/state.json; echo; cat /var/lib/kib/update/history"
check "0.9.2 is not tried again" ctr "kib update --check | tee /dev/stderr | grep -q '0.9.2 is skipped here'"

say "0.9.3 tampered (archive changed after SHA256SUMS was signed)"
release 0.9.3 "$WORK/bin/kib-0.9.1" "$WORK/test-key.pem" tamper
check "refused: not what was signed" refused 'SHA256SUMS says .*: refused'
say "0.9.3 signed by another key"
release 0.9.3 "$WORK/bin/kib-0.9.1" "$WORK/other-key.pem"
check "refused: another key" refused 'bad signature: refused'
say "0.9.3 unsigned"
release 0.9.3 "$WORK/bin/kib-0.9.1" ""
check "refused: no signature" refused 'unsigned, refused'
state; pod
check "the services still on 0.9.1" on_version 0.9.1
check "the pod's container is the same process ($PID0)" same_container

say "auto-update: off"
check "off once restarted" ctr "echo 'auto-update: off' >> /etc/kib/node.toon && systemctl restart kib-node && sleep 3 && journalctl --no-pager -o cat -u kib-node | grep auto-update | tail -n 1 | tee /dev/stderr | grep -q 'auto-update: off'"

echo
[ $failed = 0 ] && echo PASS || { echo "$failed failed"; exit 1; }
