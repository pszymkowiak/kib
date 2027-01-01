#!/bin/sh
# kib installer: the static binary from a GitHub release (checksum verified), the
# dependencies the node calls (crun, iproute2, iptables), the systemd units and
# configuration the packages ship, then the services started.
#
#   curl -fsSL https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh | sudo sh
#   curl -fsSL https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh | sudo sh -s -- --dry-run
#   sudo sh install.sh [--dry-run] [--uninstall]          (from a checkout)
#
# Settings, all optional (environment variables):
#   KIB_ROLE=serve|server|node  serve (default): control plane and node on this host;
#                               server: control plane only; node: join a control plane
#   KIB_VERSION=x.y.z           a release (default: the latest)
#   KIB_BIN_DIR=/usr/local/bin  where the binary goes
#   KIB_SKIP_DEPS=1             do not install crun, iproute2, iptables (only say what lacks)
#   KIB_ISCSI=1                 also install and start iscsid (CSI drivers such as Longhorn)
#   KIB_NO_START=1              write everything, start nothing
#   KIB_RECONFIGURE=1           replace an existing /etc/kib/*.toon (the old one kept as .bak)
#   KIB_TAKE_OVER=1             start the node even though kubelet runs here (kib node --take-over)
#   KIB_TELEMETRY=off           no anonymous usage statistics (kib telemetry off, before the first start)
#   server, serve:
#   KIB_TLS=self-signed         listen on 0.0.0.0:6443 with a CA, a certificate and a token
#                               made here with openssl (kib refuses to listen beyond loopback without)
#   KIB_SANS=a,b                more names or addresses for the server certificate
#   node:
#   KIB_SERVER=https://h:6443   the control plane (required)
#   KIB_JOIN_KEY=... | KIB_JOIN_KEY_FILE=path   a key that only joins nodes (kib token create, on the server)
#   KIB_TOKEN=... | KIB_TOKEN_FILE=path   or the administrator's token (the node then holds the whole cluster)
#   KIB_CA=PEM-or-base64 | KIB_CA_FILE=path   the CA of its certificate
#   KIB_NODE_NAME, KIB_NODE_ADDRESS   default: the hostname, and this host's address toward the server
#   uninstall:
#   KIB_UNINSTALL=1             as --uninstall; KIB_PURGE=1 also deletes /var/lib/kib (state, images, pods)
#   private repository only:
#   KIB_GITHUB_TOKEN=...        a GitHub token for the API and the download
#   KIB_REPO=owner/name         default pszymkowiak/kib
#
# This script sends nothing anywhere but the requests to GitHub for the release.
set -eu

REPO=${KIB_REPO:-pszymkowiak/kib}
ROLE=${KIB_ROLE:-serve}
BIN_DIR=${KIB_BIN_DIR:-/usr/local/bin}
ETC=/etc/kib
UNIT_DIR=/etc/systemd/system
STATE=/var/lib/kib
DRY=${KIB_DRY_RUN:-0}
UNINSTALL=${KIB_UNINSTALL:-0}
TMP=

say() { printf '==> %s\n' "$*"; }
note() { printf '    %s\n' "$*"; }
warn() { printf 'warning: %s\n' "$*" >&2; }
die() {
  printf 'error: %s\n' "$*" >&2
  exit 1
}
has() { command -v "$1" > /dev/null 2>&1; }

# A command, shown, then run unless --dry-run.
run() {
  printf '    $ %s\n' "$*"
  [ "$DRY" = 1 ] || "$@"
}

# A file from stdin, shown (its content too with --dry-run, secrets excepted), then written.
put() {
  path=$1 mode=$2 secret=${3:-}
  printf '    write %s (mode %s)\n' "$path" "$mode"
  if [ "$DRY" = 1 ]; then
    if [ -n "$secret" ]; then cat > /dev/null; else sed 's/^/      | /'; fi
    return
  fi
  mkdir -p "$(dirname "$path")"
  (umask 077 && cat > "$path.tmp")
  chmod "$mode" "$path.tmp"
  mv "$path.tmp" "$path"
}

# stdin with the lines of $EXTRA put after its `dir:` line.
after_dir() {
  EXTRA=${EXTRA:-} awk '{ print } /^dir:/ && ENVIRON["EXTRA"] != "" { printf "%s", ENVIRON["EXTRA"] }'
}

cleanup() { [ -z "$TMP" ] || rm -rf "$TMP"; }

usage() {
  sed -n '2,38p' "$0" 2> /dev/null | sed 's/^# \{0,1\}//' || true
  echo "Usage: install.sh [--dry-run] [--uninstall] [--help]"
}

# The units and configuration of packaging/ as they are (a test of kib checks they match),
# the binary's path put in as the units are written.
unit_server() {
  cat << 'EOF'
[Unit]
Description=kib control plane (API, store, scheduler, controllers)
Documentation=https://github.com/pszymkowiak/kib
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/bin/kib server --config /etc/kib/kib.toon
Restart=always
RestartSec=2
LimitNOFILE=1048576
# The state lives here; the API is reached on the address in the configuration.
StateDirectory=kib
TimeoutStopSec=30

[Install]
WantedBy=multi-user.target
EOF
}

unit_node() {
  cat << 'EOF'
[Unit]
Description=kib node agent (runs this machine's pods)
Documentation=https://github.com/pszymkowiak/kib
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/bin/kib node --config /etc/kib/node.toon
Restart=always
RestartSec=2
LimitNOFILE=1048576
# Pods keep running when the agent restarts: it takes them back.
KillMode=process
Delegate=yes
StateDirectory=kib

[Install]
WantedBy=multi-user.target
EOF
}

toon_server() {
  cat << 'EOF'
# kib server settings, in TOON: each key is a `kib server` flag without its dashes.
# Generate a CA, a certificate and a token, then set the three lines below to listen
# beyond this machine (kib refuses to without TLS and a token).
listen: 127.0.0.1:6443
dir: /var/lib/kib
log-sync: fsync
# tls-cert: /etc/kib/server.pem
# tls-key: /etc/kib/server-key.pem
# token-file: /etc/kib/token
# Anonymous usage statistics, once a day (TELEMETRY.md lists every field): `kib telemetry off` stops them.
# telemetry: off
# kib updates itself once a day, at a time of its own, to signed releases (docs/update.md):
# auto-update: off
# update-channel: minor
log:
  level: info
  color: auto
  format: text
EOF
}

toon_node() {
  cat << 'EOF'
# kib node settings, in TOON: each key is a `kib node` flag without its dashes.
# The server kib-server's /etc/kib/kib.toon sets up: plain HTTP on this machine. Once it
# listens with TLS and a token, make this https:// and set ca-file, and token-file here.
# On another machine a join key instead of the token (`kib token create`, docs/join-keys.md).
server: http://127.0.0.1:6443
dir: /var/lib/kib
# token-file: /etc/kib/token
# join-key-file: /etc/kib/join-key
# ca-file: /etc/kib/ca.pem
# Anonymous usage statistics, once a day (TELEMETRY.md lists every field): `kib telemetry off` stops them.
# telemetry: off
# kib updates itself once a day, at a time of its own, to signed releases (docs/update.md):
# auto-update: off
# update-channel: minor
log:
  level: info
EOF
}

# --- downloads -------------------------------------------------------------------------

# GET $1 to file $2 (- for stdout); $3 an Accept header. The token, if any, goes to GitHub only.
fetch() {
  f_url=$1 f_out=$2 f_accept=${3:-}
  f_auth=
  case $f_url in https://api.github.com/* | https://github.com/*) f_auth=${KIB_GITHUB_TOKEN:-} ;; esac
  if has curl; then
    set -- -fsSL --retry 3 --proto =https -o "$f_out"
    [ -z "$f_accept" ] || set -- "$@" -H "Accept: $f_accept"
    [ -z "$f_auth" ] || set -- "$@" -H "Authorization: Bearer $f_auth"
    curl "$@" "$f_url"
  elif has wget; then
    set -- -q -O "$f_out"
    [ -z "$f_accept" ] || set -- "$@" --header "Accept: $f_accept"
    [ -z "$f_auth" ] || set -- "$@" --header "Authorization: Bearer $f_auth"
    wget "$@" "$f_url"
  else
    die "neither curl nor wget is installed: install one of them first"
  fi
}

# The tag of the release asked for, or of the latest.
resolve_tag() {
  if [ -n "${KIB_VERSION:-}" ]; then
    case $KIB_VERSION in v*) echo "$KIB_VERSION" ;; *) echo "v$KIB_VERSION" ;; esac
    return
  fi
  json=$(fetch "https://api.github.com/repos/$REPO/releases/latest" - application/vnd.github+json) ||
    die "cannot read the latest release of $REPO from the GitHub API (a private repository needs KIB_GITHUB_TOKEN; or set KIB_VERSION)"
  tag=$(printf '%s' "$json" | tr ',' '\n' | sed -n 's/^[[:space:]{]*"tag_name":[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)
  [ -n "$tag" ] || die "no tag_name in the answer of the GitHub API for the latest release of $REPO"
  echo "$tag"
}

# An asset of release $1, named $2, into file $3. With a token through the API (as a private
# repository requires), else from the public download URL.
asset() {
  a_tag=$1 a_name=$2 a_out=$3
  if [ -z "${KIB_GITHUB_TOKEN:-}" ]; then
    fetch "https://github.com/$REPO/releases/download/$a_tag/$a_name" "$a_out"
    return
  fi
  if [ -z "${RELEASE_JSON:-}" ]; then
    RELEASE_JSON=$(fetch "https://api.github.com/repos/$REPO/releases/tags/$a_tag" - application/vnd.github+json) ||
      die "release $a_tag of $REPO not found"
  fi
  # Each asset's "url" (…/releases/assets/ID) comes before its "name".
  a_url=$(printf '%s' "$RELEASE_JSON" | tr ',' '\n' | awk -v want="$a_name" '
    /"url":[ ]*"https:\/\/api\.github\.com\/repos\/.*\/releases\/assets\/[0-9]+"/ { u = $0; sub(/.*"url":[ ]*"/, "", u); sub(/".*/, "", u) }
    /"name":/ { n = $0; sub(/.*"name":[ ]*"/, "", n); sub(/".*/, "", n); if (n == want && u != "") { print u; exit } }')
  [ -n "$a_url" ] || return 1
  fetch "$a_url" "$a_out" application/octet-stream
}

sha256() {
  if has sha256sum; then
    sha256sum "$1" | cut -d' ' -f1
  elif has shasum; then
    shasum -a 256 "$1" | cut -d' ' -f1
  elif has openssl; then
    openssl dgst -sha256 "$1" | sed 's/.*= *//'
  else
    die "no sha256sum, shasum or openssl to verify the download with"
  fi
}

# The release key (Ed25519, raw 32 bytes in base64): RELEASE_KEY in src/update.rs, which a test
# keeps equal. Its private half signs every release's SHA256SUMS, into SHA256SUMS.sig.
RELEASE_KEY=5IUqq9IwqDeAARtMFGS8f6m3ziIpY1bs0cf8xiEYDzM=

# SHA256SUMS checked with the release key, as kib's self-update checks it: a bad signature
# stops the install. Releases before 0.5.46 are unsigned, and the check needs OpenSSL 3:
# without either, only the checksum is verified, and the install says so.
check_signature() {
  if ! asset "$TAG" SHA256SUMS.sig "$TMP/SHA256SUMS.sig" 2> /dev/null; then
    warn "release $TAG has no SHA256SUMS.sig (releases before 0.5.46 are unsigned): the checksum is verified, not who made it"
    return
  fi
  case $(openssl version 2> /dev/null) in
    "OpenSSL "[3-9]*) ;;
    *)
      warn "the signature of SHA256SUMS is not checked here: that needs OpenSSL 3 (openssl version: $(openssl version 2> /dev/null || echo none))"
      return
      ;;
  esac
  { printf '\060\052\060\005\006\003\053\145\160\003\041\000' && printf '%s' "$RELEASE_KEY" | openssl base64 -d -A; } > "$TMP/key.der"
  openssl pkey -pubin -inform DER -in "$TMP/key.der" -out "$TMP/key.pem" 2> /dev/null || die "cannot read the release key"
  openssl base64 -d -A -in "$TMP/SHA256SUMS.sig" -out "$TMP/sig.bin" 2> /dev/null || die "SHA256SUMS.sig of $TAG is not base64: not installing"
  if ! openssl pkeyutl -verify -pubin -inkey "$TMP/key.pem" -rawin -in "$TMP/SHA256SUMS" -sigfile "$TMP/sig.bin" > /dev/null 2>&1; then
    die "the signature of SHA256SUMS of $TAG does not check with the release key: not installing"
  fi
  note "SHA256SUMS signature verified with the release key"
}

# --- the host --------------------------------------------------------------------------

detect() {
  case $(uname -s) in Linux) ;; *) die "kib's server and node run on Linux only (namespaces, cgroups, crun)" ;; esac
  case $(uname -m) in
    x86_64 | amd64) ARCH=amd64 ;;
    aarch64 | arm64) ARCH=arm64 ;;
    riscv64) ARCH=riscv64 ;;
    armv7l | armv7) ARCH=armv7 ;;
    *) die "no kib build for $(uname -m): x86_64, aarch64, riscv64 and armv7 only (or build from source: cargo build --release)" ;;
  esac
  PM=
  for p in apt-get dnf yum zypper apk pacman; do
    if has $p; then
      PM=$p
      break
    fi
  done
  # shellcheck disable=SC1091
  OS=$(. /etc/os-release 2> /dev/null && echo "${PRETTY_NAME:-$ID}") || OS=unknown
  SYSTEMD=0
  if [ -d /run/systemd/system ] && has systemctl; then SYSTEMD=1; fi
}

# The packages, as each distribution names them.
pkgs() {
  p_want=$*
  p_out=
  for w in $p_want; do
    case $PM:$w in
      dnf:iproute2 | yum:iproute2) w=iproute ;;
      dnf:iscsi | yum:iscsi) w=iscsi-initiator-utils ;;
      *:iscsi) w=open-iscsi ;;
    esac
    p_out="$p_out $w"
  done
  echo "$p_out"
}

deps() {
  missing=
  has crun || missing="$missing crun"
  has ip || missing="$missing iproute2"
  has iptables || missing="$missing iptables"
  has tar || missing="$missing tar"
  has gzip || missing="$missing gzip"
  if [ "${KIB_TLS:-}" = self-signed ] && ! has openssl; then missing="$missing openssl"; fi
  [ "${KIB_ISCSI:-0}" != 1 ] || has iscsid || missing="$missing iscsi"
  # Certificates for HTTPS: a minimal image may lack them.
  [ -e /etc/ssl/certs/ca-certificates.crt ] || [ -e /etc/pki/tls/certs/ca-bundle.crt ] || [ -e /etc/ssl/cert.pem ] || missing="$missing ca-certificates"
  say "Dependencies: crun (runs the containers), iproute2 and iptables (pod network, services), tar, gzip"
  if [ -z "$missing" ]; then
    note "all present"
    return
  fi
  list=$(pkgs "$missing")
  case $PM in
    apt-get) cmd="apt-get update -q && apt-get install -y -q$list" ;;
    dnf | yum) cmd="$PM install -y$list" ;;
    zypper) cmd="zypper --non-interactive install$list" ;;
    apk) cmd="apk add --no-cache$list" ;;
    pacman) cmd="pacman -Sy --needed --noconfirm$list" ;;
    *) cmd= ;;
  esac
  if [ "${KIB_SKIP_DEPS:-0}" = 1 ] || [ -z "$cmd" ]; then
    warn "missing:$missing"
    if [ -n "$cmd" ]; then
      warn "KIB_SKIP_DEPS=1: not installing them; install with: $cmd"
    else
      warn "no known package manager here: install$list yourself"
    fi
    for need in tar gzip; do
      case " $missing " in *" $need "*) [ "$DRY" = 1 ] || die "$need is needed to unpack the release" ;; esac
    done
    return
  fi
  note "missing:$missing; installing with $PM ($OS)"
  printf '    $ %s\n' "$cmd"
  if [ "$DRY" != 1 ]; then
    # Its output kept aside, shown if it fails.
    log=$(mktemp)
    if ! DEBIAN_FRONTEND=noninteractive sh -c "$cmd" < /dev/null > "$log" 2>&1; then
      tail -n 20 "$log" >&2
      rm -f "$log"
      die "installing$list failed; install them yourself, or rerun with KIB_SKIP_DEPS=1"
    fi
    rm -f "$log"
  fi
}

kubelet_check() {
  case $ROLE in node | serve) ;; *) return ;; esac
  why=
  if [ "$SYSTEMD" = 1 ] && systemctl is-active --quiet kubelet 2> /dev/null; then
    why="the kubelet service is active"
  elif has pidof && pidof kubelet > /dev/null 2>&1; then
    why="a kubelet process runs"
  fi
  [ -n "$why" ] || return 0
  if [ "${KIB_TAKE_OVER:-0}" = 1 ]; then
    warn "$why: KIB_TAKE_OVER=1, so kib node starts with --take-over (it takes this host's pods over)"
    return
  fi
  die "$why on this host. Two node agents would fight over the same pods (their network, their volumes); kib node refuses as well. Stop kubelet and remove its pods (crictl rmp -fa), or rerun with KIB_TAKE_OVER=1 to start kib node with --take-over."
}

# --- the pieces ------------------------------------------------------------------------

install_binary() {
  TAG=$(resolve_tag)
  VERSION=${TAG#v}
  name=kib-$VERSION-linux-$ARCH.tar.gz
  say "Release $TAG of $REPO, linux-$ARCH"
  if [ "$DRY" = 1 ]; then
    note "download $name, SHA256SUMS and its signature, verify both, install $BIN_DIR/kib"
    return
  fi
  TMP=$(mktemp -d)
  trap cleanup EXIT
  trap 'cleanup; exit 130' INT TERM
  note "download SHA256SUMS"
  asset "$TAG" SHA256SUMS "$TMP/SHA256SUMS" || die "release $TAG has no SHA256SUMS: refusing to install what cannot be verified"
  check_signature
  want=$(awk -v n="$name" '$2 == n || $2 == "*" n { print $1 }' "$TMP/SHA256SUMS")
  if [ -z "$want" ]; then
    have=$(awk '{ print $2 }' "$TMP/SHA256SUMS" | grep '^kib-.*linux' | tr '\n' ' ' | sed 's/ $//')
    die "release $TAG has no $name (it has: ${have:-nothing for Linux}). A release built without CI may lack the arm64 build: pick another KIB_VERSION, or build from source (cargo zigbuild --release --target aarch64-unknown-linux-musl)."
  fi
  note "download $name"
  asset "$TAG" "$name" "$TMP/$name" || die "cannot download $name of release $TAG"
  got=$(sha256 "$TMP/$name")
  if [ "$got" != "$want" ]; then
    die "checksum mismatch for $name: SHA256SUMS says $want, the download is $got. Not installing."
  fi
  note "sha256 $got verified against SHA256SUMS"
  mkdir -p "$TMP/x"
  tar -xzf "$TMP/$name" -C "$TMP/x" kib || die "$name: no kib inside"
  run mkdir -p "$BIN_DIR"
  # A new file moved over the old one: a running kib keeps its binary.
  run cp "$TMP/x/kib" "$BIN_DIR/kib.new"
  run chmod 0755 "$BIN_DIR/kib.new"
  run mv "$BIN_DIR/kib.new" "$BIN_DIR/kib"
  note "$(KIB_TELEMETRY=0 "$BIN_DIR/kib" version)" # nothing is sent before telemetry() says so
}

# A setting of the server's configuration as it is now, if it has it.
setting() {
  [ ! -s "$ETC/kib.toon" ] || sed -n "s/^$1: *\"\{0,1\}\([^\" ]*\).*/\1/p" "$ETC/kib.toon" | head -n 1
}

# The names and address pods reach the API server at: the kubernetes Service's.
service_names() {
  printf '%s\n' kubernetes kubernetes.default kubernetes.default.svc kubernetes.default.svc.cluster.local 10.96.0.1
  s_domain=$(setting cluster-domain)
  [ -z "$s_domain" ] || echo "kubernetes.default.svc.$s_domain"
  s_net=$(setting service-network)
  [ -z "$s_net" ] || echo "$s_net.0.1"
}

# Those the certificate there has: one made again loses none (KIB_SANS is not kept elsewhere).
names_so_far() {
  [ ! -s "$ETC/server.pem" ] || openssl x509 -in "$ETC/server.pem" -noout -ext subjectAltName 2> /dev/null |
    tr ',' '\n' | sed -n 's/^ *DNS://p; s/^ *IP Address://p'
}

# The host's addresses and names, for the server certificate.
sans() {
  {
    echo localhost
    echo 127.0.0.1
    hostname 2> /dev/null || cat /proc/sys/kernel/hostname
    hostname -f 2> /dev/null || true
    if has ip; then ip -o addr show scope global 2> /dev/null | awk '{ sub(/\/.*/, "", $4); print $4 }'; fi
    service_names
    printf '%s\n' "${KIB_SANS:-}" | tr ',' '\n'
    names_so_far
  } | sed 's/^[[:space:]]*//; s/[[:space:]]*$//' | grep -v '^$' | awk '!seen[$0]++'
}

# This host's address toward the outside (where nodes reach the server).
host_address() {
  h_a=
  if has ip; then h_a=$(ip -o route get 1.1.1.1 2> /dev/null | sed -n 's/.* src \([^ ]*\).*/\1/p'); fi
  [ -n "$h_a" ] || h_a=$(hostname -i 2> /dev/null | awk '{ print $1 }')
  echo "${h_a:-127.0.0.1}"
}

self_signed() {
  say "TLS: a CA, a server certificate and a token in $ETC (KIB_TLS=self-signed)"
  alt=$(sans | awk '{ if ($0 ~ /^[0-9.]+$/ || $0 ~ /:/) printf "%sIP:%s", s, $0; else printf "%sDNS:%s", s, $0; s = "," }')
  note "certificate names: $alt"
  if [ -s "$ETC/ca.pem" ] && [ -s "$ETC/ca-key.pem" ]; then
    note "$ETC/ca.pem exists: kept (nodes already trust it)"
  else
    run openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 3650 \
      -subj /CN=kib-ca -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign \
      -keyout "$ETC/ca-key.pem" -out "$ETC/ca.pem"
    run chmod 600 "$ETC/ca-key.pem"
  fi
  if [ "$DRY" = 1 ]; then
    note "sign $ETC/server.pem for those names with the CA (openssl x509 -req, 825 days)"
  else
    printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=%s\n' "$alt" > "$TMP/ext"
    run openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj /CN=kib-server \
      -keyout "$ETC/server-key.pem" -out "$TMP/server.csr"
    run openssl x509 -req -in "$TMP/server.csr" -CA "$ETC/ca.pem" -CAkey "$ETC/ca-key.pem" -CAcreateserial \
      -CAserial "$TMP/ca.srl" -days 825 -extfile "$TMP/ext" -out "$ETC/server.pem"
    run chmod 600 "$ETC/server-key.pem"
  fi
  if [ -s "$ETC/token" ]; then
    note "$ETC/token exists: kept (nodes already use it)"
  elif [ "$DRY" = 1 ]; then
    note "a token: openssl rand -hex 32 > $ETC/token"
  else
    openssl rand -hex 32 | put "$ETC/token" 600 secret
  fi
}

# A configuration file: written when absent or with KIB_RECONFIGURE=1 (the old one kept
# as .bak), else left as it is (it may hold the user's changes).
config() {
  path=$1
  new=$(cat)
  if [ -e "$path" ] && [ "${KIB_RECONFIGURE:-0}" != 1 ]; then
    if [ "$(cat "$path")" = "$new" ]; then
      note "$path unchanged"
    else
      note "$path exists: kept as it is (KIB_RECONFIGURE=1 replaces it with the one these settings give)"
    fi
    return
  fi
  [ ! -e "$path" ] || run cp "$path" "$path.bak"
  printf '%s\n' "$new" | put "$path" 644
}

server_config() {
  say "Server configuration"
  if [ "${KIB_TLS:-}" = self-signed ]; then
    # The CA too: pods are given it (kube-root-ca.crt) to trust the API with, and it signs the
    # certificates of the nodes that join with a key.
    toon_server | sed -e 's|^listen: .*|listen: 0.0.0.0:6443|' -e 's|^# tls-cert:|tls-cert:|' \
      -e 's|^# tls-key:|tls-key:|' -e 's|^# token-file:|token-file:|' |
      EXTRA="root-ca-file: $ETC/ca.pem
cluster-signing-cert-file: $ETC/ca.pem
cluster-signing-key-file: $ETC/ca-key.pem
" after_dir | config "$ETC/kib.toon"
  else
    toon_server | config "$ETC/kib.toon"
  fi
}

node_config() {
  say "Node configuration"
  server=${KIB_SERVER:-}
  if [ "$ROLE" = serve ]; then
    if [ "${KIB_TLS:-}" = self-signed ]; then server=https://127.0.0.1:6443; else server=http://127.0.0.1:6443; fi
  fi
  token=''
  key=''
  ca=''
  case $server in
    https://*)
      if [ "$ROLE" = node ] && [ "$JOIN" = 1 ]; then key=$ETC/join-key; else token=$ETC/token; fi
      ca=$ETC/ca.pem
      [ -s "$ca" ] || [ "$DRY" = 1 ] || ca=
      ;;
  esac
  [ -n "$ca" ] || case $server in https://*) note "no CA given: the server's certificate is checked against the system's CAs" ;; esac
  extra=
  [ -z "${KIB_NODE_NAME:-}" ] || extra="${extra}name: $KIB_NODE_NAME
"
  [ -z "${KIB_NODE_ADDRESS:-}" ] || extra="${extra}address: $KIB_NODE_ADDRESS
"
  [ "${KIB_TAKE_OVER:-0}" != 1 ] || extra="${extra}take-over: true
"
  set -- -e "s|^server: .*|server: $server|"
  [ -z "$token" ] || set -- "$@" -e 's|^# token-file:|token-file:|'
  [ -z "$key" ] || set -- "$@" -e 's|^# join-key-file:|join-key-file:|'
  [ -z "$ca" ] || set -- "$@" -e 's|^# ca-file:|ca-file:|'
  toon_node | sed "$@" | EXTRA=$extra after_dir | config "$ETC/node.toon"
  name=${KIB_NODE_NAME:-}
  [ -n "$name" ] || name="$({ hostname 2> /dev/null || cat /proc/sys/kernel/hostname; } | tr '[:upper:]' '[:lower:]') (the hostname)"
  addr=${KIB_NODE_ADDRESS:-}
  [ -n "$addr" ] || addr="this host's address toward the server"
  note "node name: $name; address: $addr"
}

# The usage statistics: said before anything starts, with how to stop them; the choice given by
# KIB_TELEMETRY or DO_NOT_TRACK kept in the configuration.
telemetry() {
  choice=${KIB_TELEMETRY:-}
  case ${DO_NOT_TRACK:-} in "" | 0 | false) ;; *) choice=off ;; esac
  case $choice in 0 | no | false) choice=off ;; 1 | yes | true) choice=on ;; esac
  if [ -z "$choice" ] && [ "$WAS_OFF" = 1 ]; then choice=off; fi
  [ -z "$choice" ] || run "$BIN_DIR/kib" telemetry "$choice"
  if [ "$choice" = off ] || { [ -z "$choice" ] && grep -Eqs '^telemetry: *"?(off|false)' "$ETC/kib.toon" "$ETC/node.toon"; }; then
    say "Usage statistics: off"
    return
  fi
  say "Usage statistics: on. To stop them: sudo kib telemetry off"
  note "Once a day: kib's version, the system, the cluster's size and the features used. Never what you named,"
  note "a private image, an address or a content. Every field: https://github.com/$REPO/blob/main/TELEMETRY.md"
}

# What a joining node is given: a key that only joins nodes (or the administrator's token), and the CA.
node_credentials() {
  case ${KIB_SERVER:-} in
    "") die "KIB_ROLE=node needs KIB_SERVER, the control plane's URL (https://host:6443): a node without a server has nothing to run" ;;
    http://127.* | http://localhost*) ;;
    http://*) warn "KIB_SERVER is plain HTTP: kib serves the API beyond loopback only with TLS, so this is likely wrong" ;;
    https://*) ;;
    *) die "KIB_SERVER=$KIB_SERVER: an http:// or https:// URL expected" ;;
  esac
  case $KIB_SERVER in
    https://*)
      if [ -n "${KIB_JOIN_KEY:-}" ]; then
        JOIN=1
        printf '%s\n' "$KIB_JOIN_KEY" | put "$ETC/join-key" 600 secret
      elif [ -n "${KIB_JOIN_KEY_FILE:-}" ]; then
        [ -s "$KIB_JOIN_KEY_FILE" ] || die "KIB_JOIN_KEY_FILE=$KIB_JOIN_KEY_FILE: missing or empty"
        JOIN=1
        put "$ETC/join-key" 600 secret < "$KIB_JOIN_KEY_FILE"
      elif [ -n "${KIB_TOKEN:-}" ]; then
        printf '%s\n' "$KIB_TOKEN" | put "$ETC/token" 600 secret
      elif [ -n "${KIB_TOKEN_FILE:-}" ]; then
        [ -s "$KIB_TOKEN_FILE" ] || die "KIB_TOKEN_FILE=$KIB_TOKEN_FILE: missing or empty"
        put "$ETC/token" 600 secret < "$KIB_TOKEN_FILE"
      elif [ -s "$STATE/node.pem" ]; then
        JOIN=1 # joined already: its certificate is there
      elif [ ! -s "$ETC/token" ]; then
        die "KIB_ROLE=node with an https server needs a join key: KIB_JOIN_KEY or KIB_JOIN_KEY_FILE (on the server: sudo kib token create)"
      fi
      if [ -n "${KIB_CA:-}" ]; then
        case $KIB_CA in
          *-----BEGIN*) printf '%s\n' "$KIB_CA" | put "$ETC/ca.pem" 644 ;;
          *) printf '%s' "$KIB_CA" | { base64 -d 2> /dev/null || openssl base64 -d -A; } | put "$ETC/ca.pem" 644 ;;
        esac
      elif [ -n "${KIB_CA_FILE:-}" ]; then
        [ -s "$KIB_CA_FILE" ] || die "KIB_CA_FILE=$KIB_CA_FILE: missing or empty"
        put "$ETC/ca.pem" 644 < "$KIB_CA_FILE"
      fi
      if [ "$DRY" != 1 ] && [ -s "$ETC/ca.pem" ] && ! grep -q -- '-----BEGIN CERTIFICATE-----' "$ETC/ca.pem"; then
        die "$ETC/ca.pem is not a PEM certificate (KIB_CA takes the PEM, or its base64)"
      fi
      ;;
  esac
}

units() {
  say "systemd units in $UNIT_DIR (as the packages ship them, ExecStart from $BIN_DIR/kib)"
  case $ROLE in
    serve) set -- server node ;;
    server) set -- server ;;
    node) set -- node ;;
  esac
  for u in "$@"; do
    "unit_$u" | sed "s|/usr/bin/kib|$BIN_DIR/kib|" | put "$UNIT_DIR/kib-$u.service" 644
  done
  if [ "${KIB_ISCSI:-0}" = 1 ] && [ "$SYSTEMD" = 1 ] && [ "${KIB_NO_START:-0}" != 1 ]; then
    run systemctl enable --now iscsid
  fi
  if [ "${KIB_NO_START:-0}" = 1 ]; then
    say "KIB_NO_START=1: nothing started. Later: systemctl daemon-reload && systemctl enable --now$(printf ' kib-%s' "$@")"
    return
  fi
  if [ "$SYSTEMD" != 1 ]; then
    say "systemd does not run here: nothing started. Run by hand:"
    for u in "$@"; do
      if [ "$u" = server ]; then note "$BIN_DIR/kib server --config $ETC/kib.toon"; else note "$BIN_DIR/kib node --config $ETC/node.toon"; fi
    done
    return
  fi
  say "Starting"
  # The keys and settings just written are on the disk before anything relies on them.
  run sync
  run systemctl daemon-reload
  for u in "$@"; do
    # A running service is restarted so that it runs the binary just installed.
    if systemctl is-active --quiet "kib-$u"; then
      run systemctl enable "kib-$u"
      run systemctl restart "kib-$u"
    else
      run systemctl enable --now "kib-$u"
    fi
  done
}

# The node's certificate is there: made since the key was given, or an earlier one the server takes.
certified() {
  [ -s "$STATE/node.pem" ] || return 1
  [ -e "$ETC/join-key" ] || return 0
  [ -z "$(find "$STATE/node.pem" -newer "$ETC/join-key")" ] || return 0
  has curl || return 1
  set -- -fs --max-time 5 -o /dev/null --cert "$STATE/node.pem"
  [ ! -s "$ETC/ca.pem" ] || set -- "$@" --cacert "$ETC/ca.pem"
  curl "$@" "${KIB_SERVER%%,*}/api/v1/nodes?limit=1"
}

# A node that joined with a key has its own certificate: neither the key nor the administrator's
# token a node was given before has anything to do on this machine any more.
joined() {
  if [ "$DRY" = 1 ]; then
    note "once the node has its certificate ($STATE/node.pem), $ETC/join-key is removed"
    return
  fi
  if ! grep -q '^join-key-file:' "$ETC/node.toon"; then
    warn "$ETC/node.toon was kept, and names no join key: rerun with KIB_RECONFIGURE=1 for this node to join with it"
    return
  fi
  if [ "${KIB_NO_START:-0}" = 1 ] || [ "$SYSTEMD" != 1 ]; then return; fi
  n=0
  until certified; do
    n=$((n + 1))
    if [ $n -gt 60 ]; then
      warn "the server has not given this node its certificate yet; the reason: journalctl -u kib-node (the join key stays in $ETC/join-key)"
      return
    fi
    sleep 1
  done
  note "this node has its own certificate: $STATE/node.pem"
  run rm -f "$ETC/join-key"
  if [ -e "$ETC/token" ] && [ ! -e "$ETC/kib.toon" ]; then
    run rm -f "$ETC/token"
    note "the administrator's token, which this node used before, is gone from this machine"
  fi
}

# The words of the join command that let a machine in: a key made for it, good for a day. The
# administrator's token when this server cannot make one: an older kib, or a configuration kept
# from before that signs no certificates.
join_words() {
  if [ "${KIB_NO_START:-0}" != 1 ] && [ "$SYSTEMD" = 1 ] && grep -q '^cluster-signing-cert-file:' "$ETC/kib.toon"; then
    n=0
    while [ $n -lt 30 ]; do
      if key=$(KIB_TELEMETRY=0 "$BIN_DIR/kib" token create --ttl 24h --description "install.sh" 2> "$TMP/token.err"); then
        echo "KIB_JOIN_KEY=$key"
        return
      fi
      # A kib without `kib token` answers with its usage.
      ! grep -q '^usage:\|^Usage:' "$TMP/token.err" || break
      n=$((n + 1))
      sleep 1
    done
  fi
  echo "KIB_TOKEN=$(cat "$ETC/token")"
}

# A kubeconfig for this host's API (the token in it when there is one), and how to use it.
summary() {
  listen=$(sed -n 's/^listen: *//p' "$ETC/kib.toon" 2> /dev/null || true)
  [ -n "$listen" ] || listen=127.0.0.1:6443
  if [ "$DRY" = 1 ] && [ "${KIB_TLS:-}" = self-signed ]; then listen=0.0.0.0:6443; fi
  port=${listen##*:}
  tls=0
  case $listen in 127.* | localhost:*) url=http://$listen ;; *)
    tls=1
    url=https://127.0.0.1:$port
    ;;
  esac
  kc=$ETC/admin.kubeconfig
  say "kubeconfig for this host: $kc"
  {
    echo "apiVersion: v1"
    echo "kind: Config"
    echo "clusters:"
    echo "- name: kib"
    echo "  cluster:"
    echo "    server: $url"
    if [ "$tls" = 1 ] && [ -s "$ETC/ca.pem" ]; then echo "    certificate-authority-data: $(base64 < "$ETC/ca.pem" | tr -d '\n')"; fi
    echo "users:"
    echo "- name: admin"
    if [ "$tls" = 1 ] && [ -s "$ETC/token" ]; then echo "  user: {token: $(cat "$ETC/token")}"; else echo "  user: {}"; fi
    echo "contexts:"
    echo "- name: kib"
    echo "  context: {cluster: kib, user: admin}"
    echo "current-context: kib"
  } | put "$kc" 600 secret
  if [ "$tls" = 1 ] && [ -s "$ETC/token" ] && [ -s "$ETC/ca.pem" ]; then
    addr=$(host_address)
    words=$(join_words)
    case $words in
      KIB_JOIN_KEY=*) say "A machine joins as a node with (the key is good for 24 h; another: sudo kib token create --print-join-command):" ;;
      *) say "A node joins with (this holds the administrator's token: keep it secret; docs/join-keys.md has a key that only joins nodes):" ;;
    esac
    echo
    echo "  curl -fsSL https://raw.githubusercontent.com/$REPO/main/install.sh | sudo KIB_ROLE=node KIB_SERVER=https://$addr:$port $words KIB_CA=$(base64 < "$ETC/ca.pem" | tr -d '\n')${VERSION:+ KIB_VERSION=$VERSION} sh"
    echo
  elif [ "$tls" = 0 ]; then
    note "the API listens on $url, this host only; nodes on other machines need TLS and a token:"
    note "rerun with KIB_TLS=self-signed KIB_RECONFIGURE=1"
  fi
  say "Done. Use it:"
  echo
  if has kubectl; then
    echo "  kubectl --kubeconfig $kc get nodes"
  else
    echo "  kubectl --kubeconfig $kc get nodes     (kubectl: https://kubernetes.io/docs/tasks/tools/)"
    if [ "$tls" = 1 ]; then
      echo "  $BIN_DIR/kib tui --server $url --token-file $ETC/token --ca-file $ETC/ca.pem     (kib's own view, no kubectl needed)"
    else
      echo "  $BIN_DIR/kib tui --server $url     (kib's own view, no kubectl needed)"
    fi
  fi
  echo
}

# --- uninstall -------------------------------------------------------------------------

# The firewall rules kib-node made, and no other: its nat chains and what leads to them, the
# masquerade of its pods' network (the bridge's, so before the bridge goes) and of the node's
# loopback, and the rule that keeps others from the loopback once route_localnet is on.
drop_rules() {
  if ! has iptables || ! has iptables-save; then return 0; fi
  net=
  if has ip; then net=$(ip -4 -o addr show dev kib0 2> /dev/null | awk '{ sub(/\.[0-9]+\/24$/, ".0/24", $4); print $4; exit }'); fi
  iptables-save -t nat 2> /dev/null | awk -v net="$net" '
    /^-A [A-Z]+ .*-j KIB-(SERVICES|DNS|HOSTPORTS)$/ ||
    $0 == "-A POSTROUTING -s 127.0.0.0/8 ! -d 127.0.0.0/8 -j MASQUERADE" ||
    (net != "" && $0 == "-A POSTROUTING -s " net " -d " net " -m conntrack --ctstate DNAT -j MASQUERADE") ||
    (net != "" && $1 == "-A" && $2 == "POSTROUTING" && $3 == "-s" && $4 == net && $5 == "!" && $6 == "-d" && $8 == "-j" && $9 == "MASQUERADE" && NF == 9) {
      sub(/^-A/, "-D"); print }' | while read -r rule; do
    # shellcheck disable=SC2086 # a rule is words
    run iptables -t nat $rule || true
  done
  for c in KIB-SERVICES KIB-DNS KIB-HOSTPORTS; do
    iptables -t nat -S "$c" > /dev/null 2>&1 || continue
    run iptables -t nat -F "$c" || true
    run iptables -t nat -X "$c" || true
  done
  if iptables -t filter -C INPUT ! -i lo -d 127.0.0.0/8 ! -s 127.0.0.0/8 -m conntrack ! --ctstate RELATED,ESTABLISHED,DNAT -j DROP 2> /dev/null; then
    # kube-proxy wants route_localnet too, and has its own such rule.
    if ! iptables-save -t nat 2> /dev/null | grep -q '^:KUBE-'; then
      run sh -c 'echo 0 > /proc/sys/net/ipv4/conf/all/route_localnet' || true
    fi
    run iptables -t filter -D INPUT ! -i lo -d 127.0.0.0/8 ! -s 127.0.0.0/8 -m conntrack ! --ctstate RELATED,ESTABLISHED,DNAT -j DROP || true
  fi
}

uninstall() {
  say "Uninstall kib"
  if [ "$SYSTEMD" = 1 ]; then
    for u in kib-node kib-server; do
      if systemctl list-unit-files "$u.service" 2> /dev/null | grep -q "^$u"; then
        run systemctl disable --now "$u"
      fi
    done
  fi
  for u in kib-node kib-server; do
    [ ! -e "$UNIT_DIR/$u.service" ] || run rm -f "$UNIT_DIR/$u.service"
  done
  [ "$SYSTEMD" != 1 ] || run systemctl daemon-reload
  [ ! -e "$ETC" ] || run rm -rf "$ETC"
  # The pods outlive kib-node (KillMode=process): their containers, under crun.
  pods=
  if has crun; then pods=$(crun list 2> /dev/null | awk -v d="$STATE/" 'index($4, d) == 1 { print $1 }'); fi
  if [ "${KIB_PURGE:-0}" = 1 ]; then
    for c in $pods; do
      run crun kill "$c" KILL || true
      run crun delete -f "$c" || true
    done
    # The network policies' rules, in nftables: kib itself takes them away (0.5.72 and before, which
    # made none, do not know the command), `nft` may not be there.
    [ ! -x "$BIN_DIR/kib" ] || run "$BIN_DIR/kib" network-policies-forget 2> /dev/null || true
    if [ -e "$STATE" ]; then
      # Overlay roots and volumes still mounted under it, deepest first.
      awk -v d="$STATE/" 'index($2, d) == 1 { print $2 }' /proc/mounts | sort -r | while read -r m; do
        run umount -l "$m" || true
      done
      if awk -v d="$STATE" '$2 == d { found = 1 } END { exit !found }' /proc/mounts; then
        # A file system of its own (a disk for kib): emptied, left mounted.
        run find "$STATE" -mindepth 1 -maxdepth 1 -exec rm -rf {} +
      else
        run rm -rf "$STATE"
      fi
    fi
    drop_rules
    # The pods' network namespaces (kib<N>, their interfaces with them), the bridge or its
    # stand-in kib0, and the interface that one is on (kib0-net).
    if has ip; then
      for ns in $(ip netns list 2> /dev/null | awk '$1 ~ /^kib[0-9]+$/ { print $1 }'); do
        run ip netns delete "$ns" || true
      done
      for l in $(ip -o link show 2> /dev/null | awk -F': ' '{ sub(/@.*/, "", $2); if ($2 ~ /^kib[0-9]+(-net)?$/) print $2 }'); do
        run ip link delete "$l" || true
      done
    fi
  else
    if [ -n "$pods" ]; then
      warn "$(echo "$pods" | wc -l | tr -d ' ') pod containers of kib still run (crun list); KIB_PURGE=1 stops them"
    fi
    [ ! -e "$STATE" ] || note "$STATE kept (state, images, pod data): KIB_PURGE=1 deletes it"
  fi
  [ ! -e "$BIN_DIR/kib" ] || run rm -f "$BIN_DIR/kib"
  say "Done"
}

# --- main ------------------------------------------------------------------------------

main() {
  for a in "$@"; do
    case $a in
      --dry-run) DRY=1 ;;
      --uninstall) UNINSTALL=1 ;;
      -h | --help)
        usage
        exit 0
        ;;
      *) die "unknown argument $a (--dry-run, --uninstall, --help)" ;;
    esac
  done
  case $ROLE in serve | server | node) ;; *) die "KIB_ROLE=$ROLE: serve, server or node" ;; esac
  case ${KIB_TELEMETRY:-} in "" | on | off | 0 | 1 | yes | no | true | false) ;; *) die "KIB_TELEMETRY=$KIB_TELEMETRY: on or off" ;; esac
  case ${KIB_TLS:-} in "" | self-signed) ;; *) die "KIB_TLS=$KIB_TLS: only self-signed (or set tls-cert, tls-key and token-file in $ETC/kib.toon yourself)" ;; esac
  [ "$DRY" != 1 ] || say "Dry run: the steps are printed, nothing is changed"
  if [ "$DRY" != 1 ] && [ "$(id -u)" != 0 ]; then die "run as root (sudo sh install.sh, or curl … | sudo sh)"; fi
  detect
  say "Host: $OS, $ARCH, ${PM:-no known package manager}, systemd $([ "$SYSTEMD" = 1 ] && echo running || echo 'not running')"
  if [ "$UNINSTALL" = 1 ]; then
    uninstall
    return
  fi
  say "Role: $ROLE$([ "$ROLE" = serve ] && echo ' (control plane and node on this host)')"
  kubelet_check
  if [ "$ROLE" = node ] && [ -n "${KIB_TLS:-}" ]; then die "KIB_TLS is for KIB_ROLE=server or serve; a node is given the server's CA (KIB_CA or KIB_CA_FILE)"; fi
  JOIN=0
  [ "$ROLE" != node ] || node_credentials
  deps
  install_binary
  if [ "$JOIN" = 1 ] && [ "$DRY" != 1 ] && ! KIB_TELEMETRY=0 "$BIN_DIR/kib" --help 2>&1 | grep -e --join-key-file > /dev/null; then
    die "kib $VERSION does not know join keys: install a later one (KIB_VERSION), as the server"
  fi
  run mkdir -p "$ETC"
  if [ "${KIB_TLS:-}" = self-signed ]; then
    has openssl || [ "$DRY" = 1 ] || die "KIB_TLS=self-signed needs openssl"
    self_signed
  fi
  # An off is kept when KIB_RECONFIGURE replaces the configuration that said it.
  WAS_OFF=0
  if grep -Eqs '^telemetry: *"?(off|false)' "$ETC/kib.toon" "$ETC/node.toon"; then WAS_OFF=1; fi
  [ "$ROLE" = node ] || server_config
  [ "$ROLE" = server ] || node_config
  telemetry
  units
  [ "$JOIN" != 1 ] || joined
  [ "$ROLE" = node ] || summary
  if [ "$ROLE" = node ]; then say "Done: the node registers with ${KIB_SERVER}; kubectl get nodes there shows it"; fi
}

main "$@"
