#!/bin/bash
# shellcheck shell=bash disable=SC2154
# A control-plane VM's first boot (after lib.sh and this VM's variables). It runs `kib serve`:
# the API, the store, and, with KIB_RAFT_PEERS, one of three or five Raft members; plus
# a node agent tainted NoSchedule, so the control plane reaches pods (webhooks, aggregated
# APIs) through the pod network as the nodes do, while workloads go to the group's nodes.
# With KIB_SERVER_PODS=on it is not tainted: a cluster may be this one VM (deploy/README.md).
#
# Variables of its own:
#   KIB_RAFT_ID     this server's member id, 1 to N (1 alone: no Raft)
#   KIB_RAFT_PEERS  1=IP:6443,2=IP:6443,3=IP:6443, or empty for a single server
#   KIB_API_HOST    the load balancer's address or DNS name, a name of the server certificate
#
# Server 1 makes the cluster's secrets once, with openssl, and stores them in the cloud's
# secret store through its VM identity: the CA (ECDSA P-256: kib's signer of
# CertificateSigningRequests and of the Raft members' client certificates), the administrator's
# bearer token, the service-account signing key, and the join key, the only one nodes are given
# (docs/join-keys.md). The others wait for them. Each server then makes its
# own serving certificate, signed by that CA, for its private address and the load balancer.

install_kib
cloud_prepare
ip=$(private_ip)
id=${KIB_RAFT_ID:-1}
log "server $id at $ip"

# What nodes join with: a key that makes a machine a node, and nothing else.
if [ "$id" = 1 ] && ! secret_get join-key > /dev/null; then
  log "making the join key"
  (umask 077 && echo "$(openssl rand -hex 3).$(openssl rand -hex 8)" > /etc/kib/join-key)
  retry secret_put join-key /etc/kib/join-key
fi
# The cluster's secrets, made once by server 1. ca-crt is written last: it marks them complete.
if [ "$id" = 1 ] && ! secret_get ca-crt > /dev/null; then
  log "making the cluster's CA, token and service-account key"
  d=$(mktemp -d)
  cat > "$d/ca.cnf" << EOF
[req]
distinguished_name = dn
prompt = no
x509_extensions = ca
[dn]
CN = kib-ca-${KIB_CLUSTER}
[ca]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign, digitalSignature
subjectKeyIdentifier = hash
EOF
  # PKCS#8 keys, as kib reads them (`PRIVATE KEY`, ECDSA P-256).
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$d/ca-key.pem"
  openssl req -x509 -new -key "$d/ca-key.pem" -config "$d/ca.cnf" -days 3650 -sha256 -out "$d/ca.pem"
  openssl rand -hex 32 > "$d/token"
  # The service-account key in PKCS#8 DER, base64 in the store (genpkey's DER is SEC1).
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 | openssl pkcs8 -topk8 -nocrypt -outform DER | base64 -w0 > "$d/sa-key"
  retry secret_put ca-key "$d/ca-key.pem"
  retry secret_put sa-key "$d/sa-key"
  retry secret_put token "$d/token"
  retry secret_put ca-crt "$d/ca.pem"
  rm -rf "$d"
fi
secret_fetch ca-crt /etc/kib/ca.pem
secret_fetch token /etc/kib/token
secret_fetch ca-key /etc/kib/ca-key.pem
secret_fetch sa-key /etc/kib/sa-key.b64
base64 -d /etc/kib/sa-key.b64 > /etc/kib/sa.key
chmod 0600 /etc/kib/sa.key
rm -f /etc/kib/sa-key.b64

# This server's certificate: its address (the other members and the nodes reach it there),
# the load balancer's, loopback (its own node agent), the `kubernetes` Service's.
if [ ! -s /etc/kib/server.pem ]; then
  sans="DNS.1 = localhost
DNS.2 = kubernetes
DNS.3 = kubernetes.default
DNS.4 = kubernetes.default.svc
DNS.5 = kubernetes.default.svc.cluster.local
DNS.6 = $(hostname)
IP.1 = 127.0.0.1
IP.2 = $ip
IP.3 = ${KIB_SERVICE_NETWORK}.0.1"
  if [ -n "${KIB_API_HOST:-}" ]; then
    if [[ "$KIB_API_HOST" =~ ^[0-9.]+$ ]]; then
      sans="$sans
IP.4 = $KIB_API_HOST"
    else
      sans="$sans
DNS.7 = $KIB_API_HOST"
    fi
  fi
  cat > /etc/kib/server.cnf << EOF
[req]
distinguished_name = dn
prompt = no
[dn]
CN = kib-server-$id
[ext]
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth, clientAuth
subjectAltName = @alt
[alt]
$sans
EOF
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out /etc/kib/server-key.pem
  openssl req -new -key /etc/kib/server-key.pem -config /etc/kib/server.cnf -out /etc/kib/server.csr
  openssl x509 -req -in /etc/kib/server.csr -CA /etc/kib/ca.pem -CAkey /etc/kib/ca-key.pem -CAcreateserial \
    -days 3650 -sha256 -extfile /etc/kib/server.cnf -extensions ext -out /etc/kib/server.pem
  chmod 0600 /etc/kib/server-key.pem
  rm -f /etc/kib/server.csr
fi

# `kib serve` settings, in TOON: each key is a flag without its dashes (packaging/kib.toon).
{
  echo "listen: 0.0.0.0:6443"
  echo "name: $KIB_NODE_NAME"
  echo "dir: /var/lib/kib"
  echo "log-sync: fsync"
  echo "telemetry: $KIB_TELEMETRY"
  echo "tls-cert: /etc/kib/server.pem"
  echo "tls-key: /etc/kib/server-key.pem"
  echo "token-file: /etc/kib/token"
  echo "ca-file: /etc/kib/ca.pem"
  echo "cluster-signing-cert-file: /etc/kib/ca.pem"
  echo "cluster-signing-key-file: /etc/kib/ca-key.pem"
  echo "service-account-key-file: /etc/kib/sa.key"
  echo "advertise-address: $ip"
  echo "address: $ip"
  echo "pod-network: \"${KIB_POD_NETWORK}\""
  echo "service-network: \"${KIB_SERVICE_NETWORK}\""
  echo "cluster-cidr: ${KIB_POD_NETWORK}.0.0/16"
  echo "labels: \"node-role.kubernetes.io/control-plane=\""
  if [ "$KIB_SERVER_PODS" != on ]; then
    echo "taints: \"node-role.kubernetes.io/control-plane:NoSchedule\""
  fi
  if [ -n "${KIB_POD_CIDR:-}" ]; then
    echo "pod-cidr: $KIB_POD_CIDR"
  fi
  if [ -n "${KIB_RAFT_PEERS:-}" ]; then
    echo "raft-id: $id"
    echo "raft-peers: \"$KIB_RAFT_PEERS\""
  fi
  echo "log:"
  echo "  level: info"
  echo "  color: never"
} > /etc/kib/kib.toon

# As packaging/systemd's units: kib-server's state, kib-node's pods kept across restarts.
cat > /etc/systemd/system/kib-serve.service << 'EOF'
[Unit]
Description=kib control plane and node agent (kib serve)
Documentation=https://github.com/pszymkowiak/kib
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/local/bin/kib serve --config /etc/kib/kib.toon
Restart=always
RestartSec=2
LimitNOFILE=1048576
# Pods keep running when the agent restarts: it takes them back.
KillMode=process
Delegate=yes
StateDirectory=kib
TimeoutStopSec=30

[Install]
WantedBy=multi-user.target
EOF

# The cluster takes the join key once its servers have a leader, which is after they all booted.
# Server 1 gives it, once: an administrator who revokes it finds it revoked after a reboot too.
if [ "$id" = 1 ]; then
  secret_fetch join-key /etc/kib/join-key
  cat > /etc/systemd/system/kib-join-key.service << 'EOF'
[Unit]
Description=kib: the key nodes join this cluster with
After=kib-serve.service
ConditionPathExists=/etc/kib/join-key

[Service]
Type=oneshot
ExecStart=/bin/sh -c 'exec /usr/local/bin/kib token create "$$(cat /etc/kib/join-key)" --ttl 0 --replace-lost --description "the cloud recipe" > /dev/null'
ExecStartPost=/bin/rm -f /etc/kib/join-key
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF
fi

metadata_block
save_env
if [ "$KIB_CLOUD" = azure ]; then
  azure_route_script
  azure_nodes_script
  systemctl daemon-reload
  systemctl enable kib-routes.service kib-azure-nodes.service
fi
systemctl daemon-reload
systemctl enable --now kib-serve.service
if [ "$id" = 1 ]; then
  systemctl enable kib-join-key.service
  systemctl start --no-block kib-join-key.service
fi
if [ "$KIB_CLOUD" = azure ]; then
  systemctl start --no-block kib-routes.service kib-azure-nodes.service
fi
if [ "$KIB_CLOUD" = gcp ] && [ "$KIB_GROUP_FROM_ZERO" = on ]; then
  gcp_size_script
  systemctl daemon-reload
  systemctl enable --now kib-gcp-size.service
fi
log "kib serve started"
