# A kib node, as kind's node image is a Kubernetes node: the binary plus what
# it calls (crun, ip, iptables), and what storage drivers call on a node
# (iscsiadm for Longhorn, mount.nfs). Built by hack/cluster.sh.
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends crun iproute2 iptables ca-certificates procps curl \
    open-iscsi nfs-common \
    && rm -rf /var/lib/apt/lists/*
COPY kib /usr/local/bin/kib
VOLUME /var/lib/kib
# A container's kib does not update itself (docs/update.md): the image is updated.
ENV KIB_AUTO_UPDATE=0
COPY entrypoint.sh /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]
