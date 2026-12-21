# Limits

- **Containers share the host kernel.** Docker's default capabilities, no
  seccomp profile unless the pod asks for one or the node runs with
  `--seccomp-default`, no AppArmor, and the node's user IDs unless a pod sets
  `hostUsers: false` ([architecture.md](architecture.md)). Not fit for tenants who do not trust each other.
- **One control plane by default.** With `--raft-peers`, three or five servers
  share the state and elect a leader ([running.md](running.md#several-control-planes-with-election-and-self-repair)); alone, the state is lost with its
  host. A follower answers a consistent read (no resourceVersion) and a client's
  own writes only once it has applied what the leader committed (Raft's
  ReadIndex, as etcd's quorum reads); watches and reads at a resourceVersion
  are served from its copy as they are.
- **CNI and CSI.** A node uses kib's own pod network (a bridge and
  routes), or with `--cni-conf-dir` the cluster's CNI plugins (Calico checked:
  `hack/join-kind.sh` joins a kib node to a kind cluster running Calico and
  kube-proxy, with `--kubeconfig` and a node certificate). A joined node mounts
  a claim's bound PV as kubelet does: hostPath, local, NFS, and CSI drivers
  registered under `/var/lib/kubelet/plugins_registry` (CSINode, the node ID
  annotation, VolumeAttachment, `volumesInUse`, stage and publish, fsGroup,
  unpublish and unstage); a claim not bound yet waits, as with kubelet. Checked
  with csi-driver-host-path, and with Longhorn on a real node that kib took over
  from kubelet (Debian 13, Calico): a volume attached over iSCSI, mounted ext4
  with its fsGroup, then detached (in a container, as with kind, Longhorn's
  iSCSI attach cannot work). Install Longhorn with `csi.kubeletRootDir=/var/lib/kubelet`.
  Block-mode volumes are not supported yet. No NetworkPolicy enforcement of kib's own.
- **Terminals and streams**: `kubectl exec -it` gets a terminal from the
  runtime (`--console-socket`; resizes, Ctrl-C, a hang-up when the client goes);
  a container's own `tty: true` (`kubectl run -it`, `attach -it`) gets one from
  kib's init inside it, which outlives kib's restarts: resizes go through a
  FIFO in `/.kib`, and the output is in the log as it comes. `attach`, `run -i`,
  `port-forward` (WebSocket and SPDY), `logs -f` and `cp` work through kib's API
  server. A container's `stdin: true` is a FIFO whose writer outlives kib's
  restarts; `stdinOnce` ends it after the first attach (on a terminal: ^D).
  Through kube-apiserver (a kib node in another cluster), `logs`, `exec`
  (`-it` too), `attach`, `cp` and `port-forward` work: the node answers
  kubelet's SPDY streaming (remotecommand v1 to v4, portforward.k8s.io).
- **Logs are rotated as kubelet does** (10Mi, 5 files; `--container-log-max-size`,
  `--container-log-max-files`), looked at every 10 s: a burst between two looks
  lands whole in one rotated file. A node keeps them where kubelet does, in
  CRI format, for log collectors (promtail, fluent-bit, crowdsec):
  `/var/log/pods/<ns>_<pod>_<uid>/<container>/` (`console.log`, `previous.log`)
  and the links `/var/log/containers/<pod>_<ns>_<container>-<id>.log`, removed
  with the pod.
- **Registries**: anonymous, or with the pod's `imagePullSecrets` (or its
  ServiceAccount's), Basic or token auth; plain HTTP for those named by
  `--insecure-registries` or by containerd's `/etc/containerd/certs.d/<host>/hosts.toml`
  (`server = "http://..."`, as on a node taken over from kubelet), for `kib node` and
  `kib pull` alike. Layers in gzip, zstd
  (zstd:chunked included) or plain tar. An image is pulled again only with
  `imagePullPolicy: Always`, and once on a node a private image serves any pod
  there (kubelet's default too, without KubeletEnsureSecretPulledImages).
- **PID 1 of a container is kib's init**, its command the init's child, not
  PID 1 as under kubelet, but for the commands known to insist on it: any in an
  image with s6-overlay, and programs named `init`, `systemd`, `runit-init`,
  `openrc-init`, `s6-linux-init` or `s6-svscan`. Another one that checks that it
  is PID 1 fails until its pod has the annotation `kib.io/command-pid1: "true"`
  ([annotations.md](annotations.md)). For those that are PID 1, as under
  kubelet: the orphans are theirs to reap, and a signal they have no handler
  for, SIGTERM included, does nothing (the container is killed at the end of its
  grace period). Each has a process of kib's on the node (0.7 MB): were it
  killed, the container would go on, its output lost (a write to it fails) and
  its exit code reported as 137. A kib older than this mode that takes such a
  container back over (a rollback) sends it SIGTERM whatever its stop signal,
  and may report 137 for its exit code. Why not for every container:
  [pid1.md](pid1.md).
- **Devices**: device plugins and CDI only with `--device-plugins` and
  `--runtime-handler` (above). No topology manager (NUMA alignment of devices),
  no DRA (ResourceClaims), no CDI intelRdt or netDevices; `cdi.k8s.io/`
  annotations are taken from a device plugin's answer only, never from a pod's
  own annotations (a pod cannot name devices itself). A plugin's socket is not
  removed by kib's start (kubelet removes every socket of the directory): only
  `kubelet.sock` is made anew. Device health changes reach a pod's status at
  its next status report. Checked end to end with a fake device plugin, not on
  a GPU yet.
- **Services are a userspace proxy** on each node (an iptables DNAT to a
  listener per port), not kube-proxy's kernel rules.
