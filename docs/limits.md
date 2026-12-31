# Limits

- **Containers share the host kernel.** Docker's default capabilities, no
  seccomp profile unless the pod asks for one or the node runs with
  `--seccomp-default`, no AppArmor, and the node's user IDs unless a pod sets
  `hostUsers: false` ([architecture.md](architecture.md)). Not fit for tenants who do not trust each other.
- **Pod Security** (kib's own API server) holds by the labels of a namespace, as in Kubernetes 1.37:
  `pod-security.kubernetes.io/enforce`, `warn` and `audit`, each with its `-version`, at the levels
  `privileged`, `baseline` and `restricted`. Two differences: what `audit` finds is written in the
  server's log, as kib has no audit log; and no file sets a level or exemptions for the whole cluster
  (kube-apiserver's `--admission-control-config-file`), so a namespace without a label takes every pod.
- **One control plane by default.** With `--raft-peers`, three or five servers
  share the state and elect a leader ([running.md](running.md#several-control-planes-with-election-and-self-repair)); alone, the state is lost with its
  host. A follower answers a consistent read (no resourceVersion) and a client's
  own writes only once it has applied what the leader committed (Raft's
  ReadIndex, as etcd's quorum reads); watches and reads at a resourceVersion
  are served from its copy as they are.
- **CNI and CSI.** A node uses kib's own pod network (macvlan
  interfaces and routes), or with `--cni-conf-dir` the cluster's CNI plugins (Calico checked:
  `hack/join-kind.sh` joins a kib node to a kind cluster running Calico and
  kube-proxy, with `--kubeconfig` and a node certificate). A joined node mounts
  a claim's bound PV as kubelet does: hostPath, local, NFS, and CSI drivers
  registered under `/var/lib/kubelet/plugins_registry` (CSINode, the node ID
  annotation, VolumeAttachment, `volumesInUse`, stage and publish, fsGroup,
  unpublish and unstage); a claim not bound yet waits, as with kubelet. Checked
  with csi-driver-host-path, and with Longhorn on a real node that kib took over
  from kubelet (Debian 13, Calico): a volume attached over iSCSI, mounted ext4
  with its fsGroup, then detached (in a container, as with kind, Longhorn's
  iSCSI attach cannot work). Install Longhorn with `csi.kubeletRootDir=/var/lib/kubelet`
  (or the node's `--root-dir`).
  Block-mode volumes are not supported yet.
- **NetworkPolicy.** On kib's own pod network the nodes apply policies themselves
  ([architecture.md](architecture.md)); with `--cni-conf-dir` it is the plugin's work.
  Where it is not done:
  - A node whose `kib0` is a bridge (made by 0.5.68 or before) applies none until it restarts,
    nor does one whose kernel lacks what kib needs of nftables, nor one whose API server refuses
    it the reads (tried again every minute). Such a node has the annotation
    `kib.io/network-policy: not-enforced`, its log says why, and kib's API server answers with a
    warning (`kubectl` prints it), with how many nodes that is, when a policy is written. A node
    still on 0.5.72 or before applies none and does not say so.
  - In a cluster of another API server, the nodes need the right to list and watch
    `networkpolicies`, `namespaces` and `pods`: `system:node` does not have it there. kib's own
    gives its nodes the policies, and of other nodes' pods the names, labels, addresses and named
    ports only.
  - As upstream leaves open: a connection already open when a policy comes goes on; a
    host-network pod is not selected and counts as its node; a pod's own node always reaches it
    (probes).
  - By a node port, a pod sees the client's address if it runs on the node that was asked, and
    that node's address otherwise (`externalTrafficPolicy` is not read): a policy that admits
    outside clients by `ipBlock` must admit the nodes too.
  - A pod that a policy selects gets no broadcast, multicast or IPv6 from the other pods,
    whatever the policy allows. One isolated for egress that has `NET_ADMIN` or `NET_RAW` can
    still send broadcasts to the pods of its node that no policy selects.
  - A pod with `NET_RAW`, which Docker's default capabilities include, can send packets under
    the address of another pod of its node; the answers do not come back to it. Drop the
    capability in pods you do not trust.
  - To go back to 0.5.72 or before, delete the policies first: it knows nothing of the rules and
    would leave them as they were. `kib network-policies-forget` takes them away on a node.
- **Volumes made by hand** (kib's own API server). A claim is bound to the volume it names
  (`volumeName`), else to one kept for it (`claimRef`), else to the smallest Available one of its
  class that is large enough and has its access modes, volume mode and labels, as Kubernetes does;
  an event of the claim says why it waits. A claim that names no class gets the default one
  (`standard`, until another is marked so; [how](running.md)): for a volume without a class it must
  say `storageClassName: ""`. Two differences: a claim is bound
  at once, whether or not its class says `WaitForFirstConsumer`, and the scheduler does not look at a
  volume's `nodeAffinity`: a pod whose volume is on one node needs a `nodeSelector` for it.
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
  A Node's `status.images` names its 50 largest images, as kubelet's: by digest, by tag, and as
  the pods wrote them. Their size is what was downloaded; for one pulled by kib 0.5.72 or older, what
  it takes on the disk.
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
  no DRA (a pod naming a ResourceClaim is not started), no CDI intelRdt or netDevices; `cdi.k8s.io/`
  annotations are taken from a device plugin's answer only, never from a pod's
  own annotations (a pod cannot name devices itself). A plugin's socket is not
  removed by kib's start (kubelet removes every socket of the directory): only
  `kubelet.sock` is made anew. Device health changes reach a pod's status at
  its next status report. Checked end to end with a fake device plugin, and in
  use with NVIDIA's on a node whose GPU several pods share.
- **Services are a userspace proxy** on each node (an iptables DNAT to a
  listener per port), not kube-proxy's kernel rules.

## What Kubernetes 1.36 and 1.37 bring that kib lacks

kib's API server says it is Kubernetes 1.37 (`v1.37.0-kib.<version>`): the stable API it
serves is that of 1.37 (compared with the OpenAPI of v1.37.3 at kib 0.5.67: every stable
kind, among them those stable only since 1.36, MutatingAdmissionPolicy, or 1.37,
ClusterTrustBundle, PodCertificateRequest, StorageVersionMigration, DeviceTaintRule) and it
passes the conformance suite of v1.37.3, 24 of whose tests date from 1.36 and 1.37. That
suite does not cover everything. What follows is missing: tried on kib beside Kubernetes 1.37.0
(kind) or with upstream's own tests, or read in kib's code, which has nothing for it (SELinux,
the pod-resources socket, the CSI items):

**Stable in 1.36 or 1.37**

- StorageVersionMigration (1.37) objects are kept, and nothing is migrated.
- An init container cannot be resized in place (1.37), but for sidecars: the request changes nothing.
- A node does not list its `declaredFeatures` (1.37). In a kubeadm cluster of 1.36 or later,
  the API server and scheduler then keep off a kib node what needs one: the resize of an init
  container or of a pod's own `resources`, and `RestartAllContainers`.
- No pressure metrics (PSI, 1.36) in `/metrics/cadvisor` and `/stats/summary`.
- The node's port does not serve `/healthz`, `/pods` and `/configz`, which `nodes/healthz`, `nodes/pods`
  and `nodes/configz` give access to (1.36).
- Dynamic resource allocation, stable since 1.34, and what 1.36 and 1.37 add to it (admin access,
  prioritized lists, device taints, extended resources): the objects are kept, nothing
  allocates them. A pod naming a ResourceClaim waits without a node and says why; put on a kib node
  by another scheduler, it is not started (`FailedPrepareDynamicResources`).
- No SELinux labels (`seLinuxChangePolicy`, 1.36; `SELinuxMount`, 1.37), no pod-resources
  socket (`Get`, 1.36), no service account token for CSI drivers (in secrets, 1.36), no periodic
  update of a CSI driver's volume limit (1.36).

**On by default since 1.36 or 1.37, still beta**

- `restartPolicyRules` with the action `RestartAllContainers` (1.36) are refused.
- IP addresses and networks written loosely (`010.0.0.5`, `192.168.0.5/24`) are taken where 1.36 refuses them.
- A custom resource's `format: int32`, `int64`, `float` or `double` does not bound its numbers (1.36).
- No `Unused` condition on PersistentVolumeClaims (1.37), no `/statusz` and `/flagz` (1.36).
- A CSIDriver's `preventPodSchedulingIfMissing` (1.37) is not looked at.

**Older, and worth knowing beside a 1.37**

- A pod's own `resources` (pod-level, beta since 1.34) are not resized in place: the request is
  refused. Its containers' are. On a node still on cgroup v1 each container is held to the pod's
  limits, and the pod as a whole is not.
- A node short of memory or disk says so (`MemoryPressure`, `DiskPressure`) and evicts no pod for it.
  A pod past its own disk limits is evicted ([architecture.md](architecture.md)).

What these versions removed (the `gitRepo` volume, the beta versions of APIs now stable) kib never had.

A node (`kib node`) says the version of the API server it joins when that is older than
1.37, since a kubelet must not be newer than its API server
([version skew policy](https://kubernetes.io/releases/version-skew-policy/)): `v1.35.0-kib.<version>`
in a 1.35 cluster, read again every minute, so it follows the control plane's upgrades.
Of several kib servers sharing the state, which update one after the other, the oldest counts.
Beside a newer one it says 1.37: a kubelet may be up to three minor versions behind.
