# How kib works

```
kubectl ──HTTP──▶ kib serve ─────────────────────────────┐
                  │ API: discovery, CRUD, watch, patch   │
                  │ store: memory + one JSON-lines file  │
                  │ controller: Deployment ─▶ Pods       │
                  │ runtime: Pod ─▶ image ─▶ OCI bundle  │
                  └──────┬───────────────────────────────┘
                         │ crun run -d (returns once the container runs)
                         ▼
                  container: overlay over the image, own netns, cgroup limits
                  PID 1 is kib itself: command, signals, reaping, exit code
```

- **Like Kubernetes, without the layers.** kubelet hands an OCI bundle to
  runc through CRI and containerd; kib writes the same bundle (`config.json`
  and a root filesystem) and calls the OCI runtime itself. There is no
  daemon or shim per pod: once `crun run -d` returns, nothing but the
  container stays resident (but for the containers whose command must be
  PID 1, below). Only crun is tested; `--runtime` names its
  binary (kib passes crun's `--log=file:` syntax, which runc does not take).
- **One binary, two roles.** As PID 1 inside a container, `kib` is the init:
  it applies the image's entrypoint, env, user and working directory, turns
  SIGTERM into the image's stop signal (any signal name or number, real-time
  ones included), passes on every signal a program may be sent, reaps orphans,
  and writes the exit
  code to a file. Anywhere else it is the server. A copy of the binary, named
  by its sha256 under `<dir>/bin`, is bind-mounted read-only into every
  container, so the installed binary can be upgraded while they run.
- **Commands that must be PID 1** (s6-overlay, so every linuxserver.io image;
  systemd, runit-init...) are: the init sets them up and execs them, and their
  parent is a `kib pid1-hold` on the node, one per such container, which
  writes their log and their exit code across restarts of kib. Which
  containers, how, and what was weighed: [pid1.md](pid1.md).
- **Privileged containers** get what containerd gives them: the node's
  devices (`/dev/kvm`, `/dev/fuse`, disks), every capability, and `/sys`
  writable, and no seccomp profile.
- **Seccomp.** `securityContext.seccompProfile` of the pod or the container
  (the container's wins), as kubelet asks containerd: `RuntimeDefault` is
  containerd's default profile, built into the binary (system calls refused
  with EPERM unless allowed; `mount`, `unshare`, `ptrace`... with the
  capability that goes with them; as containerd 1.7), `Localhost` a profile in
  Docker's format under `/var/lib/kubelet/seccomp` (missing: the container
  does not start, `CreateContainerError`), `Unconfined` none. A container
  that asks for none runs unconfined, as with kubelet, unless the node runs
  with `--seccomp-default` (kubelet's `seccompDefault`): RuntimeDefault then.
  The deprecated seccomp annotations are not read (kubelet no longer does).
- **User namespaces** (`hostUsers: false`, GA in Kubernetes 1.36), as kubelet gives them:
  each such pod gets 65536 host IDs of its own, its uid and gid 0..65535
  mapped onto them, so its root is an unprivileged user of the node. The
  pool is `--userns-range FIRST:COUNT`, else the user `kubelet`'s entries in
  `/etc/subuid` and `/etc/subgid` (as kubelet), else every ID from 65536 up
  to 2^32 (kubelet's default: give the `kubelet` entry where other users
  have subordinate IDs). A pod's range is kept in its directory
  (`kib/userns`) and freed with its sandbox; no two pods share one. The
  user namespace is made with the pod's network namespace, which it owns
  (the pod's root binds low ports, sets its `net.*` sysctls), held by a bind
  mount (`kib/userns-ns`) that every container of the pod joins, across
  restarts of kib. The image is seen through an idmapped mount under the
  overlay (crun idmaps bind mounts, not a root), and volumes and kib's files
  on ext4, XFS, Btrfs, tmpfs or F2FS are idmapped bind mounts: on disk, files
  keep the IDs the pod sees. The pod's bind mounts are private unless it asks for a
  `mountPropagation`: what is mounted inside one does not reach the node. A volume elsewhere (NFS, an overlay) is bound
  as it is, its files owned by the node's IDs (`nobody` in the pod). With
  `hostNetwork`, `hostPID` or `hostIPC` (refused by the API, not by a static
  pod's manifest), or user namespaces off on the node
  (`/proc/sys/user/max_user_namespaces` 0), the sandbox fails with a
  `FailedCreatePodSandBox` event and the reason in the containers' state.
  Needs Linux 6.3 or later (idmapped tmpfs); checked with crun 1.21 on Linux 6.18.
- **Images.** Layers are fetched from the registry, checked against their
  sha256 digests and unpacked with their whiteouts into one directory per
  image reference, shared read-only by all its pods. Each run of a pod gets
  a fresh overlay on top, on disk beside the pod.
  Every five minutes, as kubelet's image GC: what moved tags and failed pulls left is
  removed once no container holds it, and from 85 % of the disk used, images no pod
  of the node names, least recently used first, down to 80 %. The node reports
  `DiskPressure` below 10 % available and `MemoryPressure` below 100Mi, but evicts
  no pod for them. It does evict, as kubelet, a pod that uses more disk than it
  may: an emptyDir past its `sizeLimit`, or containers (writable layers, logs and
  the pod's emptyDirs) past their `ephemeral-storage` limits. The pod fails with
  the reason `Evicted` within a minute or so, later when it has so many files that
  they are counted less often ([metrics.md](metrics.md)); one the node cannot do
  without (a static pod, a system priority) is left alone.
  Memory available is the kernel's `MemAvailable` (and, for a
  node in a container, what its cgroup limit leaves), so the page cache, which
  the kernel reclaims, is never counted as used (kubernetes#43916).
- **Network.** By default kib's own: on each node an interface `kib0`, the
  gateway of the node's /24 (`A.B.N.0/24` of the server's `--pod-network A.B`,
  10.90 by default, or the node's `--pod-cidr`); per pod a network
  namespace and a macvlan interface in bridge mode, with a MAC fixed per address
  so a new pod on a reused IP is reachable at once. They and `kib0` share a dummy
  interface, `kib0-net`: pods of one node talk without going through the node's
  firewall. A node whose `kib0` is a bridge (made by 0.5.68 or before) keeps it,
  with a veth pair per pod, until it restarts; so does one whose kernel has no
  macvlan. Their MTU is that of the node's network, 1500
  at most, or `--mtu`. NAT to the outside with one iptables rule.
  With `--cni-conf-dir`, the cluster's CNI plugins (Calico...) make the pod's
  network instead (see [limits.md](limits.md)).
- **IPC.** A pod's containers share one IPC namespace (System V shared memory,
  semaphores, message queues) and one `/dev/shm` (a 64Mi tmpfs, or the
  `emptyDir` of medium `Memory` a container mounts there), as kubelet's sandbox
  shares them; both are mounts in the pod's directory, so they outlive kib's
  restarts. `hostIPC: true` gives the node's namespace and `/dev/shm`.
- **Services.** A Service gets a ClusterIP from the server's
  `--service-network A.B` (`A.B.0.0/16`, 10.96 by default). On each node, kib's
  proxy (in place of kube-proxy) gives every TCP and UDP port of every Service a
  listener that spreads connections over the ready addresses of its Endpoints
  (or keeps a client on one with ClientIP affinity); an iptables DNAT rule sends
  the ClusterIP and port to that listener, from pods and from the node alike.
  NodePort and LoadBalancer ports listen on their node port too.
- **NetworkPolicy.** On kib's own network each node applies the policies that select its pods,
  with nftables rules it writes to the kernel itself (no `nft` needed). A cluster without a
  policy has no rule at all. With one, the frames from and to the pods that policies select,
  and only those, are handed to the node's IP stack as they pass `kib0-net`, where the rules
  and connection tracking decide; and on every node the kernel does the Services in place of
  kib's proxy (DNAT, SCTP included), since a policy must see the client's address and not the
  proxy's. A new pod starts once its rules are in place; were they not within 30 s, its start
  fails, says why, and is tried again. The rules stay while kib restarts, and are looked for
  every 10 s: a program that empties the firewall (`nft flush ruleset`) takes them away too.
  What it does not do: [limits.md](limits.md).
- **Cluster DNS.** Each node answers the names of Kubernetes' DNS
  specification (`<svc>.<ns>.svc.cluster.local`, headless Services' addresses,
  SRV records of named ports, `<a-b-c-d>.<ns>.pod.cluster.local`, PTR) from the
  Services and Endpoints it watches, on the pods' gateway, and passes every other
  name to the node's own resolvers, in their order, one on its loopback or on
  IPv6 included; without any it answers SERVFAIL and the log says so: no public
  resolver is asked in their place. `--resolv-conf` names others, `--cluster-domain`
  another domain than `cluster.local`
  ([running.md](running.md#settings-that-depend-on-the-place)). `--cluster-dns`
  gives pods another server (with CNI, the kube-dns Service's by default).
- **Probes.** `httpGet`, `tcpSocket`, `grpc` and `exec` startup, readiness and
  liveness probes. The network ones run from the host against the pod's IP, or
  the `host` the probe names (Calico's `localhost`, where a host-network pod
  listens only); `exec` runs the command in the container through the runtime.
- **Stopping a pod.** kib sends SIGTERM to the container's init, which
  passes on the container's stop signal (a command that is PID 1 gets that
  signal from kib itself): `lifecycle.stopSignal` (ContainerStopSignals,
  KEP-4960: the API takes it only with `spec.os.name`, Linux's signal names or
  for Windows SIGKILL and SIGTERM), else the image's `STOPSIGNAL`, else SIGTERM,
  as containerd does; the status reports it (`containerStatuses[].stopSignal`).
  The container is killed if it is still there after `terminationGracePeriodSeconds`.
  When kib stops a container
  itself, a `Killing` event and the container's terminated state (its
  `message`, unless the container wrote one) say why: a failed liveness or
  startup probe or postStart hook, its image changed, the pod's deletion (with
  the `DisruptionTarget` reason when it was preempted, evicted through the API
  or by a taint), or its `activeDeadlineSeconds`. Failing probes send
  `Unhealthy` events, one per run of failures. OOMKilled is reported as such.
- **Crash loops.** A container that ended runs again at once, then after 10 s
  doubling up to 5 minutes, or the maximum `--crashloop-max-backoff` sets (1 to
  300 s, kubelet's `crashLoopBackOff.maxContainerRestartPeriod`); one that ran
  10 minutes before it ended starts the count over, as kubelet does.
  A container's own `restartPolicy` overrides the pod's, and its
  `restartPolicyRules` (`action: Restart` for exit codes `In` or `NotIn` a
  list) are looked at first, as kubelet's ContainerRestartRules (KEP-5307).
- **Images changed.** The image of a container may be changed in a pod that runs
  (`kubectl set image pod/...`), a sidecar's too: the container is stopped as
  above, its `preStop` hook included, and started again from the new one at
  once, whatever its restart policy, its restart count one higher. The new image
  is pulled first, while the old one runs; when it cannot be had the container is
  stopped all the same, as under kubelet, and waits in `ImagePullBackOff`. One
  that waits there, or in a crash loop, is tried with its new image at once. The
  image counts by its name: another name of the same image is another. An init
  container that is done stays so. The status gives the image that runs.
- **Restarts.** Containers keep running when kib stops. When it starts again
  it asks the runtime which still run, takes back those whose pods still
  exist and removes the rest. Exit codes survive in the pod's directory: a
  container that ended meanwhile is reported with its own (137 when it left
  none), then restarted or not as its policy says, as is a pod all of whose
  containers ended. Sidecars are taken back the same way. After a reboot, a pod that has containers to run again
  starts anew, its init containers first.
- **Logs.** The container's stdout and stderr go straight to a file, which
  is the pod's log (`kubectl logs`).
- **State.** Every change is appended to one file and synced to disk before
  it is acknowledged.
- **Autoscaling.** kib runs kube-controller-manager's HorizontalPodAutoscaler
  controller (autoscaling/v2, every 15 s): Resource and ContainerResource metrics
  from `metrics.k8s.io`, Pods and Object metrics from `custom.metrics.k8s.io`,
  External ones from `external.metrics.k8s.io`, each served by an extension API
  server (metrics-server, prometheus-adapter, KEDA) through the aggregation layer;
  `spec.behavior` (stabilization windows, Pods and Percent policies, tolerance) with
  upstream's defaults. Scale to zero (HPAScaleToZero, beta in 1.37): `minReplicas: 0`
  is taken when the HPA has an Object or External metric, which then scales the
  target to zero and back up from it. Unlike upstream, pods still starting or
  without metrics are left out of a Resource metric's average rather than counted
  at 0 % or 100 %.
- **Gang scheduling** (workload-aware scheduling, KEP-4671, alpha in 1.35 to 1.37):
  kib serves `scheduling.k8s.io/v1alpha3` Workloads and PodGroups, and its scheduler
  places the pods naming a PodGroup of the `gang` policy (`spec.schedulingGroup.podGroupName`)
  only once `minCount` of them are bound or can all be bound at once, on a copy of the
  nodes they would change; short of that, none is bound, each says why in its
  PodScheduled condition and the PodGroup in `PodGroupInitiallyScheduled`, and the
  group is tried again when room or its pods change. Nothing is held for a waiting
  group, so there is no Permit wait to time out. Not done: Workload templates are
  not turned into PodGroups by any controller (create the PodGroup), composite pod
  groups, topology constraints, group priority and preemption of whole groups.

