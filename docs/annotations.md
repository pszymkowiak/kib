# Annotations kib reads

A node may update its pods' status but not their metadata (the Node authorizer),
so what a pod asks of its node beyond Kubernetes' fields is an annotation a user
sets (`kubectl annotate pod web kib.io/signal=HUP@1`). A request done once per
value is remembered in the pod's directory (`kib/asked.json`), across restarts of
kib: setting the same value again does nothing, a new one (another `@token`) acts
again; what a pod is created with is recorded, not acted on. In a static pod's
manifest, `kib.io/` annotations may change without making it another pod (its
UID leaves them out; kib reads the file every 5 s). Settings read at a
container's start apply from its next start.

- `kib.io/signal: "<SIG>[@<token>]"` (#24957): sends the signal (`HUP`, `SIGUSR1`,
  `10`, `SIGRTMIN+3`) to the main process of each running container of the pod,
  once per value; `kib.io/signal-<container>` to that container only. Event
  `Signaled` (`Sent SIGHUP to container web`), `FailedSignal` (Warning) for an
  unknown name or a container not running. kib's init passes the signal on to
  the command; `SIGKILL` goes to the init (the container ends and restarts as
  its restartPolicy says); `SIGSTOP`, `SIGCONT` and the others the init does
  not pass on (faults, `SIGRTMIN`, which musl keeps) reach every process of the
  container instead; so does `SIGTERM` when the container stops with another
  signal (the init turns SIGTERM into it).
- `kib.io/command-pid1: "true"|"false"`: whether the command of the pod's
  containers is PID 1 itself, as under kubelet, rather than the child of kib's
  init; `kib.io/command-pid1-<container>` for that container only, first looked at.
  Without them, only the commands known to insist on it are ([pid1.md](pid1.md)).
  Read at a container's start; no effect with `shareProcessNamespace` or
  `hostPID`; another value is an `InvalidAnnotation` event. `kib.io/signal`
  reaches such a command with no init between.
- `kib.io/memory-qos: "on"|"off"` (#40157, KEP-2570): memory QoS for the pod's
  containers whatever the node's `--memory-qos` (off by default, as kubelet's
  MemoryQoS gate). As kubelet sets it, on cgroup v2: `memory.min` is the
  container's memory request (kept from reclaim), `memory.high` is
  `request + factor × (limit − request)` in whole pages (`--memory-throttling-factor`,
  0.9; the node's memory without a limit): past it the kernel reclaims and
  slows the container instead of the OOM killer ending it at the limit. None
  when the request equals the limit (Guaranteed), nor for BestEffort. Per
  container; a pod with resources of its own (`spec.resources`) has its request kept as a whole too.
- `kib.io/cpu-burst: "<quantity>"` (#104516): cgroup v2's `cpu.max.burst` for
  the containers with a cpu limit: `200m` lets a container run 20 ms more in a
  100 ms period out of what it left unused before, instead of being throttled
  at once; at most the limit's quota, as the kernel requires (Linux 5.14 and
  later: on an older kernel nothing is set, and logged); the pod's containers
  without a cpu limit get none; a value that is no quantity is an
  `InvalidAnnotation` event.
- `kib.io/io-max: "rbps=50M,wbps=20M,riops=1000,wiops=500"` (#54923): cgroup
  v2's `io.max` for each container of the pod (each its own limits), on the
  disk under kib's directory (where the containers' writable layers and
  emptyDirs are): the filesystem's device, or for btrfs and ZFS the one its
  mount names, and for a partition its whole disk (the io controller takes
  disks, device-mapper and md devices, not partitions). Quantities (`50M` is
  50 000 000, `50Mi` 52 428 800) or `max`. `kib.io/io-weight: "100"`: `io.weight`
  (1 to 10000; it weighs only with io.cost enabled on the disk), or BFQ's
  `io.bfq.weight` (at most 1000) on a kernel with that one only.
  Volumes on other disks (hostPath, CSI) are not limited. Without the io
  controller, or a kernel without the file (no blk-throttle, no io.cost nor
  BFQ), nothing is set, and logged: the runtime would refuse the container.
- `kib.io/reset-restarts: "<token>"` (#50375): the restart counts of the pod's
  containers back to 0, once per value (event `RestartCountReset`, with the
  counts they had); their crash back-off starts over too.
- `kib.io/liveness: "paused"` (#57187): failing liveness probes no longer
  restart the containers of the pod, until the annotation is gone: the probes
  still run (metrics, logs), and reaching the threshold is a Warning event
  `Unhealthy` (`not restarted: kib.io/liveness is paused`); with the annotation
  gone, the next failure restarts as before. `kib.io/startup: "paused"` does the
  same for startup probes. For debugging a container in place.

One that kib writes, on a Node: `kib.io/network-policy: "not-enforced"`, when that node cannot apply
network policies ([limits.md](limits.md)); its log says why.

Not an annotation, a node flag: when the pods of one controller (a ReplicaSet,
a StatefulSet...) on a node fail their liveness probes together (#66230: the
database they all check is down), kib restarts them one at a time, one per
`--liveness-restart-spacing` seconds (off by default: kubelet restarts them all
at once; 30 is a good value) per controller and container name; the others keep being probed,
a Warning event `Unhealthy` says their restart is delayed, and those that
recover meanwhile are not restarted. A node sees only its own pods: the
replicas on other nodes restart on their own schedule.
