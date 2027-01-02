<!-- What the next release says. Each pull request to dev adds its lines here, for someone who
     runs kib: what changes for them, and first what they must know before updating. The release
     takes them as its notes, and the file starts over (.github/workflows/cd.yml). -->

**Lighter**

- **A node's agent holds less than half the memory once its pods were replaced**, as after a rollout: 17 MiB instead of 34 on a node of 40 pods, 60 containers and 60 Services. On one just started, 13 MiB instead of 18. It has 26 threads instead of 148.
  - A pod nothing happens to is kept as text, no longer as a tree of objects, and what its start leaves behind is put together.
  - The volumes made from ConfigMaps and Secrets are still followed every ten seconds, but only those whose source changed are looked at. Their files are checked once a minute.
- **Services cost far less** on kib's own network, whose proxy has one thread instead of two for each connection. A short connection takes a third to a fifth of the CPU, and 500 connections at rest take next to no memory instead of some 48 MiB. Large transfers take half the CPU for each GB. Nodes that use kube-proxy are not concerned.
- **HTTPS health probes take 60 % less CPU**: 0.37 ms each instead of 0.93. They exchange their keys as kubelet's do; what goes to and from the API server keeps the slower kind, which its TLS library prefers for secrets.
- A node's DNS keeps of the Services what it answers from: with 500 of them, its agent takes a third less memory at rest.

**Faster**

- **The API server takes many pods in a third sooner**: 100,000 pods made at once on 10,000 simulated nodes are all bound and reported running in 10.7 s instead of 15.9, with 13 % less CPU. A pod's creation queued seven times for the same lock, mostly to find that there was no webhook, no policy and no quota; it now takes it twice.
- **Many pods given to a machine at once all run a third sooner**: 10,000 real pods, on 40 nodes that share one machine of 32 CPUs, in 88 s instead of 134 to 142. A node now starts sixteen pods at a time, in the order they came, instead of all of them side by side: the kernel makes their mounts one after the other, and each start went through the threads and the ended processes of all the others.
  - A pod that waits for an image, a Secret or a volume gives its turn to the next one; so do starts that hang, after two seconds. What the node cannot do without does not wait, and a pod on its own starts as before.
- **A pod's start hardly costs more on a full node than on an empty one**: 31.0 ms of CPU instead of 37.4 on a node of 200 pods, 29.0 instead of 33.2 with 100, and no change on an empty one. For each container the runtime copies every mount of the node, the other pods' too, and the kernel does it for one container of the machine at a time. kib now runs it where it finds the system's mounts and the pod's only. What the container sees is the same.
  - Many pods given to a machine at once gain the most: 2,000 real pods on 16 nodes that share one machine all run in 8.5 s instead of 10.6.
  - Pods with a directory of the node or a claim, and those with a user namespace of their own, start as before. So do all of them with cgroup v1, or with a kernel before 5.2.
- **A pod's end takes 27 % less CPU of its node, and 43 % less on a node of 200 pods**: 18.0 ms instead of 24.5, 20.5 instead of 36.1. It hardly grows with the node any more. At each end kib went through every cgroup, every mount and every log link of the node, and ran `crun delete` three times.
- **A pod's start writes a quarter to a third less to the disk** (298 KB instead of 414 for a pod that does nothing) and takes 8 to 10 % less CPU. The runtime made in each container the directories its image lacks for `/proc`, `/etc/hosts`, the service account and the volumes; containers that need the same ones now share them, in `points/` of kib's directory.
- **The API server writes some 70 % more a second** with a single server, and twice as much with three: 1,684 creations a second became 3,794, and half of them are done in 3.8 ms instead of 9.3. Its logs are now written over room made ahead, which spares the disk a second write each time. What is acknowledged is on disk as before: hundreds of power cuts were replayed on it, with one server and with three.
  - On a disk that wears, know that many writes at once now put more bytes on it (409 MiB instead of 262 for the same load of 10,000 pods). Few writes at a time put fewer: 6 kB each instead of 20.
  - 0.5.73 reads these logs: you can go back to it.
- **The API server uses 25 % less CPU under load, restarts 42 % faster, and lists pods by node 61 % faster.** Store reads run in parallel under an `RwLock`, watchers wake only on their own resource/namespace prefix, request metrics are lock-free and allocation-free, list responses stream directly without intermediate copies, pods are indexed by node name, and snapshot reads/writes run in parallel.
  - Across 5 interleaved A/B runs (`hack/perf.py`): `api_cpu_s` 9.98 -> 7.50 s (-24.8 %), `restart_ms` 287 -> 167 ms (-41.8 %), `start_ms` 19.7 -> 17.1 ms (-13.1 %), `list_node_p50_ms` 0.58 -> 0.23 ms (-61.0 %), `list_all_p99_ms` 24.4 -> 16.0 ms (-34.5 %), `pods_running_s` 2.08 -> 1.53 s (-26.7 %), `pod_create_p50_ms` 5.09 -> 3.48 ms (-31.6 %), `fanout_events_per_s` 1.32M -> 1.49M (+13.3 %), `gets_per_s` 175k -> 193k (+10.2 %).
- **Large Services, ReplicaSet rollouts, paginated lists, and restarts are faster still.** `Endpoints` and `EndpointSlice` reconciliation serializes JSON directly without intermediate `Value` trees, ReplicaSet pod creation and scale-down/GC batch work outside the store write lock, paginated lists size and compute `remainingItemCount` in O(1), status-patch scans, schema walks, scheduler Events, and controller pod indexing skip intermediate `Value` trees, and large state logs replay in parallel.
  - On `ctl::tests::bench_big_service` (5,000-pod Service): initial creation and scheduling 221.5 -> ~143 ms (-35 %, reconcile -60 %), rolling 250 pods Ready at a time 388.8 -> ~162 ms (-58 %, reconcile -64 %). On `bench_workloads` (200 Deployments × 50 pods + 200 Services): created/scheduled 508.4 -> ~444 ms (-13 %, reconcile -23 %), scale-down 351.9 -> ~307 ms (-13 %), deletion 101.7 -> ~81 ms (-20 %).
  - Across 5 interleaved A/B runs (`hack/perf.py`) on top of Round 1: `list_500_p50_ms` 0.70 -> 0.61 ms (-12.5 %), `list_500_p99_ms` 1.45 -> 1.14 ms (-21.4 %), `list_label_p99_ms` 0.66 -> 0.48 ms (-27.0 %), `restart_ms` 171.5 -> 151.8 ms (-11.5 %), `api_cpu_s` 7.67 -> 7.40 s (-3.5 %).
- **A container whose image has no tag, or `latest`, no longer uses up Docker Hub's limit.** At each of its starts kib read the image's manifest, and Docker Hub counts what is read: 100 an hour for all the machines behind one address. It now looks at what the tag is, which is not counted, and reads only an image that changed.

**Right**

- **UDP Services answer from the address that was asked.** From a node itself to a Service, or from a pod to a node's address, the answer came from another address and was lost: a DNS query to a Service timed out there.
- A Service that goes from `NodePort` to `ClusterIP` gives its node port up. It stayed open, and no other Service could have it.
- **An event that comes again is counted, not written again.** A pod that waited for a Secret left two new events every five seconds, for as long as it waited, on the API server's disk: `kubectl describe` now shows one, `(x12 over 1m)`. A pod that never stops is heard 25 times, then once every five minutes, as with kubelet.
- A pod whose container never started (its image or a Secret is missing) is still `Pending` after its node's kib starts again. It was said to be `Running`.
- **`stringData` written to a Secret by an update reaches the pods**, with kib's own API server. `kubectl patch secret s -p '{"stringData": {"token": "t"}}'` answered "patched", but the text stayed beside `data`, readable as it was, and no pod saw it. It now lands in `data`, as at a creation. What was left so is put right at the Secret's next update.

**More platforms**

- **Linux `riscv64` and `armv7` static binaries and packages (`deb`, `rpm`, `apk`, `archlinux`)** are now built alongside `amd64` and `arm64`, and supported by `install.sh` and self-updates.
- **Windows `amd64` and `arm64` binaries** (`kib server`, `apply`, `convert`, `tui`, `token`, `version`) are now built and published as `.zip` archives on every release and pre-release.
- **macOS `arm64` and `amd64` binaries** are now published on `dev` pre-releases as well as stable releases.
