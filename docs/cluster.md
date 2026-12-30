# Local clusters: `kib cluster`

`kib cluster` does what kind does for Kubernetes, from the kib binary alone (no
repository, no other download): a cluster in one command, its context in your
kubeconfig, gone in one command.

```sh
kib cluster create                  # one node, kib serve on this host (as root)
kib cluster create dev --nodes 3    # three nodes, each a container
kib cluster create ha --nodes 3 --servers 3   # three control planes sharing the state by Raft
kubectl get nodes                   # the new context kib-NAME is the current one
kib cluster list
kib cluster delete dev
```

## Two ways to run a cluster

**One node on this host** (`kib cluster create [NAME]`, no `--nodes`): `kib serve`
runs detached (a session of its own; its output in `kib.log`) on a free port of
127.0.0.1, with the state in the cluster's directory. Pods are containers of this
host, as with `kib serve` by hand: root is needed (namespaces, cgroups, the
`kib0` interface, iptables), and so is `crun`. Without root, kib says so and offers
`sudo` or the containers below. Only one such cluster runs at a time: they would
share the pod bridge and the service rules.

**Nodes in containers** (`--nodes N` with N > 1, or `--docker` for one): one
privileged container per node, as `hack/cluster.sh` and kind make them:

| | |
|---|---|
| containers | `kib-NAME-1` ... `kib-NAME-N`; node 1 is the control plane and a node |
| network | `kib-NAME` (docker's bridge driver, its addresses chosen by docker) |
| volumes | `kib-NAME-i`, each node's `/var/lib/kib` |
| label | `kib.cluster=NAME` on all of them: what `delete` removes, and nothing else |
| API | node 1's port 6443, published on `127.0.0.1:PORT` (a free port) |
| image | `kib-node:VERSION`, built on first use (below), or `--image` |

`--servers S` makes the first S nodes control planes sharing the state by Raft
(docs/ha.md); the others are agents that use all of them in turn and may be
promoted to the control plane (`--control-plane-size S`, `--repair-after 5m`). A
server that loses the lead exits to start over from the committed state, and the
runtime starts it again (`--restart on-failure`). The kubeconfig points at node 1.

`--sim N` adds N simulated nodes (as kwok's: label `type=kwok`, taint
`kwok.x-k8s.io/node=fake:NoSchedule`), run by one `kib node --simulate` agent.

The runtime is docker, else podman (`--runtime podman` to choose). Rootless
docker or podman is not tested: kib warns, and nodes may lack what pods need
(cgroup delegation, overlay mounts).

### The node image

`kib-node:VERSION` is built from `debian:trixie-slim` with crun, iproute2,
iptables, the iSCSI and NFS tools, and the running binary itself copied in (the
Dockerfile and entrypoint of `hack/node`, compiled into kib). It carries the
binary's SHA-256 as a label: built once, then built again only when the binary
changes (a development build of the same version). The first build downloads the
base image and packages; later ones take about a second. The binary must run in
the image: a static (musl) build does; one linked against a newer glibc than
Debian's is refused with a hint.

## What a cluster is made of

Each cluster has a directory, `$XDG_DATA_HOME/kib/clusters/NAME` (by default
`~/.local/share/kib/clusters/NAME`):

| file | |
|---|---|
| `cluster.json` | what was asked: mode, nodes, servers, port, image, pids |
| `pki/` | a CA of its own (ECDSA P-256, also the cluster signer), the servers' certificate (for 127.0.0.1, 10.96.0.1, `kubernetes...` and every node's name), the bearer token, the service account key |
| `kubeconfig` | this cluster alone (`kib cluster kubeconfig NAME` prints it) |
| `data/`, `kib.log`, `pid` | one node on this host: its state, its output, its processes |

The context, cluster and user `kib-NAME` are merged into the kubeconfig: the
first file of `$KUBECONFIG`, else `~/.kube/config`. Other entries are kept (the
file is read and written again whole, so comments and key order are not); the
write takes kubectl's lock (`FILE.lock`) and replaces the file by a rename, so a
reader never sees half of it. A file kib cannot read is left alone and create
stops. `--no-switch` leaves the current context as it was; otherwise `delete`
makes the previous one current again. Under `sudo`, the files go to the invoking
user's home and are given back to them.

## Delete

`kib cluster delete NAME` removes, by the label's value, the cluster's
containers, volumes and network (in docker or podman), its kubeconfig entries
and its directory; for a cluster on this host it first deletes its workloads and
pods (kib, like kubelet, leaves pods running when it stops), stops its processes,
and removes what is left of its pods' containers. It never touches another
cluster, nor `hack/cluster.sh`'s (label `kib.cluster=1`, network `kib`). Deleting
a cluster that is not there says so and succeeds.

Not removed for a cluster on this host: the `kib0` and `kib0-net` interfaces, kib's iptables
chains, and the nftables rules of its network policies if there are any left (kept by the kernel
until reboot, and taken over by the next `kib serve`).

## Measured

On a laptop (AMD Ryzen 9 7940HS, 16 threads, WSL2 kernel 6.18, docker 29.10), the
node image built already (its build took 1.4 s with docker's cache of the Debian
layer; a first build downloads that layer and its packages), from the command
to every node Ready:

| | create | delete |
|---|---|---|
| `--docker` (one node) | 2.4 s | 1.1 s |
| `--nodes 3` | 3.1 s | 1.2 s |
| `--nodes 3 --servers 3` | 2.4 s | 1.1 s |
| `--nodes 2 --sim 50` | 2.9 s (52 nodes) | |

Each was then checked with a Deployment of two nginx pods reached through a
Service from a third pod. One node on this host (`kib serve`, as root) was not
measured.

## hack/cluster.sh

`hack/cluster.sh` stays as it was for the repository's tests (conformance, the
benchmarks): it builds the binary from the sources, uses the fixed network `kib`
(172.29.0.0/24, so clients on the host reach node 1 directly rather than through
the published port) and writes `.kib/kubeconfig`. Its `down` removes only its own
containers (label `kib.cluster=1`).

## macOS

Pods need Linux, so on a Mac the nodes always run in containers: `kib cluster create
NAME --docker` (one node) or `--nodes N`, with Docker Desktop, OrbStack, colima or
podman. The node image then holds the Linux build of the same kib version, fetched
from its GitHub release for the architecture the runtime runs (arm64 on Apple
silicon, amd64 on Intel); `--image` gives another. Without `--docker` or
`--nodes`, `kib cluster create` says so. This path builds for macOS but has not yet
been run on a Mac.
