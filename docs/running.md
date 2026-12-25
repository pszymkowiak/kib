# Running kib

Linux, as root, with cgroup v2 and overlayfs. You need `crun` (packaged in
Debian and Ubuntu), `ip` (iproute2) and `iptables`. No KVM. The state
directory must not itself sit on an overlayfs (as `/tmp` does inside most
containers).

The binary is a release's (the README's Quick start), or built:

```sh
cargo build --release --target x86_64-unknown-linux-musl   # the binary must be static
kib serve --dir /var/lib/kib --root-ca-file ca.pem
kubectl -s http://127.0.0.1:8080 apply -f deployment.yaml
kubectl -s http://127.0.0.1:8080 get pods -o wide
```

Pods get a service account token volume that takes the CA from the `kube-root-ca.crt`
ConfigMap, which kib publishes in every namespace only when it has a CA (`--root-ca-file`, else
`--ca-file`); without one, such pods wait in ContainerCreating (`volumes not ready` in the
debug log). On loopback any certificate does (the README's Quick start makes one with openssl).

Beyond loopback kib insists on TLS and a bearer token:

```sh
kib serve --listen 0.0.0.0:6443 --tls-cert cert.pem --tls-key key.pem --token-file token
kubectl --server https://host:6443 --certificate-authority cert.pem --token "$(cat token)" get pods
```

A machine joins with a key that lets it be a node and nothing else, made on the server, not with
that token, which is the administrator's ([join-keys.md](join-keys.md)). The server signs the
nodes' certificates, so it needs a CA and its key:

```sh
kib serve ... --ca-file ca.pem --cluster-signing-cert-file ca.pem --cluster-signing-key-file ca-key.pem
kib token create --server https://host:6443 --token-file token --ca-file ca.pem > join-key
kib node --server https://host:6443 --join-key-file join-key --ca-file ca.pem     # on the machine
```

`kib` with no arguments prints every command and option; `kib version` its version.

On macOS, kib builds (`cargo build --release`) with the client tools (`kib tui`,
`kib apply`, `kib convert`, `kib cluster` with docker or podman) and the control plane
(`kib server`, for Linux nodes to join); `kib node`, `kib serve` and `kib pull` need
Linux and say so. Or `brew install pszymkowiak/tap/kib`, on macOS and Linux.

kib sends an anonymous usage report once a day: nothing you named, no private image, no address, no content.
`kib telemetry off` stops it; [TELEMETRY.md](../TELEMETRY.md) lists every field.

kib updates itself once a day (on by default; `auto-update: off` in its configuration turns it
off) to releases signed with the release key, restarting with its pods kept and rolling back
if the new version does not report healthy: [update.md](update.md).

## Settings that depend on the place

Each is an option of `kib node` or `kib server` (`kib serve` takes both), and a line of the same
name, without its dashes, in `/etc/kib/node.toon` or `/etc/kib/kib.toon`. Left out, nothing changes.

**The resolvers of other names** (`kib node`, kubelet's `resolvConf`):

```
resolv-conf: /etc/kib/resolv.conf
```

Names outside the cluster go to the node's own resolvers: those systemd-resolved asks
(`/run/systemd/resolve/resolv.conf`), else those of `/etc/resolv.conf`, up to three, in their
order. The file is read again as it changes. kib's DNS runs on the node, so a resolver on the
node's loopback (dnsmasq, Docker's `127.0.0.11`) serves too, and so does one on IPv6. A pod with
`dnsPolicy: Default` gets the first one it can reach, or kib's DNS when there is none. A node with
no resolver at all resolves the cluster's names only: the log says so (`dns: no nameserver in`),
and the pods are told SERVFAIL. Up to 0.5.67 such names went to `1.1.1.1` without a word, and so
they did where the only resolver is on loopback. Resolvers that do not answer are logged too.

Where systemd-resolved sends some names to a VPN's resolver, `resolv-conf: /etc/resolv.conf` asks
systemd-resolved itself, which knows which. With the cluster's own DNS (`--cluster-dns`, or CNI
plugins) kib's does not run, and a node whose resolvers are all on loopback has none to give
CoreDNS, which may then not start when its pod is made again (`dns: this node has no nameserver a
pod reaches`, as kib starts): name one here.

**The cluster's domain** (`kib server` and every `kib node`, kubelet's `clusterDomain`):

```
cluster-domain: k8s.example.com
```

`cluster.local` unless set. It is the domain of kib's DNS, of the pods' search path and of the name
a pod with a `subdomain` has. A node joined to a cluster of another domain (kubeadm's
`networking.dnsDomain`) must be told it, or its pods look their short names up in the wrong one.
On the server it is for the certificates `kib promote` makes. Pods take it when they are made: change
it on a new cluster, or make the pods again.

**The issuer of service accounts' tokens** (`kib server`, kube-apiserver's option of that name):

```
service-account-issuer: "https://oidc.example.com,https://kubernetes.default.svc.cluster.local"
```

It stays `https://kubernetes.default.svc.cluster.local` whatever the domain, since a server refuses
the tokens of an issuer it does not know. To change it, name the new one first and the one before
after it: the first issues, the tokens of all are taken. Alone, the new one makes the tokens the pods
and the clients hold refused at once, until each has a new one.

**kubelet's directory** (`kib node`, kubelet's `--root-dir`):

```
root-dir: /var/lib/k0s/kubelet
```

`/var/lib/kubelet` unless set. In it storage drivers register and find what they mount, Localhost
seccomp profiles are (`seccomp/`), and checkpoints go (`checkpoints/`). Give the drivers the same
directory (Longhorn's `csi.kubeletRootDir`), by its real path: one that goes through a symbolic link
is refused. Drain the node before changing it, or the volumes mounted under the one before stay
mounted. The device plugins' socket stays `/var/lib/kubelet/device-plugins/kubelet.sock`, as under
kubelet: that path is written in the plugins.

**The largest packet of the pods' network** (`kib node`):

```
mtu: 1400
```

On kib's own network, the pods' interfaces and `kib0` have the MTU of the node's network
as kib starts: the smaller of that of the interface `--address` is on and that of the default
route's, never more than 1500. So 1460 on Google Cloud and 1420 on WireGuard, and the log says so
(`pod network: MTU`). The pods that run are given it too, with no restart. Set `mtu` where the
network is narrower further on than the node's interface shows (a tunnel on the router), or to use
jumbo frames end to end. Up to 0.5.67 pods had 1500 everywhere: on a narrower network where the
ICMP messages "fragmentation needed" are filtered, what a pod downloaded never came. With CNI
plugins it is theirs to set (Calico's `veth_mtu`).

**Which storage a claim gets** when it names no class: the class marked default, `standard` (kib's
own, on the pod's node) until you choose another. As in Kubernetes, the latest made wins when
several are marked, so a provisioner installed with its class as the default (Longhorn's chart does
it) takes the new claims from then on. To choose:

```bash
kubectl patch storageclass standard -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"false"}}}'
kubectl patch storageclass longhorn -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'
```

The class is written in the claim when it is made, and does not change after: claims that have
their volume keep it. With no default class at all, such a claim waits until there is one.

**Where the volumes of the `standard` class are** (`kib server`, in `kib.toon`):

```
claims-dir: /data/kib-claims
```

By default a claim's data is on its pod's node, in `claims/<namespace>/<claim>_<volume>` of that
node's `--dir`; the PersistentVolume says `/var/lib/kib/claims/...` whatever that `--dir` is. With
`claims-dir`, a volume made from then on is in that directory of the node (another disk), and its
PersistentVolume says so. Each node must have the directory: where it is missing the pod waits and
says why, so that a disk not mounted is not written beside. Make it below the mount point, not the
mount point itself. The volumes that exist stay where they are, now and if the setting changes
again. The nodes must be of the server's release first: up to 0.5.67 a node does not read where the
volume says it is.

**What becomes of the data when a claim is deleted.** It is removed, as the volume's reclaim policy
(`Delete`) says: from every node that has some, once no container has it mounted; the volume stays
`Released` until then, and its annotation `kib.io/data-on` names those nodes. To keep it, before the
claim is deleted:

```
kubectl patch pv <volume> -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
```

A node that is down removes it once it is back. If its machine is gone for good, delete its Node
(`kubectl delete node`), and the volume goes. After a minute of waiting an event of the volume says
which node it is (`DataNotRemoved`).

Up to 0.5.70 the data stayed on the node, in `claims/<namespace>/<claim>`, and a claim made again
under the same name found it there. That does not change for the volumes made then: kib never
removes their data, and its log says where it is when their claim is deleted. A volume made since has
a directory no other has, so a claim made again starts empty. This begins once every node of the
cluster runs a later release than 0.5.70; until then volumes are made as before, and the log says
which node it is. A node taken back to 0.5.70 or before does not find the data of the later ones.

## Several control planes, with election and self-repair

Three (or five) servers share the state by Raft ([ha.md](ha.md)): one leads and
runs the controllers and the scheduler, the others serve reads and pass writes
on to it. A write is acknowledged once most servers have it on disk.

A cluster that started with one server grows to three with its data, the pods running. Set up
by `install.sh` with `KIB_TLS=self-signed` and joined by nodes ([install.md](install.md)):

```sh
sudo kib promote      # on the server, then on a node, then on another
```

It takes about a second on each. The server restarts with all its objects as the first of a
set of one; each node gets a server that is sent all of them, then votes; the nodes learn of the new
servers by themselves. Measured six times, under a client that writes without a pause: that client
waited 0.19 s at most during the growth; the three servers' objects were the same, up to
10,492 of them; no pod restarted; the first server then killed, another led within 2.0 s with every
object and every write acknowledged. With two servers, the loss of either stops writes: go on to
three. How it works, by hand without systemd, and taking a server out:
[ha.md](ha.md#growing-from-one-server-to-several).

Or all three from the start, by hand:

```sh
# on each of kib-1, kib-2, kib-3 (same CA, token and service account key):
kib serve --listen 0.0.0.0:6443 --tls-cert server.pem --tls-key server-key.pem --token-file token \
  --ca-file ca.pem --cluster-signing-cert-file ca.pem --cluster-signing-key-file ca-key.pem \
  --service-account-key-file sa.key --raft-id 1 --raft-peers 1=kib-1:6443,2=kib-2:6443,3=kib-3:6443 \
  --control-plane-size 3
# other nodes, with every server, promotable to the control plane once labelled so:
kib node --server https://kib-1:6443,https://kib-2:6443,https://kib-3:6443 --join-key-file join-key --ca-file ca.pem \
  --control-plane-args "--listen 0.0.0.0:6443 ..."
kubectl label node NAME node-role.kubernetes.io/control-plane-candidate=
kubectl get --raw /raft/v1/status     # term, leader, members
```

What a local cluster (`kib cluster create ha --nodes 3 --servers 3`, nodes in
containers on one machine) showed; the details in [ha.md](ha.md) ("Tested"):

| | |
|---|---|
| the leader killed | a new leader in 1.1 to 2.0 s (46 kills); no acknowledged write lost, the servers' copies the same; a write in flight sent again to the new leader, or a 504 whose outcome is unknown; watches on followers go on; the leader Leases (`kube-system/kube-scheduler`, `kube-controller-manager`) follow |
| a network partition | the majority elects in 1.6 s and goes on; the minority refuses writes (503, saying why); one history once healed |
| a follower far behind | gets the leader's snapshot and the log after it: caught up 1 s after its restart, 8,000 entries behind |
| two servers of three lost | writes and consistent reads refused after 5 s, never a false success (reads at resourceVersion=0 still answered); `kib serve --force-new-cluster` on the survivor makes a cluster of one with its data, grown back to `--control-plane-size` from candidate nodes (in 20 s) |
| a server lost for good | after `--repair-after` (5 min by default), a candidate node is promoted in its place: it joins as a learner, votes once caught up, and only then is the lost member removed (37 to 40 s with a 30 s delay) |

Kubernetes has no such repair: a lost control-plane member is replaced by hand,
and a second loss before that stops every write. Losing the majority is not
repaired automatically by kib either (two clusters could then diverge): that is
`--force-new-cluster`, by hand, and the lost servers must not come back with
their old state.

## On AWS, Azure and Google Cloud

[deploy/](../deploy/README.md) has Terraform and Pulumi (TypeScript) examples for
each: a control plane of 1, 3 or 5 VMs behind the cloud's load balancer, the
nodes in an Auto Scaling group, a Flexible scale set or a Managed Instance
Group that installs kib at boot and joins by itself. The first server makes the
CA, token and keys and keeps them in the cloud's secret store; a node leaving
the group drains itself and deletes its Node. kib has no cluster autoscaler:
the groups scale on their own CPU metric.
