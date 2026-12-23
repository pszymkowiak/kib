# Join keys: letting a machine in as a node, and nothing more

The server's token (`token-file`, `/etc/kib/token` with install.sh) is the administrator's: who
has it reads every Secret and changes everything. A node does not need it. It joins with a **join
key**, which can do one thing: ask for a node's certificate. From then on the node shows that
certificate, `system:node:<name>`, and the server holds it to what is that node's. A node broken
into then gives what runs on it, not the cluster.

It is what `kubeadm token` and `kubeadm join` do, with the same objects: a join key is a
[bootstrap token](https://kubernetes.io/docs/reference/access-authn-authz/bootstrap-tokens/), a
Secret of type `bootstrap.kubernetes.io/token` in `kube-system`. kib 0.5.68 or later, servers and
nodes.

## Use

On a server, as root (it reads `/etc/kib/kib.toon` for the address and the administrator's token):

```sh
sudo kib token create                       # prints a key, good for 24 hours
sudo kib token create --ttl 7d --description "rack 4"
sudo kib token create --ttl 0 --replace-lost  # an autoscaling group's: it does not expire (below)
sudo kib token create --print-join-command  # the whole line to run on the machine
sudo kib token list
sudo kib token revoke abcdef                # by its first six characters, its id
```

From elsewhere, with `--kubeconfig`, or `--server`, `--token-file` and `--ca-file`.

On the machine, with install.sh: `KIB_ROLE=node KIB_SERVER=… KIB_JOIN_KEY=… KIB_CA=…`
([install.md](install.md#a-cluster-of-several-machines)), or by hand:

```sh
kib node --server https://kib-1:6443 --join-key-file /etc/kib/join-key --ca-file /etc/kib/ca.pem
```

One key serves any number of machines until it expires or is revoked. Either way, the nodes that
joined with it stay: each has its own certificate.

## What happens

1. The node makes a private key, which never leaves it, and asks the server for a certificate in
   its name (a CertificateSigningRequest, signer `kubernetes.io/kube-apiserver-client-kubelet`).
2. The server approves it by itself, unless the name is taken (below), and signs it with the
   cluster's CA for a year.
3. The node keeps both in `node.pem` in its `--dir` (`/var/lib/kib`, mode 600) and registers. The
   join key has served: install.sh and the cloud recipes delete it from the machine.
4. Between 70 and 90 % of the certificate's life the node asks for the next one, with the one it
   has, and changes over without restarting.

**A name is one machine's.** The server refuses a certificate for a name when a Node has it, or
when another machine asked for it first, unless the machine proves to be that node: it signs its
request with the key of the serving certificate the Node was registered with
(`/var/lib/kib/serving.key`). So a machine that lost `node.pem` but not its directory joins again
with a key, and one reinstalled under the same name has to wait for `kubectl delete node <name>`.
The refusal is in both logs, and in `kubectl describe csr`.

**In a cloud's group, machines take each other's names**: a repaired one keeps its name, and AWS names
them after addresses, which it gives again. A name there is one machine's at a time, by the cloud's
doing, and nobody is around to delete the Node of one that died without a word. So the group's key is
made with `--replace-lost`: once nothing has been heard of a node for 5 minutes, which is when its
pods are given up too, a machine that asks for its name with such a key has it. The old Node is
deleted, and the machine registers as a new one. Until then it is refused as any other, and asks
again every minute. Do not use such a key for machines you name yourself: one of them switched off
for a while would lose its name to a second one called the same.

The server needs the CA's key to sign with (`cluster-signing-cert-file` and
`cluster-signing-key-file`): install.sh with `KIB_TLS=self-signed` and the cloud recipes write
them.

## What a node may do

As Kubernetes' Node authorizer and NodeRestriction admission plugin:

- **its own** Node (and status), Lease and CSINode; events;
- **the pods bound to it**: read, their status, their deletion and eviction; mirror pods of its
  static pods, which may name no Secret, ConfigMap, claim or service account;
- **what those pods use**: the Secrets and ConfigMaps they name, their claims and volumes and
  the Secrets those volumes need on a node, tokens of their service account, bound to the pod and
  for the audiences it asks for;
- **not**: another node's pods or their Secrets, lists of Secrets or of all pods, exec into a pod,
  creating workloads, roles or namespaces, its pods' network once it has one (`--pod-cidr` has to
  be in the cluster's and no other node's), its own taints and `node-role.kubernetes.io/` or
  `node-restriction.kubernetes.io/` labels. All of it answers 403.

Where kib differs from Kubernetes:

- a node reads every Node, Service and endpoint: kib's agent does the pods' routes and the service
  proxy itself, which a network plugin and kube-proxy do elsewhere, with rights of their own;
- a node may delete its own Node, so that a machine of an autoscaling group leaves by itself;
  not while it has a taint it did not register with, which it would shed by coming back. Labels
  an administrator put on it do go with the Node: to keep a node you do not trust away from pods,
  use a taint;
- ResourceClaims and ResourceSlices are not open to nodes: kib's agent does not use them.

A server of the control plane holds the administrator's token and the cluster's keys, the CA's
among them. So neither a join key nor a node's certificate lets a machine become one: both are
refused (403) `/raft/v1/members`. A node that joined with a key is promoted with the token given to
it by whoever does it: `sudo cat /etc/kib/token | ssh NODE sudo kib promote --token-file -`, from a
server ([ha.md](ha.md)).

A node may not give itself a role, so `--labels node-role.kubernetes.io/worker=` is left out with a
warning: `kubectl label node <name> node-role.kubernetes.io/worker=` does it. The same goes for
`node-role.kubernetes.io/control-plane-candidate`, which lets a node be promoted to the control plane
([ha.md](ha.md#membership-and-self-repair)).

## Moving a cluster made before

Nothing stops working: a node that has the administrator's token still joins and runs, and says in
its log what that token is. To take it away, once servers and nodes run 0.5.68 or later:

1. **The server signs certificates.** If `/etc/kib/kib.toon` has no `cluster-signing-cert-file`,
   add, after its `dir:` line,

   ```
   cluster-signing-cert-file: /etc/kib/ca.pem
   cluster-signing-key-file: /etc/kib/ca-key.pem
   ```

   and `sudo systemctl restart kib-server`. Pods keep running.
2. **Each node.** `sudo kib token create --print-join-command` on the server, and its line on the node
   with `KIB_RECONFIGURE=1` added after `sudo`. It asks for its certificate, deletes its copy of
   the administrator's token, and keeps its Node, its pods and their containers. Settings of your own
   in `node.toon` are in `node.toon.bak`. By hand: put a key in `/etc/kib/join-key`, `join-key-file:
   /etc/kib/join-key` in place of `token-file` in `node.toon`, restart `kib-node`, and once
   `/var/lib/kib/node.pem` is there delete both `/etc/kib/join-key` and `/etc/kib/token`.
3. **Change the administrator's token**: the nodes had it. A new one in `/etc/kib/token` on every
   server (`openssl rand -hex 32`), restart `kib-server` (and `kib-node` there), and put it in your
   kubeconfigs (`/etc/kib/admin.kubeconfig`).

## Limits

- **Deleting a Node does not take its certificate back.** kib, like Kubernetes, has no list of revoked
  certificates: a machine that was a node can register again under its name until its certificate
  expires, and renews it as long as it does. It then reads what runs on it. To shut a machine out
  for good, stop it, or change the CA.
- **Who holds a join key can add a node**, on which the scheduler puts pods, with their Secrets.
  Keep keys short-lived where machines are added by hand. In an autoscaling group the key does not
  expire (a group may be empty for weeks before its first machine) and any machine of the group can
  read it.
- **With the same key, a machine may take the name of a node that was deleted**: a name is kept only
  while its Node, or the request that gave it out (an hour), is there.
- The servers' own agents (`kib serve`, or install.sh's `serve` role) use the administrator's token:
  that machine holds the cluster's state and its CA anyway. Where servers run applications too
  (`server_runs_pods` in the cloud recipes, or a cluster of one machine), these run beside that token
  and those keys: a pod that breaks out of its container there has the cluster.
- **A node lost with the pods' network its cloud gave it** (`--pod-cidr`, Google Cloud's alias ranges)
  keeps it: a machine of another name given the same range is refused until that Node is deleted.
- `--nodes N` (many simulated nodes in one agent) and a plain `http://` server need the token, or
  nothing: a certificate is one node's, and is shown over TLS.
- A node older than 0.5.51 gets no `kubectl logs` or `exec` through a server that has a CA: such
  nodes were spoken to with the administrator's token, which is never sent to a node any more.

What was tested: [testing.md](testing.md) (`hack/join-e2e.py`).
