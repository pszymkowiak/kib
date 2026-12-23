# Running kib on AWS, Azure and Google Cloud

Ready-to-use examples that run a kib cluster as a scale set: a control plane of 1, 3 or 5
VMs (3 or 5 share the state by Raft, `docs/ha.md`) behind a load balancer, and the nodes as
an autoscaling group of identical VMs that install kib at boot and join by themselves.
Each cloud comes in Terraform and in Pulumi (TypeScript); both make the same resources from
the same boot scripts.

```
deploy/
  cloud-init/lib.sh      what both roles share: install, the cloud's secret store, pod routes
  cloud-init/server.sh   a control-plane VM's first boot (kib serve)
  cloud-init/node.sh     a node's first boot (kib node), its drain on the way out
  kubeconfig.sh          a kubeconfig from the secret store, with your own cloud credentials
  test.sh                the boot scripts in containers, no cloud (below)
  terraform/{aws,azure,gcp}
  pulumi/{aws,azure,gcp}
```

> **These examples create billable resources.** Nothing here was applied to a real cloud
> account by its authors: the Terraform is validated (`terraform validate`), the Pulumi
> programs type-checked, and the boot scripts run end to end in containers
> ([What was checked](#what-was-checked)). Try them in a sandbox account first.

## How it works

```
             kubectl (from api_allowed_cidrs only)
                  │ 6443
          ┌───────▼────────┐
          │ load balancer  │  NLB / Standard LB / passthrough NLB
          └───────┬────────┘
     ┌────────────┼────────────┐
 ┌───▼────┐   ┌───▼────┐   ┌───▼────┐   kib serve: API, store, Raft member,
 │server 1│◄─►│server 2│◄─►│server 3│   node agent tainted NoSchedule
 └───▲────┘   └───▲────┘   └───▲────┘   fixed private addresses (.10, .11, .12)
     └────────────┼────────────┘
                  │ https://<each server>:6443 (nodes move to the next one on failure)
   ┌──────────────┼──────────────┐
 ┌─▼────┐      ┌──▼───┐       ┌──▼───┐
 │node  │      │node  │  ...  │node  │    Auto Scaling group / scale set / MIG
 └──────┘      └──────┘       └──────┘

 secret store: ca-crt, join-key (nodes read)  ·  token, ca-key, sa-key (servers only)
```

1. **Server 1** installs kib (the release tarball, its SHA-256 checked) and crun from
   Ubuntu, then, if the secret store has no CA yet, makes the cluster's secrets with openssl:
   an ECDSA P-256 CA (kib signs CertificateSigningRequests and the Raft members' client
   certificates with it), the administrator's bearer token, the service-account signing key and
   the join key. It stores them through its VM identity, the CA certificate last (it marks the
   set complete), and gives the cluster the join key once it answers (`kib-join-key.service`).
2. **Servers 2 and 3** wait for the secrets, then each server makes its own serving
   certificate signed by the CA: its private address, the load balancer's address,
   127.0.0.1, `kubernetes.default.svc` and the `kubernetes` Service's address. They run
   `kib serve` with `--raft-id N --raft-peers 1=IP:6443,...` (README: "Several control
   planes"); one leads, the others pass writes on.
3. **Nodes** wait for the CA certificate and the join key, then run
   `kib node --server https://S1:6443,https://S2:6443,https://S3:6443 --join-key-file --ca-file`.
   With the key each asks for a certificate of its own, and uses that from then on
   (`docs/join-keys.md`).
   They talk to the servers directly: kib nodes take a list and move along it on failure,
   and an AWS NLB would not let a target reach itself through it anyway. The load balancer
   is for clients.
4. The units are those of `packaging/systemd` (kib in `/usr/local/bin`): `kib-serve` on
   servers, `kib-node` on nodes, both `KillMode=process` so pods outlive an agent restart.

The control plane runs `kib serve` rather than `kib server`: its node agent (tainted
`node-role.kubernetes.io/control-plane:NoSchedule`) gives it routes to the pods, so
admission webhooks and aggregated APIs (metrics-server) work as on a kubeadm control plane.

### The pod network on each cloud

kib's own pod network gives each node a /24 of `10.90.0.0/16` and routes it to the node's
address. Cloud networks route by destination, so each cloud needs one more step, done here:

| | How a node's pod range reaches it |
|---|---|
| AWS | All instances in one subnet; each turns off its own source/destination check at boot (`ec2:ModifyInstanceAttribute`, limited by tag to the cluster's instances). |
| Azure | NICs with IP forwarding; each VM adds `pod range → its address` to the subnet's route table at boot (`kib-route`, ARM REST with its managed identity), and removes it when it leaves. |
| Google Cloud | Each VM gets a /24 alias IP range of the subnet's `pods` secondary range, which the VPC routes; the node passes it as `--pod-cidr`. The guest agent is told not to make that range local to the host. |

With `--cni-conf-dir` and a CNI of your own (Calico in VXLAN mode, ...) none of this is needed;
the examples do not set one up.

## What it costs

You pay for, per cloud (on-demand list prices, the defaults: 1 server, 2 nodes):

| | AWS | Azure | Google Cloud |
|---|---|---|---|
| VMs | 3 × t3.medium (2 vCPU, 4 GiB) + 30 GiB gp3 each | 3 × Standard_B2s + 30 GiB Premium SSD each | 3 × e2-medium + 30 GiB pd-balanced each |
| Load balancer | NLB: hourly + LCU | Standard LB: per rule-hour (2 rules) + data processed | forwarding rule hourly + data processed |
| Addresses | a public IPv4 per instance (AWS charges each) | one Standard public IP (the LB's) | the LB's address; Cloud NAT per VM-hour + data |
| Secrets | Secrets Manager: 5 secrets per month + API calls | Key Vault: 2 vaults, per 10,000 operations | Secret Manager: 5 secrets' versions + access operations |
| Also | data transfer out | data transfer out | data transfer out |

With `servers = 3` add two server VMs. Nodes the autoscaler adds are billed like any VM.
`terraform destroy` / `pulumi destroy` removes all of it (secrets included: no recovery
window on AWS, purged on Azure).

## Apply and destroy

Pick one: the cloud's CLI logged in (`aws configure`, `az login`, `gcloud auth
application-default login`), then:

**Terraform**

```sh
cd deploy/terraform/aws            # or azure, gcp
cat > terraform.tfvars << 'EOF'
servers           = 3                     # 1, 3 or 5
nodes_min         = 1
nodes_max         = 5
nodes_desired     = 2                     # not on gcp: the autoscaler starts at nodes_min
api_allowed_cidrs = ["203.0.113.4/32"]    # your address; none by default
ssh_public_key    = "ssh-ed25519 AAAA..."  # required on azure
# project = "my-project"                  # gcp
EOF
terraform init
terraform apply
$(terraform output -raw kubeconfig_command)   # writes ./kubeconfig, runs kubectl get nodes
terraform destroy
```

**Pulumi**

```sh
cd deploy/pulumi/aws               # or azure, gcp
npm install
pulumi stack init dev
pulumi config set servers 3
pulumi config set apiAllowedCidrs '["203.0.113.4/32"]'
pulumi config set sshPublicKey "ssh-ed25519 AAAA..."   # required on azure
pulumi config set aws:region eu-west-1                  # azure:location, gcp:project and gcp:region
pulumi up
$(pulumi stack output kubeconfigCommand)
pulumi destroy
```

The Pulumi settings are the Terraform variables in camelCase (`nodesMin`, `kibVersion`, ...).
The kubeconfig written holds the cluster's token: keep it to yourself (`chmod 600 kubeconfig`).

Server 1 needs a few minutes after the VM starts (packages, kib, the secrets); until then
`kubeconfig.sh` says the secrets are not there yet. Each VM logs its boot to
`/var/log/kib-boot.log`; then `journalctl -u kib-serve` or `-u kib-node`.

### Variables

| Variable | Default | |
|---|---|---|
| `region` / `location` | eu-west-1, westeurope, europe-west1 | |
| `name` | kib | prefix of every resource; on Azure 2 to 12 letters and digits |
| `kib_version` | 0.5.68 | the GitHub release installed |
| `kib_sha256` | empty | the tarball's SHA-256; empty: checked against the release's `SHA256SUMS` |
| `kib_download_url` | empty | a mirror of the release's files; empty: GitHub (see Limits) |
| `servers` | 1 | 1, 3 or 5 |
| `server_type`, `node_type` (`_size` on Azure) | t3.medium, Standard_B2s, e2-medium | |
| `nodes_min`, `nodes_max`, `nodes_desired` | 1, 5, 2 | |
| `cpu_target` | 60 | the group's average CPU the scaling policy aims at |
| `ssh_public_key` | empty (required on Azure) | |
| `ssh_allowed_cidrs` | none | AWS and GCP; Azure VMs have no public address |
| `api_allowed_cidrs` | none | who reaches the API through the load balancer |
| `pod_network` | 10.90 | pods get `10.90.N.0/24` per node |

## Scaling, and what happens on scale-in

**kib has no cluster autoscaler** integration (no cloud provider, no `providerID`, nothing
that watches pending pods). The groups scale on their own CPU metric: AWS target tracking
on `ASGAverageCPUUtilization`, an Azure autoscale setting on `Percentage CPU` (one more
above the target for 5 minutes, one fewer under half of it for 10), a GCP autoscaler with a
CPU utilization target. A pod that does not fit stays Pending until CPU load adds a node, or
until you raise the group's size. HorizontalPodAutoscalers work inside the cluster as usual.

A **node that joins** registers its Node and takes pods at once.

A **node that leaves** (scale-in, instance refresh) drains itself, as kib does not notice a
VM is gone by itself:

- `kib-drain` cordons the Node, evicts its pods through the eviction API (PodDisruptionBudgets
  apply; DaemonSet pods and static pods stay), waits up to 90 s (60 s on GCP) for them to
  stop, freezes the agent (it would register the Node again) and deletes the Node. Pods of
  Deployments, ReplicaSets and StatefulSets come back on other nodes; bare pods are gone.
- It runs from the cloud's warning: on AWS a termination lifecycle hook holds the instance
  up to 5 minutes, `kib-lifecycle` sees `Terminated` in the instance metadata, drains, then
  completes the hook; on Azure the scale set's termination notification sends a Terminate
  scheduled event, which `kib-azure-events` acknowledges once drained; on Google Cloud the
  MIG shuts the VM down (about 90 s), and `kib-drain.service` drains on the way down. The
  same unit drains on any clean shutdown or reboot (the Node registers again at boot).
- A node lost **without** warning (a crash, a spot reclaim past the notice) is handled by
  kib's controllers as Kubernetes' are: NotReady and tainted `unreachable` after 40 s, its
  pods evicted after 5 minutes. Its Node object stays: delete it with
  `kubectl delete node NAME` (kib's pod garbage collector then removes what was left on it).
  On Azure, also delete its route in the `<name>-pods` route table.

## Security model

- **The API is closed by default**: nothing reaches 6443 from outside until you list
  addresses in `api_allowed_cidrs`. Even then it takes TLS (the cluster's own CA) and a
  credential: kib refuses to listen beyond loopback without both.
- **One bearer token** has full rights (kib's `--token-file`): kubectl uses it, and the servers
  hold it. No node does.
- **Nodes join with a join key** (`docs/join-keys.md`), which only lets a machine become a node.
  Each node then has its own certificate, limited as Kubernetes' Node authorizer does: a node
  broken into gives the pods it runs and their Secrets, not the other nodes' nor the cluster.
  It can still read the join key in the secret store, so add a node, on which pods would be put:
  the group's identity is what lets a machine in. To change the key: `kib token create` with
  `--ttl 0` on a server, its value in place of the secret `join-key`, `kib token revoke` the old one.
- **Secrets are made on the VM** and never pass through Terraform or Pulumi: their state
  holds only the empty secret containers. The CA's key and the service-account key are
  readable by the servers' identity only, and so is the administrator's token; nodes can read
  the CA certificate and the join key.
- **Why not custom data / user data?** Putting the join key and CA in the nodes' user data
  would save the secret store, but user data is readable by anyone who can describe the
  VM or scale set (`ec2:DescribeInstanceAttribute`, Azure's VM model, GCE metadata), sits in
  the IaC state and plan output, and on Azure and GCP is served by the metadata service to
  every process on the VM for its whole life. The secret store gives one place to rotate,
  per-secret access, and an audit log.
- **Pods do not reach the metadata service** (`kib-metadata-block`: an iptables rule drops
  traffic from the pod network to 169.254.169.254; on AWS, IMDSv2 with a hop limit of 1 too),
  so a pod cannot take the VM's identity and read the secrets. Pods on the host network can.
- **Node identities can change cloud networking a little**: on AWS, the source/destination
  check of the cluster's own instances (scoped by tag); on Azure, routes of the cluster's
  route table (Network Contributor on that table alone). A node broken into could misroute
  pod traffic within the cluster.
- **SSH**: closed unless `ssh_allowed_cidrs` (AWS, GCP) is set; Azure VMs have no public
  address (use Azure Bastion or the serial console).

## Limits

- **The repository is private for now**: `https://github.com/pszymkowiak/kib/releases`
  answers 404 without credentials, so set `kib_download_url` to a mirror of the release's
  `kib-VERSION-linux-amd64.tar.gz` and `SHA256SUMS` (an S3 or GCS bucket, a storage
  account) until it is public. Without `kib_sha256`, the checksum comes from the same place
  as the tarball: it catches a broken download, not a tampered mirror.
- **x86_64 only** (the release has no arm64 tarball yet): no Graviton, Ampere or Axion.
- **A control-plane VM is a pet**: its disk holds its copy of the state, so the examples
  never replace a server on a change of image or boot script (`ignore_changes`). With 3 or
  5 servers, one lost for good leaves the others serving; kib's self-repair
  (`--control-plane-size`) promotes a labelled node in its place, but it is not turned on
  here, since group nodes come and go. Replacing a lost member by hand is in `docs/ha.md`.
  With 1 server, its disk is the cluster: back it up (snapshots).
- **AWS: one subnet, one availability zone** for the pod routing above. Spreading nodes
  over zones needs route table entries per node or a CNI with encapsulation.
- **Azure: routes are written by the nodes** (up to 400 per route table, so 400 nodes).
  Outbound traffic goes through the load balancer's single address (1024 ports per VM:
  about 60 VMs).
- **GCP: kib's own host route** to each node may fail on a VM whose address is a /32 (GCE's
  default); the VPC routes the alias ranges regardless.
- **No cloud integration**: no LoadBalancer Services (use a NodePort behind your own load
  balancer, or an ingress on host ports), no cloud disks for PersistentVolumes (install the
  cloud's CSI driver yourself), no cluster autoscaler.

## What was checked

Offline only (no cloud account was used):

- `terraform fmt -check` and `terraform init -backend=false && terraform validate` for each
  cloud, in `hashicorp/terraform`;
- `npm install` and `npx tsc --noEmit` for each Pulumi program, in `node:22`;
- shellcheck of the boot scripts as the clouds get them (variables, `lib.sh`, the role) and
  of the scripts they write (`kib-drain`, `kib-route`, ...);
- `deploy/test.sh`: the boot scripts run as written in four Ubuntu 24.04 containers booted
  by systemd, the secret store a shared directory (`KIB_CLOUD=local`): server 1 makes the
  secrets, the others take them, three servers elect a Raft leader, a node joins with the join
  key, is refused every Secret and the other Nodes by each server, and runs a pod, and
  `kib-drain` evicts the pod and deletes the Node.

Not checked: anything that talks to a cloud (the secret stores' and metadata services'
calls, IAM, the load balancers, the pod routing per cloud, the termination hooks).
