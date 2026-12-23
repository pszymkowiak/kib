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
  test-one-vm.sh         the same for one VM that grows and comes back to one
  test-group-size.py     how many VMs the server asks Google Cloud for
  terraform/{aws,azure,gcp}
  pulumi/{aws,azure,gcp}
  examples/azure-one-vm  Terraform, ready to apply: one VM and a scale set of 0 to 4
  examples/gcp-one-vm    the same on Google Cloud
```

> **These examples create billable resources.** Those of Azure and Google Cloud in Terraform were
> applied, grown and shrunk on real accounts ([What was checked](#what-was-checked)). The others
> were not: AWS's Terraform is validated, the Pulumi programs type-checked, and the boot scripts,
> common to all, run end to end in containers. Try them in a sandbox account first.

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
On Azure and Google Cloud, `server_runs_pods = true` leaves the taint out ([From one
VM](#from-one-vm-azure-google-cloud)).

### The pod network on each cloud

kib's own pod network gives each node a /24 of `10.90.0.0/16` and routes it to the node's
address. Cloud networks route by destination, so each cloud needs one more step, done here:

| | How a node's pod range reaches it |
|---|---|
| AWS | All instances in one subnet; each turns off its own source/destination check at boot (`ec2:ModifyInstanceAttribute`, limited by tag to the cluster's instances). |
| Azure | NICs with IP forwarding; each VM adds `pod range → its address` to the subnet's route table at boot (`kib-route`, ARM REST with its managed identity); a server removes it once the VM is gone (`kib-azure-nodes`). |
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

### From one VM (Azure, Google Cloud)

A cluster can be one VM that runs everything, and the cloud adds up to four more when there is
more to do, then takes them away. Ready to apply:

```sh
cd deploy/examples/azure-one-vm           # or gcp-one-vm
cat > terraform.tfvars << 'EOF'
api_allowed_cidrs = ["203.0.113.4/32"]    # where your kubectl is
ssh_public_key    = "ssh-ed25519 AAAA..." # azure
# project         = "my-project"          # gcp
EOF
terraform init && terraform apply
eval "$(terraform output -raw kubeconfig_command)"
```

It is `terraform/azure` (or `gcp`) with `servers = 1`, `server_runs_pods = true`,
`nodes_min = 0`.

A group without a VM has no CPU to measure, so something else has to bring the first one:

| | Azure | Google Cloud |
|---|---|---|
| **Up** | the server's CPU above `cpu_target` for 5 minutes brings the first node; the group's CPU the next ones, one at a time | the server counts every minute how many VMs are needed (`kib-gcp-size`) and writes it to Cloud Monitoring, which the group's autoscaler follows |
| Counts | CPU | CPU, memory, and the pods' requests: a pod without a place brings a VM |
| **Down** | one node when both the server's and the group's CPU have been under half of `cpu_target` for 10 minutes | when fewer are needed, after Google's own 10 minutes |
| A node that goes | gets no notice (below): its pods come back elsewhere within seconds (`kib-azure-nodes`) | is shut down, and drained first (`kib-drain`) |

(Azure takes such a metric from an application too, but as a preview that will not become
generally available.)

- **Pods already running stay where they are.** A new node takes new pods: a
  HorizontalPodAutoscaler (with metrics-server) makes them as the load grows. Run two copies of
  what must not stop.
- **On Azure a pod that waits for a place brings no VM**, neither for its memory nor for the CPU it
  requests, as long as the CPU in use is low: it stays Pending until you raise the group's size.
  Keep requests near what the pods use.
- **The load balancer serves the Kubernetes API**, and the VMs' way out on Azure: no port is open
  for your applications. A public site needs a rule and a firewall opening for 80 and 443.
- **Sizes that share a CPU** (Standard_B; e2-micro, e2-small, e2-medium) are held back once they
  have worked for a while: a Standard_B1ms at 20% of its CPU, an e2-small at a quarter of its two.
  They would read as idle when they are busiest. So on Azure the credits count too (none left adds
  a node, and none goes before there are some again), and on Google Cloud the server counts what
  the type sustains, not the two CPUs it shows.
- **The server is not replaced**: when it is down nothing is scheduled or repaired, and its disk
  is the cluster. It also holds the CA's key and the cluster's token, beside your applications:
  run only what you trust with the cluster, set memory limits, back the disk up.
- On Google Cloud the autoscaler shows `CUSTOM_METRIC_INVALID` at first, until some time after the
  server's first value, a minute after its boot; it follows the metric all the same.
- On Google Cloud the server's identity may write metrics in the project
  (`roles/monitoring.metricWriter`), and the Cloud Monitoring API has to be enabled.

### Variables

| Variable | Default | |
|---|---|---|
| `region` / `location` | eu-west-1, westeurope, europe-west1 | |
| `name` | kib | prefix of every resource; on Azure 2 to 12 letters and digits |
| `kib_version` | 0.5.68 | the GitHub release installed |
| `telemetry` | on | `off`: kib sends no usage statistics ([TELEMETRY.md](../TELEMETRY.md)) |
| `kib_sha256` | empty | the tarball's SHA-256; empty: checked against the release's `SHA256SUMS` |
| `kib_download_url` | empty | a mirror of the release's files; empty: GitHub (see Limits) |
| `servers` | 1 | 1, 3 or 5 |
| `server_type`, `node_type` (`_size` on Azure) | t3.medium, Standard_B2s, e2-medium | |
| `nodes_min`, `nodes_max`, `nodes_desired` | 1, 5, 2 | |
| `server_runs_pods` | false | Azure, Google Cloud: the servers run applications too; needed, with 1 server, for `nodes_min = 0` |
| `cpu_target` | 60 | the group's average CPU the scaling policy aims at |
| `ssh_public_key` | empty (required on Azure) | |
| `ssh_allowed_cidrs` | none | AWS and GCP; Azure VMs have no public address |
| `api_allowed_cidrs` | none | who reaches the API through the load balancer |
| `pod_network` | 10.90 | pods get `10.90.N.0/24` per node |

## Scaling, and what happens on scale-in

**kib has no cluster autoscaler** integration (no cloud provider, no `providerID`, nothing
that watches pending pods). The groups scale on their own CPU metric: AWS target tracking
on `ASGAverageCPUUtilization`, an Azure autoscale setting on `Percentage CPU` (one more
above the target for 5 minutes, one fewer under half of it for 10; a new, idle group loses a
machine within a minute, down to `nodes_min`), a GCP autoscaler with a
CPU utilization target. A pod that does not fit stays Pending until CPU load adds a node, or
until you raise the group's size. HorizontalPodAutoscalers work inside the cluster as usual.

A **node that joins** registers its Node and takes pods at once.

A **node that leaves** (scale-in, instance refresh) drains itself on AWS and Google Cloud, as
kib does not notice a VM is gone by itself. **On Azure it does not**: see below.

- `kib-drain` cordons the Node, evicts its pods through the eviction API (PodDisruptionBudgets
  apply; DaemonSet pods and static pods stay), waits up to 90 s (60 s on GCP) for them to
  stop, freezes the agent (it would register the Node again) and deletes the Node. Pods of
  Deployments, ReplicaSets and StatefulSets come back on other nodes; bare pods are gone.
- It runs from the cloud's warning: on AWS a termination lifecycle hook holds the instance
  up to 5 minutes, `kib-lifecycle` sees `Terminated` in the instance metadata, drains, then
  completes the hook; on Google Cloud the MIG shuts the VM down (about 90 s), and
  `kib-drain.service` drains on the way down. The same unit drains on any clean shutdown or
  reboot (the Node registers again at boot).
- A node lost **without** warning (a crash, a spot reclaim past the notice) is handled by
  kib's controllers as Kubernetes' are: NotReady and tainted `unreachable` after 40 s, its
  pods evicted after 5 minutes. Its Node object stays: delete it with
  `kubectl delete node NAME` (kib's pod garbage collector then removes what was left on it).
  On Azure `kib-azure-nodes` does it, below.
- **A new VM under the name of a lost one** (a repaired VM of a Google Cloud group keeps its name;
  AWS names instances after addresses, which it gives again) is let in once nothing has been heard of
  that node for 5 minutes, or as soon as its Node is deleted: the group's join key replaces lost nodes
  ([join-keys.md](../docs/join-keys.md)). Until then it is refused, and asks again every minute.
- **On Azure, a VM of the scale set goes at once.** The termination notification is asked for,
  and `kib-azure-events` drains on it, but in the tests of 2026-12-23 no Terminate event came:
  not on a change of capacity, nor on the deletion of a chosen instance, nor from the rule on
  CPU. Four VMs followed to their end while that rule removed them got neither the event nor a
  clean shutdown, on which `kib-drain` runs too. The VMs do hear from Azure: a restart asked for
  one of them was announced to it after 35 s, 15 minutes ahead, and once accepted came as a
  clean shutdown, drained in 11 s. Both stay in place, should they come. So every server looks
  at the group's VMs every 10 s (`kib-azure-nodes`) and, as a cloud controller does, deletes the
  Node and the route of a VM that no longer exists: its pods are replaced within seconds instead
  of after 5 minutes. To take a VM away without its pods being cut, drain it first:
  `kubectl drain NODE --ignore-daemonsets`, then `az vmss delete-instances -g NAME -n
  NAME-nodes --instance-ids VM` (the VM is the Node's label `kib.io/azure-vm`).

## Security model

- **The API is closed by default**: nothing reaches 6443 from outside until you list
  addresses in `api_allowed_cidrs`. Even then it takes TLS (the cluster's own CA) and a
  credential: kib refuses to listen beyond loopback without both.
- **One bearer token** has full rights (kib's `--token-file`): kubectl uses it, and the servers
  hold it. No node of the group does. With `server_runs_pods`, applications run on the server beside
  it and the CA's key: a pod that breaks out of its container there has the cluster, whatever the
  join keys. Run only what you trust so, or keep servers and applications apart (the default).
- **Nodes join with a join key** (`docs/join-keys.md`), which only lets a machine become a node.
  Each node then has its own certificate, limited as Kubernetes' Node authorizer does: a node
  broken into gives the pods it runs and their Secrets, not the other nodes' nor the cluster.
  It can still read the join key in the secret store, so add a node, on which pods would be put:
  the group's identity is what lets a machine in. The key does not expire, as a group may be empty
  for weeks before its first VM. To change it: `kib token create --ttl 0 --replace-lost` on a
  server, its value in place of the secret `join-key`, `kib token revoke` the old one.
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
  pod traffic within the cluster. Azure's servers also read the resource group (Reader), to see
  which VMs exist; that gives them no secret of a vault.
- **SSH**: closed unless `ssh_allowed_cidrs` (AWS, GCP) is set; Azure VMs have no public
  address (use Azure Bastion or the serial console).

## Limits

- **x86_64 VMs only**: the boot scripts install the amd64 release (kib has an arm64 one).
- **A control-plane VM is a pet**: its disk holds its copy of the state, so the examples
  never replace a server on a change of image or boot script (`ignore_changes`). With 3 or
  5 servers, one lost for good leaves the others serving; kib's self-repair
  (`--control-plane-size`) promotes a labelled node in its place, but it is not turned on
  here, since group nodes come and go. Replacing a lost member by hand is in `docs/ha.md`.
  With 1 server, its disk is the cluster: back it up (snapshots).
- **The servers' disks are small** (30 GB): a write is confirmed once it is on disk, and a leader
  that waits for its disk sends no heartbeat. On Azure, one of three such disks took up to 572 ms
  for a write (5 ms as a rule), and the leader was lost once in some 50 minutes of tests, replaced
  at once. Give servers that write a lot a larger, faster disk.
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

Without a cloud account:

- `terraform fmt -check` and `terraform init -backend=false && terraform validate` for each
  cloud, in `hashicorp/terraform`;
- `npm install` and `npx tsc --noEmit` for each Pulumi program, in `node:22`;
- shellcheck of the boot scripts as the clouds get them (variables, `lib.sh`, the role) and
  of the scripts they write (`kib-drain`, `kib-route`, ...);
- `deploy/test.sh`: the boot scripts run as written in Ubuntu 24.04 containers booted by
  systemd, the secret store a shared directory (`KIB_CLOUD=local`). Server 1 makes the
  secrets, the others take them, three servers elect a Raft leader, a node joins with the join
  key, is refused every Secret and the other Nodes by each server, and runs a pod, and
  `kib-drain` evicts the pod and deletes the Node. On 2026-12-23 with kib 0.5.67, twice, before
  nodes had certificates of their own:
  - **the group grows** by 3 machines at once with one of the three servers stopped (the Raft
    leader, the second time): 3 Ready 7 and 10 s after their boot scripts started (Ubuntu's
    packages already in the image), 9 pods spread 3 each;
  - **the group shrinks** to 1, two machines drained together under a budget of one pod
    missing: done in 18 and 28 s, never fewer than 8 of the 9 pods available;
  - **nobody joins without the cluster's key**: each of the three servers refuses a machine
    with no key, with a wrong one, or with a Raft certificate of its own making.

From one VM, without a cloud account either (2026-12-23, kib 0.5.67):

- `deploy/test-one-vm.sh`, as on Azure: one server with 4 pods, four machines more, 20 pods 4 per
  machine; then the four vanish one by one without notice, and the 20 pods are available again
  after 2 to 11 s each time, the last on the server alone. While the pretended Azure fails, no
  Node is deleted;
- the same script, as on Google Cloud: three pods that ask for 60% of a machine each, the server
  says two machines more are needed, and all three run on them; one left, it says none, and the
  machines are shut down: drained, never under 11 of 12 pods available;
- `deploy/test-group-size.py`: 24 cases of what the server asks Google Cloud for;
- `terraform test` in `terraform/azure` and `terraform/gcp` (Terraform 1.7 or later): the rules
  made, with a pretended cloud.

From one VM on Google Cloud (2026-12-23, `terraform/gcp`, kib 0.5.67, europe-west1, all
e2-standard-2), with nothing done by hand but the load:

- **made** in a minute and a half: one VM, 4 pods on it, and a group that stays at 0;
- **up**: the same ten pods as on Azure (below). Google asks for three VMs after 57 s and for the
  fourth 27 s later; the first is Ready 2 minutes after the load, all five, with the ten pods
  running, after 2 min 34 s (2 min 53 s on a second cluster, loaded as soon as it was made);
- **down**: the load off, Google waits its 10 minutes, then takes the four away within 3. Each
  is told, drains its pods and is gone: one VM again after 14 minutes, never under 19 of the
  application's 20 pods, and no request failed.

Found there and corrected, on a first cluster: the guest agent kept the pods' addresses for
the host, a Node had its VM's whole name, zone and project included, and the metric, made
again by the server's last write, outlived `terraform destroy`. Found and not corrected yet:
the four pods of 850m that the server took at once, where two fit; that is kib's scheduler,
not these files.

The same on the small type of `examples/gcp-one-vm`, e2-small (2 GiB, half a CPU sustained):

- **made** as fast; with the control plane and 4 pods, 1,460 of its 1,959 MiB are left, and the
  kib process holds 34 MiB;
- **the CPU it shares is counted as it is**: two pods that keep it busy and ask for nothing get
  0.49 CPU of the 2 it shows, which reads as 25%. The server asked for a VM all the same: Ready
  2 min 31 s after the load;
- **up**: from there, the ten pods of 850m on five VMs after 2 min 16 s; from one VM, 2 min 51 s;
- **down**: one VM again after 13 minutes, 20 of 20 pods at every reading, and no request failed.

Found there and corrected: the server counted the memory of each VM's own system as work for
the others, which on 2 GiB kept VMs for nothing (25 minutes to be one again), and might have kept
one for ever on 1 GiB.

From one VM on Azure (2026-12-23, `terraform/azure`, kib 0.5.67, eastus, all Standard_D2as_v6),
with nothing done by hand but the load:

- **made** in 5 minutes: one VM, 4 pods on it, and a group that stays at 0;
- **up**: ten pods that keep a CPU busy each, for 2 CPUs a VM. The first node is asked for after
  6 minutes, by the server's CPU, then one every 5 and a half minutes, each Ready in under a
  minute: five VMs and all ten pods running after 23 minutes;
- **down**: the load off, a node goes after 10 minutes, then one every 10 and a half: one VM
  again, with the 20 pods of the application, after 42 minutes. 6 requests failed, of two a
  second.

The same on the small size of `examples/azure-one-vm`, Standard_B1ms (2 GiB, 20% of a CPU
sustained, 30 credits at first):

- **made** in 6 minutes; with the control plane and 4 pods, 1,374 of its 1,893 MiB are left, and
  the kib process holds 34 MiB (77 MiB two hours later, four nodes come and gone and 20 pods);
- **up**: five pods that keep a CPU busy each. The first node is asked for after 6 min 20 s, five
  VMs after 24 min 29 s;
- **out of credits**: the server, kept busy, had none left after 42 minutes. Its CPU then reads
  19.6%, as busy as before: the CPU alone would have called it idle. No node went;
- **down**: the first node goes 18 minutes after the load, once the server has credits again, then
  one every 10 and a half: one VM after 49 minutes, 20 of 20 pods at every reading. 4 requests
  failed, one for each VM that Azure deleted;
- **the credits alone**: with the CPU rule out of the way (95%) and the server kept at 80%, its
  credits ran out after 18 minutes; its CPU then read 19.3%, and a node was asked for 2 minutes
  later.

On Azure (2026-12-23, `terraform/azure`, kib 0.5.67, eastus; 3 servers and 1 to 10 nodes, all
Standard_D2as_v6), on a cluster made from nothing with these files:

- **made** in 5 and a half to 6 minutes (three times), most of them Azure's; the three servers
  elect a leader, the first node joins, the secrets go through the vaults, `kubeconfig.sh` and
  the load balancer work;
- **1 to 10 nodes**: all Ready 66 s after `az vmss scale`, each with its route; 40 pods, 4 per
  node, all answering from another machine;
- **10 to 2 nodes at once**, without notice: 17 s later the 8 Nodes and their routes are gone
  and the 40 pods are available again; 4 requests failed of those sent twice a second;
- **the group's own rule on CPU**: under load, one node more asked for after 4 min 39 s and
  Ready 51 s later; the load off, one fewer after 9 min 30 s. It took the older node, which held
  all 40 pods: none for a few seconds, 40 again 12 s later, 4 requests failed. Run at least two
  nodes (`nodes_min = 2`) and spread what must not stop.

Found there and corrected, which containers had not shown: Azure gives the VMs capitals and a
Node's name has none, it refuses (429) routes written at the same time, and it deletes VMs
without the notice asked for.

Not checked: AWS itself (its secret store, IAM, load balancer, pod routing and termination hook),
three servers and a group on its CPU on Google Cloud, and the Pulumi programs beyond their types.
