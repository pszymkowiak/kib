<!-- What the next release says. Each pull request to dev adds its lines here, for someone who
     runs kib: what changes for them, and first what they must know before updating. The release
     takes them as its notes, and the file starts over (.github/workflows/cd.yml). -->

**Read this first**

- **A namespace's Pod Security labels now hold** (`pod-security.kubernetes.io/enforce`, `warn`, `audit`, and their `-version`), with kib's own API server. They were kept and applied by nothing. In a namespace with `enforce: baseline` or `restricted`, a pod that asks for more is refused, whether you or a Deployment makes it. Those already there keep running, but are refused once they have to be made again. A label with another value than the three levels holds as `restricted`, as in Kubernetes.
  - Which namespaces have one: `kubectl get ns -L pod-security.kubernetes.io/enforce`.
  - Which pods there break it, once kib is updated: `kubectl label --dry-run=server --overwrite ns NAME pod-security.kubernetes.io/enforce-version=v1.37` names them and changes nothing.
- **Settings of a pod that kib took and ignored now hold.** If a pod of yours has one of them, it changes at its next start:
  - The pod's own limits (`spec.resources`, for all its containers together): a pod that went past them is now slowed down (cpu) or has a container killed (memory), as under Kubernetes.
  - A pod that asks for a device by a ResourceClaim ran without it. It now waits, and says why: kib does not allocate them. Ask for the device in the container's resources (`nvidia.com/gpu: 1`).
  - `procMount: Unmasked` without `hostUsers: false` is refused, as Kubernetes refuses it.
- **NetworkPolicies hold on kib's own network.** kib kept them and applied nothing. If your cluster has some (a Helm chart often brings its own), they take effect as each node updates: look at them before (`kubectl get networkpolicy -A`), and delete those you do not want. Nodes that use a CNI plugin (`--cni-conf-dir`) are not concerned.
- **A pod's requests count its sidecars, its init containers and the overhead of its RuntimeClass**, for the scheduler and the quotas. kib counted its main containers only and could put more on a node than it holds; a pod that just fitted may now wait.
- **Your admission webhooks and policies are called in more cases**, the same as in Kubernetes. Mutating webhooks are now called for a delete. Webhooks and policies are now called for the eviction of a pod (`kubectl drain`) and for its binding. If one of yours has rules for these (`DELETE`, `pods/eviction`, `pods/binding`, `*/*`) with `failurePolicy: Fail`, they are refused while it does not answer.

**New**

- **NetworkPolicy**, on kib's own pod network: ingress and egress, by pods, namespaces and address blocks, ports by number, name or range, TCP, UDP and SCTP. Kubernetes' own 51 tests of it pass. A cluster without a policy works as before; in one that has some, the kernel does the Services instead of kib's proxy. A node that cannot apply them says why in its log, and `kubectl` warns when you write one. [What it does not do](https://github.com/pszymkowiak/kib/blob/main/docs/limits.md).

**Lighter**

- **A node's agent holds a third to a half less memory**, and spends a third less CPU when nothing happens. On a node of 44 pods, some with several containers or a sidecar, 60 Services and a cron job a minute: 21 MiB instead of 35. Each container that ran beside another kept a thread and its memory; and a probe that runs a command made the agent copy itself each time.
- A pod with hundreds of thousands of files (CI runners, docker's data) is counted again every half hour, no longer every few minutes, as long as it writes next to nothing. On a node with two such runners those counts were most of the agent's CPU.
- The API server does less for what a cluster does most. Against 0.5.72, with 10,000 pods: a pod's status change takes 35 % less CPU and a creation 24 % less, a list by label answers a third more requests, and the server holds 5 to 10 % less memory after such a load. A plain read or a full list costs what it did.
- The controllers take 13 to 40 % fewer instructions to make, update and delete thousands of pods, the most with a Service in front. They no longer hold up other requests meanwhile: the slowest answer during the creation of 5,000 pods takes 29 ms instead of 78.

**Right**

- **Pods start again on machines whose own interface is called `eth0`, with a Linux older than 6.15.** From 0.5.69 to 0.5.72, on kib's own network, they stayed at `ContainerCreating` there: "network: the interface: File exists". Many cloud machines are such, and so are the nodes of `kib cluster create --docker` on Debian 12 and 13 or Ubuntu 24.04. Nodes that use a CNI plugin were not concerned.
- **A webhook that changed a running pod no longer takes it out of service.** When a mutating webhook changed anything in an update of a pod, a Deployment, a StatefulSet or a DaemonSet, its status was lost: annotating a running pod left it `Pending`, without an address and out of its Service. If you have a mutating webhook with rules for `UPDATE`, update kib.
- What a mutating webhook or policy changes in an update of a Service, or in a scale, is kept; it was dropped. For a scale, webhooks and policies now receive the `Scale`, as in Kubernetes, and no longer the whole Deployment: check those of yours that match `deployments/scale`.
- What a policy refuses is no longer sent to the validating webhooks: they are asked last.
- `kubectl apply --server-side` makes a HorizontalPodAutoscaler of `autoscaling/v1` and an Event of `events.k8s.io/v1`; it answered "not found".
- Objects of a CRD deleted together by a field, in another version than the stored one, go through admission; they went through none.
- A pod with `runAsNonRoot: true` and `runAsUser: -1` ran as root. User and group numbers outside 0 to 2147483647 are now refused, as Kubernetes refuses them.
- A workload whose pods are refused (by a level, by a quota) says so with a `FailedCreate` event: only the server's log did, and a Deployment's status. A DaemonSet, a StatefulSet and a Job now also try again by themselves: once the cause is gone, their pods start.
- A dry run (`--dry-run=server`, `kubectl diff --server-side`) goes through all the real write goes through, and says what it would say:
  - Admission webhooks are told it is a dry run. They were told it was a real write, and one with effects elsewhere could act on it. A webhook that does not say it has none (`sideEffects: None` or `NoneOnDryRun`) is not called: the dry run is refused, as in Kubernetes.
  - An update or a patch goes through webhooks and admission policies; it went through neither.
  - `kubectl apply --server-side --dry-run=server` of an object that is not there yet works; it answered "not found".
  - A new object whose name is taken, whose namespace is missing or that a quota refuses is refused; the answer was that it could be made.
  - A dry run of a pod's binding no longer puts the pod on the node.
- With several control planes, the API server's warnings reach you whichever one you ask. Only the leader gave them.
- `hostnameOverride`, `setHostnameAsFQDN`, `procMount: Unmasked` and environment variables read from a file (`fileKeyRef`) do what they say. They were taken without a word and did nothing.
- A pod's service class (`Guaranteed`, `Burstable`, `BestEffort`) is worked out as Kubernetes does, init containers included.
- An autoscaler on cpu or memory works with pods that say their requests as a whole.
- A server that loses its power within seconds of its first start starts again. Its signing key could be left empty, and it then refused to start; such an empty key is made anew.
- A pod whose containers ask for 100m and 50m of cpu counts for 150m. It counted for 151m, and did not fit on a node with exactly that left.
- A node says which images it has (`status.images` of the Node), as under Kubernetes: the 50 largest, with their names and sizes. kib gave no list, and a node taken over from kubelet kept showing the one kubelet had left. A cluster's kube-scheduler can prefer again a node that already has a pod's image, and tools that read this list see the truth. The images a node already has appear within a minute or two of the update, those no pod uses at their next use.
