<!-- What the next release says. Each pull request to dev adds its lines here, for someone who
     runs kib: what changes for them, and first what they must know before updating. The release
     takes them as its notes, and the file starts over (.github/workflows/cd.yml). -->

**Read this first**

- **Settings of a pod that kib took and ignored now hold.** If a pod of yours has one of them, it changes at its next start:
  - The pod's own limits (`spec.resources`, for all its containers together): a pod that went past them is now slowed down (cpu) or has a container killed (memory), as under Kubernetes.
  - A pod that asks for a device by a ResourceClaim ran without it. It now waits, and says why: kib does not allocate them. Ask for the device in the container's resources (`nvidia.com/gpu: 1`).
  - `procMount: Unmasked` without `hostUsers: false` is refused, as Kubernetes refuses it.
- **NetworkPolicies hold on kib's own network.** kib kept them and applied nothing. If your cluster has some (a Helm chart often brings its own), they take effect as each node updates: look at them before (`kubectl get networkpolicy -A`), and delete those you do not want. Nodes that use a CNI plugin (`--cni-conf-dir`) are not concerned.
- **A pod's requests count its sidecars, its init containers and the overhead of its RuntimeClass**, for the scheduler and the quotas. kib counted its main containers only and could put more on a node than it holds; a pod that just fitted may now wait.

**New**

- **NetworkPolicy**, on kib's own pod network: ingress and egress, by pods, namespaces and address blocks, ports by number, name or range, TCP, UDP and SCTP. Kubernetes' own 51 tests of it pass. A node with no policy for its pods has no rule and works as before; on one that has some, the kernel does the Services instead of kib's proxy. A node that cannot apply them says why in its log, and `kubectl` warns when you write one. [What it does not do](https://github.com/pszymkowiak/kib/blob/main/docs/limits.md).

**Right**

- `hostnameOverride`, `setHostnameAsFQDN`, `procMount: Unmasked` and environment variables read from a file (`fileKeyRef`) do what they say. They were taken without a word and did nothing.
- kib says what it does not apply: labelling a namespace for Pod Security (`pod-security.kubernetes.io/enforce`) answers with a warning. The label was kept in silence, and holds nothing back. [What kib lacks](https://github.com/pszymkowiak/kib/blob/main/docs/limits.md).
- A pod's service class (`Guaranteed`, `Burstable`, `BestEffort`) is worked out as Kubernetes does, init containers included.
- An autoscaler on cpu or memory works with pods that say their requests as a whole.
- A node says which images it has (`status.images` of the Node), as under Kubernetes: the 50 largest, with their names and sizes. kib gave no list, and a node taken over from kubelet kept showing the one kubelet had left. A cluster's kube-scheduler can prefer again a node that already has a pod's image, and tools that read this list see the truth. The images a node already has appear within a minute or two of the update, those no pod uses at their next use.
