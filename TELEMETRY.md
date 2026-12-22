# Telemetry

kib sends an anonymous usage report once a day. It tells us which versions,
systems and features are in use, how big clusters get and what fails most,
so that work goes where it matters. It is **on by default** and off with one
command, `kib telemetry off`. The rule it follows: **usage, never content**. Nothing a user named,
wrote or runs is sent: every name and value in a report comes from a fixed list
in kib's source ([src/telemetry.rs](src/telemetry.rs)), and anything else is
dropped or sent as `other`.

## In short

| In the report | Never in it |
|---|---|
| kib's version, its role, how it was installed and started | your name, account, e-mail, organization |
| the system: distribution and version, kernel, init, libc, swap, cgroups, security modules | the machine's name, serial numbers, machine id, exact models |
| the machine's kind: virtual, server, laptop, board; CPU threads, memory and disk in ranges; GPU vendor; the kind of link and its speed | IP and MAC addresses, interface names, domains, the time zone, the language, the country |
| the cluster's size in ranges, the kinds of objects and features in use | names of objects, namespaces, nodes, users, labels' values |
| well-known public projects and images, from a list (`cert-manager`, `nginx`) | private images, registries and CRDs: only counted |
| counts of requests, starts, restarts and errors; durations | logs, error messages, secrets, environment variables, file paths, any content |

`kib telemetry show` prints the report itself, before it goes. [Every field](#installation-and-system)
is below, with an example and what it is for.

## Turning it off

```sh
kib telemetry off         # your commands (kib apply, kib tui...) and your clusters (kib cluster create)
sudo kib telemetry off    # and kib's services on this machine, for all its users
```

It holds for good, and a kib already running stops too: it looks before each report.
`kib telemetry on` undoes it. An off wins wherever it is said:

- `telemetry: off` in kib's configuration (`/etc/kib/kib.toon`, `/etc/kib/node.toon`, or the
  file given to `--config`): what the command writes for the services; the packaged files
  carry the line, commented out
- `~/.local/state/kib/telemetry`, holding `off`: what it writes for you; and
  `/etc/kib/telemetry` in the containers of your clusters
- `--telemetry off` on the command line
- `DO_NOT_TRACK=1` or `KIB_TELEMETRY=0` in kib's environment

To have it off before kib first starts: `KIB_TELEMETRY=off` or `DO_NOT_TRACK=1` in the
environment of `install.sh`, or the command, between installing a package and starting it.

`kib telemetry show` prints whether it is on and the exact JSON a report would
carry now, counters so far included (a running daemon refreshes it every 5
minutes; `--dir DIR` for a state directory other than kib's).

## What is sent, and when

One HTTPS POST a day per kib process role on a host (server, node, serve, or the
`kib` commands), plus one at the first start, after a notice in the log saying
what is sent, where, and how to turn it off. A report that fails is not retried
before the next day; it never blocks kib (a thread of its own, 5 s timeout) and
failures are only logged at debug level. A server also sends one
`kib_milestone` event the first time its cluster reaches each milestone (see
[Milestones](#milestones)).

The event is `kib_install` the first time and `kib_heartbeat` after. A report
stays small whatever the cluster (under 32 KB by construction; a test fills
every list and checks it, about 15 KB). The rule every field follows: it is a
count, a range, a boolean, a duration percentile, a name from a fixed list in
[src/telemetry.rs](src/telemetry.rs), or a name of a well-known public project
or image from a hand-written list there; anything else is `other`.

Ranges are `0`, `1-10`, `11-100`, `101-1000`, ... Shares (`*_percent`) are
of the pods looked at, rounded to 10; `1` means some, under 5%.

### Installation and system

| Field | Example | Why |
|---|---|---|
| `distinct_id` | a random id made at the first start, kept in `<dir>/telemetry-id`; delete the file for a new one | to count installations, not people |
| `kib_version` | `0.5.39` | which versions run, when to drop old ones |
| `role` | `server`, `node`, `serve` or `client` (the `kib` commands) | how kib is deployed |
| `os`, `arch` | `linux` or `macos`, `x86_64` or `aarch64` | which builds to ship |
| `os_id` | the distribution's id from `/etc/os-release` if well known (`debian`, `ubuntu`, ...), `macos`, else `other` | which distributions to test on |
| `os_version` | `13`, `24.04`: the major and minor numbers of `VERSION_ID`, for a well-known distribution only; macOS's | which releases to test on |
| `kernel` | `6.12` (major.minor only) | kernel features kib can rely on |
| `cpu_threads`, `memory` | `5-8`, `16-64GB`: ranges | the hardware kib runs on |
| `environment.virtualization` | `none` (bare metal), `kvm`, `vmware`, `microsoft` (Hyper-V), `xen`, `oracle` (VirtualBox), `amazon`, `google`, `parallels`, `vm_other`, `wsl`, `docker`, `podman`, `lxc`, `systemd-nspawn`, `kubernetes`, `container_other`: from `/run/systemd/container`, PID 1's `container=`, `/.dockerenv`, the kernel release and the DMI vendor strings (never sent) | where kib runs, which to test |
| `environment.cloud` | `aws`, `gcp`, `azure`, `hetzner`, `ovh`, `scaleway`, `digitalocean`, `linode`, `vultr`, `oracle`, `alibaba`, `exoscale`, `upcloud`, `openstack`, `qemu` (a QEMU machine of no known cloud: Proxmox, libvirt), `none`, `unknown`: matched in the DMI strings | which clouds matter |
| `environment.cgroup` | `v2`, `v1`, `none` | whether cgroup v1 still matters |
| `environment.filesystem` | the filesystem of kib's directory: `ext4` (also ext2/3), `xfs`, `btrfs`, `zfs`, `overlay`, `tmpfs`, `f2fs`, `nfs`, `9p`, `other` | storage behaviour to test |
| `environment.cpu_vendor` | `intel`, `amd`, `hygon`, `arm`, `apple`, `riscv`, `other` | builds and tuning |
| `environment.init` | `systemd`, `openrc`, `runit`, `s6`, `launchd`, `other` | which services to ship |
| `environment.libc` | `glibc`, `musl`, `none` (an image with neither) | which builds to ship |
| `environment.kernel_flavor` | whose kernel, by the words of its release: `generic` (Ubuntu's), `debian`, `rhel`, `fedora`, `arch`, `suse`, `amazon`, `cloud`, `azure`, `aws`, `gcp`, `oracle`, `kvm`, `virt`, `proxmox`, `raspberry_pi`, `tegra`, `wsl`, `rt`, `lowlatency`, `lts`, `hardened`, `zen`, `talos`, `flatcar`, `other` | which kernels to test |
| `environment.page_size_kb` | `4`, `16`, `64` | Arm kernels with large pages |
| `environment.swap` | `none`, `zram`, `disk` | memory behaviour |
| `environment.cgroup_controllers` | those of `cpu`, `cpuset`, `hugetlb`, `io`, `memory`, `pids` that are on | limits kib can set |
| `environment.security_modules` | those of `apparmor`, `bpf`, `landlock`, `selinux`, `smack`, `tomoyo` that are on | confinement to support |
| `environment.selinux` | `enforcing`, `permissive`, `off` | the same |
| `environment.install_method` | `deb`, `rpm`, `apk` (`/usr/bin/kib` and the package database knows kib), `brew`, `container`, `install_sh` (`/usr/local/bin/kib`), `binary` (anywhere else) | which packages to keep |
| `environment.launcher` | `cluster_create` (`KIB_CLUSTER_CREATED` is set in kib's environment, as `kib cluster create` is to set it), `systemd` (`INVOCATION_ID` is set), `container`, `shell` | how kib is started |
| `hardware.machine` | `virtual`, `server`, `desktop`, `laptop`, `mini_pc`, `board`, `embedded`, `mac`, `unknown`: by the chassis type | what people run kib on |
| `hardware.board` | a single-board computer's family: `raspberry_pi_5`, `raspberry_pi_4`, `raspberry_pi_3`, `raspberry_pi_other`, `orange_pi`, `banana_pi`, `nanopi`, `radxa`, `odroid`, `jetson`, `khadas`, `pine64`, `turing`, `visionfive`, `other`, `none` | which boards to test |
| `hardware.cpu_level` | `x86-64-v1` to `x86-64-v4`, `armv8.0`, `armv8.1+`, `unknown` | what a build may ask of the CPU |
| `hardware.numa_nodes` | `1`, `2`, `3-4`, ... | large machines |
| `hardware.disk` | the kind of disk under kib's directory: `nvme`, `ssd`, `hdd`, `sd_emmc`, `virtual`, `network`, `other`, `unknown` | the store's speed, wear |
| `hardware.disk_size`, `disk_used_percent` | `512GB-2TB` (a range), `40` (rounded to 10; `1` is under 5%) | room for images |
| `hardware.gpu_vendors` | `["nvidia"]`: of `nvidia`, `amd`, `intel`, `other` | device work |
| `hardware.network` | how the default route leaves: `ethernet`, `wifi`, `bond`, `bridge`, `vlan`, `tunnel`, `virtual`, `none` | networks to test |
| `hardware.link_speed` | `<1G`, `1G`, `2.5G`, `5G`, `10G`, `25G`, `40G+`, `unknown` | image pulls |
| `hardware.ip_families` | `ipv4`, `dual`, `ipv6`, `none`: never an address | IPv6 work |
| `process.rss` | kib's memory in a range (`50-100MB`) | kib's footprint |
| `process.cpu_percent` | `1.4`: kib's average CPU since it started | kib's cost |
| `process.uptime_hours` | `72` | stability |
| `period_hours` | `24`: hours since the last report | to read the counters |

### Features (per role)

| Field | Example | Why |
|---|---|---|
| `features.config_format` | `toon`, `yaml`, `toml`, `json` (by the `--config` file's extension), `flags` (no file) | which configuration formats matter |
| `features.ha_servers`, `features.tls` (server) | `3`, `true` | replicated control planes, TLS |
| `features.cni` (node) | the CNI plugin's type if well known (`calico`, `cilium`, `flannel`, ...), `other`, `kib` for kib's own network, `none` | which networks to test |
| `features.runtime` (node) | `crun 1.21`: the OCI runtime's name if well known (`crun`, `runc`, `youki`, `runsc`, `kata-runtime`, `kib-sim`) and major.minor, else `other` | runtime features kib can rely on |
| `features.static_pods`, `features.pods_here` (node) | `1-10` | static pods; pods on the node |
| `features.kib_memory_per_pod_mib` (node) | `3`: kib's memory over the node's pods, in MiB | kib's cost per pod |
| `features.device_plugins`, `cdi_runtime_handlers`, `userns_range`, `seccomp_default`, `service_proxy`, `simulated`, `kubeconfig_join` (node) | booleans | which features to keep, improve or drop |

### Cluster (server and serve: what the store holds, looked at every 5 minutes)

| Field | Example | Why |
|---|---|---|
| `cluster.nodes`, `namespaces`, `pods`, `pods_running`, `crds` | ranges | how big clusters get |
| `cluster.static_pods`, `pods_with_user_namespaces`, `pods_with_seccomp`, `pods_with_devices` | ranges | feature use |
| `cluster.store_objects`, `store_bytes` | `1001-10000`, `10-100MB` | the store's size |
| `cluster.csi_drivers` | `["driver.longhorn.io", "other"]`: by name only if a well-known public driver | which storage to test |
| `cluster.workloads.*` | `deployments`, `statefulsets`, `daemonsets`, `jobs`, `cronjobs`, `replicasets`, `replicationcontrollers`, `services`, `ingresses`, `ingressclasses`, `gateways`, `httproutes` (Gateway API's, when its CRDs are installed), `pvcs`, `pvs`, `storageclasses`, `hpas`, `pdbs`, `networkpolicies`, `configmaps`, `secrets`, `serviceaccounts`, `roles`, `clusterroles`, `rolebindings`, `clusterrolebindings`, `namespaces`, `priorityclasses`, `runtimeclasses`, `resourcequotas`, `limitranges`, `validatingwebhooks`, `mutatingwebhooks`, `validatingadmissionpolicies`, `resourceclaims`, `leases`, `apiservices`, `events`: each a range | which kinds and controllers matter |
| `cluster.services_by_type` | `ClusterIP`, `NodePort`, `LoadBalancer`, `ExternalName`, `headless`, `other`: ranges | service proxy work |
| `cluster.helm_releases` | a range: Secrets of type `helm.sh/release.v1` | how much Helm is used |
| `cluster.ecosystem.projects` | `["argo", "cert-manager"]`: the projects whose CRDs are installed, by the CRD's API group against a list of about 60 public projects (`cert-manager.io` is cert-manager, `argoproj.io` argo, `monitoring.coreos.com` prometheus-operator, `toolkit.fluxcd.io` flux, ...) | which projects to test with |
| `cluster.ecosystem.custom_crd_groups` | a range: the other API groups (never named) | how much is custom |
| `cluster.gpus` | `nvidia`, `amd`, `intel`: ranges of the GPUs nodes offer (`nvidia.com/gpu`, `amd.com/gpu`, `gpu.intel.com/*`) | device work |
| `cluster.node_runtimes` | `crun`, `runc`, `containerd`, `cri-o`, `docker`, `kib-sim`, `youki`, `other`: ranges of the nodes' container runtimes (kubelets joined to kib included) | mixed clusters |
| `cluster.node_architectures` | `amd64`, `arm64`, `arm`, `riscv64`, `other`: ranges of nodes | mixed clusters |
| `cluster.node_systems` | `{"debian": "1-10"}`: ranges of nodes by well-known distribution, else `other` | mixed clusters |
| `cluster.cpu_threads`, `cluster.memory` | `33-64`, `64-256GB`: the nodes' sum, in ranges | how big clusters get |
| `cluster.pods_looked_at` | a range: the pods the next fields come from (all, or at most 5000 spread over all) | to read them |
| `cluster.pod_features_percent.*` | shares of pods with: `liveness_probe`, `readiness_probe`, `startup_probe`, `requests`, `limits`, `run_as_non_root`, `privileged`, `capabilities_added`, `read_only_root_fs`, `host_network`, `host_pid`, `host_ipc`, `host_path`, `init_containers`, `native_sidecars`, `ephemeral_containers`, `node_affinity`, `pod_affinity`, `pod_anti_affinity`, `topology_spread`, `node_selector`, `tolerations` (but not-ready/unreachable, which every pod gets), `priority_class`, `runtime_class`, `user_namespaces`, `resource_claims`, `scheduling_gates`, `owned` (made by a controller) | which pod features to keep, improve or drop |
| `cluster.probe_types` | `http`, `tcp`, `exec`, `grpc`: ranges of probes | probe work |
| `cluster.volume_types` | `emptyDir`, `configMap`, `secret`, `persistentVolumeClaim`, `hostPath`, `csi`, `ephemeral`, `projected`, `image`, `downwardAPI`, `nfs`, `other`: ranges of volumes | volume work |
| `cluster.seccomp_profiles` | `RuntimeDefault`, `Localhost`, `Unconfined`, `other`: ranges of pods | security defaults |
| `cluster.restart_policies`, `qos_classes` | `Always`/`OnFailure`/`Never`, `Guaranteed`/`Burstable`/`BestEffort`: ranges | workload shapes |
| `cluster.well_known_labels_percent` | shares of pods with the label keys (never values) `app.kubernetes.io/name`, `instance`, `version`, `component`, `part-of`, `managed-by`, `helm.sh/chart` | how pods are packaged |
| `cluster.images.distinct` | a range of distinct images | image cache work |
| `cluster.images.registries` | ranges of distinct images by registry class: `docker_library` (Docker Hub's official images), `docker_hub`, `ghcr`, `quay`, `registry_k8s`, `gcr` (also Artifact Registry), `ecr_public`, `mcr`, `private` (any other registry, never named) | registry work |
| `cluster.images.pinning` | `latest` (no tag or `latest`), `tag`, `digest`: ranges of containers; tags themselves are never sent | pull policy work |
| `cluster.images.public` | `{"nginx": "1-10", "grafana/grafana": "1-10"}`: containers by repository, only for about 90 well-known public images (Docker Hub's official ones, `prom/prometheus`, `registry.k8s.io/pause`, `quay.io/prometheus/prometheus`, ...); a private registry's copy of one is not one | what runs on kib, to test with |

### Usage (counters since the last report)

| Field | Example | Why |
|---|---|---|
| `usage.api_requests` | `{"LIST Pod": 120}`: requests by verb and kind; kinds of Kubernetes' built-in groups by name, CRDs' as `custom`; the 40 largest, the rest as `other` | which parts of the API matter |
| `usage.api_latency_ms` | `{"GET": {"p50": 1, "p95": 5, "p99": 25, "count": 310}}`: per verb (watches and streams aside), each percentile the top of its bucket (1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 300000 ms; 600000 for over 5 minutes) | API speed |
| `usage.requests_per_minute` | `11-100` | API load |
| `usage.watches_open` | `1-10`: open now | watch load |
| `usage.clients` | `{"kubectl": 40, "helm": 3, "kib": 900}`: requests by client program, from the User-Agent's start against a list (`kubectl`, `helm`, `kib`, `argocd`, `flux`, `terraform`, `pulumi`, `k9s`, `lens`, `headlamp`, `kustomize`, `kubelet`, `client-go` (any other Go client), `python`, `java`, `browser`, `curl`, `other`); nothing else of the header is kept | which clients to test |
| `usage.client_versions` | `{"kubectl 1 35": 40, "helm 3 16": 3}`: major.minor of kubectl and helm only (the 20 largest) | which versions to test |
| `usage.compat_gaps` | `{"404 LIST batch/v1beta1/cronjobs": 1, "405 PUT core/v1/componentstatuses": 2}`: what kib answered 404 for and does not serve, 405 or 501, as code, verb and group/version/resource: Kubernetes' own groups and resources by name (any other resource `other`), a well-known project's CRDs by the project's name (`cert-manager/v1/custom`), any other group `other/-/-` (`-`: none, as for a group's discovery); the 30 largest | what clients expect that kib lacks |
| `usage.unknown_fields` | `{"strict": 1, "warn": 4}`: requests with fields their schema does not have, refused (fieldValidation=Strict) or warned of | schema gaps |
| `usage.unsupported` | counts of what kib refused as not supported by kib: `block_volume`, `layer_type` (an image layer not tar, gzip or zstd), `protobuf_kind`, `table_conversion`, `patch_type`, `eviction_multiple_pdbs`, `device_plugin_version`, `pv_<source>` (a persistent volume source kib does not mount, by its field: `pv_iscsi`, `pv_rbd`, ..., `pv_other`) | what to support next |
| `usage.pod_starts`, `pod_start_seconds` | pods started, and how long they took in buckets (`<1s`, `1-5s`, `5-15s`, `15-60s`, `1-5m`, `5m+`) | start time is kib's main promise |
| `usage.pod_start_ms` | `{"p50": 250, "p95": 1000, "count": 41}` (same buckets as API latency) | the same, finer |
| `usage.scheduling_latency_ms` | `{"p50": 1000, "p95": 1000, "count": 41}`: from a pod's creation to its binding (creationTimestamp has seconds only, so `1000` is under a second) | scheduler speed |
| `usage.container_restarts`, `oom_kills` | counts | stability of what runs |
| `usage.image_pulls`, `image_pull_bytes`, `image_pull_seconds` | pulls, their total size in a range, their durations in buckets | registry and cache work |
| `usage.errors` | counts by category, from a fixed list: `ErrImagePull`, `ImagePullBackOff`, `CreateContainerConfigError`, `CreateContainerError`, `RunContainerError`, `CrashLoopBackOff`, `FailedCreatePodSandBox`, `FailedUnMount`, `FailedPostStartHook`, `Unhealthy`, `UnexpectedAdmissionError`, `CNIFailure`, `CSIFailure` | what fails most |
| `usage.probe_failures` | `{"liveness": 3, "readiness": 10, "startup": 0}` | probe behaviour |
| `usage.evictions` | `preemption`, `taint` (NoExecute), `node_unreachable` (5 minutes), `api` (the eviction API): pods evicted | disruption |
| `usage.node_not_ready` | nodes that went NotReady | node stability |
| `usage.panics` | `{"src/rt.rs:1234": 1}`: kib's panics by their place in kib's own source (a library's, whose path may hold the builder's home, is `other`); written down at once | kib's bugs |
| `usage.restarts` | starts of this role after the first | kib's stability |
| `usage.adopted_pods` | pods a restarted node took back still running | restarts are invisible to pods |
| `usage.commands` | `kib apply`, `convert`, `tui`, `pull`, `version` runs | which commands are used |
| `usage.formats_read`, `formats_written` | json / yaml / toml / toon, by kib apply and convert | which formats matter |
| `usage.checkpoints`, `checkpoint_restores` | counts | whether checkpointing is used |

The outcomes of self-updates ([docs/update.md](docs/update.md)) are not counted.

### Lifecycle

| Field | Example | Why |
|---|---|---|
| `lifecycle.days_since_install` | `12`: the age of `telemetry-id` in days | how long installations last |
| `lifecycle.days_since_first_pod` | `11`, or `null` | time to a first running pod |
| `lifecycle.milestones` | `["first_pod_running", "first_deployment"]` | how far users get |

### Milestones

A server's cluster reaching a milestone for the first time is sent once as a
`kib_milestone` event (kept in `<dir>/telemetry-milestones.json`, with when it
was first seen; one whose event did not go is tried again with the daily
report). The milestones: `first_pod_running`, `first_deployment`,
`first_helm_release`, `first_crd`, `first_multi_node` (a second node). The
event's properties are only `milestone`, `kib_version`, `role`,
`days_since_install` and the three PostHog settings below.

| Field | Example | Why |
|---|---|---|
| `$process_person_profile: false`, `$geoip_disable: true`, `$ip: "0.0.0.0"` | PostHog settings, in every event | no person profile, no location, and an address of nobody in place of yours |

A full sample, the `kib_install` report of `kib serve --simulate` after
`hack/telemetry-e2e.sh` applied a Deployment, a Pod, a Service, a Helm
release and two CRDs (`KEEP=FILE hack/telemetry-e2e.sh` writes it):

```json
{
  "api_key": "phc_...",
  "distinct_id": "2078adcb-2784-f44a-7757-d317a5f84e11",
  "event": "kib_install",
  "properties": {
    "$geoip_disable": true,
    "$ip": "0.0.0.0",
    "$process_person_profile": false,
    "arch": "x86_64",
    "cluster": {
      "cpu_threads": "513+",
      "crds": "1-10",
      "csi_drivers": [],
      "ecosystem": {
        "custom_crd_groups": "1-10",
        "projects": [
          "cert-manager"
        ]
      },
      "gpus": {
        "amd": "0",
        "intel": "0",
        "nvidia": "0"
      },
      "helm_releases": "1-10",
      "images": {
        "distinct": "1-10",
        "pinning": {
          "digest": "0",
          "latest": "0",
          "tag": "1-10"
        },
        "public": {
          "nginx": "1-10"
        },
        "registries": {
          "docker_hub": "0",
          "docker_library": "1-10",
          "ecr_public": "0",
          "gcr": "0",
          "ghcr": "0",
          "mcr": "0",
          "private": "1-10",
          "quay": "0",
          "registry_k8s": "0"
        }
      },
      "memory": "1TB+",
      "namespaces": "1-10",
      "node_architectures": {
        "amd64": "1-10",
        "arm": "0",
        "arm64": "0",
        "other": "0",
        "riscv64": "0"
      },
      "node_runtimes": {
        "containerd": "0",
        "cri-o": "0",
        "crun": "0",
        "docker": "0",
        "kib-sim": "1-10",
        "other": "0",
        "runc": "0",
        "youki": "0"
      },
      "node_systems": {
        "ubuntu": "1-10"
      },
      "nodes": "1-10",
      "pod_features_percent": {
        "capabilities_added": 0,
        "ephemeral_containers": 0,
        "host_ipc": 0,
        "host_network": 0,
        "host_path": 0,
        "host_pid": 0,
        "init_containers": 0,
        "limits": 0,
        "liveness_probe": 70,
        "native_sidecars": 0,
        "node_affinity": 0,
        "node_selector": 0,
        "owned": 70,
        "pod_affinity": 0,
        "pod_anti_affinity": 0,
        "priority_class": 0,
        "privileged": 0,
        "read_only_root_fs": 0,
        "readiness_probe": 30,
        "requests": 70,
        "resource_claims": 0,
        "run_as_non_root": 0,
        "runtime_class": 0,
        "scheduling_gates": 0,
        "startup_probe": 0,
        "tolerations": 0,
        "topology_spread": 0,
        "user_namespaces": 30
      },
      "pods": "1-10",
      "pods_looked_at": "1-10",
      "pods_running": "1-10",
      "pods_with_devices": "0",
      "pods_with_seccomp": "1-10",
      "pods_with_user_namespaces": "1-10",
      "probe_types": {
        "exec": "1-10",
        "grpc": "0",
        "http": "1-10",
        "tcp": "0"
      },
      "qos_classes": {
        "BestEffort": "1-10",
        "Burstable": "1-10",
        "Guaranteed": "0",
        "other": "0"
      },
      "restart_policies": {
        "Always": "1-10",
        "Never": "0",
        "OnFailure": "0",
        "other": "0"
      },
      "seccomp_profiles": {
        "Localhost": "0",
        "RuntimeDefault": "1-10",
        "Unconfined": "0",
        "other": "0"
      },
      "services_by_type": {
        "ClusterIP": "1-10",
        "ExternalName": "0",
        "LoadBalancer": "0",
        "NodePort": "1-10",
        "headless": "0",
        "other": "0"
      },
      "static_pods": "0",
      "store_bytes": "<10MB",
      "store_objects": "11-100",
      "volume_types": {
        "configMap": "0",
        "csi": "0",
        "downwardAPI": "0",
        "emptyDir": "0",
        "ephemeral": "0",
        "hostPath": "0",
        "image": "0",
        "nfs": "0",
        "other": "0",
        "persistentVolumeClaim": "0",
        "projected": "1-10",
        "secret": "0"
      },
      "well_known_labels_percent": {
        "app.kubernetes.io/component": 0,
        "app.kubernetes.io/instance": 0,
        "app.kubernetes.io/managed-by": 0,
        "app.kubernetes.io/name": 70,
        "app.kubernetes.io/part-of": 0,
        "app.kubernetes.io/version": 0,
        "helm.sh/chart": 0
      },
      "workloads": {
        "apiservices": "0",
        "clusterrolebindings": "1-10",
        "clusterroles": "11-100",
        "configmaps": "1-10",
        "cronjobs": "0",
        "daemonsets": "0",
        "deployments": "1-10",
        "events": "1-10",
        "gateways": "0",
        "hpas": "0",
        "httproutes": "0",
        "ingressclasses": "0",
        "ingresses": "0",
        "jobs": "0",
        "leases": "1-10",
        "limitranges": "0",
        "mutatingwebhooks": "0",
        "namespaces": "1-10",
        "networkpolicies": "0",
        "pdbs": "0",
        "priorityclasses": "0",
        "pvcs": "0",
        "pvs": "0",
        "replicasets": "1-10",
        "replicationcontrollers": "0",
        "resourceclaims": "0",
        "resourcequotas": "0",
        "rolebindings": "0",
        "roles": "1-10",
        "runtimeclasses": "0",
        "secrets": "1-10",
        "serviceaccounts": "1-10",
        "services": "1-10",
        "statefulsets": "0",
        "storageclasses": "1-10",
        "validatingadmissionpolicies": "0",
        "validatingwebhooks": "0"
      }
    },
    "cpu_threads": "9-16",
    "environment": {
      "cgroup": "v2",
      "cgroup_controllers": [
        "cpu",
        "cpuset",
        "hugetlb",
        "io",
        "memory",
        "pids"
      ],
      "cloud": "unknown",
      "cpu_vendor": "amd",
      "filesystem": "tmpfs",
      "init": "systemd",
      "install_method": "binary",
      "kernel_flavor": "wsl",
      "launcher": "shell",
      "libc": "glibc",
      "page_size_kb": 4,
      "security_modules": [],
      "selinux": "off",
      "swap": "disk",
      "virtualization": "wsl"
    },
    "features": {
      "cdi_runtime_handlers": false,
      "cni": "kib",
      "config_format": "flags",
      "device_plugins": false,
      "ha_servers": 1,
      "kib_memory_per_pod_mib": null,
      "kubeconfig_join": false,
      "pods_here": "0",
      "runtime": "kib-sim",
      "seccomp_default": false,
      "service_proxy": false,
      "simulated": true,
      "static_pods": "0",
      "tls": false,
      "userns_range": false
    },
    "hardware": {
      "board": "none",
      "cpu_level": "x86-64-v4",
      "disk": "unknown",
      "disk_size": "<32GB",
      "disk_used_percent": 30,
      "gpu_vendors": [
        "other"
      ],
      "ip_families": "ipv4",
      "link_speed": "10G",
      "machine": "virtual",
      "network": "ethernet",
      "numa_nodes": "1"
    },
    "kernel": "6.18",
    "kib_version": "0.5.66",
    "lifecycle": {
      "days_since_first_pod": null,
      "days_since_install": 0,
      "milestones": []
    },
    "memory": "16-64GB",
    "os": "linux",
    "os_id": "ubuntu",
    "os_version": "26.04",
    "period_hours": 0,
    "process": {
      "cpu_percent": 0.7,
      "rss": "<50MB",
      "uptime_hours": 0
    },
    "role": "serve",
    "usage": {
      "adopted_pods": 0,
      "api_latency_ms": {
        "APPLY": {
          "count": 7,
          "p50": 1,
          "p95": 1,
          "p99": 1
        },
        "GET": {
          "count": 14,
          "p50": 1,
          "p95": 1,
          "p99": 1
        },
        "LIST": {
          "count": 3,
          "p50": 1,
          "p95": 1,
          "p99": 1
        },
        "PATCH": {
          "count": 6,
          "p50": 1,
          "p95": 10,
          "p99": 10
        },
        "POST": {
          "count": 2,
          "p50": 1,
          "p95": 5,
          "p99": 5
        }
      },
      "api_requests": {
        "APPLY CustomResourceDefinition": 2,
        "APPLY Deployment": 1,
        "APPLY Namespace": 1,
        "APPLY Pod": 1,
        "APPLY Secret": 1,
        "APPLY Service": 1,
        "GET CustomResourceDefinition": 2,
        "GET Deployment": 1,
        "GET Namespace": 1,
        "GET Node": 2,
        "GET Pod": 1,
        "GET Secret": 1,
        "GET Service": 1,
        "GET custom": 1,
        "GET nonresource": 4,
        "LIST CronJob": 1,
        "LIST Pod": 2,
        "PATCH Lease": 1,
        "PATCH Node": 2,
        "PATCH Pod": 3,
        "POST Lease": 1,
        "POST Node": 1
      },
      "checkpoint_restores": 0,
      "checkpoints": 0,
      "client_versions": {
        "kubectl 1 35": 2
      },
      "clients": {
        "curl": 1,
        "kib": 28,
        "kubectl": 2,
        "other": 1
      },
      "commands": {},
      "compat_gaps": {
        "404 GET other/-/-": 1,
        "404 LIST batch/v1beta1/cronjobs": 1
      },
      "container_restarts": 0,
      "errors": {},
      "evictions": {},
      "formats_read": {},
      "formats_written": {},
      "image_pull_bytes": "0",
      "image_pull_seconds": {
        "1-5m": 0,
        "1-5s": 0,
        "15-60s": 0,
        "5-15s": 0,
        "5m+": 0,
        "<1s": 0
      },
      "image_pulls": 0,
      "node_not_ready": 0,
      "oom_kills": 0,
      "panics": {},
      "pod_start_ms": null,
      "pod_start_seconds": {
        "1-5m": 0,
        "1-5s": 0,
        "15-60s": 0,
        "5-15s": 0,
        "5m+": 0,
        "<1s": 0
      },
      "pod_starts": 0,
      "probe_failures": {},
      "requests_per_minute": "11-100",
      "restarts": 0,
      "scheduling_latency_ms": {
        "count": 3,
        "p50": 1000,
        "p95": 1000
      },
      "unknown_fields": {},
      "unsupported": {},
      "watches_open": "1-10"
    }
  },
  "timestamp": "2026-12-22T20:33:48Z"
}
```

## What is never sent

Names of anything (objects, namespaces, images, registries, nodes, hosts,
users, CRDs and their groups), IP addresses, MAC addresses, serial numbers,
machine and disk models, the time zone, the language or the country, domains, URLs (the Kubernetes
server's included), label and annotation values (label keys only from the
fixed list above), environment variables, secrets, logs, error messages, file
paths, User-Agent headers, image tags or digests, or the contents of anything
stored or run. Kinds are sent only for Kubernetes' own groups; projects,
images, CNI plugins and CSI drivers only by well-known public names from
hand-written lists; everything else as `other` or as a count. A test
(`telemetry::tests::nothing_sensitive_is_sent`) builds a report from a cluster
full of sensitive names and addresses (a private image
`registry.corp.example/team/app:1.2`, a private CRD group
`billing.acme.internal` and a 404 under it, a client `acme-deployer/3.1`,
objects named `secret-db`, an annotation `acme.com/owner: bob@acme.com`, a
node's hostname and IP, the test machine's hostname) and checks none appears
in it; `hack/telemetry-e2e.sh` does the same against a running kib.

## Where it goes, and how long it stays

To [PostHog](https://posthog.com)'s US cloud (`https://us.i.posthog.com`),
into kib's project there. The event asks PostHog to keep no person profile and
to do no GeoIP lookup, and carries `0.0.0.0` as its address. Like any server on
the Internet, PostHog sees the address a report comes from; it writes it in the
event when the event has none. Up to 0.5.66 kib sent `$ip: null`, which PostHog
takes for none: the reports of these versions were kept with their sender's
address. `kib telemetry off` is the way to not reach PostHog at all.

How long an event stays is PostHog's
[retention](https://posthog.com/docs/data/events-retention): one year on its free
plan, two by default on the paid ones.

The project's key is not in kib's source: the release workflow gives it to the
build (`KIB_TELEMETRY_KEY`). A build without it, from source for instance,
sends nothing (`kib telemetry show` says so). For testing, `telemetry-endpoint` (a URL, http or
https) and `telemetry-key` in the configuration send reports elsewhere, e.g.
to a local sink: see `hack/telemetry-e2e.sh`.

## State kept on the host

In kib's state directory (`--dir`, by default `/var/lib/kib`; the `kib`
commands use it when they can write there, else `$XDG_STATE_HOME/kib` or
`~/.local/state/kib`): `telemetry-id`, and per role `telemetry-ROLE-last`
(when the last report went), `telemetry-ROLE-counts.json` (counters not yet
reported, written every 5 minutes so that they outlive a restart) and
`telemetry-ROLE-next.json` (the report as it would go now, for `kib telemetry
show`); and `telemetry-milestones.json` (the milestones reached, when, and
whether their event went). Nothing is kept or sent while telemetry is off.
