# GPU nodes: device plugins and CDI

Off by default: a node started without these flags serves no device plugin
registration, applies no CDI device, and refuses a pod whose RuntimeClass
handler is not runc or crun, as before. A node with a GPU kib must not touch
keeps them off.

- `--device-plugins`: kib serves kubelet's device plugin registration
  (`deviceplugin/v1beta1`) on `/var/lib/kubelet/device-plugins/kubelet.sock`,
  made anew at each start so that plugins (NVIDIA's watches for it) register
  again. For each plugin it follows ListAndWatch: all its devices are the Node's
  capacity for its resource, the healthy ones its allocatable; a plugin gone
  leaves none allocatable at once and its capacity 0 after kubelet's 5 min grace.
  A container asking for the resource (`limits: {nvidia.com/gpu: 1}`) gets free
  healthy devices (GetPreferredAllocation when the plugin offers it; an init
  container's are taken again by the containers after it), Allocated by the
  plugin (PreStartContainer when asked for), and what the plugin answered:
  environment, mounts, device nodes (created and allowed by the device cgroup),
  annotations, CDI devices (`cdi_devices`, and `cdi.k8s.io/` annotations). A pod
  asking for more than is free is refused as kubelet refuses it (Failed,
  UnexpectedAdmissionError). Allocations are kept in `<dir>/devices/checkpoint.json`
  across restarts and freed once their pod is done or gone. The container
  statuses carry the devices' health (`allocatedResourcesStatus`).
- `--runtime-handler nvidia=cdi:nvidia.com/gpu`: a pod of a RuntimeClass whose
  handler is `nvidia` runs with crun as any other, plus the CDI devices its
  container's `NVIDIA_VISIBLE_DEVICES` names, as nvidia-container-runtime's cdi
  mode reads it (the image's, the container's, then the device plugin's value:
  `all`, `none`/`void`/empty, or indexes and UUIDs, each `nvidia.com/gpu=<value>`;
  unset, all for a legacy CUDA image). NVIDIA_DRIVER_CAPABILITIES is left to the
  spec's hooks.
- CDI specs (YAML or JSON, cdiVersion up to 0.8.0) are read from `/etc/cdi` and
  `/var/run/cdi` (`--cdi-spec-dirs`), the latter winning; a spec's own
  containerEdits then each device's: environment, device nodes (numbers read
  from the host's node when the spec has none), mounts, hooks (createRuntime,
  createContainer, startContainer, poststart, poststop, run by crun), additional
  groups.

A GPU node (an RTX card, the NVIDIA driver, nvidia-container-toolkit with
its CDI spec in `/var/run/cdi/nvidia.yaml`, NVIDIA's k8s-device-plugin DaemonSet
and dcgm-exporter on RuntimeClass `nvidia`):

```sh
kib node --kubeconfig /etc/kubernetes/kubelet.conf --cni-conf-dir /etc/cni/net.d \
  --device-plugins --runtime-handler nvidia=cdi:nvidia.com/gpu
```

The device plugin registers `nvidia.com/gpu` (time-slicing: 4 per GPU), its
Allocate sets NVIDIA_VISIBLE_DEVICES (the default envvar strategy), and kib
turns it into the spec's device nodes, libraries and hooks.

Checked end to end with a fake device plugin, not on a GPU yet ([limits.md](limits.md)).
