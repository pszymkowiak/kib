# Self-healing

What leaves objects stuck in Kubernetes, and what kib does instead:

- **Pods stuck Terminating on their node** (kubernetes#51835, #70044). Every step
  of a pod's teardown is bounded: the runtime's delete (30 s), each CNI DEL
  (60 s), the volumes given back (60 s; each CSI call 2 min). An NFS volume
  that stays busy or does not answer for 10 s is detached lazily (`MNT_DETACH`,
  freed by the kernel when its last user goes), with a `FailedUnMount` warning
  event on the pod; processes left in a container's cgroup are killed and the
  cgroup removed. Once its containers are gone the pod goes from the API, and
  what could not be undone in time (a CSI driver that is gone, a busy mount, a
  stray cgroup) is retried every 10 s in the background, a warning logged when
  its error changes.
- **Pods of a lost node** (kubernetes#72226, non-graceful node shutdown,
  KEP-2268). A node without a heartbeat for 40 s turns NotReady and is tainted
  unreachable; its pods are deleted after 5 minutes (at once, the node being
  NotReady), and those that do not tolerate a NoExecute taint once their
  `tolerationSeconds` are past. The pod garbage collector (every 20 s, as
  kube-controller-manager's PodGC): pods bound to a node that is no more (for
  40 s) are marked Failed with a `DisruptionTarget` condition
  (`DeletionByPodGC`) and deleted; terminating pods never scheduled, and those
  of a NotReady node tainted `node.kubernetes.io/out-of-service:NoExecute`, are
  deleted at once; terminated pods past 12,500 are deleted, the oldest first.
  A pod of a node that is only NotReady is not forced away (the node may still
  run it: a StatefulSet's replacement would run beside it), as upstream. On a node
  out of service, the VolumeAttachments no remaining pod needs are deleted (the
  attach/detach controller's force detach), so their volumes attach elsewhere.
- **Namespaces stuck Terminating say why** (kubernetes#60807, #70916). As
  kube-controller-manager's namespace controller, updated as the deletion
  proceeds: `NamespaceContentRemaining` (`Some resources are remaining: pods.
  has 2 resource instances`), `NamespaceFinalizersRemaining` (`Some content in
  the namespace has finalizers remaining: example.com/x in 1 resource
  instances`), `NamespaceDeletionContentFailure` (a deletion refused),
  `NamespaceDeletionDiscoveryFailure` (an aggregated API that does not answer)
  and `NamespaceDeletionGroupVersionParsingFailure`, each False with its
  upstream reason once clear. Unlike upstream, an aggregated API that does not
  answer does not hold the namespace (what it holds there is its server's), nor
  do the namespace's own `spec.finalizers`.
- **Volumes stuck Terminating** (kubernetes#69697). Claims and volumes get
  upstream's `kubernetes.io/pvc-protection` and `kubernetes.io/pv-protection`
  finalizers, and kib removes them as upstream: a claim goes once no pod that
  has not ended uses it, a volume once it is no longer Bound. A volume whose
  claim is gone is Released, then reclaimed: `Retain` keeps it, `Delete`
  deletes kib's own volumes once their nodes have removed the data
  ([running.md](running.md)) and leaves another provisioner's to it;
  when that provisioner is not running (no CSIDriver, no node registers it)
  for a minute, a `ProvisionerMissing` warning event and the volume's
  `status.reason`/`message` say so, whether it waits Released or held by the
  provisioner's finalizer. A `Delete` volume nothing provisioned, and
  `Recycle` (deprecated), turn Failed with upstream's `VolumeFailedDelete` /
  `VolumeFailedRecycle` event. A volume pre-bound to a claim not made yet waits.
