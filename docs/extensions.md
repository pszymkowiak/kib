# Extensions

Opt-in behaviour that Kubernetes users have long asked for, off unless an
object asks for it:

- **Rollouts on a change of configuration** (kubernetes#22368). A Deployment,
  StatefulSet or DaemonSet annotated `kib.io/rollout-on-config-change: "true"`
  gets in its pod template the annotation `kib.io/config-hash`: a hash of the
  data of the ConfigMaps and Secrets its pods refer to (volumes, projected
  sources, `env` `valueFrom` and `envFrom`, of every container). When that data
  changes, the hash changes, and the workload rolls out as for any change of its
  template, by its own strategy (maxSurge/maxUnavailable, partition, OnDelete).
  A reference to an object that is not there (an optional one) counts as
  absent: its creation rolls out too. Only the workloads that opted in are
  indexed, by the objects they name; a change of another ConfigMap or Secret
  costs nothing. Adding the annotation rolls the workload out once (its
  template gains the hash); removing it leaves the last hash in place. The hash
  is written into the stored template, as `kubectl rollout restart` does: a
  client-side or server-side `apply` keeps it, a `replace` drops it and it is
  written back (a second rollout). A `kubectl rollout undo` brings back the old
  template with its old hash: the current one is written again (the rollback
  keeps the image and spec, the pods the current configuration).

- **A StatefulSet's claims follow their templates** (kubernetes#68737,
  KEP-4650). kib's API takes any change of `spec.volumeClaimTemplates` (as
  kube-apiserver does not); with the annotation
  `kib.io/volume-claim-update-policy: InPlace` (KEP-4650's
  `volumeClaimUpdatePolicy`, also read from `spec.volumeClaimUpdatePolicy` when
  stored), the controller brings the claims of the pods there to their
  templates: the labels and annotations they name are set, and a larger
  `resources.requests.storage` is written to the claim when its StorageClass
  (or the default one) has `allowVolumeExpansion: true`; the CSI driver's
  external resizer then grows the volume. A claim is never shrunk. What cannot
  be applied shows as the condition `VolumeClaimUpdateBlocked`
  (`ExpansionNotAllowed`, `ShrinkNotSupported`) with a Warning event. Without
  the annotation (`OnClaimDelete`, the default), existing claims are left as
  they are and only new ones follow the template.

- **Staggered CronJobs** (kubernetes#91652). A CronJob annotated
  `kib.io/cronjob-jitter: "5m"` (`90s`, `1h30m`: hours, minutes, seconds; at
  most a day) starts each run a delay after its scheduled time: random over
  the window, but the same at every run (a hash of its namespace and name), so
  CronJobs sharing a schedule (`0 * * * *`) do not all start in one second.
  The Job keeps the name and `cronjob-scheduled-timestamp` of the scheduled
  time; `startingDeadlineSeconds` counts from the delayed start.
