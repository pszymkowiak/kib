# Logs

kib logs to stderr (the journal, under systemd), one line per event, by level and
module, set by `KIB_LOG` (or the `log:` block of the configuration):

- **info** (the default): what an operator follows, a few lines per object: a pod
  starting or taken back over, its sandbox ready, an image pulled and how long it
  took, a container started and how it ended (OOMKilled as a warning), restarts,
  readiness changes, volumes attached and mounted, the node registered, raft leaders.
- **debug**: why: volumes not ready yet, CNI and CSI calls, mounts, failed probes,
  signals sent, retries, scheduling decisions.
- **trace**: everything that repeats: each API request, each passing probe, heartbeats.

```
KIB_LOG=info,rt=debug kib node ...           # one module in detail (rt: the pods)
KIB_LOG=debug KIB_LOG_FORMAT=json kib serve   # JSON lines, for a log collector
journalctl -u kib-node -f                    # on a node run by systemd
```

The module is the source file's name: `rt` (pods and containers), `node`, `volumes`,
`csi`, `cni`, `oci` (images), `api`, `store`, `raft`, `ctl` (controllers and the
scheduler). Never logged: tokens, credentials, Secret values, exec arguments.
