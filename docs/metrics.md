# Metrics

The API server serves `/metrics` (requests by verb, resource and code, their
latency, stored objects, the process), to who RBAC lets get it. Each node
serves kubelet's pages on its port 10250: `/metrics`, `/metrics/cadvisor`
(each container's CPU, memory and its pod's network, read from cgroup v2),
`/metrics/probes` and `/metrics/resource` (what metrics-server reads), and the
Summary API `/stats/summary`. Each pod's ephemeral storage (each container's
writable layer and logs, its emptyDir volumes on disk) is measured every minute
by a thread of its own, as kubelet's, and less often when a pod has so many files
that a count takes long: a pod's counts take about 1 % of a core at most, with
half an hour at most between two, and its last figure is given in the meantime
(ten million files a pod are counted, at most). It is in the Summary API
(`ephemeral-storage`, `rootfs`, `logs`, `volume`), as cAdvisor's
`container_fs_usage_bytes`, and in `/metrics/resource` as `pod_ephemeral_storage_used_bytes` and
`container_ephemeral_storage_used_bytes` (kib's own: kubelet has no such
metric). The Summary API has no `usageNanoCores` (a rate kib does not keep). A bearer
token is checked as kubelet checks it: a TokenReview, then a
SubjectAccessReview for `nodes/metrics`.

With kube-prometheus-stack, every target is up (API server, and kubelet,
cAdvisor and probes on each node). The scheduler, controller manager and proxy
run inside kib, without pods of their own to scrape: turn their monitors off,
or their alerts fire.

```
helm install kps prometheus-community/kube-prometheus-stack -n monitoring --create-namespace \
  --set kubeControllerManager.enabled=false --set kubeScheduler.enabled=false \
  --set kubeProxy.enabled=false --set kubeEtcd.enabled=false
```
