# What is tested

`cargo test --release` runs the unit tests: 215 `#[test]` functions in `src/`
(kib 0.5.32; `grep -rc '#\[test\]' src` counts them).

Against a running cluster:

- `hack/conformance.sh`: the Kubernetes conformance suite, from the official
  image `registry.k8s.io/conformance` (v1.37.3, the release of `hack/conformance-version`,
  from which kib also takes the version it says when it is built), against the cluster of
  `hack/cluster.sh`: every `[Conformance]` test, in parallel and then the serial
  ones, none skipped, RBAC enforced. kib passed all 462 (433 parallel, 29 serial)
  on every release of 2026-12-17, 0.5.28 to 0.5.31. `SUITE=extended` runs the
  e2e tests beyond conformance.
- `hack/helm-bench.sh`: ten widely used Helm charts (argo-cd, ingress-nginx,
  kube-prometheus-stack, cert-manager, external-secrets, keda, kyverno,
  cloudnative-pg, vault, headlamp), each installed with `--wait` and checked to
  work, not only to run, twice (the second time with the images cached): 20 of 20.
- `hack/smoke.sh`: pod features (init containers, shared emptyDir, ConfigMap,
  Secret, downwardAPI and projected volumes and their updates, exec probes,
  termination messages, restart policies, restarts with `hostUsers: false`).
- `hack/chaos-e2e.sh`: failures at bad moments in a cluster of three nodes of its own: kib
  killed while pods start, stop and pull their image, the control plane killed in a scale, a
  node killed outright and started again, a node cut from the others' network. After each,
  every pod wanted is ready, addresses are unique, the service answers 20 of 20, a lost node's
  pods are out of the service, and no node keeps a container or network namespace of a pod it
  no longer has. About four minutes.
- `hack/grow-e2e.py KIB`: a control plane grown from one server to three with `kib promote`,
  on four machines with systemd (containers) set up by `install.sh`, while pods run and a
  client writes: the three servers' lists of every kind the same, the first server killed, a
  new leader with every object and every acknowledged write, the pods' containers the same,
  that server back, then taken out and joined again. Under two minutes ([ha.md](ha.md)).
- `hack/update-e2e.sh [versioned|replace]`: kib updating itself, on a machine with systemd: a pod's
  container stays the same process, a version that does not start is rolled back and not tried
  again, an archive changed, signed by another key or unsigned is refused ([update.md](update.md)).
- `hack/telemetry-e2e.sh KIB`: what the usage statistics hold and what turns them off, posted to a
  sink on this machine alone ([TELEMETRY.md](../TELEMETRY.md)).
- `hack/network-policy-e2e.sh`: NetworkPolicy on kib's own network, beyond the upstream tests
  (`FOCUS=Netpol hack/conformance.sh`, 51 passed): Services and node ports, the client's address
  kept, probes, DNS let out alone, pods isolated from their first moment, kib killed meanwhile,
  labels changed, no rule left with the last policy. In a cluster of two nodes of its own.
  What the kernel does with the rules is a unit test too, with real packets between namespaces
  (`cargo test netpol`): run in virtual machines on Linux 5.10 (Debian 11), 5.15 (Ubuntu 22.04),
  6.1 (Debian 12) and 6.8 (Ubuntu 24.04), and on 6.18.
- `hack/pid1-e2e.sh`: an s6-overlay image (linuxserver/openssh-server) in a cluster
  of its own, in a user namespace too, and what a command that is PID 1 keeps:
  exit codes, log, terminal, signals, kib killed and back ([pid1.md](pid1.md)).
- `hack/join-e2e.py`: [join keys](join-keys.md), on three machines with systemd set up by
  install.sh: one joins with the key the server's install printed, runs pods with Secrets,
  ConfigMaps, a volume and service account tokens, serves logs, exec and metrics; its certificate
  and the key are refused (403) everything that is not that node's; a second machine under its
  name, an expired and a revoked key are refused; with a cloud group's key, a machine takes the name
  of a node that is lost, and not of one that lives; a node moves from the administrator's token to
  a key with its containers kept. 25 seconds; with `RENEW=1`, a certificate good for ten minutes
  is renewed before its end. `hack/cluster.sh`'s nodes join with a key too, so the conformance
  suite and the Helm charts run on nodes held to what a node may do.
- `hack/join-kind.sh`: a kib node joined to a kind cluster running Calico and
  kube-proxy, as it would join a kubeadm one. It ends by checking that the node says a
  version no newer than the API server's; `KIND_IMAGE=kindest/node:v1.35.0` runs it against
  that Kubernetes.
- `hack/compare.sh`: kib against k3s, k0s, MicroK8s, kubeadm and kind on Azure
  VMs ([compare.md](compare.md)).

What kib costs, on one machine:

- `hack/perf.py --runs 5 old=./kib-old new=./kib-new`: two or more builds measured in turn
  (A B, then B A), one line of JSON per run: the memory and CPU of the server and the node
  agent at rest, empty, with 60 idle pods, then with 30 more under probes; what each pod's
  init and the kernel hold; the time from a pod's creation to Running; writes with `fsync`,
  reads, lists, a change sent to 200 watchers, 10,000 pods scheduled and running on 100
  simulated nodes; the binary and its start. `--compare FILE old new` gives the medians and
  the noise; `--noise FILE NAME` what a build seems to gain on itself, below which nothing is
  a gain. Two builds five times each take about ten minutes on 16 CPUs. It needs docker, go and
  openssl, waits for the machine to be quiet and leaves out the times taken while others
  work on it (`--patience`), and sends nothing out.

The first end-to-end test, recorded with kib 0.1.0 on 2026-12-12 (the same 42 checks pass
on 2026-12-25, before 0.5.70):
`hack/e2e.sh` starts kib on an empty state and drives it with kubectl,
running real containers. It passes in full (42 checks) on an i7-8700
(Debian 13, kernel 6.12, crun 1.8.1), inside a privileged container:

- A 2-replica nginx Deployment with a readiness probe becomes ready;
  8.3 s including the image pull.
- A pod answers on its IP, the Service answers at its cluster address (in 0.1.0 on
  a port of the host) and spreads requests over both pods.
- `kubectl logs` and `--tail`.
- Exit codes (`exit 7` ends as Failed with code 7, `exit 0` as Succeeded),
  restarts of a crashing pod, env, a writable root filesystem.
- DNS and outbound HTTP from a pod.
- A pod failing its liveness probe is restarted.
- A pod with a TERM handler: its handler runs once and its container is
  gone 0.16 s after `kubectl delete`.
- Scaling from 2 to 6 ready pods: 1.2 s.
- A rolling update of 6 pods under load: 1.3 s, 0 failed requests out
  of 296 sent through the Service.
- kib killed with SIGKILL: pods keep serving; once restarted it takes back
  the same containers (same PIDs), none restarted, the Service answers again.
- Deleting everything leaves no container, veth, network namespace, mount
  or listener.
- HTTPS with a token; 401 without it or with a wrong one; refusal to
  listen publicly without both; the state survives three restarts.

On arm64 (Ubuntu 26.10 in a Lima VM, crun 1.21) every check passes but the
three HTTPS ones made with curl: curl 8.20 with OpenSSL 4.0 rejects the
test's self-signed certificate, which kubectl and `openssl s_client` accept.
