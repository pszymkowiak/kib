# A highly available control plane, with election and self-repair

kib runs one control plane by default: one process holds the API, the store and
the controllers, and losing its host loses the API (pods keep running) and,
without a backup, the cluster's state. With `--raft-peers`, three or five
servers share the state by Raft (`src/raft.rs`, the consensus core;
`src/ha.rs`, its disk, network and threads; `src/replica.rs`, the store as its
state machine) and elect the one that runs the controllers. This is
implemented, and was tested as below on a local cluster (`kib cluster create
NAME --nodes N --servers 3`): see "Tested" at the end for what was measured,
what was found broken and fixed, and what is still missing.

Kubernetes gets high availability from etcd (Raft) behind several API servers,
with the scheduler and controller-manager electing a leader through a Lease. What
it does not do is repair itself: when a control-plane member dies, someone
replaces it by hand, and a second loss before that stops all writes. kib can do
both, in one binary.

## Goals

1. Three or five kib servers share one state; any of them answers clients.
2. One leader at a time, elected; it runs the controllers and the scheduler.
   A new leader within seconds of the old one's loss.
3. A write is acknowledged once a majority has it on disk, never lost after.
4. Self-repair: a member gone for longer than a delay is replaced by a healthy
   node promoted to the control plane, so the cluster is back to its size
   before a second loss can cost the majority.
5. No split brain: a minority never accepts writes.

## Replication: Raft over the store's log

The store already is a log of numbered changes, with snapshots (`log.N`,
`snap.N`). Raft replicates exactly that:

- **Entries** are batches of the log's lines. The resource versions are the
  store's own (the leader numbers its writes; the lines carry their versions,
  and a server applies a line only above the version it has): Raft's indexes
  are another sequence, with gaps of their own. That is why a new leader takes
  no write before it has applied what earlier leaders committed (below).
- **The leader** appends a batch (the committer's group commit), sends it to the
  followers (AppendEntries over the servers' TLS port), and commits it when a
  majority has synced it; only then are the writes acknowledged and the watchers
  told, as today.
- **Followers** apply committed entries to their in-memory store and their own
  log, and serve reads and watches from it. A consistent read (a list with no
  resourceVersion, a get) asks the leader for its commit index first (Raft's
  ReadIndex), then waits to have applied up to it; with no leader in 5 s it is
  refused (503). A write sent to a follower is passed to the leader, as the
  user who sent it; sent again to the next leader if it surely did not arrive
  (the old one's name gone, the connection refused), a 504 whose outcome is
  unknown if it may have; no leader in 5 s, a 503 that says so. The leader
  serves reads from its own store: a leader cut off from the others may answer
  from it until it steps down (one election timeout, CheckQuorum).
- **Snapshots**: every 10,000 Raft entries each server snapshots its store
  and compacts its Raft log; a member behind the leader's snapshot gets it
  (InstallSnapshot, in 4 MB chunks) and the log after it.
- **The checksum per line** (v0.4.0) is kept; Raft adds the term to each entry.

## Election

Raft's: each server has a randomized election timeout (1 to 2 s); a follower not
hearing from a leader starts an election for the next term; a majority's votes
make a leader; a candidate's log must be at least as up to date as the voter's.
The leader sends heartbeats every 200 ms.

Only the leader runs the controllers and the scheduler (in-process, as now): a
new leader starts them from its store, which is complete by Raft's guarantees
once it has applied every entry of earlier terms (its own first entry
committed): only then does it say it leads and take writes. A server that loses
the lead exits, to start over from the committed state (its supervisor starts
it again). The kube-scheduler and kube-controller-manager Leases
(`kube-system`) name the leader (`<host>_<id of the process>`), renewed every
2 s, so tools that read them see the truth.

## Membership and self-repair

- **Adding a server** goes through Raft one member at a time, first as a
  learner (it gets the log, does not vote), then as a voter once it has caught
  up, so a slow newcomer never costs the quorum (kubeadm's etcd learner mode
  does the same).
- **Self-repair**, the leader's job, when `--control-plane-size N` is set
  (checked every 5 s):
  1. A voting member the leader has not heard from (no message for two election
     timeouts: `active` in `/raft/v1/status`) for longer than `--repair-after`
     (5 min by default) is to be replaced; a set short of N voters (after
     `--force-new-cluster`) is grown, one member at a time.
  2. A node is chosen: labelled `node-role.kubernetes.io/control-plane-candidate`
     (no other node is ever chosen, and a node that joined with a
     [join key](join-keys.md) cannot label itself: an administrator does), Ready, its kubelet Lease renewed in the
     last 30 s (Ready stays True for 40 s after a node dies), not a member and
     never asked before.
  3. Its kib agent is asked (the `kib.io/raft-join` annotation on its Node) to
     start a server there, the same binary, with a member id above every id the
     cluster has known; it joins as a learner, is promoted to voter once caught
     up, and only then is the lost member removed, so a majority is kept at
     every step. A learner that never catches up is removed again.
- **Losing the majority** (two of three) cannot be repaired automatically
  without risking two clusters. The survivors refuse writes and consistent
  reads, and say why (a read at `resourceVersion=0` still gets a survivor's
  copy); `kib server --force-new-cluster` on one of them, by hand, makes a new
  cluster of one from its state (as etcd's flag: every entry of its log taken
  as committed, the other members removed), which then grows back to
  `--control-plane-size` by self-repair. The lost members must not be started
  again with their old state: two of three, they would still be a majority of
  the old membership. Remove the flag once the cluster is back.

## Clients

- **kubectl and other clients** need one address: a virtual IP held by the
  leader's node (announced by ARP, as kube-vip does), or a DNS name with every
  server. Neither is built in (no `--advertise-vip`): `kib cluster`'s kubeconfig
  names server 1 only, and any server answers (a follower passes writes on).
- **Pods** reach the API through the `kubernetes` Service, whose Endpoints list
  every server.
- **kib nodes** take a list of servers (`--server a,b,c`) and move to another on
  failure.

## The test plan

On a local 3-server cluster:

- the leader killed: a new one within 3 s, no acknowledged write lost, watches
  carry on with no gap (or a 410 and relist);
- a follower killed, then back: it catches up from the log or a snapshot;
- a network partition (iptables between containers): the minority side refuses
  writes, the majority side goes on; healed, one history;
- a member gone for good: replaced by a promoted node, quorum back to 3;
- two of three gone: writes refused with a clear message, `--force-new-cluster`
  brings it back;
- the conformance suite against a follower's address.

## Tested

Measured on 2026-12-17, on one machine: WSL2 (Linux 6.18, 16 logical CPUs,
21 GB), Docker, each node a privileged container made by `kib cluster create
NAME --nodes 3 --servers 3` (`--nodes 6` with `--node-args "--repair-after 30s"`
for self-repair), the servers' logs synced (`--log-sync fsync`), Raft's defaults
(a tick of 100 ms, elections after 1 to 2 s, heartbeats every 200 ms). Clients
were curl on the host, against the servers' own addresses; times were taken
with a monotonic clock, roles by polling `/raft/v1/status` every 100 ms (so
within about 100 ms). The scripts are not in the repository: what each did is
described.

**The leader killed** (`docker kill` of its container), 15 times on the final
build (and 31 times on the builds before the fixes below), under a writer
creating ConfigMaps one after the other through a follower and a watch held on
the other follower:

| | |
|---|---|
| a new leader | 1.10 to 1.98 s after the kill (median 1.33 s); 1.04 to 3.24 s over all 46 kills (3.2 s once: two followers campaigned in the same round, and a second round was needed) |
| the write in flight | sent again to the new leader and acknowledged (201) 1.05 to 1.90 s after it was sent; or, when the connection to the dead leader broke with it sent, a 504 at once (20 to 50 ms) saying its outcome is unknown: 5 of those 11 had been committed, 6 not |
| acknowledged writes | none lost: every 201 present on both live servers, whose lists (names, resourceVersions, uids, data) were the same; after the 15 kills, 13 kinds of objects (4,535) the same on all three |
| the watch on a follower | went on through every failover: no 410, no event missing, none twice |
| controllers, scheduler | on the new leader: a Deployment scaled from 1 to 4 replicas after 20 kills had all 4 Running in 0.68 s |
| leader Leases | `kube-system/kube-scheduler` and `kube-controller-manager` named the new leader, `leaseTransitions` 20 after 20 kills |

**A follower killed, then started again**: down while 300 writes were made, it
caught up from the leader's log (no snapshot). Down while 12,000 ConfigMaps
were created 3 at a time (74 s; the leader went from Raft index 7,150 to 15,204
and snapshotted at 10,000), it was sent the snapshot (3.2 MB) and the log after
it, and had applied up to the leader's commit 1.05 s after `docker start`. An
earlier run of 24,000 writes: 6.2 MB, the same. All three servers then held the
same 18,592 objects.

**The leader cut off** (`docker network disconnect` for 30 s) under a writer
through a follower, a watch on the other follower, and a writer on the old
leader itself:

| | |
|---|---|
| the majority | a new leader 1.55 s after the cut (1.68 s in an earlier run); writes went on; the one in flight at the cut got a 504 (outcome unknown) after 1.31 s |
| the old leader | stepped down (CheckQuorum) and restarted from its committed state about 1.2 s after the cut; meanwhile its own write got no answer |
| the minority's writes | refused at once with 503 "no leader of the control plane is known (an election is under way, or most servers are down)" for the whole cut; one sent just before the healing waited for the leader and was acknowledged |
| healed | the old leader followed the new one; writes through it acknowledged again 1.5 s after the healing |
| one history | the three servers' lists the same (6,556 ConfigMaps, 6,592 objects of 13 kinds); no acknowledged write lost; the watch had every object once |

**Two of three lost** (the leader and a follower killed): on the survivor,
a write is refused after 5 s (503, "no leader of the control plane is known"),
a consistent read (no resourceVersion) too (503, saying that a read at
resourceVersion=0 still gets its copy); a list or a watch at
resourceVersion=0 is answered at once (60 ms) from its copy. `--force-new-cluster`
on the survivor (its container made again with the flag): leader of a cluster
of one 2.1 to 2.8 s later, with all its objects (7,269 ConfigMaps in one run),
taking writes; with candidate nodes, self-repair grew it back to 3 voters in
20.5 s (a learner after 6.9 s, a voter after 10.9 s; the second 15.9 and 20.5 s).

**A server lost for good** (killed, not restarted), `--repair-after 30s`, with
three candidate nodes: the leader added a candidate as a learner 34.2 to 35.7 s
after the loss (30 s, and the repair's 5 s check), which voted, the lost member
removed, 36.9 to 39.9 s after the loss; the `kubernetes` Service's endpoints
then listed the new server instead of the lost one.

**The unit test `ha::tests::three_nodes_elect_commit_apply_alike_and_redirect_and_read`**,
which had failed once with NotLeader: 0 failures in 200 runs one at a time;
under load, `ha::` run by 16 processes at once, 25 times: 14 of 400 runs failed,
10 of them this test, the others `a_member_is_added_as_learner_promoted_and_another_removed`,
all with NotLeader from the leader the test had found. The tests' elections
(100 to 200 ms) let a follower elect itself when a heartbeat came late under
load. With elections after 400 to 800 ms in the tests, twice the same 400
runs: this test 0 failures (and 0 in 200 runs one at a time); 5 runs of 800
failed otherwise, none with NotLeader: `a_follower_far_behind_catches_up_by_install_snapshot`
once (the follower caught up from the log, not the snapshot it asserts; also
seen before the change, not looked into), a leader not elected within the
tests' 5 s twice, and `losing_two_of_three_refuses_writes_without_a_false_success`
twice (its restarted node's port taken meanwhile by another test process).

Found broken by these runs, and fixed (each with a unit test):

- A new leader took writes before it had applied the old leader's last
  entries: its store numbered a write of its own at the version of one of
  those, and the servers diverged for good, each skipping the other's object
  at that version (1 kill in 11: a ConfigMap on a follower and not on the
  leader). A leader now says it leads only once it has applied everything
  committed before its term.
- A member killed while replicating stayed `Replicate` in the leader's
  progress, so self-repair never found it lost (still a voter 2 minutes after
  its loss with `--repair-after 30s`) and the `kubernetes` Service kept it. The
  leader now tracks whom it heard from (`active`, `heard_ms_ago`).
- Self-repair after `--force-new-cluster` (which did not exist: added) reused
  the id of a removed member, and could pick a candidate that had just died
  (Ready stays True for 40 s); a set short of `--control-plane-size` never grew.
- A write through a follower to a leader that had just died hung until the
  client gave up (15 s: the dead container's name no longer resolved), or got
  a 503 although it had been committed; one to a partitioned leader waited
  for an answer that never came.
- A consistent read on a server with no leader waited 10 s, then answered from
  its stale copy (`kubectl get nodes` showed every node Ready).
- No kube-scheduler or kube-controller-manager Lease existed.
- `kib cluster create --node-args "--repair-after 30s"` was ignored (the first
  `--repair-after`, 5m, won).

Not done: the conformance suite against a follower (the [Conformance] run takes
hours here, and the shared test machine's rules exclude it); five servers; a
virtual IP or a client that follows the leader (`kib cluster`'s kubeconfig names
server 1). Not handled: members lost with `--force-new-cluster` must not come
back with their old state (they would elect each other); a leader cut off
answers reads from its own copy until it steps down (about one election
timeout).
