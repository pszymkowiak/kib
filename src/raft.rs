//! Raft, the consensus core of the highly available control plane (docs/ha.md).
//!
//! A pure, deterministic state machine in the style of etcd's raft library: no I/O, no
//! threads, no clock. The caller feeds it events (`tick`, `step`, `propose`, `read_index`,
//! membership changes) and asks it what to do (`ready`), then says it is done (`advance`).
//!
//! The log Raft replicates is the store's: Raft only knows each entry's index, term and kind;
//! the payloads (the store's JSON lines) stay with the caller, keyed by index.
//!
//! The caller's loop, in this order:
//! 1. `let rd = raft.ready()`;
//! 2. if `rd.snapshot` is set: install the snapshot received with that InstallSnapshot
//!    (the store state at `rd.snapshot.index`), dropping the whole log;
//! 3. if `rd.truncate_from` is set: delete the log's entries from that index on;
//! 4. append `rd.entries` (with their payloads) and persist `rd.hard_state`, then fsync;
//! 5. only then send `rd.messages` (a vote or an acknowledgement must never leave before what
//!    it promises is on disk), attaching the payloads of the entries an Append names and the
//!    snapshot an InstallSnapshot names;
//! 6. apply the entries up to `rd.committed` (Normal entries; Noop and Conf have no payload);
//! 7. serve `rd.read_states` once applied up to their index;
//! 8. `raft.advance()`.
//!
//! No `step`/`tick`/`propose` between `ready` and `advance`.
#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// What must be on disk before any message of the same `Ready` is sent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HardState {
    pub term: u64,
    /// The candidate voted for in `term`, 0 for none (ids are never 0).
    pub vote: u64,
    pub commit: u64,
}

/// A single-server membership change; it takes effect when its entry is committed.
/// Each is an assignment of one id's role, so replaying them is idempotent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfChange {
    AddLearner(u64),
    Promote(u64),
    Remove(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryKind {
    /// A caller's entry (from `propose`); its payload is the caller's.
    Normal,
    /// The empty entry a new leader appends to commit what earlier terms left.
    Noop,
    /// A membership change, self-describing (no payload).
    Conf(ConfChange),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryMeta {
    pub index: u64,
    pub term: u64,
    pub kind: EntryKind,
}

/// The point below which the log is compacted, and the membership at that point.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMeta {
    pub index: u64,
    pub term: u64,
    pub voters: Vec<u64>,
    pub learners: Vec<u64>,
}

#[derive(Clone, Debug)]
pub struct Config {
    /// The election timeout is random in [election_ticks, 2 * election_ticks).
    pub election_ticks: u64,
    pub heartbeat_ticks: u64,
    /// A leader that has not heard from a quorum within an election timeout steps down,
    /// and a node that hears from a leader ignores votes for that long (leader lease).
    pub check_quorum: bool,
    /// A node campaigns only once a majority says it could win (no term inflation from a
    /// partitioned node).
    pub pre_vote: bool,
    /// Entries sent to a replicating follower beyond what it acknowledged.
    pub max_inflight: u64,
    pub max_entries_per_msg: u64,
    /// The PRNG's seed (mixed with the id) for the randomized election timeout.
    pub seed: u64,
}

impl Default for Config {
    fn default() -> Config {
        Config { election_ticks: 10, heartbeat_ticks: 2, check_quorum: true, pre_vote: true, max_inflight: 256, max_entries_per_msg: 64, seed: 0 }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    pub from: u64,
    pub term: u64,
    pub body: Body,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Body {
    /// `term` is the term the sender would campaign for; it does not change its own.
    PreVote { last_index: u64, last_term: u64 },
    PreVoteResp { granted: bool },
    /// `transfer`: sent after TimeoutNow, overrides the receivers' leader lease.
    RequestVote { last_index: u64, last_term: u64, transfer: bool },
    RequestVoteResp { granted: bool },
    /// The payloads of `entries` are attached by the caller, by index.
    Append { prev_index: u64, prev_term: u64, entries: Vec<EntryMeta>, commit: u64 },
    /// Success: `index` is the last index known to match. Reject: `index` is the rejected
    /// `prev_index` and (hint_index, hint_term) the follower's last entry that may match.
    AppendResp { success: bool, index: u64, hint_index: u64, hint_term: u64 },
    Heartbeat { commit: u64, ctx: u64 },
    HeartbeatResp { ctx: u64 },
    /// The snapshot's data (the store at `index`) is attached by the caller.
    InstallSnapshot { index: u64, term: u64, voters: Vec<u64>, learners: Vec<u64> },
    SnapshotResp { index: u64 },
    /// Leadership transfer: campaign now.
    TimeoutNow,
    /// A follower's ReadIndex, forwarded to the leader.
    ReadIndex { ctx: u64 },
    ReadIndexResp { ctx: u64, index: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProposeError {
    /// Not the leader; the leader as far as this node knows.
    NotLeader { leader_hint: Option<u64> },
    /// The leader cannot take it now: a transfer is under way, a membership change is
    /// pending, or the leader has not yet committed an entry of its term. Retry.
    Busy,
    /// A membership change that does not apply (adding a member, promoting a non-learner,
    /// removing a non-member or the last voter, transferring to a non-voter).
    Invalid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProgressState {
    /// Not known where the follower's log matches: one Append at a time.
    Probe,
    /// Matching known: Appends streamed, up to `max_inflight` entries unacknowledged.
    Replicate,
    /// Behind the compaction point: an InstallSnapshot is under way.
    Snapshot,
}

#[derive(Clone, Debug)]
pub struct Progress {
    pub match_index: u64,
    pub next_index: u64,
    pub state: ProgressState,
    paused: bool,
    pending_snapshot: u64,
    snap_elapsed: u64,
    recent_active: bool,
    hb_match: u64,
}

impl Progress {
    fn new(next: u64) -> Progress {
        Progress { match_index: 0, next_index: next, state: ProgressState::Probe, paused: false, pending_snapshot: 0, snap_elapsed: 0, recent_active: false, hb_match: 0 }
    }
}

/// What to do, since the last `ready`. See the module's documentation for the order.
#[derive(Debug, Default)]
pub struct Ready {
    /// The role and the known leader, if changed.
    pub soft_state: Option<(Role, Option<u64>)>,
    pub hard_state: Option<HardState>,
    /// Install the snapshot received with the InstallSnapshot at this point, replacing the
    /// whole log and the state machine; applied is then `index`.
    pub snapshot: Option<SnapshotMeta>,
    /// Delete the persisted entries from this index on, before appending `entries`.
    pub truncate_from: Option<u64>,
    pub entries: Vec<EntryMeta>,
    /// (to, message), to send after persisting.
    pub messages: Vec<(u64, Message)>,
    /// Apply the committed entries up to this index (from the caller's applied index on).
    pub committed: Option<u64>,
    /// (ctx, index): a linearizable read of ctx may be served once applied up to index.
    pub read_states: Vec<(u64, u64)>,
    /// Peers sent an InstallSnapshot in `messages`: attach the snapshot at its index.
    pub snapshot_needed_for: Vec<u64>,
    /// (voters, learners), if the committed membership changed.
    pub membership: Option<(Vec<u64>, Vec<u64>)>,
}

impl Ready {
    pub fn is_empty(&self) -> bool {
        self.soft_state.is_none()
            && self.hard_state.is_none()
            && self.snapshot.is_none()
            && self.truncate_from.is_none()
            && self.entries.is_empty()
            && self.messages.is_empty()
            && self.committed.is_none()
            && self.read_states.is_empty()
            && self.snapshot_needed_for.is_empty()
            && self.membership.is_none()
    }
}

struct ReadReq {
    ctx: u64,
    origin: u64,
    index: u64,
    seq: u64,
}

enum Poll {
    Won,
    Lost,
    Pending,
}

pub struct Raft {
    id: u64,
    cfg: Config,
    term: u64,
    vote: u64,
    commit: u64,
    role: Role,
    leader: Option<u64>,
    voters: BTreeSet<u64>,
    learners: BTreeSet<u64>,

    snap_index: u64,
    snap_term: u64,
    snap_voters: BTreeSet<u64>,
    snap_learners: BTreeSet<u64>,
    /// Entries after the snapshot point: log[i].index == snap_index + 1 + i.
    log: Vec<EntryMeta>,
    /// The last index the caller persisted (advance), and the last handed out (ready).
    persisted: u64,
    handed: u64,
    truncate_from: Option<u64>,
    pending_snapshot: Option<SnapshotMeta>,

    msgs: Vec<(u64, Message)>,
    election_elapsed: u64,
    heartbeat_elapsed: u64,
    timeout: u64,
    rng: u64,
    votes: BTreeMap<u64, bool>,

    prs: BTreeMap<u64, Progress>,
    pending_conf: u64,
    transferee: Option<u64>,
    transfer_elapsed: u64,

    read_seq: u64,
    reads: Vec<ReadReq>,
    reads_waiting: Vec<(u64, u64)>,
    acks: BTreeMap<u64, u64>,
    read_states: Vec<(u64, u64)>,
    snapshot_needed: Vec<u64>,

    prev_hard: HardState,
    prev_soft: (Role, Option<u64>),
    prev_membership: (Vec<u64>, Vec<u64>),
    reported_commit: u64,
}

fn splitmix(x: &mut u64) -> u64 {
    *x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

pub fn apply_to_sets(voters: &mut BTreeSet<u64>, learners: &mut BTreeSet<u64>, cc: ConfChange) {
    match cc {
        ConfChange::AddLearner(x) => {
            voters.remove(&x);
            learners.insert(x);
        }
        ConfChange::Promote(x) => {
            learners.remove(&x);
            voters.insert(x);
        }
        ConfChange::Remove(x) => {
            voters.remove(&x);
            learners.remove(&x);
        }
    }
}

impl Raft {
    /// `voters`/`learners`: the membership at the snapshot point (or any later committed
    /// one; the changes in the log are assignments, replayed up to the commit index).
    /// `snapshot`: (index, term) of the compaction point, (0, 0) for none. `log`: the
    /// persisted entries after it, contiguous.
    pub fn new(id: u64, voters: Vec<u64>, learners: Vec<u64>, hard: HardState, snapshot: (u64, u64), log: Vec<EntryMeta>, cfg: Config) -> Raft {
        assert!(id != 0, "raft: id 0 is reserved");
        for (i, e) in log.iter().enumerate() {
            assert_eq!(e.index, snapshot.0 + 1 + i as u64, "raft: the log must follow the snapshot without gaps");
        }
        let mut rng = cfg.seed ^ id.wrapping_mul(0xD6E8_FEB8_6659_FD93);
        splitmix(&mut rng);
        let snap_voters: BTreeSet<u64> = voters.into_iter().collect();
        let snap_learners: BTreeSet<u64> = learners.into_iter().filter(|l| !snap_voters.contains(l)).collect();
        let mut r = Raft {
            id,
            cfg,
            term: hard.term,
            vote: hard.vote,
            commit: snapshot.0,
            role: Role::Follower,
            leader: None,
            voters: snap_voters.clone(),
            learners: snap_learners.clone(),
            snap_index: snapshot.0,
            snap_term: snapshot.1,
            snap_voters,
            snap_learners,
            log,
            persisted: 0,
            handed: 0,
            truncate_from: None,
            pending_snapshot: None,
            msgs: Vec::new(),
            election_elapsed: 0,
            heartbeat_elapsed: 0,
            timeout: 0,
            rng,
            votes: BTreeMap::new(),
            prs: BTreeMap::new(),
            pending_conf: 0,
            transferee: None,
            transfer_elapsed: 0,
            read_seq: 0,
            reads: Vec::new(),
            reads_waiting: Vec::new(),
            acks: BTreeMap::new(),
            read_states: Vec::new(),
            snapshot_needed: Vec::new(),
            prev_hard: hard,
            prev_soft: (Role::Follower, None),
            prev_membership: (Vec::new(), Vec::new()),
            reported_commit: snapshot.0,
        };
        r.persisted = r.last_index();
        r.handed = r.persisted;
        let commit = hard.commit.max(r.snap_index).min(r.last_index());
        r.commit_to(commit);
        r.prev_membership = r.membership();
        r.reset_timeout();
        r
    }

    // ---- accessors

    pub fn id(&self) -> u64 {
        self.id
    }
    pub fn term(&self) -> u64 {
        self.term
    }
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn leader(&self) -> Option<u64> {
        self.leader
    }
    pub fn commit(&self) -> u64 {
        self.commit
    }
    pub fn hard_state(&self) -> HardState {
        HardState { term: self.term, vote: self.vote, commit: self.commit }
    }
    pub fn voters(&self) -> Vec<u64> {
        self.voters.iter().copied().collect()
    }
    pub fn learners(&self) -> Vec<u64> {
        self.learners.iter().copied().collect()
    }
    pub fn is_learner(&self) -> bool {
        self.learners.contains(&self.id)
    }
    pub fn progress(&self, id: u64) -> Option<&Progress> {
        self.prs.get(&id)
    }
    pub fn log(&self) -> &[EntryMeta] {
        &self.log
    }
    pub fn snapshot_meta(&self) -> SnapshotMeta {
        SnapshotMeta { index: self.snap_index, term: self.snap_term, voters: self.snap_voters.iter().copied().collect(), learners: self.snap_learners.iter().copied().collect() }
    }
    /// (index, term) of the compaction point.
    pub fn snap_point(&self) -> (u64, u64) {
        (self.snap_index, self.snap_term)
    }
    pub fn last_index(&self) -> u64 {
        self.log.last().map_or(self.snap_index, |e| e.index)
    }
    pub fn last_term(&self) -> u64 {
        self.log.last().map_or(self.snap_term, |e| e.term)
    }
    /// The term of the entry at `i`, if known (the snapshot point included).
    pub fn term_at(&self, i: u64) -> Option<u64> {
        if i == self.snap_index {
            return Some(self.snap_term);
        }
        if i < self.snap_index || i > self.last_index() {
            return None;
        }
        Some(self.log[(i - self.snap_index - 1) as usize].term)
    }
    pub fn entry(&self, i: u64) -> Option<&EntryMeta> {
        if i <= self.snap_index || i > self.last_index() {
            return None;
        }
        Some(&self.log[(i - self.snap_index - 1) as usize])
    }

    fn membership(&self) -> (Vec<u64>, Vec<u64>) {
        (self.voters(), self.learners())
    }
    fn quorum(&self) -> usize {
        self.voters.len() / 2 + 1
    }
    fn promotable(&self) -> bool {
        self.voters.contains(&self.id)
    }

    // ---- caller's events

    /// Logical time: the caller ticks every ~100 ms.
    pub fn tick(&mut self) {
        if self.role == Role::Leader {
            self.tick_leader();
            return;
        }
        self.election_elapsed += 1;
        if self.promotable() && self.election_elapsed >= self.timeout {
            self.election_elapsed = 0;
            debug!("raft {}: no word from a leader in term {} for {} ticks: an election", self.id, self.term, self.timeout);
            self.campaign(self.cfg.pre_vote, false);
        }
    }

    /// At start: a member alone in its set has no leader to wait for and leads at once, unless
    /// its log holds a membership change it does not know to be committed.
    pub fn campaign_alone(&mut self) {
        let alone = self.voters.len() == 1 && self.promotable();
        if alone && !self.log.iter().any(|e| e.index > self.commit && matches!(e.kind, EntryKind::Conf(_))) {
            self.campaign(false, false);
        }
    }

    /// Appends `n` entries of the current term; their indexes, for the caller's payloads.
    pub fn propose(&mut self, n: usize) -> Result<Vec<u64>, ProposeError> {
        self.check_leader()?;
        let idx: Vec<u64> = (0..n).map(|_| self.append(EntryKind::Normal)).collect();
        if !idx.is_empty() {
            self.bcast_append(false);
        }
        Ok(idx)
    }

    pub fn add_learner(&mut self, id: u64) -> Result<u64, ProposeError> {
        self.propose_conf(ConfChange::AddLearner(id))
    }
    pub fn promote(&mut self, id: u64) -> Result<u64, ProposeError> {
        self.propose_conf(ConfChange::Promote(id))
    }
    pub fn remove(&mut self, id: u64) -> Result<u64, ProposeError> {
        self.propose_conf(ConfChange::Remove(id))
    }

    /// One membership change at a time, and only once the leader has committed an entry of
    /// its term (the fix to single-server changes across leader changes). Its index.
    pub fn propose_conf(&mut self, cc: ConfChange) -> Result<u64, ProposeError> {
        self.check_leader()?;
        if self.pending_conf > self.commit || self.term_at(self.commit) != Some(self.term) {
            return Err(ProposeError::Busy);
        }
        let ok = match cc {
            ConfChange::AddLearner(x) => x != 0 && !self.voters.contains(&x) && !self.learners.contains(&x),
            ConfChange::Promote(x) => self.learners.contains(&x),
            ConfChange::Remove(x) => self.learners.contains(&x) || (self.voters.contains(&x) && self.voters.len() > 1),
        };
        if !ok {
            return Err(ProposeError::Invalid);
        }
        let i = self.append(EntryKind::Conf(cc));
        debug!("raft {}: membership change {cc:?} proposed at {i}", self.id);
        self.pending_conf = i;
        self.bcast_append(false);
        Ok(i)
    }

    /// A linearizable read: `(ctx, index)` comes back in `Ready::read_states` once the leader
    /// has confirmed with a quorum that it still leads (and has committed an entry of its
    /// term); the read may then be served once applied up to `index`. A request can be lost
    /// (a message dropped, a leader change): the caller retries after a timeout.
    pub fn read_index(&mut self, ctx: u64) -> Result<(), ProposeError> {
        if self.role == Role::Leader {
            self.leader_read(ctx, self.id);
            return Ok(());
        }
        match self.leader {
            Some(l) => {
                self.send(l, Body::ReadIndex { ctx });
                Ok(())
            }
            None => Err(ProposeError::NotLeader { leader_hint: None }),
        }
    }

    /// Hands leadership to `to` once its log is up to date (TimeoutNow); proposals are refused
    /// meanwhile; abandoned after an election timeout.
    pub fn transfer_leadership(&mut self, to: u64) -> Result<(), ProposeError> {
        if self.role != Role::Leader {
            return Err(ProposeError::NotLeader { leader_hint: self.leader });
        }
        if to == self.id {
            return Ok(());
        }
        if !self.voters.contains(&to) {
            return Err(ProposeError::Invalid);
        }
        debug!("raft {}: leadership of term {} handed to {to}", self.id, self.term);
        self.transferee = Some(to);
        self.transfer_elapsed = 0;
        let up_to_date = self.prs.get(&to).map_or(false, |p| p.match_index == self.last_index());
        if up_to_date {
            self.send(to, Body::TimeoutNow);
        } else {
            self.send_append(to, true);
        }
        Ok(())
    }

    /// The caller has a snapshot of the state at `index` (applied, so committed and
    /// persisted): the log up to it is dropped.
    pub fn compact(&mut self, index: u64) -> Result<(), &'static str> {
        if index <= self.snap_index {
            return Ok(());
        }
        if index > self.commit || index > self.persisted {
            return Err("raft: compacting past what is committed and persisted");
        }
        let n = (index - self.snap_index) as usize;
        let (mut v, mut l) = (self.snap_voters.clone(), self.snap_learners.clone());
        for e in &self.log[..n] {
            if let EntryKind::Conf(cc) = e.kind {
                apply_to_sets(&mut v, &mut l, cc);
            }
        }
        self.snap_term = self.term_at(index).unwrap();
        self.log.drain(..n);
        self.snap_index = index;
        self.snap_voters = v;
        self.snap_learners = l;
        Ok(())
    }

    /// The caller could not deliver the snapshot to `to`: retry from probing.
    pub fn report_snapshot(&mut self, to: u64, ok: bool) {
        if let Some(pr) = self.prs.get_mut(&to) {
            if pr.state == ProgressState::Snapshot && !ok {
                pr.state = ProgressState::Probe;
                pr.paused = false;
                pr.next_index = pr.match_index + 1;
            }
        }
    }

    pub fn has_ready(&self) -> bool {
        self.prev_soft != (self.role, self.leader)
            || self.prev_hard != self.hard_state()
            || self.pending_snapshot.is_some()
            || self.truncate_from.is_some()
            || self.last_index() > self.handed
            || !self.msgs.is_empty()
            || self.commit > self.reported_commit
            || !self.read_states.is_empty()
            || !self.snapshot_needed.is_empty()
            || self.prev_membership != self.membership()
    }

    pub fn ready(&mut self) -> Ready {
        let mut rd = Ready::default();
        let soft = (self.role, self.leader);
        if soft != self.prev_soft {
            rd.soft_state = Some(soft);
            self.prev_soft = soft;
        }
        let hs = self.hard_state();
        if hs != self.prev_hard {
            rd.hard_state = Some(hs);
            self.prev_hard = hs;
        }
        rd.snapshot = self.pending_snapshot.take();
        rd.truncate_from = self.truncate_from.take();
        let from = (self.handed - self.snap_index) as usize;
        rd.entries = self.log[from.min(self.log.len())..].to_vec();
        self.handed = self.last_index();
        rd.messages = std::mem::take(&mut self.msgs);
        if self.commit > self.reported_commit {
            rd.committed = Some(self.commit);
            self.reported_commit = self.commit;
        }
        rd.read_states = std::mem::take(&mut self.read_states);
        rd.snapshot_needed_for = std::mem::take(&mut self.snapshot_needed);
        let m = self.membership();
        if m != self.prev_membership {
            rd.membership = Some(m.clone());
            self.prev_membership = m;
        }
        rd
    }

    /// The last `Ready` is persisted (and its messages sent).
    pub fn advance(&mut self) {
        self.persisted = self.handed;
        if self.role == Role::Leader {
            let p = self.persisted;
            if let Some(pr) = self.prs.get_mut(&self.id) {
                pr.match_index = p;
                pr.next_index = p + 1;
            }
            if self.maybe_commit() {
                self.after_commit();
            }
        }
    }

    pub fn step(&mut self, m: Message) {
        use Body::*;
        if m.term > self.term {
            if let PreVote { .. } | RequestVote { .. } = m.body {
                let transfer = matches!(m.body, RequestVote { transfer: true, .. });
                let in_lease = self.cfg.check_quorum && self.leader.is_some() && self.election_elapsed < self.cfg.election_ticks;
                if in_lease && !transfer {
                    debug!("raft {}: a vote asked by {} for term {} ignored: the leader {:?} holds its lease", self.id, m.from, m.term, self.leader);
                    return;
                }
            }
            match m.body {
                PreVote { .. } | PreVoteResp { granted: true } => {}
                Append { .. } | Heartbeat { .. } | InstallSnapshot { .. } => self.become_follower(m.term, Some(m.from)),
                _ => self.become_follower(m.term, None),
            }
        } else if m.term < self.term {
            trace!("raft {}: a message of term {} from {} in term {}: stale", self.id, m.term, m.from, self.term);
            match m.body {
                // A stale leader learns the term and steps down (with PreVote/CheckQuorum a
                // node with a higher term could otherwise never rejoin).
                Append { .. } | Heartbeat { .. } if self.cfg.check_quorum || self.cfg.pre_vote => {
                    self.send(m.from, AppendResp { success: false, index: 0, hint_index: 0, hint_term: 0 });
                }
                PreVote { .. } => self.send(m.from, PreVoteResp { granted: false }),
                _ => {}
            }
            return;
        }
        let from = m.from;
        match m.body {
            PreVote { last_index, last_term } => {
                let granted = m.term > self.term && self.up_to_date(last_index, last_term);
                let t = if granted { m.term } else { self.term };
                debug!("raft {}: pre-vote for {from} in term {}: {}", self.id, m.term, if granted { "granted" } else { "refused" });
                self.send_t(from, t, PreVoteResp { granted });
            }
            RequestVote { last_index, last_term, .. } => {
                let can = self.vote == from || (self.vote == 0 && self.leader.is_none());
                let granted = can && self.up_to_date(last_index, last_term);
                if granted {
                    self.vote = from;
                    self.election_elapsed = 0;
                }
                debug!("raft {}: vote for {from} in term {}: {}{}", self.id, self.term, if granted { "granted" } else { "refused" },
                    if granted { String::new() } else if !can { format!(" (voted for {}, leader {:?})", self.vote, self.leader) } else { " (its log is behind)".to_string() });
                self.send(from, RequestVoteResp { granted });
            }
            PreVoteResp { granted } => {
                if self.role != Role::PreCandidate {
                    return;
                }
                if (granted && m.term == self.term + 1) || (!granted && m.term == self.term) {
                    match self.poll(from, granted) {
                        Poll::Won => {
                            debug!("raft {}: pre-vote for term {} won", self.id, self.term + 1);
                            self.campaign(false, false)
                        }
                        Poll::Lost => {
                            debug!("raft {}: pre-vote for term {} lost", self.id, self.term + 1);
                            self.become_follower(self.term, None)
                        }
                        Poll::Pending => {}
                    }
                }
            }
            RequestVoteResp { granted } => {
                if self.role != Role::Candidate {
                    return;
                }
                match self.poll(from, granted) {
                    Poll::Won => {
                        debug!("raft {}: election of term {} won", self.id, self.term);
                        self.become_leader()
                    }
                    Poll::Lost => {
                        debug!("raft {}: election of term {} lost", self.id, self.term);
                        self.become_follower(self.term, None)
                    }
                    Poll::Pending => {}
                }
            }
            Append { prev_index, prev_term, entries, commit } => {
                if self.role == Role::Leader {
                    return;
                }
                self.follow(from);
                trace!("raft {}: append from {from}: {} entries after {prev_index}, commit {commit}", self.id, entries.len());
                self.handle_append(from, prev_index, prev_term, entries, commit);
            }
            Heartbeat { commit, ctx } => {
                if self.role == Role::Leader {
                    return;
                }
                self.follow(from);
                trace!("raft {}: heartbeat from {from}, commit {commit}", self.id);
                let c = commit.min(self.last_index());
                self.commit_to(c);
                self.send(from, HeartbeatResp { ctx });
            }
            InstallSnapshot { index, term, voters, learners } => {
                if self.role == Role::Leader {
                    return;
                }
                self.follow(from);
                debug!("raft {}: a snapshot at {index} (term {term}) offered by {from}", self.id);
                self.handle_snapshot(from, index, term, voters, learners);
            }
            AppendResp { success, index, hint_index, hint_term } => self.handle_append_resp(from, success, index, hint_index, hint_term),
            HeartbeatResp { ctx } => self.handle_heartbeat_resp(from, ctx),
            SnapshotResp { index } => self.handle_snapshot_resp(from, index),
            TimeoutNow => {
                if self.role != Role::Leader && self.promotable() {
                    debug!("raft {}: leadership handed over by {from}: campaigning", self.id);
                    self.campaign(false, true);
                }
            }
            ReadIndex { ctx } => {
                if self.role == Role::Leader {
                    self.leader_read(ctx, from);
                }
            }
            ReadIndexResp { ctx, index } => self.read_states.push((ctx, index)),
        }
    }

    // ---- internals

    fn check_leader(&self) -> Result<(), ProposeError> {
        if self.role != Role::Leader {
            return Err(ProposeError::NotLeader { leader_hint: self.leader });
        }
        if self.transferee.is_some() {
            return Err(ProposeError::Busy);
        }
        Ok(())
    }

    fn reset_timeout(&mut self) {
        let e = self.cfg.election_ticks.max(1);
        self.timeout = e + splitmix(&mut self.rng) % e;
    }

    fn send(&mut self, to: u64, body: Body) {
        let t = self.term;
        self.send_t(to, t, body);
    }
    fn send_t(&mut self, to: u64, term: u64, body: Body) {
        self.msgs.push((to, Message { from: self.id, term, body }));
    }

    fn append(&mut self, kind: EntryKind) -> u64 {
        let index = self.last_index() + 1;
        self.log.push(EntryMeta { index, term: self.term, kind });
        index
    }

    fn up_to_date(&self, last_index: u64, last_term: u64) -> bool {
        last_term > self.last_term() || (last_term == self.last_term() && last_index >= self.last_index())
    }

    fn poll(&mut self, from: u64, granted: bool) -> Poll {
        if self.voters.contains(&from) {
            self.votes.entry(from).or_insert(granted);
        }
        let yes = self.votes.iter().filter(|(v, g)| **g && self.voters.contains(v)).count();
        let no = self.votes.iter().filter(|(v, g)| !**g && self.voters.contains(v)).count();
        let q = self.quorum();
        if yes >= q {
            Poll::Won
        } else if no > self.voters.len() - q {
            Poll::Lost
        } else {
            Poll::Pending
        }
    }

    fn reset_leader_state(&mut self) {
        self.votes.clear();
        self.prs.clear();
        self.transferee = None;
        self.reads.clear();
        self.reads_waiting.clear();
        self.acks.clear();
        self.heartbeat_elapsed = 0;
        self.election_elapsed = 0;
        self.reset_timeout();
    }

    fn become_follower(&mut self, term: u64, leader: Option<u64>) {
        if term != self.term {
            self.term = term;
            self.vote = 0;
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.reset_leader_state();
    }

    /// A message of the current term from its leader.
    fn follow(&mut self, from: u64) {
        if self.role != Role::Follower || self.leader != Some(from) {
            self.become_follower(self.term, Some(from));
        }
        self.election_elapsed = 0;
    }

    fn campaign(&mut self, pre: bool, transfer: bool) {
        if !self.promotable() {
            return;
        }
        self.reset_leader_state();
        self.leader = None;
        let t = if pre {
            self.role = Role::PreCandidate;
            self.term + 1
        } else {
            self.role = Role::Candidate;
            self.term += 1;
            self.vote = self.id;
            self.term
        };
        debug!("raft {}: {} for term {t}, last entry {} of term {}", self.id, if pre { "pre-vote" } else { "campaign" }, self.last_index(), self.last_term());
        self.votes.insert(self.id, true);
        if let Poll::Won = self.poll(self.id, true) {
            if pre {
                self.campaign(false, transfer);
            } else {
                self.become_leader();
            }
            return;
        }
        let (li, lt) = (self.last_index(), self.last_term());
        let peers: Vec<u64> = self.voters.iter().copied().filter(|v| *v != self.id).collect();
        for p in peers {
            let body = if pre { Body::PreVote { last_index: li, last_term: lt } } else { Body::RequestVote { last_index: li, last_term: lt, transfer } };
            self.send_t(p, t, body);
        }
    }

    fn become_leader(&mut self) {
        self.reset_leader_state();
        self.role = Role::Leader;
        self.leader = Some(self.id);
        let next = self.last_index() + 1;
        let members: Vec<u64> = self.voters.iter().chain(self.learners.iter()).copied().collect();
        for m in members {
            self.prs.insert(m, Progress::new(next));
        }
        let p = self.persisted;
        let me = self.prs.entry(self.id).or_insert_with(|| Progress::new(next));
        me.match_index = p;
        me.next_index = p + 1;
        me.state = ProgressState::Replicate;
        me.recent_active = true;
        // An uncommitted change of an earlier term counts as pending.
        self.pending_conf = self.last_index();
        self.append(EntryKind::Noop);
        self.bcast_append(true);
    }

    fn tick_leader(&mut self) {
        self.heartbeat_elapsed += 1;
        self.election_elapsed += 1;
        if self.transferee.is_some() {
            self.transfer_elapsed += 1;
            if self.transfer_elapsed >= self.cfg.election_ticks {
                self.transferee = None;
            }
        }
        if self.election_elapsed >= self.cfg.election_ticks {
            self.election_elapsed = 0;
            if self.cfg.check_quorum {
                let id = self.id;
                let active = self.voters.iter().filter(|v| **v == id || self.prs.get(v).map_or(false, |p| p.recent_active)).count();
                for (pid, pr) in self.prs.iter_mut() {
                    pr.recent_active = *pid == id;
                }
                if active < self.quorum() {
                    debug!("raft {}: {active} of {} voters heard from in an election timeout, less than a quorum: stepping down", self.id, self.voters.len());
                    self.become_follower(self.term, None);
                    return;
                }
            }
        }
        let e = self.cfg.election_ticks;
        for pr in self.prs.values_mut() {
            if pr.state == ProgressState::Snapshot {
                pr.snap_elapsed += 1;
                if pr.snap_elapsed >= e {
                    pr.state = ProgressState::Probe;
                    pr.paused = false;
                    pr.next_index = pr.match_index + 1;
                }
            }
        }
        if self.heartbeat_elapsed >= self.cfg.heartbeat_ticks {
            self.heartbeat_elapsed = 0;
            self.bcast_heartbeat();
        }
    }

    fn peers(&self) -> Vec<u64> {
        self.prs.keys().copied().filter(|p| *p != self.id).collect()
    }

    fn bcast_append(&mut self, allow_empty: bool) {
        for p in self.peers() {
            self.send_append(p, allow_empty);
        }
    }

    fn bcast_heartbeat(&mut self) {
        let ctx = self.read_seq;
        trace!("raft {}: heartbeat to {:?} in term {}, commit {}", self.id, self.peers(), self.term, self.commit);
        for p in self.peers() {
            let commit = self.prs[&p].match_index.min(self.commit);
            self.send(p, Body::Heartbeat { commit, ctx });
        }
    }

    /// Sends what `to` lacks; false if nothing was sent.
    fn send_append(&mut self, to: u64, allow_empty: bool) -> bool {
        let last = self.last_index();
        let (max_msg, max_inflight) = (self.cfg.max_entries_per_msg.max(1), self.cfg.max_inflight.max(1));
        let Some(pr) = self.prs.get(&to) else { return false };
        let (state, paused, next, matched) = (pr.state, pr.paused, pr.next_index, pr.match_index);
        if state == ProgressState::Snapshot || (state == ProgressState::Probe && paused) {
            return false;
        }
        let next = next.min(last + 1).max(1);
        let prev = next - 1;
        let Some(prev_term) = self.term_at(prev) else {
            // Behind the compaction point.
            let (index, term) = (self.snap_index, self.snap_term);
            debug!("raft {}: {to} needs entry {prev}, compacted: sending the snapshot at {index}", self.id);
            let pr = self.prs.get_mut(&to).unwrap();
            pr.state = ProgressState::Snapshot;
            pr.pending_snapshot = index;
            pr.snap_elapsed = 0;
            let voters = self.snap_voters.iter().copied().collect();
            let learners = self.snap_learners.iter().copied().collect();
            self.send(to, Body::InstallSnapshot { index, term, voters, learners });
            self.snapshot_needed.push(to);
            return true;
        };
        let mut hi = last.min(prev + max_msg);
        if state == ProgressState::Replicate {
            if prev >= matched + max_inflight {
                return false;
            }
            hi = hi.min(matched + max_inflight);
        }
        let entries: Vec<EntryMeta> = if hi > prev { self.log[(prev - self.snap_index) as usize..(hi - self.snap_index) as usize].to_vec() } else { Vec::new() };
        // An empty Append only to carry the commit index (allow_empty) or to probe.
        if entries.is_empty() && !allow_empty && (state == ProgressState::Replicate || matched >= prev) {
            return false;
        }
        let pr = self.prs.get_mut(&to).unwrap();
        pr.next_index = next;
        match state {
            ProgressState::Replicate => {
                if let Some(e) = entries.last() {
                    pr.next_index = e.index + 1;
                }
            }
            _ => pr.paused = true,
        }
        let commit = self.commit;
        self.send(to, Body::Append { prev_index: prev, prev_term, entries, commit });
        true
    }

    /// The largest index <= `index` whose term is <= `term` (or the compaction point).
    fn find_conflict_by_term(&self, index: u64, term: u64) -> u64 {
        let mut i = index.min(self.last_index());
        while i > self.snap_index {
            if self.term_at(i).unwrap() <= term {
                break;
            }
            i -= 1;
        }
        i
    }

    fn truncate(&mut self, from: u64) {
        assert!(from > self.commit, "raft: truncating committed entries");
        self.log.truncate((from - self.snap_index - 1) as usize);
        if from <= self.handed {
            self.truncate_from = Some(self.truncate_from.map_or(from, |t| t.min(from)));
            self.handed = from - 1;
            self.persisted = self.persisted.min(from - 1);
        }
    }

    fn handle_append(&mut self, from: u64, mut prev_index: u64, mut prev_term: u64, mut entries: Vec<EntryMeta>, commit: u64) {
        // What is committed matches the leader's log: skip it.
        if prev_index < self.commit {
            let skip = (self.commit - prev_index) as usize;
            if entries.len() <= skip {
                let c = self.commit;
                self.send(from, Body::AppendResp { success: true, index: c, hint_index: 0, hint_term: 0 });
                return;
            }
            entries.drain(..skip);
            prev_index = self.commit;
            prev_term = self.term_at(prev_index).unwrap();
        }
        if self.term_at(prev_index) != Some(prev_term) {
            let hint_index = self.find_conflict_by_term(prev_index.min(self.last_index()), prev_term);
            let hint_term = self.term_at(hint_index).unwrap_or(0);
            debug!("raft {}: append from {from} after {prev_index} (term {prev_term}) refused: the logs differ there, hint {hint_index} (term {hint_term})", self.id);
            self.send(from, Body::AppendResp { success: false, index: prev_index, hint_index, hint_term });
            return;
        }
        let last_new = prev_index + entries.len() as u64;
        for (k, e) in entries.iter().enumerate() {
            match self.term_at(e.index) {
                Some(t) if t == e.term => continue,
                Some(_) => {
                    debug!("raft {}: entries from {} replaced by the leader's of term {}", self.id, e.index, e.term);
                    self.truncate(e.index);
                    self.log.extend_from_slice(&entries[k..]);
                }
                None => self.log.extend_from_slice(&entries[k..]),
            }
            break;
        }
        self.commit_to(commit.min(last_new));
        self.send(from, Body::AppendResp { success: true, index: last_new, hint_index: 0, hint_term: 0 });
    }

    fn handle_snapshot(&mut self, from: u64, index: u64, term: u64, voters: Vec<u64>, learners: Vec<u64>) {
        if index <= self.commit {
            let c = self.commit;
            self.send(from, Body::SnapshotResp { index: c });
            return;
        }
        if self.term_at(index) == Some(term) {
            // The log has it: the snapshot is not needed.
            self.commit_to(index);
            self.send(from, Body::SnapshotResp { index });
            return;
        }
        self.log.clear();
        self.snap_index = index;
        self.snap_term = term;
        self.snap_voters = voters.iter().copied().collect();
        self.snap_learners = learners.iter().copied().filter(|l| !self.snap_voters.contains(l)).collect();
        self.voters = self.snap_voters.clone();
        self.learners = self.snap_learners.clone();
        self.commit = index;
        self.reported_commit = index;
        self.persisted = index;
        self.handed = index;
        self.truncate_from = None;
        self.pending_snapshot = Some(SnapshotMeta { index, term, voters, learners });
        self.send(from, Body::SnapshotResp { index });
    }

    fn handle_append_resp(&mut self, from: u64, success: bool, index: u64, hint_index: u64, hint_term: u64) {
        if self.role != Role::Leader {
            return;
        }
        let last = self.last_index();
        let Some(pr) = self.prs.get_mut(&from) else { return };
        pr.recent_active = true;
        if success {
            if index > pr.match_index {
                pr.match_index = index;
            }
            pr.next_index = pr.next_index.max(index + 1);
            match pr.state {
                ProgressState::Probe => {
                    pr.state = ProgressState::Replicate;
                    pr.paused = false;
                    pr.next_index = pr.match_index + 1;
                }
                ProgressState::Snapshot if pr.match_index >= pr.pending_snapshot => {
                    pr.state = ProgressState::Replicate;
                    pr.next_index = pr.match_index + 1;
                }
                _ => {}
            }
            let caught_up = pr.match_index == last;
            if self.maybe_commit() {
                self.after_commit();
            }
            if self.role != Role::Leader {
                return;
            }
            while self.send_append(from, false) {
                if self.prs.get(&from).map_or(true, |p| p.state != ProgressState::Replicate) {
                    break;
                }
            }
            if caught_up && self.transferee == Some(from) {
                self.send(from, Body::TimeoutNow);
            }
        } else {
            if index <= pr.match_index || pr.state == ProgressState::Snapshot {
                return;
            }
            if pr.state == ProgressState::Probe && index + 1 != pr.next_index {
                return;
            }
            let probe = self.find_conflict_by_term(hint_index, hint_term);
            let pr = self.prs.get_mut(&from).unwrap();
            pr.next_index = (pr.match_index + 1).max(index.min(probe + 1));
            debug!("raft {}: {from} refused the append after {index}: probing from {}", self.id, pr.next_index);
            pr.state = ProgressState::Probe;
            pr.paused = false;
            self.send_append(from, true);
        }
    }

    fn handle_heartbeat_resp(&mut self, from: u64, ctx: u64) {
        if self.role != Role::Leader {
            return;
        }
        let last = self.last_index();
        let Some(pr) = self.prs.get_mut(&from) else { return };
        pr.recent_active = true;
        match pr.state {
            ProgressState::Probe => pr.paused = false,
            // No progress since the last heartbeat: what was in flight is lost, resend.
            ProgressState::Replicate if pr.match_index < last && pr.match_index == pr.hb_match => pr.next_index = pr.match_index + 1,
            _ => {}
        }
        pr.hb_match = pr.match_index;
        if pr.match_index < last {
            self.send_append(from, false);
        }
        if self.voters.contains(&from) {
            let a = self.acks.entry(from).or_insert(0);
            *a = (*a).max(ctx);
        }
        self.release_reads();
    }

    fn handle_snapshot_resp(&mut self, from: u64, index: u64) {
        if self.role != Role::Leader {
            return;
        }
        let Some(pr) = self.prs.get_mut(&from) else { return };
        pr.recent_active = true;
        pr.match_index = pr.match_index.max(index);
        pr.next_index = pr.match_index + 1;
        pr.state = ProgressState::Probe;
        pr.paused = false;
        if self.maybe_commit() {
            self.after_commit();
        }
        if self.role == Role::Leader {
            self.send_append(from, false);
        }
    }

    fn quorum_match(&self) -> u64 {
        let mut m: Vec<u64> = self.voters.iter().map(|v| self.prs.get(v).map_or(0, |p| p.match_index)).collect();
        m.sort_unstable_by(|a, b| b.cmp(a));
        m[self.quorum() - 1]
    }

    /// Commits by counting, only an entry of the leader's term (older ones go with it).
    fn maybe_commit(&mut self) -> bool {
        let mut advanced = false;
        while self.role == Role::Leader && !self.voters.is_empty() {
            let q = self.quorum_match();
            if q > self.commit && self.term_at(q) == Some(self.term) {
                self.commit_to(q);
                advanced = true;
            } else {
                break;
            }
        }
        advanced
    }

    /// A leader's commit moved: tell the followers, and step down if removed.
    fn after_commit(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        self.bcast_append(true);
        if !self.voters.contains(&self.id) {
            let last = self.last_index();
            let best = self.voters.iter().copied().find(|v| self.prs.get(v).map_or(false, |p| p.match_index == last));
            if let Some(b) = best {
                self.send(b, Body::TimeoutNow);
            }
            self.become_follower(self.term, None);
        }
    }

    fn commit_to(&mut self, idx: u64) {
        if idx <= self.commit {
            return;
        }
        let old = self.commit;
        self.commit = idx;
        for i in old + 1..=idx {
            if let Some(EntryKind::Conf(cc)) = self.entry(i).map(|e| e.kind) {
                self.apply_conf(cc);
            }
        }
        if self.role == Role::Leader && self.term_at(self.commit) == Some(self.term) && !self.reads_waiting.is_empty() {
            for (ctx, origin) in std::mem::take(&mut self.reads_waiting) {
                self.leader_read(ctx, origin);
            }
        }
    }

    fn apply_conf(&mut self, cc: ConfChange) {
        debug!("raft {}: membership change {cc:?} committed", self.id);
        apply_to_sets(&mut self.voters, &mut self.learners, cc);
        if self.role != Role::Leader {
            return;
        }
        let next = self.last_index() + 1;
        match cc {
            ConfChange::AddLearner(x) | ConfChange::Promote(x) => {
                self.prs.entry(x).or_insert_with(|| Progress::new(next));
            }
            ConfChange::Remove(x) => {
                if x != self.id {
                    self.prs.remove(&x);
                    self.acks.remove(&x);
                }
                if self.transferee == Some(x) {
                    self.transferee = None;
                }
            }
        }
        self.release_reads();
    }

    fn leader_read(&mut self, ctx: u64, origin: u64) {
        if self.term_at(self.commit) != Some(self.term) {
            self.reads_waiting.push((ctx, origin));
            return;
        }
        let index = self.commit;
        if self.voters.len() == 1 && self.voters.contains(&self.id) {
            self.deliver_read(ctx, origin, index);
            return;
        }
        self.read_seq += 1;
        let seq = self.read_seq;
        self.reads.push(ReadReq { ctx, origin, index, seq });
        self.bcast_heartbeat();
    }

    fn release_reads(&mut self) {
        while let Some(r) = self.reads.first() {
            let id = self.id;
            let n = self.voters.iter().filter(|v| **v == id || self.acks.get(v).map_or(false, |a| *a >= r.seq)).count();
            if n < self.quorum() {
                break;
            }
            let r = self.reads.remove(0);
            self.deliver_read(r.ctx, r.origin, r.index);
        }
    }

    fn deliver_read(&mut self, ctx: u64, origin: u64, index: u64) {
        if origin == self.id {
            self.read_states.push((ctx, index));
        } else {
            self.send(origin, Body::ReadIndexResp { ctx, index });
        }
    }
}

#[cfg(test)]
mod tests {
    //! A deterministic network of Raft nodes: message delay (hence reordering), drop,
    //! duplication, partitions, crashes and restarts from what was persisted. The Raft
    //! invariants are checked after every step.
    use super::*;
    use std::collections::HashMap;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            splitmix(&mut self.0)
        }
        fn below(&mut self, n: u64) -> u64 {
            if n == 0 {
                0
            } else {
                self.next() % n
            }
        }
        fn chance(&mut self, p: f64) -> bool {
            ((self.next() >> 11) as f64 / (1u64 << 53) as f64) < p
        }
    }

    fn mix(h: u64, i: u64, t: u64, p: u64) -> u64 {
        let mut x = h ^ i.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ t.wrapping_mul(0xC2B2_AE3D_27D4_EB4F) ^ p.wrapping_mul(0x1656_67B1_9E37_79F9);
        splitmix(&mut x)
    }

    #[derive(Clone, Default)]
    struct Disk {
        hard: HardState,
        snap: SnapshotMeta,
        snap_hash: u64,
        log: Vec<EntryMeta>,
    }

    struct Node {
        raft: Raft,
        disk: Disk,
        alive: bool,
        applied: u64,
        hash: u64,
        incoming: BTreeMap<u64, u64>,
        snapshots_installed: u32,
        truncations: u32,
        last_commit: u64,
        ever_campaigned: bool,
    }

    #[derive(Clone, Copy)]
    struct Faults {
        drop: f64,
        dup: f64,
        max_delay: u64,
        tick_skip: f64,
    }
    const CALM: Faults = Faults { drop: 0.0, dup: 0.0, max_delay: 1, tick_skip: 0.0 };
    const ROUGH: Faults = Faults { drop: 0.05, dup: 0.05, max_delay: 4, tick_skip: 0.1 };

    struct Packet {
        at: u64,
        seq: u64,
        to: u64,
        msg: Message,
        snap: Option<u64>,
    }

    struct Sim {
        nodes: BTreeMap<u64, Node>,
        cfg: Config,
        net: Vec<Packet>,
        now: u64,
        seq: u64,
        rng: Rng,
        faults: Faults,
        group: BTreeMap<u64, u32>,
        compact_every: u64,
        /// term -> the leader of that term (Election Safety).
        leaders: BTreeMap<u64, u64>,
        /// index -> (entry term, lowest term of a node that applied it).
        committed: BTreeMap<u64, (u64, u64)>,
        /// index -> the state machine's hash after applying it (State Machine Safety).
        hashes: BTreeMap<u64, u64>,
        payloads: HashMap<(u64, u64), u64>,
        reads: HashMap<u64, u64>,
        reads_done: Vec<(u64, u64, u64)>,
        next_ctx: u64,
        snap_sent: Vec<(u64, u64)>,
    }

    fn cfg(seed: u64) -> Config {
        Config { election_ticks: 10, heartbeat_ticks: 2, check_quorum: true, pre_vote: true, max_inflight: 8, max_entries_per_msg: 4, seed }
    }

    impl Sim {
        /// Voters 1..=voters, and `extra` more nodes that are not members (yet).
        fn new(voters: u64, extra: u64, seed: u64, faults: Faults) -> Sim {
            let vs: Vec<u64> = (1..=voters).collect();
            let mut nodes = BTreeMap::new();
            let mut rng = Rng(seed ^ 0x5EED);
            for id in 1..=voters + extra {
                let c = cfg(rng.next());
                let disk = Disk { snap: SnapshotMeta { index: 0, term: 0, voters: vs.clone(), learners: vec![] }, ..Default::default() };
                let raft = Raft::new(id, vs.clone(), vec![], HardState::default(), (0, 0), vec![], c);
                nodes.insert(id, Node { raft, disk, alive: true, applied: 0, hash: 0, incoming: BTreeMap::new(), snapshots_installed: 0, truncations: 0, last_commit: 0, ever_campaigned: false });
            }
            let group = nodes.keys().map(|k| (*k, 0)).collect();
            Sim {
                nodes,
                cfg: cfg(seed),
                net: vec![],
                now: 0,
                seq: 0,
                rng,
                faults,
                group,
                compact_every: 1_000_000,
                leaders: BTreeMap::new(),
                committed: BTreeMap::new(),
                hashes: BTreeMap::new(),
                payloads: HashMap::new(),
                reads: HashMap::new(),
                reads_done: vec![],
                next_ctx: 1,
                snap_sent: vec![],
            }
        }

        fn r(&self, id: u64) -> &Raft {
            &self.nodes[&id].raft
        }
        fn rm(&mut self, id: u64) -> &mut Raft {
            &mut self.nodes.get_mut(&id).unwrap().raft
        }
        fn ids(&self) -> Vec<u64> {
            self.nodes.keys().copied().collect()
        }
        fn alive(&self, id: u64) -> bool {
            self.nodes[&id].alive
        }

        /// The alive leader of the highest term.
        fn leader(&self) -> Option<u64> {
            self.nodes.iter().filter(|(_, n)| n.alive && n.raft.role() == Role::Leader).max_by_key(|(_, n)| n.raft.term()).map(|(id, _)| *id)
        }
        /// A leader that has committed an entry of its term.
        fn ready_leader(&self) -> Option<u64> {
            self.leader().filter(|l| {
                let r = self.r(*l);
                r.term_at(r.commit()) == Some(r.term())
            })
        }

        fn send(&mut self, to: u64, msg: Message, snap: Option<u64>) {
            if self.rng.chance(self.faults.drop) {
                return;
            }
            let copies = if self.rng.chance(self.faults.dup) { 2 } else { 1 };
            for _ in 0..copies {
                let at = self.now + 1 + self.rng.below(self.faults.max_delay);
                self.seq += 1;
                self.net.push(Packet { at, seq: self.seq, to, msg: msg.clone(), snap });
            }
        }

        fn deliver(&mut self) {
            let now = self.now;
            let (mut due, rest): (Vec<Packet>, Vec<Packet>) = std::mem::take(&mut self.net).into_iter().partition(|p| p.at <= now);
            self.net = rest;
            due.sort_by_key(|p| (p.at, p.seq));
            for p in due {
                if self.group.get(&p.msg.from) != self.group.get(&p.to) {
                    continue;
                }
                let Some(n) = self.nodes.get_mut(&p.to) else { continue };
                if !n.alive {
                    continue;
                }
                if let (Some(h), Body::InstallSnapshot { index, .. }) = (p.snap, &p.msg.body) {
                    n.incoming.insert(*index, h);
                }
                n.raft.step(p.msg);
            }
        }

        fn process(&mut self, id: u64) {
            loop {
                let compact_every = self.compact_every;
                let n = self.nodes.get_mut(&id).unwrap();
                if !n.alive || !n.raft.has_ready() {
                    return;
                }
                let rd = n.raft.ready();
                if let Some((role, _)) = rd.soft_state {
                    if role != Role::Follower {
                        n.ever_campaigned = true;
                    }
                }
                let mut installed = None;
                if let Some(s) = &rd.snapshot {
                    let h = *n.incoming.get(&s.index).expect("the snapshot's data came with it");
                    n.disk.log.clear();
                    n.disk.snap = s.clone();
                    n.disk.snap_hash = h;
                    n.applied = s.index;
                    n.hash = h;
                    n.snapshots_installed += 1;
                    installed = Some((s.index, h));
                }
                if let Some(t) = rd.truncate_from {
                    assert!(t > n.disk.hard.commit, "node {id}: truncating at {t}, committed {}", n.disk.hard.commit);
                    n.disk.log.retain(|e| e.index < t);
                    n.truncations += 1;
                }
                for e in &rd.entries {
                    let last = n.disk.log.last().map_or(n.disk.snap.index, |l| l.index);
                    assert_eq!(e.index, last + 1, "node {id}: entries appended out of order");
                    n.disk.log.push(*e);
                }
                if let Some(h) = rd.hard_state {
                    n.disk.hard = h;
                }
                let mut out = vec![];
                for (to, m) in rd.messages {
                    let snap = if let Body::InstallSnapshot { index, .. } = m.body {
                        assert_eq!(index, n.disk.snap.index, "the snapshot sent is the one on disk");
                        Some(n.disk.snap_hash)
                    } else {
                        None
                    };
                    out.push((to, m, snap));
                }
                let mut applied = vec![];
                if let Some(c) = rd.committed {
                    while n.applied < c {
                        let i = n.applied + 1;
                        let e = n.disk.log[(i - n.disk.snap.index - 1) as usize];
                        assert_eq!(e.index, i);
                        let p = match e.kind {
                            EntryKind::Normal => self.payloads[&(i, e.term)],
                            EntryKind::Noop => 0xA,
                            EntryKind::Conf(cc) => match cc {
                                ConfChange::AddLearner(x) => 0x100 + x,
                                ConfChange::Promote(x) => 0x200 + x,
                                ConfChange::Remove(x) => 0x300 + x,
                            },
                        };
                        n.hash = mix(n.hash, i, e.term, p);
                        n.applied = i;
                        applied.push((i, e.term, n.hash));
                    }
                }
                let term = n.raft.term();
                let reads: Vec<(u64, u64)> = rd.read_states.clone();
                n.raft.advance();
                if n.applied >= n.disk.snap.index + compact_every {
                    let a = n.applied;
                    n.raft.compact(a).unwrap();
                    n.disk.log.retain(|e| e.index > a);
                    n.disk.snap = n.raft.snapshot_meta();
                    n.disk.snap_hash = n.hash;
                    assert_eq!(n.disk.snap.index, a);
                }
                for p in &rd.snapshot_needed_for {
                    self.snap_sent.push((id, *p));
                }
                if let Some((i, h)) = installed {
                    let g = *self.hashes.get(&i).expect("a snapshot is of applied state");
                    assert_eq!(g, h, "node {id}: snapshot at {i} differs from the state machine");
                }
                for (i, t, h) in applied {
                    let c = self.committed.entry(i).or_insert((t, term));
                    assert_eq!(c.0, t, "State Machine Safety: node {id} applied term {t} at {i}, another applied term {}", c.0);
                    c.1 = c.1.min(term);
                    let g = *self.hashes.entry(i).or_insert(h);
                    assert_eq!(g, h, "State Machine Safety: node {id} diverged at {i}");
                }
                for (ctx, index) in reads {
                    let need = *self.reads.get(&ctx).expect("a read that was asked");
                    assert!(index >= need, "ReadIndex: node {id} read {ctx} at {index}, but {need} was committed when it was asked");
                    self.reads_done.push((id, ctx, index));
                }
                for (to, m, snap) in out {
                    self.send(to, m, snap);
                }
            }
        }

        fn step(&mut self) {
            self.now += 1;
            for id in self.ids() {
                if self.alive(id) && !self.rng.chance(self.faults.tick_skip) {
                    self.rm(id).tick();
                }
            }
            self.deliver();
            for id in self.ids() {
                self.process(id);
            }
            self.check();
        }

        fn run(&mut self, steps: u64) {
            for _ in 0..steps {
                self.step();
            }
        }

        fn run_until(&mut self, max: u64, f: impl Fn(&Sim) -> bool) -> bool {
            for _ in 0..max {
                if f(self) {
                    return true;
                }
                self.step();
            }
            f(self)
        }

        fn check(&mut self) {
            let alive: Vec<u64> = self.ids().into_iter().filter(|i| self.alive(*i)).collect();
            for &id in &alive {
                let r = &self.nodes[&id].raft;
                // Election Safety.
                if r.role() == Role::Leader {
                    let l = *self.leaders.entry(r.term()).or_insert(id);
                    assert_eq!(l, id, "Election Safety: two leaders in term {}", r.term());
                    // Leader Completeness: what was committed in an earlier term is in its log.
                    let (si, st) = r.snap_point();
                    for (&i, &(t, obs)) in &self.committed {
                        if obs < r.term() && i >= si {
                            let have = if i == si { Some(st) } else { r.term_at(i) };
                            assert_eq!(have, Some(t), "Leader Completeness: leader {id} of term {} lacks {i}@{t}", r.term());
                        }
                    }
                }
                assert!(r.commit() <= r.last_index());
                let n = self.nodes.get_mut(&id).unwrap();
                assert!(n.raft.commit() >= n.last_commit, "node {id}: commit went back");
                n.last_commit = n.raft.commit();
            }
            // Log Matching.
            for (k, &a) in alive.iter().enumerate() {
                for &b in &alive[k + 1..] {
                    let (ra, rb) = (self.r(a), self.r(b));
                    let lo = ra.snap_point().0.max(rb.snap_point().0);
                    let mut i = ra.last_index().min(rb.last_index());
                    while i > lo {
                        if ra.term_at(i) == rb.term_at(i) {
                            for j in lo + 1..i {
                                assert_eq!(ra.term_at(j), rb.term_at(j), "Log Matching: {a} and {b} agree at {i} but not at {j}");
                            }
                            break;
                        }
                        i -= 1;
                    }
                }
            }
        }

        fn propose(&mut self, id: u64, n: usize) -> Result<Vec<u64>, ProposeError> {
            let idx = self.rm(id).propose(n)?;
            let term = self.r(id).term();
            for i in &idx {
                let p = self.rng.next();
                self.payloads.insert((*i, term), p);
            }
            Ok(idx)
        }

        fn read(&mut self, id: u64) -> u64 {
            let ctx = self.next_ctx;
            self.next_ctx += 1;
            let need = self.committed.keys().next_back().copied().unwrap_or(0);
            self.reads.insert(ctx, need);
            let _ = self.rm(id).read_index(ctx);
            ctx
        }
        fn read_done(&self, ctx: u64) -> bool {
            self.reads_done.iter().any(|r| r.1 == ctx)
        }

        fn crash(&mut self, id: u64) {
            self.nodes.get_mut(&id).unwrap().alive = false;
        }
        fn restart(&mut self, id: u64) {
            let mut c = self.cfg.clone();
            c.seed = self.rng.next();
            let n = self.nodes.get_mut(&id).unwrap();
            let d = n.disk.clone();
            n.raft = Raft::new(id, d.snap.voters.clone(), d.snap.learners.clone(), d.hard, (d.snap.index, d.snap.term), d.log.clone(), c);
            n.alive = true;
            n.applied = d.snap.index;
            n.hash = d.snap_hash;
            n.incoming.clear();
            n.last_commit = n.raft.commit();
        }
        fn isolate(&mut self, ids: &[u64]) {
            for (id, g) in self.group.iter_mut() {
                *g = if ids.contains(id) { 1 } else { 0 };
            }
        }
        fn heal(&mut self) {
            for g in self.group.values_mut() {
                *g = 0;
            }
        }

        fn elect(&mut self) -> u64 {
            assert!(self.run_until(300, |s| s.ready_leader().is_some()), "no leader elected");
            self.ready_leader().unwrap()
        }

        /// Proposes n entries through the leader (retrying) and waits until `on` applied them.
        fn write(&mut self, n: usize, on: &[u64]) -> u64 {
            let mut last = None;
            for _ in 0..600 {
                if let Some(l) = self.ready_leader() {
                    if let Ok(idx) = self.propose(l, n) {
                        last = idx.last().copied();
                        break;
                    }
                }
                self.step();
            }
            let i = last.expect("could not propose");
            let on = on.to_vec();
            // A proposal on a leader that then lost its leadership may never commit: then retry.
            if !self.run_until(300, |s| on.iter().all(|id| s.nodes[id].applied >= i)) {
                return self.write(n, &on);
            }
            i
        }

        fn alive_ids(&self) -> Vec<u64> {
            self.ids().into_iter().filter(|i| self.alive(*i)).collect()
        }
    }

    #[test]
    fn a_follower_commits_only_what_the_leader_showed_it_matches() {
        // Entries of term 1 nobody committed; the leader of term 2 matches up to 1 only.
        let log: Vec<EntryMeta> = (1..=3).map(|i| EntryMeta { index: i, term: 1, kind: EntryKind::Normal }).collect();
        let mut f = Raft::new(2, vec![1, 2, 3], vec![], HardState { term: 1, vote: 0, commit: 0 }, (0, 0), log, cfg(1));
        f.step(Message { from: 1, term: 2, body: Body::Append { prev_index: 1, prev_term: 1, entries: vec![], commit: 3 } });
        assert_eq!(f.commit(), 1, "the stale suffix after the matched prefix is not committed");
        let rd = f.ready();
        assert_eq!(rd.committed, Some(1));
        assert!(matches!(rd.messages[..], [(1, Message { body: Body::AppendResp { success: true, index: 1, .. }, .. })]));
        f.advance();
        // A conflicting entry cuts the persisted suffix.
        f.step(Message { from: 1, term: 2, body: Body::Append { prev_index: 1, prev_term: 1, entries: vec![EntryMeta { index: 2, term: 2, kind: EntryKind::Noop }], commit: 2 } });
        let rd = f.ready();
        assert_eq!(rd.truncate_from, Some(2));
        assert_eq!(rd.entries.len(), 1);
        assert_eq!(rd.committed, Some(2));
        assert_eq!(rd.hard_state, Some(HardState { term: 2, vote: 0, commit: 2 }));
    }

    #[test]
    fn three_and_five_nodes_elect_one_leader_and_commit() {
        for n in [3, 5] {
            for seed in 0..20 {
                let mut s = Sim::new(n, 0, seed, CALM);
                let l = s.elect();
                s.run(20);
                assert_eq!(s.leader(), Some(l));
                for id in s.ids() {
                    assert_eq!(s.r(id).leader(), Some(l), "seed {seed}: node {id} follows its leader");
                }
                let all = s.ids();
                let i = s.write(10, &all);
                assert!(i >= 11);
            }
        }
    }

    #[test]
    fn a_killed_leader_is_replaced_within_bounded_ticks() {
        for seed in 0..20 {
            let mut s = Sim::new(5, 0, seed, CALM);
            let l = s.elect();
            let all = s.ids();
            s.write(5, &all);
            let t = s.r(l).term();
            s.crash(l);
            // A lease (<= 10 ticks), a timeout (< 20) and a pre-vote and vote round.
            assert!(s.run_until(60, |s| s.ready_leader().map_or(false, |n| s.r(n).term() > t)), "seed {seed}: no new leader");
            let rest: Vec<u64> = s.alive_ids();
            let i = s.write(5, &rest);
            s.restart(l);
            assert!(s.run_until(200, |s| s.nodes[&l].applied >= i), "seed {seed}: the old leader caught up");
        }
    }

    #[test]
    fn a_minority_partition_cannot_elect_nor_disrupt_when_healed() {
        for seed in 0..10 {
            let mut s = Sim::new(5, 0, seed, CALM);
            let l = s.elect();
            let minority: Vec<u64> = s.ids().into_iter().filter(|i| *i != l).take(2).collect();
            let majority: Vec<u64> = s.ids().into_iter().filter(|i| !minority.contains(i)).collect();
            let t = s.r(l).term();
            let mt: Vec<u64> = minority.iter().map(|m| s.r(*m).term()).collect();
            s.isolate(&minority);
            for _ in 0..10 {
                s.write(3, &majority);
                s.run(20);
            }
            for (k, m) in minority.iter().enumerate() {
                assert_eq!(s.r(*m).term(), mt[k], "seed {seed}: PreVote keeps the minority's term");
                assert_ne!(s.r(*m).role(), Role::Leader);
            }
            assert_eq!((s.leader(), s.r(l).term()), (Some(l), t));
            s.heal();
            s.run(100);
            assert_eq!((s.leader(), s.r(l).term()), (Some(l), t), "seed {seed}: the healed minority did not disrupt");
            let all = s.ids();
            s.write(1, &all);
        }
    }

    #[test]
    fn a_partitioned_leader_steps_down_by_check_quorum() {
        for seed in 0..10 {
            let mut s = Sim::new(3, 0, seed, CALM);
            let l = s.elect();
            let t = s.r(l).term();
            s.isolate(&[l]);
            let idx = s.propose(l, 3).unwrap();
            assert!(s.run_until(25, |s| s.r(l).role() != Role::Leader), "seed {seed}: the old leader still leads");
            let others: Vec<u64> = s.ids().into_iter().filter(|i| *i != l).collect();
            assert!(s.run_until(80, |s| s.ready_leader().map_or(false, |n| n != l && s.r(n).term() > t)));
            s.write(2, &others);
            assert!(s.r(l).commit() < idx[0], "a lone leader commits nothing");
            s.heal();
            let all = s.ids();
            s.write(1, &all);
            assert!(s.nodes[&l].truncations > 0, "seed {seed}: its uncommitted entries were cut");
        }
    }

    #[test]
    fn a_lagging_follower_catches_up_by_backtracking() {
        for seed in 0..10 {
            let mut s = Sim::new(5, 0, seed, CALM);
            let l = s.elect();
            let f = s.ids().into_iter().find(|i| *i != l).unwrap();
            // The old leader builds a conflicting suffix, a follower falls behind.
            s.isolate(&[l]);
            for _ in 0..5 {
                s.propose(l, 4).unwrap();
                s.step();
            }
            s.crash(f);
            let others: Vec<u64> = s.ids().into_iter().filter(|i| *i != l && *i != f).collect();
            s.write(40, &others);
            s.restart(f);
            s.heal();
            let all = s.ids();
            let i = s.write(1, &all);
            assert!(s.nodes[&l].truncations > 0);
            assert_eq!(s.nodes[&f].snapshots_installed + s.nodes[&l].snapshots_installed, 0, "no snapshot was needed");
            for id in all {
                for j in 1..=i {
                    assert_eq!(s.r(id).term_at(j), s.r(l).term_at(j), "seed {seed}: logs equal at {j}");
                }
            }
        }
    }

    #[test]
    fn a_follower_behind_the_snapshot_gets_install_snapshot() {
        for seed in 0..10 {
            let mut s = Sim::new(3, 0, seed, CALM);
            s.compact_every = 10;
            s.elect();
            let l = s.ready_leader().unwrap();
            let f = s.ids().into_iter().find(|i| *i != l).unwrap();
            s.crash(f);
            let others: Vec<u64> = s.alive_ids();
            for _ in 0..10 {
                s.write(5, &others);
            }
            s.restart(f);
            let all = s.ids();
            let i = s.write(1, &all);
            assert!(s.nodes[&f].snapshots_installed > 0, "seed {seed}: the follower installed a snapshot");
            assert!(s.snap_sent.iter().any(|(_, to)| *to == f));
            assert_eq!(s.nodes[&f].hash, s.nodes[&l].hash);
            assert!(s.nodes[&f].applied >= i);
        }
    }

    #[test]
    fn a_learner_is_added_caught_up_and_promoted() {
        for seed in 0..10 {
            let mut s = Sim::new(3, 1, seed, CALM);
            let l = s.elect();
            let voters = vec![1, 2, 3];
            s.write(20, &voters);
            let ci = s.rm(l).add_learner(4).unwrap();
            assert_eq!(s.rm(l).add_learner(4), Err(ProposeError::Busy), "one change at a time");
            assert!(s.run_until(100, |s| (1..=4).all(|i| s.r(i).commit() >= ci)));
            assert_eq!(s.r(4).learners(), vec![4]);
            assert!(s.r(4).is_learner());
            let all = vec![1, 2, 3, 4];
            s.write(10, &all);
            // A learner does not count toward the quorum.
            let l = s.ready_leader().unwrap();
            let gone: Vec<u64> = voters.iter().copied().filter(|v| *v != l).collect();
            for g in &gone {
                s.crash(*g);
            }
            let idx = s.propose(l, 1).unwrap()[0];
            s.run(60);
            assert!(s.r(l).commit() < idx && s.r(4).commit() < idx, "seed {seed}: leader + learner is no quorum");
            assert!(!s.nodes[&4].ever_campaigned, "a learner never campaigns");
            for g in &gone {
                s.restart(*g);
            }
            s.write(1, &all);
            let l = s.ready_leader().unwrap();
            assert!(s.r(l).progress(4).unwrap().match_index >= s.r(l).commit());
            let pi = loop {
                let l = s.ready_leader().unwrap();
                match s.rm(l).promote(4) {
                    Ok(i) => break i,
                    Err(_) => s.step(),
                }
            };
            assert!(s.run_until(100, |s| (1..=4).all(|i| s.r(i).commit() >= pi)));
            for i in 1..=4 {
                assert_eq!(s.r(i).voters(), vec![1, 2, 3, 4]);
            }
            // Four voters: three alive is a quorum.
            let l = s.ready_leader().unwrap();
            let g = (1..=4).find(|i| *i != l).unwrap();
            s.crash(g);
            let rest: Vec<u64> = s.alive_ids();
            s.write(3, &rest);
        }
    }

    #[test]
    fn a_voter_and_then_the_leader_itself_are_removed() {
        for seed in 0..10 {
            let mut s = Sim::new(5, 0, seed, CALM);
            let l = s.elect();
            let f = s.ids().into_iter().find(|i| *i != l).unwrap();
            let ci = s.rm(l).remove(f).unwrap();
            assert!(s.run_until(100, |s| s.ids().iter().filter(|i| **i != f).all(|i| s.r(*i).commit() >= ci)));
            let rest: Vec<u64> = s.ids().into_iter().filter(|i| *i != f).collect();
            for i in &rest {
                assert!(!s.r(*i).voters().contains(&f));
            }
            s.crash(f);
            s.write(3, &rest);
            // The leader removes itself: it steps down, another leads.
            let l = s.ready_leader().unwrap();
            let t = s.r(l).term();
            let ci = loop {
                let l = s.ready_leader().unwrap();
                match s.rm(l).remove(l) {
                    Ok(i) => break i,
                    Err(_) => s.step(),
                }
            };
            assert!(s.run_until(100, |s| s.ready_leader().map_or(false, |n| n != l && s.r(n).term() > t && s.r(n).commit() >= ci)), "seed {seed}: a new leader after the leader's removal");
            assert_ne!(s.r(l).role(), Role::Leader);
            let rest2: Vec<u64> = rest.iter().copied().filter(|i| *i != l).collect();
            s.write(3, &rest2);
            for _ in 0..100 {
                s.step();
                assert_ne!(s.r(l).role(), Role::Leader, "a removed node never leads again");
            }
            for i in &rest2 {
                assert_eq!(s.r(*i).voters().len(), 3);
            }
        }
    }

    #[test]
    fn leadership_is_transferred() {
        for seed in 0..10 {
            let mut s = Sim::new(3, 0, seed, CALM);
            let l = s.elect();
            let all = s.ids();
            s.write(5, &all);
            let to = s.ids().into_iter().find(|i| *i != l).unwrap();
            let t = s.r(l).term();
            s.rm(l).transfer_leadership(to).unwrap();
            assert_eq!(s.propose(l, 1), Err(ProposeError::Busy), "no proposals while transferring");
            assert!(s.run_until(10, |s| s.leader() == Some(to)), "seed {seed}: transferred");
            assert_eq!(s.r(to).term(), t + 1);
            s.write(2, &all);
        }
    }

    #[test]
    fn read_index_is_linearizable_across_a_leader_change() {
        for seed in 0..10 {
            let mut s = Sim::new(3, 0, seed, CALM);
            let l = s.elect();
            let all = s.ids();
            s.write(5, &all);
            let f = s.ids().into_iter().find(|i| *i != l).unwrap();
            let (a, b) = (s.read(l), s.read(f));
            assert!(s.run_until(20, |s| s.read_done(a) && s.read_done(b)));
            // A partitioned leader never answers a read.
            s.isolate(&[l]);
            let stale = s.read(l);
            let others: Vec<u64> = s.ids().into_iter().filter(|i| *i != l).collect();
            for _ in 0..5 {
                s.write(2, &others);
                s.run(10);
            }
            assert!(!s.read_done(stale), "seed {seed}: a stale leader answered a read");
            // After the change, on the new leader, a follower and the old leader (healed).
            s.heal();
            s.run(30);
            for id in s.ids() {
                let c = loop {
                    let c = s.read(id);
                    if s.run_until(30, |s| s.read_done(c)) {
                        break c;
                    }
                };
                let (_, _, idx) = *s.reads_done.iter().find(|r| r.1 == c).unwrap();
                assert!(idx >= *s.committed.keys().next_back().unwrap() || idx >= s.reads[&c]);
            }
        }
    }

    /// Many seeds, random faults: the invariants are checked after every step; at the end
    /// the network heals and a leader must commit (liveness under a healthy majority).
    #[test]
    fn random_faults_keep_the_invariants_and_heal() {
        let mut stats = [0u64; 7];
        for seed in 0..500u64 {
            let voters = if seed % 2 == 0 { 3 } else { 5 };
            let mut s = Sim::new(voters, 2, seed, ROUGH);
            s.compact_every = 8 + seed % 20;
            let mut ops = Rng(seed.wrapping_mul(31) ^ 0xFA17);
            for _ in 0..300 {
                let leaders: Vec<u64> = s.alive_ids().into_iter().filter(|i| s.r(*i).role() == Role::Leader).collect();
                if !leaders.is_empty() && ops.chance(0.3) {
                    let l = leaders[ops.below(leaders.len() as u64) as usize];
                    let _ = s.propose(l, 1 + ops.below(3) as usize);
                }
                if ops.chance(0.05) {
                    let a = s.alive_ids();
                    let id = a[ops.below(a.len() as u64) as usize];
                    s.read(id);
                }
                if ops.chance(0.01) && s.alive_ids().len() > 1 {
                    let a = s.alive_ids();
                    s.crash(a[ops.below(a.len() as u64) as usize]);
                }
                if ops.chance(0.03) {
                    let dead: Vec<u64> = s.ids().into_iter().filter(|i| !s.alive(*i)).collect();
                    if !dead.is_empty() {
                        s.restart(dead[ops.below(dead.len() as u64) as usize]);
                    }
                }
                if ops.chance(0.02) {
                    let side: Vec<u64> = s.ids().into_iter().filter(|_| ops.chance(0.4)).collect();
                    s.isolate(&side);
                }
                if ops.chance(0.04) {
                    s.heal();
                }
                if let Some(l) = s.ready_leader() {
                    if ops.chance(0.005) {
                        let v = s.r(l).voters();
                        let _ = s.rm(l).transfer_leadership(v[ops.below(v.len() as u64) as usize]);
                    }
                    if ops.chance(0.01) {
                        let x = 1 + ops.below(voters + 2);
                        let r = s.r(l);
                        let cc = if r.learners().contains(&x) {
                            ConfChange::Promote(x)
                        } else if r.voters().contains(&x) {
                            ConfChange::Remove(x)
                        } else {
                            ConfChange::AddLearner(x)
                        };
                        if !matches!(cc, ConfChange::Remove(_)) || r.voters().len() > 2 {
                            let _ = s.rm(l).propose_conf(cc);
                        }
                    }
                }
                s.step();
            }
            // Heal: no faults, everyone back.
            s.faults = CALM;
            s.heal();
            for id in s.ids() {
                if !s.alive(id) {
                    s.restart(id);
                }
            }
            assert!(s.run_until(400, |s| s.ready_leader().is_some()), "seed {seed}: no leader after healing");
            let l = s.ready_leader().unwrap();
            let members: Vec<u64> = s.r(l).voters().into_iter().chain(s.r(l).learners()).collect();
            s.write(1, &members);
            stats[0] += s.leaders.len() as u64;
            stats[1] += s.nodes.values().map(|n| n.snapshots_installed as u64).sum::<u64>();
            stats[2] += s.nodes.values().map(|n| n.truncations as u64).sum::<u64>();
            stats[3] += s.reads_done.len() as u64;
            stats[4] += s.committed.len() as u64;
            stats[5] += (s.r(l).voters().len() != voters as usize || !s.r(l).learners().is_empty()) as u64;
            stats[6] += s.now;
        }
        eprintln!("terms with a leader, snapshots installed, truncations, reads, committed, runs ending with changed membership, steps: {stats:?}");
    }
}
