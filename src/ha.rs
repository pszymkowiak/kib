//! The replicated log of the highly available control plane (docs/ha.md): the runtime around
//! the pure Raft core (`raft.rs`). Disk, network, threads and time are here; consensus is there.
//!
//! A `Node` is one server's member of the group. It owns:
//! - its Raft storage in `<dir>/raft/` (the hard state, the entry log, the latest snapshot),
//!   synced before any message that depends on it leaves;
//! - one sender thread per peer (HTTP/1.1, over TLS between servers, batched, keep-alive),
//!   whose messages a peer's `handle` takes (`POST /raft/v1/messages`);
//! - the driver thread: the only one touching the Raft core, the storage and the state
//!   machine. It ticks, steps what arrives, proposes what callers ask, runs the core's
//!   ready/advance loop in its order, applies what is committed, answers callers once their
//!   entry is applied here, and snapshots and compacts every `snapshot_every` entries.
//!
//! The state machine (`StateMachine`, the store later) sees only committed entries of its own
//! (`propose`d payloads), in log order, each at its Raft index: indexes have gaps (the leaders'
//! empty entries, membership changes and the address book's entries take indexes too).
//!
//! Files in `<dir>/raft/`:
//! - `hardstate`: term, vote, commit (u64 LE each) and the FNV-1a of those 24 bytes; replaced
//!   whole (temporary file, fsync, rename, fsync of the directory). Term and vote are written
//!   before anything that depends on them is sent; the commit index alone is written at most
//!   once a second (it is only a hint: Raft learns it again).
//! - `log`: the entries after the snapshot, append-only, one framed record each:
//!   `len u32 | fnv u64 | index u64 | term u64 | kind u8 | id u64 | payload`, little endian,
//!   `len` counting from `index` on and `fnv` the FNV-1a of those `len` bytes; kind 0 a
//!   caller's entry, 1 an address-book entry (JSON `{"id":..,"addr":..}`), 2 a leader's empty
//!   entry, 3/4/5 AddLearner/Promote/Remove of `id`. Synced (fdatasync) after each batch.
//!   For kinds 0 to 2 `id` is where the record's batch begins in the file, plus one (0 in a log
//!   from before, which reads all the same): what is before that place was on disk when the
//!   record was written. After such a record a batch goes over zeros put there ahead, which
//!   spares the file system most of its work; a crash may then take any page of the last batch.
//!   Truncation (a follower's conflicting suffix) cuts the file at the record's offset;
//!   compaction after a snapshot rewrites it (temporary file, rename) with what follows.
//!   On start a damaged record is dropped, with what follows it, only if it is of the last batch
//!   (a crash while writing it, never acknowledged); any other refuses the start.
//! - `snap.N`: the state at index N: `KIBRSNP1 | meta_len u32 | meta JSON | data_len u64 |
//!   data | fnv u64` (meta: index, term, voters, learners and the address book), written as
//!   the hard state is; the newest is kept, older ones are removed once it is in place. The
//!   members of a set made of several servers at once start from `snap.0`, the bootstrap
//!   membership with no data. A new set of one starts from `snap.1`, with what its state
//!   machine already held: the servers joining it find entry 1 compacted, and are sent it.
//! - `lock`: flock'd by the one node using the directory.
//!
//! For the state machine's side (the store):
//! - `apply` is the only way in: a leader's own writes too are applied when committed, not
//!   when proposed; the index it gets is the entry's Raft index (the resource version, if the
//!   store numbers by it: monotonic, with gaps).
//! - `applied()` must be durable with the effects (the store's log line of that version is on
//!   disk before `applied` says so); entries at or below it are not applied again on restart.
//! - A proposal's answer: Ok once applied here; NotLeader if it was never in the log, or was
//!   replaced (it will not commit); Timeout when not known (a leader that lost the lead with
//!   it in flight: it may still commit, and is then applied like any entry).
//! - `apply`, `restore`, `snapshot` and `role_changed` run on the driver: they must not call
//!   back into the `Node`, and a slow one delays heartbeats.
#![allow(dead_code)]

use crate::raft::{self, Body, ConfChange, EntryKind, EntryMeta, HardState, Message, ProposeError, Raft, Role};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------------------------
// The public surface

/// What the log is replicated into: the store, later. Every method is called on the node's
/// driver thread, one at a time, never concurrently; none may call back into the `Node`
/// (propose, read_index, ...): the driver would wait for itself until the call's timeout.
pub trait StateMachine: Send + Sync + 'static {
    /// A committed entry of the callers', in log order, `index` increasing (with gaps). Called
    /// once per start for each index above `applied()` at start (or after `restore`): what was
    /// applied before a restart is not applied again, so `applied` must be at least as durable
    /// as the effects of `apply`.
    fn apply(&self, index: u64, payload: &[u8]);
    /// The last index applied (0 for none), as durable as what `apply` did.
    fn applied(&self) -> u64;
    /// The applied state: its index (`applied()`) and its bytes, for `restore` on another
    /// node. Called on the driver thread: no entry is applied meanwhile.
    fn snapshot(&self) -> (u64, Vec<u8>);
    /// Replace the whole state with a snapshot's (`applied()` is then `index`).
    fn restore(&self, index: u64, data: &[u8]);
    /// Whether the state holds changes the log did not make: from before it began, or made
    /// beside it since. `snap`: the snapshot the log follows (None: the empty one at 0);
    /// `first`, `last`: its first and last payloads. Asked once, at start.
    fn unlogged(&self, _snap: Option<&[u8]>, _first: Option<&[u8]>, _last: Option<&[u8]>) -> bool {
        false
    }
    /// This node became leader or follower; `leader_id`, the leader as far as it knows.
    fn role_changed(&self, _leader: bool, _leader_id: Option<u64>) {}
}

/// The identity of a set (`SnapMeta::set`) made of several servers at once: each of them makes
/// its own copy of the bootstrap, so it cannot be a drawn one. 0: not known (a set made by a kib
/// before 0.5.68, a joining server not told yet); anything else is drawn when a set of one is
/// made. Members of two known, different sets refuse each other's messages: without that, a
/// server whose set is one follows the leader of any other set that has its address.
const SET_OF_SEVERAL: u64 = 1;

fn new_set() -> u64 {
    u64::from_le_bytes(crate::util::random(8).try_into().unwrap_or([5; 8])).max(SET_OF_SEVERAL + 1)
}

/// What a member's files say, read without opening them for use.
pub struct Peek {
    /// The members, voters or not, as of the last entry of its log.
    pub members: BTreeSet<u64>,
    pub snap: Option<Vec<u8>>,
    pub first: Option<Arc<Vec<u8>>>,
    pub last: Option<Arc<Vec<u8>>>,
}

/// Whether `dir` (`Config::dir`) holds no member yet.
pub fn is_new(dir: &Path) -> bool {
    snap_files(&dir.join("raft")).is_empty()
}

/// The member `dir` (`Config::dir`) holds, if any.
pub fn peek(dir: &Path) -> io::Result<Option<Peek>> {
    let dir = dir.join("raft");
    let Some((_, p)) = snap_files(&dir).pop() else { return Ok(None) };
    let (snap, data) = read_snapshot(&p)?;
    let buf = match fs::read(dir.join("log")) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(e),
    };
    let recs: Vec<Rec> = parse_log(&buf).map_err(io::Error::other)?.recs.into_iter().map(|(r, _)| r).filter(|r| r.meta.index > snap.index).collect();
    let (first, last) = ends(recs.iter());
    let (voters, learners) = members_at(&snap, recs.iter());
    Ok(Some(Peek { members: &voters | &learners, snap: (snap.index > 0).then_some(data), first, last }))
}

/// The first and last payloads of the callers' among these entries.
fn ends<'a>(recs: impl DoubleEndedIterator<Item = &'a Rec> + Clone) -> (Option<Arc<Vec<u8>>>, Option<Arc<Vec<u8>>>) {
    let own = |r: &&Rec| r.meta.kind == EntryKind::Normal && !r.internal;
    (recs.clone().find(own).map(|r| r.payload.clone()), recs.rev().find(own).map(|r| r.payload.clone()))
}

/// The voters and learners once these entries are applied to the snapshot's.
fn members_at<'a>(snap: &SnapMeta, recs: impl Iterator<Item = &'a Rec>) -> (BTreeSet<u64>, BTreeSet<u64>) {
    let (mut voters, mut learners) = (snap.voters.iter().copied().collect(), snap.learners.iter().copied().collect());
    for r in recs {
        if let EntryKind::Conf(cc) = r.meta.kind {
            raft::apply_to_sets(&mut voters, &mut learners, cc);
        }
    }
    (voters, learners)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Peer {
    pub id: u64,
    /// host:port of its `/raft/v1/messages`.
    pub addr: String,
}

/// How to reach the peers over TLS: the client configuration (the cluster CA and this server's
/// client certificate) and the name to verify in their certificates (by default the host of
/// each peer's address).
#[derive(Clone)]
pub struct ClientTls {
    pub config: Arc<rustls::ClientConfig>,
    pub server_name: Option<String>,
}

#[derive(Clone)]
pub struct Config {
    /// Never 0.
    pub id: u64,
    /// The members this node starts with, itself included: on a new cluster every voter; on a
    /// node joining an existing one (`join`), the members it knows of (it learns the rest).
    /// Only read on the first start: then the membership is the replicated one.
    pub peers: Vec<Peer>,
    /// A new member to be added with `add_learner`: it starts as a learner and never
    /// campaigns until promoted.
    pub join: bool,
    /// The state directory; the Raft files go to `<dir>/raft/`.
    pub dir: PathBuf,
    /// None: plain HTTP (tests, or a transport secured otherwise).
    pub tls: Option<ClientTls>,
    pub tick: Duration,
    /// The election timeout is random in [election_ticks, 2 * election_ticks) ticks.
    pub election_ticks: u64,
    pub heartbeat_ticks: u64,
    /// A snapshot (and compaction of the log) every that many applied entries; 0 never.
    pub snapshot_every: u64,
    /// Snapshots are sent in chunks of this many bytes.
    pub snapshot_chunk: usize,
    /// `--force-new-cluster`: this node alone makes a new cluster of one from what it has
    /// (`force_alone`), when the majority is lost for good. Once, by hand.
    pub force_new: bool,
}

impl Config {
    /// The defaults of docs/ha.md: a tick of 100 ms, elections after 1 to 2 s, heartbeats
    /// every 200 ms.
    pub fn new(id: u64, peers: Vec<Peer>, dir: PathBuf) -> Config {
        Config { id, peers, join: false, dir, tls: None, tick: Duration::from_millis(100), election_ticks: 10, heartbeat_ticks: 2, snapshot_every: 10_000, snapshot_chunk: 4 << 20, force_new: false }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HaError {
    /// This node does not lead (or lost the lead and the entry was replaced: it did not and
    /// will not commit). The leader as far as this node knows, and its address if known.
    NotLeader { leader: Option<u64>, addr: Option<String> },
    /// No answer in time. For a proposal, its outcome is unknown: it may still commit (and
    /// then be applied as any other entry); the caller cannot tell it failed.
    Timeout,
    /// The node is stopped.
    Stopped,
    /// The leader cannot take it now (a leadership transfer): retry.
    Busy,
    /// A membership change that does not apply.
    Invalid(String),
}

impl std::fmt::Display for HaError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            HaError::NotLeader { leader: Some(l), addr: Some(a) } => write!(f, "not the leader; the leader is {l} at {a}"),
            HaError::NotLeader { leader: Some(l), addr: None } => write!(f, "not the leader; the leader is {l}"),
            HaError::NotLeader { .. } => write!(f, "not the leader; no leader known"),
            HaError::Timeout => write!(f, "timed out (the outcome is unknown)"),
            HaError::Stopped => write!(f, "the node is stopped"),
            HaError::Busy => write!(f, "the leader is busy, retry"),
            HaError::Invalid(s) => write!(f, "invalid: {s}"),
        }
    }
}

impl std::error::Error for HaError {}

/// One member of the replicated log. Cheap to share (`Arc`); every method may be called from
/// any thread.
pub struct Node {
    id: u64,
    tx: SyncSender<Event>,
    shared: Arc<Shared>,
    /// Snapshots being received, by (sender, index): the bytes so far.
    chunks: Mutex<HashMap<(u64, u64), Vec<u8>>>,
    /// When a refusal of this sender's messages was last logged (its batches come every 200 ms).
    refused: Mutex<HashMap<u64, Instant>>,
    driver: Mutex<Option<JoinHandle<()>>>,
}

struct Shared {
    is_leader: AtomicBool,
    leader: Mutex<(Option<u64>, Option<String>)>,
    stopped: AtomicBool,
    applied: AtomicU64,
    /// The identity of its set (`SnapMeta::set`).
    set: AtomicU64,
}

impl Node {
    /// Opens (or creates) the node's storage, restores the state machine from the snapshot if
    /// it is behind it, and starts the driver. Entries above `sm.applied()` that are committed
    /// are applied as the driver learns their commit (from its own hard state at once, the
    /// rest from the leader).
    pub fn start(cfg: Config, sm: Arc<dyn StateMachine>) -> io::Result<Arc<Node>> {
        if cfg.id == 0 {
            return Err(io::Error::other("ha: the id 0 is reserved"));
        }
        let ids: BTreeSet<u64> = cfg.peers.iter().map(|p| p.id).collect();
        let mut bootstrap = SnapMeta {
            index: 0,
            term: 0,
            voters: if cfg.join { ids.iter().copied().filter(|i| *i != cfg.id).collect() } else { ids.iter().copied().collect() },
            learners: if cfg.join { vec![cfg.id] } else { Vec::new() },
            addrs: cfg.peers.iter().map(|p| (p.id, p.addr.clone())).collect(),
            set: if cfg.join { 0 } else { SET_OF_SEVERAL },
        };
        if !cfg.join && !ids.contains(&cfg.id) {
            return Err(io::Error::other("ha: a new cluster's peers must include this node"));
        }
        let mut held = Vec::new();
        if is_new(&cfg.dir) && !cfg.join && (ids.len() == 1 || cfg.force_new) {
            // A new set of one: what its state machine holds already (a single server's store)
            // is its first snapshot, at index 1, which every server joining it is then sent.
            held = sm.snapshot().1;
            bootstrap = SnapMeta { index: 1, term: 1, voters: vec![cfg.id], learners: Vec::new(), set: new_set(), ..bootstrap };
        }
        let (mut st, mut snap_data) = Storage::open(&cfg.dir.join("raft"), bootstrap, held)?;
        if cfg.force_new {
            force_alone(&mut st, cfg.id, &snap_data)?;
        }
        if let Some(d) = keep_unlogged(&mut st, cfg.id, &*sm, &snap_data)? {
            snap_data = d;
        }
        if st.snap.index > sm.applied() {
            sm.restore(st.snap.index, &snap_data);
        }
        let skip_upto = sm.applied();
        let mut addrs = st.snap.addrs.clone();
        for p in &cfg.peers {
            addrs.entry(p.id).or_insert_with(|| p.addr.clone());
        }
        let seed = u64::from_le_bytes(crate::util::random(8).try_into().unwrap_or([7; 8]));
        let rcfg = raft::Config {
            election_ticks: cfg.election_ticks.max(2),
            heartbeat_ticks: cfg.heartbeat_ticks.max(1),
            check_quorum: true,
            pre_vote: true,
            max_inflight: 4096,
            max_entries_per_msg: 512,
            seed,
        };
        let log: Vec<EntryMeta> = st.ents.iter().map(|(r, _)| r.meta).collect();
        info!("raft {}: starting{} in term {}, voters {:?}, learners {:?}, a snapshot at {}, {} entries in the log", cfg.id, if cfg.join { " (joining)" } else { "" },
            st.hard.term, st.snap.voters, st.snap.learners, st.snap.index, log.len());
        let mut r = Raft::new(cfg.id, st.snap.voters.clone(), st.snap.learners.clone(), st.hard, (st.snap.index, st.snap.term), log, rcfg);
        r.campaign_alone();
        let (tx, rx) = mpsc::sync_channel(1 << 16);
        let shared = Arc::new(Shared { is_leader: AtomicBool::new(false), leader: Mutex::new((None, None)), stopped: AtomicBool::new(false), applied: AtomicU64::new(st.snap.index), set: AtomicU64::new(st.snap.set) });
        let snap_cache = if st.snap.index > 0 { Some((st.snap.index, Arc::new(snap_data))) } else { None };
        let self_addr = addrs.get(&cfg.id).cloned().unwrap_or_default();
        let link_ctx = Arc::new(LinkCtx { from: cfg.id, from_addr: self_addr, tls: cfg.tls.clone(), events: tx.clone(), chunk: cfg.snapshot_chunk.max(1), shared: shared.clone() });
        let applied = st.snap.index;
        let mut d = Driver {
            id: cfg.id,
            lead_from: (0, u64::MAX),
            heard: HashMap::new(),
            tick: cfg.tick,
            election_ticks: cfg.election_ticks.max(2),
            snapshot_every: cfg.snapshot_every,
            raft: r,
            st,
            sm,
            shared: shared.clone(),
            rx,
            link_ctx,
            addrs,
            links: HashMap::new(),
            staged: HashMap::new(),
            recv_snaps: HashMap::new(),
            recv_set: 0,
            snap_cache,
            applied,
            skip_upto,
            pending: BTreeMap::new(),
            conf_wait: Vec::new(),
            read_ctx: HashMap::new(),
            readers: HashMap::new(),
            read_ready: Vec::new(),
            next_ctx: u64::from_le_bytes(crate::util::random(8).try_into().unwrap_or([9; 8])) >> 1,
            next_waiter: 1,
            ticks: 0,
            hard_dirty: false,
            hard_at: Instant::now(),
            last_snap_applied: applied,
            snapshots_taken: 0,
            snapshots_installed: 0,
            dropped: 0,
        };
        let h = std::thread::Builder::new().name(format!("ha-{}", cfg.id)).spawn(move || d.run())?;
        Ok(Arc::new(Node { id: cfg.id, tx, shared, chunks: Mutex::new(HashMap::new()), refused: Mutex::new(HashMap::new()), driver: Mutex::new(Some(h)) }))
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    /// Appends `payload` to the log; returns its index once it is committed and applied here.
    /// NotLeader at once on a follower (the caller passes the write to the leader); NotLeader
    /// later if this node lost the lead and the entry was replaced (it did not commit); Timeout
    /// if neither happened in time (the outcome is unknown).
    pub fn propose(&self, payload: Vec<u8>, timeout: Duration) -> Result<u64, HaError> {
        if self.shared.stopped.load(Ordering::Acquire) {
            return Err(HaError::Stopped);
        }
        if !self.is_leader() {
            let (leader, addr) = self.shared.leader.lock().unwrap().clone();
            return Err(HaError::NotLeader { leader, addr });
        }
        self.call(timeout, |reply| Event::Propose { payload, deadline: Instant::now() + timeout, reply })
    }

    /// A linearizable read barrier: once it returns `Ok(index)`, this node has applied at least
    /// up to `index`, which is at least the leader's commit index when the call was made (the
    /// leader having confirmed with a quorum that it still leads). Then read the local state.
    pub fn read_index(&self, timeout: Duration) -> Result<u64, HaError> {
        self.call(timeout, |reply| Event::Read { deadline: Instant::now() + timeout, reply })
    }

    /// Adds a new member as a learner (it gets the log, does not vote), with its address (which
    /// goes into the replicated address book). On the leader; the index of the change, once
    /// applied here.
    pub fn add_learner(&self, id: u64, addr: &str, timeout: Duration) -> Result<u64, HaError> {
        self.conf(ConfChange::AddLearner(id), Some(addr.to_string()), timeout)
    }

    /// Makes a learner a voter, once it has caught up with the commit index (waits for it).
    pub fn promote(&self, id: u64, timeout: Duration) -> Result<u64, HaError> {
        self.conf(ConfChange::Promote(id), None, timeout)
    }

    /// Removes a member (a leader removing itself hands the lead to an up-to-date voter).
    pub fn remove(&self, id: u64, timeout: Duration) -> Result<u64, HaError> {
        self.conf(ConfChange::Remove(id), None, timeout)
    }

    /// Hands the lead to `to` (a voter) once its log is up to date; proposals are refused with
    /// Busy meanwhile. Returns at once; the transfer is abandoned after an election timeout.
    pub fn transfer_leadership(&self, to: u64) -> Result<(), HaError> {
        self.call(Duration::from_secs(5), |reply| Event::Transfer { to, reply }).map(|_| ())
    }

    fn conf(&self, cc: ConfChange, addr: Option<String>, timeout: Duration) -> Result<u64, HaError> {
        self.call(timeout, |reply| Event::Conf { cc, addr, deadline: Instant::now() + timeout, reply })
    }

    fn call(&self, timeout: Duration, ev: impl FnOnce(Sender<Result<u64, HaError>>) -> Event) -> Result<u64, HaError> {
        if self.shared.stopped.load(Ordering::Acquire) {
            return Err(HaError::Stopped);
        }
        let (reply, rx) = mpsc::channel();
        self.tx.send(ev(reply)).map_err(|_| HaError::Stopped)?;
        // The driver answers by the deadline; the margin covers its tick.
        match rx.recv_timeout(timeout + Duration::from_millis(500)) {
            Ok(r) => r,
            Err(RecvTimeoutError::Timeout) => Err(HaError::Timeout),
            Err(RecvTimeoutError::Disconnected) => Err(HaError::Stopped),
        }
    }

    pub fn is_leader(&self) -> bool {
        self.shared.is_leader.load(Ordering::Acquire) && !self.shared.stopped.load(Ordering::Acquire)
    }

    /// The leader as far as this node knows, and its address.
    pub fn leader(&self) -> Option<(u64, String)> {
        let (l, a) = self.shared.leader.lock().unwrap().clone();
        Some((l?, a.unwrap_or_default()))
    }

    /// The last index applied here.
    pub fn applied(&self) -> u64 {
        self.shared.applied.load(Ordering::Acquire)
    }

    pub fn stopped(&self) -> bool {
        self.shared.stopped.load(Ordering::Acquire)
    }

    /// Term, role, leader, commit, applied, the log's bounds, the members (their addresses and,
    /// on the leader, their progress), for /readyz and debugging.
    pub fn status(&self) -> Value {
        if self.stopped() {
            return json!({"id": self.id, "role": "Stopped"});
        }
        let (reply, rx) = mpsc::channel();
        if self.tx.send(Event::Status(reply)).is_err() {
            return json!({"id": self.id, "role": "Stopped"});
        }
        rx.recv_timeout(Duration::from_secs(5)).unwrap_or_else(|_| json!({"id": self.id, "role": "Unknown"}))
    }

    /// Stops the driver (after it has written what it holds) and the senders; waits for it.
    /// Callers waiting get Stopped. Idempotent.
    pub fn stop(&self) {
        let _ = self.tx.send(Event::Stop);
        if let Some(h) = self.driver.lock().unwrap().take() {
            let _ = h.join();
        }
        self.shared.stopped.store(true, Ordering::Release);
        self.shared.is_leader.store(false, Ordering::Release);
    }

    /// The server side of the transport: a batch POSTed to `/raft/v1/messages` by a peer
    /// (authenticated by the caller, with the cluster CA). Status and body to answer with.
    /// The messages are queued for the driver (dropped if it is overloaded: Raft retries).
    pub fn handle(&self, body: &[u8]) -> (u16, Vec<u8>) {
        self.handle_as(None, body)
    }

    /// `handle`, for a sender whose member id the caller authenticated (its client
    /// certificate's): a batch claiming to come from another member is refused (403).
    pub fn handle_as(&self, sender: Option<u64>, body: &[u8]) -> (u16, Vec<u8>) {
        if self.stopped() {
            return (503, br#"{"error":"stopped"}"#.to_vec());
        }
        match self.take(sender, body) {
            Ok(()) => (200, b"{}".to_vec()),
            Err((code, e)) => {
                // Overloaded, or a snapshot's chunk out of order: the sender starts again;
                // anything else is a peer this one cannot hear.
                if code == 503 || code == 409 {
                    debug!("raft {}: messages refused: {e}", self.id);
                } else {
                    let mut said = self.refused.lock().unwrap();
                    let from = sender.unwrap_or(0);
                    if said.get(&from).is_none_or(|t| t.elapsed() > Duration::from_secs(60)) {
                        said.insert(from, Instant::now());
                        warn!("raft {}: messages refused ({code}): {e}", self.id);
                    }
                }
                (code, serde_json::to_vec(&json!({ "error": e })).unwrap_or_default())
            }
        }
    }

    fn take(&self, sender: Option<u64>, body: &[u8]) -> Result<(), (u16, String)> {
        let (env, blobs) = decode_batch(body).map_err(|e| (400, e))?;
        if sender.is_some_and(|s| s != env.from) {
            return Err((403, format!("a batch from {} sent by {}", env.from, sender.unwrap_or(0))));
        }
        if env.to != self.id {
            return Err((400, format!("this is member {}, not {}", self.id, env.to)));
        }
        let set = self.shared.set.load(Ordering::Acquire);
        if set != 0 && env.set != 0 && env.set != set {
            return Err((403, format!("member {} at {} is of another control plane, with a state of its own: neither follows the other (a server joins this one \
                with --raft-join and an empty state: docs/ha.md)", env.from, env.addr)));
        }
        let mut blobs = blobs.into_iter();
        let mut snap: Option<(u64, Arc<Vec<u8>>, BTreeMap<u64, String>)> = None;
        if let Some(c) = &env.chunk {
            let bytes = blobs.next().ok_or((400, "a chunk without its bytes".to_string()))?;
            let mut map = self.chunks.lock().unwrap();
            let key = (env.from, c.index);
            if c.offset == 0 {
                map.retain(|k, _| k.0 != env.from);
                map.insert(key, Vec::with_capacity(c.total.min(64 << 20) as usize));
            }
            let Some(buf) = map.get_mut(&key) else { return Err((409, "a snapshot chunk out of order".into())) };
            if buf.len() as u64 != c.offset || c.offset + bytes.len() as u64 > c.total {
                map.remove(&key);
                return Err((409, "a snapshot chunk out of order".into()));
            }
            buf.extend_from_slice(bytes);
            if buf.len() as u64 == c.total {
                let data = map.remove(&key).unwrap_or_default();
                snap = Some((c.index, Arc::new(data), c.addrs.clone()));
            }
        }
        for m in env.msgs {
            let mut inc = Incoming { m, blobs: Vec::new(), snap: None, from_addr: env.addr.clone(), set: env.set };
            match &inc.m.body {
                Body::Append { entries, .. } => {
                    for e in entries.iter().filter(|e| e.kind == EntryKind::Normal) {
                        let b = blobs.next().ok_or((400, format!("entry {} without its payload", e.index)))?;
                        let (flag, p) = b.split_first().ok_or((400, "an empty payload frame".to_string()))?;
                        inc.blobs.push((*flag == 1, Arc::new(p.to_vec())));
                    }
                }
                Body::InstallSnapshot { index, .. } => match &snap {
                    Some((i, data, addrs)) if i == index => inc.snap = Some((data.clone(), addrs.clone())),
                    _ => continue,
                },
                _ => {}
            }
            match self.tx.try_send(Event::Msg(Box::new(inc))) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => return Err((503, "overloaded".into())),
                Err(TrySendError::Disconnected(_)) => return Err((503, "stopped".into())),
            }
        }
        Ok(())
    }

    /// A small HTTP/1.1 server for the transport (TLS when `tls` is given), for tests and for
    /// a server that does not mount `handle` in its API: POST /raft/v1/messages, GET
    /// /raft/v1/status. Runs until the `Server` is stopped or dropped.
    pub fn serve(self: &Arc<Self>, listener: TcpListener, tls: Option<Arc<rustls::ServerConfig>>) -> io::Result<Server> {
        let addr = listener.local_addr()?;
        let stop = Arc::new(AtomicBool::new(false));
        let conns: Arc<Mutex<HashMap<u64, TcpStream>>> = Arc::new(Mutex::new(HashMap::new()));
        let (node, stop2, conns2) = (self.clone(), stop.clone(), conns.clone());
        let thread = std::thread::Builder::new().name(format!("ha-serve-{}", self.id)).spawn(move || {
            let mut n = 0u64;
            for tcp in listener.incoming() {
                if stop2.load(Ordering::Acquire) {
                    break;
                }
                let Ok(tcp) = tcp else { continue };
                n += 1;
                let id = n;
                if let Ok(c) = tcp.try_clone() {
                    conns2.lock().unwrap().insert(id, c);
                }
                let (node, tls, conns) = (node.clone(), tls.clone(), conns2.clone());
                let spawned = std::thread::Builder::new().name("ha-conn".into()).spawn(move || {
                    if let Err(e) = serve_conn(&node, tcp, tls) {
                        debug!("raft {}: a peer's connection: {e}", node.id);
                    }
                    conns.lock().unwrap().remove(&id);
                });
                if let Err(e) = spawned {
                    warn!("raft: no thread for a peer's connection: {e}");
                }
            }
        })?;
        Ok(Server { addr, stop, conns, thread: Some(thread) })
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The transport's server, from `Node::serve`.
pub struct Server {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    conns: Arc<Mutex<HashMap<u64, TcpStream>>>,
    thread: Option<JoinHandle<()>>,
}

impl Server {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
    /// Closes the listener and every connection; waits for the listener to be closed.
    pub fn stop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.thread.take() {
            let _ = TcpStream::connect_timeout(&self.addr, Duration::from_secs(1));
            let _ = h.join();
        }
        for (_, c) in self.conns.lock().unwrap().drain() {
            let _ = c.shutdown(std::net::Shutdown::Both);
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}

trait Rw: Read + Write + Send {}
impl<T: Read + Write + Send> Rw for T {}

fn serve_conn(node: &Node, tcp: TcpStream, tls: Option<Arc<rustls::ServerConfig>>) -> io::Result<()> {
    tcp.set_nodelay(true)?;
    tcp.set_read_timeout(Some(Duration::from_secs(300)))?;
    tcp.set_write_timeout(Some(Duration::from_secs(30)))?;
    let s: Box<dyn Rw> = match tls {
        Some(cfg) => Box::new(rustls::StreamOwned::new(rustls::ServerConnection::new(cfg).map_err(io::Error::other)?, tcp)),
        None => Box::new(tcp),
    };
    let mut rd = BufReader::new(s);
    loop {
        let mut line = String::new();
        if rd.read_line(&mut line)? == 0 {
            return Ok(());
        }
        let mut parts = line.split_whitespace();
        let (method, path) = (parts.next().unwrap_or("").to_string(), parts.next().unwrap_or("").to_string());
        let (len, close) = read_headers(&mut rd)?;
        if len > 1 << 30 {
            return Err(io::Error::other("a request too large"));
        }
        let mut body = vec![0u8; len];
        rd.read_exact(&mut body)?;
        let (code, out) = match (method.as_str(), path.as_str()) {
            ("POST", "/raft/v1/messages") => node.handle(&body),
            ("GET", "/raft/v1/status") => (200, serde_json::to_vec(&node.status()).unwrap_or_default()),
            _ => (404, br#"{"error":"not found"}"#.to_vec()),
        };
        let head = format!("HTTP/1.1 {code} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n", if code == 200 { "OK" } else { "Error" }, out.len());
        let w = rd.get_mut();
        w.write_all(head.as_bytes())?;
        w.write_all(&out)?;
        w.flush()?;
        if close {
            return Ok(());
        }
    }
}

/// Content-Length, and whether the other side asked to close.
fn read_headers(rd: &mut impl BufRead) -> io::Result<(usize, bool)> {
    let (mut len, mut close) = (0usize, false);
    loop {
        let mut h = String::new();
        if rd.read_line(&mut h)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let h = h.trim_end();
        if h.is_empty() {
            return Ok((len, close));
        }
        if let Some((k, v)) = h.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                len = v.trim().parse().map_err(|_| io::Error::other("a bad Content-Length"))?;
            } else if k.eq_ignore_ascii_case("connection") && v.trim().eq_ignore_ascii_case("close") {
                close = true;
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Storage

/// One entry as stored: Raft's part and the payload (empty for Noop and Conf).
#[derive(Clone, Debug)]
struct Rec {
    meta: EntryMeta,
    /// An address-book entry, not the state machine's.
    internal: bool,
    payload: Arc<Vec<u8>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct SnapMeta {
    index: u64,
    term: u64,
    voters: Vec<u64>,
    learners: Vec<u64>,
    #[serde(default)]
    addrs: BTreeMap<u64, String>,
    /// Which set it is a member of: `SET_OF_SEVERAL`.
    #[serde(default)]
    set: u64,
}

const REC_HEAD: usize = 12;
const REC_BODY_MIN: usize = 25;
/// How far ahead the log's room is made, in bytes.
const AHEAD: u64 = 1 << 20;
const SNAP_MAGIC: &[u8; 8] = b"KIBRSNP1";

fn fnv_more(h: u64, b: &[u8]) -> u64 {
    b.iter().fold(h, |h, x| (h ^ *x as u64).wrapping_mul(0x100000001b3))
}
fn fnv(b: &[u8]) -> u64 {
    fnv_more(0xcbf29ce484222325, b)
}

fn kind_code(kind: EntryKind, internal: bool) -> (u8, u64) {
    match kind {
        EntryKind::Normal => (u8::from(internal), 0),
        EntryKind::Noop => (2, 0),
        EntryKind::Conf(ConfChange::AddLearner(x)) => (3, x),
        EntryKind::Conf(ConfChange::Promote(x)) => (4, x),
        EntryKind::Conf(ConfChange::Remove(x)) => (5, x),
    }
}

fn kind_of(code: u8, id: u64) -> Option<(EntryKind, bool)> {
    Some(match code {
        0 => (EntryKind::Normal, false),
        1 => (EntryKind::Normal, true),
        2 => (EntryKind::Noop, false),
        3 => (EntryKind::Conf(ConfChange::AddLearner(id)), false),
        4 => (EntryKind::Conf(ConfChange::Promote(id)), false),
        5 => (EntryKind::Conf(ConfChange::Remove(id)), false),
        _ => return None,
    })
}

/// `batch`: where the record's batch begins in the log.
fn enc_rec(r: &Rec, batch: u64, out: &mut Vec<u8>) {
    let (code, id) = kind_code(r.meta.kind, r.internal);
    let id = if says_its_batch(r) { batch.wrapping_add(1) } else { id };
    let start = out.len();
    out.extend_from_slice(&[0u8; REC_HEAD]);
    out.extend_from_slice(&r.meta.index.to_le_bytes());
    out.extend_from_slice(&r.meta.term.to_le_bytes());
    out.push(code);
    out.extend_from_slice(&id.to_le_bytes());
    out.extend_from_slice(&r.payload);
    let body_len = (out.len() - start - REC_HEAD) as u32;
    let h = fnv(&out[start + REC_HEAD..]);
    out[start..start + 4].copy_from_slice(&body_len.to_le_bytes());
    out[start + 4..start + REC_HEAD].copy_from_slice(&h.to_le_bytes());
}

/// Whether a record has room to say where its batch begins: all but the membership changes.
fn says_its_batch(r: &Rec) -> bool {
    !matches!(r.meta.kind, EntryKind::Conf(_))
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

/// The record at `pos`, where its batch begins if it says it, and where it ends; None if it
/// is not whole.
fn rec_at(buf: &[u8], pos: usize) -> Option<(EntryMeta, bool, Option<u64>, usize)> {
    let head = buf.get(pos..pos + REC_HEAD)?;
    let blen = u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
    let end = pos + REC_HEAD + blen;
    let body = buf.get(pos + REC_HEAD..end).filter(|b| b.len() >= REC_BODY_MIN)?;
    let id = u64_at(body, 17);
    let (kind, internal) = kind_of(body[16], id)?;
    let batch = if matches!(kind, EntryKind::Conf(_)) { None } else { id.checked_sub(1) };
    (fnv(body) == u64_at(head, 4)).then_some((EntryMeta { index: u64_at(body, 0), term: u64_at(body, 8), kind }, internal, batch, end))
}

/// What a log file holds.
struct Parsed {
    /// The records, with their offsets, and the length they take: what follows is to be cut off.
    recs: Vec<(Rec, u64)>,
    len: usize,
    /// Whether the last one says where its batch begins: the next was written over room ahead.
    marked: bool,
}

/// Reads a log file: damage is an error, but for the last batch, which a crash cut short.
fn parse_log(buf: &[u8]) -> Result<Parsed, String> {
    let n = buf.iter().rposition(|b| *b != 0).map_or(0, |i| i + 1);
    let mut p = Parsed { recs: Vec::new(), len: 0, marked: false };
    while p.len < n {
        let pos = p.len;
        let Some((meta, internal, batch, end)) = rec_at(buf, pos) else {
            // What comes after: written once this was on disk, unless it is of the same batch.
            let last = p.recs.last().map_or(0, |(r, _)| r.meta.index);
            let mut whole = (pos + 1..n).filter(|at| buf.get(at + REC_HEAD..at + REC_HEAD + 8).is_some_and(|i| (last + 1..=last + (1 << 32)).contains(&u64_at(i, 0))))
                .filter_map(|at| rec_at(buf, at)).peekable();
            let cut = match whole.peek() {
                Some(_) => p.marked && whole.all(|(_, _, batch, _)| batch.is_some_and(|b| b <= pos as u64)),
                None => p.marked || buf.get(pos..pos + 4).is_none_or(|l| pos + REC_HEAD + u32::from_le_bytes(l.try_into().unwrap()) as usize >= buf.len()),
            };
            if cut {
                break;
            }
            return Err(format!("raft log: a damaged record at byte {pos}, followed by more"));
        };
        if let Some((prev, _)) = p.recs.last() {
            if meta.index != prev.meta.index + 1 {
                return Err(format!("raft log: entry {} follows {}", meta.index, prev.meta.index));
            }
        }
        p.recs.push((Rec { meta, internal, payload: Arc::new(buf[pos + REC_HEAD + REC_BODY_MIN..end].to_vec()) }, pos as u64));
        (p.len, p.marked) = (end, batch.is_some());
    }
    Ok(p)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Replaces `dir/name` whole: a temporary file, synced, renamed, the directory synced.
fn write_atomic(dir: &Path, name: &str, parts: &[&[u8]]) -> io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    {
        let mut f = File::create(&tmp)?;
        for p in parts {
            f.write_all(p)?;
        }
        f.sync_all()?;
    }
    fs::rename(&tmp, dir.join(name))?;
    sync_dir(dir)
}

fn write_snapshot(dir: &Path, meta: &SnapMeta, data: &[u8]) -> io::Result<()> {
    let mj = serde_json::to_vec(meta).map_err(io::Error::other)?;
    let mut head = SNAP_MAGIC.to_vec();
    head.extend_from_slice(&(mj.len() as u32).to_le_bytes());
    head.extend_from_slice(&mj);
    head.extend_from_slice(&(data.len() as u64).to_le_bytes());
    let h = fnv_more(fnv(&head), data);
    write_atomic(dir, &format!("snap.{}", meta.index), &[&head, data, &h.to_le_bytes()])
}

fn read_snapshot(path: &Path) -> io::Result<(SnapMeta, Vec<u8>)> {
    let b = fs::read(path)?;
    let bad = || io::Error::other(format!("{}: a damaged snapshot", path.display()));
    if b.len() < 8 + 4 + 8 + 8 || &b[..8] != SNAP_MAGIC {
        return Err(bad());
    }
    let ml = u32::from_le_bytes(b[8..12].try_into().unwrap()) as usize;
    if b.len() < 12 + ml + 16 {
        return Err(bad());
    }
    let meta: SnapMeta = serde_json::from_slice(&b[12..12 + ml]).map_err(|_| bad())?;
    let dl = u64_at(&b, 12 + ml) as usize;
    let ds = 12 + ml + 8;
    if b.len() != ds + dl + 8 || fnv(&b[..ds + dl]) != u64_at(&b, ds + dl) {
        return Err(bad());
    }
    Ok((meta, b[ds..ds + dl].to_vec()))
}

fn snap_files(dir: &Path) -> Vec<(u64, PathBuf)> {
    let mut out: Vec<(u64, PathBuf)> = fs::read_dir(dir).into_iter().flatten().flatten()
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            Some((name.strip_prefix("snap.")?.parse::<u64>().ok()?, e.path()))
        })
        .collect();
    out.sort();
    out
}

/// A new cluster of one from this member's storage, as etcd's --force-new-cluster: every entry
/// of its log is taken as committed (an acknowledged write had reached a majority, which this
/// member may have been part of; what it has is the most there is now), and every other member
/// is removed, by membership entries appended and committed here. It then elects itself, and
/// self-repair (`--control-plane-size`) can grow the set again from candidate nodes. The other
/// members must not come back with their old state: their ids are no longer members, and this is
/// now another set, which refuses their messages. `data`: the snapshot's.
fn force_alone(st: &mut Storage, id: u64, data: &[u8]) -> io::Result<()> {
    let (voters, learners) = members_at(&st.snap, st.ents.iter().map(|(r, _)| r));
    let term = st.hard.term.max(st.ents.back().map_or(st.snap.term, |(r, _)| r.meta.term));
    let mut changes = Vec::new();
    if !voters.contains(&id) {
        changes.push(ConfChange::Promote(id));
    }
    changes.extend(voters.iter().chain(learners.iter()).filter(|x| **x != id).map(|x| ConfChange::Remove(*x)));
    if !changes.is_empty() {
        st.join_set(new_set(), data)?;
    }
    let first = st.last() + 1;
    let recs: Vec<Rec> = changes.iter().enumerate().map(|(i, cc)| Rec {
        meta: EntryMeta { index: first + i as u64, term, kind: EntryKind::Conf(*cc) },
        internal: false,
        payload: Arc::new(Vec::new()),
    }).collect();
    st.append(recs)?;
    let hs = HardState { term, vote: st.hard.vote, commit: st.last() };
    st.save_hard(hs)?;
    warn!("raft {id}: --force-new-cluster: a cluster of this member alone, from its state up to {} (members removed: {:?})", st.last(),
        changes.iter().filter_map(|c| match c { ConfChange::Remove(x) => Some(*x), _ => None }).collect::<Vec<_>>());
    Ok(())
}

/// A set of one whose state machine holds changes its log did not make: a single server's store
/// put under Raft by a kib before 0.5.68 (its log began empty), or a server started for a while
/// without Raft. A snapshot of all it holds is taken before anything else, so that the servers
/// joining get it; its data. With other members it is too late for that (they may already
/// differ): it is said, loudly.
fn keep_unlogged(st: &mut Storage, id: u64, sm: &dyn StateMachine, snap: &[u8]) -> io::Result<Option<Vec<u8>>> {
    let (first, last) = ends(st.ents.iter().map(|(r, _)| r));
    if !sm.unlogged((st.snap.index > 0).then_some(snap), first.as_ref().map(|p| p.as_slice()), last.as_ref().map(|p| p.as_slice())) {
        return Ok(None);
    }
    let (voters, learners) = members_at(&st.snap, st.ents.iter().map(|(r, _)| r));
    if voters.iter().chain(learners.iter()).any(|v| *v != id) {
        error!("raft {id}: a server of this control plane had objects its log never held (written before it was one of several, by a kib before 0.5.68, or without \
            --raft-peers since): the servers may hold different ones. Compare them, keep the right one with --force-new-cluster, and let the others join again with an empty state (docs/ha.md)");
        return Ok(None);
    }
    // All of it: its state is the only one there is. Entries it had not applied were never
    // acknowledged, and may bear the versions of changes made since without them.
    let index = st.last().max(1);
    let term = st.ents.back().map_or(st.snap.term.max(1), |(r, _)| r.meta.term);
    let data = sm.snapshot().1;
    let set = if st.snap.set > SET_OF_SEVERAL { st.snap.set } else { new_set() };
    let meta = SnapMeta { index, term, voters: vec![id], learners: Vec::new(), addrs: st.snap.addrs.clone(), set };
    st.compact(meta, &data)?;
    st.save_hard(HardState { term: st.hard.term.max(term), vote: st.hard.vote, commit: index })?;
    warn!("raft {id}: the state held changes its log did not (written without Raft): a snapshot of all of it taken at {index}");
    Ok(Some(data))
}

struct Storage {
    dir: PathBuf,
    log: File,
    /// Where the next batch goes, and where the file ends.
    len: u64,
    room: u64,
    /// The log's last record says where its batch begins: the next may go over room ahead.
    marked: bool,
    /// The entries after the snapshot, with their offsets in `log`.
    ents: VecDeque<(Rec, u64)>,
    hard: HardState,
    snap: SnapMeta,
    _lock: File,
}

impl Storage {
    /// The storage in `dir`, created with `bootstrap` and `held` as its first snapshot if new;
    /// and the latest snapshot's data.
    fn open(dir: &Path, bootstrap: SnapMeta, held: Vec<u8>) -> io::Result<(Storage, Vec<u8>)> {
        use std::os::fd::AsRawFd;
        fs::create_dir_all(dir)?;
        let lock = OpenOptions::new().create(true).truncate(false).write(true).open(dir.join("lock"))?;
        // A child the process just forked (a plugin, crun) holds the lock's file until its exec
        // closes it: a moment, waited for; another server holding it for good is refused.
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            if std::time::Instant::now() >= deadline {
                return Err(io::Error::other(format!("{}: in use by another process", dir.display())));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        for e in fs::read_dir(dir)?.flatten() {
            if e.file_name().to_string_lossy().ends_with(".tmp") {
                let _ = fs::remove_file(e.path());
            }
        }
        let snaps = snap_files(dir);
        let (snap, data) = match snaps.last() {
            Some((_, p)) => read_snapshot(p)?,
            None => {
                write_snapshot(dir, &bootstrap, &held)?;
                (bootstrap, held)
            }
        };
        for (i, p) in &snaps {
            if *i < snap.index {
                let _ = fs::remove_file(p);
            }
        }
        let hard = match fs::read(dir.join("hardstate")) {
            Ok(b) if b.len() == 32 && fnv(&b[..24]) == u64_at(&b, 24) => HardState { term: u64_at(&b, 0), vote: u64_at(&b, 8), commit: u64_at(&b, 16) },
            Ok(_) => return Err(io::Error::other(format!("{}: a damaged hard state", dir.display()))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => HardState { term: snap.term, vote: 0, commit: snap.index },
            Err(e) => return Err(e),
        };
        let path = dir.join("log");
        let buf = match fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e),
        };
        let Parsed { recs, len: valid, mut marked } = parse_log(&buf).map_err(io::Error::other)?;
        let log = OpenOptions::new().create(true).truncate(false).write(true).open(&path)?;
        let mut len = valid as u64;
        if valid < buf.len() {
            if buf[valid..].iter().any(|b| *b != 0) {
                warn!("raft log {}: a damaged tail dropped, from byte {valid} on (a write cut short)", path.display());
            }
            log.set_len(len)?;
            log.sync_all()?;
        }
        // The entries after the snapshot, if they continue it (else they are of an older
        // history, superseded by the snapshot installed over them).
        let at_snap = recs.iter().find(|(r, _)| r.meta.index == snap.index).map(|(r, _)| r.meta.term);
        let mut ents: VecDeque<(Rec, u64)> = recs.into_iter().filter(|(r, _)| r.meta.index > snap.index).collect();
        let continues = ents.front().map_or(true, |(r, _)| r.meta.index == snap.index + 1) && at_snap.map_or(true, |t| t == snap.term);
        if !continues {
            ents.clear();
            log.set_len(0)?;
            log.sync_all()?;
            (len, marked) = (0, false);
        }
        Ok((Storage { dir: dir.to_path_buf(), log, len, room: len, marked, ents, hard, snap, _lock: lock }, data))
    }

    fn last(&self) -> u64 {
        self.ents.back().map_or(self.snap.index, |(r, _)| r.meta.index)
    }

    fn get(&self, i: u64) -> Option<&Rec> {
        let first = self.ents.front()?.0.meta.index;
        if i < first {
            return None;
        }
        self.ents.get((i - first) as usize).map(|(r, _)| r)
    }

    fn append(&mut self, recs: Vec<Rec>) -> io::Result<()> {
        let mut last = self.last();
        for r in &recs {
            if r.meta.index != last + 1 {
                return Err(io::Error::other(format!("raft log: appending {} after {last}", r.meta.index)));
            }
            last = r.meta.index;
        }
        // A membership change does not say where its batch begins: it goes in one of its own.
        let mut recs = recs.into_iter().peekable();
        while let Some(r) = recs.next() {
            let (says, mut buf) = (says_its_batch(&r), Vec::new());
            let mut add = vec![(r, self.len)];
            enc_rec(&add[0].0, self.len, &mut buf);
            while let Some(r) = recs.next_if(|r| says && says_its_batch(r)) {
                let off = self.len + buf.len() as u64;
                enc_rec(&r, self.len, &mut buf);
                add.push((r, off));
            }
            if let Err(e) = self.put(&buf, says) {
                let _ = self.cut(self.len);
                return Err(e);
            }
            self.ents.extend(add);
        }
        Ok(())
    }

    /// Writes a batch after the others, on disk once back: over room made ahead where the last
    /// record and this one's say where their batches begin (`says`), else at the file's end.
    fn put(&mut self, batch: &[u8], says: bool) -> io::Result<()> {
        use std::os::unix::fs::FileExt;
        static NOTHING: [u8; 16 << 10] = [0; 16 << 10];
        let ahead = self.marked && says;
        if !ahead && self.room > self.len {
            self.cut(self.len)?;
        }
        self.log.write_all_at(batch, self.len)?;
        let at = self.len + batch.len() as u64;
        let mut room = self.room.max(at);
        if ahead && at >= self.room {
            let to = (at + 1).next_multiple_of(AHEAD);
            while room < to {
                let n = (to - room).min(NOTHING.len() as u64);
                if self.log.write_all_at(&NOTHING[..n as usize], room).is_err() {
                    // No place for more than the batch: it goes alone.
                    self.log.set_len(at)?;
                    room = at;
                    break;
                }
                room += n;
            }
        }
        self.log.sync_data()?;
        (self.len, self.room, self.marked) = (at, room, says);
        Ok(())
    }

    /// Ends the file at `len`.
    fn cut(&mut self, len: u64) -> io::Result<()> {
        self.log.set_len(len)?;
        self.log.sync_data()?;
        (self.len, self.room) = (len, len);
        Ok(())
    }

    /// Deletes the entries from `from` on.
    fn truncate_from(&mut self, from: u64) -> io::Result<()> {
        let Some(first) = self.ents.front().map(|(r, _)| r.meta.index) else { return Ok(()) };
        if from > self.last() {
            return Ok(());
        }
        if from < first {
            return Err(io::Error::other(format!("raft log: truncating from {from}, before the first entry {first}")));
        }
        let pos = (from - first) as usize;
        self.cut(self.ents[pos].1)?;
        self.ents.truncate(pos);
        self.marked = self.ents.back().is_some_and(|(r, _)| says_its_batch(r));
        Ok(())
    }

    /// Term and vote must be durable before what depends on them is sent: synced each time.
    fn save_hard(&mut self, hs: HardState) -> io::Result<()> {
        let mut b = Vec::with_capacity(32);
        b.extend_from_slice(&hs.term.to_le_bytes());
        b.extend_from_slice(&hs.vote.to_le_bytes());
        b.extend_from_slice(&hs.commit.to_le_bytes());
        let h = fnv(&b);
        b.extend_from_slice(&h.to_le_bytes());
        write_atomic(&self.dir, "hardstate", &[&b])?;
        self.hard = hs;
        Ok(())
    }

    fn drop_old_snapshots(&self) {
        for (i, p) in snap_files(&self.dir) {
            if i < self.snap.index {
                let _ = fs::remove_file(p);
            }
        }
    }

    /// A snapshot received from the leader: it replaces the whole log.
    fn install(&mut self, meta: SnapMeta, data: &[u8]) -> io::Result<()> {
        write_snapshot(&self.dir, &meta, data)?;
        self.cut(0)?;
        self.marked = false;
        self.ents.clear();
        self.snap = meta;
        self.drop_old_snapshots();
        Ok(())
    }

    /// A snapshot of this node's state: the log up to it goes.
    fn compact(&mut self, meta: SnapMeta, data: &[u8]) -> io::Result<()> {
        write_snapshot(&self.dir, &meta, data)?;
        let keep: Vec<Rec> = self.ents.iter().filter(|(r, _)| r.meta.index > meta.index).map(|(r, _)| r.clone()).collect();
        let mut buf = Vec::new();
        let mut ents = VecDeque::with_capacity(keep.len());
        for r in keep {
            let off = buf.len() as u64;
            enc_rec(&r, off, &mut buf);
            ents.push_back((r, off));
        }
        write_atomic(&self.dir, "log", &[&buf])?;
        self.log = OpenOptions::new().write(true).open(self.dir.join("log"))?;
        self.len = buf.len() as u64;
        self.room = self.len;
        self.marked = ents.back().is_some_and(|(r, _)| says_its_batch(r));
        self.ents = ents;
        self.snap = meta;
        self.drop_old_snapshots();
        Ok(())
    }

    /// The set it is a member of from now on, written beside its snapshot (`data`).
    fn join_set(&mut self, set: u64, data: &[u8]) -> io::Result<()> {
        let meta = SnapMeta { set, ..self.snap.clone() };
        write_snapshot(&self.dir, &meta, data)?;
        self.snap = meta;
        Ok(())
    }

    fn snapshot_data(&self) -> io::Result<Vec<u8>> {
        Ok(read_snapshot(&self.dir.join(format!("snap.{}", self.snap.index)))?.1)
    }
}

// ---------------------------------------------------------------------------------------------
// Wire format: `KRB1 | header_len u32 | header JSON | (blob_len u64 | blob)*`. The header is an
// `Envelope`; the blobs, in order: the snapshot chunk's bytes if `chunk` is set, then for each
// Append, one per Normal entry: a flag byte (1 for the address book's) and the payload.

#[derive(Serialize, Deserialize)]
struct Envelope {
    from: u64,
    to: u64,
    /// The sender's address, for a receiver that does not know it yet (a new member).
    #[serde(default)]
    addr: String,
    msgs: Vec<Message>,
    #[serde(default)]
    chunk: Option<Chunk>,
    /// The sender's set (`SnapMeta::set`).
    #[serde(default)]
    set: u64,
}

/// A piece of the snapshot at `index`; the last one (offset + its length = total) comes with
/// the InstallSnapshot message and the snapshot's address book.
#[derive(Clone, Serialize, Deserialize)]
struct Chunk {
    index: u64,
    offset: u64,
    total: u64,
    #[serde(default)]
    addrs: BTreeMap<u64, String>,
}

const WIRE_MAGIC: &[u8; 4] = b"KRB1";

fn encode_batch(env: &Envelope, blobs: &[(Option<u8>, &[u8])]) -> Vec<u8> {
    let h = serde_json::to_vec(env).unwrap_or_default();
    let size: usize = blobs.iter().map(|(_, b)| b.len() + 9).sum();
    let mut out = Vec::with_capacity(8 + h.len() + size);
    out.extend_from_slice(WIRE_MAGIC);
    out.extend_from_slice(&(h.len() as u32).to_le_bytes());
    out.extend_from_slice(&h);
    for (flag, b) in blobs {
        let n = b.len() as u64 + u64::from(flag.is_some());
        out.extend_from_slice(&n.to_le_bytes());
        if let Some(f) = flag {
            out.push(*f);
        }
        out.extend_from_slice(b);
    }
    out
}

fn decode_batch(b: &[u8]) -> Result<(Envelope, Vec<&[u8]>), String> {
    if b.len() < 8 || &b[..4] != WIRE_MAGIC {
        return Err("not a raft batch".into());
    }
    let hl = u32::from_le_bytes(b[4..8].try_into().unwrap()) as usize;
    if b.len() < 8 + hl {
        return Err("a raft batch cut short".into());
    }
    let env: Envelope = serde_json::from_slice(&b[8..8 + hl]).map_err(|e| format!("a raft batch's header: {e}"))?;
    let mut blobs = Vec::new();
    let mut pos = 8 + hl;
    while pos < b.len() {
        if b.len() - pos < 8 {
            return Err("a raft batch cut short".into());
        }
        let n = u64_at(b, pos) as usize;
        pos += 8;
        if b.len() - pos < n {
            return Err("a raft batch cut short".into());
        }
        blobs.push(&b[pos..pos + n]);
        pos += n;
    }
    Ok((env, blobs))
}

// ---------------------------------------------------------------------------------------------
// Senders: a thread per peer, a bounded queue, batches over one keep-alive connection.

enum Out {
    Msg(Message, Vec<(bool, Arc<Vec<u8>>)>),
    Snap(Message, Arc<Vec<u8>>, BTreeMap<u64, String>),
}

struct LinkCtx {
    from: u64,
    from_addr: String,
    tls: Option<ClientTls>,
    events: SyncSender<Event>,
    chunk: usize,
    shared: Arc<Shared>,
}

impl LinkCtx {
    fn set(&self) -> u64 {
        self.shared.set.load(Ordering::Acquire)
    }
}

struct Link {
    to: u64,
    q: Mutex<LinkQ>,
    cv: Condvar,
}

struct LinkQ {
    out: VecDeque<Out>,
    addr: String,
    stop: bool,
    dropped: u64,
    failures: u64,
    /// A refusal by the peer (not of its set) was logged.
    told: bool,
}

const LINK_QUEUE: usize = 8192;
const BATCH_BYTES: usize = 8 << 20;

impl Link {
    fn start(to: u64, addr: String, ctx: Arc<LinkCtx>) -> Arc<Link> {
        let l = Arc::new(Link { to, q: Mutex::new(LinkQ { out: VecDeque::new(), addr, stop: false, dropped: 0, failures: 0, told: false }), cv: Condvar::new() });
        let l2 = l.clone();
        let from = ctx.from;
        if let Err(e) = std::thread::Builder::new().name(format!("ha-link-{to}")).spawn(move || l2.run(&ctx)) {
            warn!("raft {from}: no thread for the link to {to}: {e}; nothing will be sent to it");
        }
        l
    }

    /// False if dropped (the queue is full).
    fn push(&self, o: Out) -> bool {
        let mut q = self.q.lock().unwrap();
        if q.out.len() >= LINK_QUEUE {
            q.dropped += 1;
            return false;
        }
        q.out.push_back(o);
        self.cv.notify_one();
        true
    }

    fn stop(&self) {
        self.q.lock().unwrap().stop = true;
        self.cv.notify_all();
    }

    fn run(&self, ctx: &LinkCtx) {
        let mut conn: Option<BufReader<Box<dyn Rw>>> = None;
        let mut backoff = Duration::ZERO;
        loop {
            let (batch, addr) = {
                let mut q = self.q.lock().unwrap();
                while q.out.is_empty() && !q.stop {
                    q = self.cv.wait(q).unwrap();
                }
                if q.stop {
                    return;
                }
                (q.out.drain(..).collect::<Vec<Out>>(), q.addr.clone())
            };
            let mut msgs = Vec::new();
            let mut snaps = Vec::new();
            for o in batch {
                match o {
                    Out::Msg(m, b) => msgs.push((m, b)),
                    Out::Snap(m, d, a) => snaps.push((m, d, a)),
                }
            }
            let mut res = self.send_msgs(ctx, &mut conn, &addr, msgs);
            for (m, data, addrs) in snaps {
                if res.is_ok() {
                    res = self.send_snapshot(ctx, &mut conn, &addr, m, &data, addrs);
                }
                if res.is_err() {
                    let _ = ctx.events.try_send(Event::SnapshotFailed(self.to));
                }
            }
            match res {
                Ok(()) => {
                    if backoff > Duration::ZERO {
                        debug!("raft {} -> {} at {addr}: reachable again", ctx.from, self.to);
                    }
                    backoff = Duration::ZERO
                }
                Err(e) => {
                    conn = None;
                    backoff = (backoff * 2).clamp(Duration::from_millis(20), Duration::from_secs(1));
                    let mut q = self.q.lock().unwrap();
                    q.failures += 1;
                    if e.to_string().starts_with("403 ") && !std::mem::replace(&mut q.told, true) {
                        warn!("raft {} -> {} at {addr}: refused: {e}", ctx.from, self.to);
                    }
                    if q.failures == 1 || q.failures % 100 == 0 {
                        debug!("raft {} -> {} at {addr}: {e} ({} failures)", ctx.from, self.to, q.failures);
                    }
                    // What was queued meanwhile is stale by the time the peer is back.
                    for o in q.out.drain(..) {
                        if let Out::Snap(..) = o {
                            let _ = ctx.events.try_send(Event::SnapshotFailed(self.to));
                        }
                    }
                    let (q2, _) = self.cv.wait_timeout_while(q, backoff, |q| !q.stop).unwrap();
                    if q2.stop {
                        return;
                    }
                }
            }
        }
    }

    fn send_msgs(&self, ctx: &LinkCtx, conn: &mut Option<BufReader<Box<dyn Rw>>>, addr: &str, msgs: Vec<(Message, Vec<(bool, Arc<Vec<u8>>)>)>) -> io::Result<()> {
        let mut i = 0;
        while i < msgs.len() {
            let mut size = 0;
            let mut j = i;
            while j < msgs.len() && (j == i || size < BATCH_BYTES) {
                size += msgs[j].1.iter().map(|(_, p)| p.len() + 9).sum::<usize>() + 64;
                j += 1;
            }
            let part = &msgs[i..j];
            let env = Envelope { from: ctx.from, to: self.to, addr: ctx.from_addr.clone(), msgs: part.iter().map(|(m, _)| m.clone()).collect(), chunk: None, set: ctx.set() };
            let blobs: Vec<(Option<u8>, &[u8])> = part.iter().flat_map(|(_, b)| b.iter().map(|(int, p)| (Some(u8::from(*int)), p.as_slice()))).collect();
            post(conn, addr, ctx.tls.as_ref(), &encode_batch(&env, &blobs))?;
            i = j;
        }
        Ok(())
    }

    fn send_snapshot(&self, ctx: &LinkCtx, conn: &mut Option<BufReader<Box<dyn Rw>>>, addr: &str, m: Message, data: &[u8], addrs: BTreeMap<u64, String>) -> io::Result<()> {
        let Body::InstallSnapshot { index, .. } = m.body else { return Ok(()) };
        let total = data.len();
        let mut off = 0;
        let mut m = Some(m);
        let mut addrs = Some(addrs);
        loop {
            let end = (off + ctx.chunk).min(total);
            let last = end == total;
            let chunk = Chunk { index, offset: off as u64, total: total as u64, addrs: if last { addrs.take().unwrap_or_default() } else { BTreeMap::new() } };
            let msgs = if last { m.take().into_iter().collect() } else { Vec::new() };
            let env = Envelope { from: ctx.from, to: self.to, addr: ctx.from_addr.clone(), msgs, chunk: Some(chunk), set: ctx.set() };
            post(conn, addr, ctx.tls.as_ref(), &encode_batch(&env, &[(None, &data[off..end])]))?;
            if last {
                return Ok(());
            }
            off = end;
            // Heartbeats and the rest go on between the chunks.
            let extra: Vec<(Message, Vec<(bool, Arc<Vec<u8>>)>)> = {
                let mut q = self.q.lock().unwrap();
                if q.stop {
                    return Err(io::Error::other("stopped"));
                }
                let (msgs, rest): (Vec<Out>, Vec<Out>) = q.out.drain(..).partition(|o| matches!(o, Out::Msg(..)));
                q.out.extend(rest);
                msgs.into_iter().filter_map(|o| if let Out::Msg(m, b) = o { Some((m, b)) } else { None }).collect()
            };
            self.send_msgs(ctx, conn, addr, extra)?;
        }
    }
}

fn host_of(addr: &str) -> String {
    let h = addr.rsplit_once(':').map_or(addr, |(h, _)| h);
    h.trim_start_matches('[').trim_end_matches(']').to_string()
}

fn dial(addr: &str, tls: Option<&ClientTls>) -> io::Result<BufReader<Box<dyn Rw>>> {
    let sa = addr.to_socket_addrs()?.next().ok_or_else(|| io::Error::other(format!("{addr}: no address")))?;
    let tcp = TcpStream::connect_timeout(&sa, Duration::from_secs(2))?;
    tcp.set_nodelay(true)?;
    tcp.set_read_timeout(Some(Duration::from_secs(10)))?;
    tcp.set_write_timeout(Some(Duration::from_secs(10)))?;
    let s: Box<dyn Rw> = match tls {
        None => Box::new(tcp),
        Some(t) => {
            let host = t.server_name.clone().unwrap_or_else(|| host_of(addr));
            let name = rustls::pki_types::ServerName::try_from(host.clone()).map_err(|e| io::Error::other(format!("{host}: {e}")))?;
            let conn = rustls::ClientConnection::new(t.config.clone(), name).map_err(io::Error::other)?;
            Box::new(rustls::StreamOwned::new(conn, tcp))
        }
    };
    Ok(BufReader::new(s))
}

/// One POST over the kept connection (a new one if none, or if the kept one was closed).
fn post(conn: &mut Option<BufReader<Box<dyn Rw>>>, addr: &str, tls: Option<&ClientTls>, body: &[u8]) -> io::Result<()> {
    let reused = conn.is_some();
    match post_on(conn, addr, tls, body) {
        Err(_) if reused => {
            *conn = None;
            post_on(conn, addr, tls, body)
        }
        r => r,
    }
}

fn post_on(conn: &mut Option<BufReader<Box<dyn Rw>>>, addr: &str, tls: Option<&ClientTls>, body: &[u8]) -> io::Result<()> {
    if conn.is_none() {
        *conn = Some(dial(addr, tls)?);
    }
    let c = conn.as_mut().unwrap();
    let head = format!("POST /raft/v1/messages HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n", body.len());
    let r = (|| {
        let w = c.get_mut();
        w.write_all(head.as_bytes())?;
        w.write_all(body)?;
        w.flush()?;
        let mut status = String::new();
        if c.read_line(&mut status)? == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        let code: u16 = status.split_whitespace().nth(1).and_then(|s| s.parse().ok()).ok_or_else(|| io::Error::other("a bad status line"))?;
        let (len, close) = read_headers(c)?;
        let mut out = vec![0u8; len];
        c.read_exact(&mut out)?;
        if code != 200 {
            return Err(io::Error::other(format!("{code} {}", String::from_utf8_lossy(&out))));
        }
        Ok(close)
    })();
    match r {
        Ok(close) => {
            if close {
                *conn = None;
            }
            Ok(())
        }
        Err(e) => {
            *conn = None;
            Err(e)
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The driver

struct Incoming {
    m: Message,
    blobs: Vec<(bool, Arc<Vec<u8>>)>,
    snap: Option<(Arc<Vec<u8>>, BTreeMap<u64, String>)>,
    from_addr: String,
    set: u64,
}

enum Event {
    Msg(Box<Incoming>),
    Propose { payload: Vec<u8>, deadline: Instant, reply: Sender<Result<u64, HaError>> },
    Conf { cc: ConfChange, addr: Option<String>, deadline: Instant, reply: Sender<Result<u64, HaError>> },
    Read { deadline: Instant, reply: Sender<Result<u64, HaError>> },
    Transfer { to: u64, reply: Sender<Result<u64, HaError>> },
    Status(Sender<Value>),
    SnapshotFailed(u64),
    Stop,
}

struct Pending {
    term: u64,
    deadline: Instant,
    reply: Sender<Result<u64, HaError>>,
}

struct ConfReq {
    cc: ConfChange,
    addr: Option<String>,
    deadline: Instant,
    reply: Sender<Result<u64, HaError>>,
}

struct ReadWaiter {
    deadline: Instant,
    reply: Sender<Result<u64, HaError>>,
    ctxs: Vec<u64>,
    /// The tick of the last ReadIndex sent; None to send one at the next tick.
    issued: Option<u64>,
}

#[derive(Serialize, Deserialize)]
struct AddrEntry {
    id: u64,
    addr: String,
}

struct Driver {
    id: u64,
    /// Leading in this term, from this index on (the new leader's empty entry): it says it
    /// leads (`is_leader`, the state machine's `role_changed`) only once it has applied that
    /// far, so every entry of earlier terms first.
    lead_from: (u64, u64),
    /// When each peer was last heard from (any message): a leader's progress of a member
    /// that died stays Replicate (nothing tells Raft otherwise), so this says who is there.
    heard: HashMap<u64, Instant>,
    tick: Duration,
    election_ticks: u64,
    snapshot_every: u64,
    raft: Raft,
    st: Storage,
    sm: Arc<dyn StateMachine>,
    shared: Arc<Shared>,
    rx: Receiver<Event>,
    link_ctx: Arc<LinkCtx>,
    addrs: BTreeMap<u64, String>,
    links: HashMap<u64, Arc<Link>>,
    /// Payloads of entries proposed or received since the last `ready`, by (index, term).
    staged: HashMap<(u64, u64), (bool, Arc<Vec<u8>>)>,
    /// Snapshots received with an InstallSnapshot, by index, until installed.
    recv_snaps: HashMap<u64, (Arc<Vec<u8>>, BTreeMap<u64, String>)>,
    /// The set of the leader this node follows, not yet on its disk (0: nothing to write).
    recv_set: u64,
    snap_cache: Option<(u64, Arc<Vec<u8>>)>,
    /// The last index applied (every kind of entry), and the state machine's at start.
    applied: u64,
    skip_upto: u64,
    pending: BTreeMap<u64, Pending>,
    conf_wait: Vec<ConfReq>,
    read_ctx: HashMap<u64, u64>,
    readers: HashMap<u64, ReadWaiter>,
    read_ready: Vec<(u64, Instant, Sender<Result<u64, HaError>>)>,
    next_ctx: u64,
    next_waiter: u64,
    ticks: u64,
    hard_dirty: bool,
    hard_at: Instant,
    last_snap_applied: u64,
    snapshots_taken: u64,
    snapshots_installed: u64,
    dropped: u64,
}

impl Driver {
    fn run(&mut self) {
        let mut next_tick = Instant::now() + self.tick;
        let mut stop = false;
        while !stop {
            let wait = next_tick.saturating_duration_since(Instant::now());
            match self.rx.recv_timeout(wait) {
                Ok(ev) => stop = !self.event(ev),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => stop = true,
            }
            for _ in 0..4096 {
                if stop {
                    break;
                }
                match self.rx.try_recv() {
                    Ok(ev) => stop = !self.event(ev),
                    Err(_) => break,
                }
            }
            let now = Instant::now();
            if now >= next_tick {
                self.on_tick(now);
                next_tick += self.tick;
                if next_tick < now {
                    next_tick = now + self.tick;
                }
            }
            if let Err(e) = self.process_ready().and_then(|_| self.maybe_snapshot()) {
                error!("raft {}: {e}; the node stops", self.id);
                break;
            }
        }
        self.shutdown();
    }

    fn not_leader(&self) -> HaError {
        let l = self.raft.leader().filter(|l| *l != self.id);
        HaError::NotLeader { leader: l, addr: l.and_then(|l| self.addrs.get(&l).cloned()) }
    }

    fn publish_leader(&self) {
        let l = self.raft.leader();
        *self.shared.leader.lock().unwrap() = (l, l.and_then(|l| self.addrs.get(&l).cloned()));
        self.shared.is_leader.store(self.leading(), Ordering::Release);
    }

    /// Leader, and caught up: everything committed before its term is applied here. Before,
    /// the state machine is behind the log (the last entries of the old leader, committed by
    /// this one's empty entry, are still to apply): a write made on it then (the store numbers
    /// its writes after what it has) would take the version of one of those entries, and the
    /// servers would apply different objects at the same version, each skipping the other's.
    fn leading(&self) -> bool {
        self.raft.role() == Role::Leader && self.lead_from.0 == self.raft.term() && self.applied >= self.lead_from.1
    }

    /// False to stop.
    fn event(&mut self, ev: Event) -> bool {
        match ev {
            Event::Msg(inc) => self.on_message(*inc),
            Event::Propose { payload, deadline, reply } => {
                if self.raft.role() != Role::Leader {
                    let _ = reply.send(Err(self.not_leader()));
                    return true;
                }
                match self.raft.propose(1) {
                    Ok(idx) => {
                        let term = self.raft.term();
                        self.staged.insert((idx[0], term), (false, Arc::new(payload)));
                        self.pending.insert(idx[0], Pending { term, deadline, reply });
                    }
                    Err(ProposeError::Busy) => {
                        let _ = reply.send(Err(HaError::Busy));
                    }
                    Err(_) => {
                        let _ = reply.send(Err(self.not_leader()));
                    }
                }
            }
            Event::Conf { cc, addr, deadline, reply } => {
                if let Some(r) = self.try_conf(ConfReq { cc, addr, deadline, reply }) {
                    self.conf_wait.push(r);
                }
            }
            Event::Read { deadline, reply } => {
                let w = self.next_waiter;
                self.next_waiter += 1;
                self.readers.insert(w, ReadWaiter { deadline, reply, ctxs: Vec::new(), issued: None });
                self.issue_read(w);
            }
            Event::Transfer { to, reply } => {
                let r = match self.raft.transfer_leadership(to) {
                    Ok(()) => Ok(0),
                    Err(ProposeError::Invalid) => Err(HaError::Invalid(format!("{to} is not a voter"))),
                    Err(ProposeError::Busy) => Err(HaError::Busy),
                    Err(ProposeError::NotLeader { .. }) => Err(self.not_leader()),
                };
                let _ = reply.send(r);
            }
            Event::Status(reply) => {
                let _ = reply.send(self.status());
            }
            Event::SnapshotFailed(to) => self.raft.report_snapshot(to, false),
            Event::Stop => return false,
        }
        true
    }

    fn on_message(&mut self, inc: Incoming) {
        let from = inc.m.from;
        self.heard.insert(from, Instant::now());
        if from != self.id && !inc.from_addr.is_empty() && !self.addrs.contains_key(&from) {
            self.addrs.insert(from, inc.from_addr.clone());
            self.publish_leader();
        }
        match &inc.m.body {
            Body::Append { entries, .. } => {
                let mut blobs = inc.blobs.into_iter();
                for e in entries.iter().filter(|e| e.kind == EntryKind::Normal) {
                    let Some(b) = blobs.next() else { return };
                    self.staged.insert((e.index, e.term), b);
                }
            }
            Body::InstallSnapshot { index, .. } => {
                let Some(s) = inc.snap else { return };
                self.recv_snaps.insert(*index, s);
            }
            _ => {}
        }
        // A joining server learns which set it is in from the leader it follows.
        let leads = matches!(inc.m.body, Body::Append { .. } | Body::Heartbeat { .. } | Body::InstallSnapshot { .. });
        self.raft.step(inc.m);
        if leads && inc.set != 0 && self.st.snap.set == 0 && self.raft.leader() == Some(from) {
            self.recv_set = inc.set;
        }
    }

    /// Some(req) to retry it at the next tick.
    fn try_conf(&mut self, req: ConfReq) -> Option<ConfReq> {
        if Instant::now() >= req.deadline {
            let _ = req.reply.send(Err(HaError::Timeout));
            return None;
        }
        if self.raft.role() != Role::Leader {
            let _ = req.reply.send(Err(self.not_leader()));
            return None;
        }
        if let ConfChange::Promote(x) = req.cc {
            // A learner becomes a voter only once caught up: a slow one never costs the quorum.
            let commit = self.raft.commit();
            if self.raft.learners().contains(&x) && self.raft.progress(x).map_or(true, |p| p.match_index < commit) {
                return Some(req);
            }
        }
        match self.raft.propose_conf(req.cc) {
            Ok(i) => {
                info!("raft {}: membership change {:?}{} proposed at {i}", self.id, req.cc, req.addr.as_ref().map_or(String::new(), |a| format!(" ({a})")));
                let term = self.raft.term();
                if let (ConfChange::AddLearner(x), Some(addr)) = (req.cc, &req.addr) {
                    self.addrs.insert(x, addr.clone());
                    if let Some(l) = self.links.get(&x) {
                        l.q.lock().unwrap().addr = addr.clone();
                    }
                    if let Ok(v) = self.raft.propose(1) {
                        let p = serde_json::to_vec(&AddrEntry { id: x, addr: addr.clone() }).unwrap_or_default();
                        self.staged.insert((v[0], term), (true, Arc::new(p)));
                    }
                }
                self.pending.insert(i, Pending { term, deadline: req.deadline, reply: req.reply });
                None
            }
            Err(ProposeError::Busy) => Some(req),
            Err(ProposeError::Invalid) => {
                warn!("raft {}: membership change {:?} refused: it does not apply to the membership", self.id, req.cc);
                let _ = req.reply.send(Err(HaError::Invalid(format!("{:?} does not apply to the membership", req.cc))));
                None
            }
            Err(ProposeError::NotLeader { .. }) => {
                let _ = req.reply.send(Err(self.not_leader()));
                None
            }
        }
    }

    fn issue_read(&mut self, w: u64) {
        let ctx = self.next_ctx;
        self.next_ctx = self.next_ctx.wrapping_add(1);
        let ok = self.raft.read_index(ctx).is_ok();
        let ticks = self.ticks;
        let Some(r) = self.readers.get_mut(&w) else { return };
        if ok {
            r.ctxs.push(ctx);
            r.issued = Some(ticks);
            self.read_ctx.insert(ctx, w);
        } else {
            r.issued = None;
        }
    }

    fn on_tick(&mut self, now: Instant) {
        self.ticks += 1;
        self.raft.tick();
        // Expired callers.
        let expired: Vec<u64> = self.pending.iter().filter(|(_, p)| p.deadline <= now).map(|(i, _)| *i).collect();
        if !expired.is_empty() {
            debug!("raft {}: {} proposals timed out uncommitted (from {}), commit {}", self.id, expired.len(), expired[0], self.raft.commit());
        }
        for i in expired {
            if let Some(p) = self.pending.remove(&i) {
                let _ = p.reply.send(Err(HaError::Timeout));
            }
        }
        let expired: Vec<u64> = self.readers.iter().filter(|(_, r)| r.deadline <= now).map(|(w, _)| *w).collect();
        for w in expired {
            if let Some(r) = self.readers.remove(&w) {
                for c in r.ctxs {
                    self.read_ctx.remove(&c);
                }
                let _ = r.reply.send(Err(HaError::Timeout));
            }
        }
        self.read_ready.retain(|(_, d, reply)| {
            if *d <= now {
                let _ = reply.send(Err(HaError::Timeout));
                false
            } else {
                true
            }
        });
        // A ReadIndex may be lost (a dropped message, a leader change): ask again.
        let again: Vec<u64> = self.readers.iter().filter(|(_, r)| r.issued.map_or(true, |t| self.ticks >= t + self.election_ticks)).map(|(w, _)| *w).collect();
        for w in again {
            self.issue_read(w);
        }
        for r in std::mem::take(&mut self.conf_wait) {
            if let Some(r) = self.try_conf(r) {
                self.conf_wait.push(r);
            }
        }
        if self.hard_dirty && self.hard_at.elapsed() >= Duration::from_secs(1) {
            let hs = self.raft.hard_state();
            match self.st.save_hard(hs) {
                Ok(()) => {
                    self.hard_dirty = false;
                    self.hard_at = Instant::now();
                }
                Err(e) => warn!("raft {}: the hard state: {e}", self.id),
            }
        }
    }

    /// The core's loop, in its order (raft.rs).
    fn process_ready(&mut self) -> io::Result<()> {
        while self.raft.has_ready() {
            let rd = self.raft.ready();
            if let Some((role, leader)) = rd.soft_state {
                self.on_role(role, leader);
            }
            if let Some(meta) = rd.snapshot {
                self.install(meta)?;
            }
            if let Some(from) = rd.truncate_from {
                self.st.truncate_from(from)?;
                // Replaced: those entries will not commit.
                let gone: Vec<u64> = self.pending.range(from..).map(|(i, _)| *i).collect();
                for i in gone {
                    if let Some(p) = self.pending.remove(&i) {
                        let _ = p.reply.send(Err(self.not_leader()));
                    }
                }
            }
            if !rd.entries.is_empty() {
                let mut recs = Vec::with_capacity(rd.entries.len());
                for e in &rd.entries {
                    let (internal, payload) = match e.kind {
                        EntryKind::Normal => self.staged.remove(&(e.index, e.term)).ok_or_else(|| io::Error::other(format!("raft: no payload for entry {} of term {}", e.index, e.term)))?,
                        _ => (false, Arc::new(Vec::new())),
                    };
                    recs.push(Rec { meta: *e, internal, payload });
                }
                self.st.append(recs)?;
            }
            self.staged.clear();
            if let Some(hs) = rd.hard_state {
                if hs.term != self.st.hard.term {
                    info!("raft {}: term {} (was {})", self.id, hs.term, self.st.hard.term);
                }
                if hs.term != self.st.hard.term || hs.vote != self.st.hard.vote {
                    self.st.save_hard(hs)?;
                    self.hard_dirty = false;
                    self.hard_at = Instant::now();
                } else {
                    self.hard_dirty = true;
                }
            }
            // Only now, with what they promise on disk, the messages.
            for (to, m) in rd.messages {
                self.send(to, m)?;
            }
            if let Some(c) = rd.committed {
                self.apply_to(c)?;
            }
            for (ctx, index) in rd.read_states {
                let Some(w) = self.read_ctx.remove(&ctx) else { continue };
                let Some(r) = self.readers.remove(&w) else { continue };
                for c in &r.ctxs {
                    self.read_ctx.remove(c);
                }
                if self.applied >= index {
                    let _ = r.reply.send(Ok(index));
                } else {
                    self.read_ready.push((index, r.deadline, r.reply));
                }
            }
            if let Some((voters, learners)) = rd.membership {
                let members: BTreeSet<u64> = voters.iter().chain(learners.iter()).copied().collect();
                self.links.retain(|id, l| {
                    let keep = members.contains(id);
                    if !keep {
                        l.stop();
                    }
                    keep
                });
                info!("raft {}: voters {voters:?}, learners {learners:?}", self.id);
                // On disk at once, not within the second the commit index alone may take: a
                // leader that had missed two changes at its restart could elect itself with a
                // majority of what the members were, beside one of what they are.
                self.st.save_hard(self.raft.hard_state())?;
                self.hard_dirty = false;
                self.hard_at = Instant::now();
            }
            self.raft.advance();
        }
        // A snapshot the core did not take (its log already had that point) is not kept.
        self.recv_snaps.clear();
        if self.recv_set != 0 && self.st.snap.set == 0 {
            let data = self.st.snapshot_data()?;
            self.st.join_set(self.recv_set, &data)?;
            self.shared.set.store(self.recv_set, Ordering::Release);
        }
        self.recv_set = 0;
        Ok(())
    }

    fn on_role(&mut self, role: Role, leader: Option<u64>) {
        if role == Role::Leader && self.lead_from.0 != self.raft.term() {
            self.lead_from = (self.raft.term(), self.raft.last_index());
        }
        let was = self.shared.is_leader.load(Ordering::Acquire);
        let before = self.shared.leader.lock().unwrap().0;
        self.publish_leader();
        let is = self.leading();
        if role == Role::Leader && !is {
            debug!("raft {}: elected for term {}; leads once applied up to {} (now {})", self.id, self.raft.term(), self.lead_from.1, self.applied);
            return;
        }
        if is != was || role == Role::Follower {
            debug!("raft {}: {role:?} in term {}, leader {leader:?}", self.id, self.raft.term());
        }
        let term = self.raft.term();
        if is && !was {
            info!("raft {}: leader for term {term}", self.id);
        } else if was && !is {
            info!("raft {}: no longer the leader in term {term}, leader now {leader:?}", self.id);
        } else if !is && leader != before {
            match leader {
                Some(l) => info!("raft {}: leader is {l} for term {term}{}", self.id, self.addrs.get(&l).map_or(String::new(), |a| format!(" ({a})"))),
                None => info!("raft {}: leader {} lost in term {term}", self.id, before.map_or("?".to_string(), |b| b.to_string())),
            }
        }
        if was && !is {
            // Membership changes waiting to be proposed go back to the caller; proposals in the
            // log stay pending: they commit (success), are replaced (NotLeader) or time out.
            for r in std::mem::take(&mut self.conf_wait) {
                let _ = r.reply.send(Err(self.not_leader()));
            }
        }
        self.sm.role_changed(is, leader);
    }

    fn install(&mut self, meta: raft::SnapshotMeta) -> io::Result<()> {
        let (data, addrs) = self.recv_snaps.remove(&meta.index).ok_or_else(|| io::Error::other(format!("raft: no data for the snapshot at {}", meta.index)))?;
        self.recv_snaps.clear();
        let mut book = addrs;
        for (i, a) in &self.addrs {
            book.entry(*i).or_insert_with(|| a.clone());
        }
        let sm = SnapMeta { index: meta.index, term: meta.term, voters: meta.voters, learners: meta.learners, addrs: book.clone(), set: if self.recv_set != 0 { self.recv_set } else { self.st.snap.set } };
        self.st.install(sm, &data)?;
        self.shared.set.store(self.st.snap.set, Ordering::Release);
        self.sm.restore(meta.index, &data);
        self.addrs = book;
        self.applied = meta.index;
        self.skip_upto = meta.index;
        self.last_snap_applied = meta.index;
        self.snap_cache = Some((meta.index, data));
        self.snapshots_installed += 1;
        self.shared.applied.store(self.applied, Ordering::Release);
        // Covered by the snapshot: whether they made it is not known here.
        let covered: Vec<u64> = self.pending.range(..=meta.index).map(|(i, _)| *i).collect();
        for i in covered {
            if let Some(p) = self.pending.remove(&i) {
                let _ = p.reply.send(Err(HaError::Timeout));
            }
        }
        self.release_reads();
        info!("raft {}: installed the snapshot at {} from the leader", self.id, meta.index);
        Ok(())
    }

    fn send(&mut self, to: u64, m: Message) -> io::Result<()> {
        let out = match &m.body {
            Body::Append { entries, .. } => {
                let mut blobs = Vec::new();
                for e in entries.iter().filter(|e| e.kind == EntryKind::Normal) {
                    let r = self.st.get(e.index).ok_or_else(|| io::Error::other(format!("raft: entry {} to send is not in the log", e.index)))?;
                    blobs.push((r.internal, r.payload.clone()));
                }
                Out::Msg(m, blobs)
            }
            Body::InstallSnapshot { index, .. } => {
                let index = *index;
                let data = match &self.snap_cache {
                    Some((i, d)) if *i == index => d.clone(),
                    _ => {
                        if self.st.snap.index != index {
                            warn!("raft {}: a snapshot at {index} asked, {} kept", self.id, self.st.snap.index);
                            self.raft.report_snapshot(to, false);
                            return Ok(());
                        }
                        let d = Arc::new(self.st.snapshot_data()?);
                        self.snap_cache = Some((index, d.clone()));
                        d
                    }
                };
                let mut book = self.st.snap.addrs.clone();
                book.extend(self.addrs.iter().map(|(k, v)| (*k, v.clone())));
                Out::Snap(m, data, book)
            }
            _ => Out::Msg(m, Vec::new()),
        };
        let link = match self.links.get(&to) {
            Some(l) => l.clone(),
            None => {
                let Some(addr) = self.addrs.get(&to) else {
                    debug!("raft {}: no address for {to}", self.id);
                    return Ok(());
                };
                let l = Link::start(to, addr.clone(), self.link_ctx.clone());
                self.links.insert(to, l.clone());
                l
            }
        };
        let snap = matches!(out, Out::Snap(..));
        if !link.push(out) {
            self.dropped += 1;
            if self.dropped == 1 || self.dropped.is_multiple_of(1000) || snap {
                debug!("raft {}: the queue to {to} is full: a {} dropped ({} so far)", self.id, if snap { "snapshot" } else { "message" }, self.dropped);
            }
            if snap {
                self.raft.report_snapshot(to, false);
            }
        }
        Ok(())
    }

    fn apply_to(&mut self, commit: u64) -> io::Result<()> {
        while self.applied < commit {
            let i = self.applied + 1;
            let r = self.st.get(i).ok_or_else(|| io::Error::other(format!("raft: committed entry {i} is not in the log")))?.clone();
            if r.meta.kind == EntryKind::Normal {
                if r.internal {
                    if let Ok(a) = serde_json::from_slice::<AddrEntry>(&r.payload) {
                        self.addrs.insert(a.id, a.addr.clone());
                        if let Some(l) = self.links.get(&a.id) {
                            l.q.lock().unwrap().addr = a.addr;
                        }
                        self.publish_leader();
                    }
                } else if i > self.skip_upto {
                    self.sm.apply(i, &r.payload);
                }
            }
            self.applied = i;
            if let Some(p) = self.pending.remove(&i) {
                let _ = p.reply.send(if p.term == r.meta.term { Ok(i) } else { Err(self.not_leader()) });
            }
        }
        self.shared.applied.store(self.applied, Ordering::Release);
        if self.leading() && !self.shared.is_leader.load(Ordering::Acquire) {
            self.on_role(Role::Leader, Some(self.id));
        }
        self.release_reads();
        Ok(())
    }

    fn release_reads(&mut self) {
        let applied = self.applied;
        self.read_ready.retain(|(i, _, reply)| {
            if *i <= applied {
                let _ = reply.send(Ok(*i));
                false
            } else {
                true
            }
        });
    }

    fn maybe_snapshot(&mut self) -> io::Result<()> {
        if self.snapshot_every == 0 || self.applied < self.last_snap_applied + self.snapshot_every {
            return Ok(());
        }
        self.last_snap_applied = self.applied;
        let (idx, data) = self.sm.snapshot();
        if idx <= self.raft.snap_point().0 || idx > self.raft.commit() || idx > self.applied {
            return Ok(());
        }
        if let Err(e) = self.raft.compact(idx) {
            warn!("raft {}: compacting to {idx}: {e}", self.id);
            return Ok(());
        }
        let m = self.raft.snapshot_meta();
        let meta = SnapMeta { index: m.index, term: m.term, voters: m.voters, learners: m.learners, addrs: self.addrs.clone(), set: self.st.snap.set };
        self.st.compact(meta, &data)?;
        self.snap_cache = Some((idx, Arc::new(data)));
        self.snapshots_taken += 1;
        info!("raft {}: a snapshot at {idx} ({} kB), the log compacted", self.id, self.snap_cache.as_ref().map_or(0, |(_, d)| d.len() / 1024));
        Ok(())
    }

    fn status(&self) -> Value {
        let r = &self.raft;
        let leader = r.leader();
        let mut members = serde_json::Map::new();
        let voters = r.voters();
        for id in voters.iter().chain(r.learners().iter()) {
            let mut m = json!({ "addr": self.addrs.get(id), "voter": voters.contains(id) });
            // Active: heard from within two election timeouts (this node itself always).
            let ago = self.heard.get(id).map(|t| t.elapsed());
            m["active"] = json!(*id == self.id || ago.is_some_and(|a| a < self.tick * self.election_ticks as u32 * 2));
            if let Some(a) = ago.filter(|_| *id != self.id) {
                m["heard_ms_ago"] = json!(a.as_millis() as u64);
            }
            if let Some(p) = r.progress(*id).filter(|_| r.role() == Role::Leader) {
                m["match"] = json!(p.match_index);
                m["next"] = json!(p.next_index);
                m["state"] = json!(format!("{:?}", p.state));
            }
            if let Some(l) = self.links.get(id) {
                let q = l.q.lock().unwrap();
                m["queued"] = json!(q.out.len());
                m["dropped"] = json!(q.dropped);
                m["send_failures"] = json!(q.failures);
            }
            members.insert(id.to_string(), m);
        }
        json!({
            "id": self.id,
            "term": r.term(),
            "role": format!("{:?}", r.role()),
            "leader": leader.map(|l| json!({ "id": l, "addr": self.addrs.get(&l) })),
            "commit": r.commit(),
            "applied": self.applied,
            "last_index": r.last_index(),
            "snapshot": { "index": r.snap_point().0, "term": r.snap_point().1, "taken": self.snapshots_taken, "installed": self.snapshots_installed },
            "voters": voters,
            "learners": r.learners(),
            "members": members,
            // Every id the address book has known, members or not: a new member's id is above.
            "known_ids": self.addrs.keys().collect::<Vec<_>>(),
            "pending": self.pending.len(),
            "reads": self.readers.len() + self.read_ready.len(),
        })
    }

    fn shutdown(&mut self) {
        if self.hard_dirty {
            if let Err(e) = self.st.save_hard(self.raft.hard_state()) {
                warn!("raft {}: the hard state at shutdown: {e}", self.id);
            }
        }
        info!("raft {}: stopped in term {}, applied up to {}", self.id, self.raft.term(), self.applied);
        self.shared.stopped.store(true, Ordering::Release);
        self.shared.is_leader.store(false, Ordering::Release);
        for (_, l) in self.links.drain() {
            l.stop();
        }
        for (_, p) in std::mem::take(&mut self.pending) {
            let _ = p.reply.send(Err(HaError::Stopped));
        }
        for r in std::mem::take(&mut self.conf_wait) {
            let _ = r.reply.send(Err(HaError::Stopped));
        }
        for (_, r) in self.readers.drain() {
            let _ = r.reply.send(Err(HaError::Stopped));
        }
        for (_, _, reply) in self.read_ready.drain(..) {
            let _ = reply.send(Err(HaError::Stopped));
        }
        while let Ok(ev) = self.rx.try_recv() {
            match ev {
                Event::Propose { reply, .. } | Event::Conf { reply, .. } | Event::Read { reply, .. } | Event::Transfer { reply, .. } => {
                    let _ = reply.send(Err(HaError::Stopped));
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    //! In-process clusters over loopback TCP (plain HTTP, and one over TLS), each node with a
    //! toy key-value state machine that also records the sequence of what it applied.
    use super::*;

    #[derive(Default, Clone, Serialize, Deserialize)]
    struct KvState {
        applied: u64,
        seq: Vec<(u64, String)>,
        map: BTreeMap<String, String>,
    }

    #[derive(Default)]
    struct Kv {
        st: Mutex<KvState>,
        restores: AtomicU64,
        /// What it had applied when told it leads.
        led_at: Mutex<Option<u64>>,
    }

    impl StateMachine for Kv {
        fn apply(&self, index: u64, payload: &[u8]) {
            let mut s = self.st.lock().unwrap();
            assert!(index > s.applied, "applied {index} after {}", s.applied);
            let p = String::from_utf8_lossy(payload).to_string();
            if let Some((k, v)) = p.split_once('=') {
                s.map.insert(k.into(), v.into());
            }
            s.seq.push((index, p));
            s.applied = index;
        }
        fn applied(&self) -> u64 {
            self.st.lock().unwrap().applied
        }
        fn snapshot(&self) -> (u64, Vec<u8>) {
            let s = self.st.lock().unwrap();
            (s.applied, serde_json::to_vec(&*s).unwrap())
        }
        fn restore(&self, index: u64, data: &[u8]) {
            let mut s: KvState = serde_json::from_slice(data).unwrap();
            assert!(s.applied <= index);
            s.applied = index;
            *self.st.lock().unwrap() = s;
            self.restores.fetch_add(1, Ordering::Relaxed);
        }
        fn role_changed(&self, leader: bool, _: Option<u64>) {
            if leader {
                *self.led_at.lock().unwrap() = Some(self.applied());
            }
        }
    }

    impl Kv {
        fn seq(&self) -> Vec<(u64, String)> {
            self.st.lock().unwrap().seq.clone()
        }
        fn get(&self, k: &str) -> Option<String> {
            self.st.lock().unwrap().map.get(k).cloned()
        }
    }

    struct TNode {
        id: u64,
        addr: String,
        dir: PathBuf,
        sm: Arc<Kv>,
        node: Option<Arc<Node>>,
        server: Option<Server>,
        join: bool,
    }

    struct Tls {
        server: Arc<rustls::ServerConfig>,
        client: ClientTls,
    }

    struct Cluster {
        nodes: Vec<TNode>,
        base: PathBuf,
        tls: Option<Tls>,
        snapshot_every: u64,
        chunk: usize,
        /// The next start is with --force-new-cluster.
        force: bool,
    }

    const T: Duration = Duration::from_secs(5);

    fn tmpdir(name: &str) -> PathBuf {
        let n = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        let d = std::env::temp_dir().join(format!("kib-ha-{name}-{}-{n}", std::process::id()));
        fs::create_dir_all(&d).unwrap();
        d
    }

    fn wait_for<T>(what: &str, timeout: Duration, mut f: impl FnMut() -> Option<T>) -> T {
        let end = Instant::now() + timeout;
        loop {
            if let Some(v) = f() {
                return v;
            }
            if Instant::now() > end {
                panic!("timed out waiting for {what}");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    impl Cluster {
        fn new(n: usize, name: &str, tls: Option<Tls>, snapshot_every: u64) -> Cluster {
            let base = tmpdir(name);
            let mut nodes = Vec::new();
            let mut listeners = Vec::new();
            for i in 0..n {
                let l = TcpListener::bind("127.0.0.1:0").unwrap();
                let id = i as u64 + 1;
                nodes.push(TNode { id, addr: l.local_addr().unwrap().to_string(), dir: base.join(format!("n{id}")), sm: Arc::new(Kv::default()), node: None, server: None, join: false });
                listeners.push(l);
            }
            let mut c = Cluster { nodes, base, tls, snapshot_every, chunk: 4 << 20, force: false };
            for (k, l) in listeners.into_iter().enumerate() {
                c.start_on(k, l);
            }
            c
        }

        fn peers(&self) -> Vec<Peer> {
            self.nodes.iter().filter(|n| !n.join).map(|n| Peer { id: n.id, addr: n.addr.clone() }).collect()
        }

        fn start_on(&mut self, k: usize, l: TcpListener) {
            let mut peers = self.peers();
            let t = &self.nodes[k];
            if t.join && !peers.iter().any(|p| p.id == t.id) {
                peers.push(Peer { id: t.id, addr: t.addr.clone() });
            }
            let mut cfg = Config::new(t.id, peers, t.dir.clone());
            cfg.join = t.join;
            // Elections after 400 to 800 ms: with 100 to 200 ms, a test process among others
            // (cargo test runs them in parallel, and an fsync may stall that long) saw a
            // follower time out and a new leader elected under the test that held the old one
            // (NotLeader from the leader it had found).
            cfg.tick = Duration::from_millis(10);
            cfg.election_ticks = 40;
            cfg.heartbeat_ticks = 2;
            cfg.snapshot_every = self.snapshot_every;
            cfg.snapshot_chunk = self.chunk;
            cfg.tls = self.tls.as_ref().map(|t| t.client.clone());
            cfg.force_new = std::mem::take(&mut self.force);
            let node = Node::start(cfg, t.sm.clone()).unwrap();
            let server = node.serve(l, self.tls.as_ref().map(|t| t.server.clone())).unwrap();
            let t = &mut self.nodes[k];
            t.node = Some(node);
            t.server = Some(server);
        }

        /// Restarts node k from its directory, with a fresh state machine (a process restart:
        /// the toy state machine keeps nothing on disk).
        fn restart(&mut self, k: usize) {
            let l = wait_for("the port to be free", T, || TcpListener::bind(&self.nodes[k].addr).ok());
            self.nodes[k].sm = Arc::new(Kv::default());
            self.start_on(k, l);
        }

        fn kill(&mut self, k: usize) {
            let t = &mut self.nodes[k];
            if let Some(n) = t.node.take() {
                n.stop();
            }
            if let Some(mut s) = t.server.take() {
                s.stop();
            }
        }

        fn node(&self, k: usize) -> &Arc<Node> {
            self.nodes[k].node.as_ref().unwrap()
        }

        fn live(&self) -> Vec<usize> {
            (0..self.nodes.len()).filter(|k| self.nodes[*k].node.is_some()).collect()
        }

        /// The one leader among the live nodes, once every live voter agrees on it.
        fn leader(&self, timeout: Duration) -> usize {
            wait_for("a leader", timeout, || {
                let live = self.live();
                let leaders: Vec<usize> = live.iter().copied().filter(|k| self.node(*k).is_leader()).collect();
                if leaders.len() != 1 {
                    return None;
                }
                let id = self.nodes[leaders[0]].id;
                live.iter().all(|k| self.node(*k).leader().map(|l| l.0) == Some(id)).then_some(leaders[0])
            })
        }

        fn propose(&self, payload: &str) -> u64 {
            wait_for("a proposal to commit", Duration::from_secs(10), || {
                let k = self.live().into_iter().find(|k| self.node(*k).is_leader())?;
                self.node(k).propose(payload.as_bytes().to_vec(), Duration::from_secs(2)).ok()
            })
        }

        /// Proposes on node k as a client would: on NotLeader (the entry is not in the log, or
        /// was replaced: it will not commit, so a retry cannot apply it twice) it goes to the
        /// leader the refusal names, by its address, or waits for one when none is named. Any
        /// other answer fails the test. The node that took it, and its index.
        fn propose_via(&self, mut k: usize, payload: &str) -> (usize, u64) {
            let end = Instant::now() + T;
            loop {
                match self.node(k).propose(payload.as_bytes().to_vec(), T) {
                    Ok(i) => return (k, i),
                    Err(HaError::NotLeader { leader, addr }) if Instant::now() < end => {
                        let to = match (leader, addr) {
                            (Some(id), Some(a)) => {
                                let to = self.nodes.iter().position(|n| n.addr == a).unwrap_or_else(|| panic!("a redirect to an unknown address {a}"));
                                assert_eq!(self.nodes[to].id, id, "a redirect's leader and address disagree");
                                to
                            }
                            _ => self.leader(T),
                        };
                        eprintln!("ha: {payload} refused by {} (no longer the leader), retried on {}", self.nodes[k].id, self.nodes[to].id);
                        k = to;
                    }
                    Err(e) => panic!("propose {payload} on {}: {e:?}", self.nodes[k].id),
                }
            }
        }

        /// The leader (as `leader`) and its term, read from its status.
        fn leader_term(&self) -> (usize, u64) {
            let l = self.leader(T);
            (l, self.node(l).status()["term"].as_u64().unwrap())
        }

        /// The leader every live node agrees on right now, and its term; None meanwhile.
        fn leader_term_now(&self) -> Option<(usize, u64)> {
            let live = self.live();
            let mut leaders = live.iter().copied().filter(|k| self.node(*k).is_leader());
            let l = leaders.next().filter(|_| leaders.next().is_none())?;
            let id = self.nodes[l].id;
            live.iter().all(|k| self.node(*k).leader().map(|x| x.0) == Some(id)).then(|| (l, self.node(l).status()["term"].as_u64().unwrap()))
        }

        /// Until every live node applied what the leader did, the same sequence.
        fn converge(&self, timeout: Duration) -> Vec<(u64, String)> {
            wait_for("the nodes to converge", timeout, || {
                let live = self.live();
                let l = live.iter().copied().find(|k| self.node(*k).is_leader())?;
                let want = self.nodes[l].sm.seq();
                live.iter().all(|k| self.nodes[*k].sm.seq() == want).then_some(want)
            })
        }
    }

    impl Drop for Cluster {
        fn drop(&mut self) {
            for k in 0..self.nodes.len() {
                self.kill(k);
            }
            let _ = fs::remove_dir_all(&self.base);
        }
    }

    #[test]
    fn three_nodes_elect_commit_apply_alike_and_redirect_and_read() {
        let t0 = Instant::now();
        let c = Cluster::new(3, "three", None, 0);
        let l = c.leader(T);
        eprintln!("ha: first leader after {:?}", t0.elapsed());
        // Concurrent proposals (batched into fewer syncs), then sequential ones, timed.
        let tc = Instant::now();
        std::thread::scope(|s| {
            for t in 0..4 {
                let c = &c;
                s.spawn(move || {
                    for i in 0..25 {
                        c.propose(&format!("t{t}-{i}=v"));
                    }
                });
            }
        });
        eprintln!("ha: 100 proposals from 4 threads in {:?}", tc.elapsed());
        let t1 = Instant::now();
        // On the leader, following its redirect if the lead moves (a slow machine can starve
        // the leader's heartbeats past the 100 ms election timeout of these tests).
        let (mut l, mut last) = (l, 0);
        for i in 0..100 {
            (l, last) = c.propose_via(l, &format!("k{i}={i}"));
        }
        eprintln!("ha: commit latency on loopback (3 nodes, sequential, fsync): {:?} per entry", t1.elapsed() / 100);
        let seq = c.converge(T);
        assert_eq!(seq.len(), 200);
        assert_eq!(seq.last().unwrap().0, last);
        assert!(seq.windows(2).all(|w| w[0].0 < w[1].0));
        // A follower redirects to the leader. Asked again only if the lead moved meanwhile (a
        // later term): within one term, any other answer is a failure.
        let mut attempts = 0;
        let l = loop {
            let (l, term) = c.leader_term();
            let f = (0..3).find(|k| *k != l).unwrap();
            match c.node(f).propose(b"x=1".to_vec(), T) {
                Err(HaError::NotLeader { leader, addr }) if leader == Some(c.nodes[l].id) => {
                    assert_eq!(addr.as_deref(), Some(c.nodes[l].addr.as_str()));
                    break l;
                }
                r => {
                    let (_, now) = c.leader_term();
                    attempts += 1;
                    assert!(now > term && attempts < 5, "a follower's propose (term {term}, now {now}): {r:?}");
                    eprintln!("ha: the lead moved during the redirect check (term {term} -> {now}): {r:?}");
                }
            }
        };
        // A write, then a linearizable read on every node sees it.
        let (l, i) = c.propose_via(l, "fresh=yes");
        for k in 0..3 {
            let r = c.node(k).read_index(T).unwrap();
            assert!(r >= i, "read index {r} < {i}");
            assert_eq!(c.nodes[k].sm.get("fresh").as_deref(), Some("yes"), "node {k}");
        }
        // The transport refuses what is not a batch, one for another member, and one whose
        // claimed sender is not the authenticated one.
        let f = (0..3).find(|k| *k != l).unwrap();
        let me = c.nodes[f].id;
        let env = |to| Envelope { from: 2, to, addr: String::new(), msgs: Vec::new(), chunk: None, set: 0 };
        assert_eq!(c.node(f).handle(b"junk").0, 400);
        assert_eq!(c.node(f).handle(&encode_batch(&env(me + 10), &[])).0, 400);
        assert_eq!(c.node(f).handle_as(Some(3), &encode_batch(&env(me), &[])).0, 403);
        assert_eq!(c.node(f).handle_as(Some(2), &encode_batch(&env(me), &[])).0, 200);
        let (l, _) = c.leader_term();
        let s = c.node(l).status();
        assert_eq!(s["role"], "Leader");
        assert_eq!(s["voters"], json!([1, 2, 3]));
        // The leader learns a follower's match from its ack, which may still be on its way
        // when the follower has applied the entry (the read above): waited for, not assumed.
        let f = (0..3).find(|k| *k != l).unwrap();
        wait_for("the leader to see the follower's match", T, || {
            (c.node(l).status()["members"][c.nodes[f].id.to_string()]["match"].as_u64().unwrap() >= i).then_some(())
        });
    }

    #[test]
    fn a_client_follows_the_redirect_after_a_leadership_transfer() {
        let c = Cluster::new(3, "transfer", None, 0);
        let (l, term) = c.leader_term();
        let (_, a) = c.propose_via(l, "a=1");
        // Hand the lead to another voter; the old leader then refuses with the new one's id and
        // address, and the write goes there and applies once.
        let to = (0..3).find(|k| *k != l).unwrap();
        c.node(l).transfer_leadership(c.nodes[to].id).unwrap();
        let (now, later) = wait_for("the transfer", T, || c.leader_term_now().filter(|(k, _)| *k != l));
        assert!(later > term, "a new leader in term {later}, not after {term}");
        match c.node(l).propose(b"b=2".to_vec(), T) {
            Err(HaError::NotLeader { leader, addr }) => {
                assert_eq!(leader, Some(c.nodes[now].id));
                assert_eq!(addr.as_deref(), Some(c.nodes[now].addr.as_str()));
            }
            r => panic!("the old leader's propose: {r:?}"),
        }
        let (k, b) = c.propose_via(l, "b=2");
        assert!(b > a);
        assert_ne!(k, l, "the write went to the new leader");
        let seq = c.converge(T);
        assert_eq!(seq.iter().filter(|(_, p)| p == "b=2").count(), 1, "{seq:?}");
        for n in &c.nodes {
            assert_eq!(n.sm.get("b").as_deref(), Some("2"));
        }
    }

    #[test]
    fn five_nodes_survive_the_leaders_loss_and_it_catches_up_on_restart() {
        let mut c = Cluster::new(5, "five", None, 0);
        let l = c.leader(T);
        for i in 0..20 {
            c.propose(&format!("a{i}=1"));
        }
        c.converge(T);
        let t0 = Instant::now();
        c.kill(l);
        let l2 = c.leader(T);
        eprintln!("ha: a new leader {:?} after the leader's loss (5 nodes, elections 100-200 ms)", t0.elapsed());
        assert_ne!(l, l2);
        assert!(t0.elapsed() < Duration::from_secs(3));
        for i in 0..20 {
            c.propose(&format!("b{i}=2"));
        }
        c.restart(l);
        let seq = c.converge(T);
        assert_eq!(seq.iter().filter(|(_, p)| p.ends_with("=1") || p.ends_with("=2")).count(), 40);
        assert_eq!(c.nodes[l].sm.get("b19").as_deref(), Some("2"));
        assert_eq!(c.nodes[l].sm.restores.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_follower_far_behind_catches_up_by_install_snapshot() {
        let mut c = Cluster::new(3, "snap", None, 10);
        c.chunk = 100; // the snapshot in many chunks
        let l = c.leader(T);
        c.propose("first=1");
        c.converge(T);
        let f = (0..3).find(|k| *k != l).unwrap();
        c.kill(f);
        for i in 0..60 {
            c.propose(&format!("k{i}={i}"));
        }
        let ls = c.node(l).status();
        assert!(ls["snapshot"]["index"].as_u64().unwrap() > 10, "the leader compacted: {ls}");
        c.restart(f);
        let seq = c.converge(Duration::from_secs(10));
        assert_eq!(seq.len(), 61);
        let s = c.node(f).status();
        assert!(s["snapshot"]["installed"].as_u64().unwrap() >= 1, "{s}");
        assert_eq!(c.nodes[f].sm.get("k59").as_deref(), Some("59"));
        // And it goes on replicating after the snapshot.
        c.propose("after=1");
        c.converge(T);
        // Restarted again, it starts from its own snapshot and log.
        c.kill(f);
        c.restart(f);
        c.propose("again=1");
        let seq = c.converge(T);
        assert_eq!(seq.len(), 63);
        assert!(c.nodes[f].sm.restores.load(Ordering::Relaxed) >= 1);
    }

    #[test]
    fn losing_two_of_three_refuses_writes_without_a_false_success() {
        let mut c = Cluster::new(3, "minority", None, 0);
        let l = c.leader(T);
        c.propose("before=1");
        c.converge(T);
        let others: Vec<usize> = (0..3).filter(|k| *k != l).collect();
        c.kill(others[0]);
        c.kill(others[1]);
        // At once (before CheckQuorum notices) or later, never Ok.
        for i in 0..3 {
            match c.node(l).propose(format!("lost{i}=1").into_bytes(), Duration::from_millis(400)) {
                Err(HaError::Timeout | HaError::NotLeader { .. }) => {}
                r => panic!("a minority's propose: {r:?}"),
            }
        }
        assert!(!c.node(l).is_leader(), "the leader stepped down (CheckQuorum)");
        assert!(c.node(l).read_index(Duration::from_millis(300)).is_err());
        assert!(c.nodes[l].sm.seq().iter().all(|(_, p)| !p.starts_with("lost")));
        // The majority back: one history, without the refused writes (or with them, committed
        // by the new leader, never acknowledged as such: here they were not replicated).
        c.restart(others[0]);
        c.restart(others[1]);
        c.leader(T);
        c.propose("after=1");
        let seq = c.converge(T);
        assert!(seq.iter().any(|(_, p)| p == "before=1") && seq.iter().any(|(_, p)| p == "after=1"));
    }

    #[test]
    fn a_new_leader_leads_once_it_applied_what_the_old_one_left() {
        // The old leader killed in a burst of its proposals: the followers have its last
        // entries, but not yet the commit index that covers them. The new leader commits them
        // with its empty entry; it must have applied them before it says it leads (the store
        // numbers its own writes after what it applied: one made before would take their
        // versions, and the servers would diverge).
        for round in 0..3 {
            let mut c = Cluster::new(3, &format!("catchup{round}"), None, 0);
            let l = c.leader(T);
            let threads: Vec<_> = (0..6).map(|t| {
                let n = c.node(l).clone();
                std::thread::spawn(move || {
                    for i in 0..100_000 {
                        if n.propose(format!("old{t}-{i}=1").into_bytes(), Duration::from_secs(2)).is_err() {
                            return;
                        }
                    }
                })
            }).collect();
            std::thread::sleep(Duration::from_millis(30));
            c.kill(l);
            for t in threads {
                let _ = t.join();
            }
            let nl = c.leader(T);
            let i = c.propose("new=1");
            let seq = c.converge(T);
            let led = c.nodes[nl].sm.led_at.lock().unwrap().expect("told it leads");
            let last_old = seq.iter().filter(|(_, p)| p.starts_with("old")).map(|(i, _)| *i).max().unwrap_or(0);
            assert!(led >= last_old, "round {round}: led with {led} applied, the old leader's entries go to {last_old}");
            assert!(i > last_old);
        }
    }

    #[test]
    fn the_leader_tells_a_dead_member_from_a_live_one() {
        let mut c = Cluster::new(3, "active", None, 0);
        let l = c.leader(T);
        c.propose("a=1");
        c.converge(T);
        let f = (0..3).find(|k| *k != l).unwrap();
        let fid = c.nodes[f].id.to_string();
        let active = |c: &Cluster| c.node(l).status()["members"][&fid]["active"] == true;
        assert!(active(&c));
        c.kill(f);
        c.propose("b=1");
        // Killed while replicating, its progress stays Replicate: only `active` says it is gone.
        wait_for("the member to be seen gone", T, || (!active(&c)).then_some(()));
        assert_eq!(c.node(l).status()["members"][&fid]["state"], "Replicate");
        c.restart(f);
        wait_for("the member to be seen back", T, || active(&c).then_some(()));
    }

    #[test]
    fn force_new_cluster_makes_a_survivor_a_cluster_of_one_with_the_data() {
        let mut c = Cluster::new(3, "force", None, 0);
        let l = c.leader(T);
        for i in 0..20 {
            c.propose(&format!("k{i}={i}"));
        }
        let want = c.converge(T);
        // Two lost for good; the survivor, a follower, cannot write nor elect.
        let s = (0..3).find(|k| *k != l).unwrap();
        for k in (0..3).filter(|k| *k != s) {
            c.kill(k);
        }
        std::thread::sleep(Duration::from_millis(1000));
        assert!(!c.node(s).is_leader());
        assert!(c.node(s).propose(b"x=1".to_vec(), Duration::from_millis(300)).is_err());
        // Restarted with --force-new-cluster: a leader alone, with all it had.
        c.kill(s);
        c.force = true;
        c.restart(s);
        wait_for("the survivor to lead", T, || c.node(s).is_leader().then_some(()));
        let st = c.node(s).status();
        assert_eq!(st["voters"], json!([c.nodes[s].id]), "{st}");
        assert_eq!(st["learners"], json!([]));
        // The removed members' ids are still known: a new member is never given one of them.
        assert_eq!(st["known_ids"], json!([1, 2, 3]));
        let i = c.node(s).propose(b"after=1".to_vec(), T).unwrap();
        wait_for("applied", T, || (c.node(s).applied() >= i).then_some(()));
        let seq = c.nodes[s].sm.seq();
        assert_eq!(&seq[..want.len()], &want[..]);
        assert_eq!(c.nodes[s].sm.get("after").as_deref(), Some("1"));
        // The lost ones back with their old state, a majority of what the set was: it follows
        // none of them.
        let gone: Vec<usize> = (0..3).filter(|k| *k != s).collect();
        for k in &gone {
            c.restart(*k);
        }
        wait_for("the old members to elect", T, || gone.iter().any(|k| c.node(*k).is_leader()).then_some(()));
        std::thread::sleep(Duration::from_millis(300));
        assert!(c.node(s).is_leader());
        c.node(s).propose(b"still=1".to_vec(), T).unwrap();
        for k in &gone {
            assert!(c.nodes[*k].sm.get("still").is_none());
            c.kill(*k);
        }
        // Started again without the flag, it is still the cluster of one, with the same data.
        c.kill(s);
        c.restart(s);
        wait_for("the survivor to lead again", T, || c.node(s).is_leader().then_some(()));
        c.node(s).propose(b"again=1".to_vec(), T).unwrap();
        assert_eq!(c.node(s).status()["voters"], json!([c.nodes[s].id]));
        // A second member joins it as a learner and is promoted: the set grows back.
        let lst = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = c.base.clone();
        c.nodes.push(TNode { id: 4, addr: lst.local_addr().unwrap().to_string(), dir: base.join("n4"), sm: Arc::new(Kv::default()), node: None, server: None, join: true });
        c.start_on(3, lst);
        let addr4 = c.nodes[3].addr.clone();
        c.node(s).add_learner(4, &addr4, T).unwrap();
        c.node(s).promote(4, T).unwrap();
        let i = c.node(s).propose(b"two=1".to_vec(), T).unwrap();
        wait_for("member 4 to apply", T, || (c.node(3).applied() >= i).then_some(()));
        assert_eq!(c.nodes[3].sm.get("k19").as_deref(), Some("19"));
        assert_eq!(c.nodes[3].sm.get("two").as_deref(), Some("1"));
    }

    #[test]
    fn two_sets_with_each_others_addresses_do_not_mix() {
        // Servers 2 and 3 started as a set of three that names server 1, which is a set of its
        // own (a single server grown, the others started as the first servers of a new one).
        let mut c = Cluster::new(3, "mixed", None, 0);
        c.leader(T);
        c.kill(0);
        let _ = fs::remove_dir_all(&c.nodes[0].dir);
        let other = c.leader(T);
        c.node(other).propose(b"theirs=1".to_vec(), T).unwrap();
        c.nodes[0].sm = Arc::new(Kv::default());
        c.nodes[0].sm.st.lock().unwrap().map.insert("mine".into(), "1".into());
        let l = wait_for("the port to be free", T, || TcpListener::bind(&c.nodes[0].addr).ok());
        let mut cfg = Config::new(1, vec![Peer { id: 1, addr: c.nodes[0].addr.clone() }], c.nodes[0].dir.clone());
        cfg.tick = Duration::from_millis(10);
        let n1 = Node::start(cfg, c.nodes[0].sm.clone()).unwrap();
        c.nodes[0].server = Some(n1.serve(l, None).unwrap());
        c.nodes[0].node = Some(n1.clone());
        wait_for("server 1 to lead alone", T, || n1.is_leader().then_some(()));
        // Their leader's messages reach it for a while, and change nothing.
        wait_for("a refusal", T, || (!n1.refused.lock().unwrap().is_empty()).then_some(()));
        std::thread::sleep(Duration::from_millis(500));
        assert!(n1.is_leader() && n1.status()["voters"] == json!([1]));
        n1.propose(b"more=1".to_vec(), T).unwrap();
        let sm = &c.nodes[0].sm;
        assert_eq!((sm.get("mine").as_deref(), sm.get("more").as_deref(), sm.get("theirs")), (Some("1"), Some("1"), None));
        assert!(c.nodes[other].sm.get("mine").is_none() && c.nodes[other].sm.get("more").is_none());
    }

    #[test]
    fn a_member_is_added_as_learner_promoted_and_another_removed() {
        let mut c = Cluster::new(3, "members", None, 0);
        let l = c.leader(T);
        for i in 0..10 {
            c.propose(&format!("k{i}=1"));
        }
        let lst = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = c.base.clone();
        c.nodes.push(TNode { id: 4, addr: lst.local_addr().unwrap().to_string(), dir: base.join("n4"), sm: Arc::new(Kv::default()), node: None, server: None, join: true });
        c.start_on(3, lst);
        assert!(!c.node(3).is_leader());
        let addr4 = c.nodes[3].addr.clone();
        c.node(l).add_learner(4, &addr4, T).unwrap();
        c.propose("with4=1");
        c.converge(T);
        let s = c.node(l).status();
        assert_eq!(s["learners"], json!([4]));
        assert_eq!(s["members"]["4"]["addr"], json!(addr4));
        c.node(l).promote(4, T).unwrap();
        let s = c.node(l).status();
        assert_eq!(s["voters"], json!([1, 2, 3, 4]));
        // Remove a follower (not 4), then stop it: three voters go on.
        let gone = (0..3).find(|k| *k != l).unwrap();
        let gid = c.nodes[gone].id;
        c.node(l).remove(gid, T).unwrap();
        c.kill(gone);
        c.propose("without=1");
        let seq = c.converge(T);
        assert!(seq.iter().any(|(_, p)| p == "without=1"));
        let s = c.node(l).status();
        assert_eq!(s["voters"].as_array().unwrap().len(), 3);
        assert!(!s["voters"].as_array().unwrap().contains(&json!(gid)));
        // Node 4 votes now: with the leader gone, the remaining two (4 among them) elect one.
        let t0 = Instant::now();
        c.kill(l);
        let l2 = c.leader(T);
        eprintln!("ha: a new leader among {{2 of 3 voters}} after {:?}", t0.elapsed());
        c.propose("last=1");
        assert!(c.nodes[l2].sm.get("last").is_some());
        // Invalid changes are refused.
        assert!(matches!(c.node(l2).promote(99, Duration::from_millis(500)), Err(HaError::Invalid(_))));
    }

    #[test]
    fn a_three_node_cluster_over_tls() {
        use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
        let ip: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let (cert, key) = crate::pki::self_signed("kib-server", &[ip], &["kib".into()], 3600).unwrap();
        let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert.as_bytes()).collect::<Result<_, _>>().unwrap();
        let sha = crate::client::fingerprint(chain[0].as_ref());
        let server = Arc::new(rustls::ServerConfig::builder_with_provider(crate::client::provider()).with_safe_default_protocol_versions().unwrap()
            .with_no_client_auth().with_single_cert(chain, PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap()).unwrap());
        let client = ClientTls { config: crate::client::pinned(&sha, Some((&cert, &key))).unwrap(), server_name: None };
        let mut c = Cluster::new(3, "tls", Some(Tls { server, client }), 0);
        let l = c.leader(T);
        for i in 0..20 {
            c.propose(&format!("k{i}=1"));
        }
        c.converge(T);
        c.kill(l);
        c.leader(T);
        c.propose("after=1");
        c.restart(l);
        let seq = c.converge(T);
        assert_eq!(seq.len(), 21);
    }

    #[test]
    fn the_log_drops_a_torn_tail_refuses_damage_and_truncates_and_compacts() {
        let d = tmpdir("storage");
        let boot = SnapMeta { index: 0, term: 0, voters: vec![1], learners: vec![], addrs: BTreeMap::new(), set: 0 };
        let rec = |i: u64, t: u64, p: &str| Rec { meta: EntryMeta { index: i, term: t, kind: EntryKind::Normal }, internal: false, payload: Arc::new(p.as_bytes().to_vec()) };
        {
            let (mut s, _) = Storage::open(&d, boot.clone(), Vec::new()).unwrap();
            assert!(Storage::open(&d, boot.clone(), Vec::new()).is_err(), "locked");
            s.append((1..=5).map(|i| rec(i, 1, "x")).collect()).unwrap();
            s.append(vec![Rec { meta: EntryMeta { index: 6, term: 2, kind: EntryKind::Conf(ConfChange::AddLearner(9)) }, internal: false, payload: Arc::new(Vec::new()) }]).unwrap();
            s.save_hard(HardState { term: 2, vote: 1, commit: 4 }).unwrap();
            s.truncate_from(5).unwrap();
            s.append(vec![rec(5, 2, "y")]).unwrap();
        }
        // A torn tail: half a record appended.
        let log = d.join("log");
        let mut b = fs::read(&log).unwrap();
        let mut more = Vec::new();
        enc_rec(&rec(6, 2, "torn"), 0, &mut more);
        b.extend_from_slice(&more[..more.len() - 3]);
        fs::write(&log, &b).unwrap();
        {
            let (s, _) = Storage::open(&d, boot.clone(), Vec::new()).unwrap();
            assert_eq!(s.last(), 5);
            assert_eq!(s.get(5).unwrap().payload.as_slice(), b"y");
            assert_eq!(s.get(5).unwrap().meta.term, 2);
            assert_eq!(s.hard, HardState { term: 2, vote: 1, commit: 4 });
        }
        // Zeros after the end (an extended file never written): a tail too.
        let mut b = fs::read(&log).unwrap();
        b.extend_from_slice(&[0u8; 100]);
        fs::write(&log, &b).unwrap();
        {
            let (mut s, _) = Storage::open(&d, boot.clone(), Vec::new()).unwrap();
            assert_eq!(s.last(), 5);
            // Compaction: a snapshot at 3, the log keeps 4 and 5.
            let m = SnapMeta { index: 3, term: 1, voters: vec![1], learners: vec![], addrs: BTreeMap::from([(1, "a:1".to_string())]), set: 7 };
            s.compact(m.clone(), b"state at 3").unwrap();
            assert!(s.get(3).is_none() && s.get(4).is_some());
        }
        {
            let (s, data) = Storage::open(&d, boot.clone(), Vec::new()).unwrap();
            assert_eq!((s.snap.index, s.snap.addrs.get(&1).map(|s| s.as_str())), (3, Some("a:1")));
            assert_eq!(data, b"state at 3");
            assert_eq!(s.ents.iter().map(|(r, _)| r.meta.index).collect::<Vec<_>>(), vec![4, 5]);
            assert!(!d.join("snap.0").exists());
        }
        // Damage in the middle: refused.
        let mut b = fs::read(&log).unwrap();
        b[REC_HEAD + 20] ^= 0xff; // in the first of the two records
        fs::write(&log, &b).unwrap();
        assert!(Storage::open(&d, boot.clone(), Vec::new()).is_err());
        let _ = fs::remove_dir_all(&d);
    }

    /// Every way a crash may leave the last batch, written over zeros: any of its pages there or
    /// not. What came before is always read; damage there, once a batch followed, is refused.
    #[test]
    fn a_batch_of_the_log_cut_by_a_crash_is_told_from_damage() {
        let d = tmpdir("torn");
        let boot = SnapMeta { index: 0, term: 0, voters: vec![1], learners: vec![], addrs: BTreeMap::new(), set: 0 };
        let rec = |i: u64, n: usize| Rec { meta: EntryMeta { index: i, term: 1, kind: EntryKind::Normal }, internal: false, payload: Arc::new(vec![b'x'; n]) };
        let conf = |i: u64| Rec { meta: EntryMeta { index: i, term: 1, kind: EntryKind::Conf(ConfChange::AddLearner(9)) }, internal: false, payload: Arc::new(Vec::new()) };
        let log = d.join("log");
        let (mut s, _) = Storage::open(&d, boot.clone(), Vec::new()).unwrap();
        let size = || fs::metadata(&log).unwrap().len();
        // The first batch, and one with a membership change, go at the file's end; then over room.
        s.append(vec![rec(1, 10)]).unwrap();
        assert_eq!((size(), s.marked), (s.len, true));
        s.append(vec![rec(2, 700), conf(3), rec(4, 700)]).unwrap();
        assert_eq!((size(), s.marked), (s.len, true));
        s.append(vec![rec(5, 3000), rec(6, 3000)]).unwrap();
        assert_eq!(size(), AHEAD);
        let (before, old) = (s.len as usize, fs::read(&log).unwrap());
        s.append((7..=16).map(|i| rec(i, if i % 3 == 0 { 9000 } else { 1500 })).collect()).unwrap();
        let (end, new) = (s.len as usize, fs::read(&log).unwrap());
        assert_eq!(new.len() as u64, AHEAD);
        let pages: Vec<usize> = (before / 4096..=(end - 1) / 4096).collect();
        assert!(pages.len() > 8);
        let all = |text: &[u8]| parse_log(text).map(|p| (p.recs.len(), p.len));
        assert_eq!(all(&new), Ok((16, end)));
        let some = |of: &[u8], there: u32| {
            let mut text = old.clone();
            for (_, p) in pages.iter().enumerate().filter(|(i, _)| there >> i & 1 == 1) {
                text[p * 4096..(p + 1) * 4096].copy_from_slice(&of[p * 4096..(p + 1) * 4096]);
            }
            text
        };
        for there in 0..1u32 << pages.len() {
            let text = some(&new, there);
            let (n, len) = all(&text).unwrap();
            assert!(n >= 6 && len >= before && text[..len] == new[..len], "{there:b}: {n} {len}");
        }
        // Followed by another batch, it was on disk: its loss is damage. The same with a
        // membership change after it, which does not say where its batch begins.
        for next in [rec(17, 5), conf(17)] {
            s.append(vec![next]).unwrap();
            let mut after = fs::read(&log).unwrap();
            after.resize(AHEAD as usize, 0);
            assert_eq!(all(&after).unwrap().0, 17);
            for i in 0..pages.len() - 1 {
                let text = some(&after, !(1 << i));
                assert!(parse_log(&text).err().unwrap().contains("followed by more"), "page {i}");
            }
            s.truncate_from(17).unwrap();
            assert_eq!((size(), s.marked), (end as u64, true));
        }
        // So is damage in a log from before, whose records do not say it, but in its last record.
        let mut from_before = Vec::new();
        let mut at = Vec::new();
        for i in 1..=3 {
            at.push(from_before.len());
            enc_rec(&rec(i, 50), u64::MAX, &mut from_before);
        }
        assert_eq!(parse_log(&from_before).map(|p| (p.recs.len(), p.marked)), Ok((3, false)));
        for (i, whole) in [(0, None), (1, None), (2, Some(2))] {
            for damage in [4, 40] {
                let mut text = from_before.clone();
                text[at[i] + damage] ^= 0x41;
                assert_eq!(parse_log(&text).ok().map(|p| p.recs.len()), whole, "record {i}, byte {damage}");
            }
        }
        // Written on by this version: at its end first, then over room.
        drop(s);
        fs::write(&log, &from_before).unwrap();
        let (mut s, _) = Storage::open(&d, boot.clone(), Vec::new()).unwrap();
        s.append(vec![rec(4, 1)]).unwrap();
        assert_eq!(size(), s.len);
        s.append(vec![rec(5, 1)]).unwrap();
        assert_eq!(size(), AHEAD);
        drop(s);
        let (s, _) = Storage::open(&d, boot, Vec::new()).unwrap();
        assert_eq!((s.last(), size()), (5, s.len));
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn a_batch_round_trips() {
        let m = Message { from: 1, term: 3, body: Body::Append { prev_index: 4, prev_term: 2, entries: vec![EntryMeta { index: 5, term: 3, kind: EntryKind::Normal }, EntryMeta { index: 6, term: 3, kind: EntryKind::Noop }], commit: 4 } };
        let env = Envelope { from: 1, to: 2, addr: "h:1".into(), msgs: vec![m.clone()], chunk: None, set: 9 };
        let b = encode_batch(&env, &[(Some(0), b"payload")]);
        let (e, blobs) = decode_batch(&b).unwrap();
        assert_eq!(e.msgs, vec![m]);
        assert_eq!(blobs, vec![&b"\0payload"[..]]);
        assert!(decode_batch(&b[..b.len() - 1]).is_err());
    }
}
