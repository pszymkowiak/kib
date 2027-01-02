//! The object store. Every object lives in memory as its JSON text; every
//! change gets the next resource version, goes into a ring of recent events
//! for watchers, and is appended to a log on disk by one committer thread
//! that syncs whole batches at once (group commit). A write is acknowledged,
//! and seen by watchers, only once it is on disk. When the log outgrows the
//! live data a snapshot is written beside it and the old files go.
//!
//! Files in the state directory: `snap.N` (every object at version N, ending
//! with an `{"end":N}` line) and `log.N` (changes, one JSON line each), each
//! line ending with `"c"`, the FNV-1a hash of what comes before it; `lock`,
//! held by the one server using the directory.
//!
//! A damaged line is refused: the store does not start from less than it had.
//! Only the last line of the last log may be cut short (a crash while writing
//! it, never acknowledged): it is dropped and the log truncated before more
//! is appended.
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

/// One stored object: its JSON text and, for pods, the node it is bound to.
#[derive(Debug)]
pub struct Obj {
    pub raw: Box<str>,
    pub node: Option<Box<str>>,
    /// Its labels packed, each as the length of its key and of its value (a character each) then the
    /// two, read from `raw` the first time a label selector asks.
    labels: std::sync::OnceLock<Box<str>>,
    /// `raw` parsed, the first time `tree` asks.
    tree: std::sync::OnceLock<Box<Value>>,
}

/// Reads what an object's text has at `path`, `metadata.labels`, into `found`, and no further: kib
/// writes fields in the order of their names, so most of the text (spec, status) comes after. The
/// parser then finds that the rest was not read, an error that means nothing here.
struct LabelsOf<'f> {
    path: &'static [&'static str],
    found: &'f mut Box<str>,
}

impl<'de> serde::de::DeserializeSeed<'de> for LabelsOf<'_> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for LabelsOf<'_> {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("an object with string labels")
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        if let Some((part, rest)) = self.path.split_first() {
            while let Some(key) = map.next_key_seed(crate::obj::Text)? {
                if key == *part {
                    return map.next_value_seed(LabelsOf { path: rest, found: self.found });
                }
                map.next_value::<serde::de::IgnoredAny>()?;
            }
            return Ok(());
        }
        let mut buf = String::new();
        let len = |t: &str| char::from_u32(t.len() as u32).ok_or_else(|| serde::de::Error::custom("a label too long"));
        while let Some((k, v)) = map.next_entry_seed(crate::obj::Text, crate::obj::Text)? {
            buf.extend([len(&k)?, len(&v)?]);
            buf.push_str(&k);
            buf.push_str(&v);
        }
        // Copied: it grew by doubling, and the allocator would leave it the whole of its block.
        *self.found = buf.as_str().into();
        Ok(())
    }
}

impl Obj {
    pub fn new(raw: Box<str>, node: Option<Box<str>>) -> Obj {
        Obj { raw, node, labels: std::sync::OnceLock::new(), tree: std::sync::OnceLock::new() }
    }

    pub fn value(&self) -> Value {
        serde_json::from_str(&self.raw).unwrap_or(Value::Null)
    }

    /// Where its version and its status are, for `status_at` and `with_status`; None when it lacks one.
    pub fn places(&self) -> Option<Places> {
        scan_places(&self.raw)
    }

    pub fn status_at(&self, at: &Places) -> Value {
        serde_json::from_str(&self.raw[at.status.clone()]).unwrap_or(Value::Null)
    }

    /// The object made ready as it is but for its status: the rest of its text, most of it, is
    /// neither read nor written anew.
    pub fn with_status(&self, at: &Places, status: &Value) -> Ready {
        let raw = [&self.raw[..at.status.start], &status.to_string(), &self.raw[at.status.end..]].concat();
        Ready { raw, at: Some(at.version.clone()), node: self.node.clone() }
    }

    /// `value`, parsed once and kept with the object: for the few kinds read on every request
    /// (RBAC's roles and bindings), not for the many, whose trees are several times their text.
    pub fn tree(&self) -> &Value {
        self.tree.get_or_init(|| Box::new(self.value()))
    }

    fn labels_raw(&self) -> &str {
        self.labels.get_or_init(|| {
            let mut found = Box::default();
            let _ = serde::de::DeserializeSeed::deserialize(LabelsOf { path: &["metadata", "labels"], found: &mut found }, &mut serde_json::Deserializer::from_str(&self.raw));
            found
        })
    }

    pub fn same_labels(&self, other: &Obj) -> bool {
        self.labels_raw() == other.labels_raw()
    }

    /// The same object in memory of its own.
    fn copied(&self) -> Obj {
        Obj { raw: self.raw.clone(), node: self.node.clone(), labels: self.labels.clone(), tree: self.tree.clone() }
    }

    /// Whether the object has any string labels in `metadata.labels`.
    pub fn has_labels(&self) -> bool {
        !self.labels_raw().is_empty()
    }

    /// The value of label `key`, read once however many watches filter on `self`.
    pub fn label(&self, key: &str) -> Option<&str> {
        let mut rest = self.labels_raw().chars();
        while let (Some(k), Some(v)) = (rest.next(), rest.next()) {
            let (name, after) = rest.as_str().split_at(k as usize);
            let (value, next) = after.split_at(v as usize);
            if name == key {
                return Some(value);
            }
            rest = next.chars();
        }
        None
    }
}

pub type O = Arc<Obj>;

/// Whether two are the same version of an object. Not told by where they are in memory alone:
/// `gather_live` moves what the store holds. Their text says it (the version is part of it).
pub fn same(a: &O, b: &O) -> bool {
    Arc::ptr_eq(a, b) || a.raw == b.raw
}

/// A superseded object in the event ring, its JSON text deflated to keep watch history small.
#[derive(Debug)]
pub struct ColdObj {
    packed: Box<[u8]>,
    raw_len: usize,
    node: Option<Box<str>>,
    labels: Option<Box<str>>,
}

impl ColdObj {
    fn pack(o: &Obj) -> Option<Arc<ColdObj>> {
        let mut enc = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::fast());
        enc.write_all(o.raw.as_bytes()).ok()?;
        let packed = enc.finish().ok()?;
        if packed.len() + 64 >= o.raw.len() {
            return None;
        }
        Some(Arc::new(ColdObj {
            packed: packed.into_boxed_slice(),
            raw_len: o.raw.len(),
            node: o.node.clone(),
            labels: o.labels.get().cloned(),
        }))
    }

    fn inflate(&self) -> O {
        let mut raw = Vec::with_capacity(self.raw_len);
        let _ = flate2::read::DeflateDecoder::new(&*self.packed).read_to_end(&mut raw);
        let raw = String::from_utf8(raw).unwrap_or_default().into_boxed_str();
        let labels = std::sync::OnceLock::new();
        if let Some(l) = &self.labels {
            let _ = labels.set(l.clone());
        }
        Arc::new(Obj { raw, node: self.node.clone(), labels, tree: std::sync::OnceLock::new() })
    }
}

/// An object held in the event ring: live (shared with `objs` while current) or deflated once superseded.
#[derive(Clone, Debug)]
pub enum Stored {
    Live(O),
    Cold(Arc<ColdObj>),
}

impl Stored {
    pub fn to_obj(&self) -> O {
        match self {
            Stored::Live(o) => o.clone(),
            Stored::Cold(c) => c.inflate(),
        }
    }

    fn live(&self) -> Option<&O> {
        match self {
            Stored::Live(o) => Some(o),
            Stored::Cold(_) => None,
        }
    }
}

impl From<O> for Stored {
    fn from(o: O) -> Self {
        Stored::Live(o)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Added,
    Modified,
    Deleted,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Kind::Added => "ADDED",
            Kind::Modified => "MODIFIED",
            Kind::Deleted => "DELETED",
        }
    }
}

pub struct Event {
    pub rv: u64,
    pub kind: Kind,
    pub key: Arc<str>,
    /// The object after the change; for a deletion, as it was last.
    pub obj: Stored,
    /// The object before the change, for watchers whose selector it left or entered.
    pub prev: Option<Stored>,
    /// `obj` in protobuf, allocated only when a protobuf watcher asks and shared by the others.
    pub proto: std::sync::OnceLock<Arc<std::sync::OnceLock<Option<Box<[u8]>>>>>,
}

impl Event {
    pub fn obj(&self) -> O {
        self.obj.to_obj()
    }

    pub fn prev(&self) -> Option<O> {
        self.prev.as_ref().map(Stored::to_obj)
    }

    pub fn proto(&self) -> Arc<std::sync::OnceLock<Option<Box<[u8]>>>> {
        self.proto.get_or_init(Arc::default).clone()
    }
}

/// What goes into the log, in order. The committer writes it out as lines, hashes included: who
/// holds the lock only leaves the object there.
enum Entry {
    /// An object stored at a version; none, its deletion.
    Object(u64, Arc<str>, Option<O>),
    /// How far the replicated log is applied.
    Applied(u64),
}

fn write_u64_dec(buf: &mut [u8; 20], mut n: u64) -> &str {
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    // SAFETY: digits '0'..'9' are valid ASCII/UTF-8.
    unsafe { std::str::from_utf8_unchecked(&buf[i..]) }
}

fn write_u64_hex(buf: &mut [u8; 16], mut h: u64) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for i in (0..16).rev() {
        buf[i] = HEX[(h & 0xf) as usize];
        h >>= 4;
    }
}

/// Appends one log/snapshot line directly to `out` with its FNV-1a checksum, avoiding `Write`
/// wrapper dispatch, `serde_json::to_writer` for plain keys, and `fmt::Arguments`.
fn line_to_vec(out: &mut Vec<u8>, rv: u64, key: &str, raw: Option<&str>) {
    let raw_bytes = raw.unwrap_or("null").as_bytes();
    out.reserve(key.len() + raw_bytes.len() + 64);
    let start = out.len();
    let mut dec = [0u8; 20];
    let rv_s = write_u64_dec(&mut dec, rv);
    out.extend_from_slice(b"{\"rv\":");
    out.extend_from_slice(rv_s.as_bytes());
    out.extend_from_slice(b",\"k\":");
    if !key.bytes().any(|b| b == b'"' || b == b'\\' || b < 0x20) {
        out.push(b'"');
        out.extend_from_slice(key.as_bytes());
        out.push(b'"');
    } else {
        let _ = serde_json::to_writer(&mut *out, key);
    }
    out.extend_from_slice(b",\"o\":");
    out.extend_from_slice(raw_bytes);
    let h = crate::util::fnv(&out[start..]);
    let mut hex = [0u8; 16];
    write_u64_hex(&mut hex, h);
    out.extend_from_slice(b",\"c\":\"");
    out.extend_from_slice(&hex);
    out.extend_from_slice(b"\"}\n");
}

#[cfg(test)]
fn line(out: &mut Vec<u8>, rv: u64, key: &str, raw: Option<&str>) -> io::Result<()> {
    line_to_vec(out, rv, key, raw);
    Ok(())
}

fn write_lines(out: &mut Vec<u8>, entries: &[Entry]) {
    for e in entries {
        match e {
            Entry::Object(rv, k, o) => line_to_vec(out, *rv, k, o.as_ref().map(|o| &*o.raw)),
            Entry::Applied(index) => {
                let _ = raft_line(out, *index);
            }
        }
    }
}

/// What the committer takes at once: what to write, up to which version, and the events the ring
/// let go of since, to be freed without the lock.
struct Batch {
    entries: Vec<Entry>,
    gone: Vec<Event>,
    rv: u64,
}

/// Resources of which there are few objects, mostly none, and that a request looks for: how many
/// there are is known without the lock, which a request would else queue for to find nothing.
const LOOKED_FOR: [&str; 7] = ["mutatingwebhookconfigurations", "validatingwebhookconfigurations", "mutatingadmissionpolicybindings",
    "validatingadmissionpolicybindings", "resourcequotas", "limitranges", "priorityclasses"];
type Counts = [AtomicUsize; LOOKED_FOR.len()];

const PODSEC_PREFIX: &str = "pod-security.kubernetes.io/";

fn looked_for(resource: &str) -> Option<usize> {
    LOOKED_FOR.iter().position(|r| *r == resource)
}

fn is_podsec_ns(key: &str, raw: &str) -> bool {
    key.starts_with("namespaces/") && raw.contains(PODSEC_PREFIX)
}

fn index_pod(by_node: &mut HashMap<Box<str>, BTreeSet<Arc<str>>>, key: &Arc<str>, old_node: Option<&str>, new_node: Option<&str>) {
    if old_node == new_node {
        return;
    }
    if let Some(old) = old_node {
        if let Some(set) = by_node.get_mut(old) {
            set.remove(key);
            if set.is_empty() {
                by_node.remove(old);
            }
        }
    }
    if let Some(new) = new_node {
        if let Some(set) = by_node.get_mut(new) {
            set.insert(key.clone());
        } else {
            let mut set = BTreeSet::new();
            set.insert(key.clone());
            by_node.insert(new.into(), set);
        }
    }
}

fn build_pods_by_node(objs: &BTreeMap<Arc<str>, O>) -> HashMap<Box<str>, BTreeSet<Arc<str>>> {
    let mut by_node: HashMap<Box<str>, BTreeSet<Arc<str>>> = HashMap::new();
    for (k, o) in objs {
        if let Some(n) = o.node.as_deref() {
            index_pod(&mut by_node, k, None, Some(n));
        }
    }
    by_node
}

fn update_prefix_counts(counts: &mut HashMap<Box<str>, usize>, key: &str, add: bool) {
    let b = key.as_bytes();
    let Some(s1) = b.iter().position(|&c| c == b'/') else { return };
    let mut bump = |p: &str| {
        if add {
            if let Some(n) = counts.get_mut(p) {
                *n += 1;
            } else {
                counts.insert(Box::from(p), 1);
            }
        } else if let Some(n) = counts.get_mut(p) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                counts.remove(p);
            }
        }
    };
    bump(&key[..=s1]);
    if let Some(rel) = b[s1 + 1..].iter().position(|&c| c == b'/') {
        bump(&key[..=s1 + 1 + rel]);
    }
}

fn build_indices(counts: &Counts, podsec_ns: &AtomicUsize, objs: &BTreeMap<Arc<str>, O>) -> (HashMap<Box<str>, BTreeSet<Arc<str>>>, HashMap<Box<str>, usize>, u64) {
    let mut seen = [0usize; LOOKED_FOR.len()];
    let mut podsec = 0usize;
    let mut by_node: HashMap<Box<str>, BTreeSet<Arc<str>>> = HashMap::new();
    let mut prefix_counts: HashMap<Box<str>, usize> = HashMap::new();
    let mut live_bytes = 0u64;
    for (k, o) in objs {
        live_bytes += o.raw.len() as u64;
        if let Some(i) = k.split('/').next().and_then(looked_for) {
            seen[i] += 1;
        }
        if k.starts_with("namespaces/") && is_podsec_ns(k, &o.raw) {
            podsec += 1;
        }
        if k.starts_with("pods/") {
            if let Some(node) = o.node.as_deref() {
                by_node.entry(Box::from(node)).or_default().insert(k.clone());
            }
        }
        update_prefix_counts(&mut prefix_counts, k, true);
    }
    for (slot, n) in counts.iter().zip(seen) {
        slot.store(n, Ordering::SeqCst);
    }
    podsec_ns.store(podsec, Ordering::SeqCst);
    (by_node, prefix_counts, live_bytes)
}

pub struct Inner {
    /// Keyed `resource/namespace/name`; the namespace is empty for cluster-scoped kinds.
    objs: BTreeMap<Arc<str>, O>,
    /// Secondary index of bound pods by `spec.nodeName`, keeping keys in `BTreeMap` order.
    pods_by_node: HashMap<Box<str>, BTreeSet<Arc<str>>>,
    /// Exact object counts per `"<res>/"` and `"<res>/<ns>/"` prefix for O(1) list sizing and pagination.
    prefix_counts: HashMap<Box<str>, usize>,
    events: VecDeque<Event>,
    /// When each event of the ring was made and the bytes of its objects; their sum.
    event_meta: VecDeque<(std::time::Instant, usize)>,
    event_bytes: usize,
    /// Approximate bytes of superseded objects in `events` not yet deflated.
    uncooled_bytes: usize,
    /// Bytes of objects deflated since the live ones were last put together (`gather_live`).
    cooled_bytes: u64,
    /// How many times the whole state was replaced (`restore`).
    restores: u64,
    /// The last version given out, and the store's `on_disk` atomic.
    pub rv: u64,
    on_disk: Arc<AtomicU64>,
    pending: Vec<Entry>,
    /// Events the ring let go of, for the committer to free.
    gone: Vec<Event>,
    counts: Arc<Counts>,
    podsec_ns: Arc<AtomicUsize>,
    live_bytes: u64,
    /// Uids whose dependents are to be orphaned rather than deleted with them.
    pub orphans: HashSet<String>,
    pub(crate) failed: Option<String>,
    /// With a replicated control plane: the last Raft index applied (markers in the log).
    pub raft_applied: u64,
    /// A new log the committer is to start at this version (after a snapshot was restored).
    rotate: Option<u64>,
}

/// What a batch goes through before it is written (a replicated control plane's leader puts it
/// through Raft); an error stops this server, whose memory then holds what was not committed.
pub type Replicate = Box<dyn Fn(&[u8]) -> Result<(), String> + Send + Sync>;

/// Prefix-scoped wakeup channel shared by watchers on the same prefix (`""`, `"<res>/"`, or `"<res>/<ns>/"`).
struct Channel {
    seq: AtomicU64,
    subs: AtomicUsize,
    lock: Mutex<()>,
    cv: Condvar,
}

impl Channel {
    fn notify(&self) {
        self.seq.fetch_add(1, Ordering::SeqCst);
        drop(self.lock.lock().unwrap_or_else(|e| e.into_inner()));
        self.cv.notify_all();
    }

    fn notify_idle(&self) {
        drop(self.lock.lock().unwrap_or_else(|e| e.into_inner()));
        self.cv.notify_all();
    }
}

struct Watchers {
    by_prefix: RwLock<HashMap<Box<str>, Arc<Channel>>>,
    /// Highest version for which every affected channel has already been notified.
    notified_rv: AtomicU64,
    /// Incremented whenever `restore` replaces the store wholesale.
    restore_gen: AtomicU64,
}

impl Watchers {
    fn new(rv: u64) -> Arc<Watchers> {
        Arc::new(Watchers {
            by_prefix: RwLock::new(HashMap::new()),
            notified_rv: AtomicU64::new(rv),
            restore_gen: AtomicU64::new(0),
        })
    }

    fn notify(&self, prefixes: &[String], rv: u64) {
        let map = self.by_prefix.read().unwrap_or_else(|e| e.into_inner());
        if !map.is_empty() {
            if let Some(ch) = map.get("") {
                ch.notify();
            }
            for p in prefixes {
                if let Some(ch) = map.get(p.as_str()) {
                    ch.notify();
                }
            }
        }
        drop(map);
        self.notified_rv.fetch_max(rv, Ordering::SeqCst);
    }

    fn notify_all(&self, rv: u64) {
        self.restore_gen.fetch_add(1, Ordering::SeqCst);
        let map = self.by_prefix.read().unwrap_or_else(|e| e.into_inner());
        for ch in map.values() {
            ch.notify();
        }
        drop(map);
        self.notified_rv.store(rv, Ordering::SeqCst);
    }

    fn notify_idle(&self) {
        let map = self.by_prefix.read().unwrap_or_else(|e| e.into_inner());
        for ch in map.values() {
            ch.notify_idle();
        }
    }
}

/// Subscription to changes under a prefix (`""`, `"<res>/"`, or `"<res>/<ns>/"`).
pub struct WatchSub {
    prefix: Box<str>,
    ch: Arc<Channel>,
    watchers: Arc<Watchers>,
    /// Commits with `rv > covered_after` are guaranteed to see this subscription in `Watchers`.
    covered_after: u64,
}

impl WatchSub {
    pub fn seq(&self) -> u64 {
        self.ch.seq.load(Ordering::SeqCst)
    }

    pub fn covered_after(&self) -> u64 {
        self.covered_after
    }

    /// Waits up to `dur` for this channel's sequence number to advance past `seen`.
    pub fn wait_timeout(&self, seen: u64, dur: Duration) -> bool {
        if self.ch.seq.load(Ordering::SeqCst) != seen {
            return true;
        }
        if dur.is_zero() {
            return false;
        }
        let g = self.ch.lock.lock().unwrap_or_else(|e| e.into_inner());
        if self.ch.seq.load(Ordering::SeqCst) != seen {
            return true;
        }
        let _ = self.ch.cv.wait_timeout(g, dur).unwrap_or_else(|e| e.into_inner());
        self.ch.seq.load(Ordering::SeqCst) != seen
    }
}

impl Drop for WatchSub {
    fn drop(&mut self) {
        if self.ch.subs.fetch_sub(1, Ordering::AcqRel) == 1 {
            let mut map = self.watchers.by_prefix.write().unwrap_or_else(|e| e.into_inner());
            if map.get(&self.prefix).is_some_and(|c| Arc::ptr_eq(c, &self.ch) && c.subs.load(Ordering::Acquire) == 0) {
                map.remove(&self.prefix);
            }
        }
    }
}

fn canonical_prefix(prefix: &str) -> &str {
    if prefix.is_empty() {
        return "";
    }
    let bytes = prefix.as_bytes();
    let Some(s1) = bytes.iter().position(|&b| b == b'/') else {
        return "";
    };
    if s1 + 1 == bytes.len() {
        return prefix;
    }
    match bytes[s1 + 1..].iter().position(|&b| b == b'/') {
        Some(d2) if d2 > 0 => &prefix[..=s1 + 1 + d2],
        _ => &prefix[..=s1],
    }
}

fn collect_prefixes(entries: &[Entry], touched: &mut Vec<String>) {
    let mut last_res = "";
    let mut last_ns = "";
    for e in entries {
        let Entry::Object(_, k, _) = e else { continue };
        let bytes = k.as_bytes();
        let Some(s1) = bytes.iter().position(|&b| b == b'/') else { continue };
        let res = &k[..=s1];
        if res != last_res {
            last_res = res;
            if !touched.iter().any(|x| x == res) {
                touched.push(res.to_string());
            }
        }
        if let Some(d2) = bytes[s1 + 1..].iter().position(|&b| b == b'/') {
            if d2 > 0 {
                let ns = &k[..=s1 + 1 + d2];
                if ns != last_ns {
                    last_ns = ns;
                    if !touched.iter().any(|x| x == ns) {
                        touched.push(ns.to_string());
                    }
                }
            }
        }
    }
}

pub struct Store {
    replicate: std::sync::OnceLock<Replicate>,
    inner: RwLock<Inner>,
    /// Prefix-scoped wakeup channels; watchers and controllers wait on their own channel instead
    /// of waking globally on every commit.
    watchers: Arc<Watchers>,
    work_seq: AtomicU64,
    work_asleep: AtomicBool,
    work_lock: Mutex<()>,
    work: Condvar,
    dir: PathBuf,
    /// The durable version, for writers waiting on their own write: they wait
    /// on a lock of their own, so a commit does not set them all upon `inner`.
    on_disk: Arc<AtomicU64>,
    disk_lock: Mutex<()>,
    disk: Condvar,
    counts: Arc<Counts>,
    podsec_ns: Arc<AtomicUsize>,
}

/// The ring of recent events, for watches that resume from a resource version: at most
/// EVENTS, and no older than EVENTS_AGE nor more than EVENTS_BYTES of objects (as etcd
/// compacts its history every 5 minutes), but always the last EVENTS_MIN. A watch from an
/// older version gets 410 Gone and lists again, as from Kubernetes.
const EVENTS: usize = 100_000;
const EVENTS_MIN: usize = 1_000;
const EVENTS_AGE: std::time::Duration = std::time::Duration::from_secs(300);
const EVENTS_BYTES: usize = 64 << 20;
/// A watch nothing happens to sleeps at the version it knows, and would be told that it is too
/// old once the ring has let go of it: the ring at `oldest..=newest`, where the watches just
/// woken now are, the oldest version at which to wake them again. Half the ring at most, which
/// holds few events when they are large.
fn next_idle_wake(oldest: u64, newest: u64) -> u64 {
    oldest + (newest.saturating_sub(oldest) / 2).min(4096)
}

/// Superseded objects in the event ring are deflated after a write burst settles, once enough
/// bytes of them have accumulated to make a background pass worthwhile.
const COOL_AGE: Duration = Duration::from_secs(5);
const COOL_EVERY: Duration = Duration::from_secs(5);
const COOL_MIN_BYTES: usize = 128 << 10;
const COOL_MIN_OBJ: usize = 512;
/// In how many parts the live objects are put together: how much of the store is held twice meanwhile.
const GATHER_PARTS: usize = 8;

/// Where writers' time goes, for KIB_STORE_STATS: waiting for the lock, holding it, waiting for the log.
struct Stats {
    on: std::sync::atomic::AtomicBool,
    n: std::sync::atomic::AtomicU64,
    wait: std::sync::atomic::AtomicU64,
    hold: std::sync::atomic::AtomicU64,
    disk: std::sync::atomic::AtomicU64,
}

static STATS: Stats = Stats { on: std::sync::atomic::AtomicBool::new(false), n: std::sync::atomic::AtomicU64::new(0),
    wait: std::sync::atomic::AtomicU64::new(0), hold: std::sync::atomic::AtomicU64::new(0), disk: std::sync::atomic::AtomicU64::new(0) };

impl Stats {
    fn add(&self, wait: Duration, hold: Duration, disk: Duration) {
        use std::sync::atomic::Ordering::Relaxed;
        self.n.fetch_add(1, Relaxed);
        self.wait.fetch_add(wait.as_nanos() as u64, Relaxed);
        self.hold.fetch_add(hold.as_nanos() as u64, Relaxed);
        self.disk.fetch_add(disk.as_nanos() as u64, Relaxed);
    }

    /// The averages since the last call, in microseconds.
    fn take(&self) -> String {
        use std::sync::atomic::Ordering::Relaxed;
        let n = self.n.swap(0, Relaxed).max(1);
        let us = |a: &std::sync::atomic::AtomicU64| a.swap(0, Relaxed) / n / 1000;
        format!("{n} writes: lock wait {} us, held {} us, log wait {} us", us(&self.wait), us(&self.hold), us(&self.disk))
    }
}

/// When a write counts as done: `fsync` (on disk, the default), `buffered` (in the
/// kernel's cache, made durable every 100 ms: a crash of kib loses nothing, a crash of
/// the machine at most the last 100 ms), `none` (never synced: for tests).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum LogSync {
    Fsync,
    Buffered,
    None,
}

impl LogSync {
    pub fn parse(s: &str) -> Option<LogSync> {
        Some(match s {
            "fsync" => LogSync::Fsync,
            "buffered" => LogSync::Buffered,
            "none" => LogSync::None,
            _ => return None,
        })
    }
}

static LOG_SYNC: std::sync::OnceLock<LogSync> = std::sync::OnceLock::new();

/// Sets how the state log syncs, once, before the store opens.
pub fn set_log_sync(mode: LogSync) {
    let _ = LOG_SYNC.set(mode);
}

fn log_sync() -> LogSync {
    *LOG_SYNC.get().unwrap_or(&LogSync::Fsync)
}

#[derive(Deserialize)]
struct Line<'a> {
    #[serde(default)]
    rv: u64,
    /// A key with an escape in its JSON (a `"` or `\` in a name) is read too.
    #[serde(default, borrow)]
    k: Option<std::borrow::Cow<'a, str>>,
    #[serde(default, borrow)]
    o: Option<&'a RawValue>,
    #[serde(default)]
    end: Option<u64>,
    /// A marker: the replicated log (Raft) applied up to this index.
    #[serde(default)]
    raft: Option<u64>,
    /// The start of a batch, at this place of the log (see `Log`), and how far the log was on
    /// disk by then, where that is not all of it.
    #[serde(default)]
    at: Option<u64>,
    #[serde(default)]
    on: Option<u64>,
}

#[derive(Deserialize)]
struct NodeOf {
    #[serde(default)]
    spec: Option<SpecOf>,
}

#[derive(Deserialize)]
struct SpecOf {
    #[serde(default, rename = "nodeName")]
    node_name: Option<String>,
}

/// An object's text made outside the store's lock, its resourceVersion still to fill in.
pub struct Ready {
    raw: String,
    /// Where the version goes in `raw`, what is there now being a stand-in or an older one: found
    /// here, not under the lock.
    at: Option<Range<usize>>,
    node: Option<Box<str>>,
}

/// Where an object's text has its version and its status.
pub struct Places {
    version: Range<usize>,
    status: Range<usize>,
}

/// Fast zero-allocation JSON scanner finding the byte ranges of `metadata.resourceVersion` and
/// top-level `status` in an object's JSON text; returns `None` when either is absent or out of order.
fn scan_places(raw: &str) -> Option<Places> {
    let b = raw.as_bytes();
    let skip_ws = |mut i: usize| {
        while i < b.len() && matches!(b[i], b' ' | b'\t' | b'\n' | b'\r') {
            i += 1;
        }
        i
    };
    let skip_str = |mut i: usize| -> Option<usize> {
        if *b.get(i)? != b'"' {
            return None;
        }
        i += 1;
        while i < b.len() {
            match b[i] {
                b'\\' => i += 2,
                b'"' => return Some(i + 1),
                _ => i += 1,
            }
        }
        None
    };
    let skip_val = |mut i: usize| -> Option<usize> {
        i = skip_ws(i);
        match *b.get(i)? {
            b'"' => skip_str(i),
            b'{' | b'[' => {
                let mut depth = 0u32;
                while i < b.len() {
                    match b[i] {
                        b'"' => i = skip_str(i)?,
                        b'{' | b'[' => {
                            depth += 1;
                            i += 1;
                        }
                        b'}' | b']' => {
                            depth -= 1;
                            i += 1;
                            if depth == 0 {
                                return Some(i);
                            }
                        }
                        _ => i += 1,
                    }
                }
                None
            }
            _ => {
                let start = i;
                while i < b.len() && !matches!(b[i], b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r') {
                    i += 1;
                }
                (i > start).then_some(i)
            }
        }
    };
    let mut i = skip_ws(0);
    if *b.get(i)? != b'{' {
        return None;
    }
    i = skip_ws(i + 1);
    let (mut version, mut status): (Option<Range<usize>>, Option<Range<usize>>) = (None, None);
    while i < b.len() && b[i] != b'}' {
        let k_end = skip_str(i)?;
        let key = &raw[i + 1..k_end - 1];
        i = skip_ws(k_end);
        if *b.get(i)? != b':' {
            return None;
        }
        let v_start = skip_ws(i + 1);
        if key == "metadata" && *b.get(v_start)? == b'{' {
            let mut j = skip_ws(v_start + 1);
            while j < b.len() && b[j] != b'}' {
                let mk_end = skip_str(j)?;
                let mkey = &raw[j + 1..mk_end - 1];
                j = skip_ws(mk_end);
                if *b.get(j)? != b':' {
                    return None;
                }
                let mv_start = skip_ws(j + 1);
                let mv_end = skip_val(mv_start)?;
                if mkey == "resourceVersion" {
                    version = Some(mv_start..mv_end);
                }
                j = skip_ws(mv_end);
                if b.get(j) == Some(&b',') {
                    j = skip_ws(j + 1);
                }
            }
            if *b.get(j)? != b'}' {
                return None;
            }
            i = j + 1;
        } else {
            let v_end = skip_val(v_start)?;
            if key == "status" {
                status = Some(v_start..v_end);
            }
            i = v_end;
        }
        if version.is_some() && status.is_some() {
            break;
        }
        i = skip_ws(i);
        if b.get(i) == Some(&b',') {
            i = skip_ws(i + 1);
        }
    }
    let (version, status) = (version?, status?);
    (version.end <= status.start).then_some(Places { version, status })
}

/// The stand-in for the version: random, so no object's own text can hold it; as a value, then as JSON text.
fn mark() -> &'static (String, String) {
    static M: std::sync::OnceLock<(String, String)> = std::sync::OnceLock::new();
    M.get_or_init(|| {
        let v = format!("\u{1}rv-{}", crate::util::hex(&crate::util::random(12)));
        let text = Value::String(v.clone()).to_string();
        (v, text)
    })
}

/// The JSON-quoted resourceVersion placeholder used by `ready_raw`.
pub fn rv_placeholder() -> &'static str {
    mark().1.as_str()
}

/// Builds a `Ready` directly from pre-serialized JSON text whose `resourceVersion` stand-in sits at `at`.
pub fn ready_raw(raw: String, at: Option<Range<usize>>, node: Option<Box<str>>) -> Ready {
    Ready { raw, at, node }
}

/// Serializes `obj` for `put_ready`: the costly part of a write, done without the lock.
pub fn ready(key: &str, obj: Value) -> Ready {
    ready_of(key, obj).0
}

/// Serializes `obj` for `put_ready`, returning the value alongside it (the stand-in version still in it).
pub fn ready_with_value(key: &str, obj: Value) -> (Ready, Value) {
    ready_of(key, obj)
}

/// `ready`, and the object it was made of (the stand-in for its version still in it).
fn ready_of(key: &str, mut obj: Value) -> (Ready, Value) {
    obj["metadata"]["resourceVersion"] = Value::String(mark().0.clone());
    let raw = obj.to_string();
    let at = raw.find(mark().1.as_str()).map(|at| at..at + mark().1.len());
    (Ready { node: node_of(key, &obj), at, raw }, obj)
}

/// Like `ready`, merging pre-serialized top-level JSON fields verbatim without building `Value`
/// trees for large arrays (Endpoints `subsets`, EndpointSlice `endpoints`/`ports`).
pub fn ready_with_raw(key: &str, mut obj: Value, raw_fields: &[(&str, &str)]) -> Ready {
    obj["metadata"]["resourceVersion"] = Value::String(mark().0.clone());
    let node = node_of(key, &obj);
    let Some(map) = obj.as_object() else {
        let raw = obj.to_string();
        let at = raw.find(mark().1.as_str()).map(|at| at..at + mark().1.len());
        return Ready { node, at, raw };
    };
    let mut keys: Vec<&str> = map.keys().map(String::as_str).filter(|k| !raw_fields.iter().any(|(rk, _)| rk == k)).collect();
    keys.extend(raw_fields.iter().map(|(k, _)| *k));
    keys.sort_unstable();
    let est = raw_fields.iter().map(|(k, v)| k.len() + v.len() + 4).sum::<usize>() + 512;
    let mut raw = String::with_capacity(est);
    raw.push('{');
    let mut at = None;
    for (i, k) in keys.into_iter().enumerate() {
        if i > 0 {
            raw.push(',');
        }
        raw.push('"');
        raw.push_str(k);
        raw.push_str("\":");
        if let Some((_, val)) = raw_fields.iter().find(|(rk, _)| *rk == k) {
            raw.push_str(val);
        } else if let Some(v) = map.get(k) {
            let start = raw.len();
            let s = v.to_string();
            if k == "metadata" {
                at = s.find(mark().1.as_str()).map(|p| start + p..start + p + mark().1.len());
            }
            raw.push_str(&s);
        }
    }
    raw.push('}');
    Ready { node, at, raw }
}

fn node_of(key: &str, v: &Value) -> Option<Box<str>> {
    if !key.starts_with("pods/") {
        return None;
    }
    v["spec"]["nodeName"].as_str().filter(|n| !n.is_empty()).map(Into::into)
}

/// Whether `slice` (starting immediately after an object's `{`) ends at brace/bracket depth 0
/// outside any string literal.
fn at_top_level_of_obj(slice: &[u8]) -> bool {
    let mut depth = 0i32;
    let mut in_str = false;
    let mut esc = false;
    for &b in slice {
        if in_str {
            if esc {
                esc = false;
            } else if b == b'\\' {
                esc = true;
            } else if b == b'"' {
                in_str = false;
            }
        } else {
            match b {
                b'"' => in_str = true,
                b'{' | b'[' => depth += 1,
                b'}' | b']' => {
                    depth -= 1;
                    if depth < 0 {
                        return false;
                    }
                }
                _ => {}
            }
        }
    }
    !in_str && depth == 0
}

fn node_of_raw(key: &str, raw: &str) -> Option<Box<str>> {
    if !key.starts_with("pods/") {
        return None;
    }
    const NEEDLE: &str = "\"nodeName\":\"";
    let Some(i) = raw.find(NEEDLE) else {
        if !raw.contains("\"nodeName\"") {
            return None;
        }
        return serde_json::from_str::<NodeOf>(raw).ok()?.spec?.node_name.filter(|n| !n.is_empty()).map(Into::into);
    };
    let b = raw.as_bytes();
    let after = &raw[i + NEEDLE.len()..];
    if b.first() == Some(&b'{') && !after.contains("\"nodeName\"") {
        if let Some(sp) = raw[..i].find("\"spec\":{") {
            if at_top_level_of_obj(&b[1..sp]) && at_top_level_of_obj(&b[sp + 8..i]) {
                if let Some(end) = after.find('"') {
                    let val = &after[..end];
                    if !val.contains('\\') {
                        return (!val.is_empty()).then(|| val.into());
                    }
                }
            }
        }
    }
    serde_json::from_str::<NodeOf>(raw).ok()?.spec?.node_name.filter(|n| !n.is_empty()).map(Into::into)
}

/// The marker of how far the replicated log is applied, with its hash.
fn raft_line(out: &mut impl Write, index: u64) -> io::Result<()> {
    let body = format!("{{\"raft\":{index}");
    write!(out, "{body},\"c\":\"{:016x}\"}}\n", crate::util::fnv(body.as_bytes()))
}

/// How far ahead the log's room is made, in bytes.
const AHEAD: u64 = 1 << 20;

/// The state log as it is written. Each batch goes over zeros put there ahead, a step at a
/// time (but with `none`): the file system then has no block to find and no length to note with
/// each of them, which is most of what a small one costs, in time and in bytes written.
///
/// A file that grows ends where a crash stopped it. Over zeros, any page written since the last
/// sync may be missing, the ones after it there: a batch therefore begins with a line that says
/// its place, and how far the log was on disk, so that `replay` tells what a crash took from
/// damage.
struct Log {
    f: File,
    /// Where the next batch goes, how far all is on disk, and where the file ends.
    len: u64,
    synced: u64,
    room: u64,
    ahead: bool,
}

impl Log {
    fn open(path: &Path, mode: LogSync) -> io::Result<Log> {
        let f = OpenOptions::new().create(true).truncate(false).write(true).open(path)?;
        let len = f.metadata()?.len();
        let mut log = Log { f, len, synced: len, room: len, ahead: mode != LogSync::None };
        // Its first start is on disk before any batch: the file is known as one written so.
        if log.ahead {
            log.put(b"", true)?;
        }
        Ok(log)
    }

    /// Writes a batch after the others (on disk once back, if `sync`). Failed, it is to be cut.
    fn put(&mut self, batch: &[u8], sync: bool) -> io::Result<()> {
        static NOTHING: [u8; 16 << 10] = [0; 16 << 10];
        let mut at = self.len;
        if self.ahead {
            let start = start_line(at, self.synced);
            crate::util::write_all_at(&self.f, start.as_bytes(), at)?;
            at += start.len() as u64;
        }
        crate::util::write_all_at(&self.f, batch, at)?;
        at += batch.len() as u64;
        let mut room = self.room.max(at);
        if self.ahead && at >= self.room {
            let to = (at + 1).next_multiple_of(AHEAD);
            while room < to {
                let n = (to - room).min(NOTHING.len() as u64);
                if crate::util::write_all_at(&self.f, &NOTHING[..n as usize], room).is_err() {
                    // No place for more than the batch: it goes alone.
                    self.f.set_len(at)?;
                    room = at;
                    break;
                }
                room += n;
            }
        }
        if sync {
            self.f.sync_data()?;
            self.synced = at;
        }
        (self.len, self.room) = (at, room);
        Ok(())
    }

    /// Puts what is written on disk.
    fn sync(&mut self) -> io::Result<()> {
        self.f.sync_data()?;
        self.synced = self.len;
        Ok(())
    }

    /// Cuts off what follows the last batch written whole.
    fn cut(&mut self) -> io::Result<()> {
        self.f.set_len(self.len)?;
        self.room = self.len;
        Ok(())
    }

    /// The end of this log, before another follows it.
    fn finish(&mut self) -> io::Result<()> {
        self.cut()?;
        self.f.sync_all()
    }
}

/// The line that begins a batch at this place of the log, which was on disk up to `on`.
fn start_line(at: u64, on: u64) -> String {
    let body = if on == at { format!("{{\"at\":{at}") } else { format!("{{\"at\":{at},\"on\":{on}") };
    format!("{body},\"c\":\"{:016x}\"}}\n", crate::util::fnv(body.as_bytes()))
}

/// Whether what is at `at` was on disk, as a batch after it says at its own place.
fn on_disk_by_later(text: &[u8], at: usize) -> bool {
    let mut from = at + 1;
    while let Some(i) = text.get(from..).and_then(|t| t.windows(6).position(|w| w == b"{\"at\":")) {
        let here = from + i;
        let end = text[here..].iter().position(|b| *b == b'\n').map_or(text.len(), |n| here + n);
        let start = std::str::from_utf8(&text[here..end]).ok().filter(|l| intact(l)).and_then(|l| serde_json::from_str::<Line>(l).ok());
        if start.is_some_and(|l| l.at == Some(here as u64) && l.on.unwrap_or(here as u64) > at as u64) {
            return true;
        }
        from = here + 1;
    }
    false
}

/// The versions of the first and last changes of a batch of the log.
pub fn versions(batch: &[u8]) -> Option<(u64, u64)> {
    let rv = |l: &[u8]| {
        let l = l.strip_prefix(b"{\"rv\":")?;
        std::str::from_utf8(&l[..l.iter().position(|b| !b.is_ascii_digit())?]).ok()?.parse::<u64>().ok()
    };
    let mut lines = batch.split(|b| *b == b'\n');
    let first = lines.find_map(rv)?;
    Some((first, lines.rev().find_map(rv).unwrap_or(first)))
}

/// The version of a snapshot (`snapshot_bytes`): that of its end marker.
pub fn snapshot_version(bytes: &[u8]) -> Option<u64> {
    let last = bytes.strip_suffix(b"\n")?.rsplit(|b| *b == b'\n').next()?;
    std::str::from_utf8(last.strip_prefix(b"{\"end\":")?.strip_suffix(b"}")?).ok()?.parse().ok()
}

fn is_hashed(b: &[u8]) -> bool {
    let n = b.len();
    n >= 24 && &b[n - 24..n - 18] == b",\"c\":\"" && &b[n - 2..] == b"\"}" && b[n - 18..n - 2].iter().all(u8::is_ascii_hexdigit)
}

/// Whether a line read back is whole: its hash, when it has one, is that of what precedes it.
fn intact(l: &str) -> bool {
    // A hashed line ends `,"c":"<16 hex>"}`; a line from before hashes ends with its object's
    // `}}` or `null}`, never so (nor does the end marker).
    let b = l.as_bytes();
    if !is_hashed(b) {
        return true;
    }
    let n = b.len();
    let mut hex = [0u8; 16];
    write_u64_hex(&mut hex, crate::util::fnv(&b[..n - 24]));
    &hex[..] == &b[n - 18..n - 2]
}

/// Fast parser for canonical hashed object lines `{"rv":N,"k":"...","o":...,"c":"..."}` whose hash
/// was already verified by `intact`. Returns `None` for control lines, unhashed lines, or escaped
/// keys, which fall back to `serde_json::from_str::<Line>`.
fn fast_object_line(l: &str) -> Option<(u64, &str, Option<&str>)> {
    let b = l.as_bytes();
    if !is_hashed(b) {
        return None;
    }
    let body = &l[..l.len() - 24];
    let rest = body.strip_prefix("{\"rv\":")?;
    let comma = rest.as_bytes().iter().position(|&c| !c.is_ascii_digit())?;
    if comma == 0 {
        return None;
    }
    let rv: u64 = rest[..comma].parse().ok()?;
    let after_rv = rest[comma..].strip_prefix(",\"k\":\"")?;
    let k_end = after_rv.as_bytes().iter().position(|&c| c == b'"' || c == b'\\')?;
    if after_rv.as_bytes()[k_end] != b'"' {
        return None;
    }
    let key = &after_rv[..k_end];
    let o = after_rv[k_end + 1..].strip_prefix(",\"o\":")?;
    if o == "null" {
        return Some((rv, key, None));
    }
    if o.starts_with('{') && o.ends_with('}') {
        return Some((rv, key, Some(o)));
    }
    None
}

/// The numbered files of one kind in the state directory, oldest first.
fn numbered(dir: &Path, prefix: &str) -> Vec<(u64, PathBuf)> {
    let mut out: Vec<(u64, PathBuf)> = fs::read_dir(dir).into_iter().flatten().flatten()
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let n = name.strip_prefix(prefix)?.parse::<u64>().ok()?;
            Some((n, e.path()))
        })
        .collect();
    out.sort();
    out
}

struct SnapChunk {
    items: Vec<(Arc<str>, O)>,
    raft: Option<u64>,
    end: Option<u64>,
}

fn parse_snap_chunk(chunk: &[u8], path: &Path) -> Result<SnapChunk, String> {
    let mut items = Vec::with_capacity(chunk.len() / 1024);
    let mut raft = None;
    let mut end = None;
    let mut pos = 0usize;
    let mut line_no = 0usize;
    while pos < chunk.len() {
        let nl = chunk[pos..].iter().position(|&b| b == b'\n').map_or(chunk.len(), |i| pos + i);
        let mut raw_line = &chunk[pos..nl];
        if raw_line.last() == Some(&b'\r') {
            raw_line = &raw_line[..raw_line.len() - 1];
        }
        pos = if nl < chunk.len() { nl + 1 } else { chunk.len() };
        line_no += 1;
        let bad = |why: &str| format!("{} line {}: {why}", path.display(), line_no);
        let l = std::str::from_utf8(raw_line).map_err(|e| bad(&e.to_string()))?;
        if !intact(l) {
            return Err(bad("its hash does not match"));
        }
        if let Some((_, k, o)) = fast_object_line(l) {
            if let Some(o_str) = o {
                let raw: Box<str> = o_str.into();
                let node = node_of_raw(k, &raw);
                items.push((Arc::from(k), Arc::new(Obj::new(raw, node))));
            }
            continue;
        }
        let line: Line = serde_json::from_str(l).map_err(|e| bad(&e.to_string()))?;
        if let Some(r) = line.raft {
            raft = Some(r);
        }
        if let Some(e) = line.end {
            end = Some(e);
            break;
        }
        let (Some(k), Some(o)) = (line.k, line.o) else { continue };
        let raw: Box<str> = o.get().into();
        let node = node_of_raw(&k, &raw);
        items.push((Arc::from(&*k), Arc::new(Obj::new(raw, node))));
    }
    Ok(SnapChunk { items, raft, end })
}

/// Reads a snapshot: its version, or why it cannot be read whole (a snapshot is renamed into
/// place only once complete and synced, so a damaged one is damage, not a crash).
fn read_snap(path: &Path, objs: &mut BTreeMap<Arc<str>, O>, raft: &mut u64) -> Result<u64, String> {
    let data = fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let threads = crate::util::threads_for(data.len() / 1024, 512);
    let chunks: Vec<SnapChunk> = if threads < 2 {
        vec![parse_snap_chunk(&data, path)?]
    } else {
        let mut ranges = Vec::with_capacity(threads);
        let step = data.len() / threads;
        let mut start = 0usize;
        for t in 0..threads {
            if start >= data.len() {
                break;
            }
            let stop = if t + 1 == threads {
                data.len()
            } else {
                let guess = (start + step).min(data.len());
                data[guess..].iter().position(|&b| b == b'\n').map_or(data.len(), |i| guess + i + 1)
            };
            ranges.push(&data[start..stop]);
            start = stop;
        }
        std::thread::scope(|sc| {
            let handles: Vec<_> = ranges.into_iter().map(|slice| sc.spawn(move || parse_snap_chunk(slice, path))).collect();
            let mut out = Vec::with_capacity(handles.len());
            for h in handles {
                out.push(h.join().map_err(|_| format!("{}: snapshot reader panicked", path.display()))??);
            }
            Ok::<_, String>(out)
        })?
    };
    drop(data);
    let mut tmp = BTreeMap::new();
    let mut found_end = None;
    for c in chunks {
        if let Some(r) = c.raft {
            *raft = r;
        }
        for (k, o) in c.items {
            tmp.insert(k, o);
        }
        if let Some(e) = c.end {
            found_end = Some(e);
            break;
        }
    }
    match found_end {
        Some(end) => {
            *objs = tmp;
            Ok(end)
        }
        None => Err(format!("{}: no end marker (cut short)", path.display())),
    }
}

enum ReplayOp {
    Put(u64, Arc<str>, O),
    Del(u64, Arc<str>),
    Raft(u64),
    Start,
}

struct ReplayChunk {
    ops: Vec<ReplayOp>,
    good_end: usize,
    stopped: bool,
}

fn parse_replay_chunk(base: usize, chunk: &[u8], after: u64) -> ReplayChunk {
    let mut ops = Vec::with_capacity(chunk.len() / 512);
    let mut pos = 0usize;
    let mut stopped = false;
    while pos < chunk.len() {
        let Some(rel_nl) = chunk[pos..].iter().position(|&b| b == b'\n') else {
            stopped = true;
            break;
        };
        let abs_at = base + pos;
        let raw_line = &chunk[pos..pos + rel_nl];
        let Ok(l) = std::str::from_utf8(raw_line) else {
            stopped = true;
            break;
        };
        if !intact(l) {
            stopped = true;
            break;
        }
        if let Some((line_rv, k, o)) = fast_object_line(l) {
            if line_rv > after {
                match o {
                    Some(raw) => ops.push(ReplayOp::Put(line_rv, Arc::from(k), Arc::new(Obj::new(raw.into(), node_of_raw(k, raw))))),
                    None => ops.push(ReplayOp::Del(line_rv, Arc::from(k))),
                }
            }
            pos += rel_nl + 1;
            continue;
        }
        if l.starts_with("{\"at\":") || l.starts_with("{\"raft\":") {
            if let Ok(line) = serde_json::from_str::<Line>(l) {
                if line.at.is_none_or(|p| p == abs_at as u64) && line.k.is_none() {
                    if line.at.is_some() {
                        ops.push(ReplayOp::Start);
                    }
                    if let Some(r) = line.raft {
                        ops.push(ReplayOp::Raft(r));
                    }
                    pos += rel_nl + 1;
                    continue;
                }
            }
        }
        stopped = true;
        break;
    }
    ReplayChunk { ops, good_end: base + pos, stopped }
}

/// Applies a log on top of the objects: the last version seen, and the length of the log's
/// whole lines. Only its last line may be damaged, or where batches say their start what was not
/// on disk yet (taken by a crash), and only in the last log (`last`); damage anywhere else is an
/// error.
fn replay(path: &Path, after: u64, objs: &mut BTreeMap<Arc<str>, O>, last: bool, raft: &mut u64) -> io::Result<(u64, u64)> {
    let mut rv = after;
    let text = fs::read(path)?;
    let mut good = 0u64;
    let mut at = 0usize;
    let mut starts = false;
    // For large logs, verify hashes and build objects in parallel slices before applying in exact
    // byte order; any non-fast or damaged line hands off cleanly to the sequential loop below.
    let active = text.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
    let threads = crate::util::threads_for(active / 1024, 256);
    if threads >= 2 {
        let mut ranges: Vec<(usize, &[u8])> = Vec::with_capacity(threads);
        let step = active / threads;
        let mut start = 0usize;
        for t in 0..threads {
            if start >= active {
                break;
            }
            let stop = if t + 1 == threads {
                active
            } else {
                let guess = (start + step).min(active);
                text[guess..active].iter().position(|&b| b == b'\n').map_or(active, |i| guess + i + 1)
            };
            ranges.push((start, &text[start..stop]));
            start = stop;
        }
        let chunks: Vec<ReplayChunk> = std::thread::scope(|sc| {
            let handles: Vec<_> = ranges.into_iter().map(|(base, slice)| sc.spawn(move || parse_replay_chunk(base, slice, after))).collect();
            handles.into_iter().map(|h| h.join().expect("log replay worker panicked")).collect()
        });
        for c in chunks {
            for op in c.ops {
                match op {
                    ReplayOp::Put(line_rv, k, o) => {
                        rv = rv.max(line_rv);
                        objs.insert(k, o);
                    }
                    ReplayOp::Del(line_rv, k) => {
                        rv = rv.max(line_rv);
                        objs.remove(&*k);
                    }
                    ReplayOp::Raft(r) => *raft = (*raft).max(r),
                    ReplayOp::Start => starts = true,
                }
            }
            at = c.good_end;
            good = at as u64;
            if c.stopped {
                break;
            }
        }
    }
    while at < text.len() {
        let end = text[at..].iter().position(|b| *b == b'\n').map(|i| at + i);
        let l = &text[at..end.unwrap_or(text.len())];
        let text_line = std::str::from_utf8(l).ok().filter(|l| end.is_some() && intact(l));
        if let Some((line_rv, k, o)) = text_line.and_then(fast_object_line) {
            at = end.map_or(text.len(), |e| e + 1);
            good = at as u64;
            if line_rv <= after {
                continue;
            }
            rv = rv.max(line_rv);
            match o {
                Some(raw) => {
                    objs.insert(Arc::from(k), Arc::new(Obj::new(raw.into(), node_of_raw(k, raw))));
                }
                None => {
                    objs.remove(k);
                }
            }
            continue;
        }
        let parsed = text_line.and_then(|l| serde_json::from_str::<Line>(l).ok());
        let Some(line) = parsed.filter(|l| l.at.is_none_or(|p| p == at as u64)) else {
            let tail = end.is_none() || end == Some(text.len() - 1) || (starts && !on_disk_by_later(&text, at));
            if tail && last {
                break;
            }
            return Err(io::Error::other(format!("{}: damaged line at byte {at}; the state is not read further, nothing is started from less", path.display())));
        };
        at = end.map_or(text.len(), |e| e + 1);
        good = at as u64;
        starts |= line.at.is_some();
        if let Some(r) = line.raft {
            *raft = (*raft).max(r);
        }
        let Some(k) = line.k else { continue };
        if line.rv <= after {
            continue;
        }
        rv = rv.max(line.rv);
        match line.o.map(|o| o.get()).filter(|o| *o != "null") {
            Some(o) => {
                objs.insert(Arc::from(&*k), Arc::new(Obj::new(o.into(), node_of_raw(&k, o))));
            }
            None => {
                objs.remove(&*k);
            }
        }
    }
    Ok((rv, good))
}

fn sync_dir(dir: &Path) {
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
}

/// Writes every object at version `rv` to `snap.rv`, then removes the files it makes useless.
/// For large stores, lines and their hashes are formatted in parallel slices to keep startup and
/// compaction fast while bounding temporary buffer memory.
fn write_snap_refs(dir: &Path, rv: u64, objs: &[(&Arc<str>, &O)], raft: u64) -> io::Result<()> {
    let tmp = dir.join(format!("snap.{rv}.tmp"));
    let mut f = File::create(&tmp)?;
    let threads = crate::util::threads_for(objs.len(), 2048);
    if threads < 2 {
        let mut buf = Vec::with_capacity((objs.len() * 256).min(256 << 10));
        for &(k, o) in objs {
            line_to_vec(&mut buf, rv, k, Some(&o.raw));
            if buf.len() >= 256 << 10 {
                f.write_all(&buf)?;
                buf.clear();
            }
        }
        if raft > 0 {
            raft_line(&mut buf, raft)?;
        }
        let _ = writeln!(buf, "{{\"end\":{rv}}}");
        f.write_all(&buf)?;
    } else {
        // Format waves of 8192 objects in parallel (~10 MB peak temporary buffer) and stream each
        // wave straight to disk.
        for wave in objs.chunks(8192) {
            let sub = wave.len().div_ceil(threads);
            let parts: Vec<Vec<u8>> = std::thread::scope(|sc| {
                let handles: Vec<_> = wave.chunks(sub).map(|part| sc.spawn(move || {
                    let est: usize = part.iter().map(|(k, o)| k.len() + o.raw.len() + 64).sum();
                    let mut buf = Vec::with_capacity(est);
                    for &(k, o) in part {
                        line_to_vec(&mut buf, rv, k, Some(&o.raw));
                    }
                    buf
                })).collect();
                handles.into_iter().map(|h| h.join().unwrap_or_default()).collect()
            });
            for p in parts {
                f.write_all(&p)?;
            }
        }
        let mut tail = Vec::with_capacity(96);
        if raft > 0 {
            raft_line(&mut tail, raft)?;
        }
        let _ = writeln!(tail, "{{\"end\":{rv}}}");
        f.write_all(&tail)?;
    }
    f.sync_all()?;
    fs::rename(&tmp, dir.join(format!("snap.{rv}")))?;
    sync_dir(dir);
    for (n, p) in numbered(dir, "snap.").into_iter().chain(numbered(dir, "log.")) {
        if n < rv {
            let _ = fs::remove_file(p);
        }
    }
    Ok(())
}

fn write_snap(dir: &Path, rv: u64, objs: &[(Arc<str>, O)], raft: u64) -> io::Result<()> {
    let refs: Vec<(&Arc<str>, &O)> = objs.iter().map(|(k, o)| (k, o)).collect();
    write_snap_refs(dir, rv, &refs, raft)
}

impl Store {
    /// Opens the state in `dir`, reading `legacy` (a v0 `state.jsonl`) first if it exists.
    pub fn open(dir: &Path, legacy: Option<&Path>) -> io::Result<Arc<Store>> {
        fs::create_dir_all(dir)?;
        // One server per directory: two would interleave their logs. The lock is the process's,
        // held as long as it lives (a store reopened by the same process keeps it).
        {
            static HELD: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());
            let mut held = HELD.lock().unwrap_or_else(|e| e.into_inner());
            let at = fs::canonicalize(dir)?;
            if !held.contains(&at) {
                let lock = OpenOptions::new().create(true).truncate(false).write(true).open(dir.join("lock"))?;
                if crate::util::lock_exclusive(&lock, false).is_err() {
                    return Err(io::Error::other(format!("{}: another kib server uses this state directory", dir.display())));
                }
                std::mem::forget(lock);
                held.push(at);
            }
        }
        let mut objs = BTreeMap::new();
        let mut rv = 0;
        let mut raft = 0u64;
        let mut had_snap = false;
        // The newest snapshot: if it cannot be read whole, the store does not start (starting
        // from the logs alone would lose all it held, and the nodes would then stop every pod).
        if let Some((_, p)) = numbered(dir, "snap.").into_iter().next_back() {
            rv = read_snap(&p, &mut objs, &mut raft).map_err(|e| io::Error::other(format!("{e}; the store does not start from less than it had (move the file away to start without it)")))?;
            had_snap = true;
        }
        let had_legacy = legacy.is_some_and(|l| l.exists());
        if let Some(l) = legacy.filter(|l| l.exists() && rv == 0) {
            rv = replay(l, 0, &mut objs, true, &mut raft)?.0;
        }
        let base = rv;
        let base_raft = raft;
        let logs = numbered(dir, "log.");
        let n = logs.len();
        for (i, (_, p)) in logs.into_iter().enumerate() {
            let (r, good) = replay(&p, base, &mut objs, i + 1 == n, &mut raft)?;
            rv = rv.max(r);
            // A last line cut short is cut off, so nothing is ever appended to it.
            if fs::metadata(&p).is_ok_and(|m| m.len() > good) {
                OpenOptions::new().write(true).open(&p).and_then(|f| f.set_len(good).and_then(|_| f.sync_all()))?;
            }
        }
        // Start from a clean snapshot of what was read whenever state exists or advanced, so the
        // next start has one file to read. Skip rewriting when already at an exact clean snapshot
        // or starting from a brand-new empty directory.
        let need_snap = (rv > 0 || had_legacy) && (!had_snap || rv != base || raft != base_raft);
        if need_snap {
            let refs: Vec<(&Arc<str>, &O)> = objs.iter().collect();
            write_snap_refs(dir, rv, &refs, raft)?;
        }
        if let Some(l) = legacy.filter(|l| l.exists()) {
            match fs::rename(l, l.with_extension("jsonl.migrated")) {
                Ok(()) => info!("store: {} migrated", l.display()),
                Err(e) => warn!("store: {} read, but not renamed: {e}; it is read again at the next start", l.display()),
            }
        }
        if rv > 0 {
            for (_, p) in numbered(dir, "snap.").into_iter().filter(|(n, _)| *n < rv) {
                let _ = fs::remove_file(p);
            }
        }
        let log = Log::open(&dir.join(format!("log.{rv}")), log_sync())?;
        sync_dir(dir);
        let counts = Arc::new(Counts::default());
        let podsec_ns = Arc::new(AtomicUsize::new(0));
        let (pods_by_node, prefix_counts, live_bytes) = build_indices(&counts, &podsec_ns, &objs);
        info!("store: {} objects ({} kB) at version {rv} in {}{}", objs.len(), live_bytes / 1024, dir.display(), if raft > 0 { format!(", raft applied up to {raft}") } else { String::new() });
        let big = objs.len() >= 1000;
        let on_disk = Arc::new(AtomicU64::new(rv));
        let inner = Inner { objs, pods_by_node, prefix_counts, events: VecDeque::new(), event_meta: VecDeque::new(), event_bytes: 0, uncooled_bytes: 0, cooled_bytes: 0, restores: 0, rv, on_disk: on_disk.clone(), pending: Vec::new(), gone: Vec::new(), counts: counts.clone(), podsec_ns: podsec_ns.clone(), live_bytes, orphans: HashSet::new(), failed: None, raft_applied: raft, rotate: None };
        let st = Arc::new(Store { replicate: std::sync::OnceLock::new(), inner: RwLock::new(inner), watchers: Watchers::new(rv), work_seq: AtomicU64::new(0), work_asleep: AtomicBool::new(false), work_lock: Mutex::new(()), work: Condvar::new(), dir: dir.to_path_buf(),
            on_disk, disk_lock: Mutex::new(()), disk: Condvar::new(), counts, podsec_ns });
        if big {
            crate::client::rest();
        }
        let s = st.clone();
        std::thread::Builder::new().name("commit".into()).spawn(move || s.commit(log))?;
        Ok(st)
    }

    /// Shared read lock on the store: concurrent GETs, LISTs, and watch reads proceed in parallel.
    pub fn lock(&self) -> RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Exclusive write lock on the store.
    pub fn write_lock(&self) -> RwLockWriteGuard<'_, Inner> {
        self.inner.write().unwrap_or_else(|e| e.into_inner())
    }

    /// Subscribes to durable changes matching `prefix` (`""`, `"<res>/"`, or `"<res>/<ns>/"`).
    pub fn subscribe(&self, prefix: &str) -> WatchSub {
        let key = canonical_prefix(prefix);
        let ch = {
            let map = self.watchers.by_prefix.read().unwrap_or_else(|e| e.into_inner());
            map.get(key).map(|c| {
                c.subs.fetch_add(1, Ordering::AcqRel);
                c.clone()
            })
        };
        let ch = match ch {
            Some(c) => c,
            None => {
                let mut map = self.watchers.by_prefix.write().unwrap_or_else(|e| e.into_inner());
                if let Some(c) = map.get(key) {
                    c.subs.fetch_add(1, Ordering::AcqRel);
                    c.clone()
                } else {
                    let c = Arc::new(Channel {
                        seq: AtomicU64::new(0),
                        subs: AtomicUsize::new(1),
                        lock: Mutex::new(()),
                        cv: Condvar::new(),
                    });
                    map.insert(key.into(), c.clone());
                    c
                }
            }
        };
        let covered_after = self.on_disk.load(Ordering::SeqCst);
        WatchSub { prefix: key.into(), ch, watchers: self.watchers.clone(), covered_after }
    }

    pub fn notified_rv(&self) -> u64 {
        self.watchers.notified_rv.load(Ordering::SeqCst)
    }

    pub fn restore_gen(&self) -> u64 {
        self.watchers.restore_gen.load(Ordering::SeqCst)
    }

    fn wake_committer(&self) {
        self.work_seq.fetch_add(1, Ordering::SeqCst);
        if self.work_asleep.load(Ordering::SeqCst) {
            let _g = self.work_lock.lock().unwrap_or_else(|e| e.into_inner());
            self.work.notify_one();
        }
    }

    /// The committer: writes what is pending, syncs it, tells everyone waiting.
    fn commit(self: Arc<Self>, mut log: Log) {
        let compacting = Arc::new(Mutex::new(()));
        let cooling = Arc::new(AtomicBool::new(false));
        let mut last_big = std::time::Instant::now();
        let mut last_cool = std::time::Instant::now();
        // KIB_STORE_STATS=1: every 5 s, how the log keeps up (for tuning).
        let stats = std::env::var_os("KIB_STORE_STATS").is_some();
        STATS.on.store(stats, std::sync::atomic::Ordering::Relaxed);
        let (mut n, mut bytes, mut busy, mut since) = (0u64, 0u64, Duration::ZERO, std::time::Instant::now());
        let mut last_sync = std::time::Instant::now();
        // In buffered mode: written but not yet synced.
        let mut dirty = false;
        // The list of the batch before, given back to the writers: they then fill it
        // without growing it, which they would do under the lock.
        let mut spare: Vec<Entry> = Vec::new();
        // The batch's lines; after an error, those that did not get written, to be tried again.
        let mut buf: Vec<u8> = Vec::new();
        // Prefixes touched by what is in `buf`, kept across disk retries so no watcher is missed.
        let mut touched: Vec<String> = Vec::new();
        // The oldest version of the ring at which the watches at rest are woken again.
        let mut idle_wake = 0;
        // What was already waiting when the batch before was done.
        let mut next: Option<Batch> = None;
        loop {
            let Batch { mut entries, gone, rv } = if let Some(b) = next.take() { b } else {
                loop {
                    let (seq, cool_wait) = {
                        let mut g = self.write_lock();
                        if !g.pending.is_empty() || !buf.is_empty() {
                            // A snapshot restored: what follows goes into a log of its own, after it.
                            if let Some(at) = g.rotate.take() {
                                buf.clear();
                                touched.clear();
                                match log.finish().and_then(|_| Log::open(&self.dir.join(format!("log.{at}")), log_sync())) {
                                    Ok(l) => {
                                        log = l;
                                        sync_dir(&self.dir);
                                    }
                                    Err(e) => error!("new state log: {e}"),
                                }
                            }
                            break g.hand_over(&mut spare);
                        }
                        let cool_wait = (g.uncooled_bytes >= COOL_MIN_BYTES && !cooling.load(Ordering::Relaxed)).then(|| {
                            COOL_AGE.saturating_sub(last_big.elapsed()).max(COOL_EVERY.saturating_sub(last_cool.elapsed()))
                        });
                        if cool_wait == Some(Duration::ZERO) {
                            last_cool = std::time::Instant::now();
                            drop(g);
                            self.spawn_cool(&cooling);
                            continue;
                        }
                        (self.work_seq.load(Ordering::SeqCst), cool_wait)
                    };
                    let mut wg = self.work_lock.lock().unwrap_or_else(|e| e.into_inner());
                    self.work_asleep.store(true, Ordering::SeqCst);
                    let mut timed_out = false;
                    if self.work_seq.load(Ordering::SeqCst) == seq {
                        if dirty {
                            // Nothing new: what is written gets its sync within 100 ms all the same.
                            let (ng, t) = self.work.wait_timeout(wg, Duration::from_millis(100)).unwrap_or_else(|e| e.into_inner());
                            wg = ng;
                            timed_out = t.timed_out();
                        } else if let Some(wait_for) = cool_wait {
                            wg = self.work.wait_timeout(wg, wait_for).unwrap_or_else(|e| e.into_inner()).0;
                        } else {
                            wg = self.work.wait(wg).unwrap_or_else(|e| e.into_inner());
                        }
                    }
                    self.work_asleep.store(false, Ordering::SeqCst);
                    drop(wg);
                    if dirty && timed_out && self.work_seq.load(Ordering::SeqCst) == seq {
                        match log.sync() {
                            Ok(()) => {
                                dirty = false;
                                last_sync = std::time::Instant::now();
                            }
                            Err(e) => warn!("state log: sync: {e}; tried again"),
                        }
                    }
                }
            };
            let evicted = !gone.is_empty();
            drop(gone);
            collect_prefixes(&entries, &mut touched);
            write_lines(&mut buf, &entries);
            entries.clear();
            if entries.capacity() <= 4096 {
                spare = entries;
            }
            if buf.len() >= 4096 {
                last_big = std::time::Instant::now();
            }
            // Replicated first (the leader's batches through Raft), then on this server's disk.
            if let Some(r) = self.replicate.get() {
                if let Err(e) = r(&buf) {
                    error!("state log: the batch up to version {rv} was not replicated ({e}); this server stops, its memory holding what was not committed");
                    std::process::exit(75);
                }
            }
            let t = std::time::Instant::now();
            // One of several servers: a majority has the batch on disk in their shared log, which
            // gives back to this server what a crash takes from its own.
            let mode = if self.replicate.get().is_some() && log_sync() == LogSync::Fsync { LogSync::Buffered } else { log_sync() };
            let due = mode == LogSync::Buffered && last_sync.elapsed() >= Duration::from_millis(100);
            let res = log.put(&buf, mode == LogSync::Fsync || due);
            if due {
                last_sync = std::time::Instant::now();
            }
            dirty = mode == LogSync::Buffered && !due;
            if stats {
                (n, bytes, busy) = (n + 1, bytes + buf.len() as u64, busy + t.elapsed());
                if since.elapsed() > Duration::from_secs(5) {
                    info!("store: {n} commits, {} kB each, {:.2} ms each, log busy {:.0}%; {}", bytes / n.max(1) / 1024,
                        busy.as_secs_f64() * 1e3 / n.max(1) as f64, busy.as_secs_f64() * 100.0 / since.elapsed().as_secs_f64(), STATS.take());
                    (n, bytes, busy, since) = (0, 0, Duration::ZERO, std::time::Instant::now());
                }
            }
            if let Err(e) = res {
                // Nothing more is acknowledged until the disk takes writes again; what part
                // of the batch got written is cut off, so the batch is written again whole.
                let _ = log.cut();
                error!("state log: {e}");
                self.write_lock().failed = Some(e.to_string());
                std::thread::sleep(Duration::from_millis(500));
                continue;
            }
            // Written: the buffer is kept, unless a burst made it large.
            if buf.capacity() <= 1 << 20 {
                buf.clear();
            } else {
                buf = Vec::new();
            }
            // Its writers first: they do not wait for the lock too, which others queue for.
            self.on_disk(rv);
            let mut g = self.write_lock();
            g.failed = None;
            let oldest_rv = g.events.front().map_or(rv, |e| e.rv);
            let big = log.len > (64 << 20).max(g.live_bytes);
            let free = compacting.try_lock().is_ok();
            // The snapshot and what is still pending are taken together: the old log then ends exactly at `at`.
            let snapshot = (big && free).then(|| (g.rv, g.objs.iter().map(|(k, o)| (k.clone(), o.clone())).collect::<Vec<_>>(), std::mem::take(&mut g.pending), g.raft_applied));
            let cool_now = g.uncooled_bytes >= EVENTS_BYTES / 2 && last_cool.elapsed() >= Duration::from_secs(10) && !cooling.load(Ordering::Relaxed);
            let live = g.live_bytes;
            if snapshot.is_none() && g.rotate.is_none() && !g.pending.is_empty() {
                next = Some(g.hand_over(&mut spare));
            }
            drop(g);
            self.watchers.notify(&touched, rv);
            touched.clear();
            if evicted && oldest_rv >= idle_wake {
                idle_wake = next_idle_wake(oldest_rv, rv);
                self.watchers.notify_idle();
            }
            if cool_now {
                last_cool = std::time::Instant::now();
                self.spawn_cool(&cooling);
            }
            if let Some((at, objs, tail, raft)) = snapshot {
                info!("store: compacting at version {at}: the log is {} MB, {} objects ({} MB) live", log.len >> 20, objs.len(), live >> 20);
                collect_prefixes(&tail, &mut touched);
                write_lines(&mut buf, &tail);
                if let (false, Some(r)) = (buf.is_empty(), self.replicate.get()) {
                    if let Err(e) = r(&buf) {
                        error!("state log: the batch up to version {at} was not replicated ({e}); this server stops");
                        std::process::exit(75);
                    }
                }
                if !buf.is_empty() {
                    if let Err(e) = log.put(&buf, true) {
                        // Kept for the next round (what got written cut off); compaction waits.
                        let _ = log.cut();
                        error!("state log: {e}");
                        continue;
                    }
                    buf.clear();
                    self.on_disk(at);
                    self.watchers.notify(&touched, at);
                    touched.clear();
                } else {
                    touched.clear();
                }
                match log.finish().and_then(|_| Log::open(&self.dir.join(format!("log.{at}")), log_sync())) {
                    Ok(l) => {
                        log = l;
                        sync_dir(&self.dir);
                        let (dir, lock) = (self.dir.clone(), compacting.clone());
                        std::thread::spawn(move || {
                            let _held = lock.lock();
                            let t = std::time::Instant::now();
                            match write_snap(&dir, at, &objs, raft) {
                                Ok(()) => debug!("store: the snapshot at version {at} written in {} ms", t.elapsed().as_millis()),
                                Err(e) => error!("snapshot: {e}"),
                            }
                        });
                    }
                    Err(e) => error!("new state log: {e}"),
                }
            }
        }
    }

    /// Blocks until version `rv` is on disk.
    pub fn sync(&self, rv: u64) -> Result<(), String> {
        use std::sync::atomic::Ordering::SeqCst;
        if self.on_disk.load(SeqCst) >= rv {
            return Ok(());
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut g = self.disk_lock.lock().unwrap_or_else(|e| e.into_inner());
        while self.on_disk.load(SeqCst) < rv {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                drop(g);
                return Err(self.lock().failed.clone().unwrap_or_else(|| "the state log is not keeping up".into()));
            }
            g = self.disk.wait_timeout(g, left).unwrap_or_else(|e| e.into_inner()).0;
        }
        Ok(())
    }

    /// Tells the writers waiting in `sync` that everything up to `rv` is on disk.
    fn on_disk(&self, rv: u64) {
        self.on_disk.fetch_max(rv, std::sync::atomic::Ordering::SeqCst);
        // Taken and let go: one that has just looked at the version is waiting by then. Not held
        // while they are woken, or all would wait for it again.
        drop(self.disk_lock.lock().unwrap_or_else(|e| e.into_inner()));
        self.disk.notify_all();
    }

    /// Whether there is any object of this resource, one of `LOOKED_FOR`, without the lock.
    pub fn any(&self, resource: &str) -> bool {
        looked_for(resource).is_none_or(|i| self.counts[i].load(Ordering::SeqCst) > 0)
    }

    /// Whether any namespace carries `pod-security.kubernetes.io/` labels, without the lock.
    pub fn has_podsec(&self) -> bool {
        self.podsec_ns.load(Ordering::SeqCst) > 0
    }

    pub fn get(&self, key: &str) -> Option<O> {
        self.lock().objs.get(key).cloned()
    }

    fn spawn_cool(self: &Arc<Self>, cooling: &Arc<AtomicBool>) {
        if cooling.compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed).is_err() {
            return;
        }
        let st = self.clone();
        let flag = cooling.clone();
        if std::thread::Builder::new().name("cool".into()).spawn(move || {
            struct Reset(Arc<AtomicBool>);
            impl Drop for Reset {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::Release);
                }
            }
            let _reset = Reset(flag);
            st.cool_events(COOL_AGE);
        }).is_err() {
            cooling.store(false, Ordering::Release);
        }
    }

    /// Deflates superseded objects in the event ring that have not been touched for `min_age`.
    /// Compression runs outside the lock; live objects (still in `objs`) are never touched.
    fn cool_events(&self, min_age: Duration) {
        let mut candidates: HashMap<usize, (std::time::Instant, O)> = HashMap::new();
        let before;
        {
            let g = self.lock();
            before = g.uncooled_bytes;
            for (e, &(at, _)) in g.events.iter().zip(&g.event_meta) {
                let cur = g.objs.get(&e.key);
                for slot in [Some(&e.obj), e.prev.as_ref()].into_iter().flatten() {
                    let Some(o) = slot.live() else { continue };
                    if o.raw.len() < COOL_MIN_OBJ || cur.is_some_and(|live| Arc::ptr_eq(live, o)) {
                        continue;
                    }
                    let ptr = Arc::as_ptr(o) as usize;
                    candidates.entry(ptr).and_modify(|x| x.0 = at).or_insert_with(|| (at, o.clone()));
                }
            }
        }
        let mut young_bytes = 0usize;
        let mut work: Vec<(usize, O)> = Vec::new();
        for (ptr, (at, o)) in candidates {
            if at.elapsed() >= min_age {
                work.push((ptr, o));
            } else {
                young_bytes += o.raw.len();
            }
        }
        let mut packed: HashMap<usize, Arc<ColdObj>> = HashMap::with_capacity(work.len());
        for (ptr, o) in &work {
            if let Some(c) = ColdObj::pack(o) {
                packed.insert(*ptr, c);
            }
        }
        let mut dropped: Vec<O> = Vec::new();
        let mut sent = Vec::new();
        let scattered = {
            let mut g = self.write_lock();
            // What was encoded in protobuf for the watches open then: they have sent it, and one
            // that comes back to an old event encodes it again.
            let Inner { events, event_meta, .. } = &mut *g;
            let now = std::time::Instant::now();
            let old = event_meta.iter().take_while(|(at, _)| now.duration_since(*at) >= min_age);
            sent.extend(events.iter_mut().zip(old).filter_map(|(e, _)| e.proto.take()));
            if !packed.is_empty() {
                for e in &mut g.events {
                    for slot in [Some(&mut e.obj), e.prev.as_mut()].into_iter().flatten() {
                        let Some(o) = slot.live() else { continue };
                        if let Some(c) = packed.get(&(Arc::as_ptr(o) as usize)) {
                            let old = std::mem::replace(slot, Stored::Cold(c.clone()));
                            if let Stored::Live(o) = old {
                                dropped.push(o);
                            }
                        }
                    }
                }
            }
            g.uncooled_bytes = young_bytes + g.uncooled_bytes.saturating_sub(before);
            g.cooled_bytes += work.iter().filter(|(ptr, _)| packed.contains_key(ptr)).map(|(_, o)| o.raw.len() as u64).sum::<u64>();
            // Copying every live object is worth it once a good part of them was replaced: a large
            // store with a few writes a second would be copied whole every few seconds otherwise.
            let scattered = g.cooled_bytes >= g.live_bytes / 4;
            if scattered {
                g.cooled_bytes = 0;
            }
            scattered
        };
        let did = !dropped.is_empty();
        drop(dropped);
        drop(sent);
        drop(work);
        drop(packed);
        // Compact live objects and their BTreeMap onto one thread's pages: after a write burst
        // across many HTTP threads, live objects stay scattered across half-empty mimalloc pages.
        let gathered = did && scattered && self.gather_live();
        if did || gathered {
            crate::client::rest();
        }
    }

    /// Re-allocates `objs` (values, keys, and BTreeMap nodes) contiguously on the calling thread,
    /// updating live references in `events` to match, so abandoned writer-thread pages can return
    /// to the OS. Copying runs outside the store lock, a part of the objects at a time: the old
    /// ones of a part go before the next is copied, or the store would be held twice.
    fn gather_live(&self) -> bool {
        let keys: Vec<Arc<str>> = self.lock().objs.keys().cloned().collect();
        if keys.is_empty() {
            return false;
        }
        for part in keys.chunks(keys.len().div_ceil(GATHER_PARTS)) {
            let old: Vec<O> = {
                let g = self.lock();
                part.iter().filter_map(|k| g.objs.get(k).cloned()).collect()
            };
            let moved: HashMap<usize, O> = old.iter().map(|o| (Arc::as_ptr(o) as usize, Arc::new(o.copied()))).collect();
            let put = |o: &mut O| {
                if let Some(n) = moved.get(&(Arc::as_ptr(o) as usize)) {
                    *o = n.clone();
                }
            };
            // What was written meanwhile is not in `moved`: it stays as it is. Nothing is freed
            // here, under the lock: `old` holds them all.
            let mut g = self.write_lock();
            for k in part {
                g.objs.get_mut(k).map(put);
            }
            for e in &mut g.events {
                for slot in [Some(&mut e.obj), e.prev.as_mut()].into_iter().flatten() {
                    if let Stored::Live(o) = slot {
                        put(o);
                    }
                }
            }
        }
        drop(keys);
        // Then the map and its keys, small beside the objects.
        let (snap_rv, restores, snap): (u64, u64, Vec<(Arc<str>, O)>) = {
            let g = self.lock();
            (g.rv, g.restores, g.objs.iter().map(|(k, o)| (k.clone(), o.clone())).collect())
        };
        let mut fresh: BTreeMap<Arc<str>, O> = snap.iter().map(|(k, o)| (Arc::from(&**k), o.clone())).collect();
        let mut fresh_by_node = build_pods_by_node(&fresh);
        let rekeys: HashMap<usize, Arc<str>> = snap.iter().zip(fresh.keys()).map(|((k, _), nk)| (k.as_ptr() as usize, nk.clone())).collect();
        let old_objs;
        let old_by_node;
        let mut old_keys: Vec<Arc<str>> = Vec::new();
        {
            let mut g = self.write_lock();
            // What was written meanwhile, by its events: their keys alone are looked at again, so
            // that the lock is not held for the whole map. Without them all, the map stays as it is.
            let known = g.rv == snap_rv || g.events.front().is_some_and(|e| e.rv <= snap_rv + 1);
            if g.restores != restores || !known {
                return false;
            }
            for e in g.events.iter().rev().take_while(|e| e.rv > snap_rv) {
                match g.objs.get_key_value(&e.key) {
                    Some((k, o)) => {
                        let prev = fresh.insert(k.clone(), o.clone());
                        index_pod(&mut fresh_by_node, k, prev.as_ref().and_then(|p| p.node.as_deref()), o.node.as_deref());
                    }
                    None => {
                        if let Some((k, old)) = fresh.remove_entry(&e.key) {
                            index_pod(&mut fresh_by_node, &k, old.node.as_deref(), None);
                        }
                    }
                }
            }
            old_objs = std::mem::replace(&mut g.objs, fresh);
            old_by_node = std::mem::replace(&mut g.pods_by_node, fresh_by_node);
            for e in &mut g.events {
                if let Some(nk) = rekeys.get(&(e.key.as_ptr() as usize)) {
                    old_keys.push(std::mem::replace(&mut e.key, nk.clone()));
                }
            }
        }
        drop(old_objs);
        drop(old_by_node);
        drop(old_keys);
        true
    }
}

impl Inner {
    pub fn get(&self, key: &str) -> Option<&O> {
        self.objs.get(key)
    }

    pub fn value(&self, key: &str) -> Option<Value> {
        self.objs.get(key).map(|o| o.value())
    }

    pub fn contains(&self, key: &str) -> bool {
        self.objs.contains_key(key)
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.objs.len()
    }

    pub fn list<'a>(&'a self, prefix: &'a str) -> impl Iterator<Item = (&'a Arc<str>, &'a O)> + 'a {
        self.list_after(prefix, "")
    }

    /// Objects under `prefix` with keys after `after`, in key order.
    pub fn list_after<'a>(&'a self, prefix: &'a str, after: &'a str) -> impl Iterator<Item = (&'a Arc<str>, &'a O)> + 'a {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let start = if after.is_empty() { Included(prefix) } else { Excluded(after) };
        self.objs.range::<str, _>((start, Unbounded)).take_while(move |(k, _)| k.starts_with(prefix))
    }

    /// Bound pods on `node` under `prefix` (`"pods/"` or `"pods/<ns>/"`) with keys after `after`, in key order.
    pub fn pods_on_node<'a>(&'a self, node: &str, prefix: &'a str, after: &'a str) -> impl Iterator<Item = (&'a Arc<str>, &'a O)> + 'a {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let start = if after.is_empty() { Included(prefix) } else { Excluded(after) };
        self.pods_by_node
            .get(node)
            .into_iter()
            .flat_map(move |set| set.range::<str, _>((start, Unbounded)).take_while(move |k| k.starts_with(prefix)))
            .filter_map(|k| self.objs.get_key_value(k))
    }

    /// Exact count of objects matching `prefix` when it is empty, `"<res>/"`, or `"<res>/<ns>/"`.
    pub fn prefix_count(&self, prefix: &str) -> Option<usize> {
        if prefix.is_empty() {
            return Some(self.objs.len());
        }
        if !prefix.ends_with('/') {
            return None;
        }
        let slashes = prefix.as_bytes().iter().filter(|&&b| b == b'/').count();
        (slashes == 1 || slashes == 2).then(|| self.prefix_counts.get(prefix).copied().unwrap_or(0))
    }

    pub fn any(&self, resource: &str) -> bool {
        looked_for(resource).is_none_or(|i| self.counts[i].load(Ordering::SeqCst) > 0)
    }

    pub fn has_podsec(&self) -> bool {
        self.podsec_ns.load(Ordering::SeqCst) > 0
    }

    fn record(&mut self, kind: Kind, key: Arc<str>, obj: O, prev: Option<O>) {
        if kind != Kind::Modified {
            update_prefix_counts(&mut self.prefix_counts, &key, kind == Kind::Added);
            if let Some(i) = key.split('/').next().and_then(looked_for) {
                if kind == Kind::Added { self.counts[i].fetch_add(1, Ordering::SeqCst) } else { self.counts[i].fetch_sub(1, Ordering::SeqCst) };
            }
        }
        if key.starts_with("namespaces/") {
            let was = prev.as_ref().is_some_and(|p| p.raw.contains(PODSEC_PREFIX));
            let now = kind != Kind::Deleted && obj.raw.contains(PODSEC_PREFIX);
            match (was, now) {
                (false, true) => { self.podsec_ns.fetch_add(1, Ordering::SeqCst); }
                (true, false) => { self.podsec_ns.fetch_sub(1, Ordering::SeqCst); }
                _ => {}
            }
        }
        self.pending.push(Entry::Object(self.rv, key.clone(), (kind != Kind::Deleted).then(|| obj.clone())));
        let bytes = obj.raw.len() + prev.as_ref().map_or(0, |p| p.raw.len());
        if let Some(p) = prev.as_ref().filter(|p| p.raw.len() >= COOL_MIN_OBJ) {
            self.uncooled_bytes += p.raw.len();
        }
        if kind == Kind::Deleted && obj.raw.len() >= COOL_MIN_OBJ {
            self.uncooled_bytes += obj.raw.len();
        }
        self.events.push_back(Event { rv: self.rv, kind, key, obj: Stored::Live(obj), prev: prev.map(Stored::Live), proto: std::sync::OnceLock::new() });
        self.event_meta.push_back((std::time::Instant::now(), bytes));
        self.event_bytes += bytes;
        while let Some(&(at, b)) = self.event_meta.front() {
            let n = self.events.len();
            if !(n > EVENTS || (n > EVENTS_MIN && (self.event_bytes > EVENTS_BYTES || at.elapsed() > EVENTS_AGE))) {
                break;
            }
            self.gone.extend(self.events.pop_front());
            self.event_meta.pop_front();
            self.event_bytes -= b;
        }
    }

    /// Stores `obj` under `key` at the next version; returns the stored text and its version.
    pub fn put(&mut self, key: &str, obj: Value) -> (O, u64) {
        self.put_ready(key, ready(key, obj))
    }

    /// Stores an object made ready by `ready`, outside the lock: only its version is filled in here.
    pub fn put_ready(&mut self, key: &str, r: Ready) -> (O, u64) {
        self.rv += 1;
        // The version takes the stand-in's place, in a text allocated at its exact size: what
        // `ready` left room for would stay with the object. No search here, where every other
        // writer waits.
        let raw: Box<str> = match r.at {
            Some(at) => {
                let mut dec = [0u8; 20];
                let rv_s = write_u64_dec(&mut dec, self.rv);
                let mut s = String::with_capacity(at.start + 1 + rv_s.len() + 1 + (r.raw.len() - at.end));
                s.push_str(&r.raw[..at.start]);
                s.push('"');
                s.push_str(rv_s);
                s.push('"');
                s.push_str(&r.raw[at.end..]);
                s.into_boxed_str()
            }
            None => r.raw.into_boxed_str(),
        };
        let o = Arc::new(Obj::new(raw, r.node));
        let k: Arc<str> = Arc::from(key);
        self.live_bytes += o.raw.len() as u64;
        let prev = self.objs.insert(k.clone(), o.clone());
        if let Some(p) = &prev {
            self.live_bytes -= p.raw.len() as u64;
        }
        index_pod(&mut self.pods_by_node, &k, prev.as_ref().and_then(|p| p.node.as_deref()), o.node.as_deref());
        let kind = if prev.is_some() { Kind::Modified } else { Kind::Added };
        self.record(kind, k, o.clone(), prev);
        (o, self.rv)
    }

    /// `put`, giving the object back as it is now stored (its version filled in) instead of
    /// its text: for a caller that goes on with it, which would else parse what was just written.
    pub fn put_back(&mut self, key: &str, obj: Value) -> (Value, u64) {
        let (r, mut obj) = ready_of(key, obj);
        let (_, rv) = self.put_ready(key, r);
        obj["metadata"]["resourceVersion"] = Value::String(rv.to_string());
        (obj, rv)
    }

    pub fn del(&mut self, key: &str) -> Option<(Value, u64)> {
        let v = self.objs.get(key)?.value();
        self.del_parsed(key, v).ok()
    }

    /// `del`, for a caller that holds the object parsed already, as it is stored: it is not
    /// parsed again here. The object is given back untouched if nothing is stored under the key.
    pub fn del_parsed(&mut self, key: &str, mut v: Value) -> Result<(Value, u64), Value> {
        let Some((k, old)) = self.objs.remove_entry(key) else { return Err(v) };
        self.live_bytes -= old.raw.len() as u64;
        index_pod(&mut self.pods_by_node, &k, old.node.as_deref(), None);
        self.rv += 1;
        v["metadata"]["resourceVersion"] = Value::String(self.rv.to_string());
        let o = Arc::new(Obj::new(v.to_string().into(), old.node.clone()));
        self.record(Kind::Deleted, k, o, Some(old));
        Ok((v, self.rv))
    }

    /// A batch of the log, as another server wrote it (the leader's, replicated): each line
    /// applied at its own version, with the events watchers get, and written to this store's
    /// own log as it was. Lines at or below the current version are skipped (already here);
    /// a damaged line stops the batch with an error, nothing after it applied.
    pub fn apply_replicated(&mut self, batch: &[u8]) -> Result<u64, String> {
        for l in batch.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
            let text = std::str::from_utf8(l).map_err(|e| e.to_string())?;
            if !intact(text) {
                return Err("a replicated line's hash does not match".into());
            }
            let line: Line = serde_json::from_str(text).map_err(|e| format!("a replicated line: {e}"))?;
            let Some(k) = line.k else { continue };
            if line.rv <= self.rv {
                continue;
            }
            trace!("store: replicated {k} at {}", line.rv);
            self.rv = line.rv;
            match line.o.map(|o| o.get()).filter(|o| *o != "null") {
                Some(raw) => {
                    let o = Arc::new(Obj::new(raw.into(), node_of_raw(&k, raw)));
                    let key: Arc<str> = Arc::from(&*k);
                    self.live_bytes += o.raw.len() as u64;
                    let prev = self.objs.insert(key.clone(), o.clone());
                    if let Some(p) = &prev {
                        self.live_bytes -= p.raw.len() as u64;
                    }
                    index_pod(&mut self.pods_by_node, &key, prev.as_ref().and_then(|p| p.node.as_deref()), o.node.as_deref());
                    let kind = if prev.is_some() { Kind::Modified } else { Kind::Added };
                    self.record(kind, key, o, prev);
                }
                None => {
                    // A deletion: the event carries the object as it was, at this version.
                    let Some((key, old)) = self.objs.remove_entry(&*k) else { continue };
                    self.live_bytes -= old.raw.len() as u64;
                    index_pod(&mut self.pods_by_node, &key, old.node.as_deref(), None);
                    let mut v = old.value();
                    v["metadata"]["resourceVersion"] = Value::String(self.rv.to_string());
                    let o = Arc::new(Obj::new(v.to_string().into(), old.node.clone()));
                    self.record(Kind::Deleted, key, o, Some(old));
                }
            }
        }
        Ok(self.rv)
    }

    /// The replicated log applied up to `index`: a marker in this store's log, read back on start.
    pub fn mark_applied(&mut self, index: u64) {
        if index > self.raft_applied {
            self.raft_applied = index;
            self.pending.push(Entry::Applied(index));
        }
    }

    /// Every object at the current version, with the applied index: a snapshot to send to a
    /// server that is too far behind (the same lines as a snap.N file).
    pub fn snapshot_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.live_bytes as usize + self.objs.len() * 64);
        for (k, o) in &self.objs {
            line_to_vec(&mut out, self.rv, k, Some(&o.raw));
        }
        let _ = raft_line(&mut out, self.raft_applied);
        let _ = writeln!(out, "{{\"end\":{}}}", self.rv);
        out
    }

    /// The last version on disk.
    pub fn durable(&self) -> u64 {
        self.on_disk.load(Ordering::Acquire)
    }

    /// The events after `rv` that are on disk; `None` if the oldest kept is already past it.
    #[cfg(test)]
    pub fn since(&self, rv: u64) -> Option<impl Iterator<Item = &Event>> {
        self.since_until(rv, self.durable())
    }

    /// The events in `(rv, durable]`; `None` if the oldest kept is already past `rv`.
    pub fn since_until(&self, rv: u64, durable: u64) -> Option<impl Iterator<Item = &Event>> {
        let first = self.events.front().map_or(self.rv + 1, |e| e.rv);
        if rv + 1 < first && rv < durable {
            return None;
        }
        let skip = (rv + 1).saturating_sub(first) as usize;
        Some(self.events.iter().skip(skip).take_while(move |e| e.rv <= durable))
    }

    /// What there is to write, for the committer; `spare`, an empty list, takes its place.
    fn hand_over(&mut self, spare: &mut Vec<Entry>) -> Batch {
        Batch { entries: std::mem::replace(&mut self.pending, std::mem::take(spare)), gone: std::mem::take(&mut self.gone), rv: self.rv }
    }

    /// Tells the committer there is something to write.
    pub fn kick(&self, st: &Store) {
        if !self.pending.is_empty() {
            st.wake_committer();
        }
    }
}

impl Store {
    /// Makes every batch go through `f` before it is written (once).
    pub fn set_replicate(&self, f: Replicate) {
        let _ = self.replicate.set(f);
    }

    /// Replaces the whole state with a snapshot of another server's (`snapshot_bytes`): written
    /// as this store's snapshot and synced, then taken in; watchers start over (their history is
    /// gone: they get 410 Gone and list again). The committer's next log starts after it.
    pub fn restore(&self, bytes: &[u8]) -> Result<u64, String> {
        let mut objs = BTreeMap::new();
        let mut raft = 0;
        let tmp = self.dir.join("restore.tmp");
        fs::write(&tmp, bytes).map_err(|e| e.to_string())?;
        let rv = read_snap(&tmp, &mut objs, &mut raft)?;
        let snap = self.dir.join(format!("snap.{rv}"));
        File::open(&tmp).and_then(|f| f.sync_all()).map_err(|e| e.to_string())?;
        fs::rename(&tmp, &snap).map_err(|e| e.to_string())?;
        sync_dir(&self.dir);
        let mut g = self.write_lock();
        let (pods_by_node, prefix_counts, live_bytes) = build_indices(&g.counts, &g.podsec_ns, &objs);
        g.live_bytes = live_bytes;
        g.pods_by_node = pods_by_node;
        g.prefix_counts = prefix_counts;
        g.objs = objs;
        g.events.clear();
        g.event_meta.clear();
        g.event_bytes = 0;
        g.uncooled_bytes = 0;
        g.restores += 1;
        g.pending.clear();
        g.rv = rv;
        self.on_disk.store(rv, Ordering::SeqCst);
        g.raft_applied = raft;
        g.rotate = Some(rv);
        drop(g);
        for (n, p) in numbered(&self.dir, "snap.").into_iter().chain(numbered(&self.dir, "log.")) {
            if n < rv {
                let _ = fs::remove_file(p);
            }
        }
        self.on_disk(rv);
        self.watchers.notify_all(rv);
        self.wake_committer();
        info!("store: restored from a snapshot at version {rv} ({} kB), raft applied up to {raft}; watchers start over", bytes.len() / 1024);
        Ok(rv)
    }

    /// Takes the lock, runs `f`, wakes the committer and waits until what `f` wrote is on disk.
    pub fn write<T>(&self, f: impl FnOnce(&mut Inner) -> T) -> Result<T, String> {
        let t0 = std::time::Instant::now();
        let mut g = self.write_lock();
        let t1 = std::time::Instant::now();
        let before = g.rv;
        let out = f(&mut g);
        let rv = g.rv;
        let pending = !g.pending.is_empty();
        drop(g);
        if pending {
            self.wake_committer();
        }
        let t2 = std::time::Instant::now();
        if rv != before {
            if let Err(e) = self.sync(rv) {
                debug!("store: version {rv} not on disk: {e}");
                return Err(e);
            }
        }
        if STATS.on.load(std::sync::atomic::Ordering::Relaxed) {
            STATS.add(t1 - t0, t2 - t1, t2.elapsed());
        }
        Ok(out)
    }

    /// Like `write`, without waiting for the disk: for controllers, whose writes watchers see once durable.
    pub fn write_async<T>(&self, f: impl FnOnce(&mut Inner) -> T) -> T {
        let mut g = self.write_lock();
        let out = f(&mut g);
        let pending = !g.pending.is_empty();
        drop(g);
        if pending {
            self.wake_committer();
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn tmp() -> PathBuf {
        let d = std::env::temp_dir().join(format!("kib-store-{}", crate::util::hex(&crate::util::random(6))));
        fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn a_status_is_put_in_place_as_the_whole_object_would_be() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        // What looks like a status or a version elsewhere, in names and in texts, is not it.
        let pod = json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p", "namespace": "ns", "labels": {"status": "no", "resourceVersion": "7"},
            "annotations": {"last": "{\"metadata\":{\"resourceVersion\":\"3\"},\"status\":{\"phase\":\"é\u{1}\"}}"}, "ownerReferences": [{"resourceVersion": "8"}]},
            "spec": {"nodeName": "n1", "status": {"phase": "no"}, "containers": [{"name": "c", "resourceVersion": 1.5}]},
            "status": {"phase": "Pending", "conditions": [{"type": "Ready", "status": "False"}]}});
        let kinds = [("pods/ns/p", pod.clone()), ("volumes/v", json!({"metadata": {"name": "v"}, "status": null, "type": "after it"}))];
        for (key, obj) in kinds {
            st.write(|g| g.put(key, obj.clone())).unwrap();
            for status in [json!({"phase": "Running", "podIP": "10.0.0.1"}), json!({}), json!({"message": "\"status\":{", "n": 1e30})] {
                let cur = st.get(key).unwrap();
                let at = cur.places().unwrap();
                assert_eq!(cur.status_at(&at), cur.value()["status"]);
                let mut whole = cur.value();
                whole["status"] = status.clone();
                let stored = st.write(|g| g.put_ready(key, cur.with_status(&at, &status)).0).unwrap();
                whole["metadata"]["resourceVersion"] = json!(st.lock().rv.to_string());
                assert_eq!(&*stored.raw, whole.to_string());
                assert_eq!(stored.node, node_of(key, &whole));
            }
        }
        // Lacking one or the other, nothing is said of where it is.
        for raw in [r#"{"metadata":{"resourceVersion":"1"}}"#, r#"{"metadata":{},"status":{}}"#, r#"{"status":{}}"#, "null"] {
            assert!(Obj::new(raw.into(), None).places().is_none(), "{raw}");
        }
        drop(st);
        let _ = fs::remove_dir_all(&d);
    }

    /// What was written to a log: its lines without those that begin a batch, nor the room ahead.
    fn written(log: &Path) -> String {
        let text = fs::read_to_string(log).unwrap();
        text.trim_end_matches('\0').split_inclusive('\n').filter(|l| !l.starts_with("{\"at\":")).collect()
    }

    /// Every way a crash may leave the last batch, written over zeros: any of its pages there or
    /// not. What came before is always read, and nothing of the batch out of its order.
    #[test]
    fn a_batch_cut_by_a_crash_is_told_from_damage() {
        let d = tmp();
        let path = d.join("log.0");
        let mut log = Log::open(&path, LogSync::Fsync).unwrap();
        let batch = |from: u64, n: u64, size: usize| {
            let mut b = Vec::new();
            for rv in from..from + n {
                line(&mut b, rv, &format!("configmaps/default/c{rv}"), Some(&format!("{{\"d\":\"{}\"}}", "x".repeat(size)))).unwrap();
            }
            b
        };
        for (from, n) in [(1, 3), (4, 1), (5, 4)] {
            log.put(&batch(from, n, 700), true).unwrap();
        }
        let before = log.len as usize;
        let old = fs::read(&path).unwrap();
        assert_eq!((old.len() as u64, log.room), (AHEAD, AHEAD));
        assert!(old[before..].iter().all(|b| *b == 0), "room ahead");
        log.put(&batch(9, 12, 2000), true).unwrap();
        let end = log.len as usize;
        let new = fs::read(&path).unwrap();
        let read = |text: &[u8], last: bool| {
            fs::write(&path, text).unwrap();
            let mut objs = BTreeMap::new();
            replay(&path, 0, &mut objs, last, &mut 0).map(|(rv, good)| (rv, good, objs.len() as u64))
        };
        assert_eq!(read(&new, true).unwrap(), (20, end as u64, 20));
        let pages: Vec<usize> = (before / 4096..=(end - 1) / 4096).collect();
        assert!(pages.len() > 6);
        for there in 0..1u32 << pages.len() {
            let mut text = old.clone();
            for (_, p) in pages.iter().enumerate().filter(|(i, _)| there >> i & 1 == 1) {
                text[p * 4096..(p + 1) * 4096].copy_from_slice(&new[p * 4096..(p + 1) * 4096]);
            }
            let (rv, good, n) = read(&text, true).unwrap();
            assert!(rv >= 8 && n == rv && good as usize >= before && text[..good as usize] == new[..good as usize], "{there:b}: {rv} {good}");
        }
        // The same of a batch that another followed: it was acknowledged, so its loss is damage.
        log.put(&batch(21, 1, 10), true).unwrap();
        let after = {
            let mut t = new.clone();
            t[end..log.len as usize].copy_from_slice(&[start_line(end as u64, end as u64).as_bytes(), &batch(21, 1, 10)].concat());
            t
        };
        assert_eq!(read(&after, true).unwrap().0, 21);
        for p in &pages[..pages.len() - 1] {
            let mut text = after.clone();
            text[p * 4096..(p + 1) * 4096].copy_from_slice(&old[p * 4096..(p + 1) * 4096]);
            assert!(read(&text, true).unwrap_err().to_string().contains("damaged line"), "page {p}");
        }
        // Nor is anything lost from a log that another followed.
        assert!(read(&after, false).is_err());
        // A start that is not at its place is no start: what it begins is not read.
        let mut text = [start_line(0, 0).as_bytes(), start_line(7, 7).as_bytes()].concat();
        text.extend(batch(1, 1, 5));
        assert_eq!(read(&text, true).unwrap(), (0, start_line(0, 0).len() as u64, 0));
        text.extend_from_slice(start_line(text.len() as u64, text.len() as u64).as_bytes());
        assert!(read(&text, true).is_err());
        fs::remove_dir_all(&d).unwrap();
    }

    /// The same of a log synced from time to time: a crash takes any page of the batches since,
    /// never one of what was synced.
    #[test]
    fn batches_not_on_disk_yet_are_told_from_damage() {
        let d = tmp();
        let path = d.join("log.0");
        let mut log = Log::open(&path, LogSync::Buffered).unwrap();
        let put = |log: &mut Log, rv: u64, sync: bool| {
            let mut b = Vec::new();
            line(&mut b, rv, &format!("configmaps/default/c{rv}"), Some(&format!("{{\"d\":\"{}\"}}", "x".repeat(3000)))).unwrap();
            log.put(&b, sync).unwrap();
        };
        (1..=3).for_each(|rv| put(&mut log, rv, false));
        log.sync().unwrap();
        let (synced, old) = (log.len as usize, fs::read(&path).unwrap());
        (4..=11).for_each(|rv| put(&mut log, rv, false));
        let (end, new) = (log.len as usize, fs::read(&path).unwrap());
        let read = |text: &[u8]| {
            fs::write(d.join("read"), text).unwrap();
            let mut objs = BTreeMap::new();
            replay(&d.join("read"), 0, &mut objs, true, &mut 0).map(|(rv, good)| (rv, good as usize, objs.len() as u64))
        };
        assert_eq!(read(&new).unwrap(), (11, end, 11));
        let pages: Vec<usize> = (synced / 4096..=(end - 1) / 4096).collect();
        assert!(pages.len() > 6);
        for there in 0..1u32 << pages.len() {
            let mut text = old.clone();
            for (_, p) in pages.iter().enumerate().filter(|(i, _)| there >> i & 1 == 1) {
                text[p * 4096..(p + 1) * 4096].copy_from_slice(&new[p * 4096..(p + 1) * 4096]);
            }
            let (rv, good, n) = read(&text).unwrap();
            assert!(rv >= 3 && n == rv && good >= synced && text[..good] == new[..good], "{there:b}: {rv} {good}");
        }
        // What was synced is damage where a batch after it can be read.
        for p in 0..synced / 4096 {
            let mut text = new.clone();
            text[p * 4096..(p + 1) * 4096].fill(0);
            assert!(read(&text).unwrap_err().to_string().contains("damaged line"), "page {p}");
        }
        // Once synced again, so is the rest.
        log.sync().unwrap();
        put(&mut log, 12, false);
        let last = fs::read(&path).unwrap();
        assert_eq!(read(&last).unwrap().0, 12);
        for p in 0..end / 4096 {
            let mut text = last.clone();
            text[p * 4096..(p + 1) * 4096].fill(0);
            assert!(read(&text).is_err(), "page {p}");
        }
        fs::remove_dir_all(&d).unwrap();
    }

    /// The room is made a step at a time, a failed batch is cut off, and a log ends at its last batch.
    #[test]
    fn the_log_keeps_room_ahead_until_its_end() {
        let d = tmp();
        let path = d.join("log.0");
        let size = || fs::metadata(&path).unwrap().len();
        let mut log = Log::open(&path, LogSync::Fsync).unwrap();
        assert_eq!((log.len, size()), (start_line(0, 0).len() as u64, AHEAD));
        log.put(&vec![b'a'; AHEAD as usize], true).unwrap();
        assert_eq!((size(), log.room), (2 * AHEAD, 2 * AHEAD));
        log.cut().unwrap();
        assert_eq!((size(), log.room), (log.len, log.len));
        log.put(b"b\n", true).unwrap();
        assert_eq!(size(), 2 * AHEAD);
        let len = log.len;
        log.finish().unwrap();
        assert_eq!(size(), len);
        // Never synced: each is added at the end.
        let mut log = Log::open(&d.join("log.1"), LogSync::None).unwrap();
        log.put(b"a\n", false).unwrap();
        log.put(b"b\n", true).unwrap();
        assert_eq!(fs::read(d.join("log.1")).unwrap(), b"a\nb\n");
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn damage_is_refused_and_a_cut_tail_cut_off() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        st.write(|g| {
            for i in 0..20 {
                g.put(&format!("configmaps/default/c{i}"), json!({"metadata": {"name": format!("c{i}")}, "data": {"c": "x"}}));
            }
            // A key needing escapes survives too.
            g.put("events/default/a\"b", json!({"metadata": {"name": "a\"b"}}));
        }).unwrap();
        drop(st);
        // Reopened: a snapshot of everything; a byte of it changed refuses the start.
        let st = Store::open(&d, None).unwrap();
        assert_eq!(st.lock().len(), 21);
        drop(st);
        let (_, snap) = numbered(&d, "snap.").pop().unwrap();
        let mut b = fs::read(&snap).unwrap();
        let i = b.windows(3).position(|w| w == b"c10").unwrap();
        b[i + 1] = b'9';
        fs::write(&snap, &b).unwrap();
        let err = Store::open(&d, None).err().unwrap().to_string();
        assert!(err.contains("does not match") && err.contains("does not start from less"), "{err}");
        // Put back, then a log whose last line is cut short: dropped, and cut off the file.
        b[i + 1] = b'1';
        fs::write(&snap, &b).unwrap();
        let rv: u64 = snap.extension().map_or(0, |_| 0) + snap.file_name().unwrap().to_string_lossy().trim_start_matches("snap.").parse::<u64>().unwrap();
        let log = d.join(format!("log.{rv}"));
        let mut text = Vec::new();
        line(&mut text, rv + 1, "configmaps/default/new", Some(r#"{"metadata":{"name":"new"}}"#)).unwrap();
        text.extend_from_slice(br#"{"rv":99,"k":"configmaps/default/torn","o":{"meta"#);
        fs::write(&log, &text).unwrap();
        let st = Store::open(&d, None).unwrap();
        assert!(st.get("configmaps/default/new").is_some() && st.get("configmaps/default/torn").is_none());
        assert_eq!(st.lock().len(), 22);
        drop(st);
        // Damage in the middle of a log is refused.
        let (_, snap) = numbered(&d, "snap.").pop().unwrap();
        let rv: u64 = snap.file_name().unwrap().to_string_lossy().trim_start_matches("snap.").parse().unwrap();
        let mut text = b"{\"rv\":1,garbage\n".to_vec();
        line(&mut text, rv + 1, "configmaps/default/z", Some("{}")).unwrap();
        fs::write(d.join(format!("log.{rv}")), &text).unwrap();
        assert!(Store::open(&d, None).err().unwrap().to_string().contains("damaged line"));
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn a_snapshot_with_its_applied_index_restores_another_store() {
        let (a, b) = (tmp(), tmp());
        let one = Store::open(&a, None).unwrap();
        one.write(|g| {
            for i in 0..5 {
                g.put(&format!("configmaps/default/c{i}"), json!({"metadata": {"name": format!("c{i}")}}));
            }
            g.mark_applied(42);
        }).unwrap();
        let bytes = one.lock().snapshot_bytes();
        let two = Store::open(&b, None).unwrap();
        two.write(|g| g.put("configmaps/default/old", json!({"metadata": {"name": "old"}}))).unwrap();
        assert_eq!(two.restore(&bytes).unwrap(), 5);
        {
            let g = two.lock();
            assert_eq!((g.len(), g.raft_applied, g.rv), (5, 42, 5));
            assert!(g.get("configmaps/default/old").is_none());
        }
        // Written after it, and all of it there again on reopening.
        two.write(|g| {
            g.put("configmaps/default/new", json!({"metadata": {"name": "new"}}));
            g.mark_applied(43);
        }).unwrap();
        drop((one, two));
        let again = Store::open(&b, None).unwrap();
        let g = again.lock();
        assert_eq!((g.len(), g.raft_applied, g.rv), (6, 43, 6));
        drop(g);
        let _ = (fs::remove_dir_all(&a), fs::remove_dir_all(&b));
    }

    #[test]
    fn a_replicated_batch_is_applied_as_written() {
        let (a, b) = (tmp(), tmp());
        let leader = Store::open(&a, None).unwrap();
        let follower = Store::open(&b, None).unwrap();
        leader.write(|g| {
            g.put("configmaps/default/x", json!({"metadata": {"name": "x"}, "data": {"k": "1"}}));
            g.put("pods/default/p", json!({"metadata": {"name": "p"}, "spec": {"nodeName": "n1"}}));
            g.del("configmaps/default/x");
        }).unwrap();
        drop(leader);
        let batch = written(&a.join("log.0")).into_bytes();
        let rv = follower.write(|g| g.apply_replicated(&batch)).unwrap().unwrap();
        assert_eq!(rv, 3);
        assert_eq!(written(&b.join("log.0")).into_bytes(), batch, "the follower's log is the leader's");
        let g = follower.lock();
        assert!(g.get("configmaps/default/x").is_none());
        assert_eq!(g.get("pods/default/p").unwrap().node.as_deref(), Some("n1"));
        let kinds: Vec<(u64, Kind)> = g.since(0).unwrap().map(|e| (e.rv, e.kind)).collect();
        assert_eq!(kinds, vec![(1, Kind::Added), (2, Kind::Added), (3, Kind::Deleted)]);
        drop(g);
        // Again: nothing applied twice.
        assert_eq!(follower.write(|g| g.apply_replicated(&batch)).unwrap().unwrap(), 3);
        let _ = (fs::remove_dir_all(&a), fs::remove_dir_all(&b));
    }

    #[test]
    fn writes_survive_reopening_and_compaction() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        st.write(|g| {
            g.put("pods/default/a", json!({"metadata": {"name": "a"}, "spec": {"nodeName": "n1"}}));
            g.put("pods/default/b", json!({"metadata": {"name": "b"}}));
            g.del("pods/default/b");
        }).unwrap();
        assert_eq!(st.lock().durable(), 3);
        assert_eq!(st.get("pods/default/a").unwrap().node.as_deref(), Some("n1"));
        drop(st);
        let st = Store::open(&d, None).unwrap();
        let g = st.lock();
        assert_eq!((g.rv, g.len()), (3, 1));
        assert_eq!(g.value("pods/default/a").unwrap()["metadata"]["resourceVersion"], "1");
        assert_eq!(g.get("pods/default/a").unwrap().node.as_deref(), Some("n1"));
        drop(g);
        assert_eq!(numbered(&d, "snap.").len(), 1);
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn the_version_takes_its_place_in_the_text_the_log_and_the_snapshot() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        let (a, b) = st.write(|g| {
            let a = g.put("configmaps/default/a", json!({"data": {"resourceVersion": "x"}, "metadata": {"name": "a", "resourceVersion": "old"}})).0;
            let b = g.put_ready("pods/default/p", ready("pods/default/p", json!({"metadata": {"name": "p"}, "spec": {"nodeName": "n1"}}))).0;
            g.del("pods/default/p");
            (a, b)
        }).unwrap();
        let cm = r#"{"data":{"resourceVersion":"x"},"metadata":{"name":"a","resourceVersion":"1"}}"#;
        let pod = r#"{"metadata":{"name":"p","resourceVersion":"2"},"spec":{"nodeName":"n1"}}"#;
        assert_eq!((&*a.raw, &*b.raw, b.node.as_deref()), (cm, pod, Some("n1")));
        let l = |rv: u64, k: &str, o: Option<&str>| {
            let body = format!("{{\"rv\":{rv},\"k\":\"{k}\",\"o\":{}", o.unwrap_or("null"));
            format!("{body},\"c\":\"{:016x}\"}}\n", crate::util::fnv(body.as_bytes()))
        };
        let log = format!("{}{}{}", l(1, "configmaps/default/a", Some(cm)), l(2, "pods/default/p", Some(pod)), l(3, "pods/default/p", None));
        assert_eq!(written(&d.join("log.0")), log);
        // A second batch, into the buffer the first one left.
        st.write(|g| g.put("pods/default/q", json!({"metadata": {}}))).unwrap();
        assert_eq!(written(&d.join("log.0")), format!("{log}{}", l(4, "pods/default/q", Some(r#"{"metadata":{"resourceVersion":"4"}}"#))));
        st.write(|g| g.del("pods/default/q")).unwrap();
        drop(st);
        Store::open(&d, None).unwrap();
        assert_eq!(fs::read_to_string(d.join("snap.5")).unwrap(), format!("{}{{\"end\":5}}\n", l(5, "configmaps/default/a", Some(cm))));
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn an_object_parsed_is_stored_and_removed_without_parsing_it_again() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        st.write(|g| {
            let (v, rv) = g.put_back("pods/default/r", json!({"metadata": {"name": "r", "resourceVersion": "old"}, "spec": {"nodeName": "n1", "n": [1, -2, 1.5, 1e30, 2.0]}}));
            assert_eq!((Some(&v), rv, g.get("pods/default/r").unwrap().node.as_deref()), (g.value("pods/default/r").as_ref(), g.rv, Some("n1")));
            assert_eq!(g.del_parsed("pods/default/nope", json!({"a": 1})), Err(json!({"a": 1})));
            let mut last = v.clone();
            last["metadata"]["resourceVersion"] = json!("2");
            assert_eq!(g.del_parsed("pods/default/r", v), Ok((last.clone(), 2)));
            assert!(!g.contains("pods/default/r") && g.del("pods/default/r").is_none());
            let e = g.events.back().unwrap();
            assert_eq!((e.kind, e.obj().value(), e.obj().node.as_deref(), e.prev().map(|p| p.value()["metadata"]["resourceVersion"].clone())), (Kind::Deleted, last, Some("n1"), Some(json!("1"))));
        }).unwrap();
        fs::remove_dir_all(&d).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_batch_the_disk_refuses_is_written_again_whole_and_in_order() {
        use std::os::fd::AsRawFd;
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        let put = |k: &str| st.write_async(|g| g.put(&format!("pods/default/{k}"), json!({"metadata": {"name": k}})).1);
        st.sync(put("a")).unwrap();
        let log = numbered(&d, "log.").pop().unwrap().1;
        let fd: i32 = fs::read_dir("/proc/self/fd").unwrap().flatten().find(|f| fs::read_link(f.path()).is_ok_and(|p| p == log)).unwrap()
            .file_name().to_str().unwrap().parse().unwrap();
        // The log's descriptor, for a while, is one that cannot be written to.
        let (closed, open) = (File::open(&log).unwrap(), unsafe { libc::dup(fd) });
        assert!(open >= 0 && unsafe { libc::dup2(closed.as_raw_fd(), fd) } == fd);
        let b = put("b");
        while st.lock().failed.is_none() {
            std::thread::sleep(Duration::from_millis(5));
        }
        let c = st.write_async(|g| {
            g.del("pods/default/a");
            g.put("pods/default/c", json!({"metadata": {"name": "c"}})).1
        });
        assert!(st.lock().durable() < b && st.lock().since(0).unwrap().count() == 1);
        assert_eq!(unsafe { (libc::dup2(open, fd), libc::close(open)) }, (fd, 0));
        st.sync(c).unwrap();
        while st.lock().failed.is_some() {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(st.lock().durable(), c);
        let mut objs = BTreeMap::new();
        assert_eq!(replay(&log, 0, &mut objs, true, &mut 0).unwrap().0, c);
        assert_eq!(objs.keys().map(|k| &**k).collect::<Vec<_>>(), ["pods/default/b", "pods/default/c"]);
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn what_requests_look_for_is_counted_beside_the_lock() {
        let (d, e) = (tmp(), tmp());
        let st = Store::open(&d, None).unwrap();
        let (quota, range) = ("resourcequotas/default/q", "limitranges/default/l");
        let _held = st.lock(); // not waited for
        assert!(!st.any("resourcequotas") && !st.any("limitranges") && st.any("pods"));
        drop(_held);
        for n in 0..3 {
            st.write(|g| drop(g.put(quota, json!({"n": n})))).unwrap();
        }
        assert!(st.any("resourcequotas") && !st.any("limitranges"));
        // As another server has it: from its log, then from its snapshot.
        let other = Store::open(&e, None).unwrap();
        let mut batch = Vec::new();
        write_lines(&mut batch, &[Entry::Object(1, range.into(), Some(Arc::new(Obj::new("{}".into(), None))))]);
        other.write(|g| g.apply_replicated(&batch)).unwrap().unwrap();
        assert!(other.any("limitranges") && !other.any("resourcequotas"));
        let snapshot = st.lock().snapshot_bytes();
        other.restore(&snapshot).unwrap();
        assert!(!other.any("limitranges") && other.any("resourcequotas"));
        batch.clear();
        write_lines(&mut batch, &[Entry::Object(9, quota.into(), None)]);
        other.write(|g| g.apply_replicated(&batch)).unwrap().unwrap();
        st.write(|g| drop(g.del(quota))).unwrap();
        assert!(!other.any("resourcequotas") && !st.any("resourcequotas"));
        fs::remove_dir_all(&d).unwrap();
        fs::remove_dir_all(&e).unwrap();
    }

    #[test]
    fn who_follows_the_events_misses_none_while_others_write() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        let writers: Vec<_> = (0..4).map(|w| {
            let st = st.clone();
            std::thread::spawn(move || (0..250).for_each(|i| drop(st.write(|g| g.put(&format!("pods/default/p{w}-{i}"), json!({}))).unwrap())))
        }).collect();
        // As a watch does: what is on disk, then on from there.
        let sub = st.subscribe("");
        let (mut cur, mut seen) = (0, 0);
        while cur < 1000 {
            let seq = sub.seq();
            let g = st.lock();
            let durable = g.durable();
            if durable <= cur {
                drop(g);
                assert!(sub.wait_timeout(seq, Duration::from_secs(5)), "{cur} seen, not told of more");
                continue;
            }
            for e in g.since_until(cur, durable).unwrap() {
                std::thread::yield_now();
                (cur, seen) = (e.rv, seen + 1);
            }
            cur = cur.max(durable);
        }
        writers.into_iter().for_each(|w| w.join().unwrap());
        assert_eq!((cur, seen), (1000, 1000));
        fs::remove_dir_all(&d).unwrap();
    }

    /// A burst of large objects empties the ring within a few thousand events: a watch of something
    /// else, asleep meanwhile, then gets the next event of its own, and is not told to list again.
    #[test]
    fn a_watch_at_rest_outlives_a_burst_of_large_writes() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        st.write(|g| g.put("pods/default/first", json!({}))).unwrap();
        let mut cur = st.lock().durable();
        // A write is answered before the watches are told of it: this one is not what wakes ours.
        while st.notified_rv() < cur {
            std::thread::yield_now();
        }
        let sub = st.subscribe("pods/");
        let begun = cur;
        let st2 = st.clone();
        let watch = std::thread::spawn(move || loop {
            // As `api::watch` does, but for its look every few seconds, which a burst is shorter than.
            let seq = sub.seq();
            let safe = st2.notified_rv();
            if sub.seq() == seq {
                cur = cur.max(safe);
            }
            if sub.wait_timeout(seq, Duration::from_secs(60)) {
                let g = st2.lock();
                let oldest = g.events.front().unwrap().rv;
                return (oldest, g.since_until(cur, g.durable()).map(|e| e.filter(|e| e.key.starts_with("pods/")).count()));
            }
        });
        let big = "x".repeat(34 << 10);
        for _ in 0..52 {
            st.write(|g| (0..50).for_each(|_| drop(g.put("configmaps/default/big", json!({"data": {"k": big}}))))).unwrap();
            std::thread::sleep(Duration::from_millis(5));
        }
        st.write(|g| g.put("pods/default/second", json!({}))).unwrap();
        let (oldest, got) = watch.join().unwrap();
        assert!(oldest > begun + 1000, "the ring let go of what the watch began at, twice over its half: {oldest}");
        assert_eq!(got, Some(1), "the event of the watch, which was not told to list again");
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn watches_at_rest_are_woken_before_the_ring_passes_them() {
        // Large events: the ring holds the least it may. Small ones: no need to wait for half of it.
        assert_eq!(next_idle_wake(1, 1_001), 501);
        assert_eq!(next_idle_wake(1, 100_000), 4_097);
        // The writers are a whole ring ahead of the log: at once again.
        assert_eq!(next_idle_wake(5_000, 4_000), 5_000);
    }

    #[test]
    fn prefix_watches_only_wake_for_matching_changes_and_restores() {
        let (d, e) = (tmp(), tmp());
        let st = Store::open(&d, None).unwrap();
        let all = st.subscribe("");
        let pods = st.subscribe("pods/");
        let pods_def = st.subscribe("pods/default/");
        let pods_other = st.subscribe("pods/other/");
        let cms = st.subscribe("configmaps/f/");
        let (s_all, s_pods, s_def, s_other, s_cms) = (all.seq(), pods.seq(), pods_def.seq(), pods_other.seq(), cms.seq());
        st.write(|g| g.put("pods/default/p1", json!({}))).unwrap();
        assert!(all.wait_timeout(s_all, Duration::from_secs(2)));
        assert!(pods.wait_timeout(s_pods, Duration::from_secs(2)));
        assert!(pods_def.wait_timeout(s_def, Duration::from_secs(2)));
        // Unrelated namespace and unrelated resource are not woken.
        assert!(!pods_other.wait_timeout(s_other, Duration::from_millis(50)));
        assert!(!cms.wait_timeout(s_cms, Duration::from_millis(50)));
        // A cluster-scoped resource wakes its resource channel and the global one, not others.
        let nodes = st.subscribe("nodes/");
        let s_nodes = nodes.seq();
        let s_all2 = all.seq();
        let s_def2 = pods_def.seq();
        st.write(|g| g.put("nodes//n1", json!({}))).unwrap();
        assert!(nodes.wait_timeout(s_nodes, Duration::from_secs(2)));
        assert!(all.wait_timeout(s_all2, Duration::from_secs(2)));
        assert!(!pods_def.wait_timeout(s_def2, Duration::from_millis(50)));
        // A restore wakes every channel, regardless of prefix.
        let other = Store::open(&e, None).unwrap();
        other.write(|g| g.put("secrets/default/s", json!({}))).unwrap();
        let snap = other.lock().snapshot_bytes();
        let s_cms2 = cms.seq();
        let s_other2 = pods_other.seq();
        st.restore(&snap).unwrap();
        assert!(cms.wait_timeout(s_cms2, Duration::from_secs(2)));
        assert!(pods_other.wait_timeout(s_other2, Duration::from_secs(2)));
        fs::remove_dir_all(&d).unwrap();
        fs::remove_dir_all(&e).unwrap();
    }

    #[test]
    fn pods_by_node_tracks_puts_moves_deletes_and_restores() {
        let (d, e) = (tmp(), tmp());
        let st = Store::open(&d, None).unwrap();
        let pod = |node: Option<&str>| match node {
            Some(n) => json!({"spec": {"nodeName": n}}),
            None => json!({"spec": {}}),
        };
        st.write(|g| {
            g.put("pods/a/p1", pod(Some("n1")));
            g.put("pods/a/p2", pod(Some("n2")));
            g.put("pods/b/p3", pod(Some("n1")));
            g.put("pods/a/p0", pod(None));
        }).unwrap();
        let on = |st: &Store, node: &str, prefix: &str, after: &str| -> Vec<String> {
            st.lock().pods_on_node(node, prefix, after).map(|(k, _)| k.to_string()).collect()
        };
        assert_eq!(on(&st, "n1", "pods/", ""), ["pods/a/p1", "pods/b/p3"]);
        assert_eq!(on(&st, "n1", "pods/a/", ""), ["pods/a/p1"]);
        assert_eq!(on(&st, "n1", "pods/", "pods/a/p1"), ["pods/b/p3"]);
        assert_eq!(on(&st, "n2", "pods/", ""), ["pods/a/p2"]);
        // Move p1 from n1 to n2, bind p0 to n1, delete p3.
        st.write(|g| {
            g.put("pods/a/p1", pod(Some("n2")));
            g.put("pods/a/p0", pod(Some("n1")));
            g.del("pods/b/p3");
        }).unwrap();
        assert_eq!(on(&st, "n1", "pods/", ""), ["pods/a/p0"]);
        assert_eq!(on(&st, "n2", "pods/", ""), ["pods/a/p1", "pods/a/p2"]);
        // Restore into another store rebuilds the index.
        let snap = st.lock().snapshot_bytes();
        let other = Store::open(&e, None).unwrap();
        other.restore(&snap).unwrap();
        assert_eq!(on(&other, "n1", "pods/", ""), ["pods/a/p0"]);
        assert_eq!(on(&other, "n2", "pods/", ""), ["pods/a/p1", "pods/a/p2"]);
        fs::remove_dir_all(&d).unwrap();
        fs::remove_dir_all(&e).unwrap();
    }

    #[test]
    fn fast_node_of_raw_matches_serde_on_edge_cases() {
        let cases = [
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p1"}, "spec": {"nodeName": "node-a"}}),
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p2"}, "spec": {"containers": []}}),
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p3", "annotations": {"nodeName": "fake"}}, "spec": {"containers": []}}),
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p4"}, "spec": {"nodeSelector": {"nodeName": "fake"}, "containers": []}}),
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p5", "annotations": {"x": "\"spec\":{\"nodeName\":\"fake\"}"}}, "spec": {"containers": []}}),
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p6"}, "spec": {"nodeSelector": {"nodeName": "fake"}, "nodeName": "real-node"}}),
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p7"}, "spec": {"nodeName": ""}}),
            json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p8"}, "spec": {"nodeName": "esc\\\"node"}}),
        ];
        for v in cases {
            let raw = v.to_string();
            let expected = serde_json::from_str::<NodeOf>(&raw).ok().and_then(|n| n.spec).and_then(|s| s.node_name).filter(|n| !n.is_empty()).map(Into::into);
            assert_eq!(node_of_raw("pods/default/p", &raw), expected, "{raw}");
        }
        assert_eq!(node_of_raw("configmaps/default/c", r#"{"spec":{"nodeName":"x"}}"#), None);
    }

    #[test]
    fn events_are_seen_once_durable_and_expire() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        st.write(|g| {
            for i in 0..5 {
                g.put(&format!("pods/default/p{i}"), json!({"metadata": {}}));
            }
        }).unwrap();
        let g = st.lock();
        assert_eq!(g.since(0).unwrap().count(), 5);
        assert_eq!(g.since(3).unwrap().map(|e| e.rv).collect::<Vec<_>>(), vec![4, 5]);
        drop(g);
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn superseded_events_cool_and_inflate_identically() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        let pad = "a".repeat(512);
        let (v1, v2, v3) = st.write(|g| {
            let (o1, _) = g.put("pods/default/p", json!({"metadata": {"name": "p", "labels": {"app": "web"}}, "spec": {"nodeName": "n1"}, "data": pad}));
            assert_eq!(o1.label("app"), Some("web"));
            let (o2, _) = g.put("pods/default/p", json!({"metadata": {"name": "p", "labels": {"app": "api"}}, "spec": {"nodeName": "n2"}, "data": pad}));
            let (o3, _) = g.put("pods/default/p", json!({"metadata": {"name": "p", "labels": {"app": "api"}}, "spec": {"nodeName": "n2"}, "status": {"phase": "Running"}, "data": pad}));
            (o1.raw.clone(), o2.raw.clone(), o3.raw.clone())
        }).unwrap();
        let encoded = st.lock().since(0).unwrap().next().unwrap().proto();
        encoded.get_or_init(|| Some(Box::new([1])));
        st.cool_events(Duration::ZERO);
        let g = st.lock();
        let evs: Vec<&Event> = g.since(0).unwrap().collect();
        assert_eq!(evs.len(), 3);
        // What a watch was sent in protobuf is no longer kept, but by who still sends it.
        assert!(evs[0].proto.get().is_none() && Arc::strong_count(&encoded) == 1);
        // Superseded versions are deflated and shared across obj/prev; the current version stays live.
        assert!(matches!(evs[0].obj, Stored::Cold(_)));
        assert!(matches!(evs[1].prev, Some(Stored::Cold(_))));
        assert!(matches!(evs[1].obj, Stored::Cold(_)));
        assert!(matches!(evs[2].prev, Some(Stored::Cold(_))));
        assert!(matches!(evs[2].obj, Stored::Live(_)));
        // The live event entry shares the gathered Arc with `objs`.
        assert!(Arc::ptr_eq(evs[2].obj.live().unwrap(), g.get("pods/default/p").unwrap()));
        assert_eq!(g.uncooled_bytes, 0);
        // Inflating produces byte-identical JSON, node, and labels.
        let r1 = evs[0].obj();
        let r1_prev = evs[1].prev().unwrap();
        let r2 = evs[1].obj();
        let r3 = evs[2].obj();
        assert_eq!((&*r1.raw, r1.node.as_deref(), r1.label("app")), (&*v1, Some("n1"), Some("web")));
        assert_eq!((&*r1_prev.raw, r1_prev.node.as_deref(), r1_prev.label("app")), (&*v1, Some("n1"), Some("web")));
        assert_eq!((&*r2.raw, r2.node.as_deref(), r2.label("app")), (&*v2, Some("n2"), Some("api")));
        assert_eq!((&*r3.raw, r3.node.as_deref(), r3.label("app")), (&*v3, Some("n2"), Some("api")));
        drop(g);
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn an_object_put_elsewhere_in_memory_is_the_same_version() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        st.write(|g| g.put("pods/default/p", json!({"metadata": {"name": "p"}}))).unwrap();
        let read = st.get("pods/default/p").unwrap();
        assert!(st.gather_live());
        let now = st.get("pods/default/p").unwrap();
        // Moved, not changed: a write based on what was read still goes through.
        assert!(!Arc::ptr_eq(&read, &now) && same(&read, &now));
        st.write(|g| g.put("pods/default/p", json!({"metadata": {"name": "p"}}))).unwrap();
        assert!(!same(&read, &st.get("pods/default/p").unwrap()));
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn a_few_writes_do_not_copy_a_large_store() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        let pad = "a".repeat(4096);
        st.write(|g| (0..40).for_each(|i| drop(g.put(&format!("configmaps/default/c{i}"), json!({"data": pad}))))).unwrap();
        let read = st.get("configmaps/default/c0").unwrap();
        let again = |n: usize| {
            st.write(|g| (0..n).for_each(|_| drop(g.put("configmaps/default/c39", json!({"data": pad}))))).unwrap();
            st.cool_events(Duration::ZERO);
        };
        again(5);
        assert!(Arc::ptr_eq(&read, &st.get("configmaps/default/c0").unwrap()), "copied for 5 of 40");
        again(8);
        assert!(!Arc::ptr_eq(&read, &st.get("configmaps/default/c0").unwrap()), "not put together after 13 of 40");
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn gather_live_preserves_concurrent_writes() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        st.write(|g| {
            for i in 0..40 {
                g.put(&format!("configmaps/default/c{i}"), json!({"metadata": {"name": format!("c{i}")}, "data": {"v": "0"}}));
            }
        }).unwrap();
        let st2 = st.clone();
        let writer = std::thread::spawn(move || {
            for round in 1..=20 {
                st2.write_async(|g| {
                    g.put(&format!("configmaps/default/c{}", round % 20), json!({"metadata": {"name": format!("c{}", round % 20)}, "data": {"v": round.to_string()}}));
                    g.del(&format!("configmaps/default/c{}", 20 + (round - 1)));
                    g.put(&format!("configmaps/default/new{round}"), json!({"metadata": {"name": format!("new{round}")}}));
                });
            }
        });
        for _ in 0..10 {
            assert!(st.gather_live());
        }
        writer.join().unwrap();
        assert!(st.gather_live());
        let g = st.lock();
        assert_eq!(g.len(), 40);
        for round in 1..=20 {
            assert_eq!(g.value(&format!("configmaps/default/c{}", round % 20)).unwrap()["data"]["v"], round.to_string());
            assert!(!g.contains(&format!("configmaps/default/c{}", 20 + (round - 1))));
            assert!(g.contains(&format!("configmaps/default/new{round}")));
        }
        drop(g);
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn a_legacy_state_file_is_migrated() {
        let d = tmp();
        let legacy = d.join("state.jsonl");
        fs::write(&legacy, "{\"rv\":4,\"k\":\"namespaces//default\",\"o\":{\"metadata\":{\"name\":\"default\"}}}\n{\"rv\":5,\"k\":\"x\",\"o\"").unwrap();
        let st = Store::open(&d.join("state"), Some(&legacy)).unwrap();
        assert_eq!(st.lock().rv, 4);
        assert!(st.get("namespaces//default").is_some());
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn flat_labels_and_lazy_proto_cache() {
        let empty = Obj::new(r#"{"metadata":{"name":"a"}}"#.into(), None);
        assert!(!empty.has_labels() && empty.label("app").is_none());
        let null = Obj::new(r#"{"metadata":{"labels":null}}"#.into(), None);
        assert!(!null.has_labels());
        let some = Obj::new(r#"{"metadata":{"labels":{"app":"web","tier":"front","escaped":"a\"b"}}}"#.into(), None);
        assert!(some.has_labels());
        assert_eq!((some.label("app"), some.label("tier"), some.label("escaped"), some.label("missing")), (Some("web"), Some("front"), Some("a\"b"), None));
        // As stored: labels among other fields, their names and values of any length and character.
        let long = "é".repeat(200);
        let text = json!({"metadata": {"annotations": {"labels": "x"}, "labels": {"a": "", "app": long, "app\0web": "\0", "é": "z"}, "name": "a"}, "spec": {"metadata": {"labels": {"b": "c"}}}}).to_string();
        let mixed = Obj::new(text.into(), None);
        assert_eq!((mixed.label("a"), mixed.label("app"), mixed.label("app\0web"), mixed.label("é"), mixed.label("b")), (Some(""), Some(&*long), Some("\0"), Some("z"), None));
        let bad = Obj::new(r#"{"metadata":{"labels":{"app":123}}}"#.into(), None);
        assert!(!bad.has_labels());
        let e = Event { rv: 1, kind: Kind::Added, key: Arc::from("pods/default/a"), obj: Stored::Live(Arc::new(some)), prev: None, proto: std::sync::OnceLock::new() };
        assert!(e.proto.get().is_none());
        let p1 = e.proto();
        let p2 = e.proto();
        assert!(Arc::ptr_eq(&p1, &p2));
    }

    #[test]
    fn scan_places_handles_ordering_and_malformed_json() {
        // Status before metadata cannot be spliced safely with version before status -> None.
        assert!(scan_places(r#"{"status":{"phase":"Running"},"metadata":{"resourceVersion":"7"}}"#).is_none());
        // Escaped quotes inside nested strings do not fool the scanner.
        let raw = r#"{"metadata":{"annotations":{"a":"\"status\":{} \"resourceVersion\":\"0\""},"resourceVersion":"42"},"spec":{"status":{"x":1}},"status":{"phase":"Running"}}"#;
        let p = scan_places(raw).unwrap();
        assert_eq!(&raw[p.version], "\"42\"");
        assert_eq!(&raw[p.status], r#"{"phase":"Running"}"#);
        // Malformed empty values or trailing backslash return None without panicking.
        for bad in [
            r#"{"metadata":{"resourceVersion":"1"},"status":}"#,
            r#"{"metadata":{"resourceVersion":"1"},"status":"unterminated\"#,
            r#"{"metadata":{"resourceVersion":},"status":{}}"#,
        ] {
            assert!(scan_places(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn prefix_counts_stay_exact_across_mutations_and_restore() {
        let d = tmp();
        let st = Store::open(&d, None).unwrap();
        st.write(|g| {
            g.put("pods/ns1/a", json!({"metadata": {"name": "a"}}));
            g.put("pods/ns1/b", json!({"metadata": {"name": "b"}}));
            g.put("pods/ns2/c", json!({"metadata": {"name": "c"}}));
            g.put("nodes//n1", json!({"metadata": {"name": "n1"}}));
            // Overwriting an existing key does not double-count.
            g.put("pods/ns1/a", json!({"metadata": {"name": "a", "labels": {"x": "1"}}}));
            assert_eq!(g.prefix_count(""), Some(4));
            assert_eq!(g.prefix_count("pods/"), Some(3));
            assert_eq!(g.prefix_count("pods/ns1/"), Some(2));
            assert_eq!(g.prefix_count("pods/ns2/"), Some(1));
            assert_eq!(g.prefix_count("nodes/"), Some(1));
            assert_eq!(g.prefix_count("nodes//"), Some(1));
            assert_eq!(g.prefix_count("services/"), Some(0));
            assert_eq!(g.prefix_count("pods/ns1/a"), None);
            g.del("pods/ns1/a");
            g.del("pods/ns1/missing");
            assert_eq!(g.prefix_count("pods/"), Some(2));
            assert_eq!(g.prefix_count("pods/ns1/"), Some(1));
        }).unwrap();
        let snap = st.lock().snapshot_bytes();
        st.write(|g| {
            g.put("pods/ns3/d", json!({"metadata": {"name": "d"}}));
            assert_eq!(g.prefix_count("pods/"), Some(3));
            assert_eq!(g.prefix_count("pods/ns3/"), Some(1));
        }).unwrap();
        st.restore(&snap).unwrap();
        let g = st.lock();
        assert_eq!(g.prefix_count("pods/"), Some(2));
        assert_eq!(g.prefix_count("pods/ns1/"), Some(1));
        assert_eq!(g.prefix_count("pods/ns3/"), Some(0));
        drop(g);
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn parallel_log_replay_handles_large_logs_and_damage() {
        let d = tmp();
        let path = d.join("log.0");
        let mut log = Log::open(&path, LogSync::Fsync).unwrap();
        let pad = "x".repeat(400);
        // > 1 MiB of log lines across multiple batches so parallel replay triggers.
        for batch_idx in 0..10u64 {
            let mut b = Vec::new();
            for j in 0..250u64 {
                let rv = batch_idx * 250 + j + 1;
                let k = format!("pods/default/p{}", rv % 1500);
                let raw = format!(r#"{{"metadata":{{"name":"p{}","resourceVersion":"{rv}"}},"spec":{{"nodeName":"n{}","pad":"{pad}"}}}}"#, rv % 1500, rv % 5);
                line(&mut b, rv, &k, Some(&raw)).unwrap();
            }
            if batch_idx == 9 {
                line(&mut b, 2501, "pods/default/p1", None).unwrap();
            }
            log.put(&b, true).unwrap();
        }
        let end = log.len;
        assert!(end > 1 << 20);
        let mut objs = BTreeMap::new();
        let mut raft = 0u64;
        let (rv, good) = replay(&path, 0, &mut objs, true, &mut raft).unwrap();
        assert_eq!((rv, good), (2501, end));
        assert_eq!(objs.len(), 1499);
        assert!(!objs.contains_key("pods/default/p1"));
        assert_eq!(objs["pods/default/p2"].node.as_deref(), Some("n2"));
        // Corrupting a byte inside a payload in the middle of the log must fail with damaged line.
        let mut broken = fs::read(&path).unwrap();
        let half = (end as usize) / 2;
        let rel = broken[half..].windows(8).position(|w| w == b"\"pad\":\"x").unwrap();
        broken[half + rel + 7] = b'!';
        let broken_path = d.join("log.broken");
        fs::write(&broken_path, &broken).unwrap();
        let mut objs2 = BTreeMap::new();
        assert!(replay(&broken_path, 0, &mut objs2, true, &mut 0).unwrap_err().to_string().contains("damaged line"));
        fs::remove_dir_all(&d).unwrap();
    }
}
