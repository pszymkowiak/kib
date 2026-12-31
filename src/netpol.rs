//! NetworkPolicy on kib's own pod network: this node lets into its pods, and out of them, what the
//! cluster's policies say. `rules.rs` works out what that is, `nft.rs` writes it in the kernel;
//! here is what they are worked out from, and when.
//!
//! A cluster with no NetworkPolicy pays for one watch: no rule is written, no other pod is known,
//! and its pods talk as they always did. With one, the Services are the kernel's too (see nft.rs);
//! the namespaces and the other nodes' pods are followed only while a policy that selects a pod
//! here names other pods.
//!
//! A pod is isolated before it runs: `admit` holds it until its rules are in place. The rules stay
//! when kib stops, and are only written anew once all they are made from is known again.
mod nft;
mod rules;

use crate::client::Api;
use crate::link;
use crate::node::follow_until;
use crate::obj::{self, s};
use rules::{Labels, Pod, Policy, World};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

pub use nft::{Place, Service};
pub use rules::protocol;

const POLICIES: &str = "/apis/networking.k8s.io/v1/networkpolicies";
const NAMESPACES: &str = "/api/v1/namespaces?kibView=network";
const PODS: &str = "/api/v1/pods?kibView=network";

/// How long a pod waits for its rules before its start is said to have failed (and tried again).
const WAIT: Duration = Duration::from_secs(30);
/// Changes that come together are written together.
const TOGETHER: Duration = Duration::from_millis(100);
/// How often the rules are looked for: another may have taken them away with all others.
const LOOK: Duration = Duration::from_secs(10);
/// How long the API may refuse before it is taken at its word: a node that starts may not have its
/// certificate yet, and the rules it finds go on holding meanwhile.
const REFUSED: Duration = Duration::from_secs(20);

/// A pod of this node.
struct Local {
    uid: String,
    netns: String,
    mac: [u8; 6],
    pod: Pod,
}

/// The rest of the cluster, while a policy here names pods.
#[derive(Default)]
struct Others {
    namespaces: Option<Arc<HashMap<String, Labels>>>,
    pods: Option<Arc<HashMap<String, Pod>>>,
    /// Not needed any more: whoever follows them stops.
    over: Arc<AtomicBool>,
}

#[derive(Default)]
struct State {
    /// Why this node applies no policy.
    cannot: Option<String>,
    /// This and `others` are shared with the round that reads them, which does not hold the lock.
    policies: Option<Arc<HashMap<String, Policy>>>,
    here: BTreeMap<u32, Local>,
    /// The addresses of pods that are gone, whose connections are to be forgotten.
    left: BTreeSet<u32>,
    /// Those whose own namespace could not be seen to.
    unguarded: BTreeSet<u32>,
    /// The pods found running at the start are in `here`.
    here_known: bool,
    others: Option<Others>,
    shared: rules::Shared,
    /// The changes so far, and those of them that the kernel has.
    asked: u64,
    done: u64,
    /// There is something to look at, for a pod that waits or not.
    dirty: bool,
    hurry: bool,
    /// Rules are in place.
    on: bool,
    /// Why they are not as they should be.
    failing: Option<String>,
}

pub struct Enforcer {
    api: Api,
    node: String,
    place: Place,
    st: Mutex<State>,
    changed: Condvar,
}

static HERE: OnceLock<Arc<Enforcer>> = OnceLock::new();

/// The pods' network could not even be read.
static NOWHERE: AtomicBool = AtomicBool::new(false);

fn enforcer() -> Option<&'static Arc<Enforcer>> {
    HERE.get()
}

/// What a kib that applied policies here left, on a node that is to apply none: its network is a
/// plugin's now, or kib is being taken off it.
pub fn forget() {
    if nft::forget_tables() {
        info!("network policies: the rules an earlier kib left are gone");
    }
}

/// Why this node lets everything through whatever the policies say, if it does.
pub fn cannot() -> Option<String> {
    if NOWHERE.load(SeqCst) {
        return Some("its pods' network cannot be read".into());
    }
    enforcer().and_then(|e| e.lock().cannot.clone())
}

/// The policies are applied on this node from here on. Before any pod is made or taken back.
pub fn start(api: Api, node: &str, place: Option<Place>) {
    let Some(place) = place else {
        // Said on the Node when it registers.
        error!("network policies: not applied on this node: its pods' network cannot be read");
        NOWHERE.store(true, SeqCst);
        return;
    };
    let e = Arc::new(Enforcer { api, node: node.to_string(), place, st: Mutex::default(), changed: Condvar::new() });
    if HERE.set(e.clone()).is_err() {
        return;
    }
    let first = usable(&e.place);
    if let Err(why) = &first {
        warn!("network policies: not applied on this node: {why}");
        e.lock().cannot = Some(why.clone());
    }
    let followed = AtomicBool::new(false);
    let started = lasting("work", move || {
        if !followed.load(SeqCst) {
            if first.is_err() {
                // What an earlier kib left would keep the pods it does not know from any network.
                forget();
                tell(&e.api, &e.node);
                while usable(&e.place).is_err() {
                    std::thread::sleep(Duration::from_secs(60));
                }
            }
            let other = e.clone();
            // Without it nothing is known, no pod starts, and its event says so.
            if let Err(why) = lasting("policies", move || other.follow_policies()) {
                panic!("{why}");
            }
            followed.store(true, SeqCst);
        }
        e.work()
    });
    if let Err(why) = started {
        error!("network policies: not applied on this node: {why}");
        NOWHERE.store(true, SeqCst);
    }
}

/// A thread that ends only when its work does: one that a fault stops starts over, or the rules
/// would stay as they are for ever and nobody know.
fn lasting(what: &'static str, work: impl Fn() + Send + 'static) -> Result<(), String> {
    std::thread::Builder::new().spawn(move || while catch_unwind(AssertUnwindSafe(&work)).is_err() {
        error!("network policies: a fault in kib stopped the thread of {what}: it starts over");
        std::thread::sleep(Duration::from_secs(5));
    }).map(drop).map_err(|e| format!("no thread for {what}: {e}"))
}

fn usable(place: &Place) -> Result<(), String> {
    if !std::path::Path::new(&format!("/sys/class/net/{}", place.bus)).exists() {
        return Err(format!("{} is a bridge, made by a kib before 0.5.69, or the kernel has no macvlan: a restart of the machine gives it the new network", place.bridge));
    }
    nft::Kernel::new(place.clone()).usable().map_err(|e| format!("the kernel does not have what they need: {e}"))
}

/// A pod whose network is made and whose containers are not started: goes on once what the
/// policies say of it holds. A static pod does not wait: it may be the API server.
pub fn admit(pod: &Value, octet: u8, ip: &str, mac: [u8; 6], waits: bool, stopped: impl Fn() -> bool) -> Result<(), String> {
    let Some(e) = enforcer() else { return Ok(()) };
    e.found(pod, octet, ip, mac);
    let mut g = e.lock();
    let turn = g.asked;
    let at = ip.parse::<std::net::Ipv4Addr>().map_or(0, u32::from);
    if waits && g.nothing_to_wait_for(turn, at) {
        return Ok(());
    }
    g.hurry = true;
    e.changed.notify_all();
    if !waits {
        return Ok(());
    }
    let until = Instant::now() + WAIT;
    while !g.nothing_to_wait_for(turn, at) {
        if stopped() {
            return Err("the pod is stopped".into());
        }
        if Instant::now() >= until {
            return Err(format!("its network policies are not applied: {}", g.failing.as_deref().unwrap_or("the API has not said which there are yet")));
        }
        g = e.changed.wait_timeout(g, Duration::from_millis(500)).unwrap_or_else(|e| e.into_inner()).0;
    }
    Ok(())
}

/// A pod that runs already, taken back at the start.
pub fn found(pod: &Value, octet: u8, ip: &str, mac: [u8; 6]) {
    if let Some(e) = enforcer() {
        e.found(pod, octet, ip, mac);
    }
}

/// All the pods that run here have been said to.
pub fn all_found() {
    if let Some(e) = enforcer() {
        e.change(|g| {
            g.here_known = true;
            true
        });
    }
}

/// A pod of this node as the API has it now: its labels may have changed.
pub fn seen(pod: &Value) {
    let Some(e) = enforcer() else { return };
    let uid = s(&pod["metadata"]["uid"]);
    e.change(|g| {
        let Some(l) = g.here.values_mut().find(|l| l.uid == uid) else { return false };
        let labels = rules::labels(pod);
        if *l.pod.labels == labels {
            return false;
        }
        l.pod.labels = g.shared.of(labels);
        true
    });
}

/// A pod's network is gone.
pub fn gone(uid: &str) {
    if let Some(e) = enforcer() {
        e.change(|g| {
            let its: Vec<u32> = g.here.iter().filter(|(_, l)| l.uid == uid).map(|(ip, _)| *ip).collect();
            for ip in &its {
                g.here.remove(ip);
                g.unguarded.remove(ip);
            }
            g.left.extend(&its);
            !its.is_empty()
        });
    }
}

/// What is kept of a pod copied, by the thread that does so of all that is kept of the pods at
/// rest (`Runtime::gather`): the one that started the pod put it together.
pub fn gather(uid: &str) {
    let Some(e) = enforcer() else { return };
    let mut g = e.lock();
    let State { here, shared, .. } = &mut *g;
    if let Some(l) = here.values_mut().find(|l| l.uid == uid) {
        l.uid = l.uid.clone();
        l.netns = l.netns.clone();
        l.pod = l.pod.clone();
        shared.gather(&mut l.pod.labels);
    }
}

/// The Services or what is behind them changed.
pub fn services_changed() {
    if let Some(e) = enforcer() {
        e.change(|g| g.on || g.policies.as_ref().is_some_and(|p| !p.is_empty()));
    }
}

impl State {
    /// For the pod of that address, once what was known at that turn is in the kernel.
    fn nothing_to_wait_for(&self, turn: u64, ip: u32) -> bool {
        self.cannot.is_some() || self.done >= turn && !self.unguarded.contains(&ip) || !self.on && self.here_known && self.policies.as_ref().is_some_and(|p| p.is_empty())
    }
}

/// What a round is to do, seen under the lock and done without it.
enum Round {
    Clear,
    Write(Known),
    /// Something is not known yet; whoever learns it says so.
    Wait,
}

/// What the rules are worked out from.
struct Known {
    policies: Arc<HashMap<String, Policy>>,
    namespaces: Arc<HashMap<String, Labels>>,
    others: Arc<HashMap<String, Pod>>,
    here: Vec<Pod>,
    macs: BTreeMap<u32, [u8; 6]>,
}

impl Known {
    fn model(&self) -> rules::Model {
        let dns = crate::dns::own().and_then(|ip| ip.parse::<std::net::Ipv4Addr>().ok()).map(|ip| (ip.into(), rules::dns_labels()));
        rules::model(&World { policies: self.policies.values().collect(), namespaces: &self.namespaces, others: self.others.values().collect(), here: self.here.iter().collect(), dns })
    }
}

impl Enforcer {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.st.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Changes what is known; the rules are looked at again if `f` says it matters.
    fn change(&self, f: impl FnOnce(&mut State) -> bool) {
        let mut g = self.lock();
        if f(&mut g) {
            g.asked += 1;
            g.dirty = true;
            self.changed.notify_all();
        }
    }

    fn found(&self, pod: &Value, octet: u8, ip: &str, mac: [u8; 6]) {
        let Ok(ip) = ip.parse::<std::net::Ipv4Addr>() else { return };
        self.change(|g| {
            let labels = g.shared.of(rules::labels(pod));
            let l = Local { uid: s(&pod["metadata"]["uid"]).to_string(), netns: format!("kib{octet}"), mac, pod: Pod::of(pod, ip.into(), labels) };
            g.here.insert(ip.into(), l);
            true
        });
    }

    /// The policies, for ever: from an API that lets this node read them, and what they name.
    fn follow_policies(&self) {
        let mut said = None;
        let mut since: Option<Instant> = None;
        loop {
            // Asked first, once each: were one refused, no pod is to wait for what never comes.
            let asked = [POLICIES, NAMESPACES, PODS].iter().try_for_each(|p| {
                let sep = if p.contains('?') { '&' } else { '?' };
                self.api.lent().json("GET", &format!("{p}{sep}limit=1"), None).map(drop).map_err(|e| (e.code, format!("{}: {e}", p.split('?').next().unwrap_or(p))))
            });
            match asked {
                Ok(()) => break,
                Err((code, why)) => {
                    since = if matches!(code, 401 | 403) { since.or_else(|| Some(Instant::now())) } else { None };
                    let refused = since.is_some_and(|t| t.elapsed() >= REFUSED);
                    if since.is_some() && !refused {
                        debug!("network policies: refused so far: {why}");
                    } else if said.as_ref() != Some(&(refused, why.clone())) {
                        warn!("network policies: {}: {why}", if refused { "not applied on this node: the API refuses what they are worked out from" } else { "not known yet" });
                        said = Some((refused, why.clone()));
                    }
                    if refused {
                        self.cannot(Some(format!("the API refuses it {why}")));
                    }
                    std::thread::sleep(Duration::from_secs(if refused { 60 } else { 2 }));
                }
            }
        }
        self.cannot(None);
        follow_until(&self.api, POLICIES, &mut |all| {
            let read: HashMap<String, Policy> = all.iter().filter_map(|(k, o)| Some((k.clone(), Policy::read(o)?))).collect();
            debug!("network policies: {} in the cluster", read.len());
            self.change(|g| {
                g.policies = Some(Arc::new(read));
                true
            });
        }, &mut |ty, key, o| self.change(|g| {
            let Some(l) = g.policies.as_mut().map(Arc::make_mut) else { return false };
            match Policy::read(&o).filter(|_| ty != "DELETED") {
                Some(p) => l.insert(key.to_string(), p).is_none_or(|_| true),
                None => l.remove(key).is_some(),
            }
        }), &|| false);
    }

    /// Whether this node applies policies, said on its Node for whoever writes one.
    fn cannot(&self, why: Option<String>) {
        self.change(|g| {
            g.cannot = why;
            true
        });
        tell(&self.api, &self.node);
    }

    /// Follows the namespaces and the other nodes' pods until they are not needed.
    fn follow_others(self: &Arc<Self>, over: &Arc<AtomicBool>) -> Result<(), String> {
        info!("network policies: one names other pods: the cluster's namespaces and pods' addresses are followed");
        for path in [NAMESPACES, PODS] {
            let (e, over) = (self.clone(), over.clone());
            lasting("pods and namespaces", move || {
                let mine = |g: &State| g.others.as_ref().is_some_and(|o| Arc::ptr_eq(&o.over, &over));
                let elsewhere = |o: &Value| s(&o["spec"]["nodeName"]) != e.node;
                let read = |g: &mut State, o: &Value| {
                    let ip: std::net::Ipv4Addr = s(&o["status"]["podIP"]).parse().ok().filter(|_| Pod::there(o))?;
                    let labels = g.shared.of(rules::labels(o));
                    Some(Pod::of(o, ip.into(), labels))
                };
                follow_until(&e.api, path, &mut |all| e.change(|g| {
                    if !mine(g) {
                        return false;
                    }
                    if path == NAMESPACES {
                        let l = all.iter().map(|(_, o)| (s(&o["metadata"]["name"]).to_string(), g.shared.of(rules::labels(o)))).collect();
                        g.others.as_mut().map(|o| o.namespaces = Some(Arc::new(l)));
                    } else {
                        let l = all.iter().filter(|(_, o)| elsewhere(o)).filter_map(|(k, o)| Some((k.clone(), read(g, o)?))).collect();
                        g.others.as_mut().map(|o| o.pods = Some(Arc::new(l)));
                    }
                    true
                }), &mut |ty, key, o| e.change(|g| {
                    if !mine(g) {
                        return false;
                    }
                    let gone = ty == "DELETED";
                    if path == NAMESPACES {
                        let name = s(&o["metadata"]["name"]).to_string();
                        let labels = g.shared.of(rules::labels(&o));
                        let Some(l) = g.others.as_mut().and_then(|o| o.namespaces.as_mut()).map(Arc::make_mut) else { return false };
                        return if gone { l.remove(&name).is_some() } else { l.insert(name, labels.clone()).is_none_or(|was| was != labels) };
                    }
                    let now = if gone || !elsewhere(&o) { None } else { read(g, &o) };
                    let Some(l) = g.others.as_mut().and_then(|o| o.pods.as_mut()).map(Arc::make_mut) else { return false };
                    match now {
                        Some(p) => l.insert(key.to_string(), p.clone()).is_none_or(|was| was != p),
                        None => l.remove(key).is_some(),
                    }
                }), &|| over.load(SeqCst));
                debug!("network policies: {path} not followed any more");
            })?;
        }
        Ok(())
    }

    /// Writes the rules each time something they are made from changed.
    fn work(self: &Arc<Self>) {
        let mut kernel = nft::Kernel::new(self.place.clone());
        // What a kib before this one left: not known to be there or not.
        let mut left = true;
        // What each pod's own namespace has (see nft::guard), and the neighbours made fast.
        let mut guarded: BTreeMap<u32, (String, bool, bool)> = BTreeMap::new();
        let mut again: Option<Instant> = None;
        let mut looked = Instant::now();
        loop {
            let mut g = self.lock();
            while !(g.dirty || again.is_some_and(|t| Instant::now() >= t)) {
                let wait = again.map_or(Duration::from_secs(3600), |t| t.saturating_duration_since(Instant::now())).min(if g.on { LOOK } else { Duration::MAX });
                g = self.changed.wait_timeout(g, wait).unwrap_or_else(|e| e.into_inner()).0;
                if g.on && looked.elapsed() >= LOOK {
                    drop(g);
                    if !kernel.there() {
                        warn!("network policies: another program took the rules away: they are written anew");
                        again = Some(Instant::now());
                    }
                    looked = Instant::now();
                    g = self.lock();
                }
            }
            if !g.hurry {
                drop(g);
                std::thread::sleep(TOGETHER);
                g = self.lock();
            }
            (g.dirty, g.hurry, again) = (false, false, None);
            let turn = g.asked;
            let round = self.round(&mut g);
            let gone = if matches!(round, Ok(Round::Wait)) { BTreeSet::new() } else { std::mem::take(&mut g.left) };
            let pods: Vec<(u32, String, String)> = g.here.iter().map(|(ip, l)| (*ip, l.uid.clone(), l.netns.clone())).collect();
            let on = g.on;
            drop(g);
            let begun = Instant::now();
            let mut unguarded = BTreeSet::new();
            let done = match round {
                Err(e) => Err(e),
                Ok(Round::Wait) => continue,
                Ok(Round::Clear) if !on && !left => Ok(false),
                Ok(Round::Clear) => kernel.clear().map(|()| {
                    self.guard(&mut guarded, &pods, &rules::Model::default(), left);
                    if on {
                        info!("network policies: none any more, the rules are gone");
                    }
                    left = false;
                    false
                }),
                Ok(Round::Write(known)) => {
                    let model = known.model();
                    let macs = known.macs.clone();
                    // Whoever changes what was read may do it in place again.
                    drop(known);
                    // Not before they are known: a Service would for a moment be the proxy's again,
                    // which hides who asks.
                    let Some((services, proxies)) = crate::svc::wanted() else {
                        self.lock().left.extend(gone);
                        continue;
                    };
                    let (ways, set) = ((model.ingress.clone(), model.egress.clone()), (model.chains.len(), services.len()));
                    kernel.apply(nft::Wish { model, services, proxies, pods: macs }).map(|()| {
                        let model = rules::Model { ingress: ways.0, egress: ways.1, ..Default::default() };
                        unguarded = self.guard(&mut guarded, &pods, &model, left);
                        left = false;
                        if !gone.is_empty() {
                            match nft::forget(&BTreeSet::new(), &gone) {
                                Ok(n) => debug!("network policies: {n} connections of {} pods that are gone forgotten", gone.len()),
                                Err(e) => warn!("network policies: the connections of pods that are gone: {e}"),
                            }
                        }
                        debug!("network policies: {} pods here let in, {} let out by {} chains, {} Service ports, written in {} ms", model.ingress.len(), model.egress.len(), set.0, set.1, begun.elapsed().as_millis());
                        if !on {
                            info!("network policies: applied on this node");
                        }
                        true
                    })
                }
            };
            let mut g = self.lock();
            match done {
                Ok(now) => {
                    (g.on, g.failing) = (now, None);
                    g.done = g.done.max(turn);
                }
                Err(e) => {
                    error!("network policies: {e}; tried again in 5 s");
                    g.failing = Some(e);
                    g.left.extend(gone);
                    again = Some(Instant::now() + Duration::from_secs(5));
                }
            }
            if !unguarded.is_empty() {
                again = Some(Instant::now() + Duration::from_secs(5));
            }
            g.unguarded = unguarded;
            drop(g);
            self.changed.notify_all();
            crate::heap::rest();
        }
    }

    /// What is to be done now.
    fn round(self: &Arc<Self>, g: &mut State) -> Result<Round, String> {
        if g.cannot.is_some() {
            return Ok(Round::Clear);
        }
        if !g.here_known {
            return Ok(Round::Wait);
        }
        let Some(policies) = &g.policies else { return Ok(Round::Wait) };
        let here: Vec<&Pod> = g.here.values().map(|l| &l.pod).collect();
        let needed = rules::names_pods(policies.values(), &here);
        if !needed {
            if let Some(o) = g.others.take() {
                o.over.store(true, SeqCst);
            }
        } else if g.others.is_none() {
            let others = Others::default();
            self.follow_others(&others.over).inspect_err(|_| others.over.store(true, SeqCst))?;
            g.others = Some(others);
        }
        let Some(policies) = g.policies.clone().filter(|p| !p.is_empty()) else { return Ok(Round::Clear) };
        let (namespaces, others) = match &g.others {
            None => Default::default(),
            Some(Others { namespaces: Some(n), pods: Some(p), .. }) => (n.clone(), p.clone()),
            Some(_) => return Ok(Round::Wait),
        };
        let (here, macs) = (g.here.values().map(|l| l.pod.clone()).collect(), g.here.iter().map(|(ip, l)| (*ip, l.mac)).collect());
        Ok(Round::Write(Known { policies, namespaces, others, here, macs }))
    }

    /// What is done in each pod's own namespace, where that changes. The pods for which it failed:
    /// each waits to be started, or is seen to again, and is no reason to hold the others.
    fn guard(&self, guarded: &mut BTreeMap<u32, (String, bool, bool)>, pods: &[(u32, String, String)], model: &rules::Model, unknown: bool) -> BTreeSet<u32> {
        let mut failed = BTreeSet::new();
        guarded.retain(|ip, (uid, ..)| pods.iter().any(|(i, u, _)| i == ip && u == uid));
        for (ip, uid, netns) in pods {
            let want = (uid.clone(), model.ingress.contains_key(ip), model.egress.contains_key(ip));
            let had = guarded.get(ip);
            if had == Some(&want) || had.is_none() && !unknown && !want.1 && !want.2 {
                continue;
            }
            // Its neighbour entry on the node, never learnt: no other pod can answer in its place.
            let mac = self.lock().here.get(ip).map(|l| l.mac);
            let fast = mac.map_or(Ok(()), |mac| link::neighbour(self.place.bridge, (*ip).into(), mac));
            let made = fast.and_then(|()| link::aside(|| {
                let _in = link::enter(netns)?;
                nft::guard(want.1, want.2)
            }));
            match made {
                Ok(()) => drop(guarded.insert(*ip, want)),
                // Gone meanwhile, its namespace with it.
                Err(_) if self.lock().here.get(ip).is_none_or(|l| l.uid != *uid) => {}
                Err(e) => {
                    if !self.lock().unguarded.contains(ip) {
                        warn!("network policies: pod {uid} ({netns}): {e}; tried again every 5 s");
                    }
                    failed.insert(*ip);
                }
            }
        }
        failed
    }
}

/// Says on the Node whether this node applies policies, where that is not what it says.
fn tell(api: &Api, node: &str) {
    let path = format!("/api/v1/nodes/{node}");
    let mut c = api.lent();
    let want = annotation();
    match c.json("GET", &path, None) {
        Ok(n) if n["metadata"]["annotations"][obj::POLICY_ANNOTATION] == want => {}
        Ok(_) => {
            if let Err(e) = c.merge_patch(&path, &json!({"metadata": {"annotations": {obj::POLICY_ANNOTATION: want}}})) {
                warn!("node {node}: cannot say whether it applies network policies: {e}");
            }
        }
        Err(e) => debug!("node {node}: {e}"),
    }
}

/// What the Node says of it: nothing when the policies are applied.
pub fn annotation() -> Value {
    if cannot().is_some() { json!(obj::NOT_ENFORCED) } else { Value::Null }
}
