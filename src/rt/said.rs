//! What the node said of its pods lately, as kubelet keeps it: an event that comes again counts the
//! one there is up, where a pod that waits for a Secret for a night left thousands of them; and
//! a pod that never stops is heard less and less.
use super::s;
use crate::client::Failure;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::time::{Duration, Instant};

/// How many events a pod may have at once, then one more each time this has gone by.
const BURST: f64 = 25.0;
const PACE: Duration = Duration::from_secs(300);
/// How long an event is known: longer than the longest back-off.
const KNOWN: Duration = Duration::from_secs(600);

#[derive(Default)]
pub(super) struct Said {
    /// By the pod's uid.
    pods: HashMap<Box<str>, Pod>,
    looked: Option<Instant>,
}

struct Pod {
    left: f64,
    at: Instant,
    events: Vec<Event>,
}

struct Event {
    /// Of its type, reason, message and container.
    what: u64,
    name: Box<str>,
    first: Box<str>,
    count: u32,
    at: Instant,
}

/// What is to be done of an event.
#[derive(Debug, PartialEq)]
pub(super) enum Do {
    Make,
    /// There is one already: how many times it came, with this one.
    Count(u32),
    Nothing,
}

impl Said {
    /// `ev` takes the name, the count and the first time of the one it repeats, if any.
    pub fn of(&mut self, ev: &mut Value, now: Instant) -> Do {
        if self.looked.is_none_or(|l| now - l >= KNOWN) {
            self.looked = Some(now);
            self.pods.retain(|_, p| {
                p.events.retain(|e| now - e.at < KNOWN);
                !p.events.is_empty() || p.left + (now - p.at).div_duration_f64(PACE) < BURST
            });
        }
        let mut h = std::hash::DefaultHasher::new();
        [&ev["type"], &ev["reason"], &ev["message"], &ev["involvedObject"]["fieldPath"]].map(s).hash(&mut h);
        let what = h.finish();
        let uid = s(&ev["involvedObject"]["uid"]);
        if !self.pods.contains_key(uid) {
            self.pods.insert(uid.into(), Pod { left: BURST, at: now, events: Vec::new() });
        }
        let Some(pod) = self.pods.get_mut(uid) else { return Do::Make };
        let count = match pod.events.iter_mut().find(|e| e.what == what && now - e.at < KNOWN) {
            Some(e) => {
                (e.count, e.at) = (e.count + 1, now);
                ev["metadata"]["name"] = json!(e.name);
                ev["firstTimestamp"] = json!(e.first);
                ev["count"] = json!(e.count);
                e.count
            }
            None => {
                pod.events.retain(|e| e.what != what);
                pod.events.push(Event { what, name: s(&ev["metadata"]["name"]).into(), first: s(&ev["firstTimestamp"]).into(), count: 1, at: now });
                1
            }
        };
        pod.left = (pod.left + (now - pod.at).div_duration_f64(PACE)).min(BURST);
        pod.at = now;
        if pod.left < 1.0 {
            return Do::Nothing;
        }
        pod.left -= 1.0;
        if count > 1 { Do::Count(count) } else { Do::Make }
    }

    /// Sends it, by `call`: a method, a path and a body.
    pub fn send(&mut self, mut ev: Value, mut call: impl FnMut(&str, &str, &Value) -> Result<(), Failure>) {
        let what = self.of(&mut ev, Instant::now());
        let path = format!("/api/v1/namespaces/{}/events", s(&ev["metadata"]["namespace"]));
        let gone = match what {
            Do::Nothing => return,
            Do::Make => true,
            Do::Count(n) => {
                let counted = call("PATCH", &format!("{path}/{}", s(&ev["metadata"]["name"])), &json!({"count": n, "lastTimestamp": ev["lastTimestamp"]}));
                counted.is_err_and(|e| e.code == 404)
            }
        };
        // The API keeps an event for an hour: one that is gone is made again, its count with it.
        if gone {
            let _ = call("POST", &path, &ev);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(uid: &str, message: &str, name: &str) -> Value {
        json!({"metadata": {"name": name, "namespace": "ns"}, "involvedObject": {"uid": uid, "fieldPath": "spec.containers{c}"},
            "type": "Warning", "reason": "Failed", "message": message, "firstTimestamp": format!("at {name}"), "lastTimestamp": format!("at {name}"), "count": 1})
    }

    /// An event that comes again counts the first one up; a pod is heard twenty-five times, then
    /// once every five minutes, whatever the others say.
    #[test]
    fn what_comes_again_is_counted() {
        let (mut said, t) = (Said::default(), Instant::now());
        let at = |s: u64| t + Duration::from_secs(s);
        assert_eq!(said.of(&mut ev("a", "no key", "e0"), t), Do::Make);
        let mut again = ev("a", "no key", "e1");
        assert_eq!(said.of(&mut again, at(5)), Do::Count(2));
        assert_eq!((&again["metadata"]["name"], &again["firstTimestamp"], &again["lastTimestamp"], &again["count"]), (&json!("e0"), &json!("at e0"), &json!("at e1"), &json!(2)));
        assert_eq!(said.of(&mut ev("a", "no secret", "e2"), at(5)), Do::Make, "another message is another event");
        // Every five seconds for an hour: 25 at first and one each five minutes, the count goes on.
        let sent: Vec<Do> = (2..720).map(|i| said.of(&mut ev("a", "no key", "n"), at(5 * i))).filter(|d| *d != Do::Nothing).collect();
        assert_eq!(sent.len(), 25 - 3 + 11);
        assert!(matches!(sent.last(), Some(Do::Count(n)) if *n > 650), "{:?}", sent.last());
        assert_eq!(said.of(&mut ev("b", "no key", "e3"), at(3600)), Do::Make, "not the other's matter");
    }

    /// What was said long ago is forgotten, and takes no room.
    #[test]
    fn the_past_is_forgotten() {
        let (mut said, t) = (Said::default(), Instant::now());
        for i in 0..50 {
            assert_eq!(said.of(&mut ev(&format!("job-{i}"), "done", "e"), t), Do::Make);
        }
        let later = t + KNOWN * 2;
        assert_eq!(said.of(&mut ev("job-1", "done", "new"), later), Do::Make);
        assert_eq!(said.pods.len(), 1);
    }

    /// One the API has no more is made again, with its count.
    #[test]
    fn one_that_is_gone_is_made_again() {
        let mut said = Said::default();
        let mut calls = Vec::new();
        for (name, there) in [("e0", true), ("e1", true), ("e2", false)] {
            said.send(ev("a", "no key", name), |method, path, body| {
                calls.push((method.to_string(), path.rsplit('/').next().unwrap_or("").to_string(), body["count"].clone()));
                if method == "PATCH" && !there { Err(Failure { code: 404, message: String::new() }) } else { Ok(()) }
            });
        }
        let of = |m: &str, p: &str, n: u32| (m.to_string(), p.to_string(), json!(n));
        assert_eq!(calls, [of("POST", "events", 1), of("PATCH", "e0", 2), of("PATCH", "e0", 3), of("POST", "events", 3)]);
    }
}
