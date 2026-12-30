//! The Job and CronJob controllers (batch/v1), as kube-controller-manager runs them.
use super::{Ctl, Pod};
use crate::api::{self, DelOpts};
use crate::obj::{self, s};
use crate::util;
use serde_json::{json, Value};
use std::sync::Arc;

impl Ctl {
    /// A Job: pods up to its parallelism until its completions succeed, or it fails past
    /// its backoff limit or deadline; suspension; indexed completions; its status.
    pub(super) fn job(&mut self, k: &str) {
        // A backoff still to wait out is set again below, when the Job still needs pods.
        self.job_backoff.remove(k);
        let Some(job) = self.st.lock().value(k) else { return };
        if !job["metadata"]["deletionTimestamp"].is_null() {
            return;
        }
        let (ns, name) = obj::split_key(k);
        let (ns, name) = (ns.to_string(), name.to_string());
        let uid = s(&job["metadata"]["uid"]).to_string();
        let spec = &job["spec"];
        let status = &job["status"];
        let cond = |t: &str| status["conditions"].as_array().into_iter().flatten().any(|c| c["type"] == t && c["status"] == "True");
        let finished = cond("Complete") || cond("Failed");
        // Orphans its selector matches become its own; its own it no longer matches are let go.
        let selector = obj::selector_reqs(&spec["selector"]).unwrap_or_default();
        if !selector.is_empty() && !finished {
            self.adopt_and_release(&ns, &name, &uid, "batch/v1", "Job", &selector);
        }
        let owned: Vec<(Arc<str>, Pod)> = self.owned_pods(&uid).into_iter().map(|(k, p)| (k, p.clone())).collect();
        let active: Vec<&(Arc<str>, Pod)> = owned.iter().filter(|(_, p)| p.active()).collect();
        let succeeded: Vec<&(Arc<str>, Pod)> = owned.iter().filter(|(_, p)| p.succeeded).collect();
        // Each failed pod by the pod failure policy: counted, ignored, failing its index or the Job.
        let indexed = spec["completionMode"] == "Indexed";
        let per_index = spec["backoffLimitPerIndex"].as_i64().filter(|_| indexed);
        let mut failed = 0i64;
        let mut failures_at: std::collections::BTreeMap<u32, i64> = std::collections::BTreeMap::new();
        let mut failed_indexes: std::collections::BTreeSet<u32> = status["failedIndexes"].as_str().map(parse_ranges).unwrap_or_default();
        let mut fail_job: Option<String> = None;
        let failed_pods: Vec<&(Arc<str>, Pod)> = owned.iter().filter(|(_, p)| p.phase == super::Phase::Done && !p.succeeded).collect();
        // The pod failure backoff (upstream's): the failures counted since the last success, by
        // index with a backoff limit per index, and when the last of them was.
        let mut since_success: std::collections::HashMap<Option<u32>, (u32, i64)> = std::collections::HashMap::new();
        if !failed_pods.is_empty() {
            let g = self.st.lock();
            let mut last_success: std::collections::HashMap<Option<u32>, i64> = std::collections::HashMap::new();
            for (pk, p) in &succeeded {
                let at = g.value(pk).map_or(0, |v| finished_at(&v));
                let e = last_success.entry(p.index().filter(|_| per_index.is_some())).or_default();
                *e = (*e).max(at);
            }
            for (pk, p) in &failed_pods {
                let pod = g.value(pk).unwrap_or(Value::Null);
                let action = failure_action(&spec["podFailurePolicy"], &pod);
                if !matches!(action, Action::Ignore) {
                    let (at, by) = (finished_at(&pod), p.index().filter(|_| per_index.is_some()));
                    if at > last_success.get(&by).copied().unwrap_or(0) {
                        let e = since_success.entry(by).or_default();
                        *e = (e.0 + 1, e.1.max(at));
                    }
                }
                match action {
                    Action::Ignore => continue,
                    Action::FailJob(msg) => {
                        failed += 1;
                        fail_job.get_or_insert(format!("{msg} matching FailJob rule at index {}", p.index().map_or(0, |i| i)));
                    }
                    Action::FailIndex => {
                        failed += 1;
                        if let (Some(i), Some(_)) = (p.index(), per_index) {
                            failed_indexes.insert(i);
                        }
                    }
                    Action::Count => {
                        failed += 1;
                        if let Some(i) = p.index() {
                            *failures_at.entry(i).or_default() += 1;
                        }
                    }
                }
            }
        }
        if let Some(limit) = per_index {
            failed_indexes.extend(failures_at.iter().filter(|(_, n)| **n > limit).map(|(i, _)| *i));
        }
        let ready = active.iter().filter(|(_, p)| p.ready).count();
        let completions = spec["completions"].as_i64();
        let parallelism = spec["parallelism"].as_i64().unwrap_or(1).max(0);
        let suspended = spec["suspend"] == true;
        let now = util::now();
        let mut new_status = status.clone();
        if !new_status.is_object() {
            new_status = json!({});
        }
        let mut conditions: Vec<Value> = status["conditions"].as_array().cloned().unwrap_or_default();
        let set_cond = |conds: &mut Vec<Value>, t: &str, st: &str, reason: &str, msg: &str| {
            match conds.iter_mut().find(|c| c["type"] == t) {
                Some(c) => {
                    if c["status"] != st {
                        c["lastTransitionTime"] = json!(now);
                    }
                    c["status"] = json!(st);
                    c["reason"] = json!(reason);
                    c["message"] = json!(msg);
                    c["lastProbeTime"] = json!(now);
                }
                None => conds.push(json!({"type": t, "status": st, "reason": reason, "message": msg, "lastProbeTime": now, "lastTransitionTime": now})),
            }
        };
        let done_indexes: std::collections::BTreeSet<u32> = succeeded.iter().filter_map(|(_, p)| p.index()).collect();
        failed_indexes.retain(|i| !done_indexes.contains(i));
        let succeeded_n = if indexed { done_indexes.len() as i64 } else { succeeded.len() as i64 };
        let success_rule = if indexed { success_policy(&spec["successPolicy"], &done_indexes) } else { None };
        let mut to_delete: Vec<Arc<str>> = Vec::new();
        let mut to_create: Vec<Option<u32>> = Vec::new();
        if !finished {
            let start = status["startTime"].as_str().map(util::epoch);
            let deadline = spec["activeDeadlineSeconds"].as_i64().zip(start).map_or(false, |(d, st)| util::unix() - st >= d);
            let complete = match completions {
                Some(c) => succeeded_n >= c,
                None => succeeded_n >= 1 && active.is_empty(),
            };
            // With a backoff limit per index, the Job ends once every index succeeded or failed.
            let all_indexes_done = per_index.is_some() && completions.map_or(false, |c| done_indexes.len() as i64 + failed_indexes.len() as i64 >= c);
            let too_many_failed = spec["maxFailedIndexes"].as_i64().map_or(false, |m| failed_indexes.len() as i64 > m);
            let backoff = per_index.is_none() && failed > spec["backoffLimit"].as_i64().unwrap_or(6);
            if let Some(msg) = fail_job.as_ref().filter(|_| !suspended) {
                to_delete.extend(active.iter().map(|(k, _)| k.clone()));
                set_cond(&mut conditions, "FailureTarget", "True", "PodFailurePolicy", msg);
                set_cond(&mut conditions, "Failed", "True", "PodFailurePolicy", msg);
            } else if let Some(rule) = success_rule.filter(|_| !suspended) {
                to_delete.extend(active.iter().map(|(k, _)| k.clone()));
                let msg = format!("Matched rules at index {rule}");
                set_cond(&mut conditions, "SuccessCriteriaMet", "True", "SuccessPolicy", &msg);
                set_cond(&mut conditions, "Complete", "True", "SuccessPolicy", &msg);
                new_status["completionTime"] = json!(now);
            } else if too_many_failed && !suspended {
                to_delete.extend(active.iter().map(|(k, _)| k.clone()));
                let msg = "Job has exceeded the specified maximal number of failed indexes";
                set_cond(&mut conditions, "FailureTarget", "True", "MaxFailedIndexesExceeded", msg);
                set_cond(&mut conditions, "Failed", "True", "MaxFailedIndexesExceeded", msg);
            } else if all_indexes_done && !failed_indexes.is_empty() && active.is_empty() && !suspended {
                let msg = "Job has failed indexes";
                set_cond(&mut conditions, "FailureTarget", "True", "FailedIndexes", msg);
                set_cond(&mut conditions, "Failed", "True", "FailedIndexes", msg);
            } else if suspended {
                to_delete.extend(active.iter().map(|(k, _)| k.clone()));
                set_cond(&mut conditions, "Suspended", "True", "JobSuspended", "Job suspended");
                new_status.as_object_mut().map(|m| m.remove("startTime"));
            } else if complete {
                to_delete.extend(active.iter().map(|(k, _)| k.clone()));
                set_cond(&mut conditions, "SuccessCriteriaMet", "True", "CompletionsReached", "Reached expected number of succeeded pods");
                set_cond(&mut conditions, "Complete", "True", "CompletionsReached", "Reached expected number of succeeded pods");
                new_status["completionTime"] = json!(now);
            } else if backoff || deadline {
                to_delete.extend(active.iter().map(|(k, _)| k.clone()));
                let (reason, msg) = if deadline { ("DeadlineExceeded", "Job was active longer than specified deadline") } else { ("BackoffLimitExceeded", "Job has reached the specified backoff limit") };
                set_cond(&mut conditions, "FailureTarget", "True", reason, msg);
                set_cond(&mut conditions, "Failed", "True", reason, msg);
            } else {
                if conditions.iter().any(|c| c["type"] == "Suspended" && c["status"] == "True") {
                    set_cond(&mut conditions, "Suspended", "False", "JobResumed", "Job resumed");
                }
                if new_status["startTime"].is_null() {
                    new_status["startTime"] = json!(now);
                }
                // As many more as parallelism allows and completions still need.
                let left = completions.map_or(if succeeded_n > 0 { 0 } else { parallelism }, |c| c - succeeded_n - active.len() as i64);
                let room = (parallelism - active.len() as i64).min(left).max(0);
                // A replacement for a failed pod waits 10 s, doubling with each failure since
                // the last success, up to 10 min (upstream's pod failure backoff): without it, a
                // pod failing at once used the whole backoff limit in a second, before the others
                // of the Job had even started.
                let unix = util::unix();
                let due = |by: Option<u32>| since_success.get(&by).map_or(0, |(n, at)| at + backoff_delay(*n));
                let mut wait_until: Option<i64> = None;
                let mut later = |at: i64| if at > unix { wait_until = Some(wait_until.map_or(at, |w: i64| w.min(at))); false } else { true };
                if indexed {
                    let busy: std::collections::BTreeSet<u32> = active.iter().filter_map(|(_, p)| p.index()).collect();
                    let c = completions.unwrap_or(0).max(0) as u32;
                    let all_clear = per_index.is_some() || later(due(None));
                    to_create.extend((0..c).filter(|i| !done_indexes.contains(i) && !busy.contains(i) && !failed_indexes.contains(i))
                        .filter(|i| all_clear && (per_index.is_none() || later(due(Some(*i))))).take(room as usize).map(Some));
                } else if later(due(None)) {
                    to_create.extend((0..room).map(|_| None));
                }
                if let Some(at) = wait_until {
                    self.job_backoff.insert(k.to_string(), at);
                }
            }
        }
        for pk in &to_delete {
            self.remove(pk, &DelOpts { grace: Some(0), ..Default::default() });
        }
        let mut started = 0;
        if !to_create.is_empty() {
            let t = spec["template"].clone();
            let st = self.st.clone();
            let failed = std::cell::RefCell::new(None::<String>);
            let made: Vec<(Arc<str>, Value)> = st.write_async(|g| {
                to_create.iter().filter_map(|idx| {
                    // The others are the same pod: refused too.
                    if failed.borrow().is_some() {
                        return None;
                    }
                    let mut pod = json!({"metadata": {"generateName": format!("{name}-"), "labels": t["metadata"]["labels"], "annotations": t["metadata"]["annotations"],
                        "ownerReferences": [{"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": uid, "controller": true, "blockOwnerDeletion": true}]},
                        "spec": t["spec"]});
                    if let Some(i) = idx {
                        // An indexed pod: its index in an annotation and a label, a hostname
                        // of its own, and JOB_COMPLETION_INDEX in every container.
                        pod["metadata"]["generateName"] = json!(format!("{name}-{i}-"));
                        if !pod["metadata"]["annotations"].is_object() {
                            pod["metadata"]["annotations"] = json!({});
                        }
                        pod["metadata"]["annotations"]["batch.kubernetes.io/job-completion-index"] = json!(i.to_string());
                        pod["metadata"]["labels"]["batch.kubernetes.io/job-completion-index"] = json!(i.to_string());
                        pod["spec"]["hostname"] = json!(format!("{name}-{i}"));
                        for list in ["initContainers", "containers"] {
                            for c in obj::items_mut(&mut pod["spec"], list) {
                                if !c["env"].is_array() {
                                    c["env"] = json!([]);
                                }
                                if let Some(env) = c["env"].as_array_mut() {
                                    env.push(json!({"name": "JOB_COMPLETION_INDEX", "valueFrom": {"fieldRef": {"fieldPath": "metadata.annotations['batch.kubernetes.io/job-completion-index']"}}}));
                                }
                            }
                        }
                    }
                    match api::create(g, obj::res("pods"), &ns, pod) {
                        Ok(o) => {
                            let v = o.value();
                            Some((Arc::from(obj::key_of(obj::res("pods"), &v)), v))
                        }
                        Err((_, e)) => {
                            *failed.borrow_mut() = Some(s(&e["message"]).to_string());
                            None
                        }
                    }
                }).collect()
            });
            started = made.len() as i64;
            for (pk, v) in made {
                self.observe_own(&pk, &v, true);
            }
            if let Some(why) = failed.into_inner() {
                self.refused(k, &job, "Job", "batch/v1", &why);
            }
        }
        let still = if to_delete.is_empty() { active.len() as i64 + started } else { 0 };
        new_status["active"] = json!(still);
        new_status["succeeded"] = json!(succeeded_n);
        new_status["failed"] = json!(failed);
        new_status["ready"] = json!(if to_delete.is_empty() { ready } else { 0 });
        new_status["terminating"] = json!(0);
        new_status["uncountedTerminatedPods"] = json!({});
        if indexed {
            new_status["completedIndexes"] = json!(ranges(&done_indexes));
            if per_index.is_some() {
                new_status["failedIndexes"] = json!(ranges(&failed_indexes));
            }
        }
        new_status["conditions"] = json!(conditions);
        if new_status["conditions"].as_array().map_or(true, Vec::is_empty) {
            new_status.as_object_mut().map(|m| m.remove("conditions"));
        }
        for zero in ["active", "succeeded", "failed"] {
            if new_status[zero] == 0 {
                new_status.as_object_mut().map(|m| m.remove(zero));
            }
        }
        if *status != new_status {
            let st = self.st.clone();
            let k = k.to_string();
            st.write_async(|g| {
                if let Some(mut cur) = g.value(&k) {
                    cur["status"] = new_status;
                    g.put(&k, cur);
                }
            });
        }
    }

    /// Jobs whose deadline or time-to-live is due: looked at every tick.
    pub(super) fn jobs_due(&mut self) {
        let now = util::unix();
        // Those whose pod failure backoff is over make their pods.
        let over: Vec<String> = self.job_backoff.iter().filter(|(_, at)| **at <= now).map(|(k, _)| k.clone()).collect();
        for k in over {
            self.job_backoff.remove(&k);
            self.dirty_rs.insert(k);
        }
        // Only the Jobs with a time-to-live or a deadline are read: the others (their text
        // has neither field) have nothing due, and every Job was read at each pass, under the lock.
        let jobs: Vec<(String, Value)> = self.st.lock().list("jobs/").filter(|(_, o)| o.raw.contains("\"ttlSecondsAfterFinished\"") || o.raw.contains("\"activeDeadlineSeconds\""))
            .map(|(k, o)| (k.to_string(), o.value())).collect();
        for (k, job) in jobs {
            let finished_at = job["status"]["conditions"].as_array().into_iter().flatten()
                .find(|c| (c["type"] == "Complete" || c["type"] == "Failed") && c["status"] == "True").map(|c| util::epoch(s(&c["lastTransitionTime"])));
            match (finished_at, job["spec"]["ttlSecondsAfterFinished"].as_i64()) {
                (Some(at), Some(ttl)) if now - at >= ttl => self.remove(&k, &DelOpts::default()),
                (None, _) if job["spec"]["activeDeadlineSeconds"].is_i64() => drop(self.dirty_rs.insert(k)),
                _ => {}
            }
        }
        // Events live an hour, as the API server's --event-ttl: looked over once a minute.
        static SWEPT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
        if now - SWEPT.load(std::sync::atomic::Ordering::Relaxed) >= 60 {
            SWEPT.store(now, std::sync::atomic::Ordering::Relaxed);
            let old: Vec<String> = self.st.lock().list("events/").filter(|(_, o)| {
                // creationTimestamp is near the start of the text; no full parse of every event.
                let raw: &str = &o.raw;
                raw.find("\"creationTimestamp\":\"").map_or(false, |i| raw.get(i + 21..i + 41).map_or(false, |t| now - util::epoch(t) > 3600))
            }).map(|(k, _)| k.to_string()).collect();
            if !old.is_empty() {
                self.st.clone().write_async(move |g| {
                    for k in &old {
                        g.del(k);
                    }
                });
            }
        }
        // Namespaces still emptying.
        let ns: Vec<String> = self.dirty_ns_later.drain().collect();
        self.dirty_ns.extend(ns);
        // ReplicaSets waiting for their pods' minReadySeconds, workloads whose pods were refused
        // (those not refused since are no longer counted).
        let again = std::mem::take(&mut self.recheck);
        self.refused.retain(|k, _| again.contains(k));
        self.dirty_rs.extend(again);
        // CronJobs run on the clock.
        let crons: Vec<String> = self.st.lock().list("cronjobs/").map(|(k, _)| k.to_string()).collect();
        self.dirty_rs.extend(crons);
    }

    /// A CronJob: a Job at each time of its schedule, by its concurrency policy, and its history trimmed.
    pub(super) fn cronjob(&mut self, k: &str) {
        let Some(cj) = self.st.lock().value(k) else { return };
        if !cj["metadata"]["deletionTimestamp"].is_null() {
            return;
        }
        let (ns, name) = obj::split_key(k);
        let (ns, name) = (ns.to_string(), name.to_string());
        let uid = s(&cj["metadata"]["uid"]).to_string();
        let spec = &cj["spec"];
        let Some(sched) = Cron::parse(s(&spec["schedule"])) else {
            warn!("cronjob {ns}/{name}: cannot read the schedule {:?}", s(&spec["schedule"]));
            return;
        };
        // Its Jobs, by the owner index.
        let jobs: Vec<(String, Value)> = {
            let g = self.st.lock();
            self.deps.get(uid.as_str()).into_iter().flatten().filter(|k| k.starts_with("jobs/")).filter_map(|k| g.value(k).map(|v| (k.to_string(), v))).collect()
        };
        let finished = |j: &Value| j["status"]["conditions"].as_array().into_iter().flatten()
            .find(|c| (c["type"] == "Complete" || c["type"] == "Failed") && c["status"] == "True").map(|c| s(&c["type"]).to_string());
        let mut active: Vec<&(String, Value)> = jobs.iter().filter(|(_, j)| finished(j).is_none() && j["metadata"]["deletionTimestamp"].is_null()).collect();
        // Staggered: each time of the schedule is due a delay later, the same for this CronJob
        // at every run, so the CronJobs of one schedule do not all start in the same second.
        let delay = jitter(&ns, &name, &cj["metadata"]["annotations"][JITTER]);
        let now = util::unix() - delay;
        let last = cj["status"]["lastScheduleTime"].as_str().map(util::epoch).unwrap_or_else(|| util::epoch(s(&cj["metadata"]["creationTimestamp"])));
        // The latest scheduled time since the last one, not later than now.
        let due = sched.last_between(last, now);
        let late = spec["startingDeadlineSeconds"].as_i64().zip(due).map_or(false, |(d, t)| now - t > d);
        let mut new_status = cj["status"].clone();
        if !new_status.is_object() {
            new_status = json!({});
        }
        if let (Some(t), false, false) = (due, spec["suspend"] == true, late) {
            let policy = s(&spec["concurrencyPolicy"]);
            let go = match policy {
                "Forbid" => active.is_empty(),
                "Replace" => {
                    for (jk, _) in &active {
                        self.remove(jk, &DelOpts::default());
                    }
                    active.clear();
                    true
                }
                _ => true,
            };
            if go {
                let jt = &spec["jobTemplate"];
                let job_name = format!("{name}-{}", t / 60);
                let job = json!({"metadata": {"name": job_name, "labels": jt["metadata"]["labels"],
                    "annotations": {"batch.kubernetes.io/cronjob-scheduled-timestamp": util::stamp(t)},
                    "ownerReferences": [{"apiVersion": "batch/v1", "kind": "CronJob", "name": name, "uid": uid, "controller": true, "blockOwnerDeletion": true}]},
                    "spec": jt["spec"]});
                let st = self.st.clone();
                let ns2 = ns.clone();
                let made = st.write_async(|g| api::create(g, obj::res("jobs"), &ns2, job));
                if let Err((code, e)) = &made {
                    if *code != 409 {
                        warn!("cronjob {ns}/{name}: {}", e["message"]);
                    }
                }
                new_status["lastScheduleTime"] = json!(util::stamp(t));
            }
        }
        // History: the newest successful and failed Jobs kept, the rest removed.
        for (kind, limit) in [("Complete", spec["successfulJobsHistoryLimit"].as_i64().unwrap_or(3)), ("Failed", spec["failedJobsHistoryLimit"].as_i64().unwrap_or(1))] {
            let mut done: Vec<&(String, Value)> = jobs.iter().filter(|(_, j)| finished(j).as_deref() == Some(kind)).collect();
            done.sort_by_key(|(_, j)| std::cmp::Reverse(s(&j["metadata"]["creationTimestamp"]).to_string()));
            for (jk, _) in done.iter().skip(limit.max(0) as usize) {
                self.remove(jk, &DelOpts::default());
            }
            if kind == "Complete" {
                if let Some(t) = done.first().and_then(|(_, j)| j["status"]["completionTime"].as_str()) {
                    new_status["lastSuccessfulTime"] = json!(t);
                }
            }
        }
        let refs: Vec<Value> = jobs.iter().filter(|(_, j)| finished(j).is_none() && j["metadata"]["deletionTimestamp"].is_null()).map(|(_, j)| json!({
            "apiVersion": "batch/v1", "kind": "Job", "name": j["metadata"]["name"], "namespace": ns, "uid": j["metadata"]["uid"],
            "resourceVersion": j["metadata"]["resourceVersion"]})).collect();
        if refs.is_empty() {
            new_status.as_object_mut().map(|m| m.remove("active"));
        } else {
            new_status["active"] = json!(refs);
        }
        if cj["status"] != new_status {
            let st = self.st.clone();
            let k = k.to_string();
            st.write_async(|g| {
                if let Some(mut cur) = g.value(&k) {
                    cur["status"] = new_status;
                    g.put(&k, cur);
                }
            });
        }
    }
}

/// The opt-in to staggered starts (kubernetes#91652): the window a CronJob's delay is in.
pub const JITTER: &str = "kib.io/cronjob-jitter";

/// A CronJob's delay, in seconds: random but stable (a hash of its namespace and name), below
/// the window its annotation names (`90s`, `5m`, `1h30m`; at most a day); 0 without one.
pub fn jitter(ns: &str, name: &str, window: &Value) -> i64 {
    let Some(w) = window.as_str().and_then(duration).filter(|w| *w > 0) else { return 0 };
    let h = util::sha1(format!("{ns}/{name}").as_bytes());
    (u64::from_be_bytes(h[..8].try_into().unwrap_or_default()) % w.min(86400) as u64) as i64
}

/// Seconds of a duration as Go writes it, in hours, minutes and seconds (`1h30m`, `45s`).
fn duration(text: &str) -> Option<i64> {
    let (mut total, mut num) = (0i64, String::new());
    for c in text.trim().chars() {
        match c {
            '0'..='9' => num.push(c),
            'h' | 'm' | 's' if !num.is_empty() => {
                total = total.checked_add(num.parse::<i64>().ok()?.checked_mul(match c { 'h' => 3600, 'm' => 60, _ => 1 })?)?;
                num.clear();
            }
            _ => return None,
        }
    }
    num.is_empty().then_some(total).filter(|_| !text.trim().is_empty())
}

/// `0-2,5` from {0,1,2,5}: an indexed Job's completed indexes.
/// What a failed pod means to its Job, by the Job's podFailurePolicy: the first rule that
/// matches its containers' exit codes or its conditions; Count when none does.
#[derive(Debug, PartialEq)]
enum Action {
    Count,
    Ignore,
    FailIndex,
    /// The Job fails; why, for its condition.
    FailJob(String),
}

fn failure_action(policy: &Value, pod: &Value) -> Action {
    let exits: Vec<(&str, i64)> = ["initContainerStatuses", "containerStatuses"].iter()
        .flat_map(|f| pod["status"][*f].as_array().into_iter().flatten())
        .filter_map(|c| Some((c["name"].as_str()?, c["state"]["terminated"]["exitCode"].as_i64()?)))
        .collect();
    for rule in policy["rules"].as_array().into_iter().flatten() {
        let matched = if let Some(on) = rule["onExitCodes"].as_object() {
            let values: Vec<i64> = on.get("values").and_then(Value::as_array).into_iter().flatten().filter_map(Value::as_i64).collect();
            let name = on.get("containerName").and_then(Value::as_str);
            let not_in = on.get("operator").and_then(Value::as_str) == Some("NotIn");
            exits.iter().filter(|(n, _)| name.map_or(true, |w| w == *n)).find(|(_, code)| {
                if not_in { *code != 0 && !values.contains(code) } else { values.contains(code) }
            }).map(|(n, code)| format!("Container {n} for pod {}/{} failed with exit code {code}", s(&pod["metadata"]["namespace"]), s(&pod["metadata"]["name"])))
        } else if let Some(conds) = rule["onPodConditions"].as_array() {
            conds.iter().find(|w| pod["status"]["conditions"].as_array().into_iter().flatten()
                .any(|c| c["type"] == w["type"] && c["status"] == w["status"].as_str().unwrap_or("True")))
                .map(|w| format!("Pod {}/{} has condition {} matching FailJob rule", s(&pod["metadata"]["namespace"]), s(&pod["metadata"]["name"]), s(&w["type"])))
        } else {
            None
        };
        if let Some(msg) = matched {
            return match s(&rule["action"]) {
                "Ignore" => Action::Ignore,
                "FailIndex" => Action::FailIndex,
                "FailJob" => Action::FailJob(msg),
                _ => Action::Count,
            };
        }
    }
    Action::Count
}

/// The index of the first successPolicy rule the succeeded indexes meet.
fn success_policy(policy: &Value, done: &std::collections::BTreeSet<u32>) -> Option<usize> {
    policy["rules"].as_array()?.iter().position(|r| {
        let count = r["succeededCount"].as_u64();
        match r["succeededIndexes"].as_str() {
            Some(set) => {
                let want = parse_ranges(set);
                let have = want.iter().filter(|i| done.contains(i)).count() as u64;
                have >= count.unwrap_or(want.len() as u64)
            }
            None => count.map_or(false, |c| done.len() as u64 >= c),
        }
    })
}

/// "1,3-5" to {1, 3, 4, 5}.
fn parse_ranges(set: &str) -> std::collections::BTreeSet<u32> {
    set.split(',').filter_map(|p| {
        let (a, b) = p.trim().split_once('-').unwrap_or((p.trim(), p.trim()));
        Some(a.parse::<u32>().ok()?..=b.parse::<u32>().ok()?)
    }).flatten().collect()
}

fn ranges(set: &std::collections::BTreeSet<u32>) -> String {
    let mut out: Vec<String> = Vec::new();
    let mut it = set.iter().peekable();
    while let Some(&a) = it.next() {
        let mut b = a;
        while it.peek().map_or(false, |&&n| n == b + 1) {
            b = *it.next().unwrap_or(&b);
        }
        out.push(if a == b { a.to_string() } else { format!("{a}-{b}") });
    }
    out.join(",")
}

/// A standard 5-field cron schedule (minute hour day-of-month month day-of-week), in UTC,
/// with `*`, `*/n`, `a-b`, `a-b/n`, lists, month and day names, and the @hourly-style shortcuts.
pub struct Cron {
    fields: [Vec<bool>; 5],
    any_dom: bool,
    any_dow: bool,
}

impl Cron {
    pub fn parse(spec: &str) -> Option<Cron> {
        let spec = match spec.trim() {
            "@yearly" | "@annually" => "0 0 1 1 *",
            "@monthly" => "0 0 1 * *",
            "@weekly" => "0 0 * * 0",
            "@daily" | "@midnight" => "0 0 * * *",
            "@hourly" => "0 * * * *",
            s => s,
        };
        let parts: Vec<&str> = spec.split_whitespace().collect();
        if parts.len() != 5 {
            return None;
        }
        let ranges = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)];
        let names = |i: usize, t: &str| -> Option<u32> {
            const MONTHS: [&str; 12] = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
            const DAYS: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];
            let t = t.to_ascii_lowercase();
            match i {
                3 => MONTHS.iter().position(|m| *m == t).map(|p| p as u32 + 1),
                4 => DAYS.iter().position(|d| *d == t).map(|p| p as u32),
                _ => None,
            }.or_else(|| t.parse().ok())
        };
        let mut fields: [Vec<bool>; 5] = Default::default();
        for (i, part) in parts.iter().enumerate() {
            let (lo, hi) = ranges[i];
            let mut set = vec![false; hi as usize + 1];
            for item in part.split(',') {
                let (range, step) = match item.split_once('/') {
                    Some((r, st)) => (r, st.parse::<u32>().ok().filter(|s| *s > 0)?),
                    None => (item, 1),
                };
                let (a, b) = if range == "*" || range == "?" {
                    (lo, hi)
                } else if let Some((a, b)) = range.split_once('-') {
                    (names(i, a)?, names(i, b)?)
                } else {
                    let a = names(i, range)?;
                    (a, if item.contains('/') { hi } else { a })
                };
                if a < lo || b > hi || a > b {
                    return None;
                }
                let mut v = a;
                while v <= b {
                    set[v as usize] = true;
                    v += step;
                }
            }
            fields[i] = set;
        }
        if fields[4][7] {
            fields[4][0] = true; // 7 is Sunday too
        }
        Some(Cron { any_dom: parts[2] == "*" || parts[2] == "?", any_dow: parts[4] == "*" || parts[4] == "?", fields })
    }

    fn matches(&self, t: i64) -> bool {
        let (min, hour) = ((t / 60 % 60) as usize, (t / 3600 % 24) as usize);
        let days = t.div_euclid(86400);
        let dow = ((days + 4).rem_euclid(7)) as usize; // 1970-01-01 was a Thursday
        let (_, month, dom) = civil(days);
        let dom_ok = self.fields[2][dom as usize];
        let dow_ok = self.fields[4][dow];
        // As cron: when both day fields are restricted, either may match.
        let day_ok = match (self.any_dom, self.any_dow) {
            (true, true) => true,
            (true, false) => dow_ok,
            (false, true) => dom_ok,
            (false, false) => dom_ok || dow_ok,
        };
        self.fields[0][min] && self.fields[1][hour] && self.fields[3][month as usize] && day_ok
    }

    /// The latest minute after `after` and not after `now` that the schedule names.
    pub fn last_between(&self, after: i64, now: i64) -> Option<i64> {
        let mut t = now - now.rem_euclid(60);
        // A day of minutes at most: a CronJob that missed more is late anyway.
        let floor = (after + 1).max(now - 86400);
        while t >= floor {
            if t > after && self.matches(t) {
                return Some(t);
            }
            t -= 60;
        }
        None
    }
}

/// Year, month, day of a day count since 1970-01-01.
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// The wait before the next pod after `n` failures in a row: 10 s, doubled for each further
/// one, at most 10 minutes (upstream's DefaultJobPodFailureBackOff and its maximum).
pub(super) fn backoff_delay(n: u32) -> i64 {
    if n == 0 { 0 } else { (10i64 << (n - 1).min(10)).min(600) }
}

/// When a finished pod finished (upstream's getFinishedTime): its last container's end, else
/// its deletion, else its Ready condition's last change, else its start or creation (never
/// the time of asking, which would put the next pod off for ever); epoch seconds.
fn finished_at(pod: &Value) -> i64 {
    let time = |v: &Value| v.as_str().map(util::epoch).filter(|t| *t > 0);
    let ends = ["initContainerStatuses", "containerStatuses"].iter().flat_map(|f| pod["status"][*f].as_array().cloned().unwrap_or_default())
        .filter_map(|c| time(&c["state"]["terminated"]["finishedAt"])).max();
    ends.or_else(|| time(&pod["metadata"]["deletionTimestamp"]))
        .or_else(|| pod["status"]["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == "Ready").and_then(|c| time(&c["lastTransitionTime"])))
        .or_else(|| time(&pod["status"]["startTime"]))
        .or_else(|| time(&pod["metadata"]["creationTimestamp"]))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cron_schedules() {
        let every = Cron::parse("*/1 * * * *").unwrap();
        assert_eq!(every.last_between(0, 125), Some(120));
        let c = Cron::parse("30 2 * * mon-fri").unwrap();
        // 2026-12-14 is a Monday: 02:30 UTC that day.
        let monday = util::epoch("2026-12-14T02:30:00Z");
        assert!(c.matches(monday));
        assert!(!c.matches(monday + 86400 * 5)); // Saturday
        assert!(Cron::parse("61 * * * *").is_none());
        assert!(Cron::parse("@hourly").unwrap().matches(3600 * 5));
        assert_eq!(civil(util::epoch("2026-12-12T00:00:00Z") / 86400), (2026, 12, 12));
    }

    #[test]
    fn failure_policies_and_success_policies() {
        use super::{failure_action, parse_ranges, success_policy, Action};
        let policy = serde_json::json!({"rules": [
            {"action": "Ignore", "onPodConditions": [{"type": "DisruptionTarget"}]},
            {"action": "FailJob", "onExitCodes": {"containerName": "main", "operator": "In", "values": [42]}},
            {"action": "FailIndex", "onExitCodes": {"operator": "NotIn", "values": [1]}}]});
        let pod = |code: i64, cond: &str| serde_json::json!({"metadata": {"name": "p", "namespace": "n"}, "status": {
            "conditions": [{"type": cond, "status": "True"}], "containerStatuses": [{"name": "main", "state": {"terminated": {"exitCode": code}}}]}});
        assert_eq!(failure_action(&policy, &pod(1, "DisruptionTarget")), Action::Ignore);
        assert!(matches!(failure_action(&policy, &pod(42, "Ready")), Action::FailJob(_)));
        assert_eq!(failure_action(&policy, &pod(7, "Ready")), Action::FailIndex);
        assert_eq!(failure_action(&policy, &pod(1, "Ready")), Action::Count);
        assert_eq!(failure_action(&Value::Null, &pod(1, "Ready")), Action::Count);
        assert_eq!(parse_ranges("0,2-4"), [0, 2, 3, 4].into_iter().collect());
        let done = [0, 1, 3].into_iter().collect();
        let sp = serde_json::json!({"rules": [{"succeededIndexes": "0-2"}, {"succeededCount": 3}]});
        assert_eq!(success_policy(&sp, &done), Some(1));
        let sp = serde_json::json!({"rules": [{"succeededIndexes": "0-3", "succeededCount": 2}]});
        assert_eq!(success_policy(&sp, &done), Some(0));
    }

    #[test]
    fn cronjobs_are_staggered_by_a_stable_delay() {
        use serde_json::json;
        assert_eq!((duration("90s"), duration("5m"), duration("1h30m"), duration("2h")), (Some(90), Some(300), Some(5400), Some(7200)));
        assert_eq!((duration(""), duration("5"), duration("5x"), duration("m")), (None, None, None, None));
        assert_eq!(jitter("ns", "backup", &Value::Null), 0);
        assert_eq!(jitter("ns", "backup", &json!("soon")), 0);
        let d = jitter("ns", "backup", &json!("5m"));
        assert_eq!(d, jitter("ns", "backup", &json!("5m")), "stable");
        assert!((0..300).contains(&d));
        // Spread over the window: a hundred CronJobs do not share a few seconds.
        let delays: std::collections::BTreeSet<i64> = (0..100).map(|i| jitter("ns", &format!("job-{i}"), &json!("1h"))).collect();
        assert!(delays.len() > 90 && delays.iter().all(|d| (0..3600).contains(d)), "{delays:?}");
        assert!(*delays.last().unwrap() > 1800);
        // At most a day.
        assert!(jitter("ns", "backup", &json!("1000h")) < 86400);
        // Its run at 02:00 is due at 02:00 plus its delay (the controller looks at the clock
        // less the delay), still as the run of 02:00.
        let c = Cron::parse("0 2 * * *").unwrap();
        let two = util::epoch("2026-12-16T02:00:00Z");
        let due = |clock: i64| c.last_between(two - 3600, clock - d);
        assert_eq!((due(two + d - 1), due(two + d), due(two + d + 30)), (None, Some(two), Some(two)));
    }

    #[test]
    fn completed_index_ranges() {
        assert_eq!(ranges(&[0, 1, 2, 5, 7, 8].into_iter().collect()), "0-2,5,7-8");
    }
}
