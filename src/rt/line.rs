//! The pods that start on a node, by turns.
//!
//! To start, a pod takes a thread, a few processes and a dozen mounts, and the kernel does the
//! mounts of the whole machine one at a time, going through every thread there is for each
//! container (pivot_root). Hundreds of pods given to a node at once, as when it comes back or in a
//! large rollout, each started on its own, were so many threads that every start had to go through:
//! by turns, all of them run sooner. Those that wait have no thread yet.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use super::lock;

/// Pods that start at once, at most.
const AT_ONCE: usize = 16;
/// When no start gets through for so long, as many more begin: those that hang (a mount of a
/// server that does not answer, a network plugin that waits) do not hold the others back.
const PATIENCE: Duration = Duration::from_secs(2);

pub(super) struct Line {
    s: Mutex<State>,
    /// A place was given back.
    left: Condvar,
    most: usize,
    patience: Duration,
}

/// Begins a pod's start, with its place: none, when it no longer has to wait for one.
type Start = Box<dyn FnOnce(Option<Place>) + Send>;

#[derive(Default)]
struct State {
    /// The places taken. Those of the rounds before, given up as hung, are not counted any more.
    taken: usize,
    round: u64,
    /// How many were given back since the start.
    back: u64,
    waiting: VecDeque<(String, Start)>,
    /// A thread lets the waiting ones in; there is one only while some wait.
    kept: bool,
}

/// A pod's place among those that start, given back when dropped: once a container of it was
/// started, or as soon as it waits for anything else (an image, a Secret, a volume).
pub(super) struct Place {
    line: Arc<Line>,
    round: u64,
}

impl Default for Line {
    fn default() -> Line {
        Line::of(AT_ONCE, PATIENCE)
    }
}

impl Line {
    fn of(most: usize, patience: Duration) -> Line {
        Line { s: Mutex::default(), left: Condvar::new(), most, patience }
    }

    /// Runs `go` once there is a place for the pod `uid`: now, on this thread, or later, on
    /// another. It is to return at once, the start itself being on a thread of its own.
    pub(super) fn enter(self: &Arc<Line>, uid: &str, go: impl FnOnce(Option<Place>) + Send + 'static) {
        let mut s = lock(&self.s);
        if s.waiting.is_empty() && s.taken < self.most {
            s.taken += 1;
            let place = Place { line: self.clone(), round: s.round };
            drop(s);
            return go(Some(place));
        }
        s.waiting.push_back((uid.into(), Box::new(go)));
        if !std::mem::replace(&mut s.kept, true) {
            drop(s);
            let line = self.clone();
            if std::thread::Builder::new().stack_size(256 << 10).spawn(move || line.keep()).is_err() {
                self.keep(); // no thread to be had: by this one
            }
        }
    }

    /// The pod waits no more, if it did: it goes, and has little left to do.
    pub(super) fn pass(&self, uid: &str) {
        let mut s = lock(&self.s);
        let Some((_, go)) = s.waiting.iter().position(|(u, _)| u == uid).and_then(|i| s.waiting.remove(i)) else { return };
        drop(s);
        go(None);
    }

    #[cfg(test)]
    pub(super) fn free(&self) -> bool {
        lock(&self.s).taken < self.most
    }

    /// Lets those that wait in, in their order, until none is left.
    fn keep(self: &Arc<Line>) {
        let mut s = lock(&self.s);
        let (mut back, mut since) = (s.back, Instant::now());
        while !s.waiting.is_empty() {
            if s.back != back {
                (back, since) = (s.back, Instant::now());
            }
            if s.taken >= self.most {
                if let Some(rest) = self.patience.checked_sub(since.elapsed()).filter(|r| !r.is_zero()) {
                    s = self.left.wait_timeout(s, rest).unwrap_or_else(|e| e.into_inner()).0;
                    continue;
                }
                (s.taken, s.round, since) = (0, s.round + 1, Instant::now());
            }
            let Some((_, go)) = s.waiting.pop_front() else { break };
            s.taken += 1;
            let place = Place { line: self.clone(), round: s.round };
            drop(s);
            go(Some(place));
            s = lock(&self.s);
        }
        s.kept = false;
        s.waiting = VecDeque::new();
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut s = lock(&self.line.s);
        if s.round == self.round {
            s.taken -= 1;
        }
        s.back += 1;
        if s.kept {
            self.line.left.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    fn wait_for(what: impl Fn() -> bool) {
        let begun = Instant::now();
        while !what() {
            assert!(begun.elapsed() < Duration::from_secs(20), "waited too long");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn pods_start_by_turns_in_their_order() {
        let line = Arc::new(Line::of(4, Duration::from_secs(60)));
        let (now, most, order) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)), Arc::new(Mutex::new(Vec::new())));
        for i in 0..200 {
            let (now, most, order) = (now.clone(), most.clone(), order.clone());
            line.enter("u", move |place| {
                lock(&order).push(i);
                most.fetch_max(now.fetch_add(1, SeqCst) + 1, SeqCst);
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(1));
                    now.fetch_sub(1, SeqCst);
                    drop(place);
                });
            });
        }
        wait_for(|| lock(&order).len() == 200 && lock(&line.s).taken == 0 && !lock(&line.s).kept);
        assert_eq!(*lock(&order), (0..200).collect::<Vec<_>>());
        assert_eq!(most.load(SeqCst), 4);
        // Nobody waits: the next one goes at once, by the thread that brings it.
        let me = std::thread::current().id();
        line.enter("u", move |_place| assert_eq!(std::thread::current().id(), me));
        assert_eq!(lock(&line.s).taken, 0);
    }

    #[test]
    fn starts_that_hang_do_not_hold_the_others() {
        let line = Arc::new(Line::of(2, Duration::from_millis(50)));
        let held = Arc::new(Mutex::new(Vec::new()));
        for _ in 0..7 {
            let held = held.clone();
            line.enter("u", move |place| lock(&held).push(place)); // never gives its place back
        }
        assert_eq!(lock(&held).len(), 2);
        let begun = Instant::now();
        wait_for(|| lock(&held).len() == 7 && !lock(&line.s).kept);
        assert!(begun.elapsed() >= Duration::from_millis(140), "two at a time: {:?}", begun.elapsed());
        // The places of the rounds before are not counted twice as they come back at last.
        assert_eq!(lock(&line.s).taken, 1);
        lock(&held).clear();
        let s = lock(&line.s);
        assert_eq!((s.taken, s.back), (0, 7));
    }

    #[test]
    fn one_that_need_not_start_any_more_does_not_wait() {
        let line = Arc::new(Line::of(1, Duration::from_secs(60)));
        let went = Arc::new(Mutex::new(Vec::new()));
        for uid in ["a", "b", "c"] {
            let went = went.clone();
            line.enter(uid, move |place| lock(&went).push((uid, place)));
        }
        line.pass("b");
        line.pass("a"); // it started: nothing to do
        let of = |went: &Vec<(&'static str, Option<Place>)>| went.iter().map(|(uid, place)| (*uid, place.is_some())).collect::<Vec<_>>();
        assert_eq!(of(&lock(&went)), [("a", true), ("b", false)]);
        let a = lock(&went).remove(0);
        drop(a);
        wait_for(|| lock(&went).len() == 2);
        assert_eq!(of(&lock(&went)), [("b", false), ("c", true)]);
    }
}
