//! Many waits by one thread, each for a process's end or a time: a container at rest, as most are
//! most of the time, then needs none of its own. What there is to do then is done by a few threads
//! that take turns, more of them only while all are at work.
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

/// A process followed to its end: itself, not one that is given its pid later. It need not be our
/// child.
pub struct Followed {
    pub pid: u32,
    /// None when it was gone already.
    fd: Option<OwnedFd>,
}

impl Followed {
    pub fn new(pid: u32) -> Followed {
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0) } as i32;
        Followed { pid, fd: (fd >= 0).then(|| unsafe { OwnedFd::from_raw_fd(fd) }) }
    }

    /// Waits for its end, for at most `within`: whether it is gone. Our child is reaped then.
    pub fn gone(&self, within: Option<Duration>) -> bool {
        let Some(fd) = &self.fd else { return true };
        let deadline = within.map(|w| Instant::now() + w);
        let mut p = libc::pollfd { fd: fd.as_raw_fd(), events: libc::POLLIN, revents: 0 };
        loop {
            // Rounded up: a wait of less than a millisecond is one.
            let left = deadline.map_or(-1, |d| d.saturating_duration_since(Instant::now()).as_micros().div_ceil(1000).min(i32::MAX as u128) as i32);
            match unsafe { libc::poll(&mut p, 1, left) } {
                0 => return false,
                n if n < 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) => {}
                _ => break,
            }
        }
        unsafe { libc::waitpid(self.pid as libc::pid_t, std::ptr::null_mut(), libc::WNOHANG) };
        true
    }

    /// `then` once it is gone, or `within` is over: with it, and whether it is gone. No thread waits
    /// for it alone meanwhile.
    pub fn once(self, within: Option<Duration>, then: impl FnOnce(Followed, bool) + Send + 'static) {
        let Some((waits, fd)) = WAITS.get_or_init(Waits::new).as_ref().zip(self.fd.as_ref().map(|f| f.as_raw_fd())) else {
            // Gone already, or no such wait here: by the thread itself.
            return hand(Box::new(move || {
                let gone = self.gone(within);
                then(self, gone)
            }));
        };
        let at = within.and_then(|w| Instant::now().checked_add(w));
        let mut list = locked(&waits.list);
        // Its descriptor names it: no other has the same while it is open, that is while it is here.
        list.all.insert(fd, (self, at, Box::new(then)));
        if let Some(at) = at {
            list.due.insert((at, fd));
            if list.due.first() == Some(&(at, fd)) {
                waits.wake_at(at);
            }
        }
        let mut event = libc::epoll_event { events: libc::EPOLLIN as u32, u64: fd as u64 };
        if unsafe { libc::epoll_ctl(waits.poll.as_raw_fd(), libc::EPOLL_CTL_ADD, fd, &mut event) } != 0 {
            if let Some((its, then)) = list.take(fd) {
                hand(Box::new(move || {
                    let gone = its.gone(within);
                    then(its, gone)
                }));
            }
        }
    }
}

type Then = Box<dyn FnOnce(Followed, bool) + Send>;

struct Waits {
    poll: OwnedFd,
    /// Rings at the first of the times.
    timer: OwnedFd,
    list: Mutex<List>,
}

#[derive(Default)]
struct List {
    all: HashMap<i32, (Followed, Option<Instant>, Then)>,
    due: BTreeSet<(Instant, i32)>,
}

impl List {
    fn take(&mut self, fd: i32) -> Option<(Followed, Then)> {
        let (its, at, then) = self.all.remove(&fd)?;
        if let Some(at) = at {
            self.due.remove(&(at, fd));
        }
        Some((its, then))
    }
}

/// None where the kernel refuses it: each wait has a thread then.
static WAITS: OnceLock<Option<Waits>> = OnceLock::new();

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Waits {
    fn new() -> Option<Waits> {
        let own = |fd: i32| (fd >= 0).then(|| unsafe { OwnedFd::from_raw_fd(fd) });
        let poll = own(unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) })?;
        let timer = own(unsafe { libc::timerfd_create(libc::CLOCK_MONOTONIC, libc::TFD_CLOEXEC | libc::TFD_NONBLOCK) })?;
        let mut event = libc::epoll_event { events: libc::EPOLLIN as u32, u64: timer.as_raw_fd() as u64 };
        if unsafe { libc::epoll_ctl(poll.as_raw_fd(), libc::EPOLL_CTL_ADD, timer.as_raw_fd(), &mut event) } != 0 {
            return None;
        }
        std::thread::Builder::new().stack_size(128 << 10).spawn(|| if let Some(w) = WAITS.wait() { w.serve() }).ok()?;
        Some(Waits { poll, timer, list: Mutex::default() })
    }

    fn wake_at(&self, at: Instant) {
        // Zero would disarm it.
        let left = at.saturating_duration_since(Instant::now()).max(Duration::from_nanos(1));
        let mut spec: libc::itimerspec = unsafe { std::mem::zeroed() };
        spec.it_value.tv_sec = left.as_secs().min(1 << 30) as _;
        spec.it_value.tv_nsec = left.subsec_nanos() as _;
        unsafe { libc::timerfd_settime(self.timer.as_raw_fd(), 0, &spec, std::ptr::null_mut()) };
    }

    fn serve(&self) {
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; 32];
        loop {
            let n = unsafe { libc::epoll_wait(self.poll.as_raw_fd(), events.as_mut_ptr(), events.len() as i32, -1) };
            let mut over = Vec::new();
            let mut list = locked(&self.list);
            for e in &events[..n.max(0) as usize] {
                let fd = e.u64 as i32;
                if fd == self.timer.as_raw_fd() {
                    let mut rang = 0u64;
                    unsafe { libc::read(fd, (&raw mut rang).cast(), 8) };
                } else if list.all.get(&fd).is_some_and(|(its, ..)| its.gone(Some(Duration::ZERO))) {
                    over.extend(list.take(fd).map(|w| (w, true)));
                }
            }
            let now = Instant::now();
            while let Some((at, fd)) = list.due.first().copied() {
                if at > now {
                    self.wake_at(at);
                    break;
                }
                over.extend(list.take(fd).map(|w| (w, false)));
            }
            for ((its, then), gone) in over {
                if let Some(fd) = &its.fd {
                    unsafe { libc::epoll_ctl(self.poll.as_raw_fd(), libc::EPOLL_CTL_DEL, fd.as_raw_fd(), std::ptr::null_mut()) };
                }
                hand(Box::new(move || then(its, gone)));
            }
        }
    }
}

type Task = Box<dyn FnOnce() + Send>;

/// What is to be done, and the threads that wait for some, the last one that did something at the
/// end. It is the first called again: the others, of a busier moment, then end, where by turns
/// each would have had something to do now and then, for ever.
struct Hands {
    tasks: VecDeque<Task>,
    idle: Vec<Arc<Condvar>>,
}

static HANDS: Mutex<Hands> = Mutex::new(Hands { tasks: VecDeque::new(), idle: Vec::new() });

/// How long a thread waits for more to do before it ends: longer than a probe's usual period.
const IDLE: Duration = Duration::from_secs(15);
/// And before it gives its free memory back.
const SOON: Duration = Duration::from_secs(2);

/// `what` at once, by a thread that waits for something to do, or else a new one.
pub fn hand(what: Task) {
    let mut q = locked(&HANDS);
    q.tasks.push_back(what);
    if let Some(last) = q.idle.pop() {
        return last.notify_one();
    }
    drop(q);
    // The machine out of threads: as soon as it has one, unless another took it meanwhile.
    while std::thread::Builder::new().stack_size(512 << 10).spawn(work).is_err() {
        std::thread::sleep(Duration::from_millis(100));
        if locked(&HANDS).tasks.is_empty() {
            return;
        }
    }
}

fn work() {
    let me = Arc::new(Condvar::new());
    // Not called yet, it is still among those that wait.
    let waits = |q: &mut Hands| q.idle.iter().any(|c| Arc::ptr_eq(c, &me));
    let mut q = locked(&HANDS);
    loop {
        if let Some(what) = q.tasks.pop_front() {
            drop(q);
            what();
            q = locked(&HANDS);
            continue;
        }
        q.idle.push(me.clone());
        q = me.wait_timeout_while(q, SOON, waits).unwrap_or_else(|e| e.into_inner()).0;
        if !waits(&mut q) {
            continue;
        }
        drop(q);
        crate::heap::rest();
        q = me.wait_timeout_while(locked(&HANDS), IDLE - SOON, waits).unwrap_or_else(|e| e.into_inner()).0;
        if waits(&mut q) {
            q.idle.retain(|c| !Arc::ptr_eq(c, &me));
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    /// Each end is told once, soon, whatever the order; one that is gone already too.
    #[test]
    fn what_is_to_be_done_at_an_end_is_done_then() {
        let (tx, rx) = std::sync::mpsc::channel();
        let mut all: Vec<_> = (0..20).map(|_| Command::new("sleep").arg("600").spawn().unwrap()).collect();
        let mut dead = Command::new("true").spawn().unwrap();
        dead.wait().unwrap();
        for pid in all.iter().map(|c| c.id()).chain([dead.id()]) {
            let tx = tx.clone();
            Followed::new(pid).once(None, move |its, gone| {
                assert!(gone && its.pid == pid);
                tx.send(pid).unwrap()
            });
        }
        let soon = Duration::from_secs(5);
        assert_eq!(rx.recv_timeout(soon).unwrap(), dead.id());
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err(), "the others run");
        for i in [7, 0, 19] {
            all[i].kill().unwrap();
            assert_eq!(rx.recv_timeout(soon).unwrap(), all[i].id());
        }
        let mut left: Vec<u32> = all.iter_mut().enumerate().filter(|(i, _)| ![7, 0, 19].contains(i)).map(|(_, c)| {
            c.kill().unwrap();
            c.id()
        }).collect();
        let mut told: Vec<u32> = left.iter().map(|_| rx.recv_timeout(soon).unwrap()).collect();
        (left.sort(), told.sort());
        assert_eq!(told, left);
        assert!(rx.try_recv().is_err());
    }

    /// A time that comes first is told at that time, and the process followed on from there.
    #[test]
    fn a_time_may_come_before_the_end() {
        let (tx, rx) = std::sync::mpsc::channel();
        let mut c = Command::new("sleep").arg("600").spawn().unwrap();
        fn again(its: Followed, left: u32, tx: std::sync::mpsc::Sender<(u32, bool)>) {
            its.once((left > 0).then_some(Duration::from_millis(20)), move |its, gone| {
                tx.send((left, gone)).unwrap();
                if !gone {
                    again(its, left - 1, tx);
                }
            });
        }
        // A later time, armed before, does not hide the sooner ones; nor is it told once its own is over.
        let far = tx.clone();
        let mut other = Command::new("sleep").arg("600").spawn().unwrap();
        Followed::new(other.id()).once(Some(Duration::from_secs(3600)), move |_, gone| far.send((99, gone)).unwrap());
        let begun = Instant::now();
        again(Followed::new(c.id()), 3, tx);
        let soon = Duration::from_secs(5);
        for left in [3, 2, 1] {
            assert_eq!(rx.recv_timeout(soon).unwrap(), (left, false));
        }
        assert!(begun.elapsed() >= Duration::from_millis(60) && begun.elapsed() < Duration::from_secs(2), "{:?}", begun.elapsed());
        c.kill().unwrap();
        assert_eq!(rx.recv_timeout(soon).unwrap(), (0, true));
        other.kill().unwrap();
        assert_eq!(rx.recv_timeout(soon).unwrap(), (99, true));
    }

    /// One that takes long holds up no other.
    #[test]
    fn long_work_holds_up_no_other() {
        let (tx, rx) = std::sync::mpsc::channel();
        for i in 0..8 {
            let tx = tx.clone();
            hand(Box::new(move || {
                if i < 7 {
                    std::thread::sleep(Duration::from_secs(2));
                }
                tx.send(i).unwrap();
            }));
        }
        assert_eq!(rx.recv_timeout(Duration::from_secs(1)).unwrap(), 7);
    }
}
