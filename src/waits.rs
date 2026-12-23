//! The ends of many processes waited for by one thread: a container at rest, as most are most of
//! the time, then needs none of its own.
use std::collections::HashMap;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::{Mutex, OnceLock};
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

    /// `then` on a thread of its own once it is gone, waited for by none meanwhile.
    pub fn once_gone(self, then: impl FnOnce() + Send + 'static) {
        let waits = match WAITS.get_or_init(Waits::new) {
            Some(w) if self.fd.is_some() => w,
            // Gone already, or no such wait here: by the thread itself.
            _ => return run(Box::new(move || {
                self.gone(None);
                then()
            })),
        };
        let mut all = waits.all.lock().unwrap_or_else(|e| e.into_inner());
        let fd = self.fd.as_ref().map_or(-1, |f| f.as_raw_fd());
        // Its descriptor names it: no other has the same while it is open, that is while it is here.
        all.insert(fd, (self, Box::new(then)));
        let mut event = libc::epoll_event { events: libc::EPOLLIN as u32, u64: fd as u64 };
        if unsafe { libc::epoll_ctl(waits.poll.as_raw_fd(), libc::EPOLL_CTL_ADD, fd, &mut event) } != 0 {
            if let Some((its, then)) = all.remove(&fd) {
                run(Box::new(move || {
                    its.gone(None);
                    then()
                }));
            }
        }
    }
}

type Then = Box<dyn FnOnce() + Send>;

struct Waits {
    poll: OwnedFd,
    all: Mutex<HashMap<i32, (Followed, Then)>>,
}

/// None where the kernel refuses the poll: each wait has a thread then.
static WAITS: OnceLock<Option<Waits>> = OnceLock::new();

impl Waits {
    fn new() -> Option<Waits> {
        let poll = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if poll < 0 {
            return None;
        }
        let waits = Waits { poll: unsafe { OwnedFd::from_raw_fd(poll) }, all: Mutex::default() };
        std::thread::Builder::new().stack_size(128 << 10).spawn(|| if let Some(w) = WAITS.wait() { w.serve() }).ok()?;
        Some(waits)
    }

    fn serve(&self) {
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; 32];
        loop {
            let n = unsafe { libc::epoll_wait(self.poll.as_raw_fd(), events.as_mut_ptr(), events.len() as i32, -1) };
            for e in &events[..n.max(0) as usize] {
                let ended = self.all.lock().unwrap_or_else(|e| e.into_inner()).remove(&(e.u64 as i32));
                if let Some((its, then)) = ended {
                    // Reaped, and its descriptor closed, which takes it out of the poll.
                    its.gone(Some(Duration::ZERO));
                    drop(its);
                    run(then);
                }
            }
        }
    }
}

/// On a thread of its own; the machine out of threads, as soon as it has one.
fn run(what: Then) {
    let what = std::sync::Arc::new(Mutex::new(Some(what)));
    loop {
        let its = what.clone();
        let started = std::thread::Builder::new().stack_size(512 << 10).spawn(move || {
            let what = its.lock().unwrap_or_else(|e| e.into_inner()).take();
            if let Some(what) = what {
                what()
            }
        });
        match started {
            Ok(_) => return,
            Err(_) => std::thread::sleep(Duration::from_millis(100)),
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
            Followed::new(pid).once_gone(move || tx.send(pid).unwrap());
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
}
