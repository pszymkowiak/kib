//! What stays while a container's command runs: kib's init in the container (crate::init), and on
//! the node the holder of a command that is PID 1 itself (crate::pid1), give their place to this
//! program once the command is started. It writes the command's output to the log, passes signals
//! on, reaps orphans, and leaves the exit code.
//!
//! A program of its own, of a few KiB, since every container of the node has one: kib itself
//! would hold some 400 KiB in each, what its start writes to memory, before anything it does.
//! Hence no standard library, no heap and no thread. Compiled by build.rs, carried in kib
//! (crate::rt::HOLD).
#![no_std]
#![no_main]

mod relay;

use core::ptr::{null, null_mut};
use core::sync::atomic::{AtomicBool, AtomicI32, Ordering::Relaxed};
use relay::{digits, Entries, Log, Relay, PART};

/// The C library's, and Linux's numbers: x86_64, arm64, riscv64 and armv7 (little-endian musl).
mod c {
    #[repr(C)]
    pub struct PollFd {
        pub fd: i32,
        pub events: i16,
        pub revents: i16,
    }
    #[repr(C)]
    pub struct Time {
        pub sec: i64,
        pub nano: isize,
    }
    #[repr(C, align(8))]
    pub struct SigSet(pub [u8; 128]);
    #[repr(C)]
    pub struct SockAddrUn {
        pub family: u16,
        pub path: [u8; 108],
    }
    #[repr(C)]
    pub struct IoVec {
        pub base: *mut u8,
        pub len: usize,
    }
    /// The kernel's layout, whose lengths are the C library's too on a little-endian machine.
    #[repr(C)]
    pub struct MsgHdr {
        pub name: *mut u8,
        pub name_len: usize,
        pub iov: *mut IoVec,
        pub iov_len: usize,
        pub control: *mut u8,
        pub control_len: usize,
        pub flags: i32,
    }
    /// A control message with one file descriptor.
    #[repr(C)]
    pub struct Control {
        pub len: usize,
        pub level: i32,
        pub kind: i32,
        pub fd: i32,
        #[cfg(target_pointer_width = "64")]
        pub pad: i32,
    }
    pub const POLLIN: i16 = 1;
    pub const POLLOUT: i16 = 4;
    pub const EINTR: i32 = 4;
    pub const EAGAIN: i32 = 11;
    pub const SIGTERM: i32 = 15;
    pub const SIGCHLD: i32 = 17;
    pub const SIG_BLOCK: i32 = 0;
    pub const SIG_SETMASK: i32 = 2;
    pub const WNOHANG: i32 = 1;
    pub const O_WRONLY: i32 = 1;
    pub const O_RDWR: i32 = 2;
    pub const O_CREAT: i32 = 0o100;
    pub const O_EXCL: i32 = 0o200;
    pub const O_NONBLOCK: i32 = 0o4000;
    pub const O_CLOEXEC: i32 = 0o2000000;
    pub const F_GETFL: i32 = 3;
    pub const F_SETFL: i32 = 4;
    pub const TIOCSWINSZ: usize = 0x5414;
    pub const AF_UNIX: i32 = 1;
    pub const SOCK_STREAM: i32 = 1;
    pub const SOCK_CLOEXEC: i32 = O_CLOEXEC;
    pub const SOL_SOCKET: i32 = 1;
    pub const SCM_RIGHTS: i32 = 1;
    pub const MSG_CMSG_CLOEXEC: i32 = 0x4000_0000;
    pub const REALTIME: i32 = 0;
    pub const MONOTONIC: i32 = 1;
    pub const PR_CAP_AMBIENT: i32 = 47;
    pub const PR_CAP_AMBIENT_CLEAR_ALL: usize = 4;
    #[cfg(target_arch = "x86_64")]
    pub const SYS_CAPGET: isize = 125;
    #[cfg(target_arch = "x86_64")]
    pub const SYS_CAPSET: isize = 126;
    #[cfg(any(target_arch = "aarch64", target_arch = "riscv64"))]
    pub const SYS_CAPGET: isize = 90;
    #[cfg(any(target_arch = "aarch64", target_arch = "riscv64"))]
    pub const SYS_CAPSET: isize = 91;
    #[cfg(target_arch = "arm")]
    pub const SYS_CAPGET: isize = 184;
    #[cfg(target_arch = "arm")]
    pub const SYS_CAPSET: isize = 185;

    #[link(name = "c")]
    extern "C" {
        pub fn _exit(code: i32) -> !;
        pub fn __errno_location() -> *mut i32;
        pub fn read(fd: i32, buf: *mut u8, n: usize) -> isize;
        pub fn write(fd: i32, buf: *const u8, n: usize) -> isize;
        pub fn open(path: *const u8, flags: i32, ...) -> i32;
        pub fn close(fd: i32) -> i32;
        pub fn dup2(from: i32, to: i32) -> i32;
        pub fn pipe2(fds: *mut i32, flags: i32) -> i32;
        pub fn fork() -> i32;
        pub fn execvp(file: *const u8, argv: *const *const u8) -> i32;
        pub fn prctl(option: i32, arg2: usize, arg3: usize, arg4: usize, arg5: usize) -> i32;
        pub fn syscall(number: isize, ...) -> isize;
        pub fn unlink(path: *const u8) -> i32;
        pub fn fcntl(fd: i32, cmd: i32, ...) -> i32;
        pub fn ioctl(fd: i32, request: usize, ...) -> i32;
        pub fn kill(pid: i32, sig: i32) -> i32;
        pub fn waitpid(pid: i32, status: *mut i32, options: i32) -> i32;
        pub fn signal(sig: i32, handler: extern "C" fn(i32)) -> usize;
        pub fn sigemptyset(set: *mut SigSet) -> i32;
        pub fn sigaddset(set: *mut SigSet, sig: i32) -> i32;
        pub fn sigdelset(set: *mut SigSet, sig: i32) -> i32;
        pub fn sigprocmask(how: i32, set: *const SigSet, old: *mut SigSet) -> i32;
        pub fn ppoll(fds: *mut PollFd, n: usize, timeout: *const Time, mask: *const SigSet) -> i32;
        pub fn poll(fds: *mut PollFd, n: usize, timeout: i32) -> i32;
        pub fn clock_gettime(clock: i32, to: *mut Time) -> i32;
        pub fn socket(domain: i32, kind: i32, protocol: i32) -> i32;
        pub fn connect(fd: i32, addr: *const SockAddrUn, len: u32) -> i32;
        pub fn recvmsg(fd: i32, msg: *mut MsgHdr, flags: i32) -> isize;
    }
}

#[panic_handler]
fn panic(_: &core::panic::PanicInfo) -> ! {
    say(b"kib-init: a defect of its own\n");
    unsafe { c::_exit(255) }
}

// ARM32 EABI's compiler_builtins ships .ARM.extab unwind entries referencing this symbol even under panic=abort.
#[cfg(target_arch = "arm")]
#[no_mangle]
pub extern "C" fn rust_eh_personality() {}

fn errno() -> i32 {
    unsafe { *c::__errno_location() }
}

fn say(text: &[u8]) {
    unsafe { c::write(2, text.as_ptr(), text.len()) };
}

/// Why the command did not start, as the C library words it for what an image or a pod gets wrong.
fn cannot_run(command: *const u8, why: i32) {
    say(b"kib-init: cannot run ");
    say_cstr(command);
    let mut other = *b": error 000";
    for (at, by) in [(8, 100), (9, 10), (10, 1)] {
        other[at] += (why / by % 10) as u8;
    }
    say(match why {
        2 => b": No such file or directory",
        7 => b": Argument list too long",
        8 => b": Exec format error (another architecture's program, or a script without #!)",
        12 => b": Cannot allocate memory",
        13 => b": Permission denied",
        20 => b": Not a directory",
        _ => &other,
    });
    say(b"\n");
}

fn say_cstr(mut s: *const u8) {
    let start = s;
    while unsafe { *s } != 0 {
        s = unsafe { s.add(1) };
    }
    let len = s as usize - start as usize;
    unsafe { c::write(2, start, len) };
}

/// Empties inheritable (and with them ambient) capabilities so the container's command does not
/// inherit what the init held to survive its own start as a non-root user.
fn capabilities_not_inherited() {
    let mut head = [0x2008_0522u32, 0];
    let mut sets = [[0u32; 3]; 2];
    unsafe {
        if c::syscall(c::SYS_CAPGET, head.as_mut_ptr(), sets.as_mut_ptr()) != 0 || (sets[0][2] == 0 && sets[1][2] == 0) {
            return;
        }
        sets[0][2] = 0;
        sets[1][2] = 0;
        if c::syscall(c::SYS_CAPSET, head.as_mut_ptr(), sets.as_ptr()) != 0 {
            c::prctl(c::PR_CAP_AMBIENT, c::PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0);
        }
    }
}

/// Milliseconds of the clock that only goes forward.
fn now() -> i64 {
    let mut t = c::Time { sec: 0, nano: 0 };
    unsafe { c::clock_gettime(c::MONOTONIC, &mut t) };
    t.sec * 1000 + t.nano as i64 / 1_000_000
}

/// The command, while it runs, and the signal SIGTERM is for it.
static COMMAND: AtomicI32 = AtomicI32::new(0);
static STOP_SIGNAL: AtomicI32 = AtomicI32::new(c::SIGTERM);
/// A child ended (SIGCHLD); kib asked to park, or to go on (crate::init::park_signal).
static ENDED: AtomicBool = AtomicBool::new(false);
static ASKED: AtomicBool = AtomicBool::new(false);

/// kib asks for a stop with SIGTERM: the command gets the image's stop signal. Others pass as they are.
extern "C" fn pass_on(sig: i32) {
    let command = COMMAND.load(Relaxed);
    if command > 0 {
        unsafe {
            let at = c::__errno_location();
            let was = *at;
            c::kill(command, if sig == c::SIGTERM { STOP_SIGNAL.load(Relaxed) } else { sig });
            *at = was;
        }
    }
}

extern "C" fn wake(sig: i32) {
    if sig == c::SIGCHLD { &ENDED } else { &ASKED }.store(true, Relaxed);
}

/// The log: this process's own output. What it does not take is lost.
struct Output;

impl Log for Output {
    fn write(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            match unsafe { c::write(1, bytes.as_ptr(), bytes.len()) } {
                n if n > 0 => bytes = &bytes[n as usize..],
                n if n < 0 && errno() == c::EINTR => {}
                _ => return,
            }
        }
    }

    fn now(&mut self) -> (i64, u32) {
        let mut t = c::Time { sec: 0, nano: 0 };
        unsafe { c::clock_gettime(c::REALTIME, &mut t) };
        (t.sec, (t.nano / 1000) as u32)
    }
}

/// The buffers, all zeroes: in memory, page by page, only once the command writes something.
struct Buffers {
    read: [u8; PART],
    entries: Entries,
    streams: [Relay; 2],
    input: [u8; 4096],
}

static mut BUFFERS: Buffers = Buffers { read: [0; PART], entries: Entries::new(), streams: [Relay::new(), Relay::new()], input: [0; 4096] };

/// Where the exit code goes when its path is longer than a stack buffer.
static mut EXIT: [u8; 4096] = [0; 4096];

/// Copies a NUL-terminated path into `stack` (avoiding a fault of `EXIT` for short paths), else `EXIT`.
fn copy_exit(src: *const u8, stack: &mut [u8; 512]) -> *const u8 {
    let mut len = 0;
    while unsafe { *src.add(len) } != 0 {
        len += 1;
    }
    let dst: &mut [u8] = if len < stack.len() { stack } else { unsafe { &mut *(&raw mut EXIT) } };
    let n = len.min(dst.len() - 1);
    for i in 0..n {
        dst[i] = unsafe { *src.add(i) };
    }
    dst[n] = 0;
    dst.as_ptr()
}

/// Zeroes arguments in place so only the program's name stays in `/proc/self/cmdline`.
fn hide(args: &[*const u8]) {
    for &a in args {
        let mut p = a as *mut u8;
        while unsafe { *p } != 0 {
            unsafe { *p = 0 };
            p = unsafe { p.add(1) };
        }
    }
}

/// How it is run:
/// - Direct start (as `/.kib/init`, without starting kib itself):
///   `NAME -r STOP_SIGNAL PASSED_ON PARK_SIGNAL EXIT CMD [ARG...]`
///   Starts `CMD [ARG...]` with its output piped and stays to relay it, pass signals on, reap
///   orphans and write `EXIT`. With `STOP_SIGNAL == 0` (`pid1`), execs `CMD` in place.
/// - Hold an already started command (`kib pid1-hold`, or `kib` init for a TTY):
///   `NAME NAME COMMAND STOP_SIGNAL PASSED_ON PARK_SIGNAL STDOUT STDERR TERMINAL SIZES EXIT`
#[no_mangle]
extern "C" fn main(argc: i32, argv: *const *const u8) -> i32 {
    let args = unsafe { core::slice::from_raw_parts(argv, argc.max(0) as usize) };
    let mut exit_buf = [0u8; 512];
    if args.len() >= 7 && unsafe { *args[1] == b'-' && *args[1].add(1) == b'r' && *args[1].add(2) == 0 } {
        return start_and_hold(args, &mut exit_buf);
    }
    let mut n = [0i64; 8];
    if args.len() != 11
        || !n[..2].iter_mut().zip(&args[2..4]).all(|(n, a)| number(*a).map(|v| *n = v).is_some())
        || !n[3..].iter_mut().zip(&args[5..10]).all(|(n, a)| number(*a).map(|v| *n = v).is_some())
    {
        say(b"kib-init: hold: run by kib alone\n");
        return 2;
    }
    let Some(passed) = mask(args[4]) else {
        say(b"kib-init: hold: run by kib alone\n");
        return 2;
    };
    let [command, stop, _, park, stdout, stderr, terminal, sizes] = n;
    let exit = copy_exit(args[10], &mut exit_buf);
    hide(&args[2..]);
    COMMAND.store(command as i32, Relaxed);
    STOP_SIGNAL.store(stop as i32, Relaxed);
    let (waiting, _) = signals(passed, park as i32);
    let mut hold = Hold { command: command as i32, waiting, out: [stdout as i32, stderr as i32], terminal: Terminal::new(terminal as i32, sizes as i32) };
    let code = hold.until_the_end();
    leave(exit, code);
    if stop == 0 { 0 } else { code }
}

/// Direct start mode: spawns the container's command (or execs it in place when `stop == 0`), then
/// holds it until its end without execing a second binary.
fn start_and_hold(args: &[*const u8], exit_buf: &mut [u8; 512]) -> i32 {
    let (Some(stop), Some(passed), Some(park)) = (number(args[2]), mask(args[3]), number(args[4])) else {
        say(b"kib-init: hold: run by kib alone\n");
        return 2;
    };
    let cmd = &args[6..];
    if stop == 0 {
        capabilities_not_inherited();
        unsafe { c::execvp(cmd[0], cmd.as_ptr()) };
        cannot_run(cmd[0], errno());
        return 127;
    }
    let exit = copy_exit(args[5], exit_buf);
    let (waiting, before) = signals(passed, park as i32);
    let (mut out_p, mut err_p) = ([-1i32; 2], [-1i32; 2]);
    unsafe {
        if c::pipe2(out_p.as_mut_ptr(), c::O_CLOEXEC) != 0 || c::pipe2(err_p.as_mut_ptr(), c::O_CLOEXEC) != 0 {
            say(b"kib-init: pipe failed\n");
            leave(exit, 127);
            return 127;
        }
        let pid = c::fork();
        if pid < 0 {
            say(b"kib-init: fork failed\n");
            leave(exit, 127);
            return 127;
        }
        if pid == 0 {
            c::dup2(out_p[1], 1);
            c::dup2(err_p[1], 2);
            for fd in [out_p[0], out_p[1], err_p[0], err_p[1]] {
                if fd > 2 {
                    c::close(fd);
                }
            }
            c::sigprocmask(c::SIG_SETMASK, &before, null_mut());
            capabilities_not_inherited();
            c::execvp(cmd[0], cmd.as_ptr());
            cannot_run(cmd[0], errno());
            c::_exit(127);
        }
        c::close(out_p[1]);
        c::close(err_p[1]);
        hide(&args[1..]);
        COMMAND.store(pid, Relaxed);
        STOP_SIGNAL.store(stop as i32, Relaxed);
        let mut hold = Hold { command: pid, waiting, out: [out_p[0], err_p[0]], terminal: Terminal::new(-1, -1) };
        let code = hold.until_the_end();
        leave(exit, code);
        code
    }
}

fn mask(at: *const u8) -> Option<u64> {
    if unsafe { *at == b'-' } {
        return number(at).map(|n| n as u64);
    }
    let digit = |b: u8| b.is_ascii_digit().then(|| (b - b'0') as u64);
    unsafe {
        let mut p = at;
        let mut n = digit(*p)?;
        loop {
            p = p.add(1);
            match *p {
                0 => return Some(n),
                b => n = n.checked_mul(10)?.checked_add(digit(b)?)?,
            }
        }
    }
}

fn number(mut at: *const u8) -> Option<i64> {
    let digit = |b: u8| b.is_ascii_digit().then(|| (b - b'0') as i64);
    unsafe {
        let minus = *at == b'-';
        at = at.add(minus as usize);
        let mut n = digit(*at)?;
        loop {
            at = at.add(1);
            match *at {
                0 => return Some(if minus { -n } else { n }),
                b => n = n.checked_mul(10)?.checked_add(digit(b)?)?,
            }
        }
    }
}

/// Takes the signals, blocked but while it waits for something: none is missed between a look at
/// what came and the sleep after it. Returns `(waiting, before)`: what is blocked while waiting,
/// and the mask that was in force before (restored in a child spawned directly).
fn signals(passed: u64, park: i32) -> (c::SigSet, c::SigSet) {
    let (mut ours, mut before) = (c::SigSet([0; 128]), c::SigSet([0; 128]));
    unsafe {
        c::sigemptyset(&mut ours);
        for sig in 1..=64 {
            let handler = match sig {
                s if s == c::SIGCHLD || s == park => wake as extern "C" fn(i32),
                s if passed >> (s - 1) & 1 == 1 => pass_on,
                _ => continue,
            };
            c::sigaddset(&mut ours, sig);
            c::signal(sig, handler);
        }
        c::sigprocmask(c::SIG_BLOCK, &ours, &mut before);
        let mut waiting = c::SigSet(before.0);
        for sig in (1..=64).filter(|s| *s == c::SIGCHLD || *s == park || passed >> (s - 1) & 1 == 1) {
            c::sigdelset(&mut waiting, sig);
        }
        (waiting, before)
    }
}

/// The exit code for kib outside, in a file made anew: never through a link the container left.
fn leave(path: *const u8, code: i32) {
    let mut text = [0u8; 3];
    digits(&mut text, code as u64);
    let zeroes = text[..2].iter().take_while(|b| **b == b'0').count();
    unsafe {
        c::unlink(path);
        let f = c::open(path, c::O_WRONLY | c::O_CREAT | c::O_EXCL | c::O_CLOEXEC, 0o644);
        if f >= 0 {
            c::write(f, text[zeroes..].as_ptr(), 3 - zeroes);
            c::close(f);
        }
    }
}

struct Hold {
    command: i32,
    waiting: c::SigSet,
    /// The command's stdout and stderr, or its terminal's other side as the first; -1 once at their end.
    out: [i32; 2],
    terminal: Terminal,
}

impl Hold {
    /// Until a signal comes, one of `fds` has something or is at its end, or `deadline`.
    fn wait(&self, fds: &mut [c::PollFd], deadline: Option<i64>) {
        let left = deadline.map(|d| (d - now()).max(0)).map(|ms| c::Time { sec: ms / 1000, nano: (ms % 1000 * 1_000_000) as isize });
        let mut n = unsafe { c::ppoll(fds.as_mut_ptr(), fds.len(), left.as_ref().map_or(null(), |t| t), &self.waiting) };
        let refused = n < 0 && errno() != c::EINTR;
        if n > 0 || refused {
            // It takes signals only when it has to wait: never, with a command that writes without
            // end. They are taken here.
            let mut ours = c::SigSet([0; 128]);
            unsafe {
                c::sigprocmask(c::SIG_SETMASK, &self.waiting, &mut ours);
                if refused {
                    // A seccomp profile of the user's may know poll alone: what a signal says just
                    // before it is seen a moment later.
                    n = c::poll(fds.as_mut_ptr(), fds.len(), deadline.map_or(100, |d| (d - now()).clamp(0, 100)) as i32);
                    if n < 0 && errno() != c::EINTR {
                        say(b"kib-init: hold: neither ppoll nor poll is allowed here (seccomp?)\n");
                        c::_exit(255);
                    }
                }
                c::sigprocmask(c::SIG_SETMASK, &ours, null_mut());
            }
        }
        // Interrupted, what it says of them means nothing.
        if n < 0 {
            fds.iter_mut().for_each(|p| p.revents = 0);
        }
    }

    /// Follows the command until its end: its exit code, or 128 and the signal that ended it.
    fn until_the_end(&mut self) -> i32 {
        // The only reference there is: nothing else runs, and the signals' handlers do not use it.
        // Untouched until the command actually writes, so an idle container faults none of BUFFERS.
        let Buffers { read, entries, streams, input } = unsafe { &mut *(&raw mut BUFFERS) };
        let tty = self.terminal.fd >= 0;
        let mut code = None;
        // What the command wrote last is in the log before the exit is known (a moment at most:
        // what it left running may hold its output open).
        let mut until = None;
        loop {
            // One that ended before the signal was waited for is found here too.
            if code.is_none() {
                code = self.reap();
                until = code.map(|_| now() + 300);
            }
            if code.is_none() && ASKED.swap(false, Relaxed) {
                code = self.park();
                until = code.map(|_| now());
            }
            if let Some(code) = code {
                if self.out == [-1; 2] || until.is_some_and(|t| t <= now()) {
                    for i in 0..2 {
                        streams[i].end(i == 1, entries, &mut Output);
                    }
                    return code;
                }
            }
            let [a, b] = self.out.map(|fd| c::PollFd { fd, events: c::POLLIN, revents: 0 });
            let [input_from, sizes] = self.terminal.polled();
            let mut fds = [a, b, input_from, sizes];
            if self.terminal.waits() {
                fds[0].events |= c::POLLOUT;
            }
            self.wait(&mut fds, until);
            for i in 0..2 {
                if fds[i].revents & !c::POLLOUT == 0 {
                    continue;
                }
                match unsafe { c::read(self.out[i], read.as_mut_ptr(), PART) } {
                    n if n > 0 => streams[i].take(&read[..n as usize], i == 1, i == 0 && tty, entries, &mut Output),
                    n if n < 0 && matches!(errno(), c::EINTR | c::EAGAIN) => {}
                    _ => {
                        streams[i].end(i == 1, entries, &mut Output);
                        self.out[i] = -1;
                    }
                }
            }
            self.terminal.go_on(input, fds[2].revents != 0, fds[3].revents != 0);
        }
    }

    /// Reaps the children that ended: the command's exit code, or 128 and the signal that ended
    /// it, once it is one of them.
    fn reap(&self) -> Option<i32> {
        ENDED.store(false, Relaxed);
        loop {
            let mut status = 0;
            let code = match unsafe { c::waitpid(-1, &mut status, c::WNOHANG) } {
                0 => return None,
                pid if pid == self.command => if status & 0x7f == 0 { status >> 8 & 0xff } else { 128 + (status & 0x7f) },
                pid if pid < 0 && errno() != c::EINTR => 255, // no child at all: it is gone, how is not known
                _ => continue,
            };
            // Its number may be another's from now on.
            COMMAND.store(0, Relaxed);
            return Some(code);
        }
    }

    /// CRIU dumps only what the container's own mounts reach, and this process's output is the
    /// node's log file, opened outside: on kib's signal the output is held (nothing is read, the
    /// command's pipes fill), stdin, stdout and stderr become the container's /dev/null, and kib,
    /// told so, checkpoints; at its second signal the log comes back over the socket (after a
    /// restore, the new container's log). The command's exit code, when it ends meanwhile.
    fn park(&mut self) -> Option<i32> {
        // kib must be there before the log is let go: it is the one to give it back.
        let told = to_kib()?;
        unsafe {
            let null = c::open(c"/dev/null".as_ptr().cast(), c::O_RDWR | c::O_CLOEXEC);
            if null < 0 {
                c::close(told);
                return None;
            }
            for fd in 0..3 {
                c::dup2(null, fd);
            }
            c::close(null);
            c::write(told, b"parked".as_ptr(), 6);
            c::close(told);
        }
        // Until kib gives the log back; without it for 5 minutes (kib gone: a dump takes seconds),
        // the output goes on into /dev/null rather than holding the command up any longer.
        let deadline = now() + 300_000;
        while now() < deadline {
            self.wait(&mut [], Some(deadline));
            if ENDED.load(Relaxed) {
                if let code @ Some(_) = self.reap() {
                    return code;
                }
            }
            if ASKED.swap(false, Relaxed) {
                let Some(s) = to_kib() else { continue };
                let log = received(s);
                unsafe {
                    c::close(s);
                    if let Some(log) = log {
                        c::dup2(log, 1);
                        c::dup2(log, 2);
                        c::close(log);
                        return None;
                    }
                }
            }
        }
        None
    }
}

/// A connection to kib, which listens in the container's /.kib while it checkpoints.
fn to_kib() -> Option<i32> {
    // crate::init::PARK_SOCKET
    let path = b"/.kib/ckpt.sock";
    let mut addr = c::SockAddrUn { family: c::AF_UNIX as u16, path: [0; 108] };
    addr.path[..path.len()].copy_from_slice(path);
    unsafe {
        let s = c::socket(c::AF_UNIX, c::SOCK_STREAM | c::SOCK_CLOEXEC, 0);
        if s >= 0 && c::connect(s, &addr, (2 + path.len() + 1) as u32) != 0 {
            c::close(s);
            return None;
        }
        (s >= 0).then_some(s)
    }
}

/// The file descriptor sent over a socket (crate::rt::send_fd).
fn received(s: i32) -> Option<i32> {
    let mut data = [0u8; 16];
    let mut iov = c::IoVec { base: data.as_mut_ptr(), len: data.len() };
    let mut control = c::Control {
        len: 0,
        level: 0,
        kind: 0,
        fd: -1,
        #[cfg(target_pointer_width = "64")]
        pad: 0,
    };
    let size = core::mem::size_of::<c::Control>();
    let mut msg = c::MsgHdr { name: null_mut(), name_len: 0, iov: &mut iov, iov_len: 1, control: (&raw mut control).cast(), control_len: size, flags: 0 };
    let got = unsafe { c::recvmsg(s, &mut msg, c::MSG_CMSG_CLOEXEC) };
    (got >= 0 && msg.control_len != 0 && control.level == c::SOL_SOCKET && control.kind == c::SCM_RIGHTS && control.fd >= 0).then_some(control.fd)
}

/// The command's terminal, of which this process has the other side: this process's stdin goes to
/// it (the FIFO of `stdin: true`, whose end is an end of input, ^D, as a terminal has it), and the
/// sizes the node writes in `/.kib/resize` (`columns rows` a line).
struct Terminal {
    /// -1: the command has none.
    fd: i32,
    sizes: i32,
    /// stdin is still read.
    input: bool,
    /// What was read of it and the terminal has not taken yet: where it starts and ends.
    left: (usize, usize),
    /// The line of sizes being read: its numbers, how many, and whether the last is still going on.
    line: ([u32; 2], usize, bool),
}

impl Terminal {
    fn new(fd: i32, sizes: i32) -> Terminal {
        if fd >= 0 {
            // It may not take all that is written to it: the command's output is read meanwhile.
            unsafe { c::fcntl(fd, c::F_SETFL, c::fcntl(fd, c::F_GETFL) | c::O_NONBLOCK) };
        }
        Terminal { fd, sizes, input: fd >= 0, left: (0, 0), line: ([0; 2], 0, false) }
    }

    /// There is input that the terminal is to take.
    fn waits(&self) -> bool {
        self.left.0 < self.left.1
    }

    /// Its stdin, when more of it can be taken, and its sizes.
    fn polled(&self) -> [c::PollFd; 2] {
        [if self.input && !self.waits() { 0 } else { -1 }, self.sizes].map(|fd| c::PollFd { fd, events: c::POLLIN, revents: 0 })
    }

    fn go_on(&mut self, buf: &mut [u8; 4096], input: bool, sizes: bool) {
        if input {
            match unsafe { c::read(0, buf.as_mut_ptr(), buf.len()) } {
                n if n > 0 => self.left = (0, n as usize),
                n if n < 0 && matches!(errno(), c::EINTR | c::EAGAIN) => {}
                n => {
                    self.input = false;
                    // The end of a FIFO; of /dev/null, there was no input to end.
                    if n == 0 && is_fifo() {
                        buf[0] = 4;
                        self.left = (0, 1);
                    }
                }
            }
        }
        if self.waits() {
            let bytes = &buf[self.left.0..self.left.1];
            match unsafe { c::write(self.fd, bytes.as_ptr(), bytes.len()) } {
                n if n > 0 => self.left.0 += n as usize,
                n if n < 0 && matches!(errno(), c::EINTR | c::EAGAIN) => {}
                _ => {
                    self.input = false;
                    self.left = (0, 0);
                }
            }
        }
        if sizes {
            let mut b = [0u8; 64];
            match unsafe { c::read(self.sizes, b.as_mut_ptr(), b.len()) } {
                n if n > 0 => b[..n as usize].iter().for_each(|b| self.size(*b)),
                n if n < 0 && errno() == c::EINTR => {}
                _ => self.sizes = -1,
            }
        }
    }

    /// One character of the sizes.
    fn size(&mut self, b: u8) {
        let (numbers, count, going_on) = &mut self.line;
        if b.is_ascii_digit() {
            if !*going_on {
                *going_on = true;
                *count += 1;
            }
            if let Some(n) = numbers.get_mut(*count - 1) {
                *n = (*n * 10 + (b - b'0') as u32).min(u16::MAX as u32);
            }
            return;
        }
        *going_on = false;
        if b == b'\n' {
            if *count >= 2 {
                // Rows, columns, and their pixels, not known.
                let size = [numbers[1] as u16, numbers[0] as u16, 0, 0];
                unsafe { c::ioctl(self.fd, c::TIOCSWINSZ, size.as_ptr()) };
            }
            self.line = ([0; 2], 0, false);
        }
    }
}

/// Whether stdin is a FIFO: only a file that cannot be moved in says so of itself (ESPIPE), and
/// neither /dev/null nor a file does.
fn is_fifo() -> bool {
    extern "C" {
        fn lseek(fd: i32, by: i64, from: i32) -> i64;
    }
    unsafe { lseek(0, 0, 1) < 0 }
}
