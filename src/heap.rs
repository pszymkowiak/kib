//! The heap's memory, given to the allocator on small pages. Where the machine gives huge ones to
//! all (`always`, Debian's setting), or to who asks (mimalloc does), a few bytes in use hold 2 MiB,
//! and the kernel gathers into huge pages again what the allocator gave back: on a homelab's nodes
//! a container's init took 2.4 MiB for 0.4, and the agent up to three times what it uses.
//!
//! It is asked of the heap alone: PR_SET_THP_DISABLE, mimalloc's own way, would be the pods'
//! processes' too, who inherit it. And before the allocator's start: it takes its first gigabyte
//! then, before main, and a huge page once given stays.
use libc::{c_int, c_void};
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

extern "C" {
    fn mi_process_init();
    fn mi_collect(force: bool);
    fn mi_manage_os_memory_ex(start: *mut c_void, size: usize, committed: bool, pinned: bool, zero: bool, numa: c_int, exclusive: bool, id: *mut *mut c_void) -> bool;
}

/// Run by the C library before main, and before mimalloc's own, of priority 101.
#[used]
#[link_section = ".init_array.00100"]
static BEFORE_MAIN: extern "C" fn() = small_pages;

/// What the allocator would take at first by itself. What goes past it is a server's with much to
/// hold, on pages as the machine has them.
const FIRST: usize = 1 << 30;

/// Without a heap yet: system calls only. Where any is refused the allocator does as it would.
extern "C" fn small_pages() {
    unsafe {
        // Addresses only, a page takes memory once written to; but where the kernel promises no
        // more than it has (overcommit_memory 2) a page counts once it may be written to: the
        // allocator then asks for it as it needs it.
        let mut mode = 0u8;
        let f = libc::open(c"/proc/sys/vm/overcommit_memory".as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC);
        if f >= 0 {
            libc::read(f, (&raw mut mode).cast(), 1);
            libc::close(f);
        }
        let strict = mode == b'2';
        let access = if strict { libc::PROT_NONE } else { libc::PROT_READ | libc::PROT_WRITE };
        let at = libc::mmap(std::ptr::null_mut(), FIRST, access, libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE, -1, 0);
        if at == libc::MAP_FAILED {
            return;
        }
        // Refused by a kernel without huge pages, which gives none either.
        libc::madvise(at, FIRST, libc::MADV_NOHUGEPAGE);
        mi_process_init();
        if !mi_manage_os_memory_ex(at, FIRST, !strict, false, true, -1, false, std::ptr::null_mut()) {
            libc::munmap(at, FIRST);
        }
    }
}

/// Before a thread sleeps for long: the pages it keeps to allocate from, free, go back to the
/// others and to the machine. The allocator does it by itself only as the thread allocates, or
/// ends: some 200 KiB each, for the threads that wait for a container's end.
pub fn rest() {
    unsafe { mi_collect(true) };
}

/// A socket whose reader rests once it is kept waiting: most of a server's threads, and of an
/// agent's, wait for the next request or event of a connection, for minutes. A read gives up
/// after `patience`, unless the socket is given another timeout: it is then as that says.
pub struct Waiting {
    tcp: TcpStream,
    patience: Duration,
}

/// How long a reader waits before it rests: not between the requests of a busy connection.
const SOON: Duration = Duration::from_secs(2);

impl Waiting {
    pub fn new(tcp: TcpStream, patience: Duration) -> io::Result<Waiting> {
        tcp.set_read_timeout(Some(SOON.min(patience)))?;
        Ok(Waiting { tcp, patience })
    }
}

impl Read for Waiting {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let got = self.tcp.read(buf);
        if !matches!(&got, Err(e) if e.kind() == io::ErrorKind::WouldBlock) || self.patience <= SOON || self.tcp.read_timeout()? != Some(SOON) {
            return got;
        }
        rest();
        self.tcp.set_read_timeout(Some(self.patience - SOON))?;
        let got = self.tcp.read(buf);
        self.tcp.set_read_timeout(Some(SOON))?;
        got
    }
}

impl Write for Waiting {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.tcp.write(buf)
    }
    fn write_vectored(&mut self, bufs: &[io::IoSlice]) -> io::Result<usize> {
        self.tcp.write_vectored(bufs)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What comes late is read, as what comes at once; nothing at all is a timeout, at the
    /// patience given or at the timeout set since.
    #[test]
    fn a_reader_kept_waiting_reads_on() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut from = TcpStream::connect(l.local_addr().unwrap()).unwrap();
        let mut at = Waiting::new(l.accept().unwrap().0, SOON * 2).unwrap();
        let mut b = [0u8; 8];
        from.write_all(b"soon").unwrap();
        assert_eq!(at.read(&mut b).unwrap(), 4);
        let late = std::thread::spawn(move || {
            std::thread::sleep(SOON + Duration::from_millis(300));
            from.write_all(b"later").unwrap();
            from
        });
        assert_eq!(at.read(&mut b).unwrap(), 5);
        let _open = late.join().unwrap();
        let gave_up_after = |at: &mut Waiting| {
            let begun = std::time::Instant::now();
            assert_eq!(at.read(&mut [0u8; 8]).unwrap_err().kind(), io::ErrorKind::WouldBlock);
            begun.elapsed()
        };
        let took = gave_up_after(&mut at);
        assert!(took >= SOON * 2 - Duration::from_millis(50) && took < SOON * 3, "{took:?}");
        at.tcp.set_read_timeout(Some(Duration::from_millis(15))).unwrap();
        assert!(gave_up_after(&mut at) < SOON);
        // One of little patience does not wait for longer than that.
        let mut hasty = Waiting::new(at.tcp, Duration::from_millis(100)).unwrap();
        assert!(gave_up_after(&mut hasty) < SOON);
    }

    /// The heap, of this thread and of another, is in memory the kernel makes no huge page of.
    #[test]
    fn the_heap_is_on_small_pages() {
        if !std::path::Path::new("/sys/kernel/mm/transparent_hugepage/enabled").exists() {
            return;
        }
        let here = Box::new([7u8; 100]);
        let there = std::thread::spawn(|| Box::new([7u8; 5000])).join().unwrap();
        let smaps = std::fs::read_to_string("/proc/self/smaps").unwrap();
        for at in [here.as_ptr() as usize, there.as_ptr() as usize] {
            let hex = |s: &str| usize::from_str_radix(s, 16).ok();
            let holds = |l: &str| l.split(' ').next().and_then(|r| r.split_once('-')).and_then(|(a, b)| Some(hex(a)? <= at && at < hex(b)?)) == Some(true);
            // The flags of its mapping: nh is no huge page.
            let flags = smaps.lines().skip_while(|l| !holds(l)).find(|l| l.starts_with("VmFlags:")).unwrap();
            assert!(flags.split(' ').any(|f| f == "nh"), "{flags}");
        }
    }
}
