//! A pod's network, asked of the kernel itself (rtnetlink): its namespace, an interface on the
//! node's network (a macvlan in bridge mode on the node's dummy bus, or a veth pair on a bridge
//! when one was made before), its MTU, its address and its route. What `ip` does, without starting
//! it twice for each pod.
use std::ffi::CString;
use std::fs::{self, File};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::time::Duration;

/// Where the named network namespaces are, `ip netns`'s own place.
const NETNS: &str = "/run/netns";
/// In a veth's data: the other end.
const VETH_INFO_PEER: u16 = 1;
/// In a macvlan's data: its mode, and bridge mode (peers on the same bus talk directly).
const IFLA_MACVLAN_MODE: u16 = 1;
const MACVLAN_MODE_BRIDGE: u32 = 4;

/// One request, its attributes as they are added.
struct Request(Vec<u8>);

impl Request {
    /// `head`: the fixed part of its type (ifinfomsg, ifaddrmsg, rtmsg).
    fn new(kind: u16, flags: i32, head: &[u8]) -> Request {
        let mut b = vec![0u8; 16];
        b[4..6].copy_from_slice(&kind.to_ne_bytes());
        b[6..8].copy_from_slice(&((libc::NLM_F_REQUEST | libc::NLM_F_ACK | flags) as u16).to_ne_bytes());
        b.extend_from_slice(head);
        Request(b)
    }

    fn with(mut self, attribute: u16, value: &[u8]) -> Request {
        self.add(attribute, |b| b.extend_from_slice(value));
        self
    }

    /// An attribute, its value written by `value`: other attributes, or bytes.
    fn add(&mut self, attribute: u16, value: impl FnOnce(&mut Vec<u8>)) {
        put(&mut self.0, attribute, value);
    }

    fn done(mut self) -> Vec<u8> {
        let len = (self.0.len() as u32).to_ne_bytes();
        self.0[..4].copy_from_slice(&len);
        self.0
    }
}

pub fn put(b: &mut Vec<u8>, attribute: u16, value: impl FnOnce(&mut Vec<u8>)) {
    let at = b.len();
    b.extend_from_slice(&[0; 4]);
    value(b);
    let len = (b.len() - at) as u16;
    b[at..at + 2].copy_from_slice(&len.to_ne_bytes());
    b[at + 2..at + 4].copy_from_slice(&attribute.to_ne_bytes());
    b.resize(b.len().next_multiple_of(4), 0);
}

/// An ifinfomsg: the interface `index` (0: by its name), set up when `up`.
fn interface(index: u32, up: bool) -> [u8; 16] {
    let mut b = [0u8; 16];
    b[4..8].copy_from_slice(&index.to_ne_bytes());
    let up = (if up { libc::IFF_UP as u32 } else { 0 }).to_ne_bytes();
    b[8..12].copy_from_slice(&up);
    b[12..16].copy_from_slice(&up);
    b
}

fn name(n: &str) -> Vec<u8> {
    [n.as_bytes(), &[0]].concat()
}

/// A netlink socket in the network namespace the thread is in.
struct Kernel(OwnedFd);

impl Kernel {
    fn open() -> io::Result<Kernel> {
        let fd = unsafe { libc::socket(libc::AF_NETLINK, libc::SOCK_RAW | libc::SOCK_CLOEXEC, libc::NETLINK_ROUTE) };
        if fd < 0 { Err(io::Error::last_os_error()) } else { Ok(Kernel(unsafe { OwnedFd::from_raw_fd(fd) })) }
    }

    /// The requests, each done once the one before it is: the first error, and what it was for.
    fn ask(&self, requests: Vec<(&str, Request)>) -> Result<(), String> {
        for (what, r) in requests {
            self.one(&r.done()).map_err(|e| format!("network: {what}: {e}"))?;
        }
        Ok(())
    }

    fn one(&self, request: &[u8]) -> io::Result<()> {
        let fd = self.0.as_raw_fd();
        if unsafe { libc::send(fd, request.as_ptr().cast(), request.len(), 0) } < 0 {
            return Err(io::Error::last_os_error());
        }
        let mut b = [0u8; 4096];
        loop {
            let n = unsafe { libc::recv(fd, b.as_mut_ptr().cast(), b.len(), 0) };
            if n < 0 {
                match io::Error::last_os_error() {
                    e if e.kind() == io::ErrorKind::Interrupted => continue,
                    e => return Err(e),
                }
            }
            if let Some(code) = answer(&b[..n as usize]) {
                return if code == 0 { Ok(()) } else { Err(io::Error::from_raw_os_error(-code)) };
            }
        }
    }
}

/// The code of the kernel's answer (0, or an error number below it), if that is one.
fn answer(b: &[u8]) -> Option<i32> {
    let kind = u16::from_ne_bytes(b.get(4..6)?.try_into().ok()?);
    (kind == libc::NLMSG_ERROR as u16).then(|| i32::from_ne_bytes(b.get(16..20).and_then(|c| c.try_into().ok()).unwrap_or([0xff; 4])))
}

fn index_of(interface: &str) -> Result<u32, String> {
    let n = CString::new(interface).map_err(|e| e.to_string())?;
    match unsafe { libc::if_nametoindex(n.as_ptr()) } {
        0 => Err(format!("network: {interface}: {}", io::Error::last_os_error())),
        i => Ok(i),
    }
}

/// What a pod's network is made of.
pub struct Wire<'a> {
    /// The name of its namespace, and of the node's end of the pair.
    pub name: &'a str,
    pub bridge: &'a str,
    pub mac: [u8; 6],
    pub ip: std::net::Ipv4Addr,
    pub prefix: u8,
    pub gateway: std::net::Ipv4Addr,
    /// The largest packet of both ends.
    pub mtu: u32,
}

/// Makes it, its namespace too unless that is there (a pod in a user namespace of its own has one,
/// owned by it).
pub fn wire(w: &Wire) -> Result<(), String> {
    aside(|| wire_here(w))
}

/// Gives a pod that runs another MTU: its own interface first, then the node's end if it is a veth.
pub fn set_mtu(name: &str, mtu: u32) -> Result<(), String> {
    let to = |interface_there: u32| Request::new(libc::RTM_NEWLINK, 0, &interface(interface_there, false)).with(libc::IFLA_MTU, &mtu.to_ne_bytes());
    aside(|| {
        let node = Kernel::open().map_err(failed("netlink"))?;
        let link = index_of(name).ok();
        enter(name)?;
        Kernel::open().map_err(failed("netlink"))?.ask(vec![("eth0's MTU", to(index_of("eth0")?))])?;
        match link {
            Some(link) => node.ask(vec![("its MTU", to(link))]),
            None => Ok(()),
        }
    })
}

/// A neighbour the node knows for good, by its MAC address, and learns nothing of.
pub fn neighbour(interface: &str, ip: std::net::Ipv4Addr, mac: [u8; 6]) -> Result<(), String> {
    // linux/neighbour.h
    const PERMANENT: u16 = 0x80;
    const DST: u16 = 1;
    const LLADDR: u16 = 2;
    let mut head = [0u8; 12];
    head[0] = libc::AF_INET as u8;
    head[4..8].copy_from_slice(&index_of(interface)?.to_ne_bytes());
    head[8..10].copy_from_slice(&PERMANENT.to_ne_bytes());
    let r = Request::new(libc::RTM_NEWNEIGH, libc::NLM_F_CREATE | libc::NLM_F_REPLACE, &head).with(DST, &ip.octets()).with(LLADDR, &mac);
    Kernel::open().map_err(failed("netlink"))?.ask(vec![("a neighbour", r)])
}

/// In a thread of its own, which ends in a pod's namespace.
pub fn aside(work: impl FnOnce() -> Result<(), String> + Send) -> Result<(), String> {
    std::thread::scope(|s| {
        std::thread::Builder::new().stack_size(64 << 10).spawn_scoped(s, work).map_err(|e| format!("network: {e}"))?
            .join().unwrap_or_else(|_| Err("network: failed".into()))
    })
}

fn failed(what: &str) -> impl Fn(io::Error) -> String + '_ {
    move |e| format!("network: {what}: {e}")
}

/// The thread, in the namespace of that name.
pub fn enter(name: &str) -> Result<File, String> {
    let ns = File::open(Path::new(NETNS).join(name)).map_err(failed(name))?;
    if unsafe { libc::setns(ns.as_raw_fd(), libc::CLONE_NEWNET) } != 0 {
        return Err(failed(name)(io::Error::last_os_error()));
    }
    Ok(ns)
}

/// What a pod's macvlan is called as it is made. Before Linux 6.15 the kernel looks for the name
/// asked for in the namespace of who asks, not in the one the interface is made in: `eth0` was
/// refused on every machine that has an `eth0` of its own.
const UNNAMED: &str = "kib-new";

/// The dummy bus behind `bridge`, when the node uses macvlan instead of a Linux bridge: looked up
/// in this network namespace by name, never through /sys (which may be another namespace's).
fn bus_of(bridge: &str) -> Option<u32> {
    index_of(&format!("{bridge}-net")).ok()
}

fn wire_here(w: &Wire) -> Result<(), String> {
    let node = Kernel::open().map_err(failed("netlink"))?;
    let bus = bus_of(w.bridge);
    let parent = match bus {
        Some(i) => i,
        None => index_of(w.bridge)?,
    };
    let path = Path::new(NETNS).join(w.name);
    let ns = if path.exists() { enter(w.name)? } else { new_namespace(&path).map_err(failed("a new namespace"))? };
    if bus.is_some() {
        // One macvlan in bridge mode on the node's bus, made straight in the pod's namespace: no
        // second interface on the node, no bridge port.
        let mut link = Request::new(libc::RTM_NEWLINK, libc::NLM_F_CREATE | libc::NLM_F_EXCL, &interface(0, false))
            .with(libc::IFLA_LINK, &parent.to_ne_bytes())
            .with(libc::IFLA_IFNAME, &name(UNNAMED))
            // Fixed per address: a later pod on the same IP needs no fresh ARP from the node.
            .with(libc::IFLA_ADDRESS, &w.mac)
            .with(libc::IFLA_MTU, &w.mtu.to_ne_bytes())
            .with(libc::IFLA_NET_NS_FD, &ns.as_raw_fd().to_ne_bytes());
        link.add(libc::IFLA_LINKINFO, |b| {
            put(b, libc::IFLA_INFO_KIND, |b| b.extend_from_slice(b"macvlan"));
            put(b, libc::IFLA_INFO_DATA, |b| put(b, IFLA_MACVLAN_MODE, |b| b.extend_from_slice(&MACVLAN_MODE_BRIDGE.to_ne_bytes())));
        });
        let raw = link.done();
        // A namespace removed without deleting eth0 first frees its MAC asynchronously (cleanup_net).
        for i in 0..20 {
            match node.one(&raw) {
                Ok(()) => break,
                Err(e) if e.raw_os_error() == Some(libc::EADDRINUSE) && i < 19 => std::thread::sleep(Duration::from_millis(5)),
                Err(e) => return Err(format!("network: the interface: {e}")),
            }
        }
    } else {
        // One queue each way, all that a veth uses unless told otherwise: not said, the kernel sets
        // aside room for one per CPU the machine may have, at both ends.
        let queues = |b: &mut Vec<u8>| {
            put(b, libc::IFLA_NUM_TX_QUEUES, |b| b.extend_from_slice(&1u32.to_ne_bytes()));
            put(b, libc::IFLA_NUM_RX_QUEUES, |b| b.extend_from_slice(&1u32.to_ne_bytes()));
        };
        let mut pair = Request::new(libc::RTM_NEWLINK, libc::NLM_F_CREATE | libc::NLM_F_EXCL, &interface(0, true))
            .with(libc::IFLA_IFNAME, &name(w.name)).with(libc::IFLA_MASTER, &parent.to_ne_bytes()).with(libc::IFLA_MTU, &w.mtu.to_ne_bytes());
        queues(&mut pair.0);
        pair.add(libc::IFLA_LINKINFO, |b| {
            put(b, libc::IFLA_INFO_KIND, |b| b.extend_from_slice(b"veth"));
            put(b, libc::IFLA_INFO_DATA, |b| put(b, VETH_INFO_PEER, |b| {
                b.extend_from_slice(&interface(0, false));
                put(b, libc::IFLA_IFNAME, |b| b.extend_from_slice(&name("eth0")));
                // Fixed per address: a later pod on the same IP needs no fresh ARP from the node.
                put(b, libc::IFLA_ADDRESS, |b| b.extend_from_slice(&w.mac));
                put(b, libc::IFLA_MTU, |b| b.extend_from_slice(&w.mtu.to_ne_bytes()));
                put(b, libc::IFLA_NET_NS_FD, |b| b.extend_from_slice(&ns.as_raw_fd().to_ne_bytes()));
                queues(b);
            }));
        });
        node.ask(vec![("the pair of interfaces", pair)])?;
    }
    // From here on in the pod's namespace.
    let pod = Kernel::open().map_err(failed("netlink"))?;
    if bus.is_some() {
        pod.ask(vec![("eth0's name", Request::new(libc::RTM_NEWLINK, 0, &interface(index_of(UNNAMED)?, false)).with(libc::IFLA_IFNAME, &name("eth0")))])?;
    }
    let eth0 = index_of("eth0")?;
    let mut address = [libc::AF_INET as u8, w.prefix, 0, 0, 0, 0, 0, 0];
    address[4..].copy_from_slice(&eth0.to_ne_bytes());
    let route = [libc::AF_INET as u8, 0, 0, 0, libc::RT_TABLE_MAIN, libc::RTPROT_BOOT, libc::RT_SCOPE_UNIVERSE, libc::RTN_UNICAST, 0, 0, 0, 0];
    pod.ask(vec![
        ("its address", Request::new(libc::RTM_NEWADDR, libc::NLM_F_CREATE | libc::NLM_F_EXCL, &address)
            .with(libc::IFA_LOCAL, &w.ip.octets()).with(libc::IFA_ADDRESS, &w.ip.octets())),
        ("eth0 up", Request::new(libc::RTM_NEWLINK, 0, &interface(eth0, true))),
        ("lo up", Request::new(libc::RTM_NEWLINK, 0, &interface(index_of("lo")?, true))),
        ("its route", Request::new(libc::RTM_NEWROUTE, libc::NLM_F_CREATE | libc::NLM_F_EXCL, &route)
            .with(libc::RTA_GATEWAY, &w.gateway.octets()).with(libc::RTA_OIF, &eth0.to_ne_bytes())),
    ])
}

/// A new network namespace named `path`, the thread in it: as `ip netns add` makes one, its
/// directory a shared mount of its own peer group, so that every mount namespace sees it come and
/// go without propagating duplicate mounts back onto its parent.
fn new_namespace(path: &Path) -> io::Result<File> {
    fs::create_dir_all(NETNS)?;
    let dir = CString::new(NETNS)?;
    let shared = || unsafe { libc::mount(c"".as_ptr(), dir.as_ptr(), c"none".as_ptr(), libc::MS_SHARED | libc::MS_REC, std::ptr::null()) } == 0;
    if !shared() {
        // Not a mount yet: made one, by one thread at a time.
        static MAKING: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _one = MAKING.lock().unwrap_or_else(|e| e.into_inner());
        if !shared() {
            if unsafe { libc::mount(dir.as_ptr(), dir.as_ptr(), c"none".as_ptr(), libc::MS_BIND | libc::MS_REC, std::ptr::null()) } != 0
                || unsafe { libc::mount(c"".as_ptr(), dir.as_ptr(), c"none".as_ptr(), libc::MS_PRIVATE, std::ptr::null()) } != 0
                || !shared()
            {
                return Err(io::Error::last_os_error());
            }
        }
    }
    drop(fs::OpenOptions::new().write(true).create_new(true).mode(0o0).open(path)?);
    let named = CString::new(path.as_os_str().as_encoded_bytes())?;
    let made = unsafe {
        libc::unshare(libc::CLONE_NEWNET) == 0
            && libc::mount(c"/proc/thread-self/ns/net".as_ptr(), named.as_ptr(), c"none".as_ptr(), libc::MS_BIND, std::ptr::null()) == 0
    };
    if !made {
        let e = io::Error::last_os_error();
        let _ = fs::remove_file(path);
        return Err(e);
    }
    File::open(path)
}

/// Takes a pod's network away: its interface (synchronously, so its MAC on the bus is free at once
/// for the next pod on that address), its namespace's name, and the node's end of a veth if any.
pub fn unwire(ns: &str, link: bool) {
    let path = Path::new(NETNS).join(ns);
    let host_link = link && index_of(ns).is_ok();
    if link && !host_link && path.exists() {
        // Asked from here, by a socket opened there: the kernel does these one at a time, and takes
        // its time; as many threads as pods that end would wait for it.
        let mut there = None;
        let _ = aside(|| {
            enter(ns)?;
            there = Some(Kernel::open().map_err(failed("netlink"))?);
            Ok(())
        });
        let _ = there.map(|k| k.ask(vec![("eth0's removal", Request::new(libc::RTM_DELLINK, 0, &interface(0, false)).with(libc::IFLA_IFNAME, &name("eth0")))]));
    }
    if path.exists() {
        if let Ok(p) = CString::new(path.as_os_str().as_encoded_bytes()) {
            unsafe { libc::umount2(p.as_ptr(), libc::MNT_DETACH) };
        }
        let _ = fs::remove_file(&path);
    }
    if host_link {
        let _ = Kernel::open().map(|k| k.ask(vec![("its removal", Request::new(libc::RTM_DELLINK, 0, &interface(0, false)).with(libc::IFLA_IFNAME, &name(ns)))]));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    #[test]
    fn requests_are_laid_out_as_the_kernel_reads_them() {
        let r = Request::new(libc::RTM_NEWLINK, libc::NLM_F_CREATE, &interface(3, true)).with(libc::IFLA_IFNAME, &name("kib7")).done();
        // The header: its length, type and flags; then the interface; then the attribute, padded to 4.
        assert_eq!(r.len(), 16 + 16 + 12);
        assert_eq!(u32::from_ne_bytes(r[..4].try_into().unwrap()), 44);
        assert_eq!(u16::from_ne_bytes(r[4..6].try_into().unwrap()), libc::RTM_NEWLINK);
        assert_eq!(u16::from_ne_bytes(r[6..8].try_into().unwrap()) as i32, libc::NLM_F_REQUEST | libc::NLM_F_ACK | libc::NLM_F_CREATE);
        assert_eq!(r[20..24], 3u32.to_ne_bytes());
        assert_eq!((&r[24..28], &r[28..32]), (&1u32.to_ne_bytes()[..], &1u32.to_ne_bytes()[..]));
        assert_eq!((&r[32..34], &r[34..36], &r[36..44]), (&9u16.to_ne_bytes()[..], &libc::IFLA_IFNAME.to_ne_bytes()[..], &b"kib7\0\0\0\0"[..]));
        // The kernel's word: done, refused, or not an answer.
        let said = |kind: i32, code: i32| [&36u32.to_ne_bytes()[..], &(kind as u16).to_ne_bytes(), &[0; 10], &code.to_ne_bytes(), &[0; 16]].concat();
        assert_eq!((answer(&said(libc::NLMSG_ERROR, 0)), answer(&said(libc::NLMSG_ERROR, -17)), answer(&said(libc::NLMSG_DONE, 0))), (Some(0), Some(-17), None));
    }

    /// The whole of it, in a user, mount and network namespace made for the test (`unshare -Urnm`),
    /// where the kernel lets an ordinary user have one: this test again, and what `ip` then sees.
    #[test]
    fn a_pod_is_wired_as_ip_would() {
        let inside = std::env::var("KIB_TEST_WIRE").is_ok();
        let sh = |c: &str| { let o = Command::new("sh").args(["-c", c]).output().unwrap(); (o.status.success(), String::from_utf8_lossy(&o.stdout).into_owned() + &String::from_utf8_lossy(&o.stderr)) };
        if !inside {
            if !sh("unshare -Urnm sh -c 'mount -t tmpfs none /run && mkdir -p /run/netns && ip link add br9 type bridge && ip link add ve1 type veth peer name ve2 && ip netns add x'").0 {
                eprintln!("no namespaces for an ordinary user here, or no ip: not tested");
                return;
            }
            let me = std::env::current_exe().unwrap();
            let out = Command::new("unshare").args(["-Urnm", "sh", "-c", "mount -t tmpfs none /run && ip link add br9 type bridge && ip addr add 10.90.9.1/24 dev br9 && ip link set br9 up && exec \"$0\" --exact link::tests::a_pod_is_wired_as_ip_would --nocapture"])
                .arg(me).env("KIB_TEST_WIRE", "1").output().unwrap();
            assert!(out.status.success(), "{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
            return;
        }
        let w = |ip: [u8; 4], name: &'static str| Wire { name, bridge: "br9", mac: [6, 0, 10, 90, 0, ip[3]], ip: ip.into(), prefix: 24, gateway: [10, 90, 9, 1].into(), mtu: 1400 };
        wire(&w([10, 90, 9, 7], "kib7")).unwrap();
        let mtu = |ns: &str| [format!("ip -n {ns} link show eth0"), format!("ip link show {ns}")].map(|c| sh(&c).1.split(" mtu ").nth(1).and_then(|m| m.split(' ').next()?.parse::<u32>().ok()));
        assert_eq!(mtu("kib7"), [Some(1400); 2]);
        let (_, seen) = sh("ip -n kib7 -d addr; ip -n kib7 route; ip -d link show kib7; ip netns list");
        for want in ["link/ether 06:00:0a:5a:00:07", "inet 10.90.9.7/24 scope global eth0", "inet 127.0.0.1/8 scope host lo", "default via 10.90.9.1 dev eth0",
            "10.90.9.0/24 dev eth0 proto kernel scope link src 10.90.9.7", "master br9", "numtxqueues 1", "numrxqueues 1"] {
            assert!(seen.contains(want), "{want}: {seen}");
        }
        assert!(!seen.contains("state DOWN") && seen.lines().any(|l| l.starts_with("kib7")), "{seen}");
        // The bridge answers it, and this thread is still where it was.
        assert!(sh("ip -n kib7 neigh; ip netns exec kib7 sh -c 'command -v ping >/dev/null && ping -c1 -W2 10.90.9.1 || true'").0);
        assert!(index_of("br9").is_ok() && index_of("eth0").is_err());
        // The name taken: an error that says so. A namespace there already is used as it is.
        let e = wire(&w([10, 90, 9, 8], "kib7")).unwrap_err();
        assert!(e.contains("File exists"), "{e}");
        assert!(sh("ip netns add kib8").0);
        wire(&w([10, 90, 9, 8], "kib8")).unwrap();
        assert!(sh("ip -n kib8 addr").1.contains("inet 10.90.9.8/24"));
        assert!(wire(&Wire { bridge: "none9", ..w([10, 90, 9, 9], "kib9") }).unwrap_err().contains("none9"));
        assert!(!Path::new("/run/netns/kib9").exists());
        // One that runs, on a node whose network has another MTU since: its address and route kept.
        for m in [1300, 9000] {
            set_mtu("kib8", m).unwrap();
            assert_eq!((mtu("kib8"), mtu("kib7")), ([Some(m); 2], [Some(1400); 2]));
        }
        assert!(sh("ip -n kib8 addr; ip -n kib8 route").1.contains("default via 10.90.9.1 dev eth0"));
        // A neighbour made fast is not asked for, nor learnt anew.
        neighbour("br9", [10, 90, 9, 7].into(), [6, 0, 10, 90, 0, 7]).unwrap();
        neighbour("br9", [10, 90, 9, 7].into(), [6, 0, 10, 90, 0, 7]).unwrap();
        let (_, seen) = sh("ip neigh show dev br9");
        assert!(seen.contains("10.90.9.7 lladdr 06:00:0a:5a:00:07 PERMANENT"), "{seen}");
        assert!(index_of("br9").is_ok() && set_mtu("kib9", 1300).unwrap_err().contains("kib9"));
        // Taken away: nothing left, and again does no harm.
        for n in ["kib7", "kib8", "kib8"] {
            unwire(n, true);
        }
        let (_, left) = sh("ip netns list; ip link; ls /run/netns");
        assert!(!left.contains("kib7") && !left.contains("kib8"), "{left}");
        // The macvlan bus: one interface per pod, no host-side peer, rapid reuse of the same MAC,
        // and only one mount per namespace in /proc/self/mountinfo. On a machine that has an eth0.
        assert!(sh("ip link add eth0 type dummy").0);
        assert!(sh("ip link add mv9-net type dummy && ip link set mv9-net mtu 65535 up && ip link add link mv9-net name mv9 address 06:00:0a:5b:00:01 type macvlan mode bridge && ip addr add 10.91.9.1/24 dev mv9 && ip link set mv9 up").0);
        let mw = |ip: [u8; 4], name: &'static str| Wire { name, bridge: "mv9", mac: [6, 0, 10, 91, 0, ip[3]], ip: ip.into(), prefix: 24, gateway: [10, 91, 9, 1].into(), mtu: 1400 };
        for _ in 0..5 {
            wire(&mw([10, 91, 9, 7], "kib7")).unwrap();
            let mounts = fs::read_to_string("/proc/self/mountinfo").unwrap().lines().filter(|l| l.contains("/run/netns/kib7")).count();
            assert_eq!(mounts, 1, "expected one mount for /run/netns/kib7, got {mounts}");
            unwire("kib7", true);
        }
        wire(&mw([10, 91, 9, 7], "kib7")).unwrap();
        wire(&mw([10, 91, 9, 8], "kib8")).unwrap();
        let (_, seen) = sh("ip -n kib7 -d addr; ip -n kib7 route; ip link");
        for want in ["link/ether 06:00:0a:5b:00:07", "inet 10.91.9.7/24 scope global eth0", "default via 10.91.9.1 dev eth0", "macvlan mode bridge"] {
            assert!(seen.contains(want), "{want}: {seen}");
        }
        assert!(!seen.contains("kib7@") && !seen.contains(UNNAMED), "no host-side veth expected: {seen}");
        for m in [1300, 9000] {
            set_mtu("kib7", m).unwrap();
            assert_eq!(sh("ip -n kib7 link show eth0").1.split(" mtu ").nth(1).and_then(|x| x.split(' ').next()?.parse::<u32>().ok()), Some(m));
        }
        assert!(sh("ip netns exec kib7 sh -c 'command -v ping >/dev/null && ping -c1 -W2 10.91.9.1 && ping -c1 -W2 10.91.9.8 || true'").0);
        for n in ["kib7", "kib8", "kib8"] {
            unwire(n, true);
        }
        let (_, left) = sh("ip netns list; ls /run/netns");
        assert!(!left.contains("kib7") && !left.contains("kib8"), "{left}");
    }
}
