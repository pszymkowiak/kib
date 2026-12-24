//! The node's own resolvers: those of its resolv.conf, or of the file given with
//! `--resolv-conf` (kubelet's resolvConf). kib's DNS passes on to them the names outside the
//! cluster, and pods with `dnsPolicy: Default` are given one. Without any there is none: kib
//! names no public resolver of its own, to whom the names of the cluster and of the network
//! it is in would then go.
use std::net::{IpAddr, SocketAddr, SocketAddrV6};
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const HOST: &str = "/etc/resolv.conf";
/// systemd-resolved's list of the resolvers it asks itself, where the host's resolv.conf names
/// only its stub on loopback: what kubeadm gives kubelet as resolvConf there.
const RESOLVED: &str = "/run/systemd/resolve/resolv.conf";

static GIVEN: OnceLock<PathBuf> = OnceLock::new();

/// `--resolv-conf`: this file in place of the host's own.
pub fn set(file: &str) -> Result<(), String> {
    std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
    let _ = GIVEN.set(file.into());
    Ok(())
}

/// The texts the resolvers are read from, now.
#[derive(Default)]
struct Files {
    given: Option<String>,
    resolved: String,
    host: String,
}

impl Files {
    fn read() -> Files {
        let text = |f: &str| std::fs::read_to_string(f).unwrap_or_default();
        match GIVEN.get() {
            Some(f) => Files { given: Some(std::fs::read_to_string(f).unwrap_or_default()), ..Default::default() },
            None => Files { given: None, resolved: text(RESOLVED), host: text(HOST) },
        }
    }

    /// The host's resolvers as its own programs know them: a loopback one included.
    fn host(&self) -> &str {
        self.given.as_deref().unwrap_or(&self.host)
    }

    /// Those kib's DNS asks, in their order: it runs on the host, and reaches one that listens on
    /// its loopback (dnsmasq, Docker's 127.0.0.11). In place of systemd-resolved's stub, those it asks.
    fn upstreams(&self) -> Vec<String> {
        let direct: Vec<String> = nameservers(&self.resolved).into_iter().filter(|n| !loopback(n)).collect();
        if self.given.is_none() && !direct.is_empty() { direct } else { nameservers(self.host()) }
    }

    /// The first a pod reaches from a network of its own: not one on the host's loopback, nor by
    /// IPv6 from kib's network (`v4`), which has none.
    fn for_pods(&self, v4: bool) -> Option<String> {
        let all = nameservers(&self.resolved).into_iter().chain(nameservers(self.host()));
        all.into_iter().find(|n| !loopback(n) && !(v4 && n.contains(':')))
    }
}

/// The nameservers of a resolv.conf, in its order.
fn nameservers(text: &str) -> Vec<String> {
    text.lines().filter_map(|l| l.strip_prefix("nameserver")).filter(|l| l.starts_with([' ', '\t']))
        .filter_map(|l| l.split_whitespace().next()).map(String::from).collect()
}

fn loopback(n: &str) -> bool {
    n.parse::<IpAddr>().is_ok_and(|a| a.is_loopback() || a.is_unspecified())
}

/// The host's resolvers as they are, for a pod in the host's network.
pub fn host() -> Vec<String> {
    nameservers(Files::read().host())
}

/// The one for a pod in a network of its own: kib's (`v4`), or the CNI plugins'.
pub fn for_pods(v4: bool) -> Option<String> {
    Files::read().for_pods(v4)
}

/// Said as the node starts, where the cluster's DNS runs in pods (CoreDNS): one made again later
/// is given no nameserver, and may not start.
pub fn tell_for_pods(v4: bool) {
    if for_pods(v4).is_none() {
        warn!("dns: this node has no nameserver a pod reaches (one on its loopback is not): pods with dnsPolicy Default made from now on, CoreDNS's too, are given none, where kib up to 0.5.67 gave 1.1.1.1; name one in a file given with --resolv-conf");
    }
}

/// The search domains of the host.
pub fn searches() -> Vec<String> {
    Files::read().host().lines().filter_map(|l| l.strip_prefix("search ").or_else(|| l.strip_prefix("domain ")))
        .flat_map(|l| l.split_whitespace().map(String::from).collect::<Vec<_>>()).collect()
}

/// A nameserver's address, port 53: IPv4, IPv6, or an IPv6 link's with its interface
/// (`fe80::1%eth0`, as routers announce theirs).
fn address(n: &str) -> Option<SocketAddr> {
    let Some((ip, zone)) = n.split_once('%') else { return Some(SocketAddr::new(n.parse().ok()?, 53)) };
    let index = zone.parse().ok().or_else(|| {
        let name = std::ffi::CString::new(zone).ok()?;
        Some(unsafe { libc::if_nametoindex(name.as_ptr()) }).filter(|i| *i > 0)
    })?;
    Some(SocketAddrV6::new(ip.parse().ok()?, 53, 0, index).into())
}

/// The resolvers kib's DNS asks, in turn, three at most as the C library: read again every 10 s,
/// as they change with the network the host is on, or come after kib started.
pub fn upstreams() -> Vec<SocketAddr> {
    static KNOWN: Mutex<Option<(Instant, Vec<String>, Vec<SocketAddr>)>> = Mutex::new(None);
    let mut known = KNOWN.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((_, _, found)) = known.as_ref().filter(|(at, ..)| at.elapsed() < Duration::from_secs(10)) {
        return found.clone();
    }
    let names = Files::read().upstreams();
    let same = known.as_ref().is_some_and(|(_, n, _)| *n == names);
    let found: Vec<SocketAddr> = names.iter().filter_map(|n| {
        let a = address(n);
        if a.is_none() && !same {
            warn!("dns: nameserver {n}: not an address, not asked");
        }
        a
    }).take(3).collect();
    if !same {
        let from = GIVEN.get().map_or(HOST.to_string(), |f| f.display().to_string());
        if found.is_empty() {
            error!("dns: no nameserver in {from}: names outside the cluster are not resolved (SERVFAIL), where kib up to 0.5.67 asked 1.1.1.1; name one there, or in a file given with --resolv-conf");
        } else {
            info!("dns: names outside the cluster go to {}", names.join(", "));
        }
    }
    *known = Some((Instant::now(), names, found.clone()));
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files(resolved: &str, host: &str) -> Files {
        Files { given: None, resolved: resolved.into(), host: host.into() }
    }

    #[test]
    fn no_resolver_is_made_up() {
        for host in ["", "search corp.example\n", "# nameserver 9.9.9.9\nnameservers 9.9.9.9\n"] {
            let f = files("", host);
            assert!(f.upstreams().is_empty() && f.for_pods(true).is_none() && f.for_pods(false).is_none(), "{host:?}");
        }
    }

    #[test]
    fn a_loopback_resolver_is_for_the_host_alone() {
        // dnsmasq, Docker's: asked by kib's DNS, never given to a pod.
        for n in ["127.0.0.1", "127.0.0.11", "::1"] {
            let f = files("", &format!("nameserver {n}\n"));
            assert_eq!(f.upstreams(), [n]);
            assert_eq!((f.for_pods(true), f.for_pods(false)), (None, None));
        }
        // In the host's order, so that what only the first one knows is not asked of the second.
        let f = files("", "nameserver 127.0.0.1\nnameserver\t192.0.2.1 # the router\n");
        assert_eq!(f.upstreams(), ["127.0.0.1", "192.0.2.1"]);
        assert_eq!(f.for_pods(true).as_deref(), Some("192.0.2.1"));
    }

    #[test]
    fn systemd_resolveds_own_resolvers_stand_for_its_stub() {
        let f = files("nameserver 192.0.2.1\nnameserver 192.0.2.2\n", "nameserver 127.0.0.53\nsearch lan\n");
        assert_eq!(f.upstreams(), ["192.0.2.1", "192.0.2.2"]);
        assert_eq!(f.for_pods(true).as_deref(), Some("192.0.2.1"));
        // It knows none: its stub is asked all the same.
        assert_eq!(files("# No DNS servers known.\n", "nameserver 127.0.0.53\n").upstreams(), ["127.0.0.53"]);
        // A file given is alone: its loopback resolver is asked, systemd-resolved's list is not.
        let f = Files { given: Some("nameserver 127.0.0.53\n".into()), resolved: "nameserver 192.0.2.1\n".into(), host: "nameserver 192.0.2.3\n".into() };
        assert_eq!(f.upstreams(), ["127.0.0.53"]);
        assert_eq!(f.host(), "nameserver 127.0.0.53\n");
    }

    #[test]
    fn ipv6_resolvers() {
        assert_eq!(address("192.0.2.1"), Some("192.0.2.1:53".parse().unwrap()));
        assert_eq!(address("2001:db8::1"), Some("[2001:db8::1]:53".parse().unwrap()));
        assert_eq!(address("fe80::1%7"), Some(SocketAddrV6::new("fe80::1".parse().unwrap(), 53, 0, 7).into()));
        // Loopback is interface 1 in every network namespace.
        assert_eq!(address("fe80::1%lo"), address("fe80::1%1"));
        for bad in ["fe80::1%nosuchif0", "resolver.example", ""] {
            assert_eq!(address(bad), None, "{bad:?}");
        }
        // kib's network has IPv4 only; the CNI plugins' may have both.
        let f = files("", "nameserver 2001:db8::1\nnameserver 192.0.2.1\n");
        assert_eq!(f.for_pods(true).as_deref(), Some("192.0.2.1"));
        assert_eq!(f.for_pods(false).as_deref(), Some("2001:db8::1"));
    }
}
