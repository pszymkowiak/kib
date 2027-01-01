//! kib: kube in a box. One static binary that is a Kubernetes control plane
//! (API server, store, scheduler, controllers), a node agent that runs pods
//! with crun, both at once, and, inside each pod's container, its init.
//! The node needs Linux (namespaces, cgroups, mounts, crun); elsewhere (macOS, Windows) kib is
//! the client commands and the control plane, and what only the node uses is left unused.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]
#[global_allocator]
/// musl's allocator takes twice the CPU of the rest of kib under load.
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[macro_use]
mod log;
mod metrics;
mod admission;
mod aggr;
mod apply;
mod api;
mod cel;
mod celcost;
#[cfg(target_os = "linux")]
mod checkpoint;
mod client;
mod cluster;
#[cfg(target_os = "linux")]
mod cni;
#[cfg(target_os = "linux")]
mod csi;
mod voldata;
#[cfg(target_os = "linux")]
mod volumes;
#[cfg(target_os = "linux")]
mod cdi;
mod ctl;
#[cfg(target_os = "linux")]
mod devices;
#[cfg(target_os = "linux")]
mod dns;
mod exec;
mod formats;
mod forward;
#[cfg(target_os = "linux")]
mod grpc;
mod ha;
#[cfg(target_os = "linux")]
mod heap;
mod hpa;
mod k8s;
#[cfg(target_os = "linux")]
mod kubelet;
#[cfg(target_os = "linux")]
mod init;
mod join;
mod jsonpath;
#[cfg(target_os = "linux")]
mod link;
#[cfg(target_os = "linux")]
mod netpol;
#[cfg(target_os = "linux")]
mod node;
mod nodeauth;
mod obj;
#[cfg(target_os = "linux")]
mod oci;
#[cfg(target_os = "linux")]
mod pid1;
mod pki;
mod podsec;
mod podview;
#[cfg(target_os = "linux")]
mod promote;
mod proto;
mod quota;
mod raft;
mod rbac;
mod replica;
mod schema;
#[cfg(target_os = "linux")]
mod resolvconf;
#[cfg(target_os = "linux")]
mod rt;
mod sa;
#[cfg(target_os = "linux")]
mod seccomp;
mod sig;
#[cfg(target_os = "linux")]
mod staticpods;
mod store;
#[cfg(target_os = "linux")]
mod svc;
mod table;
mod telemetry;
mod toml;
mod toon;
mod tui;
#[cfg(target_os = "linux")]
mod update;
#[cfg(target_os = "linux")]
mod userns;
mod util;
mod valid;
#[cfg(target_os = "linux")]
mod waits;
mod yaml;

use std::path::PathBuf;
use std::sync::Arc;

const USAGE: &str = "usage: kib server|node|serve|promote|cluster|tui|apply|convert [options]

kib pull IMAGE...     images into the node's store (--dir) ahead of time; --manifests DIR
                      adds the images of the static pods there;
                      --insecure-registries H,... as for kib node
kib tui               a terminal view of a cluster (kib or any Kubernetes) and its actions
  --kubeconfig FILE   where to connect, read through kubectl (default: as kubectl does)
  --server URL        or connect here, with --token-file and --ca-file

kib apply -f FILE|DIR|-  create or change the objects of the files (several -f
                      allowed) by server-side apply, saying of each created,
                      configured or unchanged; in JSON, YAML, TOML or TOON (by
                      extension, else --from FORMAT, else by look); several
                      objects: YAML documents, a List, or an `objects` array
  --server URL        the API server, with --token-file and --ca-file; or
  --kubeconfig FILE   its current context (default $KUBECONFIG, ~/.kube/config)
  -n, --namespace NS  for objects that name none (default: default)
kib convert -f FILE --to json|yaml|toml|toon  the objects written in another format

kib server            the control plane: API, store, scheduler, controllers
  --config FILE       settings in TOON: `flag-name: value` lines, nested
                      objects joined with '-', a `log:` block for the logger;
                      the command line wins over the file
  --dir DIR           state                            (default /var/lib/kib)
  --root-ca-file F    the CA certificate published to every namespace as the
                      kube-root-ca.crt ConfigMap (default: --ca-file)
  --advertise-address IP  where pods reach the API (the `kubernetes` service);
                      by default this host's address when listening beyond loopback
  --log-sync MODE     fsync: a write is done once on disk (default; on the disks
                      of a majority of the servers, with --raft-peers);
                      buffered: once in the kernel's cache, synced every 100 ms
                      (a machine crash loses at most the last 100 ms);
                      none: never synced, for tests
  --listen ADDR       address of the API               (default 127.0.0.1:8080)
  --tls-cert FILE     serve HTTPS with this PEM certificate chain
  --tls-key FILE      and this PEM private key
  --cluster-signing-cert-file FILE, --cluster-signing-key-file FILE
                      sign approved CertificateSigningRequests with this CA (ECDSA P-256)
  --client-ca-file FILE  take client certificates of this CA (default: the signing CA)
  --token-file FILE   require this bearer token on every request
  --raft-id N, --raft-peers 1=host:port,2=...  one of several servers sharing
                      the state by Raft; the leader runs the controllers
  --raft-join         this server joins an existing set (as a learner first), with an
                      empty state; a single server with objects first starts alone in
                      --raft-peers, and those who join get them (`kib promote` does it all)
  --force-new-cluster  the majority lost for good: this server alone makes a new
                      set of one from its state (once, by hand; docs/ha.md)
  --control-plane-size N  self-repair: a member lost longer than --repair-after
                      (5m) is replaced by a node labelled
                      node-role.kubernetes.io/control-plane-candidate
  --service-account-key-file F  the token signing key (the same on every server)
  --pod-network A.B   pods get A.B.N.0/24 per node     (default 10.90)
  --service-network A.B  service addresses, A.B.0.0/16 (default 10.96)
  --cluster-domain D  the cluster's DNS domain (kubelet's clusterDomain; default
                      cluster.local): the same for every node, and for the certificates
                      `kib promote` makes
  --service-account-issuer URL[,URL]  the issuer of service accounts' tokens (default
                      https://kubernetes.default.svc.cluster.local whatever the domain);
                      the tokens of those named after the first are taken too
  --claims-dir DIR    where the nodes keep the volumes of the `standard` class made from
                      now on, a directory each has (default: claims in the node's --dir)

kib node              a node: runs the pods the scheduler binds to it
  --server URL[,URL]  the API server, kib or Kubernetes (default http://127.0.0.1:8080);
                      several: the servers of a replicated control plane, in turn
  --kubeconfig FILE   or the server, CA and credentials of this kubeconfig (a
                      kubeadm cluster's /etc/kubernetes/kubelet.conf)
  --join-key-file F   a join key (kib token create), with which the node asks for a
                      certificate of its own, kept in --dir and renewed: it may then do
                      what a node does, and no more (docs/join-keys.md)
  --token-file FILE   or a bearer token for the API server, also asked of log readers;
                      the administrator's gives this machine the whole cluster
  --ca-file FILE      CA bundle of the API server's certificate
  --name NAME         name of the node, lower case     (default the hostname)
  --dir DIR           images and pod files             (default /var/lib/kib)
  --root-dir DIR      kubelet's directory (default /var/lib/kubelet), where storage drivers
                      register and mount, and seccomp profiles and checkpoints are; the
                      device plugins' socket does not move with it, as kubelet's
  --runtime FILE      the OCI runtime                  (default crun)
  --address IP        address the cluster reaches this node at (default: found)
  --port N            port of the log server           (default 10250)
  --pod-cidr CIDR     pod network when the server assigns none
  --cluster-cidr CIDR all pod networks, not masqueraded (default 10.90.0.0/16)
  --mtu N             the largest packet of pods' interfaces on kib's own network (default:
                      the node's network's, 1500 at most)
  --max-pods N        pods this node takes              (default 110)
  --cni-conf-dir DIR  pods' networks made by the cluster's CNI plugins, as
                      configured here (/etc/cni/net.d), not by kib's bridge
  --cni-bin-dir DIRS  where the CNI plugins are, ':'-separated (/opt/cni/bin)
  --control-plane-args ARGS  the arguments of the server this node starts if
                      the control plane promotes it (certificates, --dir...)
  --cluster-dns IP    the cluster DNS pods are given (kubelet's clusterDNS); by
                      default kib's own, or with CNI the kube-dns Service's
  --cluster-domain D  the cluster's DNS domain, in pods' search path and kib's DNS
                      (kubelet's clusterDomain; default cluster.local)
  --resolv-conf FILE  the resolvers of names outside the cluster, asked by kib's DNS and
                      given to pods of dnsPolicy Default (kubelet's resolvConf), in place of
                      the host's: systemd-resolved's own, else those of /etc/resolv.conf
  --nodes N           with --simulate: N nodes NAME-00000..., as kwok (default 1)
  --labels k=v,...    labels of the Node
  --taints k=v:Effect,...  taints of the Node
  --simulate          run nothing, report every pod Running at once (like kwok)
  --workers N         parallel status updates          (default 4, 16 simulated)
  --no-proxy          do not run the service proxy
  --pod-manifest-path DIR  static pods: the manifests of pods this node runs on its
                      own, before and without the API (a control plane's etcd and
                      API server: kubeadm's /etc/kubernetes/manifests), each shown in
                      the API by a mirror pod
  --take-over         start even though kubelet, or its pods' containers, still
                      run here (by default kib refuses: two agents would fight
                      over the same pods' network and volumes)
  --insecure-registries H,...  registries pulled from over plain HTTP (host:port)
  --container-log-max-size Q   a container's log is rotated past it (default 10Mi)
  --container-log-max-files N  log files kept per container, the live one included (default 5)
  --seccomp-default   containers that ask for no seccomp profile get RuntimeDefault
                      (kubelet's seccompDefault); by default they run unconfined
  --userns-range FIRST:COUNT  host IDs for pods with hostUsers: false, 65536 each
                      (default: the user kubelet's in /etc/subuid and /etc/subgid,
                      else 65536 up to 2^32, as kubelet)
  --crashloop-max-backoff S  the longest wait before a crashed container runs again,
                      1 to 300 seconds (kubelet's crashLoopBackOff.
                      maxContainerRestartPeriod; default 300): 1 s, then 10 s
                      doubling up to it, from the start again after 10 min of run
  --device-plugins    serve kubelet's device plugin registration (/var/lib/kubelet/
                      device-plugins/kubelet.sock): the plugins' resources (nvidia.com/gpu)
                      on the Node, their devices given to the containers asking for them
  --runtime-handler H=cdi:VENDOR/CLASS,...  run pods of RuntimeClass handler H with crun
                      plus the CDI devices NVIDIA_VISIBLE_DEVICES names (nvidia=cdi:nvidia.com/gpu);
                      by default a handler other than runc/crun is refused
  --cdi-spec-dirs D,...  where the CDI specs are (default /etc/cdi,/var/run/cdi)
  --memory-qos        memory.min from the containers' memory requests and memory.high
                      below their limits (kubelet's MemoryQoS; a pod's annotation
                      kib.io/memory-qos: on/off overrides it)
  --memory-throttling-factor F  memory.high's place between request and limit (0.9)
  --liveness-restart-spacing S  pods of one controller failing liveness here are
                      restarted one per S seconds per container (default 0: at once, as kubelet)

kib serve             server and node in one process, on one host: the options of both

kib token create [KEY]  a join key, printed: a machine joins with it as a node (kib node
                      --join-key-file) and can do nothing else. On a server, with its
                      /etc/kib/kib.toon; elsewhere with --kubeconfig, or --server,
                      --token-file and --ca-file (docs/join-keys.md)
  --ttl D             how long it is good for: 30m, 24h (default), 7d, or 0 for ever
  --description TEXT  what it is for, shown by list
  --replace-lost      for a cloud's group, whose machines take each other's names: a machine
                      may have that of a node not heard of for 5 minutes, whose Node is deleted
  --print-join-command  prints the command that joins a machine with it instead
kib token list        the join keys there are, without their secrets
kib token revoke ID...  takes join keys back (the nodes that joined stay)
kib promote           this machine becomes one of several servers sharing the state: on the
                      server there is first, then on two nodes, as root (docs/ha.md); pods go on
  --address IP        where the other servers reach it (default: found)
  --token-file FILE   the administrator's token (a server's /etc/kib/token; - reads it from the
                      standard input), for a node that does not hold it

kib telemetry off|on|show  the anonymous usage report kib sends once a day (on by default;
                      TELEMETRY.md lists every field). off stops it, at once and for good: for
                      your commands and clusters, and (with sudo) for kib's services here, in
                      /etc/kib/*.toon; or in --config FILE alone. on: sends it again. show:
                      prints it as it would go now
  --telemetry off     (or `telemetry: off` in the configuration, DO_NOT_TRACK=1 or
                      KIB_TELEMETRY=0 in the environment) sends nothing
  --telemetry-endpoint URL, --telemetry-key K  where reports go, and the PostHog project
                      key: for testing against a local sink
kib update --check|--now  the daily self-update (docs/update.md): what it would do, or do it
                      now, with the same checks, for the kib servers and nodes running here
  --auto-update off   (server, node, serve) no daily update; or KIB_AUTO_UPDATE=0
  --update-channel C  patch, minor (default: never a new major version) or latest
  --update-token-file F  a GitHub token, needed only while the repository is private
  --update-url URL    where the releases are listed (default GitHub's API; for tests)

kib refuses to listen beyond loopback without both TLS and a token.";

fn die(message: String) -> ! {
    eprintln!("kib: {message}");
    std::process::exit(1)
}

/// The server's TLS: its certificate, and client certificates of `client_ca` taken (not
/// required: tokens work too) for authentication.
fn tls(cert: &str, key: &str, client_ca: Option<&str>) -> Result<Arc<rustls::ServerConfig>, String> {
    use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
    let certs: Result<Vec<_>, _> = CertificateDer::pem_file_iter(cert).map_err(|e| format!("{cert}: {e:?}"))?.collect();
    let key = PrivateKeyDer::from_pem_file(key).map_err(|e| format!("{key}: {e:?}"))?;
    let builder = rustls::ServerConfig::builder_with_provider(client::provider()).with_safe_default_protocol_versions().map_err(|e| e.to_string())?;
    let builder = match client_ca {
        Some(ca) => {
            let mut roots = rustls::RootCertStore::empty();
            for c in CertificateDer::pem_file_iter(ca).map_err(|e| format!("{ca}: {e:?}"))? {
                roots.add(c.map_err(|e| format!("{ca}: {e:?}"))?).map_err(|e| format!("{ca}: {e}"))?;
            }
            let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(roots), client::provider())
                .allow_unauthenticated().build().map_err(|e| e.to_string())?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let config = builder.with_single_cert(certs.map_err(|e| format!("{cert}: {e:?}"))?, key).map_err(|e| e.to_string())?;
    Ok(Arc::new(config))
}

/// How pods reach the API server (the `kubernetes` Service's address and names) that its
/// certificate does not say: their clients check it, and refuse the server then.
fn not_named(cert: &str) -> Vec<String> {
    use rustls::pki_types::{pem::PemObject, CertificateDer, ServerName};
    let Ok(der) = CertificateDer::from_pem_file(cert) else { return Vec::new() };
    let Ok(its) = webpki::EndEntityCert::try_from(&der) else { return Vec::new() };
    let of_service = util::api_names(util::cluster_domain()).into_iter().filter(|n| n.contains(".svc"));
    std::iter::once(format!("{}.0.1", api::net().services)).chain(of_service)
        .filter(|n| ServerName::try_from(n.as_str()).is_ok_and(|n| its.verify_is_valid_for_subject_name(&n).is_err())).collect()
}

struct Args(Vec<String>);

impl Args {
    fn given(&self, name: &str) -> Option<String> {
        self.0.iter().position(|a| a == name).and_then(|i| self.0.get(i + 1)).cloned()
    }

    fn flag(&self, name: &str, default: &str) -> String {
        self.given(name).unwrap_or(default.to_string())
    }

    fn has(&self, name: &str) -> bool {
        self.0.iter().any(|a| a == name)
    }

    fn token(&self) -> Option<String> {
        self.given("--token-file").map(|f| match std::fs::read_to_string(&f) {
            Ok(t) if !t.trim().is_empty() => t.trim().to_string(),
            Ok(_) => die(format!("{f} is empty")),
            Err(e) => die(format!("{f}: {e}")),
        })
    }
}

fn server(a: &Args, dir: &std::path::Path) -> (Arc<store::Store>, String) {
    let _ = std::fs::create_dir_all(dir);
    if let Some(i) = a.given("--service-account-issuer") {
        sa::set_issuers(&i).unwrap_or_else(|e| die(format!("--service-account-issuer {e}")));
    }
    match a.given("--service-account-key-file") {
        Some(f) => sa::init_at(std::path::Path::new(&f)),
        None => sa::init(dir),
    }.unwrap_or_else(|e| die(format!("service account key: {e}")));
    let pods = a.flag("--pod-network", a.given("--net").map(|n| n.rsplitn(2, '.').nth(1).unwrap_or("10.90").to_string()).as_deref().unwrap_or("10.90"));
    api::set_net(api::Net { pods, services: a.flag("--service-network", "10.96") });
    if let Some(d) = a.given("--claims-dir").filter(|d| !d.is_empty()) {
        ctl::set_claims_dir(&d).unwrap_or_else(|e| die(format!("--claims-dir {e}")));
    }
    let listen = a.flag("--listen", "127.0.0.1:8080");
    // The cluster signer (CertificateSigningRequests), and the CA client certificates are
    // taken from: --client-ca-file, else the signer's.
    if let (Some(c), Some(k)) = (a.given("--cluster-signing-cert-file"), a.given("--cluster-signing-key-file")) {
        let read = |f: &str| std::fs::read_to_string(f).unwrap_or_else(|e| die(format!("{f}: {e}")));
        pki::set_ca(&read(&c), &read(&k)).unwrap_or_else(|e| die(format!("cluster signer: {e}")));
    }
    let client_ca = a.given("--client-ca-file").or_else(|| a.given("--cluster-signing-cert-file"));
    let tls = match (a.given("--tls-cert"), a.given("--tls-key")) {
        (Some(cert), Some(key)) => Some(tls(&cert, &key, client_ca.as_deref()).unwrap_or_else(|e| die(format!("TLS: {e}")))),
        (None, None) => None,
        _ => die("--tls-cert and --tls-key go together".into()),
    };
    let missing = a.given("--tls-cert").map(|c| not_named(&c)).unwrap_or_default();
    if !missing.is_empty() {
        warn!("the server's certificate does not name {}: pods that check it, as they should, cannot use the API. One made by install.sh up to 0.5.70: \
            run install.sh again with KIB_TLS=self-signed (docs/install.md)", missing.join(", "));
    }
    let token = a.token();
    let loopback = listen.starts_with("127.") || listen.starts_with("localhost:") || listen.starts_with("[::1]:");
    if !loopback && (tls.is_none() || token.is_none()) {
        die(format!("refusing to listen on {listen} without --tls-cert, --tls-key and --token-file: anyone who reaches the API can run code on this host"));
    }
    let mode = a.flag("--log-sync", "fsync");
    store::set_log_sync(store::LogSync::parse(&mode).unwrap_or_else(|| die(format!("--log-sync takes fsync, buffered or none, not {mode}"))));
    if mode != "fsync" {
        info!("state log in {mode} mode: {}", if mode == "buffered" { "a crash of the machine can lose the last 100 ms of writes" } else { "writes are never synced; for tests only" });
    }
    let legacy = dir.join("state.jsonl");
    let st = store::Store::open(&dir.join("state"), Some(&legacy)).unwrap_or_else(|e| die(format!("cannot open the state in {}: {e}", dir.display())));
    // The CA pods trust the API with (kube-root-ca.crt): --root-ca-file, else --ca-file.
    if let Some(f) = a.given("--root-ca-file").or_else(|| a.given("--ca-file")) {
        match std::fs::read_to_string(&f) {
            Ok(pem) => ctl::set_root_ca(pem),
            Err(e) => die(format!("{f}: {e}")),
        }
    }
    // Where pods reach the API server: --advertise-address, else this host's address.
    let port: u16 = listen.rsplit(':').next().and_then(|p| p.parse().ok()).unwrap_or(6443);
    let host = listen.rsplit_once(':').map_or("", |(h, _)| h);
    let advertise = a.given("--advertise-address").or_else(|| (host != "0.0.0.0" && !loopback).then(|| host.to_string())).or_else(|| {
        (!loopback).then(|| util::local_address("1.1.1.1", 53)).filter(|ip| ip != "127.0.0.1")
    });
    let lead = advertise.map(|ip| (ip, port));
    match a.given("--raft-peers") {
        // Several servers: Raft decides which one leads; only it runs the controllers.
        Some(peers) => {
            let id: u64 = a.given("--raft-id").and_then(|i| i.parse().ok()).filter(|i| *i > 0).unwrap_or_else(|| die("--raft-peers needs --raft-id N (N > 0)".into()));
            let peers: Vec<ha::Peer> = peers.split(',').filter(|p| !p.is_empty()).map(|p| {
                let (i, addr) = p.split_once('=').unwrap_or_else(|| die(format!("--raft-peers: {p}: id=host:port expected")));
                ha::Peer { id: i.parse().unwrap_or_else(|_| die(format!("--raft-peers: {i}: not an id"))), addr: addr.to_string() }
            }).collect();
            let (cert, key) = pki::peer_client(id).unwrap_or_else(|| die("--raft-peers needs the cluster CA (--cluster-signing-cert-file and -key-file)".into()));
            let ca = std::fs::read(a.given("--ca-file").or(client_ca.clone()).unwrap_or_else(|| die("--raft-peers needs --ca-file, the CA of the servers' certificates".into())))
                .unwrap_or_else(|e| die(format!("CA: {e}")));
            let tls = client::tls_from_pem(&ca, cert.as_bytes(), key.as_bytes(), false).unwrap_or_else(|e| die(format!("peer TLS: {e}")));
            replica::set_peer_tls(ca.clone(), cert.clone(), key.clone());
            let mut cfg = ha::Config::new(id, peers, dir.join("raft-state"));
            cfg.tls = Some(ha::ClientTls { config: tls, server_name: None });
            cfg.join = a.has("--raft-join");
            cfg.force_new = a.has("--force-new-cluster");
            let st2 = st.clone();
            // Self-repair: --control-plane-size N (the voters to keep), --repair-after (5m).
            let size: usize = a.given("--control-plane-size").and_then(|n| n.parse().ok()).unwrap_or(0);
            let after = a.given("--repair-after").and_then(|d| util::duration(&d)).unwrap_or(std::time::Duration::from_secs(300));
            replica::start(st.clone(), cfg, Box::new(move || {
                let (st, lead) = (st2.clone(), lead.clone());
                if size > 0 {
                    replica::repair(st.clone(), size, after);
                }
                std::thread::spawn(move || ctl::start(st, lead));
            })).unwrap_or_else(|e| die(format!("raft: {e}")));
            // Every server knows the CRDs' kinds and the extension APIs, leader or not.
            replica::follow_registries(st.clone());
            aggr::run(st.clone());
            hpa::run(st.clone());
        }
        None => {
            replica::check_alone(&st, &dir.join("raft-state")).unwrap_or_else(|e| die(e));
            ctl::start(st.clone(), lead);
            aggr::run(st.clone());
            hpa::run(st.clone());
        }
    }
    let listener = std::net::TcpListener::bind(&listen).unwrap_or_else(|e| die(format!("cannot listen on {listen}: {e}")));
    info!("API on {}://{listen}", if tls.is_some() { "https" } else { "http" });
    let sv = api::Server { st: st.clone(), tls, token };
    std::thread::spawn(move || api::serve(sv, listener));
    (st, listen)
}

fn parse_list(s: &str) -> Vec<(String, String)> {
    s.split(',').filter(|x| !x.is_empty()).map(|kv| match kv.split_once('=') {
        Some((k, v)) => (k.trim().to_string(), v.trim().to_string()),
        None => (kv.trim().to_string(), String::new()),
    }).collect()
}

#[cfg(target_os = "linux")]
const CONTAINERD_CERTS_D: &str = "/etc/containerd/certs.d";

/// The registries `kib node` and `kib pull` reach over plain HTTP: those of
/// --insecure-registries, and those containerd's hosts.toml files (under `certs_d`) name so.
#[cfg(target_os = "linux")]
fn insecure_registries(a: &Args, certs_d: &std::path::Path) -> Vec<String> {
    let mut hosts: Vec<String> = a.given("--insecure-registries").map(|l| l.split(',').map(|h| h.trim().to_ascii_lowercase()).filter(|h| !h.is_empty()).collect()).unwrap_or_default();
    hosts.extend(oci::containerd_http_hosts(certs_d));
    hosts
}

/// The images `kib pull`'s command line names: what is neither a flag nor a flag's value.
#[cfg(target_os = "linux")]
fn pull_images(mut args: impl Iterator<Item = String>) -> Vec<String> {
    let mut images = Vec::new();
    while let Some(x) = args.next() {
        if matches!(x.as_str(), "--dir" | "--insecure-registries" | "--manifests" | "--config" | "--telemetry" | "--telemetry-key" | "--telemetry-endpoint") {
            args.next();
        } else if !x.starts_with("--") {
            images.push(x);
        }
    }
    images
}

#[cfg(target_os = "linux")]
fn node_cfg(a: &Args, dir: PathBuf, server: &str) -> node::Cfg {
    // A kubeconfig (kubelet.conf, to join a kubeadm cluster): its server, CA and client
    // certificate; the CA kept beside the node, whose server takes its client certificates.
    let name = node::name_of(a.given("--name").as_deref(), &std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default()).unwrap_or_else(|e| die(e));
    let simulate = a.has("--simulate");
    let mut identity = None;
    let (api, ca, token) = match a.given("--kubeconfig") {
        Some(k) => {
            let (api, ca_pem) = client::from_kubeconfig(&k).unwrap_or_else(|e| die(e));
            let ca = (!ca_pem.is_empty()).then(|| {
                let f = dir.join("cluster-ca.crt");
                let _ = std::fs::create_dir_all(&dir);
                std::fs::write(&f, &ca_pem).unwrap_or_else(|e| die(format!("{}: {e}", f.display())));
                f.to_string_lossy().into_owned()
            });
            (api, ca, a.token())
        }
        None => 'api: {
            // `--server a,b,c`: the servers of a replicated control plane, each tried in turn.
            let base = if server.contains(',') { client::set_servers(server) } else { client::Url::parse(server) }.unwrap_or_else(|e| die(e.to_string()));
            let ca = a.given("--ca-file");
            // A join key, or the certificate one gave before: the node is itself, not whoever
            // --token-file is.
            let key_file = a.given("--join-key-file").map(PathBuf::from);
            if key_file.is_some() || base.tls && !a.has("--token-file") && join::Identity::file(&dir).exists() {
                if !base.tls {
                    die(format!("--join-key-file needs a --server over https (it is {server}): a node shows it a certificate"));
                }
                if simulate && a.given("--nodes").is_some_and(|n| n != "1") {
                    die("--join-key-file: a certificate is one node's; --nodes N simulated ones need --token-file".into());
                }
                if a.has("--token-file") {
                    warn!("--token-file is not used with --join-key-file: remove it, and the file if nothing else reads it");
                }
                let i = join::Identity::new(&name, &dir, key_file, base, ca.as_deref()).unwrap_or_else(|e| die(e));
                let api = i.api();
                identity = Some(Arc::new(i));
                break 'api (api, ca, None);
            }
            let tls = if base.tls { Some(client::tls_config(ca.as_deref()).unwrap_or_else(|e| die(format!("TLS: {e}")))) } else { None };
            let token = a.token();
            (client::Api { base, token: token.clone(), tls }, ca, token)
        }
    };
    let base = api.base.clone();
    let address = a.given("--address").unwrap_or_else(|| util::local_address(&base.host, base.port));
    let taints = a.given("--taints").map(|t| t.split(',').filter(|x| !x.is_empty()).map(|item| {
        let (kv, effect) = item.rsplit_once(':').unwrap_or((item, "NoSchedule"));
        let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
        let mut t = serde_json::json!({"key": k, "effect": effect});
        if !v.is_empty() {
            t["value"] = serde_json::json!(v);
        }
        t
    }).collect()).unwrap_or_default();
    if let Some(n) = a.given("--mtu") {
        rt::set_mtu(&n).unwrap_or_else(|e| die(format!("--mtu {e}")));
    }
    if let Some(d) = a.given("--root-dir").filter(|d| !d.is_empty()) {
        kubelet::set(&d).unwrap_or_else(|e| die(format!("--root-dir {e}")));
    }
    if let Some(f) = a.given("--resolv-conf").filter(|f| !f.is_empty()) {
        resolvconf::set(&f).unwrap_or_else(|e| die(format!("--resolv-conf {e}")));
    }
    oci::set_insecure(insecure_registries(a, std::path::Path::new(CONTAINERD_CERTS_D)));
    seccomp::set_default(a.has("--seccomp-default"));
    // CDI: where its specs are, and the runtime handlers run as crun plus CDI devices; none by
    // default (a pod of another handler than runc/crun is refused).
    if let Some(d) = a.given("--cdi-spec-dirs") {
        cdi::set_dirs(d.split(',').map(str::trim).filter(|x| !x.is_empty()).map(PathBuf::from).collect());
    }
    if let Some(h) = a.given("--runtime-handler") {
        cdi::set_handlers(cdi::parse_handlers(&h).unwrap_or_else(|e| die(format!("--runtime-handler {e}"))));
    }
    rt::asks::set_liveness_spacing(a.given("--liveness-restart-spacing").and_then(|s| s.parse().ok()));
    rt::asks::set_memory_qos(a.has("--memory-qos"), a.given("--memory-throttling-factor").and_then(|f| f.parse().ok()));
    rt::set_log_limits(a.given("--container-log-max-size").and_then(|q| obj::quantity(&serde_json::json!(q))).map(|q| q as u64),
        a.given("--container-log-max-files").and_then(|n| n.parse().ok()));
    rt::set_crashloop_max_backoff(a.given("--crashloop-max-backoff").map(|n| n.parse().unwrap_or(0))).unwrap_or_else(|e| die(e));
    node::Cfg {
        api,
        name,
        dir,
        runtime: a.flag("--runtime", "crun"),
        simulate,
        max_pods: a.given("--max-pods").and_then(|n| n.parse().ok()).unwrap_or(110),
        nodes: a.given("--nodes").and_then(|n| n.parse().ok()).unwrap_or(1),
        labels: a.given("--labels").map(|l| parse_list(&l)).unwrap_or_default(),
        taints,
        address,
        port: a.given("--port").and_then(|p| p.parse().ok()).unwrap_or(10250),
        token,
        identity,
        ca: ca.clone(),
        pod_cidr: a.given("--pod-cidr").or_else(|| a.given("--net").map(|n| format!("{n}.0/24"))),
        cluster_cidr: a.flag("--cluster-cidr", "10.90.0.0/16"),
        cluster_dns: a.given("--cluster-dns"),
        cni: a.given("--cni-conf-dir").map(|d| cni::Cni { conf_dir: d.into(),
            bin_dirs: a.flag("--cni-bin-dir", "/opt/cni/bin").split(':').map(std::path::PathBuf::from).collect() }),
        workers: a.given("--workers").and_then(|n| n.parse().ok()).unwrap_or(if simulate { 16 } else { 4 }),
        proxy: !a.has("--no-proxy") && !simulate,
        static_pods: a.given("--pod-manifest-path").filter(|d| !d.is_empty()).map(PathBuf::from),
        userns_range: a.given("--userns-range"),
        device_plugins: a.has("--device-plugins"),
    }
}

/// The flags a configuration object stands for, as `--name value` pairs.
fn config_flags(o: &serde_json::Map<String, serde_json::Value>, prefix: &str) -> Vec<String> {
    use serde_json::Value;
    let mut out = Vec::new();
    for (k, v) in o {
        let name = if prefix.is_empty() { k.clone() } else { format!("{prefix}-{k}") };
        if prefix.is_empty() && k == "log" {
            continue;
        }
        match v {
            Value::Object(inner) => out.extend(config_flags(inner, &name)),
            Value::Bool(true) => out.push(format!("--{name}")),
            // `auto-update: false` turns off what is on by default.
            Value::Bool(false) if name == "auto-update" => out.extend([format!("--{name}"), "off".into()]),
            Value::Bool(false) | Value::Null => {}
            Value::Array(items) => {
                let parts: Vec<String> = items.iter().map(|i| i.as_str().map(String::from).unwrap_or_else(|| i.to_string())).collect();
                out.extend([format!("--{name}"), parts.join(",")]);
            }
            Value::String(t) => out.extend([format!("--{name}"), t.clone()]),
            Value::Number(n) => out.extend([format!("--{name}"), n.to_string()]),
        }
    }
    out
}

/// What a server's usage report says of it: whether it is replicated (and over how many
/// servers), serves TLS, and the cluster's sizes and features, read from the store.
fn telemetry_server(a: &Args, st: &Arc<store::Store>) {
    // The servers there are now, not those of --raft-peers: a set grows (`kib promote`).
    telemetry::source("features", Box::new(|| {
        let n = replica::node().map_or(1, |n| replica::voters(&n.status()).len().max(1));
        serde_json::Map::from_iter([("ha_servers".to_string(), serde_json::json!(n))])
    }));
    telemetry::feature("tls", serde_json::json!(a.has("--tls-cert")));
    let st = st.clone();
    telemetry::source("cluster", Box::new(move || {
        // The objects taken in a moment (each an Arc), looked into without the store's lock.
        let all: Vec<(Arc<str>, store::O)> = st.lock().list("").map(|(k, o)| (k.clone(), o.clone())).collect();
        telemetry::cluster(all.iter().map(|(k, o)| (&**k, &*o.raw)))
    }));
}

/// What a node's usage report says of it: its network plugin, static pods and the features
/// its flags turn on.
#[cfg(target_os = "linux")]
fn telemetry_node(a: &Args, cfg: &node::Cfg) {
    use serde_json::json;
    telemetry::feature("device_plugins", json!(cfg.device_plugins));
    telemetry::feature("cdi_runtime_handlers", json!(a.has("--runtime-handler")));
    telemetry::feature("userns_range", json!(cfg.userns_range.is_some()));
    telemetry::feature("seccomp_default", json!(a.has("--seccomp-default")));
    telemetry::feature("service_proxy", json!(cfg.proxy));
    telemetry::feature("simulated", json!(cfg.simulate));
    telemetry::feature("kubeconfig_join", json!(a.has("--kubeconfig")));
    // The runtime's name and version: asked once (it runs crun --version), only when reported.
    if telemetry::active() {
        let v = if cfg.simulate { "kib-sim://1".to_string() } else { rt::version(&cfg.runtime) };
        telemetry::feature("runtime", json!(telemetry::runtime_name(&v)));
    }
    let pods_dir = cfg.dir.join("pods");
    let (cni, statics) = (cfg.cni.clone(), cfg.static_pods.clone());
    telemetry::source("features", Box::new(move || {
        let mut m = serde_json::Map::new();
        // kib's own bridge, a CNI plugin (by name if well known), or none written yet.
        let net = cni.as_ref().map_or("kib", |c| c.config().map_or("none", |v| telemetry::cni_name(&v)));
        m.insert("cni".into(), json!(net));
        let manifests = statics.as_ref().and_then(|d| std::fs::read_dir(d).ok()).map_or(0, |d| d.flatten()
            .filter(|e| !e.file_name().to_string_lossy().starts_with('.') && formats::Format::of_path(&e.path()).is_some()).count());
        m.insert("static_pods".into(), json!(telemetry::range(manifests as u64)));
        // kib's memory per pod on this node, to the MiB.
        let here = std::fs::read_dir(&pods_dir).map_or(0, |d| d.flatten().count());
        m.insert("pods_here".into(), json!(telemetry::range(here as u64)));
        m.insert("kib_memory_per_pod_mib".into(), json!((here > 0).then(|| telemetry::rss_bytes() / here as u64 >> 20)));
        m
    }));
}

/// `kib telemetry show|on|off`.
fn telemetry_command(a: &Args, tel: &telemetry::Settings) {
    match a.0.get(1).map(String::as_str).unwrap_or("show") {
        "show" => {
            let dir = telemetry::client_dir(a.given("--dir").as_deref()).unwrap_or_else(|| PathBuf::from("/var/lib/kib"));
            print!("{}", telemetry::show(&dir, tel));
        }
        sub @ ("on" | "off") => {
            // Without --config: this user's commands and clusters, and kib's services here.
            let files: Vec<String> = match a.given("--config") {
                Some(f) => vec![f],
                None => {
                    cluster::keep_telemetry(sub == "off").unwrap_or_else(|e| die(e));
                    println!("telemetry: {sub}, for your commands and your clusters");
                    telemetry::CONFIGS.iter().filter(|f| std::path::Path::new(f).exists()).map(|f| f.to_string()).collect()
                }
            };
            for f in &files {
                let written = std::fs::read_to_string(f).and_then(|text| std::fs::write(f, telemetry::set_in_config(&text, sub == "on")));
                match written {
                    Ok(()) => println!("telemetry: {sub}, in {f}"),
                    Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => die(format!("{f}: {e}; for kib's services on this machine: sudo kib telemetry {sub}")),
                    Err(e) => die(format!("{f}: {e}")),
                }
            }
            if sub == "off" {
                println!("Nothing more is sent, by a kib already running included.");
            } else {
                println!("A kib started while it was off needs a restart (systemctl restart kib-server kib-node).");
                if tel.why.contains(" is set") {
                    println!("Still off here: {}.", tel.why);
                }
            }
        }
        other => die(format!("kib telemetry {other}: show, on or off")),
    }
}

/// The server's configuration as the installer writes it, which `kib token` reads.
const SERVER_CONFIG: &str = "/etc/kib/kib.toon";

/// `kib token create|list|revoke`: with --server, --token-file and --ca-file, or --kubeconfig;
/// on a server, where its configuration says (`main` read it).
fn token_command(a: &Args) -> Result<(), String> {
    let (listen, ca) = (a.given("--listen"), a.given("--ca-file").or_else(|| a.given("--root-ca-file")));
    let local = listen.as_ref().map(|l| (if a.has("--tls-cert") { "https" } else { "http" }, l.rsplit(':').next().unwrap_or("6443").to_string()));
    let server = a.given("--server").or_else(|| local.as_ref().map(|(scheme, port)| format!("{scheme}://127.0.0.1:{port}")));
    if let (Some((scheme, _)), None) = (&local, a.given("--server")) {
        if *scheme == "http" || !a.has("--cluster-signing-cert-file") {
            eprintln!("kib: this server signs no certificates, so no node can join with a key: it needs tls-cert, token-file, cluster-signing-cert-file and \
                cluster-signing-key-file in its configuration (install.sh writes them with KIB_TLS=self-signed)");
        }
    }
    let token = match a.given("--token-file") {
        Some(f) => Some(std::fs::read_to_string(&f).map_err(|e| format!("{f}: {e}{}", if e.kind() == std::io::ErrorKind::PermissionDenied { " (sudo kib token ...)" } else { "" }))?.trim().to_string()),
        None => None,
    };
    let api = apply::connect(server.clone(), token, ca.clone(), a.given("--kubeconfig"))?;
    let join = |key: &str| {
        // Where the other machines reach this server, and the CA of its certificate.
        let url = match &local {
            Some((scheme, port)) if a.given("--server").is_none() => {
                let host = a.given("--advertise-address").unwrap_or_else(|| util::local_address("1.1.1.1", 53));
                format!("{scheme}://{}:{port}", if host.contains(':') { format!("[{host}]") } else { host })
            }
            _ => api.origin(),
        };
        let ca = match &ca {
            Some(f) => format!(" KIB_CA={}", util::b64(&std::fs::read(f).map_err(|e| format!("{f}: {e}"))?)),
            None => String::new(),
        };
        Ok(format!("curl -fsSL https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh | sudo KIB_ROLE=node KIB_SERVER={url} KIB_JOIN_KEY={key}{ca} sh"))
    };
    let words: Vec<String> = std::env::args().skip(2).collect();
    join::cli(&api, &words, &join)
}

fn main() {
    // mimalloc's mi_option_e, 2.x's and 3.x's: arena_eager_commit is 4, purge_delay 15. Commit
    // arenas past the first (heap.rs) as they fill, not all at once; give freed memory back
    // after KIB_PURGE_MS (default 100 ms: sooner costs page faults, later costs memory).
    extern "C" {
        fn mi_option_set(option: i32, value: std::ffi::c_long);
    }
    let purge: std::ffi::c_long = std::env::var("KIB_PURGE_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(100);
    unsafe {
        mi_option_set(4, 0);
        mi_option_set(15, purge);
    }
    util::raise_nofile();
    // Inside a pod's container kib is bind-mounted as /.kib/init and runs as its PID 1.
    #[cfg(target_os = "linux")]
    if std::env::args().next().map_or(false, |a| a.ends_with("/.kib/init")) {
        init::run();
    }
    // A pod's own PID namespace for shareProcessNamespace, held by a PID 1 that only reaps.
    #[cfg(target_os = "linux")]
    if std::env::args().nth(1).as_deref() == Some("pidns-hold") {
        rt::pidns_hold(std::env::args().nth(2).unwrap_or_default(), std::env::args().nth(3));
    }
    // A pod's user namespace and the network namespace it owns, while they are mapped and kept (see userns::make).
    #[cfg(target_os = "linux")]
    if std::env::args().nth(1).as_deref() == Some("userns-hold") {
        userns::hold();
    }
    // The write end of a container's stdin FIFO, held while the container runs (see rt::container_stdin).
    #[cfg(target_os = "linux")]
    if std::env::args().nth(1).as_deref() == Some("stdin-hold") {
        rt::stdin_hold(std::env::args().nth(2).unwrap_or_default());
    }
    // The parent of a container's command that is PID 1 itself, while it runs (see pid1::hold).
    #[cfg(target_os = "linux")]
    if std::env::args().nth(1).as_deref() == Some("pid1-hold") {
        pid1::hold(std::env::args().skip(2).collect());
    }
    // The network policies' rules taken away, by install.sh --uninstall: `nft` may not be there.
    #[cfg(target_os = "linux")]
    if std::env::args().nth(1).as_deref() == Some("network-policies-forget") {
        netpol::forget();
        return;
    }
    // A device plugin for end-to-end checks of --device-plugins, in builds made for them.
    #[cfg(all(target_os = "linux", feature = "fake-device-plugin"))]
    if std::env::args().nth(1).as_deref() == Some("fake-device-plugin") {
        log::init(None);
        devices::fake::main(&std::env::args().skip(2).collect::<Vec<_>>());
    }
    let mut a = Args(std::env::args().skip(1).collect());
    // A configuration file in TOON: each top-level key is the flag of that name (nested
    // objects join with '-': `tls:` then `cert:` is --tls-cert); the command line wins.
    let mut log_cfg = None;
    let cmd = a.0.first().cloned().unwrap_or_default();
    // `kib telemetry` reads the packaged configuration when given none: the daemons' setting.
    let config = a.given("--config").or_else(|| (cmd == "telemetry").then(|| telemetry::CONFIGS.iter().find(|f| std::path::Path::new(f).exists()).map(|f| f.to_string())).flatten())
        // And `kib token` the server's, on a server, when not told where the cluster is.
        .or_else(|| (cmd == "token" && !a.has("--server") && !a.has("--kubeconfig") && std::path::Path::new(SERVER_CONFIG).exists()).then(|| SERVER_CONFIG.to_string()));
    // The configuration's format, for the usage report: TOON unless named otherwise.
    let config_format = config.as_deref().map_or("flags", |f| formats::Format::of_path(std::path::Path::new(f)).map_or("toon", telemetry::format_label));
    telemetry::feature("config_format", serde_json::json!(config_format));
    if let Some(f) = config {
        let text = std::fs::read_to_string(&f).unwrap_or_else(|e| die(format!("{f}: {e}")));
        let mut cfg = toon::parse(&text).unwrap_or_else(|e| die(format!("{f}: {e}")));
        let Some(obj) = cfg.as_object_mut() else { die(format!("{f}: the configuration must be an object")) };
        telemetry::config_file(&f);
        // `telemetry: true` and `false` say on and off: a boolean becomes a flag without a value, or none.
        if let Some(b) = obj.get("telemetry").and_then(serde_json::Value::as_bool) {
            obj.insert("telemetry".into(), serde_json::json!(if b { "on" } else { "off" }));
        }
        log_cfg = obj.get("log").cloned();
        a.0.extend(config_flags(obj, ""));
    }
    log::init(log_cfg.as_ref());
    let tel = telemetry::settings(a.given("--telemetry").as_deref(), a.given("--telemetry-key").as_deref(), a.given("--telemetry-endpoint").as_deref(), &|k| std::env::var(k).ok())
        .unless(telemetry::kept_off());
    let dir = PathBuf::from(a.flag("--dir", "/var/lib/kib"));
    if let Some(d) = a.given("--cluster-domain").filter(|d| !d.is_empty()) {
        util::set_cluster_domain(&d).unwrap_or_else(|e| die(format!("--cluster-domain {e}")));
    }
    if matches!(cmd.as_str(), "apply" | "convert" | "tui" | "pull" | "version") {
        telemetry::client(&cmd, telemetry::client_dir(a.given("--dir").as_deref()), tel.clone());
    }
    match cmd.as_str() {
        "version" | "--version" => println!("kib {}", env!("CARGO_PKG_VERSION")),
        "telemetry" => telemetry_command(&a, &tel),
        "token" => token_command(&a).unwrap_or_else(|e| die(e)),
        #[cfg(target_os = "linux")]
        "update" => std::process::exit(update::cli(&a.0)),
        #[cfg(target_os = "linux")]
        "update-guard" => update::guard(&a.0.get(1).cloned().unwrap_or_default()),
        #[cfg(target_os = "macos")]
        "update" | "update-guard" => die("kib updates itself on Linux, where its servers and nodes run; here: brew upgrade kib".into()),
        #[cfg(all(not(target_os = "linux"), not(target_os = "macos")))]
        "update" | "update-guard" => die("kib updates itself on Linux, where its servers and nodes run".into()),
        #[cfg(target_os = "linux")]
        "promote" => {
            if let Err(e) = promote::main(&a.0[1..]) {
                die(e);
            }
        }
        "server" => {
            let (st, listen) = server(&a, &dir);
            telemetry::start("server", &dir, tel);
            telemetry_server(&a, &st);
            #[cfg(target_os = "linux")]
            update::start("server", a.0.clone(), vec![update::server_check(listen, a.has("--tls-cert"))]);
            #[cfg(not(target_os = "linux"))]
            let _ = listen;
            loop {
                std::thread::park();
            }
        }
        #[cfg(target_os = "linux")]
        "node" => {
            // A node another agent still runs (kubelet, or its containers under containerd): two
            // runtimes for the same pods would fight over their network and volumes (Calico names
            // a pod's host interface after the pod, so a second sandbox takes the first's away).
            if !a.has("--take-over") && !a.has("--simulate") {
                if let Some(why) = node::other_agent() {
                    die(format!("{why}: stop it first (and remove its pods: crictl rmp -fa), or pass --take-over"));
                }
            }
            let cfg = node_cfg(&a, dir.clone(), &a.flag("--server", "http://127.0.0.1:8080"));
            telemetry::start("node", &dir, tel);
            telemetry_node(&a, &cfg);
            // Promotable to the control plane: the server it would start, if asked.
            if let Some(args) = a.given("--control-plane-args") {
                replica::serve_when_asked(cfg.api.clone(), cfg.name.clone(), args.split_whitespace().map(String::from).collect());
            }
            if !cfg.simulate {
                update::start("node", a.0.clone(), vec![update::node_check()]);
                // The servers the control plane has besides, or gets later.
                if cfg.api.base.tls && !a.has("--kubeconfig") {
                    replica::follow_servers(cfg.api.clone(), dir.clone());
                }
            }
            if let Err(e) = node::run(cfg) {
                die(e);
            }
        }
        #[cfg(target_os = "linux")]
        "pull" => {
            // Images into the node's store ahead of time (a control plane's, before kib node takes
            // over from kubelet: its API is down while they would be fetched otherwise).
            // Named on the command line only: `a` also holds the configuration file's flags.
            let mut images = pull_images(std::env::args().skip(2));
            if let Some(m) = a.given("--manifests") {
                for p in staticpods::read(std::path::Path::new(&m), "pull") {
                    for list in ["initContainers", "containers"] {
                        for c in p["spec"][list].as_array().into_iter().flatten() {
                            if let Some(i) = c["image"].as_str().filter(|i| !images.iter().any(|x| x == *i)) {
                                images.push(i.to_string());
                            }
                        }
                    }
                }
            }
            if images.is_empty() {
                die("kib pull [--dir DIR] [--manifests DIR] [--insecure-registries H,...] IMAGE...: no image named".into());
            }
            oci::set_insecure(insecure_registries(&a, std::path::Path::new(CONTAINERD_CERTS_D)));
            let store = dir.join("images");
            let mut failed = 0;
            for image in &images {
                let t = std::time::Instant::now();
                match oci::pull(image, &store, false, &[], &|| false) {
                    Ok(_) => println!("{image}: pulled in {:.1} s", t.elapsed().as_secs_f64()),
                    Err(e) => {
                        eprintln!("{image}: {e}");
                        failed += 1;
                    }
                }
            }
            if failed > 0 {
                std::process::exit(1);
            }
        }
        "apply" | "convert" => {
            // Every -f (or --filename), in order; the format of each by --from, its extension or its look.
            let files: Vec<String> = a.0.windows(2).filter(|w| w[0] == "-f" || w[0] == "--filename").map(|w| w[1].clone()).collect();
            if files.is_empty() {
                die(format!("kib {cmd} -f FILE|DIR|- ...: no file given"));
            }
            let from = a.given("--from").map(|f| formats::Format::name(&f).unwrap_or_else(|| die(format!("--from {f}: json, yaml, toml or toon"))));
            let objs = apply::read(&files, from).unwrap_or_else(|e| die(e));
            if cmd == "convert" {
                let to = a.given("--to").or_else(|| a.given("-o")).unwrap_or_else(|| die("kib convert: --to json|yaml|toml|toon".into()));
                let to = formats::Format::name(&to).unwrap_or_else(|| die(format!("--to {to}: json, yaml, toml or toon")));
                telemetry::format_used("write", to);
                let objs: Vec<serde_json::Value> = objs.into_iter().map(|(_, o)| o).collect();
                print!("{}", formats::write_all(&objs, to).unwrap_or_else(|e| die(e)));
            } else {
                let api = apply::connect(a.given("--server"), a.given("--token-file").map(|_| a.token().unwrap_or_default()), a.given("--ca-file"), a.given("--kubeconfig"))
                    .unwrap_or_else(|e| die(e));
                let ns = a.given("--namespace").or_else(|| a.given("-n"));
                if apply::apply(&api, objs, ns.as_deref(), &mut std::io::stdout()) > 0 {
                    std::process::exit(1);
                }
            }
        }
        "cluster" => {
            if let Err(e) = cluster::main(&a.0[1..]) {
                die(e);
            }
        }
        "tui" => {
            let api = tui::connect(a.given("--kubeconfig"), a.given("--server"), a.given("--token-file").map(|_| a.token().unwrap_or_default()), a.given("--ca-file"))
                .unwrap_or_else(|e| die(e));
            let shown = match a.given("--once") {
                Some(tab) => tui::once(api, &tab),
                None => tui::run(api),
            };
            if let Err(e) = shown {
                die(e);
            }
        }
        #[cfg(target_os = "linux")]
        "serve" => {
            let (st, listen) = server(&a, &dir);
            let scheme = if a.has("--tls-cert") { "https" } else { "http" };
            let host = listen.replace("0.0.0.0", "127.0.0.1");
            let mut cfg = node_cfg(&a, dir.clone(), &format!("{scheme}://{host}"));
            telemetry::start("serve", &dir, tel);
            telemetry_server(&a, &st);
            telemetry_node(&a, &cfg);
            if cfg.token.is_none() {
                // Nobody but this host reads logs then.
                cfg.address = a.flag("--address", "127.0.0.1");
            }
            if !cfg.simulate {
                update::start("serve", a.0.clone(), vec![update::server_check(listen.clone(), a.has("--tls-cert")), update::node_check()]);
            }
            if let Err(e) = node::run(cfg) {
                die(e);
            }
        }
        #[cfg(not(target_os = "linux"))]
        "node" | "pull" | "serve" | "promote" => die(format!("{cmd} needs Linux: run it on a Linux host or VM")),
        _ => {
            // The local clusters right after the first line: what to try first.
            let (head, rest) = USAGE.split_once("\n\n").unwrap_or((USAGE, ""));
            eprintln!("{head}\n\n{}\n\n{rest}", cluster::USAGE);
            std::process::exit(2);
        }
    }
}

#[cfg(test)]
mod tests {
    /// The text of the heredoc install.sh's function `name` prints.
    fn heredoc(script: &str, name: &str) -> String {
        let start = script.find(&format!("\n{name}() {{\n  cat << 'EOF'\n")).unwrap_or_else(|| panic!("install.sh: no {name}()"));
        let body = &script[start..];
        let body = &body[body.find("'EOF'\n").unwrap() + 6..];
        body[..body.find("\nEOF\n").unwrap() + 1].to_string()
    }

    #[test]
    fn install_sh_writes_the_units_and_configuration_the_packages_ship() {
        // curl | sh has no checkout to read them from: install.sh carries copies, kept equal here.
        let script = include_str!("../install.sh");
        assert_eq!(heredoc(script, "unit_server"), include_str!("../packaging/systemd/kib-server.service"));
        assert_eq!(heredoc(script, "unit_node"), include_str!("../packaging/systemd/kib-node.service"));
        assert_eq!(heredoc(script, "toon_server"), include_str!("../packaging/kib.toon"));
        assert_eq!(heredoc(script, "toon_node"), include_str!("../packaging/node.toon"));
    }

    /// The certificate install.sh makes names what pods reach the API server by, whatever the
    /// network and the domain; and, made again, every name it had.
    #[cfg(target_os = "linux")]
    #[test]
    fn install_sh_names_the_kubernetes_service_in_its_certificate() {
        let d = std::env::temp_dir().join(format!("kib-sans-{}", crate::util::hex(&crate::util::random(6))));
        std::fs::create_dir_all(&d).unwrap();
        // The functions of the script, without the line that runs it.
        let script = include_str!("../install.sh").strip_suffix("\nmain \"$@\"\n").expect("install.sh ends with main \"$@\"");
        std::fs::write(d.join("sans.sh"), format!("{script}\nETC=$1\nsans\n")).unwrap();
        let sans = |more: &str| -> Vec<String> {
            let o = std::process::Command::new("sh").arg(d.join("sans.sh")).arg(&d).env("KIB_SANS", more).output().unwrap();
            assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
            String::from_utf8(o.stdout).unwrap().lines().map(String::from).collect()
        };
        let has = |names: &[String], all: &[String]| all.iter().for_each(|n| assert!(names.contains(n), "no {n} in {names:?}"));
        let first = sans("kib.example.com, 192.0.2.7");
        has(&first, &crate::util::api_names(crate::util::DOMAIN));
        has(&first, &["10.96.0.1", "127.0.0.1", "kib.example.com", "192.0.2.7"].map(String::from));
        std::fs::write(d.join("kib.toon"), "listen: 0.0.0.0:6443\nservice-network: \"10.55\"\ncluster-domain: k8s.example.com # ours\n").unwrap();
        // The server's certificate, as it was made: its names are kept without KIB_SANS.
        let (ca, ca_key) = crate::pki::tests::ca();
        let made = |ips: &[&str], names: &[&str]| {
            let ips: Vec<std::net::IpAddr> = ips.iter().map(|i| i.parse().unwrap()).collect();
            let names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
            std::fs::write(d.join("server.pem"), crate::pki::issue_server(ca, ca_key, "kib-server", &ips, &names, 3600).unwrap().0).unwrap();
            super::not_named(d.join("server.pem").to_str().unwrap())
        };
        // What the server says of it as it starts.
        assert_eq!(made(&["127.0.0.1", "192.0.2.7"], &["localhost", "kib.example.com"]), ["10.96.0.1", "kubernetes.default.svc", "kubernetes.default.svc.cluster.local"]);
        let again = sans("");
        has(&again, &crate::util::api_names("k8s.example.com"));
        has(&again, &["10.96.0.1", "10.55.0.1", "kubernetes.default.svc.cluster.local"].map(String::from));
        if std::process::Command::new("openssl").arg("version").output().is_ok() {
            has(&again, &["kib.example.com", "192.0.2.7"].map(String::from));
        }
        assert_eq!(again.iter().collect::<std::collections::HashSet<_>>().len(), again.len(), "each once: {again:?}");
        let (ips, names): (Vec<&str>, Vec<&str>) = first.iter().map(String::as_str).partition(|n| n.parse::<std::net::IpAddr>().is_ok());
        assert_eq!(made(&ips, &names), [""; 0]);
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn settings_of_the_place_are_in_the_help_the_configuration_and_the_docs() {
        let docs = include_str!("../docs/running.md");
        let docs = &docs[docs.find("\n## Settings that depend on the place\n").unwrap()..];
        for name in ["resolv-conf", "cluster-domain", "service-account-issuer", "root-dir", "mtu", "claims-dir"] {
            assert!(super::USAGE.contains(&format!("\n  --{name} ")), "--{name}: not in kib --help");
            // The line the docs give for it, read as /etc/kib/*.toon is.
            let line = docs.lines().find(|l| l.starts_with(&format!("{name}: "))).unwrap_or_else(|| panic!("{name}: no example in docs/running.md"));
            let conf = super::toon::parse(line).unwrap();
            let value = line[name.len() + 2..].trim_matches('"').to_string();
            assert_eq!(super::config_flags(conf.as_object().unwrap(), ""), [format!("--{name}"), value]);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn insecure_registries_from_the_flag_and_containerd() {
        let args = |l: &[&str]| super::Args(l.iter().map(|x| x.to_string()).collect());
        let d = std::env::temp_dir().join(format!("kib-insecure-{}", std::process::id()));
        std::fs::create_dir_all(d.join("c.example:5000")).unwrap();
        std::fs::write(d.join("c.example:5000").join("hosts.toml"), "server = \"http://c.example:5000\"\n").unwrap();
        let a = args(&["pull", "--insecure-registries", "A.example:30500, b.example:5000,", "a.example:30500/img:tag"]);
        assert_eq!(super::insecure_registries(&a, &d), ["a.example:30500", "b.example:5000", "c.example:5000"]);
        // Without the flag, containerd's alone; without either, none.
        let a = args(&["pull", "a.example:30500/img:tag"]);
        assert_eq!(super::insecure_registries(&a, &d), ["c.example:5000"]);
        assert!(super::insecure_registries(&a, &d.join("none")).is_empty());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pull_takes_no_flag_value_for_an_image() {
        let images = |l: &str| super::pull_images(l.split_whitespace().map(String::from));
        for f in ["--dir d", "--insecure-registries a.example:5000", "--manifests d", "--config node.toon",
            "--telemetry off", "--telemetry-key k", "--telemetry-endpoint http://127.0.0.1:1"] {
            assert_eq!(images(&format!("{f} a.example/x:1 b.example/y:2")), ["a.example/x:1", "b.example/y:2"], "{f} first");
            assert_eq!(images(&format!("a.example/x:1 {f} b.example/y:2")), ["a.example/x:1", "b.example/y:2"], "{f} between");
            assert!(images(f).is_empty(), "{f} alone");
        }
        assert!(images("--telemetry").is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn install_sh_checks_releases_with_the_release_key() {
        let script = include_str!("../install.sh");
        assert!(script.contains(&format!("\nRELEASE_KEY={}\n", crate::update::RELEASE_KEY)), "install.sh: RELEASE_KEY differs from src/update.rs");
    }
}
