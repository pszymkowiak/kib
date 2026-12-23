//! The cluster's signer: certificates for approved CertificateSigningRequests, issued by the
//! cluster CA (an ECDSA P-256 key), as kube-controller-manager's signers do; and the names of a
//! client certificate (CN the user, O the groups) for the API server's authentication.
//! DER is read and written by hand: only the few structures this needs.
use crate::util;
use serde_json::Value;
use std::sync::OnceLock;

/// The SHA-256 of the node server's certificate, as the Node object names it.
pub const SERVING_ANNOTATION: &str = "kib.io/serving-cert-sha256";

/// The CA that signs: its certificate (DER) and its key (PKCS#8).
struct Ca {
    cert: Vec<u8>,
    key: Vec<u8>,
}

static CA: OnceLock<Ca> = OnceLock::new();

/// Sets the signing CA from its PEM certificate and PEM PKCS#8 key.
pub fn set_ca(cert_pem: &str, key_pem: &str) -> Result<(), String> {
    let cert = pem_block(cert_pem, "CERTIFICATE").ok_or("no CERTIFICATE in the signing certificate file")?;
    let key = pem_block(key_pem, "PRIVATE KEY").ok_or("the signing key must be a PKCS#8 PRIVATE KEY (an ECDSA P-256 one)")?;
    let rng = ring::rand::SystemRandom::new();
    ring::signature::EcdsaKeyPair::from_pkcs8(&ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING, &key, &rng).map_err(|e| format!("signing key: {e}"))?;
    let _ = CA.set(Ca { cert, key });
    Ok(())
}

pub fn enabled() -> bool {
    CA.get().is_some()
}

/// The bytes of the first PEM block with this label.
pub fn pem_block(text: &str, label: &str) -> Option<Vec<u8>> {
    let begin = format!("-----BEGIN {label}-----");
    let end = format!("-----END {label}-----");
    let start = text.find(&begin)? + begin.len();
    let stop = start + text[start..].find(&end)?;
    let b64: String = text[start..stop].chars().filter(|c| !c.is_whitespace()).collect();
    util::unb64(&b64)
}

/// One DER element: its tag, and where its content and the whole of it lie.
struct Tlv {
    tag: u8,
    start: usize,
    body: usize,
    end: usize,
}

fn tlv(b: &[u8], at: usize) -> Option<Tlv> {
    let tag = *b.get(at)?;
    let first = *b.get(at + 1)? as usize;
    let (len, head) = if first < 0x80 {
        (first, 2)
    } else {
        let n = first & 0x7f;
        if n == 0 || n > 4 {
            return None;
        }
        let mut l = 0usize;
        for i in 0..n {
            l = (l << 8) | *b.get(at + 2 + i)? as usize;
        }
        (l, 2 + n)
    };
    let end = at.checked_add(head)?.checked_add(len)?;
    (end <= b.len()).then_some(Tlv { tag, start: at, body: at + head, end })
}

/// The elements inside a constructed one.
fn children(b: &[u8], t: &Tlv) -> Vec<Tlv> {
    let mut out = Vec::new();
    let mut at = t.body;
    while at < t.end {
        match tlv(b, at) {
            Some(c) => {
                at = c.end;
                out.push(c);
            }
            None => break,
        }
    }
    out
}

fn der(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    let n = body.len();
    if n < 0x80 {
        out.push(n as u8);
    } else {
        let bytes: Vec<u8> = n.to_be_bytes().iter().copied().skip_while(|b| *b == 0).collect();
        out.push(0x80 | bytes.len() as u8);
        out.extend(bytes);
    }
    out.extend_from_slice(body);
    out
}

fn seq(parts: &[Vec<u8>]) -> Vec<u8> {
    der(0x30, &parts.concat())
}

/// An OID from its dotted form.
fn oid(dotted: &str) -> Vec<u8> {
    let n: Vec<u64> = dotted.split('.').filter_map(|x| x.parse().ok()).collect();
    let mut body = vec![(n[0] * 40 + n[1]) as u8];
    for &v in &n[2..] {
        let mut chunk = vec![(v & 0x7f) as u8];
        let mut v = v >> 7;
        while v > 0 {
            chunk.push(0x80 | (v & 0x7f) as u8);
            v >>= 7;
        }
        chunk.reverse();
        body.extend(chunk);
    }
    der(0x06, &body)
}

/// A PKCS#10 request: its subject and public key, as they are written (DER).
pub fn parse_csr(b: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
    let top = tlv(b, 0)?;
    let info = children(b, &top).into_iter().next()?;
    let parts = children(b, &info);
    let (subject, spki) = (parts.get(1)?, parts.get(2)?);
    (subject.tag == 0x30 && spki.tag == 0x30).then(|| (b[subject.start..subject.end].to_vec(), b[spki.start..spki.end].to_vec()))
}

/// The common name and organizations a CertificateSigningRequest's spec asks for.
pub fn requested(spec: &Value) -> Option<(String, Vec<String>)> {
    let pem = String::from_utf8(util::unb64(spec["request"].as_str()?)?).ok()?;
    parse_csr(&pem_block(&pem, "CERTIFICATE REQUEST")?).map(|(subject, _)| names(&subject))
}

/// Why the cluster's CA signs no certificate of this subject, whoever approved it: it may do all
/// (system:masters, as kube-apiserver's CertificateSubjectRestriction), or it is a server of the
/// control plane to the others.
pub fn never_signed(signer: &str, cn: &str, orgs: &[String]) -> Option<String> {
    if !signer.starts_with("kubernetes.io/") {
        return None;
    }
    if orgs.iter().any(|o| o == "system:masters") {
        return Some(format!("use of {signer} signer with system:masters group is not allowed"));
    }
    cn.starts_with("kib-raft-").then(|| format!("use of {signer} signer for {cn}, a server of the control plane, is not allowed"))
}

/// A certificate's subject (DER), and its notAfter in seconds.
fn cert_subject(b: &[u8]) -> Option<Vec<u8>> {
    let top = tlv(b, 0)?;
    let tbs = children(b, &top).into_iter().next()?;
    let parts = children(b, &tbs);
    // [0] version, serial, signature, issuer, validity, subject
    let skip = usize::from(parts.first()?.tag == 0xa0);
    let subject = parts.get(skip + 4)?;
    Some(b[subject.start..subject.end].to_vec())
}

/// The key identifier of a SubjectPublicKeyInfo (DER): the SHA-1 of its subjectPublicKey bits,
/// RFC 5280 4.2.1.2 method 1, as openssl and kubeadm compute it.
fn key_id(spki: &[u8]) -> Option<Vec<u8>> {
    let top = tlv(spki, 0)?;
    let bits = children(spki, &top).into_iter().nth(1)?;
    (bits.tag == 0x03 && bits.end > bits.body).then_some(())?;
    Some(ring::digest::digest(&ring::digest::SHA1_FOR_LEGACY_USE_ONLY, &spki[bits.body + 1..bits.end]).as_ref().to_vec())
}

/// A certificate's extensions (DER, each a SEQUENCE of OID, critical?, OCTET STRING), and its
/// SubjectPublicKeyInfo.
fn cert_parts(b: &[u8]) -> Option<(Vec<Tlv>, Vec<u8>)> {
    let top = tlv(b, 0)?;
    let tbs = children(b, &top).into_iter().next()?;
    let parts = children(b, &tbs);
    let skip = usize::from(parts.first()?.tag == 0xa0);
    let spki = parts.get(skip + 5)?;
    let exts = parts.iter().find(|p| p.tag == 0xa3).and_then(|e| children(b, e).into_iter().next()).map(|s| children(b, &s)).unwrap_or_default();
    Some((exts, b[spki.start..spki.end].to_vec()))
}

/// The value (inside its OCTET STRING) of a certificate's extension with this OID (its DER body).
fn cert_ext(b: &[u8], oid_body: &[u8]) -> Option<Vec<u8>> {
    let (exts, _) = cert_parts(b)?;
    exts.iter().find_map(|e| {
        let kv = children(b, e);
        let k = kv.first()?;
        let v = kv.last()?;
        (k.tag == 0x06 && &b[k.body..k.end] == oid_body && v.tag == 0x04).then(|| b[v.body..v.end].to_vec())
    })
}

/// The key identifier a certificate issued by this CA names (authorityKeyIdentifier): the CA's
/// own subjectKeyIdentifier when it has one (a CA made by another tool may compute it
/// otherwise), else the identifier of its key.
fn ca_key_id(cert: &[u8]) -> Option<Vec<u8>> {
    if let Some(v) = cert_ext(cert, &[0x55, 0x1d, 0x0e]) {
        let t = tlv(&v, 0)?;
        if t.tag == 0x04 {
            return Some(v[t.body..t.end].to_vec());
        }
    }
    key_id(&cert_parts(cert)?.1)
}

/// The common name and the organizations of a Name (DER).
pub fn names(b: &[u8]) -> (String, Vec<String>) {
    let (mut cn, mut orgs) = (String::new(), Vec::new());
    let Some(top) = tlv(b, 0) else { return (cn, orgs) };
    for set in children(b, &top) {
        for atv in children(b, &set) {
            let kv = children(b, &atv);
            let (Some(k), Some(v)) = (kv.first(), kv.get(1)) else { continue };
            let text = String::from_utf8_lossy(&b[v.body..v.end]).into_owned();
            match &b[k.body..k.end] {
                [0x55, 0x04, 0x03] => cn = text,
                [0x55, 0x04, 0x0a] => orgs.push(text),
                _ => {}
            }
        }
    }
    (cn, orgs)
}

/// The user and groups of a client certificate (DER).
pub fn cert_user(cert: &[u8]) -> Option<(String, Vec<String>)> {
    let (cn, orgs) = names(&cert_subject(cert)?);
    (!cn.is_empty()).then_some((cn, orgs))
}

fn time(secs: i64) -> Vec<u8> {
    let st = util::stamp(secs); // 2026-12-12T22:00:00Z
    let digits: String = st.chars().filter(|c| c.is_ascii_digit()).collect();
    let year: i64 = st[..4].parse().unwrap_or(2000);
    if (1950..2050).contains(&year) {
        der(0x17, format!("{}Z", &digits[2..]).as_bytes())
    } else {
        der(0x18, format!("{digits}Z").as_bytes())
    }
}

/// The key usages of a CSR (spec.usages): the keyUsage bits and the extended usages' OIDs.
fn usages(list: &[String]) -> (u16, Vec<&'static str>) {
    let mut bits = 0u16;
    let mut ext = Vec::new();
    for u in list {
        match u.as_str() {
            "digital signature" => bits |= 1 << 15,
            "content commitment" => bits |= 1 << 14,
            "key encipherment" => bits |= 1 << 13,
            "data encipherment" => bits |= 1 << 12,
            "key agreement" => bits |= 1 << 11,
            "cert sign" => bits |= 1 << 10,
            "crl sign" => bits |= 1 << 9,
            "client auth" => ext.push("1.3.6.1.5.5.7.3.2"),
            "server auth" => ext.push("1.3.6.1.5.5.7.3.1"),
            "code signing" => ext.push("1.3.6.1.5.5.7.3.3"),
            "email protection" => ext.push("1.3.6.1.5.5.7.3.4"),
            _ => {}
        }
    }
    (bits, ext)
}

/// A certificate for the request (DER), valid from five minutes ago (clocks differ) for
/// `seconds`, with the usages asked; PEM.
pub fn sign(csr: &[u8], seconds: i64, usage: &[String]) -> Result<String, String> {
    let (subject, spki) = parse_csr(csr).ok_or("the request is not a PKCS#10 certificate request")?;
    sign_parts(subject, spki, seconds, usage)
}

/// The CA's certificate, PEM.
pub fn ca_pem() -> Option<String> {
    CA.get().map(|ca| pem("CERTIFICATE", &ca.cert))
}

/// The CA's private key, PEM: for another server of the same control plane only.
pub fn ca_key_pem() -> Option<String> {
    CA.get().map(|ca| pem("PRIVATE KEY", &ca.key))
}

fn pem(label: &str, der: &[u8]) -> String {
    let b64 = util::b64(der);
    let lines: Vec<&str> = b64.as_bytes().chunks(64).map(|c| std::str::from_utf8(c).unwrap_or("")).collect();
    format!("-----BEGIN {label}-----\n{}\n-----END {label}-----\n", lines.join("\n"))
}

/// The front proxy's client certificate (CN front-proxy-client), the API server's identity to
/// extension API servers, made once from a new key: certificate and PKCS#8 key, PEM.
pub fn front_proxy() -> Option<&'static (String, String)> {
    static FP: OnceLock<Option<(String, String)>> = OnceLock::new();
    FP.get_or_init(|| {
        CA.get()?;
        let rng = ring::rand::SystemRandom::new();
        let pkcs8 = ring::signature::EcdsaKeyPair::generate_pkcs8(&ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING, &rng).ok()?;
        let pair = ring::signature::EcdsaKeyPair::from_pkcs8(&ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8.as_ref(), &rng).ok()?;
        use ring::signature::KeyPair;
        let mut bits = vec![0u8];
        bits.extend_from_slice(pair.public_key().as_ref());
        let spki = seq(&[seq(&[oid("1.2.840.10045.2.1"), oid("1.2.840.10045.3.1.7")]), der(0x03, &bits)]);
        let subject = seq(&[der(0x31, &seq(&[oid("2.5.4.3"), der(0x0c, b"front-proxy-client")]))]);
        let cert = sign_parts(subject, spki, 10 * 365 * 86400, &["digital signature".into(), "client auth".into()]).ok()?;
        Some((cert, pem("PRIVATE KEY", pkcs8.as_ref())))
    }).as_ref()
}

/// A server's client certificate to the other servers of a replicated control plane: CN
/// kib-raft-<id> (which member it is, checked on what it sends), O system:masters (it passes
/// writes on to the leader, impersonating their user). Made once per process.
pub fn peer_client(id: u64) -> Option<&'static (String, String)> {
    static PC: OnceLock<Option<(String, String)>> = OnceLock::new();
    PC.get_or_init(|| {
        CA.get()?;
        let rng = ring::rand::SystemRandom::new();
        let pkcs8 = ring::signature::EcdsaKeyPair::generate_pkcs8(&ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING, &rng).ok()?;
        let pair = ring::signature::EcdsaKeyPair::from_pkcs8(&ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8.as_ref(), &rng).ok()?;
        use ring::signature::KeyPair;
        let mut bits = vec![0u8];
        bits.extend_from_slice(pair.public_key().as_ref());
        let spki = seq(&[seq(&[oid("1.2.840.10045.2.1"), oid("1.2.840.10045.3.1.7")]), der(0x03, &bits)]);
        let cn = format!("kib-raft-{id}");
        let subject = seq(&[der(0x31, &seq(&[oid("2.5.4.10"), der(0x0c, b"system:masters")])), der(0x31, &seq(&[oid("2.5.4.3"), der(0x0c, cn.as_bytes())]))]);
        let cert = sign_parts(subject, spki, 10 * 365 * 86400, &["digital signature".into(), "client auth".into()]).ok()?;
        Some((cert, pem("PRIVATE KEY", pkcs8.as_ref())))
    }).as_ref()
}

/// The API server's client certificate to kubelets and kib nodes (CN
/// kube-apiserver-kubelet-client, O system:masters, as kubeadm makes it), made once.
pub fn kubelet_client() -> Option<&'static (String, String)> {
    static KC: OnceLock<Option<(String, String)>> = OnceLock::new();
    KC.get_or_init(|| {
        CA.get()?;
        let rng = ring::rand::SystemRandom::new();
        let pkcs8 = ring::signature::EcdsaKeyPair::generate_pkcs8(&ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING, &rng).ok()?;
        let pair = ring::signature::EcdsaKeyPair::from_pkcs8(&ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8.as_ref(), &rng).ok()?;
        use ring::signature::KeyPair;
        let mut bits = vec![0u8];
        bits.extend_from_slice(pair.public_key().as_ref());
        let spki = seq(&[seq(&[oid("1.2.840.10045.2.1"), oid("1.2.840.10045.3.1.7")]), der(0x03, &bits)]);
        let subject = seq(&[der(0x31, &seq(&[oid("2.5.4.10"), der(0x0c, b"system:masters")])), der(0x31, &seq(&[oid("2.5.4.3"), der(0x0c, b"kube-apiserver-kubelet-client")]))]);
        let cert = sign_parts(subject, spki, 10 * 365 * 86400, &["digital signature".into(), "client auth".into()]).ok()?;
        Some((cert, pem("PRIVATE KEY", pkcs8.as_ref())))
    }).as_ref()
}

fn sign_parts(subject: Vec<u8>, spki: Vec<u8>, seconds: i64, usage: &[String]) -> Result<String, String> {
    let ca = CA.get().ok_or("no signing CA")?;
    let issuer = cert_subject(&ca.cert).ok_or("the signing certificate cannot be read")?;
    let issuer_id = ca_key_id(&ca.cert).ok_or("the signing certificate cannot be read")?;
    build(subject, spki, issuer, issuer_id, &ca.key, seconds, usage, Vec::new(), false)
}

/// A new P-256 key: its PKCS#8 document and its SubjectPublicKeyInfo.
fn new_key() -> Result<(Vec<u8>, Vec<u8>), String> {
    let rng = ring::rand::SystemRandom::new();
    let pkcs8 = ring::signature::EcdsaKeyPair::generate_pkcs8(&ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING, &rng).map_err(|e| e.to_string())?;
    let pair = ring::signature::EcdsaKeyPair::from_pkcs8(&ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8.as_ref(), &rng).map_err(|e| e.to_string())?;
    use ring::signature::KeyPair;
    let mut bits = vec![0u8];
    bits.extend_from_slice(pair.public_key().as_ref());
    let spki = seq(&[seq(&[oid("1.2.840.10045.2.1"), oid("1.2.840.10045.3.1.7")]), der(0x03, &bits)]);
    Ok((pkcs8.as_ref().to_vec(), spki))
}

/// A new P-256 private key, PKCS#8 PEM.
pub fn private_key() -> Result<String, String> {
    new_key().map(|(pkcs8, _)| pem("PRIVATE KEY", &pkcs8))
}

fn pair(key_pem: &str) -> Result<ring::signature::EcdsaKeyPair, String> {
    let key = pem_block(key_pem, "PRIVATE KEY").ok_or("no PRIVATE KEY (PKCS#8)")?;
    ring::signature::EcdsaKeyPair::from_pkcs8(&ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING, &key, &ring::rand::SystemRandom::new()).map_err(|e| format!("not an ECDSA P-256 key: {e}"))
}

/// A certificate request (PKCS#10, PEM) for this common name and these organizations, signed
/// with the key it is for.
pub fn certificate_request(cn: &str, orgs: &[&str], key_pem: &str) -> Result<String, String> {
    use ring::signature::KeyPair;
    let key = pair(key_pem)?;
    let mut bits = vec![0u8];
    bits.extend_from_slice(key.public_key().as_ref());
    let spki = seq(&[seq(&[oid("1.2.840.10045.2.1"), oid("1.2.840.10045.3.1.7")]), der(0x03, &bits)]);
    let rdn = |id: &str, v: &str| der(0x31, &seq(&[oid(id), der(0x0c, v.as_bytes())]));
    let mut subject: Vec<Vec<u8>> = orgs.iter().map(|o| rdn("2.5.4.10", o)).collect();
    subject.push(rdn("2.5.4.3", cn));
    // Version 1 (0), the subject, its key, no attributes.
    let info = seq(&[der(0x02, &[0]), seq(&subject), spki, der(0xa0, &[])]);
    let sig = key.sign(&ring::rand::SystemRandom::new(), &info).map_err(|e| e.to_string())?;
    let mut bitstr = vec![0u8];
    bitstr.extend_from_slice(sig.as_ref());
    Ok(pem("CERTIFICATE REQUEST", &seq(&[info, seq(&[oid("1.2.840.10045.4.3.2")]), der(0x03, &bitstr)])))
}

/// `data` signed with this key (ECDSA P-256, SHA-256).
pub fn sign_data(key_pem: &str, data: &[u8]) -> Result<Vec<u8>, String> {
    pair(key_pem)?.sign(&ring::rand::SystemRandom::new(), data).map(|s| s.as_ref().to_vec()).map_err(|e| e.to_string())
}

/// Whether the key of this certificate (DER, ECDSA P-256) signed `data`.
pub fn signed_by(cert: &[u8], data: &[u8], sig: &[u8]) -> bool {
    (|| {
        let spki = cert_parts(cert)?.1;
        let bits = children(&spki, &tlv(&spki, 0)?).into_iter().nth(1).filter(|b| b.tag == 0x03 && b.end > b.body)?;
        ring::signature::UnparsedPublicKey::new(&ring::signature::ECDSA_P256_SHA256_ASN1, &spki[bits.body + 1..bits.end]).verify(data, sig).ok()
    })().is_some()
}

/// When a certificate (DER) begins and ceases to be valid, in seconds.
pub fn validity(cert: &[u8]) -> Option<(i64, i64)> {
    let top = tlv(cert, 0)?;
    let tbs = children(cert, &top).into_iter().next()?;
    let parts = children(cert, &tbs);
    let skip = usize::from(parts.first()?.tag == 0xa0);
    let times = children(cert, parts.get(skip + 3)?);
    let read = |t: &Tlv| {
        let text = std::str::from_utf8(&cert[t.body..t.end]).ok()?.strip_suffix('Z')?;
        // UTCTime has two digits of the year: 50 and above are of the last century.
        let full = if t.tag == 0x17 { format!("{}{text}", if text.get(..2)? < "50" { "20" } else { "19" }) } else { text.to_string() };
        (full.len() == 14 && full.bytes().all(|b| b.is_ascii_digit()))
            .then(|| util::epoch(&format!("{}-{}-{}T{}:{}:{}Z", &full[..4], &full[4..6], &full[6..8], &full[8..10], &full[10..12], &full[12..])))
    };
    Some((read(times.first()?)?, read(times.get(1)?)?))
}

fn common_name(cn: &str) -> Vec<u8> {
    seq(&[der(0x31, &seq(&[oid("2.5.4.3"), der(0x0c, cn.as_bytes())]))])
}

/// The subjectAltName extension for these addresses and names.
fn alt_names(ips: &[std::net::IpAddr], names: &[String]) -> Vec<u8> {
    let mut alt: Vec<Vec<u8>> = names.iter().map(|n| der(0x82, n.as_bytes())).collect();
    for ip in ips {
        alt.push(match ip {
            std::net::IpAddr::V4(a) => der(0x87, &a.octets()),
            std::net::IpAddr::V6(a) => der(0x87, &a.octets()),
        });
    }
    seq(&[oid("2.5.29.17"), der(0x04, &seq(&alt))])
}

/// A self-signed certificate of a new P-256 key, for a server reached by these addresses and
/// names: certificate and PKCS#8 key, PEM. Who connects pins it (its SHA-256) rather than a CA.
pub fn self_signed(cn: &str, ips: &[std::net::IpAddr], names: &[String], seconds: i64) -> Result<(String, String), String> {
    let (pkcs8, spki) = new_key()?;
    let subject = common_name(cn);
    let id = key_id(&spki).ok_or("bad key")?;
    let cert = build(subject.clone(), spki, subject, id, &pkcs8, seconds, &["digital signature".into(), "server auth".into()], vec![alt_names(ips, names)], false)?;
    Ok((cert, pem("PRIVATE KEY", &pkcs8)))
}

/// A new CA, as `openssl req -x509` makes one for kib (hack/cluster.sh): a P-256 key and its
/// self-signed certificate, allowed to sign others. Certificate and PKCS#8 key, PEM.
pub fn new_ca(cn: &str, seconds: i64) -> Result<(String, String), String> {
    let (pkcs8, spki) = new_key()?;
    let subject = common_name(cn);
    let id = key_id(&spki).ok_or("bad key")?;
    let cert = build(subject.clone(), spki, subject, id, &pkcs8, seconds, &["cert sign".into(), "crl sign".into()], Vec::new(), true)?;
    Ok((cert, pem("PRIVATE KEY", &pkcs8)))
}

/// A server certificate of a new P-256 key issued by this CA (PEM certificate and PKCS#8 key),
/// for these addresses and names: certificate and PKCS#8 key, PEM.
pub fn issue_server(ca_cert: &str, ca_key: &str, cn: &str, ips: &[std::net::IpAddr], names: &[String], seconds: i64) -> Result<(String, String), String> {
    let cert = pem_block(ca_cert, "CERTIFICATE").ok_or("no CERTIFICATE in the CA's certificate")?;
    let key = pem_block(ca_key, "PRIVATE KEY").ok_or("the CA's key must be a PKCS#8 PRIVATE KEY")?;
    let issuer = cert_subject(&cert).ok_or("the CA's certificate cannot be read")?;
    let issuer_id = ca_key_id(&cert).ok_or("the CA's certificate cannot be read")?;
    let (pkcs8, spki) = new_key()?;
    let usage = ["digital signature".into(), "server auth".into()];
    let cert = build(common_name(cn), spki, issuer, issuer_id, &key, seconds, &usage, vec![alt_names(ips, names)], false)?;
    Ok((cert, pem("PRIVATE KEY", &pkcs8)))
}

#[allow(clippy::too_many_arguments)]
/// A certificate; `issuer_id`: the issuer's key identifier (authorityKeyIdentifier; strict
/// verifiers, such as Python 3.13's ssl, refuse a certificate without it); `ca`: one that may
/// sign others (basicConstraints CA:TRUE). Never set for a requested certificate: a CSR asking
/// for the cert sign usage does not make a CA.
fn build(subject: Vec<u8>, spki: Vec<u8>, issuer: Vec<u8>, issuer_id: Vec<u8>, key: &[u8], seconds: i64, usage: &[String], more: Vec<Vec<u8>>, ca: bool) -> Result<String, String> {
    let now = util::unix();
    let mut serial = util::random(16);
    serial[0] = (serial[0] & 0x7f) | 0x01;
    let alg = seq(&[oid("1.2.840.10045.4.3.2")]);
    let (bits, ext) = usages(usage);
    let constraints = if ca { seq(&[der(0x01, &[0xff])]) } else { seq(&[]) };
    let mut exts = vec![seq(&[oid("2.5.29.19"), der(0x01, &[0xff]), der(0x04, &constraints)])];
    if bits != 0 {
        let bytes = bits.to_be_bytes();
        let used = if bytes[1] == 0 { &bytes[..1] } else { &bytes[..] };
        let unused = used.last().map_or(0, |b| b.trailing_zeros().min(7) as u8);
        let mut body = vec![unused];
        body.extend_from_slice(used);
        exts.push(seq(&[oid("2.5.29.15"), der(0x01, &[0xff]), der(0x04, &der(0x03, &body))]));
    }
    if !ext.is_empty() {
        let oids: Vec<Vec<u8>> = ext.iter().map(|o| oid(o)).collect();
        exts.push(seq(&[oid("2.5.29.37"), der(0x04, &seq(&oids))]));
    }
    let subject_id = key_id(&spki).ok_or("the public key cannot be read")?;
    exts.push(seq(&[oid("2.5.29.14"), der(0x04, &der(0x04, &subject_id))]));
    exts.push(seq(&[oid("2.5.29.35"), der(0x04, &seq(&[der(0x80, &issuer_id)]))]));
    exts.extend(more);
    let tbs = seq(&[
        der(0xa0, &der(0x02, &[2])),
        der(0x02, &serial),
        alg.clone(),
        issuer,
        seq(&[time(now - 300), time(now + seconds)]),
        subject,
        spki,
        der(0xa3, &seq(&exts)),
    ]);
    let rng = ring::rand::SystemRandom::new();
    let key = ring::signature::EcdsaKeyPair::from_pkcs8(&ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING, key, &rng).map_err(|e| e.to_string())?;
    let sig = key.sign(&rng, &tbs).map_err(|e| e.to_string())?;
    let mut bitstr = vec![0u8];
    bitstr.extend_from_slice(sig.as_ref());
    let cert = seq(&[tbs, alg, der(0x03, &bitstr)]);
    Ok(pem("CERTIFICATE", &cert))
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use std::process::Command;

    /// A CertificateSigningRequest's spec.request for this subject, unsigned: only its subject
    /// and the shape of its key are there.
    pub fn request(cn: &str, orgs: &[&str]) -> String {
        let name = |id: &str, v: &str| der(0x31, &seq(&[oid(id), der(0x0c, v.as_bytes())]));
        let mut subject: Vec<Vec<u8>> = orgs.iter().map(|o| name("2.5.4.10", o)).collect();
        subject.push(name("2.5.4.3", cn));
        let key = seq(&[seq(&[oid("1.2.840.10045.2.1")]), der(0x03, &[0, 4])]);
        let csr = seq(&[seq(&[der(0x02, &[0]), seq(&subject), key]), seq(&[oid("1.2.840.10045.4.3.2")]), der(0x03, &[0])]);
        util::b64(pem("CERTIFICATE REQUEST", &csr).as_bytes())
    }

    #[test]
    fn a_node_asks_for_its_certificate_as_openssl_reads_it() {
        let key = private_key().unwrap();
        let csr = certificate_request("system:node:n1", &["system:nodes"], &key).unwrap();
        let der = pem_block(&csr, "CERTIFICATE REQUEST").unwrap();
        assert_eq!(names(&parse_csr(&der).unwrap().0), ("system:node:n1".to_string(), vec!["system:nodes".to_string()]));
        let dir = std::env::temp_dir().join(format!("kib-pki-csr-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("n.csr"), &csr).unwrap();
        // Its own signature holds, and the subject is the one asked for.
        if let Ok(out) = Command::new("openssl").args(["req", "-in", "n.csr", "-noout", "-verify", "-subject"]).current_dir(&dir).output() {
            let said = String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr);
            assert!(out.status.success() && said.contains("system:node:n1") && said.contains("system:nodes"), "{said}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_certificate_says_until_when_and_what_its_key_signed() {
        let (cert, key) = self_signed("system:node:n1", &[], &["n1".into()], 3600).unwrap();
        let der = pem_block(&cert, "CERTIFICATE").unwrap();
        let (from, to) = validity(&der).unwrap();
        let now = util::unix();
        assert!((from - (now - 300)).abs() <= 2 && (to - (now + 3600)).abs() <= 2, "{from} {to} {now}");
        // Past 2049 the year has four digits.
        let (long, _) = self_signed("x", &[], &["x".into()], 40 * 365 * 86400).unwrap();
        assert!((validity(&pem_block(&long, "CERTIFICATE").unwrap()).unwrap().1 - (now + 40 * 365 * 86400)).abs() <= 2);
        let sig = sign_data(&key, b"a request").unwrap();
        assert!(signed_by(&der, b"a request", &sig));
        assert!(!signed_by(&der, b"another", &sig));
        let (other, _) = self_signed("system:node:n1", &[], &["n1".into()], 3600).unwrap();
        assert!(!signed_by(&pem_block(&other, "CERTIFICATE").unwrap(), b"a request", &sig));
        assert!(!signed_by(b"not a certificate", b"a request", &sig));
    }

    #[test]
    fn who_is_never_signed_for() {
        let spec = |cn: &str, orgs: &[&str]| serde_json::json!({"request": request(cn, orgs)});
        let of = |signer: &str, cn: &str, orgs: &[&str]| requested(&spec(cn, orgs)).and_then(|(cn, orgs)| never_signed(signer, &cn, &orgs));
        assert_eq!(requested(&spec("jane", &["dev", "ops"])), Some(("jane".into(), vec!["dev".into(), "ops".into()])));
        let client = "kubernetes.io/kube-apiserver-client";
        assert_eq!(of(client, "jane", &["dev", "ops"]), None);
        assert_eq!(of(client, "jane", &["dev", "system:masters"]).unwrap(), "use of kubernetes.io/kube-apiserver-client signer with system:masters group is not allowed");
        assert!(of("kubernetes.io/legacy-unknown", "jane", &["system:masters"]).is_some());
        assert!(of(client, "kib-raft-2", &[]).is_some());
        assert_eq!(of("example.com/ca", "jane", &["system:masters"]), None);
    }

    /// The signing CA of every test here (there is one per process): openssl's when it is there.
    /// Certificate and key, PEM.
    pub fn ca() -> &'static (String, String) {
        static MADE: OnceLock<(String, String)> = OnceLock::new();
        MADE.get_or_init(|| {
            let dir = std::env::temp_dir().join(format!("kib-pki-of-tests-{}", std::process::id()));
            let _ = std::fs::create_dir_all(&dir);
            let made = Command::new("openssl").args(["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", "ca-key.pem", "-out", "ca.pem", "-days", "2",
                "-subj", "/CN=test-ca", "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign"]).current_dir(&dir).output();
            let read = |f: &str| std::fs::read_to_string(dir.join(f)).unwrap();
            let ca = if made.is_ok_and(|o| o.status.success()) { (read("ca.pem"), read("ca-key.pem")) } else { new_ca("test-ca", 2 * 86400).unwrap() };
            let _ = std::fs::remove_dir_all(&dir);
            set_ca(&ca.0, &ca.1).unwrap();
            ca
        })
    }

    #[test]
    fn signs_a_request_openssl_accepts() {
        let dir = std::env::temp_dir().join(format!("kib-pki-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let run = |args: &[&str]| Command::new("openssl").args(args).current_dir(&dir).output();
        let Ok(o) = run(&["req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", "k.pem", "-outform", "DER", "-out", "r.der", "-subj", "/CN=alice/O=dev/O=ops"]) else { return };
        if !o.status.success() {
            return; // no openssl here
        }
        let (ca_cert, _) = ca();
        std::fs::write(dir.join("ca.pem"), ca_cert).unwrap();
        let csr = std::fs::read(dir.join("r.der")).unwrap();
        let (subject, _) = parse_csr(&csr).unwrap();
        assert_eq!(names(&subject), ("alice".to_string(), vec!["dev".to_string(), "ops".to_string()]));
        let pem = sign(&csr, 3600, &["digital signature".into(), "client auth".into()]).unwrap();
        std::fs::write(dir.join("c.pem"), &pem).unwrap();
        let v = run(&["verify", "-x509_strict", "-CAfile", "ca.pem", "-purpose", "sslclient", "c.pem"]).unwrap();
        assert!(v.status.success(), "{}", String::from_utf8_lossy(&v.stderr));
        let der = pem_block(&pem, "CERTIFICATE").unwrap();
        // Names openssl's CA by the identifier openssl gave it.
        let openssl_ca = pem_block(ca_cert, "CERTIFICATE").unwrap();
        assert_eq!(authority_id(&der), Some(subject_id(&openssl_ca).unwrap()));
        assert_eq!(cert_user(&der).unwrap().0, "alice");
        let (fp, _) = front_proxy().unwrap();
        std::fs::write(dir.join("fp.pem"), fp).unwrap();
        let v = run(&["verify", "-x509_strict", "-CAfile", "ca.pem", "-purpose", "sslclient", "fp.pem"]).unwrap();
        assert!(v.status.success(), "{}", String::from_utf8_lossy(&v.stderr));
        assert_eq!(cert_user(&pem_block(fp, "CERTIFICATE").unwrap()).unwrap().0, "front-proxy-client");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The subjectKeyIdentifier of a certificate (DER).
    fn subject_id(cert: &[u8]) -> Option<Vec<u8>> {
        let v = cert_ext(cert, &[0x55, 0x1d, 0x0e])?;
        let t = tlv(&v, 0)?;
        (t.tag == 0x04).then(|| v[t.body..t.end].to_vec())
    }

    /// The keyIdentifier of a certificate's authorityKeyIdentifier (DER).
    fn authority_id(cert: &[u8]) -> Option<Vec<u8>> {
        let v = cert_ext(cert, &[0x55, 0x1d, 0x23])?;
        let top = tlv(&v, 0)?;
        let id = children(&v, &top).into_iter().find(|c| c.tag == 0x80)?;
        Some(v[id.body..id.end].to_vec())
    }

    #[test]
    fn every_certificate_names_its_key_and_its_issuers() {
        let (ca, ca_key) = new_ca("kib-ca", 3600).unwrap();
        let ca_der = pem_block(&ca, "CERTIFICATE").unwrap();
        let ca_id = subject_id(&ca_der).expect("the CA has a subjectKeyIdentifier");
        assert_eq!(ca_id.len(), 20);
        assert_eq!(Some(ca_id.clone()), key_id(&cert_parts(&ca_der).unwrap().1));
        assert_eq!(authority_id(&ca_der), Some(ca_id.clone()));
        let ips: [std::net::IpAddr; 1] = ["10.96.0.1".parse().unwrap()];
        let (server, _) = issue_server(&ca, &ca_key, "kib-1", &ips, &["kubernetes".into()], 3600).unwrap();
        let server = pem_block(&server, "CERTIFICATE").unwrap();
        assert_eq!(authority_id(&server), Some(ca_id.clone()), "the server certificate names the CA's key");
        let own = subject_id(&server).expect("the server certificate has a subjectKeyIdentifier");
        assert_ne!(own, ca_id);
        assert_eq!(Some(own), key_id(&cert_parts(&server).unwrap().1));
        let (pinned, _) = self_signed("system:node:n1", &ips, &["n1".into()], 3600).unwrap();
        let pinned = pem_block(&pinned, "CERTIFICATE").unwrap();
        assert_eq!(authority_id(&pinned), subject_id(&pinned));
        assert!(subject_id(&pinned).is_some());
    }

    #[test]
    fn a_new_ca_issues_a_server_certificate_openssl_accepts() {
        let dir = std::env::temp_dir().join(format!("kib-pki-ca-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let (ca, ca_key) = new_ca("kib-ca", 3600).unwrap();
        let ips: [std::net::IpAddr; 1] = ["127.0.0.1".parse().unwrap()];
        let (cert, key) = issue_server(&ca, &ca_key, "kib-1", &ips, &["kib-1".into(), "localhost".into()], 3600).unwrap();
        assert!(key.starts_with("-----BEGIN PRIVATE KEY-----"));
        // The server's certificate is no CA.
        let issued = pem_block(&cert, "CERTIFICATE").unwrap();
        assert!(!issued.windows(5).any(|w| w == [0x30, 0x03, 0x01, 0x01, 0xff]));
        std::fs::write(dir.join("ca.pem"), &ca).unwrap();
        std::fs::write(dir.join("server.pem"), &cert).unwrap();
        let Ok(v) = Command::new("openssl").args(["verify", "-x509_strict", "-CAfile", "ca.pem", "-purpose", "sslserver", "server.pem"]).current_dir(&dir).output() else { return };
        assert!(v.status.success(), "{}", String::from_utf8_lossy(&v.stderr));
        let t = Command::new("openssl").args(["x509", "-noout", "-ext", "subjectAltName", "-in", "server.pem"]).current_dir(&dir).output().unwrap();
        let text = String::from_utf8_lossy(&t.stdout);
        assert!(text.contains("DNS:kib-1") && text.contains("IP Address:127.0.0.1"), "{text}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
