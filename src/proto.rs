//! Reads the protobuf bodies Kubernetes clients send (kubectl, client-go,
//! kubelet and the controllers do by default) into the JSON kib stores.
//! The field numbers come from `proto.schema`, generated from k8s.io/api by
//! hack/protogen. Answers stay JSON, which every client also accepts.
use crate::obj::Text;
use crate::util;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::sync::OnceLock;

#[derive(Clone, Copy, PartialEq)]
enum K {
    Str,
    Bytes,
    Int,
    Bool,
    Double,
    Msg(usize),
    Time,
    Micro,
    Quantity,
    IntOrStr,
    Duration,
    Raw,
    /// A named list of strings: `repeated string items = 1` in a message, an array in JSON.
    StrList,
    /// A CRD schema (message `m`) or: a bool, a list of schemas, a list of strings.
    SchemaOrBool(usize),
    SchemaOrArray(usize),
    SchemaOrStrings(usize),
}

struct Field {
    json: String,
    repeated: bool,
    omit: bool,
    inline: bool,
    /// A pointer in Go: present means set, even to false or 0.
    pointer: bool,
    kind: K,
    /// For a map: the kind of its values (its keys are strings).
    map: Option<K>,
}

/// The hash of the schema's tables (the one rustc uses for its own): they are looked up for
/// every field of every object read or written, with keys of a few bytes that no client
/// chooses, and the default hasher, made to resist chosen keys, costs several times more.
#[derive(Default)]
struct Quick(u64);

impl std::hash::Hasher for Quick {
    fn write(&mut self, b: &[u8]) {
        let mut words = b.chunks_exact(8);
        for w in &mut words {
            self.write_u64(u64::from_le_bytes(w.try_into().unwrap_or([0; 8])));
        }
        let rest = words.remainder();
        if !rest.is_empty() {
            self.write_u64(rest.iter().rev().fold(0, |w, x| w << 8 | *x as u64));
        }
    }
    fn write_u64(&mut self, n: u64) {
        self.0 = (self.0.rotate_left(5) ^ n).wrapping_mul(0x517cc1b727220a95);
    }
    fn finish(&self) -> u64 {
        // The product's high bits are its best: the table takes the low ones for the slot.
        self.0.rotate_left(26)
    }
}

type Table<K, V> = HashMap<K, V, std::hash::BuildHasherDefault<Quick>>;

struct Schema {
    msgs: Vec<Table<u64, Field>>,
    /// Each message's field numbers in order, for encoding.
    order: Vec<Vec<u64>>,
    /// Each message's fields by JSON name, and its inline messages (field number, message).
    by_name: Vec<Table<String, u64>>,
    inline: Vec<Vec<(u64, usize)>>,
    kinds: Table<String, usize>,
}

fn kind_msg(s: &Schema, api_version: &str, kind: &str) -> Option<usize> {
    let mut buf = [0u8; 128];
    let need = api_version.len() + 1 + kind.len();
    if need <= buf.len() {
        buf[..api_version.len()].copy_from_slice(api_version.as_bytes());
        buf[api_version.len()] = b'/';
        buf[api_version.len() + 1..need].copy_from_slice(kind.as_bytes());
        if let Ok(key) = std::str::from_utf8(&buf[..need]) {
            return s.kinds.get(key).copied();
        }
    }
    s.kinds.get(&format!("{api_version}/{kind}")).copied()
}

fn parse_kind(parts: &mut dyn Iterator<Item = &str>) -> Option<K> {
    Some(match parts.next()? {
        "s" => K::Str,
        "b" => K::Bytes,
        "v" => K::Int,
        "u" => K::Bool,
        "d" => K::Double,
        "m" => K::Msg(parts.next()?.parse().ok()?),
        "T" => K::Time,
        "U" => K::Micro,
        "Q" => K::Quantity,
        "I" => K::IntOrStr,
        "D" => K::Duration,
        "R" => K::Raw,
        "L" => K::StrList,
        "X" => K::SchemaOrBool(parts.next()?.parse().ok()?),
        "Y" => K::SchemaOrArray(parts.next()?.parse().ok()?),
        "Z" => K::SchemaOrStrings(parts.next()?.parse().ok()?),
        _ => return None,
    })
}

fn schema() -> &'static Schema {
    static S: OnceLock<Schema> = OnceLock::new();
    S.get_or_init(|| {
        let mut msgs: Vec<Table<u64, Field>> = Vec::new();
        let mut kinds = Table::default();
        for line in include_str!("proto.schema").lines() {
            if let Some(rest) = line.strip_prefix('@') {
                let mut p = rest.split(' ');
                let _ = p.next();
                if let Some(name) = p.next().filter(|n| *n != "-") {
                    // By group/version/Kind, and by Kind alone for the first of that name (core first).
                    kinds.insert(name.to_string(), msgs.len());
                    if let Some(kind) = name.rsplit('/').next() {
                        kinds.entry(kind.to_string()).or_insert(msgs.len());
                    }
                }
                msgs.push(Table::default());
                continue;
            }
            let mut p = line.split(' ');
            let (Some(num), Some(json), Some(flags)) = (p.next().and_then(|n| n.parse::<u64>().ok()), p.next(), p.next()) else { continue };
            let (kind, map) = if line.split(' ').nth(3) == Some("M") {
                p.next();
                p.next(); // keys are strings
                (K::Str, parse_kind(&mut p))
            } else {
                (parse_kind(&mut p).unwrap_or(K::Str), None)
            };
            let f = Field { json: json.to_string(), repeated: flags.contains('r'), omit: flags.contains('o'), inline: flags.contains('i'), pointer: flags.contains('p'), kind, map };
            if let Some(m) = msgs.last_mut() {
                m.insert(num, f);
            }
        }
        let order = msgs.iter().map(|m| {
            let mut n: Vec<u64> = m.keys().copied().collect();
            n.sort_unstable();
            n
        }).collect();
        let by_name = msgs.iter().map(|m| m.iter().filter(|(_, f)| !f.inline).map(|(n, f)| (f.json.clone(), *n)).collect()).collect();
        let inline = msgs.iter().map(|m| {
            let mut v: Vec<(u64, usize)> = m.iter().filter_map(|(n, f)| match (f.inline, f.kind) { (true, K::Msg(sub)) => Some((*n, sub)), _ => None }).collect();
            v.sort_unstable();
            v
        }).collect();
        Schema { msgs, order, by_name, inline, kinds }
    })
}

struct Rd<'a> {
    b: &'a [u8],
    i: usize,
}

impl<'a> Rd<'a> {
    fn varint(&mut self) -> Result<u64, String> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = *self.b.get(self.i).ok_or("protobuf: truncated varint")?;
            self.i += 1;
            v |= ((byte & 0x7f) as u64) << shift;
            if byte & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err("protobuf: varint too long".into())
    }

    fn bytes(&mut self) -> Result<&'a [u8], String> {
        let n = self.varint()? as usize;
        let end = self.i.checked_add(n).filter(|e| *e <= self.b.len()).ok_or("protobuf: truncated field")?;
        let out = &self.b[self.i..end];
        self.i = end;
        Ok(out)
    }

    fn skip(&mut self, wire: u64) -> Result<(), String> {
        match wire {
            0 => drop(self.varint()?),
            1 => self.i += 8,
            2 => drop(self.bytes()?),
            5 => self.i += 4,
            w => return Err(format!("protobuf: wire type {w} is not supported")),
        }
        if self.i > self.b.len() {
            return Err("protobuf: truncated field".into());
        }
        Ok(())
    }

    fn done(&self) -> bool {
        self.i >= self.b.len()
    }
}

/// The fields 1 to 3 of a small message, at their numbers: a varint or a byte string each
/// (the other one zero or empty, as when the field is absent). No message read this way has more.
fn small(b: &[u8]) -> Result<[(u64, &[u8]); 4], String> {
    let mut r = Rd { b, i: 0 };
    let mut out: [(u64, &[u8]); 4] = [(0, &[]); 4];
    while !r.done() {
        let key = r.varint()?;
        let field = match key & 7 {
            0 => (r.varint()?, &[][..]),
            2 => (0, r.bytes()?),
            w => {
                r.skip(w)?;
                continue;
            }
        };
        if let Some(slot) = out.get_mut((key >> 3) as usize) {
            *slot = field;
        }
    }
    Ok(out)
}

fn duration(ns: i64) -> String {
    if ns == 0 {
        return "0s".into();
    }
    let (neg, mut ns) = (ns < 0, ns.unsigned_abs());
    let h = ns / 3_600_000_000_000;
    ns %= 3_600_000_000_000;
    let m = ns / 60_000_000_000;
    ns %= 60_000_000_000;
    let secs = ns as f64 / 1e9;
    let mut out = String::from(if neg { "-" } else { "" });
    if h > 0 {
        out.push_str(&format!("{h}h"));
    }
    if h > 0 || m > 0 {
        out.push_str(&format!("{m}m"));
    }
    let s = format!("{secs:.9}");
    let s = s.trim_end_matches('0').trim_end_matches('.');
    out.push_str(&format!("{s}s"));
    out
}

fn scalar(k: K, wire: u64, r: &mut Rd, s: &Schema) -> Result<Value, String> {
    Ok(match k {
        K::Int => Value::from(r.varint()? as i64),
        K::Bool => Value::Bool(r.varint()? != 0),
        K::Double => {
            let b = r.b.get(r.i..r.i + 8).ok_or("protobuf: truncated double")?;
            r.i += 8;
            serde_json::Number::from_f64(f64::from_le_bytes(b.try_into().unwrap_or([0; 8]))).map_or(Value::Null, Value::Number)
        }
        _ if wire != 2 => return Err("protobuf: a length-delimited field was expected".into()),
        K::Str => Value::String(String::from_utf8_lossy(r.bytes()?).into_owned()),
        K::Bytes => Value::String(util::b64(r.bytes()?)),
        K::Msg(m) => Value::Object(message(r.bytes()?, m, s)?),
        K::Time | K::Micro => {
            let f = small(r.bytes()?)?;
            let (secs, nanos) = (f[1].0 as i64, f[2].0 as i64);
            if secs == 0 && nanos == 0 {
                Value::Null
            } else if k == K::Micro {
                let base = util::stamp(secs);
                Value::String(format!("{}.{:06}Z", &base[..base.len() - 1], nanos / 1000))
            } else {
                Value::String(util::stamp(secs))
            }
        }
        K::Quantity => Value::String(String::from_utf8_lossy(small(r.bytes()?)?[1].1).into_owned()),
        K::IntOrStr => {
            let f = small(r.bytes()?)?;
            if f[1].0 == 1 {
                Value::String(String::from_utf8_lossy(f[3].1).into_owned())
            } else {
                Value::from(f[2].0 as i32 as i64)
            }
        }
        K::Duration => Value::String(duration(small(r.bytes()?)?[1].0 as i64)),
        K::SchemaOrBool(m) | K::SchemaOrArray(m) | K::SchemaOrStrings(m) => {
            let mut inner = Rd { b: r.bytes()?, i: 0 };
            let (mut allows, mut schema, mut list) = (false, None, Vec::new());
            while !inner.done() {
                let key = inner.varint()?;
                match (key >> 3, k) {
                    (1, K::SchemaOrBool(_)) => allows = inner.varint()? != 0,
                    (2, K::SchemaOrBool(_)) | (1, K::SchemaOrArray(_) | K::SchemaOrStrings(_)) => schema = Some(Value::Object(message(inner.bytes()?, m, s)?)),
                    (2, K::SchemaOrArray(_)) => list.push(Value::Object(message(inner.bytes()?, m, s)?)),
                    (2, K::SchemaOrStrings(_)) => list.push(Value::String(String::from_utf8_lossy(inner.bytes()?).into_owned())),
                    _ => inner.skip(key & 7)?,
                }
            }
            match (k, schema) {
                (K::SchemaOrBool(_), None) => Value::Bool(allows),
                (_, Some(sc)) if list.is_empty() => sc,
                _ => Value::Array(list),
            }
        }
        K::StrList => {
            let mut inner = Rd { b: r.bytes()?, i: 0 };
            let mut out = Vec::new();
            while !inner.done() {
                let key = inner.varint()?;
                if key >> 3 == 1 && key & 7 == 2 {
                    out.push(Value::String(String::from_utf8_lossy(inner.bytes()?).into_owned()));
                } else {
                    inner.skip(key & 7)?;
                }
            }
            Value::Array(out)
        }
        K::Raw => {
            let raw = small(r.bytes()?)?[1].1;
            if raw.is_empty() { Value::Null } else { serde_json::from_slice(raw).unwrap_or(Value::Null) }
        }
    })
}

fn zero(v: &Value) -> bool {
    match v {
        Value::Null => true,
        Value::Bool(b) => !b,
        Value::Number(n) => n.as_f64() == Some(0.0),
        Value::String(s) => s.is_empty(),
        Value::Array(a) => a.is_empty(),
        Value::Object(o) => o.is_empty(),
    }
}

thread_local! {
    /// How deep the message being decoded is: bounded, the decoder recursing on the thread's stack.
    static DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The deepest a protobuf body may nest messages (a request is decoded before it is authenticated).
const MAX_DEPTH: usize = 100;

fn message(b: &[u8], m: usize, s: &Schema) -> Result<Map<String, Value>, String> {
    let d = DEPTH.with(|d| d.get());
    if d >= MAX_DEPTH {
        return Err(format!("protobuf: messages nested deeper than {MAX_DEPTH}"));
    }
    DEPTH.with(|x| x.set(d + 1));
    let out = message_at(b, m, s);
    DEPTH.with(|x| x.set(d));
    out
}

fn message_at(b: &[u8], m: usize, s: &Schema) -> Result<Map<String, Value>, String> {
    let fields = s.msgs.get(m).ok_or("protobuf: unknown message")?;
    let mut out = Map::new();
    let mut r = Rd { b, i: 0 };
    while !r.done() {
        let key = r.varint()?;
        let (num, wire) = (key >> 3, key & 7);
        let Some(f) = fields.get(&num) else {
            r.skip(wire)?;
            continue;
        };
        if let Some(vk) = f.map {
            let entry = r.bytes()?;
            let mut e = Rd { b: entry, i: 0 };
            let (mut k, mut v) = (String::new(), Value::Null);
            while !e.done() {
                let ek = e.varint()?;
                match ek >> 3 {
                    1 => k = String::from_utf8_lossy(e.bytes()?).into_owned(),
                    2 => v = scalar(vk, ek & 7, &mut e, s)?,
                    _ => e.skip(ek & 7)?,
                }
            }
            if v.is_null() {
                v = match vk {
                    K::Str | K::Bytes | K::Quantity => Value::String(String::new()),
                    _ => Value::Null,
                };
            }
            if let Value::Object(map) = out.entry(f.json.as_str()).or_insert_with(|| Value::Object(Map::new())) {
                map.insert(k, v);
            }
            continue;
        }
        let packed = f.repeated && wire == 2 && matches!(f.kind, K::Int | K::Bool | K::Double);
        if packed {
            let data = r.bytes()?;
            let mut p = Rd { b: data, i: 0 };
            let arr = out.entry(f.json.as_str()).or_insert_with(|| Value::Array(Vec::new()));
            while !p.done() {
                let v = scalar(f.kind, 0, &mut p, s)?;
                if let Value::Array(a) = arr {
                    a.push(v);
                }
            }
            continue;
        }
        let v = scalar(f.kind, wire, &mut r, s)?;
        if f.inline {
            if let Value::Object(inner) = v {
                out.extend(inner);
            }
        } else if f.repeated {
            if let Value::Array(a) = out.entry(f.json.as_str()).or_insert_with(|| Value::Array(Vec::new())) {
                a.push(v);
            }
        } else {
            out.insert(f.json.clone(), v);
        }
    }
    // What Go's JSON would leave out: zero values of omitempty fields, and times never set.
    out.retain(|k, v| {
        let Some(f) = s.by_name[m].get(k).and_then(|n| fields.get(n)) else { return true };
        let gone = (f.omit && !f.pointer && zero(v) && !matches!(v, Value::Object(_) if f.kind != K::Raw && f.map.is_none())) || (v.is_null() && matches!(f.kind, K::Time | K::Micro));
        !gone
    });
    Ok(out)
}

/// A body in Kubernetes' protobuf envelope (`k8s\0` then a runtime.Unknown), as JSON.
pub fn decode(body: &[u8]) -> Result<Value, String> {
    let rest = body.strip_prefix(b"k8s\x00").ok_or("protobuf: the body lacks the k8s envelope")?;
    let unknown = small(rest)?;
    let tm = small(unknown[1].1)?;
    let (api_version, kind) = (String::from_utf8_lossy(tm[1].1).into_owned(), String::from_utf8_lossy(tm[2].1).into_owned());
    let s = schema();
    let m = kind_msg(s, &api_version, &kind).or_else(|| s.kinds.get(&kind).copied()).ok_or_else(|| {
        crate::telemetry::unsupported("protobuf_kind");
        format!("protobuf: kib cannot read a {kind} in protobuf; send JSON")
    })?;
    let mut out = message(unknown[2].1, m, s)?;
    out.insert("apiVersion".into(), Value::String(api_version));
    out.insert("kind".into(), Value::String(kind));
    Ok(Value::Object(out))
}


fn s_of(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}

#[inline]
fn put_varint(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn put_key(num: u64, wire: u64, out: &mut Vec<u8>) {
    put_varint((num << 3) | wire, out);
}

#[inline]
fn put_bytes(num: u64, b: &[u8], out: &mut Vec<u8>) {
    put_key(num, 2, out);
    put_varint(b.len() as u64, out);
    out.extend_from_slice(b);
}

/// How many bytes `v` takes as a varint.
#[inline]
fn varint_len(v: u64) -> usize {
    (64 - (v | 1).leading_zeros() as usize).div_ceil(7)
}

/// Starts a length-delimited field written in place: its key and one byte for its length.
/// `close` with what this returns once the field's bytes are written.
#[inline]
fn open(num: u64, out: &mut Vec<u8>) -> usize {
    put_key(num, 2, out);
    out.push(0);
    out.len()
}

/// Ends the field `open` started at `at`: its length goes in front, what was written moving
/// up when the length takes more than the byte kept for it (128 bytes and more).
#[inline]
fn close(at: usize, out: &mut Vec<u8>) {
    let len = out.len() - at;
    if len < 0x80 {
        out[at - 1] = len as u8;
        return;
    }
    let (mut v, mut n, mut rest) = ([0u8; 10], 0, len as u64);
    while rest >= 0x80 {
        v[n] = rest as u8 | 0x80;
        rest >>= 7;
        n += 1;
    }
    v[n] = rest as u8;
    drop(out.splice(at - 1..at, v[..=n].iter().copied()));
}

/// A nested message written by `f`, with its length in front.
fn put_nested(num: u64, out: &mut Vec<u8>, f: impl FnOnce(&mut Vec<u8>)) {
    let at = open(num, out);
    f(out);
    close(at, out);
}

/// RFC 3339 to seconds and nanoseconds.
fn time_of(t: &str) -> (i64, i64) {
    let secs = util::epoch(t);
    let nanos = t.get(19..).and_then(|f| f.strip_prefix('.')).map_or(0, |f| {
        let digits: String = f.chars().take_while(|c| c.is_ascii_digit()).collect();
        format!("{digits:0<9}").get(..9).and_then(|d| d.parse::<i64>().ok()).unwrap_or(0)
    });
    (secs, nanos)
}

/// A Go duration (`1h2m3.5s`, `300ms`) in nanoseconds.
fn duration_of(d: &str) -> i64 {
    let (neg, mut rest) = match d.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, d),
    };
    let mut total = 0f64;
    while !rest.is_empty() {
        let n: String = rest.chars().take_while(|c| c.is_ascii_digit() || *c == '.').collect();
        rest = &rest[n.len()..];
        let unit: String = rest.chars().take_while(|c| !c.is_ascii_digit() && *c != '.').collect();
        rest = &rest[unit.len()..];
        let scale = match unit.as_str() {
            "ns" => 1.0,
            "us" | "µs" => 1e3,
            "ms" => 1e6,
            "s" => 1e9,
            "m" => 60e9,
            "h" => 3600e9,
            _ => return 0,
        };
        total += n.parse::<f64>().unwrap_or(0.0) * scale;
    }
    (if neg { -total } else { total }) as i64
}

/// Writes the text `t` as field `num` of a kind that is a string in JSON; false for the
/// other kinds, nothing written.
fn enc_str(num: u64, k: K, t: &str, out: &mut Vec<u8>) -> bool {
    match k {
        K::Str => put_bytes(num, t.as_bytes(), out),
        K::Bytes => {
            if let Some(b) = util::unb64(t) {
                put_bytes(num, &b, out);
            }
        }
        K::Time | K::Micro => {
            let (secs, nanos) = time_of(t);
            put_nested(num, out, |o| {
                put_key(1, 0, o);
                put_varint(secs as u64, o);
                if nanos != 0 {
                    put_key(2, 0, o);
                    put_varint(nanos as u64, o);
                }
            });
        }
        K::Quantity => put_nested(num, out, |o| put_bytes(1, t.as_bytes(), o)),
        K::IntOrStr => put_nested(num, out, |o| {
            put_key(1, 0, o);
            put_varint(1, o);
            put_bytes(3, t.as_bytes(), o);
        }),
        K::Duration => {
            let ns = duration_of(t);
            put_nested(num, out, |o| {
                put_key(1, 0, o);
                put_varint(ns as u64, o);
            });
        }
        _ => return false,
    }
    true
}

/// Writes `v` as field `num` of kind `k`; left out when it does not fit the kind.
fn enc_value(num: u64, k: K, v: &Value, s: &Schema, out: &mut Vec<u8>) {
    if let Value::String(t) = v {
        if enc_str(num, k, t, out) {
            return;
        }
    }
    match k {
        // Strings in JSON, and nothing else: written above.
        K::Str | K::Bytes | K::Time | K::Micro | K::Duration => {}
        K::Int => {
            if let Some(n) = v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)) {
                put_key(num, 0, out);
                put_varint(n as u64, out);
            }
        }
        K::Bool => {
            if let Some(b) = v.as_bool() {
                put_key(num, 0, out);
                put_varint(b as u64, out);
            }
        }
        K::Double => {
            if let Some(f) = v.as_f64() {
                put_key(num, 1, out);
                out.extend_from_slice(&f.to_le_bytes());
            }
        }
        K::Msg(m) => {
            if v.is_object() {
                put_nested(num, out, |o| enc_message(v, m, s, o));
            }
        }
        K::Quantity => {
            if let Value::Number(n) = v {
                let text = n.to_string();
                put_nested(num, out, |o| put_bytes(1, text.as_bytes(), o));
            }
        }
        K::IntOrStr => {
            if let Value::Number(n) = v {
                let n = n.as_i64().unwrap_or(0);
                put_nested(num, out, |o| {
                    put_key(1, 0, o);
                    put_varint(0, o);
                    put_key(2, 0, o);
                    put_varint(n as i32 as i64 as u64, o);
                })
            }
        }
        K::SchemaOrBool(m) | K::SchemaOrArray(m) | K::SchemaOrStrings(m) => {
            put_nested(num, out, |o| match (k, v) {
                (K::SchemaOrBool(_), Value::Bool(b)) => {
                    put_key(1, 0, o);
                    put_varint(*b as u64, o);
                }
                (K::SchemaOrBool(_), Value::Object(_)) => {
                    put_key(1, 0, o);
                    put_varint(1, o);
                    put_nested(2, o, |x| enc_message(v, m, s, x));
                }
                (_, Value::Object(_)) => put_nested(1, o, |x| enc_message(v, m, s, x)),
                (K::SchemaOrArray(_), Value::Array(items)) => {
                    for i in items {
                        put_nested(2, o, |x| enc_message(i, m, s, x));
                    }
                }
                (K::SchemaOrStrings(_), Value::Array(items)) => {
                    for i in items {
                        put_bytes(2, s_of(i).as_bytes(), o);
                    }
                }
                _ => {}
            });
        }
        K::StrList => {
            if let Some(items) = v.as_array() {
                put_nested(num, out, |o| {
                    for i in items {
                        put_bytes(1, s_of(i).as_bytes(), o);
                    }
                });
            }
        }
        K::Raw => {
            if !v.is_null() {
                let text = v.to_string();
                put_nested(num, out, |o| put_bytes(1, text.as_bytes(), o));
            }
        }
    }
}

fn enc_message(v: &Value, m: usize, s: &Schema, out: &mut Vec<u8>) {
    let (Some(fields), Some(order)) = (s.msgs.get(m), s.order.get(m)) else { return };
    for num in order {
        let f = &fields[num];
        if f.inline {
            // Its fields sit in this very JSON object.
            if let K::Msg(sub) = f.kind {
                put_nested(*num, out, |o| enc_message(v, sub, s, o));
            }
            continue;
        }
        let Some(x) = v.get(&f.json) else { continue };
        if let Some(vk) = f.map {
            for (k, val) in x.as_object().into_iter().flatten() {
                put_nested(*num, out, |o| {
                    put_bytes(1, k.as_bytes(), o);
                    enc_value(2, vk, val, s, o);
                });
            }
        } else if f.repeated {
            for item in x.as_array().into_iter().flatten() {
                enc_value(*num, f.kind, item, s, out);
            }
        } else {
            enc_value(*num, f.kind, x, s, out);
        }
    }
}

/// Writes the JSON text `raw` as message `m` without building a tree: serde walks the text
/// and each value goes straight out as protobuf. For stored objects, on every watch event.
struct Msg<'s> {
    m: usize,
    s: &'s Schema,
    out: &'s mut Vec<u8>,
}

/// Where a value goes: one field of a message, or one value of a map entry.
struct Val<'s> {
    num: u64,
    kind: K,
    s: &'s Schema,
    out: &'s mut Vec<u8>,
}

impl<'de, 's> serde::de::DeserializeSeed<'de> for Msg<'s> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de, 's> serde::de::Visitor<'de> for Msg<'s> {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("an object")
    }
    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let fields = &self.s.msgs[self.m];
        // Inline messages gather the fields that belong to them, written once at the end.
        let mut inline: Vec<(u64, usize, Vec<u8>)> = Vec::new();
        while let Some(key) = map.next_key_seed(Text)? {
            let found = self.s.by_name[self.m].get(&*key).map(|n| (*n, None)).or_else(|| {
                // A field of an inline message of this one.
                self.s.inline[self.m].iter().find_map(|(num, sub)| self.s.by_name[*sub].get(&*key).map(|n| (*n, Some((*num, *sub)))))
            });
            let Some((num, owner)) = found else {
                map.next_value::<serde::de::IgnoredAny>()?;
                continue;
            };
            let (msg, out): (usize, &mut Vec<u8>) = match owner {
                None => (self.m, &mut *self.out),
                Some((inum, sub)) => {
                    let pos = match inline.iter().position(|(n, _, _)| *n == inum) {
                        Some(p) => p,
                        None => {
                            inline.push((inum, sub, Vec::new()));
                            inline.len() - 1
                        }
                    };
                    (sub, &mut inline[pos].2)
                }
            };
            let f = if msg == self.m { &fields[&num] } else { &self.s.msgs[msg][&num] };
            if let Some(vk) = f.map {
                map.next_value_seed(Entries { num, kind: vk, s: self.s, out })?;
            } else if f.repeated {
                map.next_value_seed(Items { num, kind: f.kind, s: self.s, out })?;
            } else {
                map.next_value_seed(Val { num, kind: f.kind, s: self.s, out })?;
            }
        }
        for (num, _, bytes) in inline {
            put_bytes(num, &bytes, self.out);
        }
        Ok(())
    }
}

struct Items<'s> {
    num: u64,
    kind: K,
    s: &'s Schema,
    out: &'s mut Vec<u8>,
}

impl<'de, 's> serde::de::DeserializeSeed<'de> for Items<'s> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de, 's> serde::de::Visitor<'de> for Items<'s> {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a list")
    }
    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while seq.next_element_seed(Val { num: self.num, kind: self.kind, s: self.s, out: &mut *self.out })?.is_some() {}
        Ok(())
    }
}

struct Entries<'s> {
    num: u64,
    kind: K,
    s: &'s Schema,
    out: &'s mut Vec<u8>,
}

impl<'de, 's> serde::de::DeserializeSeed<'de> for Entries<'s> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de, 's> serde::de::Visitor<'de> for Entries<'s> {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a map")
    }
    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while let Some(key) = map.next_key_seed(Text)? {
            let at = open(self.num, self.out);
            put_bytes(1, key.as_bytes(), self.out);
            map.next_value_seed(Val { num: 2, kind: self.kind, s: self.s, out: &mut *self.out })?;
            close(at, self.out);
        }
        Ok(())
    }
}

impl<'de, 's> serde::de::DeserializeSeed<'de> for Val<'s> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        match self.kind {
            K::Msg(m) => {
                // Written in place; taken back if the value turns out to be null.
                let start = self.out.len();
                let at = open(self.num, self.out);
                if d.deserialize_any(Present(Msg { m, s: self.s, out: &mut *self.out }))? {
                    close(at, self.out);
                } else {
                    self.out.truncate(start);
                }
                Ok(())
            }
            K::SchemaOrBool(_) | K::SchemaOrArray(_) | K::SchemaOrStrings(_) => {
                let v: Value = serde::Deserialize::deserialize(d)?;
                enc_value(self.num, self.kind, &v, self.s, self.out);
                Ok(())
            }
            K::Raw => {
                let raw: Box<serde_json::value::RawValue> = serde::Deserialize::deserialize(d)?;
                if raw.get() != "null" {
                    let (num, out) = (self.num, self.out);
                    put_nested(num, out, |o| put_bytes(1, raw.get().as_bytes(), o));
                }
                Ok(())
            }
            _ => d.deserialize_any(self),
        }
    }
}

/// A message value: written unless it is null.
struct Present<'s>(Msg<'s>);

impl<'de, 's> serde::de::DeserializeSeed<'de> for Present<'s> {
    type Value = bool;
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<bool, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de, 's> serde::de::Visitor<'de> for Present<'s> {
    type Value = bool;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("an object")
    }
    fn visit_unit<E>(self) -> Result<bool, E> {
        Ok(false)
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> Result<bool, A::Error> {
        serde::de::Visitor::visit_map(self.0, map)?;
        Ok(true)
    }
}

impl<'de, 's> serde::de::Visitor<'de> for Val<'s> {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a value")
    }
    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }
    fn visit_bool<E>(self, b: bool) -> Result<(), E> {
        enc_value(self.num, self.kind, &Value::Bool(b), self.s, self.out);
        Ok(())
    }
    fn visit_i64<E>(self, n: i64) -> Result<(), E> {
        enc_value(self.num, self.kind, &Value::from(n), self.s, self.out);
        Ok(())
    }
    fn visit_u64<E>(self, n: u64) -> Result<(), E> {
        enc_value(self.num, self.kind, &Value::from(n), self.s, self.out);
        Ok(())
    }
    fn visit_f64<E>(self, n: f64) -> Result<(), E> {
        enc_value(self.num, self.kind, &Value::from(n), self.s, self.out);
        Ok(())
    }
    fn visit_str<E>(self, t: &str) -> Result<(), E> {
        // Without a String in between, for the kinds that are strings in JSON.
        if !enc_str(self.num, self.kind, t, self.out) {
            enc_value(self.num, self.kind, &Value::String(t.to_string()), self.s, self.out);
        }
        Ok(())
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        // An object where a scalar was expected: skipped, as encode() would.
        while map.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
        Ok(())
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        if self.kind == K::StrList {
            let at = open(self.num, self.out);
            while let Some(item) = seq.next_element_seed(Text)? {
                put_bytes(1, item.as_bytes(), self.out);
            }
            close(at, self.out);
            return Ok(());
        }
        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
        Ok(())
    }
}

/// `encode`, from the stored text: the same bytes, a few times faster.
pub fn encode_raw(raw: &str, kind: &str, api_version: &str) -> Option<Vec<u8>> {
    let s = schema();
    let m = kind_msg(s, api_version, kind).or_else(|| s.kinds.get(kind).copied())?;
    let mut out = Vec::with_capacity(raw.len() + 64);
    out.extend_from_slice(b"k8s\x00");
    put_nested(1, &mut out, |o| {
        put_bytes(1, api_version.as_bytes(), o);
        put_bytes(2, kind.as_bytes(), o);
    });
    let at = open(2, &mut out);
    let mut de = serde_json::Deserializer::from_str(raw);
    serde::de::DeserializeSeed::deserialize(Msg { m, s, out: &mut out }, &mut de).ok()?;
    close(at, &mut out);
    put_bytes(3, b"", &mut out);
    put_bytes(4, b"", &mut out);
    // Copied into a block of its own size, half the text's or so: the store's events keep it for the
    // other watches, and the allocator would leave it the whole of the one it was written in.
    Some(out.as_slice().into())
}

/// An object in Kubernetes' protobuf envelope, from its JSON; `None` for a kind kib has no schema of.
pub fn encode(v: &Value) -> Option<Vec<u8>> {
    let s = schema();
    let kind = v["kind"].as_str()?;
    let m = kind_msg(s, v["apiVersion"].as_str().unwrap_or("v1"), kind).or_else(|| s.kinds.get(kind).copied())?;
    let mut out = Vec::with_capacity(1024);
    out.extend_from_slice(b"k8s\x00");
    put_nested(1, &mut out, |o| {
        put_bytes(1, v["apiVersion"].as_str().unwrap_or("v1").as_bytes(), o);
        put_bytes(2, kind.as_bytes(), o);
    });
    put_nested(2, &mut out, |o| enc_message(v, m, s, o));
    put_bytes(3, b"", &mut out);
    put_bytes(4, b"", &mut out);
    Some(out)
}

/// The fields of a built-in object (or a patch of one) its type does not have, as paths
/// (`.spec.foo`, `.spec.containers[0].bar`), for `fieldValidation`; None for a kind kib has no
/// schema of. A strategic merge patch's directives (`$patch`, `$setElementOrder/...`) are not fields.
pub fn unknown_paths(v: &Value, api_version: &str, kind: &str) -> Option<Vec<String>> {
    let s = schema();
    let m = kind_msg(s, api_version, kind)?;
    let mut out = Vec::new();
    if let Some(o) = v.as_object() {
        walk_unknown(o, m, s, None, true, &mut out);
    }
    Some(out)
}

/// The field of message `m` (or of one inlined in it) with this JSON name.
fn field_named<'s>(s: &'s Schema, m: usize, name: &str) -> Option<&'s Field> {
    if let Some(n) = s.by_name[m].get(name) {
        return s.msgs[m].get(n);
    }
    s.inline[m].iter().find_map(|(_, sub)| field_named(s, *sub, name))
}

enum PathSeg<'a> {
    Field(&'a str),
    Idx(usize),
    Key(&'a str),
}

struct PathFrame<'a> {
    parent: Option<&'a PathFrame<'a>>,
    seg: PathSeg<'a>,
}

fn format_path(frame: Option<&PathFrame<'_>>, leaf: &str) -> String {
    use std::fmt::Write;
    let mut chain = Vec::new();
    let mut cur = frame;
    while let Some(f) = cur {
        chain.push(&f.seg);
        cur = f.parent;
    }
    let mut out = String::with_capacity(leaf.len() + chain.len() * 12 + 1);
    for seg in chain.into_iter().rev() {
        match seg {
            PathSeg::Field(k) => {
                out.push('.');
                out.push_str(k);
            }
            PathSeg::Idx(i) => {
                let _ = write!(out, "[{i}]");
            }
            PathSeg::Key(k) => {
                out.push('[');
                out.push_str(k);
                out.push(']');
            }
        }
    }
    out.push('.');
    out.push_str(leaf);
    out
}

/// Walks nested objects with stack-only path frames: zero String allocations on valid objects.
fn walk_unknown(o: &Map<String, Value>, m: usize, s: &Schema, parent: Option<&PathFrame<'_>>, top: bool, out: &mut Vec<String>) {
    for (k, v) in o {
        if k.starts_with('$') || (top && (k == "apiVersion" || k == "kind")) {
            continue;
        }
        let Some(f) = field_named(s, m, k) else {
            out.push(format_path(parent, k));
            continue;
        };
        // Only messages have fields of their own to look at: those of a map's values, of a
        // list's items, or the field's own.
        let sub = match (f.map, f.kind) {
            (Some(K::Msg(sub)), _) | (None, K::Msg(sub)) => sub,
            _ => continue,
        };
        let field_frame = PathFrame { parent, seg: PathSeg::Field(k) };
        match v {
            Value::Object(entries) if f.map.is_some() => {
                for (ek, ev) in entries {
                    if let Some(obj) = ev.as_object() {
                        let key_frame = PathFrame { parent: Some(&field_frame), seg: PathSeg::Key(ek) };
                        walk_unknown(obj, sub, s, Some(&key_frame), false, out);
                    }
                }
            }
            Value::Array(items) if f.map.is_none() && f.repeated => {
                for (i, it) in items.iter().enumerate() {
                    if let Some(obj) = it.as_object() {
                        let idx_frame = PathFrame { parent: Some(&field_frame), seg: PathSeg::Idx(i) };
                        walk_unknown(obj, sub, s, Some(&idx_frame), false, out);
                    }
                }
            }
            Value::Object(obj) if f.map.is_none() => walk_unknown(obj, sub, s, Some(&field_frame), false, out),
            _ => {}
        }
    }
}

/// The CEL type of a field path of a built-in kind (`spec`, `replicas`), from its protobuf
/// schema: None when kib does not know it.
pub fn field_type(api_version: &str, kind: &str, path: &[String]) -> Option<Result<crate::cel::Ty, String>> {
    use crate::cel::Ty;
    let s = schema();
    let mut m = kind_msg(s, api_version, kind)?;
    let mut ty = Ty::Map;
    for (i, name) in path.iter().enumerate() {
        if i > 0 && ty != Ty::Map {
            return None;
        }
        let Some(f) = field_named(s, m, name) else { return Some(Err(format!("undefined field '{name}'"))) };
        if f.map.is_some() {
            ty = Ty::Map;
            if i + 1 < path.len() {
                return None;
            }
            continue;
        }
        if f.repeated {
            ty = Ty::List;
            continue;
        }
        ty = match f.kind {
            K::Str => Ty::Str,
            K::Bytes => Ty::Bytes,
            K::Int => Ty::Int,
            K::Bool => Ty::Bool,
            K::Double => Ty::Double,
            K::Msg(sub) => {
                m = sub;
                Ty::Map
            }
            _ => return None,
        };
    }
    Some(Ok(ty))
}

/// A part of a built-in object (`path` from the kind, e.g. spec.template) as Go's typed JSON
/// encoding writes it: zero values of omitempty fields left out (pointers kept), fields
/// without omitempty always there (structs `{}`, times `null`). False when the path is unknown.
pub fn go_normalize(v: &mut Value, api_version: &str, kind: &str, path: &[&str]) -> bool {
    let s = schema();
    let Some(mut m) = kind_msg(s, api_version, kind) else { return false };
    for name in path {
        let Some(f) = field_named(s, m, name) else { return false };
        match f.kind {
            K::Msg(sub) if !f.repeated && f.map.is_none() => m = sub,
            _ => return false,
        }
    }
    go_message(v, m, s);
    true
}

fn go_message(v: &mut Value, m: usize, s: &Schema) {
    let Some(obj) = v.as_object_mut() else { return };
    let mut fields: Vec<&Field> = s.msgs[m].values().filter(|f| !f.inline).collect();
    for (_, sub) in &s.inline[m] {
        fields.extend(s.msgs[*sub].values().filter(|f| !f.inline));
    }
    for f in fields {
        let present = obj.get(&f.json).cloned();
        match present {
            Some(mut x) => {
                // A struct (not a pointer) is never empty to omitempty: it stays, as {}.
                let is_struct = matches!(f.kind, K::Msg(_)) && !f.repeated && f.map.is_none() && !f.pointer;
                if f.omit && !f.pointer && !is_struct && zero(&x) {
                    obj.remove(&f.json);
                    continue;
                }
                if let K::Msg(sub) = f.kind {
                    if f.map.is_none() {
                        match &mut x {
                            Value::Array(items) => items.iter_mut().for_each(|i| go_message(i, sub, s)),
                            Value::Object(_) => go_message(&mut x, sub, s),
                            _ => {}
                        }
                    }
                }
                if let (Some(K::Msg(sub)), Value::Object(entries)) = (f.map, &mut x) {
                    entries.values_mut().for_each(|e| go_message(e, sub, s));
                }
                obj.insert(f.json.clone(), x);
            }
            // Absent: Go writes a field without omitempty anyway, and a struct (not a pointer)
            // even with it.
            None if !f.omit || (matches!(f.kind, K::Msg(_)) && !f.repeated && f.map.is_none() && !f.pointer) => {
                let zero = match (f.kind, f.repeated, f.map) {
                    (_, true, _) | (_, _, Some(_)) => Value::Null,
                    (K::Time | K::Micro, ..) => Value::Null,
                    (K::Msg(sub), ..) => {
                        let mut z = serde_json::json!({});
                        go_message(&mut z, sub, s);
                        z
                    }
                    (K::Str | K::Bytes | K::Quantity, ..) => serde_json::json!(""),
                    (K::Int | K::Double, ..) => serde_json::json!(0),
                    (K::Bool, ..) => serde_json::json!(false),
                    _ => continue,
                };
                obj.insert(f.json.clone(), zero);
            }
            None => {}
        }
    }
}

/// Whether kib can write this kind in protobuf.
pub fn knows(kind: &str) -> bool {
    schema().kinds.contains_key(kind)
}

/// One event of a protobuf watch: its length, then a WatchEvent around the encoded object.
pub fn watch_frame(kind: &str, object: &[u8], out: &mut Vec<u8>) {
    // Every length is known beforehand: the object is copied once, straight into `out`.
    let inner = 1 + varint_len(object.len() as u64) + object.len();
    let len = 1 + varint_len(kind.len() as u64) + kind.len() + 1 + varint_len(inner as u64) + inner;
    out.reserve(4 + len);
    out.extend_from_slice(&(len as u32).to_be_bytes());
    put_bytes(1, kind.as_bytes(), out);
    put_key(2, 2, out);
    put_varint(inner as u64, out);
    put_bytes(1, object, out);
}

#[cfg(test)]
mod tests {
    #[test]
    fn deep_bodies_are_refused_not_a_stack_overflow() {
        // A CRD whose schema nests `not` 300 deep, sent in protobuf.
        let mut schema = serde_json::json!({"type": "object"});
        for _ in 0..300 {
            schema = serde_json::json!({"not": schema});
        }
        let crd = serde_json::json!({"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition", "metadata": {"name": "a.b.c"},
            "spec": {"versions": [{"name": "v1", "schema": {"openAPIV3Schema": schema}}]}});
        let body = encode(&crd).expect("encodes");
        let out = std::thread::Builder::new().stack_size(if cfg!(debug_assertions) { 4 << 20 } else { 256 << 10 }).spawn(move || decode(&body).err()).unwrap().join().expect("no overflow");
        assert!(out.is_some_and(|e| e.contains("nested deeper")));
    }

    use super::*;

    /// Every object of a list file (KIB_UNKNOWN_SAMPLE, `kubectl get ... -o json`) has no
    /// field its type lacks: what the server itself writes must pass Strict.
    #[test]
    fn no_unknown_fields_in_a_sample() {
        let Ok(path) = std::env::var("KIB_UNKNOWN_SAMPLE") else { return };
        let list: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let mut bad = Vec::new();
        for o in list["items"].as_array().unwrap() {
            let (av, k) = (o["apiVersion"].as_str().unwrap_or(""), o["kind"].as_str().unwrap_or(""));
            if let Some(u) = unknown_paths(o, av, k) {
                for p in u {
                    bad.push(format!("{av}/{k} {}: {p}", o["metadata"]["name"]));
                }
            }
        }
        bad.sort();
        bad.dedup_by(|a, b| a.split(' ').next() == b.split(' ').next() && a.rsplit(": ").next() == b.rsplit(": ").next());
        assert!(bad.is_empty(), "{}", bad.join("\n"));
    }

    #[test]
    fn go_encoding_of_a_pod_template() {
        let mut t = serde_json::json!({"metadata": {"labels": {"a": "b"}}, "spec": {"containers": [{"name": "c", "image": "i", "ports": [{"containerPort": 80, "protocol": "TCP", "hostPort": 0}]}],
            "restartPolicy": "Always", "hostNetwork": false, "terminationGracePeriodSeconds": 30, "securityContext": {}}});
        assert!(go_normalize(&mut t, "apps/v1", "DaemonSet", &["spec", "template"]));
        // Times are omitzero since 1.35: an absent one stays absent.
        assert!(t["metadata"].get("creationTimestamp").is_none());
        assert_eq!(t["spec"]["containers"][0]["resources"], serde_json::json!({}));
        assert!(t["spec"].get("hostNetwork").is_none());
        assert!(t["spec"]["containers"][0]["ports"][0].get("hostPort").is_none());
        assert_eq!(t["spec"]["securityContext"], serde_json::json!({}));
        assert_eq!(t["spec"]["terminationGracePeriodSeconds"], 30);
    }

    #[test]
    fn unknown_fields_of_typed_objects() {
        let dep = serde_json::json!({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "d", "labels": {"a": "b"}, "unknownMeta": 1},
            "spec": {"unknownField": "foo", "replicas": 2, "selector": {"matchLabels": {"app": "x"}},
                "template": {"metadata": {"labels": {"app": "x"}}, "spec": {"containers": [{"name": "c", "image": "i", "ports": [{"containerPort": 80, "bogus": 1}],
                    "resources": {"limits": {"cpu": "1"}}, "env": [{"name": "A", "valueFrom": {"fieldRef": {"fieldPath": "x"}}}]}],
                    "nodeSelector": {"k": "v"}, "securityContext": {"runAsUser": 1}}}, "strategy": {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": "25%"}}},
            "status": {"replicas": 1}});
        let u = unknown_paths(&dep, "apps/v1", "Deployment").unwrap();
        assert_eq!(u, vec![".metadata.unknownMeta", ".spec.template.spec.containers[0].ports[0].bogus", ".spec.unknownField"].into_iter().map(String::from).collect::<Vec<_>>());
        let svc = serde_json::json!({"metadata": {"name": "s"}, "spec": {"ports": [{"port": 80, "targetPort": "http"}], "selector": {"a": "b"}, "type": "ClusterIP"}});
        assert!(unknown_paths(&svc, "v1", "Service").unwrap().is_empty());
        let smp = serde_json::json!({"spec": {"$setElementOrder/containers": [{"name": "c"}], "containers": [{"name": "c", "image": "j"}]}});
        assert!(unknown_paths(&smp, "v1", "Pod").unwrap().is_empty());
        // Under a list's index, a map's key, a field of an inlined message; lists and maps of the wrong shape are not looked into.
        let all: Vec<String> = corpus().iter().flat_map(|v| unknown_paths(v, v["apiVersion"].as_str().unwrap(), v["kind"].as_str().unwrap()).unwrap()).collect();
        assert_eq!(all, UNKNOWN);
    }

    fn key(num: u64, wire: u64, out: &mut Vec<u8>) {
        varint((num << 3) | wire, out);
    }
    fn varint(mut v: u64, out: &mut Vec<u8>) {
        while v >= 0x80 {
            out.push((v as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }
    fn bytes(num: u64, b: &[u8], out: &mut Vec<u8>) {
        key(num, 2, out);
        varint(b.len() as u64, out);
        out.extend_from_slice(b);
    }

    #[test]
    fn a_namespace_from_protobuf() {
        // metadata{name: "bench", generateName: "", labels{a: b}}, as Go marshals it.
        let mut meta = Vec::new();
        bytes(1, b"bench", &mut meta);
        bytes(2, b"", &mut meta);
        let mut entry = Vec::new();
        bytes(1, b"a", &mut entry);
        bytes(2, b"b", &mut entry);
        bytes(11, &entry, &mut meta);
        let mut ns = Vec::new();
        bytes(1, &meta, &mut ns);
        let mut tm = Vec::new();
        bytes(1, b"v1", &mut tm);
        bytes(2, b"Namespace", &mut tm);
        let mut unknown = Vec::new();
        bytes(1, &tm, &mut unknown);
        bytes(2, &ns, &mut unknown);
        let body = [b"k8s\x00".as_slice(), &unknown].concat();
        let v = decode(&body).unwrap();
        assert_eq!(v, serde_json::json!({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "bench", "labels": {"a": "b"}}}));
    }

    #[test]
    fn a_pod_survives_encoding() {
        let pod = serde_json::json!({"apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "ns", "labels": {"a": "b"}, "creationTimestamp": "2026-12-12T09:58:20Z", "resourceVersion": "7"},
            "spec": {"containers": [{"name": "c", "image": "pause", "ports": [{"containerPort": 80, "protocol": "TCP"}],
                "resources": {"limits": {"cpu": "500m"}}, "readinessProbe": {"httpGet": {"port": "http", "path": "/"}, "periodSeconds": 2}}],
                "nodeName": "n1", "volumes": [{"name": "v", "emptyDir": {}}], "terminationGracePeriodSeconds": 30},
            "status": {"phase": "Running", "podIP": "10.0.0.1", "conditions": [{"type": "Ready", "status": "True", "lastTransitionTime": "2026-12-12T09:58:22Z"}]}});
        let bytes = encode(&pod).unwrap();
        assert_eq!(decode(&bytes).unwrap(), pod);
        let fast = encode_raw(&pod.to_string(), "Pod", "v1").unwrap();
        assert_eq!(decode(&fast).unwrap(), pod);
        assert_eq!(duration_of("1m30s"), 90_000_000_000);
        assert_eq!(time_of("2026-12-12T09:58:20.5Z").1, 500_000_000);
    }

    #[test]
    fn a_crd_survives() {
        let crd = serde_json::json!({"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition", "metadata": {"name": "foos.e.io"},
            "spec": {"group": "e.io", "scope": "Namespaced", "names": {"plural": "foos", "kind": "Foo", "singular": "foo", "listKind": "FooList"},
                "versions": [{"name": "v1", "served": true, "storage": true, "schema": {"openAPIV3Schema": {"type": "object",
                    "properties": {"spec": {"type": "object", "x-kubernetes-preserve-unknown-fields": true, "additionalProperties": false,
                        "properties": {"n": {"type": "integer", "default": 3}, "tags": {"type": "array", "items": {"type": "string"}}}}}}}}]}});
        assert_eq!(decode(&encode(&crd).unwrap()).unwrap(), crd);
        assert_eq!(decode(&encode_raw(&crd.to_string(), "CustomResourceDefinition", "apiextensions.k8s.io/v1").unwrap()).unwrap(), crd);
    }

    #[test]
    fn an_explicit_false_survives() {
        let sa = serde_json::json!({"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": "default", "namespace": "n"}, "automountServiceAccountToken": false});
        assert_eq!(decode(&encode(&sa).unwrap()).unwrap(), sa);
        let pod = serde_json::json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p"}, "spec": {"containers": [{"name": "c", "image": "i"}], "enableServiceLinks": false}});
        assert_eq!(decode(&encode(&pod).unwrap()).unwrap(), pod);
    }

    #[test]
    fn durations_as_go_writes_them() {
        assert_eq!(duration(90_000_000_000), "1m30s");
        assert_eq!(duration(1_500_000_000), "1.5s");
        assert_eq!(duration(3_600_000_000_000), "1h0m0s");
    }

    #[test]
    fn every_served_kind_has_a_schema_and_survives_it() {
        for r in crate::obj::RES {
            assert!(knows(r.kind), "{} has no protobuf schema", r.kind);
        }
        let cj = serde_json::json!({"apiVersion": "batch/v1", "kind": "CronJob", "metadata": {"name": "c", "namespace": "n"},
            "spec": {"schedule": "*/1 * * * *", "concurrencyPolicy": "Forbid", "suspend": true,
                "jobTemplate": {"spec": {"template": {"spec": {"containers": [{"name": "c", "image": "busybox"}], "restartPolicy": "OnFailure"}}}}}});
        assert_eq!(decode(&encode_raw(&cj.to_string(), "CronJob", "batch/v1").unwrap()).unwrap(), cj);
        let csr = serde_json::json!({"apiVersion": "certificates.k8s.io/v1", "kind": "CertificateSigningRequest", "metadata": {"name": "x"},
            "spec": {"request": "aGk=", "signerName": "kubernetes.io/kube-apiserver-client", "usages": ["client auth"], "extra": {"k": ["a", "b"]}}});
        assert_eq!(decode(&encode(&csr).unwrap()).unwrap(), csr);
        assert_eq!(decode(&encode_raw(&csr.to_string(), "CertificateSigningRequest", "certificates.k8s.io/v1").unwrap()).unwrap(), csr);
    }

    #[test]
    fn a_patched_replicaset_survives() {
        let rs: Value = serde_json::from_str(include_str!("../hack/testdata/rs.json")).unwrap();
        let back = decode(&encode(&rs).unwrap()).unwrap();
        assert_eq!(back["spec"]["template"]["spec"]["terminationGracePeriodSeconds"], 0);
        assert_eq!(back["metadata"]["labels"]["test-rs"], "patched");
        assert_eq!(back["status"]["readyReplicas"], 3);
        assert_eq!(back["spec"]["template"]["spec"]["containers"][0]["image"], "i");
    }

    #[test]
    fn a_zero_grace_period_survives() {
        // kwok and the kubelet confirm a pod's end by DELETE with gracePeriodSeconds 0, in protobuf.
        let d = serde_json::json!({"apiVersion": "v1", "kind": "DeleteOptions", "gracePeriodSeconds": 0});
        assert_eq!(decode(&encode(&d).unwrap()).unwrap()["gracePeriodSeconds"], 0);
    }

    /// Objects of many shapes: every kind of field, lengths on both sides of each varint size,
    /// nulls, wrong types and unknown fields.
    fn corpus() -> Vec<Value> {
        let text = CORPUS.replace("@BIG@", &"x".repeat(20_000)).replace("@MID@", &"y".repeat(200));
        let mut all: Vec<Value> = serde_json::from_str(&text).unwrap();
        all.push(serde_json::from_str(include_str!("../hack/testdata/rs.json")).unwrap());
        all
    }

    const CORPUS: &str = r#"[
            {"apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "web-5d4f8c7b9-abcde", "generateName": "web-5d4f8c7b9-", "namespace": "default", "uid": "0b0b7e2a-52a5-4c8d-9a39-6f1c3c1d2e3f", "resourceVersion": "123456",
                    "generation": 2, "creationTimestamp": "2026-12-12T09:58:20Z", "deletionTimestamp": null, "deletionGracePeriodSeconds": 30,
                    "labels": {"app": "web", "pod-template-hash": "5d4f8c7b9", "empty": ""}, "annotations": {"note": "@MID@", "quote": "a \"b\" \n c \u00e9"},
                    "ownerReferences": [{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "web-5d4f8c7b9", "uid": "u", "controller": true, "blockOwnerDeletion": true}],
                    "finalizers": ["a/b", "c"], "unknownField": {"x": [1, 2, {"y": null}]}},
                "spec": {"containers": [{"name": "c", "image": "registry.k8s.io/pause:3.10", "command": ["/bin/sh", "-c"], "args": ["sleep 1"], "workingDir": "",
                        "ports": [{"name": "http", "containerPort": 80, "protocol": "TCP"}, {"containerPort": 443, "hostPort": 0}],
                        "env": [{"name": "A", "value": "1"}, {"name": "B", "valueFrom": {"fieldRef": {"apiVersion": "v1", "fieldPath": "metadata.name"}}}, {"name": "C", "valueFrom": {"resourceFieldRef": {"resource": "limits.cpu", "divisor": "1m"}}}],
                        "resources": {"limits": {"cpu": "500m", "memory": "128Mi", "n": 2}, "requests": {"cpu": 0.5, "memory": "64Mi"}},
                        "volumeMounts": [{"name": "kube-api-access-x", "readOnly": true, "mountPath": "/var/run/secrets/kubernetes.io/serviceaccount"}],
                        "livenessProbe": {"httpGet": {"path": "/healthz", "port": 8080, "scheme": "HTTP", "httpHeaders": [{"name": "X", "value": "y"}]}, "initialDelaySeconds": 3, "timeoutSeconds": 1, "periodSeconds": 10, "successThreshold": 1, "failureThreshold": 3},
                        "readinessProbe": {"tcpSocket": {"port": "http"}, "exec": null, "periodSeconds": 2},
                        "lifecycle": {"preStop": {"exec": {"command": ["sleep", "5"]}, "sleep": {"seconds": 0}}},
                        "terminationMessagePath": "/dev/termination-log", "terminationMessagePolicy": "File", "imagePullPolicy": "IfNotPresent",
                        "securityContext": {"capabilities": {"add": ["NET_ADMIN"], "drop": ["ALL"]}, "privileged": false, "runAsUser": 1000, "runAsNonRoot": true, "allowPrivilegeEscalation": false},
                        "stdin": false, "tty": true}],
                    "initContainers": [], "restartPolicy": "Always", "terminationGracePeriodSeconds": 30, "activeDeadlineSeconds": 0, "dnsPolicy": "ClusterFirst",
                    "nodeSelector": {"kubernetes.io/os": "linux"}, "serviceAccountName": "default", "serviceAccount": "default", "nodeName": "node-1", "hostNetwork": false,
                    "securityContext": {"supplementalGroups": [1, 2, 300, 70000], "fsGroup": 2000, "sysctls": [{"name": "a", "value": "b"}]},
                    "affinity": {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [{"matchExpressions": [{"key": "k", "operator": "In", "values": ["a", "b"]}]}]}}},
                    "schedulerName": "default-scheduler", "tolerations": [{"key": "node.kubernetes.io/not-ready", "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 300}],
                    "priority": 0, "enableServiceLinks": true, "preemptionPolicy": "PreemptLowerPriority", "overhead": {"cpu": "10m"},
                    "volumes": [{"name": "kube-api-access-x", "projected": {"defaultMode": 420, "sources": [{"serviceAccountToken": {"expirationSeconds": 3607, "path": "token"}},
                        {"configMap": {"name": "kube-root-ca.crt", "items": [{"key": "ca.crt", "path": "ca.crt"}]}}, {"downwardAPI": {"items": [{"path": "namespace", "fieldRef": {"apiVersion": "v1", "fieldPath": "metadata.namespace"}}]}}]}},
                        {"name": "e", "emptyDir": {"sizeLimit": "1Gi"}}, {"name": "h", "hostPath": {"path": "/x", "type": ""}}],
                    "containersTypo": 5, "subdomain": ["not", "a", "string"], "hostname": {"an": "object"}},
                "status": {"phase": "Running", "qosClass": "Burstable", "hostIP": "10.0.0.1", "podIP": "10.90.1.7", "podIPs": [{"ip": "10.90.1.7"}], "startTime": "2026-12-12T09:58:21Z",
                    "conditions": [{"type": "PodScheduled", "status": "True", "lastProbeTime": null, "lastTransitionTime": "2026-12-12T09:58:20Z"},
                        {"type": "Ready", "status": "True", "lastProbeTime": null, "lastTransitionTime": "2026-12-12T09:58:22.123456Z", "reason": "", "message": "@MID@"}],
                    "containerStatuses": [{"name": "c", "ready": true, "restartCount": 0, "started": true, "image": "registry.k8s.io/pause:3.10", "imageID": "sha256:abc", "containerID": "crun://abc",
                        "state": {"running": {"startedAt": "2026-12-12T09:58:21Z"}}, "lastState": {"terminated": {"exitCode": 137, "signal": 9, "reason": "Error", "startedAt": "2026-12-12T09:50:00Z", "finishedAt": "2026-12-12T09:58:00Z"}}}]}},
            {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "odd"}, "spec": {"containers": [{"name": "c", "image": "i"}], "hostAliases": {"not": "a list"}}},
            {"apiVersion": "v1", "kind": "Node", "metadata": {"name": "node-1", "labels": {"kubernetes.io/hostname": "node-1"}, "creationTimestamp": "2026-01-01T00:00:00Z"},
                "spec": {"podCIDR": "10.90.0.0/24", "podCIDRs": ["10.90.0.0/24"], "unschedulable": false, "taints": [{"key": "k", "value": "v", "effect": "NoSchedule", "timeAdded": "2026-12-12T09:58:20Z"}]},
                "status": {"capacity": {"cpu": "16", "memory": "32Gi", "pods": "110"}, "allocatable": {"cpu": "15500m", "memory": "31Gi", "pods": "110"},
                    "conditions": [{"type": "Ready", "status": "True", "lastHeartbeatTime": "2026-12-12T09:58:20Z", "lastTransitionTime": "2026-12-12T09:00:00Z", "reason": "KubeletReady", "message": "kib is posting ready status"}],
                    "addresses": [{"type": "InternalIP", "address": "10.0.0.1"}, {"type": "Hostname", "address": "node-1"}], "daemonEndpoints": {"kubeletEndpoint": {"Port": 10250}},
                    "nodeInfo": {"machineID": "m", "kernelVersion": "6.18", "osImage": "x", "containerRuntimeVersion": "crun://1.2", "kubeletVersion": "v1.35.0-kib", "operatingSystem": "linux", "architecture": "amd64"},
                    "images": [{"names": ["registry.k8s.io/pause:3.10", "registry.k8s.io/pause@sha256:abc"], "sizeBytes": 742092}, {"names": [], "sizeBytes": 0}]}},
            {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "web", "namespace": "default", "generation": 3},
                "spec": {"replicas": 0, "revisionHistoryLimit": 10, "progressDeadlineSeconds": 600, "paused": false, "selector": {"matchLabels": {"app": "web"}, "matchExpressions": [{"key": "tier", "operator": "Exists"}]},
                    "strategy": {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": "25%", "maxUnavailable": 1}},
                    "template": {"metadata": {"labels": {"app": "web"}, "creationTimestamp": null}, "spec": {"containers": [{"name": "c", "image": "i", "resources": {}}], "securityContext": {}}}},
                "status": {"observedGeneration": 3, "replicas": 3, "updatedReplicas": 3, "readyReplicas": 3, "availableReplicas": 3,
                    "conditions": [{"type": "Available", "status": "True", "lastUpdateTime": "2026-12-12T09:58:20Z", "lastTransitionTime": "2026-12-12T09:58:20Z", "reason": "MinimumReplicasAvailable", "message": "Deployment has minimum availability."}]}},
            {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "cm", "namespace": "kube-system"}, "immutable": false,
                "data": {"small": "v", "big": "@BIG@", "": "empty key", "ca.crt": "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"}, "binaryData": {"b": "aGVsbG8gd29ybGQ=", "bad": "!!!"}},
            {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "s", "namespace": "default"}, "type": "Opaque", "data": {"password": "cGFzc3dvcmQ=", "e": ""}, "stringData": null},
            {"apiVersion": "coordination.k8s.io/v1", "kind": "Lease", "metadata": {"name": "node-1", "namespace": "kube-node-lease"},
                "spec": {"holderIdentity": "node-1", "leaseDurationSeconds": 40, "acquireTime": "2026-12-12T09:58:20.000000Z", "renewTime": "2026-12-12T09:58:25.654321Z", "leaseTransitions": 0}},
            {"apiVersion": "v1", "kind": "Event", "metadata": {"name": "web.18a", "namespace": "default"}, "involvedObject": {"kind": "Pod", "namespace": "default", "name": "web", "uid": "u", "apiVersion": "v1", "resourceVersion": "5", "fieldPath": "spec.containers{c}"},
                "reason": "Started", "message": "Started container c", "source": {"component": "kubelet", "host": "node-1"}, "firstTimestamp": "2026-12-12T09:58:20Z", "lastTimestamp": "2026-12-12T09:58:20Z", "count": 1, "type": "Normal",
                "eventTime": "2026-12-12T09:58:20.500000Z", "series": {"count": 2, "lastObservedTime": "2026-12-12T09:58:21.000001Z"}, "action": "Binding", "related": null, "reportingComponent": "kubelet", "reportingInstance": "node-1"},
            {"apiVersion": "apps/v1", "kind": "ControllerRevision", "metadata": {"name": "ds-1", "namespace": "default"}, "revision": 7,
                "data": {"spec": {"template": {"$patch": "replace", "metadata": {"labels": {"a": "b"}}, "spec": {"containers": [{"name": "c", "image": "i"}]}}}}},
            {"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition", "metadata": {"name": "foos.e.io"},
                "spec": {"group": "e.io", "scope": "Namespaced", "names": {"plural": "foos", "kind": "Foo", "singular": "foo", "listKind": "FooList", "shortNames": ["fo"], "categories": []},
                    "conversion": {"strategy": "Webhook", "webhook": {"clientConfig": {"caBundle": "Y2E=", "service": {"namespace": "n", "name": "s", "path": "/convert", "port": 443}}, "conversionReviewVersions": ["v1"]}},
                    "versions": [{"name": "v1", "served": true, "storage": true, "subresources": {"status": {}, "scale": {"specReplicasPath": ".spec.replicas", "statusReplicasPath": ".status.replicas"}},
                        "additionalPrinterColumns": [{"name": "Age", "type": "date", "jsonPath": ".metadata.creationTimestamp", "priority": 0}],
                        "schema": {"openAPIV3Schema": {"type": "object", "required": ["spec"],
                            "properties": {"spec": {"type": "object", "x-kubernetes-preserve-unknown-fields": true, "additionalProperties": false,
                                "properties": {"n": {"type": "integer", "bogus": 1, "default": 3, "minimum": 1.5, "maximum": 10, "multipleOf": 0.5, "enum": [1, "two", {"three": 3}], "example": null},
                                    "tags": {"type": "array", "items": {"type": "string"}, "x-kubernetes-list-type": "set"}, "pair": {"type": "array", "items": [{"type": "string"}, {"type": "integer"}]},
                                    "m": {"type": "object", "additionalProperties": {"type": "string"}, "dependencies": {"a": ["b", "c"], "d": {"type": "object"}}},
                                    "any": {"anyOf": [{"type": "integer"}, {"type": "string"}], "x-kubernetes-int-or-string": true, "nullable": true}}}}}}}]},
                "status": {"conditions": [], "acceptedNames": {"plural": "", "kind": ""}, "storedVersions": ["v1"]}},
            {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "svc", "namespace": "default"},
                "spec": {"type": "NodePort", "clusterIP": "10.96.0.10", "clusterIPs": ["10.96.0.10"], "ipFamilies": ["IPv4"], "ipFamilyPolicy": "SingleStack", "internalTrafficPolicy": "Cluster", "sessionAffinity": "None",
                    "selector": {"app": "web"}, "ports": [{"name": "http", "protocol": "TCP", "port": 80, "targetPort": "http", "nodePort": 30080}, {"port": 443, "targetPort": 8443}],
                    "sessionAffinityConfig": {"clientIP": {"timeoutSeconds": 10800}}},
                "status": {"loadBalancer": {}}},
            {"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice", "metadata": {"name": "svc-abc", "namespace": "default"}, "addressType": "IPv4",
                "endpoints": [{"addresses": ["10.90.1.7"], "conditions": {"ready": true, "serving": true, "terminating": false}, "nodeName": "node-1", "targetRef": {"kind": "Pod", "name": "web", "namespace": "default", "uid": "u"}, "deprecatedTopology": {"a": "b"}}],
                "ports": [{"name": "http", "protocol": "TCP", "port": 80}, {"name": "", "port": null}]},
            {"apiVersion": "certificates.k8s.io/v1", "kind": "CertificateSigningRequest", "metadata": {"name": "x"},
                "spec": {"request": "aGk=", "signerName": "kubernetes.io/kube-apiserver-client", "usages": ["client auth"], "extra": {"k": ["a", "b"], "none": []}, "expirationSeconds": 3600, "username": "u", "groups": ["g"]},
                "status": {"certificate": "Y2VydA==", "conditions": [{"type": "Approved", "status": "True", "lastUpdateTime": "2026-12-12T09:58:20Z"}]}},
            {"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler", "metadata": {"name": "h", "namespace": "default"},
                "spec": {"minReplicas": 1, "maxReplicas": 5, "scaleTargetRef": {"kind": "Deployment", "name": "web", "apiVersion": "apps/v1"},
                    "metrics": [{"type": "Resource", "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": 50}}}, {"type": "Pods", "pods": {"metric": {"name": "qps"}, "target": {"type": "AverageValue", "averageValue": "100"}}}],
                    "behavior": {"scaleDown": {"stabilizationWindowSeconds": 300, "policies": [{"type": "Percent", "value": 100, "periodSeconds": 15}], "tolerance": "100m"}}}}
        ]"#;

    /// The encodings, byte for byte: each object's from its text and from its tree, as they were
    /// before the encoder wrote nested messages in place.
    #[test]
    fn encodings_are_stable() {
        let got: Vec<(u64, u64, u64)> = corpus().iter().map(|v| {
            let (kind, gv) = (v["kind"].as_str().unwrap(), v["apiVersion"].as_str().unwrap());
            // None (0 here) for a text the encoder gives up on: a map where a list is due.
            let raw = encode_raw(&v.to_string(), kind, gv).unwrap_or_default();
            let mut frames = Vec::new();
            watch_frame("MODIFIED", &raw, &mut frames);
            watch_frame("ADDED", b"", &mut frames);
            (if raw.is_empty() { 0 } else { util::fnv(&raw) }, util::fnv(&encode(v).unwrap()), util::fnv(&frames))
        }).collect();
        let back: Vec<u64> = corpus().iter().map(|v| util::fnv(decode(&encode(v).unwrap()).unwrap().to_string().as_bytes())).collect();
        assert_eq!(back, DECODED);
        assert_eq!(got, GOLDEN);
    }

    const UNKNOWN: &[&str] = &[".metadata.unknownField", ".spec.containersTypo", ".spec.hostAliases.not",
        ".spec.versions[0].schema.openAPIV3Schema.properties[spec].properties[n].bogus"];

    const DECODED: &[u64] = &[0x7af3545973716485, 0xaadda2c0c95c1d6d, 0x25c1c112888ddd57, 0xa6392b88832ffd81, 0xef8fd077736d7e28, 0xfb5534f478f6cd0a, 0x712ffa4675d297d3,
        0xf2d456a162dca014, 0xaf37309cb12da472, 0x2e82a77f34104f88, 0x369ddb282cb6ba5e, 0xf53478ff5f13854f, 0x66d110f01a4e9ce6, 0xb7b895b8924bd3c8, 0x110dba6f3bdeedcc];

    const GOLDEN: &[(u64, u64, u64)] = &[
        (0x10e0cefd615446bf, 0x966a77c690120385, 0x3c1d18acede7643d),
        (0x0000000000000000, 0xec07bcf57aaba3af, 0x602a43fd575dc218),
        (0xe7a823d052355e75, 0x4eb0a1f8486e24b5, 0xe1a7529210f3aa72),
        (0x5ee1fb29968a5857, 0xdfdd02ed3128325f, 0x16d76efa5bd57f8e),
        (0x88e3ef4209fe57c2, 0x8d313198d28ac806, 0x211978f3781e6c17),
        (0x892ab52851dc3223, 0x10657630bcec4c6b, 0x093f416da6674dc5),
        (0x21154c5db162d1c7, 0xbc5c7250214e4c5f, 0xb0008d99854d1d34),
        (0x6d0cca1f3621decf, 0x1c19cd24c778b82b, 0xb52786d9c2b99224),
        (0x8dfd89c36a4ee16f, 0xcba30cc255119039, 0xc220f12ad3b3a2db),
        (0x8f881e43eeab34f3, 0x7bfdaca397e02deb, 0x31e692d9b306acf4),
        (0x2e2478703acac959, 0x5795810e751e2aa1, 0x1712d8c992314d0a),
        (0x7454ef97eea75124, 0x5519fcf3275d7ace, 0x0ca25c84d0adc2ac),
        (0xaaaf08caa7a32e77, 0x9d47bc5c0a3f9dab, 0x617b90b4f4687f55),
        (0x3a7fff2b2fe4b4dc, 0xb6bfe8c9e456cebc, 0xe0b6694a443a33d1),
        (0x364fa0fe5be6b753, 0xef67c543a788e2ad, 0xf696fb112a3019da),
    ];

    #[test]
    fn the_schema_knows_the_served_kinds() {
        let s = schema();
        for k in ["Pod", "Namespace", "Node", "Service", "Deployment", "ReplicaSet", "Lease", "DeleteOptions", "Binding", "Eviction", "Scale", "ConfigMap", "Secret"] {
            assert!(s.kinds.contains_key(k), "{k}");
        }
    }
}

/// The OpenAPI v2 document (Swagger 2.0, as JSON) in protobuf, as gnostic's openapi_v2.Document:
/// what client-go's discovery asks /openapi/v2 for (Argo CD's cluster cache reads it so).
pub fn openapi_v2(doc: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    if let Some(v) = doc["swagger"].as_str() {
        put_bytes(1, v.as_bytes(), &mut out);
    }
    put_nested(2, &mut out, |o| {
        for (num, k) in [(1, "title"), (2, "version"), (3, "description")] {
            if let Some(v) = doc["info"][k].as_str() {
                put_bytes(num, v.as_bytes(), o);
            }
        }
    });
    put_nested(8, &mut out, |_| {});
    put_nested(9, &mut out, |o| named_schemas(&doc["definitions"], o));
    out
}

/// A map of schemas as repeated NamedSchema, field 1 (Definitions and Properties alike).
fn named_schemas(m: &Value, out: &mut Vec<u8>) {
    for (name, s) in m.as_object().into_iter().flatten() {
        put_nested(1, out, |o| {
            put_bytes(1, name.as_bytes(), o);
            put_nested(2, o, |o| oa_schema(s, o));
        });
    }
}

/// A value as gnostic's Any: its YAML (JSON is YAML), field 2.
fn oa_any(num: u64, v: &Value, out: &mut Vec<u8>) {
    put_nested(num, out, |o| put_bytes(2, v.to_string().as_bytes(), o));
}

/// One schema as gnostic's openapi_v2.Schema. What Swagger 2.0 has no field for (oneOf, anyOf,
/// not, nullable) is left out, as kube-apiserver does for v2.
fn oa_schema(s: &Value, out: &mut Vec<u8>) {
    let Some(m) = s.as_object() else { return };
    let text = |num: u64, k: &str, out: &mut Vec<u8>| {
        if let Some(v) = m.get(k).and_then(Value::as_str) {
            put_bytes(num, v.as_bytes(), out);
        }
    };
    let double = |num: u64, k: &str, out: &mut Vec<u8>| {
        if let Some(v) = m.get(k).and_then(Value::as_f64) {
            put_key(num, 1, out);
            out.extend_from_slice(&v.to_le_bytes());
        }
    };
    let int = |num: u64, k: &str, out: &mut Vec<u8>| {
        if let Some(v) = m.get(k).and_then(Value::as_i64) {
            put_key(num, 0, out);
            put_varint(v as u64, out);
        }
    };
    let flag = |num: u64, k: &str, out: &mut Vec<u8>| {
        if m.get(k) == Some(&Value::Bool(true)) {
            put_key(num, 0, out);
            put_varint(1, out);
        }
    };
    text(1, "$ref", out);
    text(2, "format", out);
    text(3, "title", out);
    text(4, "description", out);
    if let Some(v) = m.get("default") {
        oa_any(5, v, out);
    }
    double(6, "multipleOf", out);
    double(7, "maximum", out);
    flag(8, "exclusiveMaximum", out);
    double(9, "minimum", out);
    flag(10, "exclusiveMinimum", out);
    int(11, "maxLength", out);
    int(12, "minLength", out);
    text(13, "pattern", out);
    int(14, "maxItems", out);
    int(15, "minItems", out);
    flag(16, "uniqueItems", out);
    int(17, "maxProperties", out);
    int(18, "minProperties", out);
    for r in m.get("required").and_then(Value::as_array).into_iter().flatten().filter_map(Value::as_str) {
        put_bytes(19, r.as_bytes(), out);
    }
    for e in m.get("enum").and_then(Value::as_array).into_iter().flatten() {
        oa_any(20, e, out);
    }
    match m.get("additionalProperties") {
        Some(Value::Bool(b)) => put_nested(21, out, |o| {
            put_key(2, 0, o);
            put_varint(*b as u64, o);
        }),
        Some(v @ Value::Object(_)) => put_nested(21, out, |o| put_nested(1, o, |o| oa_schema(v, o))),
        _ => {}
    }
    match m.get("type") {
        Some(Value::String(t)) => put_nested(22, out, |o| put_bytes(1, t.as_bytes(), o)),
        Some(Value::Array(ts)) => put_nested(22, out, |o| ts.iter().filter_map(Value::as_str).for_each(|t| put_bytes(1, t.as_bytes(), o))),
        _ => {}
    }
    match m.get("items") {
        Some(v @ Value::Object(_)) => put_nested(23, out, |o| put_nested(1, o, |o| oa_schema(v, o))),
        Some(Value::Array(vs)) => put_nested(23, out, |o| vs.iter().for_each(|v| put_nested(1, o, |o| oa_schema(v, o)))),
        _ => {}
    }
    for a in m.get("allOf").and_then(Value::as_array).into_iter().flatten() {
        put_nested(24, out, |o| oa_schema(a, o));
    }
    if let Some(p) = m.get("properties").filter(|p| p.is_object()) {
        put_nested(25, out, |o| named_schemas(p, o));
    }
    text(26, "discriminator", out);
    flag(27, "readOnly", out);
    if let Some(v) = m.get("example") {
        oa_any(30, v, out);
    }
    for (k, v) in m.iter().filter(|(k, _)| k.starts_with("x-")) {
        put_nested(31, out, |o| {
            put_bytes(1, k.as_bytes(), o);
            oa_any(2, v, o);
        });
    }
}
