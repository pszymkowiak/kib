//! YAML to JSON, for request bodies (server-side apply's application/apply-patch+yaml, and
//! application/yaml): the subset Kubernetes manifests use, one document. Block mappings and
//! sequences, flow collections, plain, quoted and block (| >) scalars, comments. A key given
//! twice in one mapping is reported as the API server's decoder words it:
//! `line 10: key "foo" already set in map`. Multi-document streams (`parse_all`), and the
//! writer (`emit`) for answers in application/yaml and `kib convert`.
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};

pub struct Parsed {
    pub value: Value,
    /// Keys given twice, in the decoder's words.
    pub duplicates: Vec<String>,
}

/// A JSON text's value, and the keys it gives twice in one object. Those show as the value is
/// built, a key put where one is already: only a text that has some is read again, for their paths.
pub fn parse_json(b: &[u8]) -> Result<Parsed, serde_json::Error> {
    let twice = std::cell::Cell::new(false);
    let mut d = serde_json::Deserializer::from_slice(b);
    let value = Tree(&twice).deserialize(&mut d)?;
    d.end()?;
    Ok(Parsed { value, duplicates: if twice.get() { json_duplicates(b) } else { Vec::new() } })
}

/// Builds a value as serde_json does; the flag is set when an object has a key twice.
#[derive(Clone, Copy)]
struct Tree<'a>(&'a std::cell::Cell<bool>);

impl<'de> DeserializeSeed<'de> for Tree<'_> {
    type Value = Value;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Tree<'_> {
    type Value = Value;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("any valid JSON value")
    }
    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }
    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Value, A::Error> {
        let mut l = Vec::new();
        while let Some(v) = a.next_element_seed(self)? {
            l.push(v);
        }
        Ok(Value::Array(l))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Value, A::Error> {
        let mut m = Map::new();
        while let Some(k) = a.next_key::<String>()? {
            if m.insert(k, a.next_value_seed(self)?).is_some() {
                self.0.set(true);
            }
        }
        Ok(Value::Object(m))
    }
}

/// Keys a JSON text gives twice in one object, as the strict JSON decoder words them:
/// `duplicate field "spec.foo"`.
fn json_duplicates(b: &[u8]) -> Vec<String> {
    let mut out = Vec::new();
    // (path of the object, keys seen, the key being read) per open object or array.
    let mut stack: Vec<(String, std::collections::HashSet<String>, Option<String>, bool)> = Vec::new();
    let mut i = 0;
    let mut expect_key = false;
    while i < b.len() {
        match b[i] {
            b'{' | b'[' => {
                let path = match stack.last() {
                    Some((p, _, Some(k), false)) => if p.is_empty() { k.clone() } else { format!("{p}.{k}") },
                    Some((p, _, _, true)) => p.clone(),
                    _ => String::new(),
                };
                stack.push((path, Default::default(), None, b[i] == b'['));
                expect_key = b[i] == b'{';
            }
            b'}' | b']' => {
                stack.pop();
                expect_key = false;
            }
            b',' => expect_key = matches!(stack.last(), Some((_, _, _, false))),
            b'"' => {
                let start = i;
                i += 1;
                while i < b.len() && b[i] != b'"' {
                    i += if b[i] == b'\\' { 2 } else { 1 };
                }
                if expect_key {
                    let key: String = serde_json::from_slice(&b[start..=i.min(b.len() - 1)]).unwrap_or_default();
                    if let Some((p, seen, cur, _)) = stack.last_mut() {
                        if !seen.insert(key.clone()) {
                            out.push(format!("duplicate field {}", Value::String(if p.is_empty() { key.clone() } else { format!("{p}.{key}") })));
                        }
                        *cur = Some(key);
                    }
                    expect_key = false;
                }
            }
            _ => {}
        }
        i += 1;
    }
    out
}

struct Line<'a> {
    no: usize,
    indent: usize,
    text: &'a str,
}

pub fn parse(src: &str) -> Result<Parsed, String> {
    let mut lines = Vec::new();
    for (i, raw) in src.lines().enumerate() {
        let t = raw.trim_end();
        let body = t.trim_start();
        if body.is_empty() || body.starts_with('#') || body == "---" || body.starts_with("%YAML") {
            continue;
        }
        if body == "..." {
            break;
        }
        lines.push(Line { no: i + 1, indent: t.len() - body.len(), text: body });
    }
    let mut p = P { lines, pos: 0, dups: Vec::new(), depth: 0 };
    let value = if p.lines.is_empty() { Value::Null } else { let ind = p.lines[0].indent; p.node(ind)? };
    if p.pos < p.lines.len() {
        return Err(format!("line {}: did not find expected key", p.lines[p.pos].no));
    }
    Ok(Parsed { value, duplicates: p.dups })
}

struct P<'a> {
    lines: Vec<Line<'a>>,
    pos: usize,
    dups: Vec<String>,
    /// How deep the node being read is: bounded, the parser recursing on a thread's stack.
    depth: usize,
}

/// The deepest nesting a document may have (each level a frame of the recursive parsers).
const MAX_DEPTH: usize = 100;

/// Where a mapping key ends: the first `:` followed by a space or the line's end, outside quotes.
fn key_split(s: &str) -> Option<(String, &str)> {
    let b = s.as_bytes();
    let (mut i, quote) = (0, b.first().copied().filter(|c| *c == b'"' || *c == b'\''));
    if let Some(q) = quote {
        i = 1;
        while i < b.len() && b[i] != q {
            i += if b[i] == b'\\' && q == b'"' { 2 } else { 1 };
        }
        i += 1;
    }
    while i < b.len() {
        if b[i] == b':' && (i + 1 == b.len() || b[i + 1] == b' ' || b[i + 1] == b'\t') {
            let k = s[..i].trim();
            let key = if quote.is_some() { unquote(k).ok()? } else { k.to_string() };
            return Some((key, s[i + 1..].trim_start()));
        }
        if b[i] == b' ' && b.get(i + 1) == Some(&b'#') {
            return None;
        }
        i += 1;
    }
    None
}

fn strip_comment(s: &str) -> &str {
    let (mut q, b) = (None, s.as_bytes());
    for i in 0..b.len() {
        match (q, b[i]) {
            (None, b'"' | b'\'') if i == 0 || b[i - 1] == b' ' || b[i - 1] == b'[' || b[i - 1] == b'{' || b[i - 1] == b',' => q = Some(b[i]),
            (Some(c), x) if x == c && (c == b'\'' || i == 0 || b[i - 1] != b'\\') => q = None,
            (None, b'#') if i == 0 || b[i - 1] == b' ' => return s[..i].trim_end(),
            _ => {}
        }
    }
    s
}

impl<'a> P<'a> {
    fn node(&mut self, indent: usize) -> Result<Value, String> {
        if self.depth >= MAX_DEPTH {
            return Err(format!("line {}: exceeded max depth of {MAX_DEPTH}", self.lines[self.pos].no));
        }
        self.depth += 1;
        let v = self.node_at(indent);
        self.depth -= 1;
        v
    }

    fn node_at(&mut self, indent: usize) -> Result<Value, String> {
        let l = &self.lines[self.pos];
        if l.text.starts_with('{') || l.text.starts_with('[') {
            // A flow collection, over as many lines as its brackets take.
            let no = l.no;
            let (mut text, mut depth) = (String::new(), 0i32);
            while self.pos < self.lines.len() {
                let t = self.lines[self.pos].text;
                self.pos += 1;
                let mut q = None;
                for c in t.chars() {
                    match (q, c) {
                        (None, '"' | '\'') => q = Some(c),
                        (Some(x), c) if c == x => q = None,
                        (None, '{' | '[') => depth += 1,
                        (None, '}' | ']') => depth -= 1,
                        _ => {}
                    }
                }
                text.push_str(t);
                text.push(' ');
                if depth <= 0 {
                    break;
                }
            }
            return scalar(&text, no);
        }
        if l.text.starts_with("- ") || l.text == "-" {
            self.seq(l.indent)
        } else if key_split(l.text).is_some() {
            self.map(l.indent)
        } else {
            let (no, text) = (l.no, l.text);
            self.pos += 1;
            let _ = indent;
            scalar(strip_comment(text), no)
        }
    }

    fn map(&mut self, indent: usize) -> Result<Value, String> {
        let mut m = Map::new();
        while self.pos < self.lines.len() {
            let l = &self.lines[self.pos];
            if l.indent < indent {
                break;
            }
            if l.indent > indent {
                return Err(format!("line {}: mapping values are not allowed in this context", l.no));
            }
            let (no, text) = (l.no, l.text);
            let Some((key, rest)) = key_split(text) else {
                return Err(format!("line {no}: could not find expected ':'"));
            };
            self.pos += 1;
            let value = self.value_after(rest, indent, no, true)?;
            if m.contains_key(&key) {
                self.dups.push(format!("line {no}: key {} already set in map", Value::String(key.clone())));
            }
            m.insert(key, value);
        }
        Ok(Value::Object(m))
    }

    fn seq(&mut self, indent: usize) -> Result<Value, String> {
        let mut out = Vec::new();
        while self.pos < self.lines.len() {
            let l = &self.lines[self.pos];
            if l.indent < indent || !(l.text.starts_with("- ") || l.text == "-") {
                if l.indent > indent {
                    return Err(format!("line {}: did not find expected '-' indicator", l.no));
                }
                break;
            }
            let (no, text) = (l.no, l.text);
            let rest = text[1..].trim_start();
            let inner = indent + (text.len() - rest.len());
            if rest.is_empty() {
                self.pos += 1;
                out.push(self.value_after("", indent, no, false)?);
            } else if key_split(rest).is_some() || rest.starts_with("- ") {
                // An item that is a mapping (or sequence) starting on the dash's line: read it as
                // though that line began at the column after the dash.
                self.lines[self.pos] = Line { no, indent: inner, text: rest };
                out.push(self.node(inner)?);
            } else {
                self.pos += 1;
                out.push(self.value_after(rest, indent, no, false)?);
            }
        }
        Ok(Value::Array(out))
    }

    /// The value after `key:` or `- `: inline, a block scalar, or the indented block below.
    fn value_after(&mut self, rest: &str, indent: usize, no: usize, in_map: bool) -> Result<Value, String> {
        let rest = strip_comment(rest);
        if rest.starts_with('|') || rest.starts_with('>') {
            return Ok(Value::String(self.block_scalar(rest, indent)));
        }
        if !rest.is_empty() {
            if (rest.starts_with('"') && !rest[1..].contains('"')) || (rest.starts_with('\'') && !rest[1..].contains('\'')) {
                // A quoted scalar over several lines.
                let mut text = rest.to_string();
                while self.pos < self.lines.len() {
                    let l = &self.lines[self.pos];
                    self.pos += 1;
                    text.push(' ');
                    text.push_str(l.text);
                    if l.text.ends_with(rest.chars().next().unwrap_or('"')) {
                        break;
                    }
                }
                return scalar(&text, no);
            }
            return scalar(rest, no);
        }
        match self.lines.get(self.pos) {
            Some(l) if l.indent > indent => {
                let ind = l.indent;
                self.node(ind)
            }
            // A mapping's sequence may sit at the mapping's own indentation.
            Some(l) if in_map && l.indent == indent && (l.text.starts_with("- ") || l.text == "-") => self.seq(indent),
            _ => Ok(Value::Null),
        }
    }

    fn block_scalar(&mut self, header: &str, indent: usize) -> String {
        let folded = header.starts_with('>');
        let chomp = if header.contains('-') { '-' } else if header.contains('+') { '+' } else { ' ' };
        let start = self.pos;
        let mut body: Vec<(usize, usize, &str)> = Vec::new();
        while self.pos < self.lines.len() && self.lines[self.pos].indent > indent {
            let l = &self.lines[self.pos];
            body.push((l.no, l.indent, l.text));
            self.pos += 1;
        }
        if body.is_empty() {
            return String::new();
        }
        let base = body.iter().map(|b| b.1).min().unwrap_or(0);
        let first_no = self.lines.get(start).map_or(0, |l| l.no);
        // Lines the filter dropped (blank ones) come back as empty lines, by line number.
        let mut out_lines: Vec<String> = Vec::new();
        let mut next = first_no;
        for (no, ind, text) in body {
            while next < no {
                out_lines.push(String::new());
                next += 1;
            }
            out_lines.push(format!("{}{}", " ".repeat(ind - base), text));
            next = no + 1;
        }
        let mut s = if folded {
            let mut acc = String::new();
            for (i, l) in out_lines.iter().enumerate() {
                if i > 0 {
                    acc.push(if l.is_empty() || out_lines[i - 1].is_empty() || l.starts_with(' ') { '\n' } else { ' ' });
                }
                acc.push_str(l);
            }
            acc
        } else {
            out_lines.join("\n")
        };
        match chomp {
            '-' => {}
            _ => s.push('\n'),
        }
        s
    }
}

fn unquote(s: &str) -> Result<String, String> {
    if let Some(inner) = s.strip_prefix('\'').and_then(|x| x.strip_suffix('\'')) {
        return Ok(inner.replace("''", "'"));
    }
    if s.starts_with('"') {
        return serde_json::from_str::<String>(s).map_err(|e| e.to_string());
    }
    Ok(s.to_string())
}

fn scalar(s: &str, no: usize) -> Result<Value, String> {
    let s = s.trim();
    if s.starts_with('[') || s.starts_with('{') {
        let mut f = Flow { b: s.as_bytes(), i: 0, no, depth: 0 };
        let v = f.value()?;
        return Ok(v);
    }
    if s.starts_with('"') || s.starts_with('\'') {
        return unquote(s).map(Value::String).map_err(|e| format!("line {no}: {e}"));
    }
    Ok(plain(s))
}

/// A plain scalar's type, as YAML 1.2's core schema (and sigs.k8s.io/yaml) reads it.
fn plain(s: &str) -> Value {
    match s {
        "" | "~" | "null" | "Null" | "NULL" => return Value::Null,
        "true" | "True" | "TRUE" => return Value::Bool(true),
        "false" | "False" | "FALSE" => return Value::Bool(false),
        _ => {}
    }
    let digits = s.strip_prefix(['-', '+']).unwrap_or(s);
    if !digits.is_empty() && digits.bytes().all(|c| c.is_ascii_digit()) {
        if let Ok(n) = s.trim_start_matches('+').parse::<i64>() {
            return Value::Number(n.into());
        }
    }
    if let Some(h) = s.strip_prefix("0x") {
        if let Ok(n) = i64::from_str_radix(h, 16) {
            return Value::Number(n.into());
        }
    }
    let looks_float = digits.bytes().any(|c| c.is_ascii_digit()) && digits.bytes().all(|c| c.is_ascii_digit() || matches!(c, b'.' | b'e' | b'E' | b'-' | b'+'));
    if looks_float {
        if let Some(n) = s.parse::<f64>().ok().and_then(Number::from_f64) {
            return Value::Number(n);
        }
    }
    Value::String(s.to_string())
}

struct Flow<'b> {
    b: &'b [u8],
    i: usize,
    no: usize,
    depth: usize,
}

impl Flow<'_> {
    fn ws(&mut self) {
        while self.i < self.b.len() && matches!(self.b[self.i], b' ' | b'\t') {
            self.i += 1;
        }
    }

    fn value(&mut self) -> Result<Value, String> {
        if self.depth >= MAX_DEPTH {
            return Err(format!("line {}: exceeded max depth of {MAX_DEPTH}", self.no));
        }
        self.depth += 1;
        let v = self.value_at();
        self.depth -= 1;
        v
    }

    fn value_at(&mut self) -> Result<Value, String> {
        self.ws();
        match self.b.get(self.i) {
            Some(b'[') => {
                self.i += 1;
                let mut out = Vec::new();
                loop {
                    self.ws();
                    if self.b.get(self.i) == Some(&b']') {
                        self.i += 1;
                        return Ok(Value::Array(out));
                    }
                    out.push(self.value()?);
                    self.ws();
                    match self.b.get(self.i) {
                        Some(b',') => self.i += 1,
                        Some(b']') => {}
                        _ => return Err(format!("line {}: did not find expected ',' or ']'", self.no)),
                    }
                }
            }
            Some(b'{') => {
                self.i += 1;
                let mut m = Map::new();
                loop {
                    self.ws();
                    if self.b.get(self.i) == Some(&b'}') {
                        self.i += 1;
                        return Ok(Value::Object(m));
                    }
                    let k = match self.value()? {
                        Value::String(s) => s,
                        v => v.to_string(),
                    };
                    self.ws();
                    if self.b.get(self.i) != Some(&b':') {
                        return Err(format!("line {}: did not find expected ':'", self.no));
                    }
                    self.i += 1;
                    let v = self.value()?;
                    m.insert(k, v);
                    self.ws();
                    match self.b.get(self.i) {
                        Some(b',') => self.i += 1,
                        Some(b'}') => {}
                        _ => return Err(format!("line {}: did not find expected ',' or '}}'", self.no)),
                    }
                }
            }
            Some(q @ (b'"' | b'\'')) => {
                let q = *q;
                let start = self.i;
                self.i += 1;
                while self.i < self.b.len() && self.b[self.i] != q {
                    self.i += if self.b[self.i] == b'\\' && q == b'"' { 2 } else { 1 };
                }
                self.i += 1;
                let s = std::str::from_utf8(&self.b[start..self.i.min(self.b.len())]).unwrap_or("");
                unquote(s).map(Value::String)
            }
            _ => {
                let start = self.i;
                while self.i < self.b.len() && !matches!(self.b[self.i], b',' | b']' | b'}') && !(self.b[self.i] == b':' && self.b.get(self.i + 1).map_or(true, |c| *c == b' ')) {
                    self.i += 1;
                }
                Ok(plain(std::str::from_utf8(&self.b[start..self.i]).unwrap_or("").trim()))
            }
        }
    }
}

/// The documents of a multi-document stream (`---` lines between them), each parsed; empty
/// documents are left out.
pub fn parse_all(src: &str) -> Result<Vec<Parsed>, String> {
    let mut out = Vec::new();
    let mut doc = String::new();
    // Each document keeps its lines' numbers: the ones before it are blank in its text.
    let flush = |doc: &mut String, out: &mut Vec<Parsed>| -> Result<(), String> {
        if doc.lines().any(|l| { let t = l.trim(); !t.is_empty() && !t.starts_with('#') }) {
            let p = parse(doc)?;
            if !p.value.is_null() {
                out.push(p);
            }
        }
        *doc = doc.lines().map(|_| "\n").collect();
        Ok(())
    };
    for line in src.lines() {
        if line.trim_end() == "---" || line.starts_with("--- ") {
            flush(&mut doc, &mut out)?;
            doc.push('\n');
            continue;
        }
        doc.push_str(line);
        doc.push('\n');
    }
    flush(&mut doc, &mut out)?;
    Ok(out)
}

/// A value written as YAML, block style, as kubectl writes manifests: what `parse` (and
/// sigs.k8s.io/yaml) reads back as the same value. Strings are plain when nothing could read
/// them as another type (YAML 1.1's yes/no and on/off included), `|` blocks when they are
/// several clean lines, double-quoted (JSON's escapes) otherwise.
pub fn emit(v: &Value) -> String {
    let mut out = String::new();
    match v {
        Value::Object(m) if !m.is_empty() => emit_map(&mut out, m, 0),
        Value::Array(a) if !a.is_empty() => emit_seq(&mut out, a, 0),
        _ => {
            emit_value(&mut out, v, 0);
            out.remove(0);
        }
    }
    out
}

fn emit_map(out: &mut String, m: &Map<String, Value>, indent: usize) {
    for (k, v) in m {
        out.push_str(&" ".repeat(indent));
        out.push_str(&scalar_text(k));
        out.push(':');
        emit_value(out, v, indent);
    }
}

fn emit_seq(out: &mut String, a: &[Value], indent: usize) {
    for v in a {
        out.push_str(&" ".repeat(indent));
        out.push('-');
        match v {
            // A collection in an item starts on the dash's line, the rest under it.
            Value::Object(m) if !m.is_empty() => {
                let mut inner = String::new();
                emit_map(&mut inner, m, indent + 2);
                out.push(' ');
                out.push_str(&inner[indent + 2..]);
            }
            Value::Array(a) if !a.is_empty() => {
                let mut inner = String::new();
                emit_seq(&mut inner, a, indent + 2);
                out.push(' ');
                out.push_str(&inner[indent + 2..]);
            }
            _ => emit_value(out, v, indent),
        }
    }
}

/// What follows `key:` or `-` at `indent`: ` scalar` on the line, or a block below it.
fn emit_value(out: &mut String, v: &Value, indent: usize) {
    match v {
        Value::Object(m) if !m.is_empty() => {
            out.push('\n');
            emit_map(out, m, indent + 2);
        }
        // A mapping's sequence at the mapping's own indentation, as kubectl writes it.
        Value::Array(a) if !a.is_empty() => {
            out.push('\n');
            emit_seq(out, a, indent);
        }
        Value::Object(_) => out.push_str(" {}\n"),
        Value::Array(_) => out.push_str(" []\n"),
        Value::String(s) if block_ok(s) => {
            let body = s.strip_suffix('\n').unwrap_or(s);
            out.push_str(if body.len() == s.len() { " |-\n" } else { " |\n" });
            for l in body.split('\n') {
                if !l.is_empty() {
                    out.push_str(&" ".repeat(indent + 2));
                    out.push_str(l);
                }
                out.push('\n');
            }
        }
        Value::String(s) => {
            out.push(' ');
            out.push_str(&scalar_text(s));
            out.push('\n');
        }
        _ => {
            out.push(' ');
            out.push_str(&v.to_string());
            out.push('\n');
        }
    }
}

/// A string several lines long that a `|` block gives back as it is: one trailing newline at
/// most, no tab, carriage return or trailing space, no line a comment or a document marker
/// would be taken for, the first line not indented (the block's indentation is found from it).
fn block_ok(s: &str) -> bool {
    let body = s.strip_suffix('\n').unwrap_or(s);
    body.contains('\n')
        && !body.ends_with('\n')
        && !body.starts_with([' ', '\n'])
        && !body.chars().any(|c| c.is_control() && c != '\n')
        && body.split('\n').all(|l| {
            let t = l.trim_start();
            l.len() == l.trim_end().len() && !t.starts_with('#') && t != "---" && t != "..." && !t.starts_with("%YAML")
        })
}

/// A key or a one-line string: plain where that reads back as the same string, else quoted.
fn scalar_text(s: &str) -> String {
    if plain_ok(s) {
        s.to_string()
    } else {
        Value::String(s.to_string()).to_string()
    }
}

fn plain_ok(s: &str) -> bool {
    let Some(first) = s.chars().next() else { return false };
    let second = s[first.len_utf8()..].chars().next();
    if s.trim() != s || s.chars().any(|c| c.is_control()) {
        return false;
    }
    if "?:,[]{}#&*!|>'\"%@`~".contains(first) || (matches!(first, '-' | '+' | '.') && second.map_or(true, |c| c == ' ' || c.is_ascii_digit() || c == '.')) {
        return false;
    }
    // What a YAML 1.1 reader may take for a number, a sexagesimal or a date (8080, 0x1f, 1e3,
    // 1:20, 2024-01-01); quantities (500m, 64Mi) and addresses (10.0.0.0/8) stay plain.
    if first.is_ascii_digit() && s.chars().all(|c| c.is_ascii_hexdigit() || matches!(c, '.' | '_' | ':' | '+' | '-' | 'x' | 'X' | 'o' | 'O')) {
        return false;
    }
    if s.contains(": ") || s.contains(" #") || s.ends_with(':') {
        return false;
    }
    // YAML 1.1's booleans, which go-yaml (and so kubectl) still reads as such.
    if matches!(s.to_ascii_lowercase().as_str(), "y" | "yes" | "n" | "no" | "on" | "off" | "true" | "false" | "null" | ".inf" | ".nan") {
        return false;
    }
    plain(s) == Value::String(s.to_string())
}

#[cfg(test)]
mod tests {
    use super::parse;
    use serde_json::json;

    #[test]
    fn manifests() {
        let y = r#"
apiVersion: apps/v1   # a comment
kind: Deployment
metadata:
  name: web
  labels: {app: web, "tier": front}
spec:
  replicas: 3
  selector:
    matchLabels:
      app: web
  template:
    spec:
      containers:
      - name: web
        image: "nginx:1.27"
        args: [--port, "8080"]
        ports:
          - containerPort: 80
            protocol: TCP
        command:
        - sh
        - -c
        - |
          echo one
          echo two
      enabled: true
      ratio: 0.5
      nothing: ~
      quoted: 'it''s'
"#;
        let v = parse(y).unwrap().value;
        assert_eq!(v["metadata"]["labels"], json!({"app": "web", "tier": "front"}));
        assert_eq!(v["spec"]["replicas"], 3);
        let c = &v["spec"]["template"]["spec"]["containers"][0];
        assert_eq!(c["image"], "nginx:1.27");
        assert_eq!(c["args"], json!(["--port", "8080"]));
        assert_eq!(c["ports"][0], json!({"containerPort": 80, "protocol": "TCP"}));
        assert_eq!(c["command"], json!(["sh", "-c", "echo one\necho two\n"]));
        let s = &v["spec"]["template"]["spec"];
        assert_eq!((s["enabled"].clone(), s["ratio"].clone(), s["nothing"].clone(), s["quoted"].clone()), (json!(true), json!(0.5), json!(null), json!("it's")));
        // JSON is YAML too.
        assert_eq!(parse(r#"{"a": [1, {"b": "c"}]}"#).unwrap().value, json!({"a": [1, {"b": "c"}]}));
    }

    #[test]
    fn json_duplicate_keys() {
        assert_eq!(super::json_duplicates(br#"{"a": 1, "spec": {"x": "y,\"z", "x": 2, "l": [{"q": 1}, {"q": 2}]}, "a": 3}"#),
            vec!["duplicate field \"spec.x\"", "duplicate field \"a\""]);
        assert!(super::json_duplicates(br#"{"a": {"b": 1}, "c": {"b": 2}}"#).is_empty());
        let p = super::parse_json(br#"{"a": null, "a": {"b": 1, "\u0062": 2}}"#).unwrap();
        assert_eq!((p.value, p.duplicates), (json!({"a": {"b": 2}}), vec!["duplicate field \"a\"".to_string(), "duplicate field \"a.b\"".to_string()]));
    }

    /// The same value, and the same refusals, as serde_json's own.
    #[test]
    fn json_is_read_as_serde_json_reads_it() {
        let deep = |n: usize| format!("{}{}", "[".repeat(n), "]".repeat(n));
        for t in ["null", "true", "-1", "18446744073709551615", "123456789012345678901234567890", "1.50", "-0", "-0.0", "1e400", "1e-7", "\"a\\n\\u00e9\\ud83d\\ude00\"", "\"\\ud83d\"",
            r#"{"b": [1, {}, [], {"c": null}], "a": {"": ""}}"#, r#"{"a": 1} "#, r#"{"a": 1} x"#, r#"{"a": 1,}"#, r#"{"a" 1}"#, r#"{1: 2}"#, "[1 2]", "", "{", "tru", "\"\t\"", &deep(127), &deep(128)] {
            match (super::parse_json(t.as_bytes()), serde_json::from_str::<serde_json::Value>(t)) {
                (Ok(a), Ok(b)) => assert_eq!((a.value.to_string(), a.duplicates.len()), (b.to_string(), 0), "{t}"),
                (Err(a), Err(b)) => assert_eq!(a.to_string(), b.to_string(), "{t}"),
                (a, b) => panic!("{t}: {:?} against {b:?}", a.map(|p| p.value)),
            }
        }
        assert!(super::parse_json(b"{\"a\": \"\xff\"}").is_err());
    }

    #[test]
    fn deep_nesting_is_refused_not_a_stack_overflow() {
        let flow = format!("{}{}", "[".repeat(5000), "]".repeat(5000));
        assert!(parse(&flow).err().unwrap().contains("max depth"));
        let block: String = (0..300).map(|i| format!("{}k:\n", " ".repeat(i))).collect();
        assert!(parse(&block).err().unwrap().contains("max depth"));
        let ok = format!("{}{}", "[".repeat(50), "]".repeat(50));
        assert!(parse(&ok).is_ok());
    }

    #[test]
    fn duplicates() {
        let p = parse("spec:\n  foo: 1\n  bar: 2\n  foo: 3\nkind: X\nkind: Y\n").unwrap();
        assert_eq!(p.duplicates, vec!["line 4: key \"foo\" already set in map", "line 6: key \"kind\" already set in map"]);
        assert_eq!(p.value["spec"]["foo"], 3);
    }
}
