//! TOML 1.0 to and from the JSON data model, for Kubernetes objects written in TOML (`kib
//! apply`, `kib convert`, the API's `application/toml`, static pods). The reader takes the
//! whole language but for one thing: dates and times are read as strings (JSON has none). It
//! is strict where TOML is (a key or a table defined twice, a value TOML does not have) and
//! says where, by line. TOML has no null: the writer leaves out a field whose value is null,
//! and refuses a null in an array.
use serde_json::{Map, Number, Value};
use std::collections::HashSet;

pub fn parse(src: &str) -> Result<Value, String> {
    let src = src.strip_prefix('\u{feff}').unwrap_or(src);
    let mut p = P { s: src.as_bytes(), src, i: 0, depth: 0 };
    let mut root = Value::Object(Map::new());
    // The table the key/value lines go to, and the tables a header defined (by their place).
    let mut cur: Vec<String> = Vec::new();
    let mut defined: HashSet<String> = HashSet::new();
    loop {
        p.blank_lines();
        let Some(c) = p.peek() else { break };
        if c == b'[' {
            let at = p.i;
            let array = p.s.get(p.i + 1) == Some(&b'[');
            p.i += if array { 2 } else { 1 };
            let path = p.key()?;
            p.ws();
            let close: &[u8] = if array { b"]]" } else { b"]" };
            if !p.s[p.i..].starts_with(close) {
                return Err(p.err(&format!("expected `{}` to close the table header", String::from_utf8_lossy(close))));
            }
            p.i += close.len();
            p.end_of_line()?;
            if array {
                let (parent, last) = path.split_at(path.len() - 1);
                let (t, _) = table(&mut root, parent).map_err(|e| p.err_at(at, &e))?;
                match t.entry(last[0].clone()).or_insert_with(|| Value::Array(Vec::new())) {
                    Value::Array(a) => a.push(Value::Object(Map::new())),
                    _ => return Err(p.err_at(at, &format!("key {:?} is already defined, not as an array of tables", path.join(".")))),
                }
            } else {
                let (_, id) = table(&mut root, &path).map_err(|e| p.err_at(at, &e))?;
                if !defined.insert(id) {
                    return Err(p.err_at(at, &format!("table [{}] is defined twice", path.join("."))));
                }
            }
            cur = path;
        } else {
            let at = p.i;
            let path = p.key()?;
            p.ws();
            if p.peek() != Some(b'=') {
                return Err(p.err("expected `=` after the key"));
            }
            p.i += 1;
            p.ws();
            // The tables its header and its key open are levels too.
            p.depth = cur.len() + path.len() - 1;
            let v = p.value()?;
            p.end_of_line()?;
            let full: Vec<String> = cur.iter().chain(path.iter()).cloned().collect();
            insert(&mut root, &full, v).map_err(|e| p.err_at(at, &e))?;
        }
    }
    Ok(root)
}

/// The table at `path` (made as needed; an array of tables stands for its last table), and
/// where it is, array indexes included, to know a table defined twice.
fn table<'a>(root: &'a mut Value, path: &[String]) -> Result<(&'a mut Map<String, Value>, String), String> {
    let mut id = String::new();
    let mut t = root.as_object_mut().expect("the root is a table");
    for (n, k) in path.iter().enumerate() {
        id.push_str(&format!("{k:?}."));
        let v = t.entry(k.clone()).or_insert_with(|| Value::Object(Map::new()));
        let v = match v {
            Value::Array(a) => {
                id.push_str(&format!("{}.", a.len()));
                match a.last_mut() {
                    Some(last @ Value::Object(_)) => last,
                    _ => return Err(format!("key {:?} is not a table", path[..=n].join("."))),
                }
            }
            v => v,
        };
        t = match v {
            Value::Object(m) => m,
            _ => return Err(format!("key {:?} is already a value, not a table", path[..=n].join("."))),
        };
    }
    Ok((t, id))
}

fn insert(root: &mut Value, path: &[String], v: Value) -> Result<(), String> {
    let (parent, last) = path.split_at(path.len() - 1);
    let (t, _) = table(root, parent)?;
    if t.contains_key(&last[0]) {
        return Err(format!("key {:?} is defined twice", path.join(".")));
    }
    t.insert(last[0].clone(), v);
    Ok(())
}

struct P<'a> {
    s: &'a [u8],
    src: &'a str,
    i: usize,
    depth: usize,
}

/// How deep a value may nest: its table, the parts of its key, arrays and inline tables. Each
/// level is a frame of the recursive reader, or of what goes through the value after it.
const MAX_DEPTH: usize = 100;

impl P<'_> {
    fn peek(&self) -> Option<u8> {
        self.s.get(self.i).copied()
    }

    fn line_of(&self, at: usize) -> usize {
        self.s[..at.min(self.s.len())].iter().filter(|c| **c == b'\n').count() + 1
    }

    fn err(&self, what: &str) -> String {
        self.err_at(self.i, what)
    }

    fn err_at(&self, at: usize, what: &str) -> String {
        format!("line {}: {what}", self.line_of(at))
    }

    /// Spaces and tabs.
    fn ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t')) {
            self.i += 1;
        }
    }

    fn comment(&mut self) {
        if self.peek() == Some(b'#') {
            while !matches!(self.peek(), None | Some(b'\n')) {
                self.i += 1;
            }
        }
    }

    /// Blank lines and comments, before a key or a header.
    fn blank_lines(&mut self) {
        loop {
            self.ws();
            self.comment();
            match self.peek() {
                Some(b'\n') => self.i += 1,
                Some(b'\r') if self.s.get(self.i + 1) == Some(&b'\n') => self.i += 2,
                _ => return,
            }
        }
    }

    /// Blanks, comments and newlines inside an array.
    fn ws_nl(&mut self) {
        loop {
            self.ws();
            self.comment();
            match self.peek() {
                Some(b'\n' | b'\r') => self.i += 1,
                _ => return,
            }
        }
    }

    fn end_of_line(&mut self) -> Result<(), String> {
        self.ws();
        self.comment();
        match self.peek() {
            None | Some(b'\n') => Ok(()),
            Some(b'\r') if self.s.get(self.i + 1) == Some(&b'\n') => Ok(()),
            Some(c) => Err(self.err(&format!("unexpected {:?} after the value", c as char))),
        }
    }

    /// A key, dotted or not: its parts.
    fn key(&mut self) -> Result<Vec<String>, String> {
        let mut parts = Vec::new();
        loop {
            self.ws();
            let part = match self.peek() {
                Some(b'"') => self.basic()?,
                Some(b'\'') => self.literal()?,
                _ => {
                    let start = self.i;
                    while matches!(self.peek(), Some(c) if c.is_ascii_alphanumeric() || c == b'_' || c == b'-') {
                        self.i += 1;
                    }
                    if start == self.i {
                        return Err(self.err("expected a key"));
                    }
                    self.src[start..self.i].to_string()
                }
            };
            parts.push(part);
            if parts.len() > MAX_DEPTH {
                return Err(self.err(&format!("exceeded max depth of {MAX_DEPTH}")));
            }
            self.ws();
            if self.peek() != Some(b'.') {
                return Ok(parts);
            }
            self.i += 1;
        }
    }

    fn value(&mut self) -> Result<Value, String> {
        if self.depth >= MAX_DEPTH {
            return Err(self.err(&format!("exceeded max depth of {MAX_DEPTH}")));
        }
        self.depth += 1;
        let v = self.value_at();
        self.depth -= 1;
        v
    }

    fn value_at(&mut self) -> Result<Value, String> {
        match self.peek() {
            Some(b'"') => self.basic().map(Value::String),
            Some(b'\'') => self.literal().map(Value::String),
            Some(b'[') => {
                self.i += 1;
                let mut out = Vec::new();
                loop {
                    self.ws_nl();
                    if self.peek() == Some(b']') {
                        self.i += 1;
                        return Ok(Value::Array(out));
                    }
                    out.push(self.value()?);
                    self.ws_nl();
                    match self.peek() {
                        Some(b',') => self.i += 1,
                        Some(b']') => {}
                        _ => return Err(self.err("expected `,` or `]` in the array")),
                    }
                }
            }
            Some(b'{') => {
                self.i += 1;
                let mut t = Value::Object(Map::new());
                self.ws();
                if self.peek() == Some(b'}') {
                    self.i += 1;
                    return Ok(t);
                }
                loop {
                    let at = self.i;
                    let path = self.key()?;
                    self.ws();
                    if self.peek() != Some(b'=') {
                        return Err(self.err("expected `=` after the key"));
                    }
                    self.i += 1;
                    self.ws();
                    self.depth += path.len() - 1;
                    let v = self.value()?;
                    self.depth -= path.len() - 1;
                    insert(&mut t, &path, v).map_err(|e| self.err_at(at, &e))?;
                    self.ws();
                    match self.peek() {
                        Some(b',') => {
                            self.i += 1;
                            self.ws();
                        }
                        Some(b'}') => {
                            self.i += 1;
                            return Ok(t);
                        }
                        _ => return Err(self.err("expected `,` or `}` in the inline table")),
                    }
                }
            }
            _ => self.bare(),
        }
    }

    /// A basic string, `"..."` or `"""..."""`.
    fn basic(&mut self) -> Result<String, String> {
        let multi = self.s[self.i..].starts_with(b"\"\"\"");
        let start = self.i;
        self.i += if multi { 3 } else { 1 };
        if multi {
            self.newline_after_quotes();
        }
        let mut out = String::new();
        loop {
            let Some(c) = self.peek() else { return Err(self.err_at(start, "unterminated string")) };
            match c {
                b'"' if !multi => {
                    self.i += 1;
                    return Ok(out);
                }
                b'"' if self.s[self.i..].starts_with(b"\"\"\"") => {
                    // Up to two quotes may end the content just before the closing three.
                    let mut n = 3;
                    while n < 5 && self.s.get(self.i + n) == Some(&b'"') {
                        n += 1;
                    }
                    out.push_str(&"\"".repeat(n - 3));
                    self.i += n;
                    return Ok(out);
                }
                b'\\' => {
                    self.i += 1;
                    let e = self.peek().ok_or_else(|| self.err("unterminated string"))?;
                    self.i += 1;
                    match e {
                        b'b' => out.push('\u{8}'),
                        b't' => out.push('\t'),
                        b'n' => out.push('\n'),
                        b'f' => out.push('\u{c}'),
                        b'r' => out.push('\r'),
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'u' | b'U' => {
                            let n = if e == b'u' { 4 } else { 8 };
                            let hex = self.src.get(self.i..self.i + n).ok_or_else(|| self.err("short unicode escape"))?;
                            let c = u32::from_str_radix(hex, 16).ok().and_then(char::from_u32).ok_or_else(|| self.err(&format!("bad unicode escape \\{}{hex}", e as char)))?;
                            out.push(c);
                            self.i += n;
                        }
                        // A line-ending backslash: the newline and the blanks after it go.
                        b' ' | b'\t' | b'\r' | b'\n' if multi => {
                            self.i -= 1;
                            self.ws();
                            if !matches!(self.peek(), Some(b'\n' | b'\r')) {
                                return Err(self.err("a line-ending backslash must end its line"));
                            }
                            while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
                                self.i += 1;
                            }
                        }
                        _ => return Err(self.err(&format!("unknown escape \\{}", e as char))),
                    }
                }
                b'\n' if !multi => return Err(self.err("newline in a one-line string")),
                _ => {
                    let ch = self.src[self.i..].chars().next().unwrap_or('\0');
                    if ch.is_control() && !matches!(ch, '\t' | '\n' | '\r') {
                        return Err(self.err("control character in a string"));
                    }
                    out.push(ch);
                    self.i += ch.len_utf8();
                }
            }
        }
    }

    /// A literal string, `'...'` or `'''...'''`: no escapes.
    fn literal(&mut self) -> Result<String, String> {
        let multi = self.s[self.i..].starts_with(b"'''");
        let start = self.i;
        self.i += if multi { 3 } else { 1 };
        if multi {
            self.newline_after_quotes();
        }
        let from = self.i;
        loop {
            let Some(c) = self.peek() else { return Err(self.err_at(start, "unterminated string")) };
            if c == b'\'' && (!multi || self.s[self.i..].starts_with(b"'''")) {
                let mut n = if multi { 3 } else { 1 };
                while multi && n < 5 && self.s.get(self.i + n) == Some(&b'\'') {
                    n += 1;
                }
                let end = self.i + n - if multi { 3 } else { 1 };
                self.i += n;
                return Ok(self.src[from..end].to_string());
            }
            if c == b'\n' && !multi {
                return Err(self.err("newline in a one-line string"));
            }
            self.i += 1;
        }
    }

    /// The newline right after a multi-line string's opening quotes is not part of it.
    fn newline_after_quotes(&mut self) {
        if self.s[self.i..].starts_with(b"\r\n") {
            self.i += 2;
        } else if self.peek() == Some(b'\n') {
            self.i += 1;
        }
    }

    /// A boolean, a number, or a date or time (kept as a string).
    fn bare(&mut self) -> Result<Value, String> {
        let start = self.i;
        while matches!(self.peek(), Some(c) if !matches!(c, b' ' | b'\t' | b'\r' | b'\n' | b',' | b']' | b'}' | b'#')) {
            self.i += 1;
        }
        // A date and a time may be parted by a space.
        let date = |t: &str| t.len() == 10 && t.as_bytes()[4] == b'-' && t.as_bytes()[7] == b'-';
        if date(&self.src[start..self.i]) && self.peek() == Some(b' ') && self.s.get(self.i + 1).is_some_and(u8::is_ascii_digit) && self.s.get(self.i + 3) == Some(&b':') {
            self.i += 1;
            while matches!(self.peek(), Some(c) if !matches!(c, b' ' | b'\t' | b'\r' | b'\n' | b',' | b']' | b'}' | b'#')) {
                self.i += 1;
            }
        }
        let t = &self.src[start..self.i];
        if t.is_empty() {
            return Err(self.err_at(start, "expected a value"));
        }
        match t {
            "true" => return Ok(Value::Bool(true)),
            "false" => return Ok(Value::Bool(false)),
            _ => {}
        }
        if t.trim_start_matches(['+', '-']) == "inf" || t.trim_start_matches(['+', '-']) == "nan" {
            return Err(self.err_at(start, &format!("{t} has no JSON form")));
        }
        if let Some(n) = integer(t) {
            return Ok(Value::Number(n));
        }
        if let Some(f) = float(t) {
            return Number::from_f64(f).map(Value::Number).ok_or_else(|| self.err_at(start, &format!("{t} has no JSON form")));
        }
        let b = t.as_bytes();
        let datetime = b.len() >= 8 && b[0].is_ascii_digit() && b[1].is_ascii_digit() && (b.get(4) == Some(&b'-') || b[2] == b':')
            && b.iter().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b':' | b'.' | b'+' | b' '));
        if datetime {
            return Ok(Value::String(t.to_string()));
        }
        Err(self.err_at(start, &format!("invalid value {t:?} (strings are quoted)")))
    }
}

/// Digits with single underscores between them.
fn digits(s: &str, radix: u32) -> Option<String> {
    if s.is_empty() || s.starts_with('_') || s.ends_with('_') || s.contains("__") {
        return None;
    }
    let d: String = s.chars().filter(|c| *c != '_').collect();
    d.chars().all(|c| c.is_digit(radix)).then_some(d)
}

fn integer(t: &str) -> Option<Number> {
    for (prefix, radix) in [("0x", 16), ("0o", 8), ("0b", 2)] {
        if let Some(rest) = t.strip_prefix(prefix) {
            return i64::from_str_radix(&digits(rest, radix)?, radix).ok().map(Number::from);
        }
    }
    let (neg, body) = match t.as_bytes().first() {
        Some(b'-') => (true, &t[1..]),
        Some(b'+') => (false, &t[1..]),
        _ => (false, t),
    };
    let d = digits(body, 10)?;
    if d.len() > 1 && d.starts_with('0') {
        return None;
    }
    if neg {
        format!("-{d}").parse::<i64>().ok().map(Number::from)
    } else {
        d.parse::<i64>().ok().map(Number::from).or_else(|| d.parse::<u64>().ok().map(Number::from))
    }
}

fn float(t: &str) -> Option<f64> {
    let body = t.strip_prefix(['+', '-']).unwrap_or(t);
    let (mant, exp) = match body.find(['e', 'E']) {
        Some(i) => (&body[..i], Some(&body[i + 1..])),
        None => (body, None),
    };
    let (int, frac) = match mant.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (mant, None),
    };
    if frac.is_none() && exp.is_none() {
        return None;
    }
    let int = digits(int, 10)?;
    if int.len() > 1 && int.starts_with('0') {
        return None;
    }
    let mut s = format!("{}{int}", if t.starts_with('-') { "-" } else { "" });
    if let Some(f) = frac {
        s.push('.');
        s.push_str(&digits(f, 10)?);
    }
    if let Some(e) = exp {
        let (sign, d) = match e.as_bytes().first() {
            Some(b'+' | b'-') => (&e[..1], &e[1..]),
            _ => ("", e),
        };
        s.push('e');
        s.push_str(sign);
        s.push_str(&digits(d, 10)?);
    }
    s.parse().ok()
}

/// A table written as TOML: its keys and values first, then its tables (`[a.b]`) and arrays
/// of tables (`[[a.b]]`), as TOML orders them. A null field is left out (TOML has none).
pub fn emit(v: &Value) -> Result<String, String> {
    let Value::Object(m) = v else { return Err("only a table (an object) can be written as TOML".into()) };
    let mut out = String::new();
    emit_table(&mut out, &mut Vec::new(), m)?;
    Ok(out.trim_start_matches('\n').to_string())
}

/// Whether a value is written as a table of its own (or tables, an array's) rather than inline.
fn as_table(v: &Value) -> bool {
    match v {
        Value::Object(m) => !m.is_empty(),
        Value::Array(a) => !a.is_empty() && a.iter().all(Value::is_object),
        _ => false,
    }
}

fn emit_table(out: &mut String, path: &mut Vec<String>, m: &Map<String, Value>) -> Result<(), String> {
    for (k, v) in m {
        if v.is_null() || as_table(v) {
            continue;
        }
        out.push_str(&key_text(k));
        out.push_str(" = ");
        match v {
            Value::String(s) if s.contains('\n') => out.push_str(&multiline(s)),
            _ => out.push_str(&inline(v).map_err(|e| format!("{}: {e}", path.iter().chain([k]).cloned().collect::<Vec<_>>().join(".")))?),
        }
        out.push('\n');
    }
    for (k, v) in m {
        if !as_table(v) {
            continue;
        }
        path.push(key_text(k));
        match v {
            Value::Object(sub) => {
                // A table holding only tables needs no header of its own.
                if sub.values().any(|x| !x.is_null() && !as_table(x)) {
                    out.push_str(&format!("\n[{}]\n", path.join(".")));
                }
                emit_table(out, path, sub)?;
            }
            Value::Array(a) => {
                for item in a {
                    out.push_str(&format!("\n[[{}]]\n", path.join(".")));
                    emit_table(out, path, item.as_object().expect("tables"))?;
                }
            }
            _ => {}
        }
        path.pop();
    }
    Ok(())
}

fn key_text(k: &str) -> String {
    if !k.is_empty() && k.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-') {
        k.to_string()
    } else {
        basic_text(k)
    }
}

fn inline(v: &Value) -> Result<String, String> {
    Ok(match v {
        Value::Null => return Err("TOML has no null".into()),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) if n.is_u64() && n.as_i64().is_none() => return Err(format!("{n} is past TOML's integers")),
        Value::Number(n) => n.to_string(),
        Value::String(s) => basic_text(s),
        Value::Array(a) => format!("[{}]", a.iter().map(inline).collect::<Result<Vec<_>, _>>()?.join(", ")),
        Value::Object(m) if m.is_empty() => "{}".into(),
        Value::Object(m) => {
            let fields: Vec<String> = m.iter().filter(|(_, x)| !x.is_null()).map(|(k, x)| Ok(format!("{} = {}", key_text(k), inline(x)?))).collect::<Result<_, String>>()?;
            format!("{{ {} }}", fields.join(", "))
        }
    })
}

/// A one-line basic string.
fn basic_text(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04X}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// A multi-line basic string, its lines as they are.
fn multiline(s: &str) -> String {
    let mut out = String::from("\"\"\"\n");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' | '\t' => out.push(c),
            '\r' => out.push_str("\\r"),
            c if c.is_control() => out.push_str(&format!("\\u{:04X}", c as u32)),
            c => out.push(c),
        }
    }
    out.push_str("\"\"\"");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_language() {
        let doc = r#"
# a comment
title = "TOML \"x\" \u00e9"   # trailing comment
lit = 'C:\path'
ml = """
one
two \
   three"""
mll = '''
raw \n
'''
n = 1_000
neg = -17
hex = 0xff
f = 6.5e-1
b = true
when = 1979-05-27T07:32:00Z
day = 1979-05-27 07:32:00
arr = [ 1, 2,
  3, # c
]
nested = [[1, 2], ["a"]]
inl = { x = 1, y.z = "q" }
a.b.c = 1
"quoted key" = 2

[srv]
port = 8080

[srv.tls]
on = false

[[items]]
name = "a"

[[items]]
name = "b"
[items.sub]
k = "v"
[[items.list]]
q = 1
"#;
        assert_eq!(parse(doc).unwrap(), json!({
            "title": "TOML \"x\" é", "lit": "C:\\path", "ml": "one\ntwo three", "mll": "raw \\n\n", "n": 1000, "neg": -17, "hex": 255, "f": 0.65, "b": true,
            "when": "1979-05-27T07:32:00Z", "day": "1979-05-27 07:32:00", "arr": [1, 2, 3], "nested": [[1, 2], ["a"]], "inl": {"x": 1, "y": {"z": "q"}},
            "a": {"b": {"c": 1}}, "quoted key": 2, "srv": {"port": 8080, "tls": {"on": false}},
            "items": [{"name": "a"}, {"name": "b", "sub": {"k": "v"}, "list": [{"q": 1}]}]}));
    }

    #[test]
    fn errors_say_where() {
        for (doc, want) in [
            ("a = 1\na = 2", "line 2: key \"a\" is defined twice"),
            ("[t]\nx = 1\n[t]\ny = 2", "line 3: table [t] is defined twice"),
            ("x = 1\ny = bare", "line 2: invalid value \"bare\""),
            ("x = \"open", "line 1: unterminated string"),
            ("x = 1 2", "line 1: unexpected '2'"),
            ("x = nan", "line 1: nan has no JSON form"),
            ("x = 1\n[x.y]", "line 2: key \"x\" is already a value"),
            ("s = \"\\q\"", "line 1: unknown escape \\q"),
            ("v = 012", "line 1: invalid value"),
        ] {
            let e = parse(doc).unwrap_err();
            assert!(e.starts_with(want), "{doc:?}: {e}");
        }
        let deep = format!("x = {}{}", "[".repeat(500), "]".repeat(500));
        assert!(parse(&deep).unwrap_err().contains("max depth"));
        // A dotted key opens a table for each of its parts: in a key, a header, an inline table,
        // and in all of them together.
        let dots = |n: usize| vec!["a"; n].join(".");
        for text in [format!("{} = 1", dots(5000)), format!("[{}]", dots(5000)), format!("[[{}]]", dots(5000)), format!("x = {{{} = 1}}", dots(5000)),
            format!("[{}]\n{} = 1", dots(60), dots(60)), format!("[{}]\nb = {{{} = 1}}", dots(60), dots(60)), format!("{} = {}1{}", dots(60), "[".repeat(60), "]".repeat(60))] {
            assert!(parse(&text).unwrap_err().contains("max depth"), "{}", &text[..40.min(text.len())]);
        }
        assert!(parse(&format!("[{}]\n{} = 1", dots(50), dots(50))).is_ok());
    }

    #[test]
    fn written_and_read_back() {
        let v = json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "labels": {"app.kubernetes.io/name": "x"}},
            "data": {"script": "#!/bin/sh\necho \"hi\" \\ there\n\ttab\n", "one": "a\"b"}, "list": [[{"a": 1}], [2, "x"]], "empty": {}, "none": []});
        let text = emit(&v).unwrap();
        assert!(text.starts_with("apiVersion = \"v1\"\n"), "{text}");
        assert!(text.contains("\n[metadata.labels]\n\"app.kubernetes.io/name\" = \"x\"\n"), "{text}");
        assert_eq!(parse(&text).unwrap(), v, "{text}");
        // Null: left out of a table, refused in an array.
        assert_eq!(parse(&emit(&json!({"a": null, "b": {"c": null, "d": 1}})).unwrap()).unwrap(), json!({"b": {"d": 1}}));
        assert!(emit(&json!({"a": [1, null]})).unwrap_err().contains("no null"));
    }
}
