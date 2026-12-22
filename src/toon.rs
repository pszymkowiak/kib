//! A decoder of TOON (Token-Oriented Object Notation, spec 4.4) into the JSON data model, for
//! kib's configuration. Strict, as the spec's default. It reads what a configuration needs:
//! objects by indentation (2 spaces), primitives, `[]`, inline arrays `key[N]: a,b`, tabular
//! arrays `key[N]{a,b}:` with flat fields, list arrays `key[N]:` of `- ` items (primitives,
//! objects, inline arrays), the comma, tab and pipe delimiters, and full-line `#` comments.
//! Keyed tabular objects (`key[N:]{..}:`) and nested field groups are refused with an error.
//! And an encoder (`emit`) whose output it reads back as the same value: Kubernetes objects in
//! TOON for `kib convert`, `kib apply` and the API's `application/toon`.
use serde_json::{Map, Number, Value};

const INDENT: usize = 2;

/// How deep lines may be indented (each level a frame of the recursive reader).
const MAX_DEPTH: usize = 100;

struct Line {
    no: usize,
    depth: usize,
    text: String,
}

pub fn parse(doc: &str) -> Result<Value, String> {
    let doc = doc.strip_prefix('\u{feff}').unwrap_or(doc);
    let mut lines = Vec::new();
    for (i, raw) in doc.split('\n').enumerate() {
        let raw = raw.strip_suffix('\r').unwrap_or(raw).trim_end_matches([' ', '\t']);
        let lead = raw.len() - raw.trim_start_matches([' ', '\t']).len();
        let (indent, text) = raw.split_at(lead);
        if text.is_empty() {
            continue; // blank lines carry no structure (and none sits inside a header span here)
        }
        if indent.contains('\t') {
            return Err(format!("line {}: tabs in indentation", i + 1));
        }
        if text.starts_with('#') {
            continue;
        }
        if indent.len() % INDENT != 0 {
            return Err(format!("line {}: indentation of {} spaces is not a multiple of {INDENT}", i + 1, indent.len()));
        }
        if indent.len() / INDENT > MAX_DEPTH {
            return Err(format!("line {}: exceeded max depth of {MAX_DEPTH}", i + 1));
        }
        lines.push(Line { no: i + 1, depth: indent.len() / INDENT, text: text.to_string() });
    }
    let mut p = Parser { lines, at: 0 };
    if p.lines.is_empty() {
        return Ok(Value::Object(Map::new()));
    }
    let first = &p.lines[0].text;
    if p.lines.len() == 1 && find_unquoted(first, ':').is_none() && !first.starts_with('[') {
        return primitive(first, p.lines[0].no);
    }
    if first == "[]" {
        return Ok(Value::Array(Vec::new()));
    }
    let v = if first.starts_with('[') {
        let (no, text) = (p.lines[0].no, p.lines[0].text.clone());
        p.at = 1;
        let (_, v) = p.header("", &text, 0, no)?;
        v
    } else {
        Value::Object(p.object(0)?)
    };
    if let Some(l) = p.lines.get(p.at) {
        return Err(format!("line {}: content after the end of the document", l.no));
    }
    Ok(v)
}

struct Parser {
    lines: Vec<Line>,
    at: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Line> {
        self.lines.get(self.at)
    }

    /// The fields of an object whose lines sit at `depth`.
    fn object(&mut self, depth: usize) -> Result<Map<String, Value>, String> {
        let mut out = Map::new();
        while let Some(l) = self.peek() {
            if l.depth < depth {
                break;
            }
            if l.depth > depth {
                return Err(format!("line {}: unexpected indentation", l.no));
            }
            let (no, text) = (l.no, l.text.clone());
            self.at += 1;
            let (k, v) = self.field(&text, depth, no)?;
            if out.insert(k.clone(), v).is_some() {
                return Err(format!("line {no}: duplicate key {k:?}"));
            }
        }
        Ok(out)
    }

    /// One `key: value` or `key[N]...:` line at `depth`, and what it opens below.
    fn field(&mut self, text: &str, depth: usize, no: usize) -> Result<(String, Value), String> {
        let colon = find_unquoted(text, ':').ok_or(format!("line {no}: expected `key: value`"))?;
        if let Some(b) = find_unquoted(text, '[').filter(|b| *b < colon) {
            let key = key_of(&text[..b], no)?;
            return self.header(&key, &text[b..], depth, no);
        }
        let key = key_of(&text[..colon], no)?;
        let rest = text[colon + 1..].trim_matches([' ', '\t']);
        let v = if rest.is_empty() {
            match self.peek() {
                Some(next) if next.depth == depth + 1 => Value::Object(self.object(depth + 1)?),
                Some(next) if next.depth > depth + 1 => return Err(format!("line {}: indented too deep", next.no)),
                _ => Value::Object(Map::new()),
            }
        } else if rest == "[]" {
            Value::Array(Vec::new())
        } else {
            primitive(rest, no)?
        };
        Ok((key, v))
    }

    /// An array header `[N<delim>]{fields}: rest` (after its key), and its items.
    fn header(&mut self, key: &str, h: &str, depth: usize, no: usize) -> Result<(String, Value), String> {
        let close = h.find(']').ok_or(format!("line {no}: unclosed `[`"))?;
        let inside = &h[1..close];
        let (len, delim) = match inside.chars().last() {
            Some('|') => (&inside[..inside.len() - 1], '|'),
            Some('\t') => (&inside[..inside.len() - 1], '\t'),
            _ => (inside, ','),
        };
        if len.ends_with(':') {
            return Err(format!("line {no}: keyed tabular objects are not read by kib"));
        }
        if len.is_empty() || (len.len() > 1 && len.starts_with('0')) || !len.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("line {no}: bad array length {len:?}"));
        }
        let n: usize = len.parse().map_err(|_| format!("line {no}: bad array length {len:?}"))?;
        let after = &h[close + 1..];
        let (fields, after) = if let Some(rest) = after.strip_prefix('{') {
            let end = rest.find('}').ok_or(format!("line {no}: unclosed `{{`"))?;
            let names: Vec<String> = split(&rest[..end], delim).iter().map(|f| key_of(f, no)).collect::<Result<_, _>>()?;
            if names.is_empty() || rest[..end].contains('{') {
                return Err(format!("line {no}: kib reads flat, non-empty field lists only"));
            }
            (Some(names), &rest[end + 1..])
        } else {
            (None, after)
        };
        let rest = after.strip_prefix(':').ok_or(format!("line {no}: expected `:` after the array header"))?.trim_matches([' ', '\t']);
        let items: Vec<Value> = match fields {
            Some(names) => {
                if !rest.is_empty() {
                    return Err(format!("line {no}: nothing may follow a tabular header"));
                }
                let mut rows = Vec::new();
                while let Some(l) = self.peek().filter(|l| l.depth == depth + 1) {
                    let (lno, cells) = (l.no, split(&l.text, delim));
                    if cells.len() != names.len() {
                        return Err(format!("line {lno}: {} cells for {} fields", cells.len(), names.len()));
                    }
                    let mut o = Map::new();
                    for (k, c) in names.iter().zip(cells) {
                        o.insert(k.clone(), cell(&c, lno)?);
                    }
                    rows.push(Value::Object(o));
                    self.at += 1;
                }
                rows
            }
            None if !rest.is_empty() => split(rest, delim).iter().map(|c| cell(c, no)).collect::<Result<_, _>>()?,
            None => self.list(depth + 1)?,
        };
        if items.len() != n {
            return Err(format!("line {no}: {key:?} declares {n} items and has {}", items.len()));
        }
        Ok((key.to_string(), Value::Array(items)))
    }

    /// The `- ` items of a list array at `depth`.
    fn list(&mut self, depth: usize) -> Result<Vec<Value>, String> {
        let mut out = Vec::new();
        while let Some(l) = self.peek().filter(|l| l.depth == depth && (l.text == "-" || l.text.starts_with("- "))) {
            let (no, text) = (l.no, l.text.clone());
            self.at += 1;
            let item = text.strip_prefix('-').unwrap_or("").trim_start_matches(' ');
            if item.is_empty() {
                out.push(Value::Object(Map::new()));
            } else if item == "[]" {
                out.push(Value::Array(Vec::new()));
            } else if item.starts_with('[') {
                out.push(self.header("", item, depth, no)?.1);
            } else if find_unquoted(item, ':').is_some() {
                // An object: its first field on the hyphen line, the others one level deeper.
                let mut o = Map::new();
                let (k, v) = self.field(item, depth + 1, no)?;
                o.insert(k, v);
                if self.peek().map_or(false, |n| n.depth == depth + 1) {
                    for (k, v) in self.object(depth + 1)? {
                        if o.insert(k.clone(), v).is_some() {
                            return Err(format!("line {no}: duplicate key {k:?}"));
                        }
                    }
                }
                out.push(Value::Object(o));
            } else {
                out.push(primitive(item, no)?);
            }
        }
        Ok(out)
    }
}

/// Where `c` first appears outside quotes.
fn find_unquoted(s: &str, c: char) -> Option<usize> {
    let mut quoted = false;
    let mut escaped = false;
    for (i, ch) in s.char_indices() {
        if quoted {
            match ch {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => quoted = false,
                _ => {}
            }
        } else if ch == '"' {
            quoted = true;
        } else if ch == c {
            return Some(i);
        }
    }
    None
}

/// Splits on `d` outside quotes, keeping empty tokens.
fn split(s: &str, d: char) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = s;
    while let Some(i) = find_unquoted(rest, d) {
        out.push(rest[..i].to_string());
        rest = &rest[i + d.len_utf8()..];
    }
    out.push(rest.to_string());
    out
}

fn key_of(raw: &str, no: usize) -> Result<String, String> {
    let k = raw.trim_matches([' ', '\t']);
    if k.starts_with('"') {
        return unquote(k, no);
    }
    Ok(k.to_string())
}

fn cell(raw: &str, no: usize) -> Result<Value, String> {
    let c = raw.trim_matches([' ', '\t']);
    if c.is_empty() {
        return Ok(Value::String(String::new()));
    }
    primitive(c, no)
}

fn unquote(s: &str, no: usize) -> Result<String, String> {
    let inner = s.strip_prefix('"').ok_or(format!("line {no}: expected a quoted string"))?;
    let mut out = String::new();
    let mut chars = inner.chars();
    loop {
        match chars.next() {
            None => return Err(format!("line {no}: unterminated string")),
            Some('"') => {
                if chars.next().is_some() {
                    return Err(format!("line {no}: characters after a closing quote"));
                }
                return Ok(out);
            }
            Some('\\') => match chars.next() {
                Some('\\') => out.push('\\'),
                Some('"') => out.push('"'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('u') => {
                    let hex: String = chars.by_ref().take(4).collect();
                    let code = u32::from_str_radix(&hex, 16).ok().filter(|_| hex.len() == 4).ok_or(format!("line {no}: bad \\u escape"))?;
                    out.push(char::from_u32(code).ok_or(format!("line {no}: \\u{hex} is not a character"))?);
                }
                other => return Err(format!("line {no}: unknown escape \\{}", other.map(String::from).unwrap_or_default())),
            },
            Some(c) => out.push(c),
        }
    }
}

/// `^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$`, the spec's numbers.
fn number(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = usize::from(b.first() == Some(&b'-'));
    let digits = |i: &mut usize| {
        let start = *i;
        while *i < b.len() && b[*i].is_ascii_digit() {
            *i += 1;
        }
        *i - start
    };
    let start = i;
    let n = digits(&mut i);
    if n == 0 || (n > 1 && b[start] == b'0') {
        return false;
    }
    if i < b.len() && b[i] == b'.' {
        i += 1;
        if digits(&mut i) == 0 {
            return false;
        }
    }
    if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
        i += 1;
        if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
            i += 1;
        }
        if digits(&mut i) == 0 {
            return false;
        }
    }
    i == b.len()
}

fn primitive(s: &str, no: usize) -> Result<Value, String> {
    if s.starts_with('"') {
        return unquote(s, no).map(Value::String);
    }
    Ok(match s {
        "true" => Value::Bool(true),
        "false" => Value::Bool(false),
        "null" => Value::Null,
        _ if number(s) => {
            if let Ok(i) = s.parse::<i64>() {
                Value::Number(i.into())
            } else if let Ok(u) = s.parse::<u64>() {
                Value::Number(u.into())
            } else {
                s.parse::<f64>().ok().and_then(Number::from_f64).map_or_else(|| Value::String(s.to_string()), Value::Number)
            }
        }
        _ => Value::String(s.to_string()),
    })
}

/// A value written as TOON, as the spec's encoder writes it (2 spaces, the comma delimiter):
/// objects by indentation, arrays of primitives inline, arrays of objects with the same
/// primitive fields as tables, other arrays as `- ` lists.
pub fn emit(v: &Value) -> String {
    let mut out = String::new();
    match v {
        Value::Object(m) => emit_object(&mut out, m, 0),
        Value::Array(a) => emit_array(&mut out, "", a, 0),
        _ => {
            out.push_str(&text_of(v));
            out.push('\n');
        }
    }
    out
}

fn emit_object(out: &mut String, m: &Map<String, Value>, depth: usize) {
    for (k, v) in m {
        emit_field(out, k, v, depth);
    }
}

fn emit_field(out: &mut String, k: &str, v: &Value, depth: usize) {
    let key = key_text(k);
    match v {
        Value::Array(a) => emit_array(out, &key, a, depth),
        Value::Object(m) => {
            out.push_str(&" ".repeat(depth * INDENT));
            out.push_str(&key);
            out.push_str(":\n");
            emit_object(out, m, depth + 1);
        }
        _ => {
            out.push_str(&" ".repeat(depth * INDENT));
            out.push_str(&key);
            out.push_str(": ");
            out.push_str(&text_of(v));
            out.push('\n');
        }
    }
}

/// `key[N]...` and its items, the header at `depth`.
fn emit_array(out: &mut String, key: &str, a: &[Value], depth: usize) {
    let pad = " ".repeat(depth * INDENT);
    let n = a.len();
    if a.iter().all(|v| !v.is_object() && !v.is_array()) {
        let cells: Vec<String> = a.iter().map(text_of).collect();
        let sep = if cells.is_empty() { "" } else { " " };
        out.push_str(&format!("{pad}{key}[{n}]:{sep}{}\n", cells.join(",")));
        return;
    }
    // A table: objects with the same fields, all primitives, all named without quotes.
    let fields: Option<Vec<&String>> = a.first().and_then(Value::as_object).map(|m| m.keys().collect());
    let tabular = fields.as_ref().is_some_and(|f| !f.is_empty() && f.iter().all(|k| bare_key(k))) && a.iter().all(|v| {
        v.as_object().is_some_and(|m| m.len() == fields.as_ref().map_or(0, Vec::len) && m.iter().zip(fields.iter().flatten()).all(|((k, x), f)| k == *f && !x.is_object() && !x.is_array()))
    });
    if let (true, Some(fields)) = (tabular, fields) {
        let names: Vec<&str> = fields.iter().map(|f| f.as_str()).collect();
        out.push_str(&format!("{pad}{key}[{n}]{{{}}}:\n", names.join(",")));
        for v in a {
            let row: Vec<String> = names.iter().map(|f| text_of(&v[*f])).collect();
            out.push_str(&format!("{pad}  {}\n", row.join(",")));
        }
        return;
    }
    out.push_str(&format!("{pad}{key}[{n}]:\n"));
    let item_pad = " ".repeat((depth + 1) * INDENT);
    for v in a {
        let mut inner = String::new();
        match v {
            // An object's first field on the hyphen line, the others one level deeper.
            Value::Object(m) if !m.is_empty() => {
                emit_object(&mut inner, m, depth + 2);
                // The first field was written two levels in: it moves to the hyphen.
                let first = (depth + 2) * INDENT;
                out.push_str(&format!("{item_pad}- {}", &inner[first..]));
                continue;
            }
            Value::Object(_) => out.push_str(&format!("{item_pad}-\n")),
            Value::Array(a) => {
                emit_array(&mut inner, "", a, depth + 1);
                out.push_str(&format!("{item_pad}- {}", &inner[(depth + 1) * INDENT..]));
            }
            _ => out.push_str(&format!("{item_pad}- {}\n", text_of(v))),
        }
    }
}

fn bare_key(k: &str) -> bool {
    let mut c = k.chars();
    c.next().is_some_and(|f| f.is_ascii_alphabetic() || f == '_') && c.all(|x| x.is_ascii_alphanumeric() || x == '_' || x == '.')
}

fn key_text(k: &str) -> String {
    if bare_key(k) { k.to_string() } else { quoted(k) }
}

/// A primitive as written: a string unquoted only where it reads back as that string.
fn text_of(v: &Value) -> String {
    match v {
        Value::String(s) => {
            let numeric = s.bytes().any(|b| b.is_ascii_digit()) && s.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-'));
            let plain = !s.is_empty() && s.trim_matches([' ', '\t']) == s && !numeric && !matches!(s.as_str(), "true" | "false" | "null")
                && !s.starts_with(['-', '#']) && !s.contains([':', '"', '\\', '[', ']', '{', '}', ',', '|']) && !s.chars().any(char::is_control);
            if plain { s.clone() } else { quoted(s) }
        }
        _ => v.to_string(),
    }
}

/// A quoted string with the spec's escapes (and \u for other control characters).
fn quoted(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A text nesting without end is refused where it passes the bound: read, it would take the
    /// API server's stack, and the server with it.
    #[test]
    fn nesting_is_bounded() {
        let deep = |n: usize| (0..n).map(|i| format!("{}a:\n", "  ".repeat(i))).collect::<String>();
        assert!(parse(&deep(90)).is_ok());
        assert_eq!(parse(&deep(500)).unwrap_err(), "line 102: exceeded max depth of 100");
    }

    #[test]
    fn a_configuration() {
        let doc = "# kib\nlisten: 0.0.0.0:6443\nlog-sync: buffered\nmax-pods: 110\ntls:\n  cert: /etc/kib/server.pem\n  key: \"/etc/kib/key.pem\"\nlabels[2]: type=kwok,zone=a\n\
                   empty:\nnone: []\nlog:\n  level: info\n  color: auto\n  modules[2]{module,level}:\n    store,debug\n    sched,warn\n";
        assert_eq!(parse(doc).unwrap(), json!({"listen": "0.0.0.0:6443", "log-sync": "buffered", "max-pods": 110,
            "tls": {"cert": "/etc/kib/server.pem", "key": "/etc/kib/key.pem"}, "labels": ["type=kwok", "zone=a"], "empty": {}, "none": [],
            "log": {"level": "info", "color": "auto", "modules": [{"module": "store", "level": "debug"}, {"module": "sched", "level": "warn"}]}}));
    }

    #[test]
    fn lists_and_values() {
        let doc = "items[3]:\n  - 1\n  - a: 1\n    b: x\n  - [2]: 3,4\ntags[3|]: a|b|c\nq: \"a,b: \\\"c\\\"\\n\"\nn: 05\nf: 1.5e3\nneg: -x";
        assert_eq!(parse(doc).unwrap(), json!({"items": [1, {"a": 1, "b": "x"}, [3, 4]], "tags": ["a", "b", "c"], "q": "a,b: \"c\"\n",
            "n": "05", "f": 1500.0, "neg": "-x"}));
        assert_eq!(parse("hello").unwrap(), json!("hello"));
        assert_eq!(parse("").unwrap(), json!({}));
    }

    #[test]
    fn strict_errors() {
        for bad in ["a[2]: 1", "a:\n   b: 1", "a: 1\na: 2", "a: \"x", "a: \"\\q\"", "t[1]{x,y}:\n  1", "a:\n\tb: 1", "a[1:]{x}:\n  k: 1"] {
            assert!(parse(bad).is_err(), "{bad:?} should not parse");
        }
    }
}
