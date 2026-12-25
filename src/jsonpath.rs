//! The JSON paths of a CRD's columns (`.status.conditions[?(@.type=="Ready")].status`), read and
//! followed as client-go's util/jsonpath does.
use serde_json::{json, Value};

/// A step of a path: from some values to others.
#[derive(Debug, PartialEq)]
pub enum Step {
    Field(Box<str>),
    /// Every entry of a map or a list.
    All,
    /// The value and all that is in it (`..`).
    Deep,
    /// `[from:to:step]`; one index is itself to the next.
    Slice(Option<i64>, Option<i64>, i64),
    Union(Vec<Vec<Step>>),
    /// The entries of a list for which this holds: a path that is there, or a comparison.
    Filter(Vec<Step>, Option<(Box<str>, Vec<Step>)>),
    Const(Value),
}

/// The steps of a path; none when it is not one.
pub fn parse(path: &str) -> Option<Vec<Step>> {
    let ends = |c: char| matches!(c, ' ' | '\t' | '\r' | '\n' | '.' | ',' | '[' | ']' | '$' | '@' | '{' | '}');
    let mut steps = Vec::new();
    let mut p = path;
    // A field's name, up to what ends it unless a backslash is before, and what is left.
    let field = |p: &str| -> (String, usize) {
        let (mut name, mut kept) = (String::new(), false);
        for (i, c) in p.char_indices() {
            if !kept && ends(c) {
                return (name, i);
            }
            kept = !kept && c == '\\';
            if !kept {
                name.push(c);
            }
        }
        (name, p.len())
    };
    while let Some(c) = p.chars().next() {
        if let Some(inside) = p.strip_prefix("[?(") {
            let end = filter_end(inside)?;
            steps.push(filter(&inside[..end])?);
            p = &inside[end + 2..];
        } else if let Some(rest) = p.strip_prefix("..") {
            steps.push(Step::Deep);
            p = rest;
            if p.starts_with(|c: char| c == '_' || c.is_alphanumeric()) {
                let (name, end) = field(p);
                steps.push(Step::Field(name.into()));
                p = &p[end..];
            }
        } else if c == '.' {
            let (name, end) = field(&p[1..]);
            steps.push(if name == "*" { Step::All } else { Step::Field(name.into()) });
            p = &p[1 + end..];
        } else if matches!(c, ' ' | '@' | '$') {
            p = &p[1..];
        } else if c == '[' {
            let end = p.find(']')?;
            let of: Vec<&str> = p[1..end].split(',').collect();
            if let [one] = of[..] {
                steps.extend(index(one)?);
            } else {
                steps.push(Step::Union(of.into_iter().map(|x| index(x.trim_matches(' '))).collect::<Option<_>>()?));
            }
            p = &p[end + 1..];
        } else if matches!(c, '"' | '\'') {
            let (text, end) = quoted(p)?;
            steps.push(Step::Const(json!(text)));
            p = &p[end..];
        } else {
            let end = p.find(|x: char| if c.is_alphabetic() { ends(x) } else { !matches!(x, '.' | '+' | '-' | '0'..='9') }).unwrap_or(p.len());
            // A number or true or false; no other word is one.
            let v: Value = serde_json::from_str(p[..end].trim_start_matches('+')).ok()?;
            steps.push(Step::Const(v));
            p = &p[end..];
        }
    }
    Some(steps)
}

/// Where a filter ends: its `)`, before a `]`, not in quotes.
fn filter_end(p: &str) -> Option<usize> {
    let (mut quote, mut before) = (None, ' ');
    for (i, c) in p.char_indices() {
        match (quote, c) {
            (None, '"' | '\'') => quote = Some(c),
            (Some(q), _) if q == c && before != '\\' => quote = None,
            (None, ')') => return p[i + 1..].starts_with(']').then_some(i),
            _ => {}
        }
        before = c;
    }
    None
}

fn filter(text: &str) -> Option<Step> {
    let sign = |c: char| matches!(c, '!' | '<' | '>' | '=');
    let Some(at) = text.find(sign).filter(|at| *at > 0) else { return Some(Step::Filter(parse(text)?, None)) };
    let len = text[at..].find(|c| !sign(c))?;
    let op = &text[at..at + len];
    Some(Step::Filter(parse(&text[..at])?, Some((op.into(), parse(&text[at + len..])?))))
}

/// A quoted text, and where what follows it begins.
fn quoted(p: &str) -> Option<(String, usize)> {
    let end = p[1..].char_indices().find(|(i, c)| p.starts_with(*c) && !p[..1 + i].ends_with('\\'))?.0 + 1;
    let (mut text, mut kept) = (String::new(), false);
    for c in p[1..end].chars() {
        kept = !kept && c == '\\';
        if !kept {
            text.push(c);
        }
    }
    Some((text, end + 1))
}

/// What is between brackets: a key in quotes, an index or a slice.
fn index(text: &str) -> Option<Vec<Step>> {
    if let Some(key) = text.strip_prefix('\'').and_then(|t| t.strip_suffix('\'')) {
        return parse(&format!(".{key}"));
    }
    if text == "*" {
        return Some(vec![Step::Slice(None, None, 1)]);
    }
    let n = |t: Option<&&str>| match t {
        None | Some(&"") => Some(None),
        Some(t) => t.parse::<i64>().ok().map(Some),
    };
    let parts: Vec<&str> = text.split(':').collect();
    let (from, to, step) = (n(parts.first())?, n(parts.get(1))?, n(parts.get(2))?);
    match parts.len() {
        // The last one (`[-1]`) goes to the end.
        1 => Some(vec![Step::Slice(from, from.map_or(Some(1), |f| Some(f + 1).filter(|t| *t != 0)), 1)]),
        2 | 3 => Some(vec![Step::Slice(from, to, step.unwrap_or(1))]),
        _ => None,
    }
}

/// What a path leads to, in order; none when it cannot be followed: an index in what is no list
/// or beyond its end, a comparison of things that do not compare. What is not there is no error.
pub fn follow<'a>(steps: &'a [Step], from: &'a Value) -> Option<Vec<&'a Value>> {
    let mut at = vec![from];
    for step in steps {
        let mut to: Vec<&'a Value> = Vec::new();
        if let Step::Union(paths) = step {
            for path in paths {
                for v in &at {
                    to.extend(follow(path, v)?);
                }
            }
            at = to;
            continue;
        }
        for v in at {
            match (step, v) {
                (Step::Const(c), _) => to.push(c),
                (Step::Filter(..), Value::Array(list)) => {
                    for x in list {
                        if holds(step, x)? {
                            to.push(x);
                        }
                    }
                }
                (Step::Filter(..), _) => return None,
                (_, Value::Null) => {}
                (Step::Field(name), v) => to.extend(v.get(&**name)),
                (Step::All, v) => to.extend(entries(v)),
                (Step::Deep, v) => deep(v, &mut to),
                (Step::Slice(from, end, by), Value::Array(list)) => to.extend(slice(list, *from, *end, *by)?),
                (Step::Slice(..), _) => return None,
                (Step::Union(_), _) => {}
            }
        }
        at = to;
    }
    Some(at)
}

fn entries(v: &Value) -> Vec<&Value> {
    match v {
        Value::Object(m) => m.values().collect(),
        Value::Array(a) => a.iter().collect(),
        _ => Vec::new(),
    }
}

fn deep<'a>(v: &'a Value, to: &mut Vec<&'a Value>) {
    let inside = entries(v);
    if !inside.is_empty() {
        to.push(v);
        inside.into_iter().for_each(|x| deep(x, to));
    }
}

fn slice(list: &[Value], from: Option<i64>, to: Option<i64>, by: i64) -> Option<impl Iterator<Item = &Value>> {
    let len = list.len() as i64;
    let place = |i: i64| if i < 0 { i + len } else { i };
    let (from, to) = (place(from.unwrap_or(0)), place(to.unwrap_or(len)));
    if from != to && (from < 0 || from >= len || to > len || from > to) || by < 1 {
        return None;
    }
    let part = if from == to { &[] } else { &list[from as usize..to as usize] };
    Some(part.iter().step_by(by as usize))
}

/// Whether a filter keeps this entry.
fn holds(filter: &Step, x: &Value) -> Option<bool> {
    let Step::Filter(left, right) = filter else { return None };
    let left = follow(left, x);
    let Some((op, right)) = right else { return Some(left.is_some_and(|l| !l.is_empty())) };
    let (left, right) = (left?, follow(right, x)?);
    let (a, b) = match (&left[..], &right[..]) {
        ([], _) | (_, []) => return Some(false),
        ([a], [b]) => (*a, *b),
        _ => return None,
    };
    let order = match (a, b) {
        (Value::String(a), Value::String(b)) => a.cmp(b),
        (Value::Number(a), Value::Number(b)) => a.as_f64()?.partial_cmp(&b.as_f64()?)?,
        (Value::Bool(a), Value::Bool(b)) if matches!(&**op, "==" | "!=") => a.cmp(b),
        _ => return None,
    };
    Some(match &**op {
        "==" => order.is_eq(),
        "!=" => order.is_ne(),
        "<" => order.is_lt(),
        "<=" => order.is_le(),
        ">" => order.is_gt(),
        ">=" => order.is_ge(),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_leads_where_client_go_says() {
        let o = json!({"metadata": {"labels": {"a.b/c": "dotted", "x": "1"}}, "spec": {"n": 3, "on": true, "nil": null, "hosts": ["a", "b", "c"], "env": [{"name": "A"}, {"name": "B", "v": 2}]},
            "status": {"conditions": [{"type": "Synced", "status": "False"}, {"type": "Ready", "status": "True", "n": 7}, {"type": "it's )] ok", "status": "Odd"}]}});
        let at = |p: &str| parse(p).map(|s| follow(&s, &o).map(|l| json!(l)));
        for (path, want) in [
            (".spec.n", json!([3])),
            (".spec.nothing.at.all", json!([])),
            (".spec.nil", json!([null])),
            (".spec.nil.more", json!([])),
            (".spec.n.more", json!([])),
            ("$.spec.on", json!([true])),
            (r".metadata.labels.a\.b/c", json!(["dotted"])),
            (r".metadata.labels['a\.b/c']", json!(["dotted"])),
            (r#".status.conditions[?(@.type=="Ready")].status"#, json!(["True"])),
            (r#".status.conditions[?(@.type == "Ready")].status"#, json!(["True"])),
            (".status.conditions[?(@.type=='Synced')].status", json!(["False"])),
            (r#".status.conditions[?(@.type=="it's )] ok")].status"#, json!(["Odd"])),
            (r#".status.conditions[?(@.type=="Gone")].status"#, json!([])),
            (r#".status.conditions[?(@.type!="Ready")].status"#, json!(["False", "Odd"])),
            (".status.conditions[?(@.n>=7)].type", json!(["Ready"])),
            (".status.conditions[?(@.n)].type", json!(["Ready"])),
            (".spec.env[*].name", json!(["A", "B"])),
            (".spec.env.*.name", json!(["A", "B"])),
            (".spec.hosts", json!([["a", "b", "c"]])),
            (".spec.hosts[1]", json!(["b"])),
            (".spec.hosts[-1]", json!(["c"])),
            (".spec.hosts[-2:]", json!(["b", "c"])),
            (".spec.hosts[0:2]", json!(["a", "b"])),
            (".spec.hosts[::2]", json!(["a", "c"])),
            (".spec.hosts[0,2]", json!(["a", "c"])),
            (".spec['n','on']", json!([3, true])),
            ("..name", json!(["A", "B"])),
            (".", json!([])),
        ] {
            assert_eq!(at(path), Some(Some(want)), "{path}");
        }
        // Followed, but not to the end; and no path at all.
        for path in [".spec.hosts[3]", ".spec[0]", ".spec[?(@.a)]", ".status.conditions[?(@.type==1)]"] {
            assert_eq!(at(path), Some(None), "{path}");
        }
        for path in [".spec.hosts[", ".spec.hosts[x]", ".a[?(@.b==1)", ".a[?(@.b==\"c)]", ".a[?(@.b==c)]", ".a#b]c", ".a[?(@.b==)]"] {
            assert_eq!(at(path), None, "{path}");
        }
    }
}
