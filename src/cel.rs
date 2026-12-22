//! CEL, the Common Expression Language, as Kubernetes uses it (admission webhooks'
//! matchConditions, admission policies, CRD validation rules): a parser that reports syntax
//! errors as "compilation failed", and an evaluator over JSON values.
//!
//! Literals (int, uint, double, string, bytes as strings, bool, null), lists and maps; member
//! and index access; `! - * / % + - < <= > >= == != in && || ?:`; has(), size(), int(),
//! string(), double(), type(); string methods (startsWith, endsWith, contains, matches,
//! lowerAscii, upperAscii, trim, split, join); the macros all, exists, exists_one, map and
//! filter.
use serde_json::{Map, Value};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Lit(Value),
    Ident(String),
    Member(Box<Expr>, String),
    Index(Box<Expr>, Box<Expr>),
    Call(Option<Box<Expr>>, String, Vec<Expr>),
    List(Vec<Expr>),
    Map(Vec<(Expr, Expr)>),
    Unary(char, Box<Expr>),
    Binary(String, Box<Expr>, Box<Expr>),
    Cond(Box<Expr>, Box<Expr>, Box<Expr>),
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Num(Value),
    Str(String),
    Ident(String),
    Op(String),
}

fn lex(src: &str) -> Result<Vec<Tok>, String> {
    let b: Vec<char> = src.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        if c.is_ascii_digit() {
            let start = i;
            if c == '0' && b.get(i + 1).map_or(false, |x| *x == 'x' || *x == 'X') {
                i += 2;
                while i < b.len() && b[i].is_ascii_hexdigit() {
                    i += 1;
                }
                let n = i64::from_str_radix(&b[start + 2..i].iter().collect::<String>(), 16).map_err(|e| e.to_string())?;
                out.push(Tok::Num(Value::from(n)));
                if b.get(i) == Some(&'u') { i += 1; }
                continue;
            }
            while i < b.len() && (b[i].is_ascii_digit() || b[i] == '.' || b[i] == 'e' || b[i] == 'E' || ((b[i] == '-' || b[i] == '+') && matches!(b[i - 1], 'e' | 'E'))) {
                // `1.size()` is not a number followed by a method in CEL, but a.0 is never valid either.
                if b[i] == '.' && !b.get(i + 1).map_or(false, |x| x.is_ascii_digit()) {
                    break;
                }
                i += 1;
            }
            let text: String = b[start..i].iter().collect();
            let unsigned = b.get(i) == Some(&'u') || b.get(i) == Some(&'U');
            if unsigned { i += 1; }
            let v = if text.contains(['.', 'e', 'E']) {
                serde_json::Number::from_f64(text.parse::<f64>().map_err(|e| e.to_string())?).map(Value::Number).ok_or("bad number")?
            } else {
                Value::from(text.parse::<i64>().map_err(|e| e.to_string())?)
            };
            out.push(Tok::Num(v));
            continue;
        }
        if c == '"' || c == '\'' || ((c == 'r' || c == 'R' || c == 'b' || c == 'B') && matches!(b.get(i + 1), Some('"') | Some('\''))) {
            let raw = c == 'r' || c == 'R';
            if c != '"' && c != '\'' { i += 1; }
            let q = b[i];
            let triple = b.get(i + 1) == Some(&q) && b.get(i + 2) == Some(&q);
            i += if triple { 3 } else { 1 };
            let mut s = String::new();
            loop {
                let Some(&ch) = b.get(i) else { return Err("unterminated string".into()) };
                if ch == q && (!triple || (b.get(i + 1) == Some(&q) && b.get(i + 2) == Some(&q))) {
                    i += if triple { 3 } else { 1 };
                    break;
                }
                if ch == '\\' && !raw {
                    let e = *b.get(i + 1).ok_or("unterminated string")?;
                    s.push(match e { 'n' => '\n', 't' => '\t', 'r' => '\r', '0' => '\0', x => x });
                    i += 2;
                    continue;
                }
                s.push(ch);
                i += 1;
            }
            out.push(Tok::Str(s));
            continue;
        }
        if c.is_alphabetic() || c == '_' {
            let start = i;
            while i < b.len() && (b[i].is_alphanumeric() || b[i] == '_') {
                i += 1;
            }
            out.push(Tok::Ident(b[start..i].iter().collect()));
            continue;
        }
        let two: String = b[i..(i + 2).min(b.len())].iter().collect();
        if ["&&", "||", "==", "!=", "<=", ">="].contains(&two.as_str()) {
            out.push(Tok::Op(two));
            i += 2;
            continue;
        }
        if "!-*/%+<>?:.,[](){}".contains(c) {
            out.push(Tok::Op(c.to_string()));
            i += 1;
            continue;
        }
        return Err(format!("Syntax error: token recognition error at: '{c}'"));
    }
    Ok(out)
}

struct Parser {
    t: Vec<Tok>,
    i: usize,
    /// How deep the parser recursed: bounded, as is the height of the tree it builds (the
    /// evaluator, the type checker and dropping the tree recurse on a thread's stack).
    rec: usize,
}

/// The deepest an expression's tree may be.
const MAX_DEPTH: usize = 100;
/// The deepest the parser may recurse (parentheses, calls, lists in one another): each level
/// is a dozen frames of the descent.
const MAX_NEST: usize = 32;

/// The height of a tree, without recursing.
fn height(e: &Expr) -> usize {
    let (mut max, mut stack) = (0, vec![(e, 1usize)]);
    while let Some((e, d)) = stack.pop() {
        max = max.max(d);
        match e {
            Expr::Lit(_) | Expr::Ident(_) => {}
            Expr::Member(o, _) | Expr::Unary(_, o) => stack.push((o, d + 1)),
            Expr::Index(a, b) | Expr::Binary(_, a, b) => stack.extend([(&**a, d + 1), (&**b, d + 1)]),
            Expr::Cond(a, b, c) => stack.extend([(&**a, d + 1), (&**b, d + 1), (&**c, d + 1)]),
            Expr::Call(t, _, args) => {
                stack.extend(t.iter().map(|t| (&**t, d + 1)));
                stack.extend(args.iter().map(|a| (a, d + 1)));
            }
            Expr::List(v) => stack.extend(v.iter().map(|a| (a, d + 1))),
            Expr::Map(kv) => stack.extend(kv.iter().flat_map(|(k, v)| [(k, d + 1), (v, d + 1)])),
        }
    }
    max
}

/// A node built, refused when it makes the tree too deep.
fn bounded(e: Expr) -> Result<Expr, String> {
    if height(&e) > MAX_DEPTH {
        return Err(format!("Syntax error: expression nests deeper than {MAX_DEPTH}"));
    }
    Ok(e)
}

impl Parser {
    fn peek_op(&self, op: &str) -> bool {
        matches!(self.t.get(self.i), Some(Tok::Op(o)) if o == op)
    }
    fn eat(&mut self, op: &str) -> Result<(), String> {
        if self.peek_op(op) {
            self.i += 1;
            Ok(())
        } else {
            Err(format!("Syntax error: mismatched input {:?} expecting '{op}'", self.t.get(self.i)))
        }
    }
    fn expr(&mut self) -> Result<Expr, String> {
        if self.rec >= MAX_NEST {
            return Err(format!("Syntax error: expression nests deeper than {MAX_NEST}"));
        }
        self.rec += 1;
        let e = self.cond();
        self.rec -= 1;
        e
    }
    fn cond(&mut self) -> Result<Expr, String> {
        let c = self.or()?;
        if self.peek_op("?") {
            self.i += 1;
            let a = self.or()?;
            self.eat(":")?;
            let b = self.expr()?;
            return bounded(Expr::Cond(Box::new(c), Box::new(a), Box::new(b)));
        }
        Ok(c)
    }
    fn or(&mut self) -> Result<Expr, String> {
        let mut l = self.and()?;
        while self.peek_op("||") {
            self.i += 1;
            l = bounded(Expr::Binary("||".into(), Box::new(l), Box::new(self.and()?)))?;
        }
        Ok(l)
    }
    fn and(&mut self) -> Result<Expr, String> {
        let mut l = self.rel()?;
        while self.peek_op("&&") {
            self.i += 1;
            l = bounded(Expr::Binary("&&".into(), Box::new(l), Box::new(self.rel()?)))?;
        }
        Ok(l)
    }
    fn rel(&mut self) -> Result<Expr, String> {
        let mut l = self.add()?;
        loop {
            let op = match self.t.get(self.i) {
                Some(Tok::Op(o)) if ["<", "<=", ">", ">=", "==", "!="].contains(&o.as_str()) => o.clone(),
                Some(Tok::Ident(o)) if o == "in" => "in".into(),
                _ => return Ok(l),
            };
            self.i += 1;
            l = bounded(Expr::Binary(op, Box::new(l), Box::new(self.add()?)))?;
        }
    }
    fn add(&mut self) -> Result<Expr, String> {
        let mut l = self.mul()?;
        while self.peek_op("+") || self.peek_op("-") {
            let Tok::Op(op) = self.t[self.i].clone() else { unreachable!() };
            self.i += 1;
            l = bounded(Expr::Binary(op, Box::new(l), Box::new(self.mul()?)))?;
        }
        Ok(l)
    }
    fn mul(&mut self) -> Result<Expr, String> {
        let mut l = self.unary()?;
        while self.peek_op("*") || self.peek_op("/") || self.peek_op("%") {
            let Tok::Op(op) = self.t[self.i].clone() else { unreachable!() };
            self.i += 1;
            l = bounded(Expr::Binary(op, Box::new(l), Box::new(self.unary()?)))?;
        }
        Ok(l)
    }
    fn unary(&mut self) -> Result<Expr, String> {
        if self.peek_op("!") || self.peek_op("-") {
            let Tok::Op(op) = self.t[self.i].clone() else { unreachable!() };
            self.i += 1;
            if self.rec >= MAX_DEPTH {
                return Err(format!("Syntax error: expression nests deeper than {MAX_DEPTH}"));
            }
            self.rec += 1;
            let inner = self.unary();
            self.rec -= 1;
            return bounded(Expr::Unary(op.chars().next().unwrap_or('!'), Box::new(inner?)));
        }
        self.member()
    }
    fn args(&mut self, close: &str) -> Result<Vec<Expr>, String> {
        let mut out = Vec::new();
        while !self.peek_op(close) {
            out.push(self.expr()?);
            if !self.peek_op(close) {
                self.eat(",")?;
            }
        }
        self.eat(close)?;
        Ok(out)
    }
    fn member(&mut self) -> Result<Expr, String> {
        let mut e = self.primary()?;
        loop {
            if self.peek_op(".") {
                self.i += 1;
                let Some(Tok::Ident(name)) = self.t.get(self.i).cloned() else { return Err("Syntax error: expected a field name after '.'".into()) };
                self.i += 1;
                if self.peek_op("(") {
                    self.i += 1;
                    let a = self.args(")")?;
                    e = bounded(Expr::Call(Some(Box::new(e)), name, a))?;
                } else {
                    e = bounded(Expr::Member(Box::new(e), name))?;
                }
            } else if self.peek_op("[") {
                self.i += 1;
                let k = self.expr()?;
                self.eat("]")?;
                e = bounded(Expr::Index(Box::new(e), Box::new(k)))?;
            } else if self.peek_op("{") && is_type_name(&e) {
                // A message built field by field (Object{...}, JSONPatch{...}): a map of its fields.
                self.i += 1;
                let mut kv = Vec::new();
                while !self.peek_op("}") {
                    let Some(Tok::Ident(field)) = self.t.get(self.i).cloned() else { return Err("Syntax error: expected a field name".into()) };
                    self.i += 1;
                    self.eat(":")?;
                    kv.push((Expr::Lit(Value::String(field)), self.expr()?));
                    if !self.peek_op("}") {
                        self.eat(",")?;
                    }
                }
                self.eat("}")?;
                e = Expr::Map(kv);
            } else {
                return Ok(e);
            }
        }
    }
    fn primary(&mut self) -> Result<Expr, String> {
        let t = self.t.get(self.i).cloned().ok_or("Syntax error: unexpected end of expression")?;
        self.i += 1;
        Ok(match t {
            Tok::Num(v) => Expr::Lit(v),
            Tok::Str(s) => Expr::Lit(Value::String(s)),
            Tok::Ident(id) => match id.as_str() {
                "true" => Expr::Lit(Value::Bool(true)),
                "false" => Expr::Lit(Value::Bool(false)),
                "null" => Expr::Lit(Value::Null),
                _ if self.peek_op("(") => {
                    self.i += 1;
                    Expr::Call(None, id, self.args(")")?)
                }
                _ => Expr::Ident(id),
            },
            Tok::Op(o) if o == "(" => {
                let e = self.expr()?;
                self.eat(")")?;
                e
            }
            Tok::Op(o) if o == "[" => Expr::List(self.args("]")?),
            Tok::Op(o) if o == "{" => {
                let mut kv = Vec::new();
                while !self.peek_op("}") {
                    let k = self.expr()?;
                    self.eat(":")?;
                    kv.push((k, self.expr()?));
                    if !self.peek_op("}") {
                        self.eat(",")?;
                    }
                }
                self.eat("}")?;
                Expr::Map(kv)
            }
            Tok::Op(o) => return Err(format!("Syntax error: mismatched input '{o}'")),
        })
    }
}

/// A type's name, as in `Object.spec{...}`: names of which the first is capitalised.
fn is_type_name(e: &Expr) -> bool {
    match e {
        Expr::Ident(n) => n.chars().next().map_or(false, char::is_uppercase),
        Expr::Member(o, _) => is_type_name(o),
        _ => false,
    }
}

/// Parses an expression; the error in the API server's words when it does not.
pub fn compile(src: &str) -> Result<Expr, String> {
    let t = lex(src).map_err(|e| format!("compilation failed: ERROR: <input>:1:1: {e}"))?;
    if t.is_empty() {
        return Err("compilation failed: ERROR: <input>:1:1: Syntax error: empty expression".into());
    }
    let mut p = Parser { t, i: 0, rec: 0 };
    let e = p.expr().map_err(|e| format!("compilation failed: ERROR: <input>:1:1: {e}"))?;
    if p.i < p.t.len() {
        return Err(format!("compilation failed: ERROR: <input>:1:1: Syntax error: extraneous input {:?}", p.t[p.i]));
    }
    Ok(e)
}

pub type Vars = HashMap<String, Value>;

fn truthy(v: &Value) -> Result<bool, String> {
    v.as_bool().ok_or_else(|| format!("no such overload: expected bool, got {v}"))
}

fn num(v: &Value) -> Option<f64> {
    v.as_f64()
}

fn int_or_float(a: &Value, b: &Value, i: fn(i64, i64) -> Option<i64>, f: fn(f64, f64) -> f64) -> Result<Value, String> {
    match (a.as_i64(), b.as_i64()) {
        (Some(x), Some(y)) if a.is_i64() && b.is_i64() => i(x, y).map(Value::from).ok_or_else(|| "overflow or division by zero".into()),
        _ => match (num(a), num(b)) {
            (Some(x), Some(y)) => Ok(serde_json::Number::from_f64(f(x, y)).map(Value::Number).unwrap_or(Value::Null)),
            _ => Err(format!("no such overload: {a} and {b}")),
        },
    }
}

fn equal(a: &Value, b: &Value) -> bool {
    match (num(a), num(b)) {
        (Some(x), Some(y)) if a.is_number() && b.is_number() => x == y,
        _ => a == b,
    }
}

thread_local! {
    /// The cost of the evaluation under way (a step per node evaluated), and its limit (0: none).
    static COST: std::cell::Cell<(u64, u64)> = const { std::cell::Cell::new((0, 0)) };
}

/// The message of an evaluation stopped by its cost limit.
pub const COST_EXCEEDED: &str = "operation cancelled: actual cost limit exceeded";

/// `eval` with at most `limit` steps (Err(COST_EXCEEDED) beyond), and the steps it took.
pub fn eval_limited(e: &Expr, vars: &Vars, limit: u64) -> (Result<Value, String>, u64) {
    let before = COST.with(|c| c.replace((0, limit)));
    let out = eval(e, vars);
    let spent = COST.with(|c| c.replace(before)).0;
    (out, spent)
}

pub fn eval(e: &Expr, vars: &Vars) -> Result<Value, String> {
    let over = COST.with(|c| {
        let (n, limit) = c.get();
        c.set((n + 1, limit));
        limit > 0 && n + 1 > limit
    });
    if over {
        return Err(COST_EXCEEDED.into());
    }
    Ok(match e {
        Expr::Lit(v) => v.clone(),
        Expr::Ident(n) => vars.get(n).cloned().ok_or_else(|| format!("undeclared reference to '{n}'"))?,
        Expr::Member(o, f) => {
            let v = eval(o, vars)?;
            match v.get(f) {
                Some(x) => x.clone(),
                None => return Err(format!("no such key: {f}")),
            }
        }
        Expr::Index(o, k) => {
            let (v, k) = (eval(o, vars)?, eval(k, vars)?);
            match (&v, &k) {
                (Value::Array(a), Value::Number(n)) => a.get(n.as_u64().ok_or("bad index")? as usize).cloned().ok_or("index out of range")?,
                (Value::Object(m), Value::String(s)) => m.get(s).cloned().ok_or_else(|| format!("no such key: {s}"))?,
                _ => return Err(format!("no such overload: index {k} of {v}")),
            }
        }
        Expr::List(items) => Value::Array(items.iter().map(|i| eval(i, vars)).collect::<Result<_, _>>()?),
        Expr::Map(kv) => {
            let mut m = Map::new();
            for (k, v) in kv {
                let key = match eval(k, vars)? { Value::String(s) => s, other => other.to_string() };
                m.insert(key, eval(v, vars)?);
            }
            Value::Object(m)
        }
        Expr::Unary('!', x) => Value::Bool(!truthy(&eval(x, vars)?)?),
        Expr::Unary(_, x) => {
            let v = eval(x, vars)?;
            if let Some(i) = v.as_i64().filter(|_| v.is_i64()) { Value::from(-i) } else { num(&v).and_then(|f| serde_json::Number::from_f64(-f)).map(Value::Number).ok_or("no such overload: -")? }
        }
        Expr::Cond(c, a, b) => if truthy(&eval(c, vars)?)? { eval(a, vars)? } else { eval(b, vars)? },
        Expr::Binary(op, a, b) if op == "&&" || op == "||" => {
            // CEL's commutative logic: an error on one side is absorbed when the other decides.
            let (x, y) = (eval(a, vars).and_then(|v| truthy(&v)), eval(b, vars).and_then(|v| truthy(&v)));
            let and = op == "&&";
            match (x, y) {
                (Ok(p), _) if p != and => Value::Bool(p),
                (_, Ok(q)) if q != and => Value::Bool(q),
                (Ok(p), Ok(_)) => Value::Bool(p),
                (Err(e), _) | (_, Err(e)) => return Err(e),
            }
        }
        Expr::Binary(op, a, b) => {
            let (x, y) = (eval(a, vars)?, eval(b, vars)?);
            match op.as_str() {
                "==" => Value::Bool(equal(&x, &y)),
                "!=" => Value::Bool(!equal(&x, &y)),
                "<" | "<=" | ">" | ">=" => {
                    let ord = match (&x, &y) {
                        (Value::String(p), Value::String(q)) => p.cmp(q),
                        _ => num(&x).zip(num(&y)).and_then(|(p, q)| p.partial_cmp(&q)).ok_or_else(|| format!("no such overload: {x} {op} {y}"))?,
                    };
                    Value::Bool(match op.as_str() { "<" => ord.is_lt(), "<=" => ord.is_le(), ">" => ord.is_gt(), _ => ord.is_ge() })
                }
                "in" => Value::Bool(match &y {
                    Value::Array(a) => a.iter().any(|v| equal(v, &x)),
                    Value::Object(m) => x.as_str().map_or(false, |k| m.contains_key(k)),
                    _ => return Err("no such overload: in".into()),
                }),
                "+" => match (&x, &y) {
                    (Value::String(p), Value::String(q)) => Value::String(format!("{p}{q}")),
                    (Value::Array(p), Value::Array(q)) => Value::Array(p.iter().chain(q).cloned().collect()),
                    _ => int_or_float(&x, &y, i64::checked_add, |p, q| p + q)?,
                },
                "-" => int_or_float(&x, &y, i64::checked_sub, |p, q| p - q)?,
                "*" => int_or_float(&x, &y, i64::checked_mul, |p, q| p * q)?,
                "/" => int_or_float(&x, &y, i64::checked_div, |p, q| p / q)?,
                "%" => int_or_float(&x, &y, i64::checked_rem, |p, q| p % q)?,
                _ => return Err(format!("unknown operator {op}")),
            }
        }
        Expr::Call(target, f, args) => call(target.as_deref(), f, args, vars)?,
    })
}

fn call(target: Option<&Expr>, f: &str, args: &[Expr], vars: &Vars) -> Result<Value, String> {
    // has(a.b): whether the field is present, without evaluating it.
    if target.is_none() && f == "has" {
        let [Expr::Member(o, field)] = args else { return Err("has() takes a field selection".into()) };
        return Ok(Value::Bool(eval(o, vars)?.get(field).map_or(false, |v| !v.is_null())));
    }
    // Macros: x.all(v, p), exists, exists_one, map(v, e) / map(v, p, e), filter(v, p).
    if let (Some(t), "all" | "exists" | "exists_one" | "map" | "filter") = (target, f) {
        let Some(Expr::Ident(var)) = args.first() else { return Err(format!("{f}() takes a variable first")) };
        let coll = eval(t, vars)?;
        let items: Vec<Value> = match coll {
            Value::Array(a) => a,
            Value::Object(m) => m.keys().map(|k| Value::String(k.clone())).collect(),
            other => return Err(format!("no such overload: {f} on {other}")),
        };
        let mut scope = vars.clone();
        let mut test = |v: &Value, e: &Expr| -> Result<Value, String> {
            scope.insert(var.clone(), v.clone());
            eval(e, &scope)
        };
        return Ok(match (f, args.len()) {
            ("all", 2) => Value::Bool(items.iter().map(|v| test(v, &args[1]).and_then(|r| truthy(&r))).collect::<Result<Vec<_>, _>>()?.into_iter().all(|b| b)),
            ("exists", 2) => Value::Bool(items.iter().map(|v| test(v, &args[1]).and_then(|r| truthy(&r))).collect::<Result<Vec<_>, _>>()?.into_iter().any(|b| b)),
            ("exists_one", 2) => Value::Bool(items.iter().map(|v| test(v, &args[1]).and_then(|r| truthy(&r))).collect::<Result<Vec<_>, _>>()?.into_iter().filter(|b| *b).count() == 1),
            ("map", 2) => Value::Array(items.iter().map(|v| test(v, &args[1])).collect::<Result<_, _>>()?),
            ("map", 3) => {
                let mut out = Vec::new();
                for v in &items {
                    if truthy(&test(v, &args[1])?)? {
                        out.push(test(v, &args[2])?);
                    }
                }
                Value::Array(out)
            }
            ("filter", 2) => {
                let mut out = Vec::new();
                for v in &items {
                    if truthy(&test(v, &args[1])?)? {
                        out.push(v.clone());
                    }
                }
                Value::Array(out)
            }
            _ => return Err(format!("{f}() takes 2 arguments")),
        });
    }
    let recv = target.map(|t| eval(t, vars)).transpose()?;
    let a: Vec<Value> = args.iter().map(|x| eval(x, vars)).collect::<Result<_, _>>()?;
    let one = recv.as_ref().or(a.first());
    let s0 = |v: Option<&Value>| v.and_then(Value::as_str).map(String::from).ok_or_else(|| format!("no such overload: {f}"));
    // The Kubernetes list library: a list's order, sum, least and greatest element.
    if let (Some(Value::Array(items)), "isSorted" | "sum" | "min" | "max", true) = (&recv, f, a.is_empty()) {
        let cmp = |x: &Value, y: &Value| -> Result<std::cmp::Ordering, String> {
            match (x, y) {
                (Value::String(p), Value::String(q)) => Ok(p.cmp(q)),
                _ => match (num(x), num(y)) {
                    (Some(p), Some(q)) => p.partial_cmp(&q).ok_or_else(|| "no such overload: NaN".into()),
                    _ => Err(format!("no such overload: {f} on {x} and {y}")),
                },
            }
        };
        return match f {
            "isSorted" => {
                for w in items.windows(2) {
                    if cmp(&w[0], &w[1])? == std::cmp::Ordering::Greater {
                        return Ok(Value::Bool(false));
                    }
                }
                Ok(Value::Bool(true))
            }
            "sum" => items.iter().try_fold(Value::from(0), |acc, x| int_or_float(&acc, x, i64::checked_add, |p, q| p + q)),
            _ => {
                let mut best = items.first().cloned().ok_or_else(|| format!("{f}() called on an empty list"))?;
                for x in &items[1..] {
                    let o = cmp(x, &best)?;
                    if (f == "min" && o == std::cmp::Ordering::Less) || (f == "max" && o == std::cmp::Ordering::Greater) {
                        best = x.clone();
                    }
                }
                Ok(best)
            }
        };
    }
    Ok(match f {
        "size" => Value::from(match one.ok_or("size() takes one argument")? {
            Value::String(s) => s.chars().count(),
            Value::Array(x) => x.len(),
            Value::Object(m) => m.len(),
            other => return Err(format!("no such overload: size({other})")),
        } as i64),
        "int" => Value::from(match one.ok_or("int() takes one argument")? {
            Value::String(s) => s.parse::<i64>().map_err(|e| e.to_string())?,
            v => v.as_f64().ok_or("no such overload: int")? as i64,
        }),
        "double" => serde_json::Number::from_f64(match one.ok_or("double() takes one argument")? {
            Value::String(s) => s.parse::<f64>().map_err(|e| e.to_string())?,
            v => v.as_f64().ok_or("no such overload: double")?,
        }).map(Value::Number).unwrap_or(Value::Null),
        "string" => Value::String(match one.ok_or("string() takes one argument")? { Value::String(s) => s.clone(), v => v.to_string() }),
        "type" => Value::String(match one.ok_or("type() takes one argument")? {
            Value::Null => "null_type", Value::Bool(_) => "bool", Value::Number(n) if n.is_f64() => "double", Value::Number(_) => "int",
            Value::String(_) => "string", Value::Array(_) => "list", Value::Object(_) => "map",
        }.into()),
        "startsWith" => Value::Bool(s0(recv.as_ref())?.starts_with(&s0(a.first())?)),
        "endsWith" => Value::Bool(s0(recv.as_ref())?.ends_with(&s0(a.first())?)),
        "contains" => Value::Bool(s0(recv.as_ref())?.contains(&s0(a.first())?)),
        "lowerAscii" => Value::String(s0(recv.as_ref())?.to_ascii_lowercase()),
        "upperAscii" => Value::String(s0(recv.as_ref())?.to_ascii_uppercase()),
        "trim" => Value::String(s0(recv.as_ref())?.trim().to_string()),
        "split" => Value::Array(s0(recv.as_ref())?.split(&s0(a.first())?).map(|x| Value::String(x.into())).collect()),
        "join" => {
            let list = recv.as_ref().and_then(Value::as_array).ok_or("no such overload: join")?;
            let sep = a.first().and_then(Value::as_str).unwrap_or("");
            Value::String(list.iter().map(|v| v.as_str().map(String::from).unwrap_or_else(|| v.to_string())).collect::<Vec<_>>().join(sep))
        }
        "matches" => {
            // RE2's syntax, found anywhere unless anchored. A pattern that is none, or uses what
            // this engine has not (\\p{..} classes), is an error: a policy fails closed, by default.
            // Called as a function too: matches(text, pattern).
            let (text, re) = match &recv {
                Some(_) => (s0(recv.as_ref())?, s0(a.first())?),
                None => (s0(a.first())?, s0(a.get(1))?),
            };
            let re = regex_lite::Regex::new(&re).map_err(|e| format!("error parsing regexp {re:?}: {e}"))?;
            Value::Bool(re.is_match(&text))
        }
        _ => return Err(format!("undeclared reference to '{f}'")),
    })
}

/// Evaluates a compiled expression that must give a bool.
pub fn test(e: &Expr, vars: &Vars) -> Result<bool, String> {
    truthy(&eval(e, vars)?)
}

/// A CEL type, as far as kib's type check knows it: what it cannot tell is dyn.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Ty {
    Int,
    Uint,
    Double,
    Str,
    Bool,
    Bytes,
    Null,
    List,
    Map,
    Dyn,
}

impl Ty {
    fn name(self) -> &'static str {
        match self {
            Ty::Int => "int",
            Ty::Uint => "uint",
            Ty::Double => "double",
            Ty::Str => "string",
            Ty::Bool => "bool",
            Ty::Bytes => "bytes",
            Ty::Null => "null_type",
            Ty::List => "list(dyn)",
            Ty::Map => "map(dyn, dyn)",
            Ty::Dyn => "dyn",
        }
    }
    fn numeric(self) -> bool {
        matches!(self, Ty::Int | Ty::Uint | Ty::Double)
    }
}

/// The type of an expression, its operators checked against their overloads: the first
/// mismatch, as cel-go words it. `field` gives the type of a path of identifiers and fields
/// (`object.spec.replicas`), dyn when unknown.
pub fn check(e: &Expr, field: &dyn Fn(&[String]) -> Result<Ty, String>) -> Result<Ty, String> {
    fn path(e: &Expr) -> Option<Vec<String>> {
        match e {
            Expr::Ident(n) => Some(vec![n.clone()]),
            Expr::Member(b, f) => {
                let mut p = path(b)?;
                p.push(f.clone());
                Some(p)
            }
            _ => None,
        }
    }
    Ok(match e {
        Expr::Lit(v) => match v {
            Value::Null => Ty::Null,
            Value::Bool(_) => Ty::Bool,
            Value::String(_) => Ty::Str,
            Value::Number(n) if n.is_i64() => Ty::Int,
            Value::Number(n) if n.is_u64() => Ty::Uint,
            Value::Number(_) => Ty::Double,
            Value::Array(_) => Ty::List,
            Value::Object(_) => Ty::Map,
        },
        Expr::Ident(_) | Expr::Member(..) => match path(e) {
            Some(p) => {
                if let Expr::Member(b, _) = e {
                    check(b, field)?;
                }
                field(&p)?
            }
            None => {
                if let Expr::Member(b, _) = e {
                    check(b, field)?;
                }
                Ty::Dyn
            }
        },
        Expr::Index(a, b) => {
            check(a, field)?;
            check(b, field)?;
            Ty::Dyn
        }
        Expr::Call(target, name, args) => {
            if let Some(t) = target {
                check(t, field)?;
            }
            for a in args {
                check(a, field)?;
            }
            match name.as_str() {
                "size" | "int" => Ty::Int,
                "string" => Ty::Str,
                "double" => Ty::Double,
                "has" | "startsWith" | "endsWith" | "contains" | "matches" | "exists" | "all" | "exists_one" => Ty::Bool,
                _ => Ty::Dyn,
            }
        }
        Expr::List(items) => {
            for i in items {
                check(i, field)?;
            }
            Ty::List
        }
        Expr::Map(kv) => {
            for (k, v) in kv {
                check(k, field)?;
                check(v, field)?;
            }
            Ty::Map
        }
        Expr::Unary(op, a) => {
            let t = check(a, field)?;
            if *op == '!' { Ty::Bool } else { t }
        }
        Expr::Cond(c, a, b) => {
            check(c, field)?;
            let (ta, tb) = (check(a, field)?, check(b, field)?);
            if ta == tb { ta } else { Ty::Dyn }
        }
        Expr::Binary(op, a, b) => {
            let (ta, tb) = (check(a, field)?, check(b, field)?);
            let dyn_ = ta == Ty::Dyn || tb == Ty::Dyn;
            let no = || Err(format!("found no matching overload for '_{op}_' applied to '({}, {})'", ta.name(), tb.name()));
            match op.as_str() {
                "&&" | "||" => Ty::Bool,
                "==" | "!=" | "in" => Ty::Bool,
                "<" | ">" | "<=" | ">=" => {
                    if !(dyn_ || (ta.numeric() && tb.numeric()) || (ta == tb && matches!(ta, Ty::Str | Ty::Bool | Ty::Bytes))) {
                        return no();
                    }
                    Ty::Bool
                }
                "+" => {
                    if dyn_ {
                        Ty::Dyn
                    } else if ta == tb && matches!(ta, Ty::Int | Ty::Uint | Ty::Double | Ty::Str | Ty::Bytes | Ty::List) {
                        ta
                    } else {
                        return no();
                    }
                }
                "-" | "*" | "/" | "%" => {
                    if dyn_ {
                        Ty::Dyn
                    } else if ta == tb && ta.numeric() {
                        ta
                    } else {
                        return no();
                    }
                }
                _ => Ty::Dyn,
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn type_check_finds_overload_mismatches() {
        let field = |p: &[String]| Ok(if p.join(".") == "object.spec.replicas" { Ty::Int } else { Ty::Dyn });
        let e = compile("object.spec.replicas > '1'").unwrap();
        assert!(check(&e, &field).unwrap_err().contains("found no matching overload for '_>_' applied to '(int, string)'"));
        let e = compile("'wants replicas > 1, got ' + object.spec.replicas").unwrap();
        assert!(check(&e, &field).unwrap_err().contains("'_+_' applied to '(string, int)'"));
        assert_eq!(check(&compile("object.spec.replicas > 1").unwrap(), &field), Ok(Ty::Bool));
        assert_eq!(check(&compile("object.metadata.name == 'x'").unwrap(), &field), Ok(Ty::Bool));
    }

    fn run(src: &str, vars: &Vars) -> Value {
        eval(&compile(src).unwrap(), vars).unwrap()
    }

    #[test]
    fn matches_is_a_regular_expression() {
        let vars = Vars::default();
        for (src, want) in [
            // What a substring or an anchored literal took for something else.
            ("'registry.example.com/app:1.2'.matches('^registry[.]example[.]com/')", true), ("'registryXexample.com/app'.matches('^registry\\\\.example\\\\.com/')", false),
            ("'web-1'.matches('^[a-z]+-[0-9]+$')", true), ("'web-one'.matches('^[a-z]+-[0-9]+$')", false),
            ("'b'.matches('^(a|b)$')", true), ("'^a|b$'.matches('^(a|b)$')", false), ("'dev'.matches('dev|test')", true), ("'prod'.matches('dev|test')", false),
            // Found anywhere, unless anchored; a pattern that is a plain text still is one.
            ("'xaby'.matches('ab')", true), ("'xaby'.matches('^ab')", false), ("'anything'.matches('')", true), ("matches('v12', '^v[0-9]+$')", true),
            ("'app:latest'.matches(':latest$')", true), ("'App'.matches('(?i)^app$')", true),
        ] {
            assert_eq!(run(src, &vars), Value::Bool(want), "{src}");
        }
        for src in ["'a'.matches('(')", "'a'.matches('[')", "'a'.matches('(?=a)')"] {
            assert!(eval(&compile(src).unwrap(), &vars).unwrap_err().contains("error parsing regexp"), "{src}");
        }
    }

    #[test]
    fn deep_expressions_are_refused_not_a_stack_overflow() {
        for src in [vec!["1"; 5000].join(" + "), format!("{}1{}", "(".repeat(2000), ")".repeat(2000)), format!("{}true", "!".repeat(5000)),
            format!("a{}", ".b".repeat(5000)), vec!["true"; 5000].join(" && ")] {
            let e = std::thread::Builder::new().stack_size(if cfg!(debug_assertions) { 4 << 20 } else { 256 << 10 }).spawn(move || compile(&src).err()).unwrap().join().expect("no overflow");
            assert!(e.is_some_and(|e| e.contains("deeper than")));
        }
        // The deepest trees allowed evaluate on such a stack.
        for src in [vec!["1"; 99].join(" + "), format!("{}1{}", "(".repeat(31), ")".repeat(31)), format!("{}true", "!".repeat(98))] {
            let ok = std::thread::Builder::new().stack_size(if cfg!(debug_assertions) { 4 << 20 } else { 256 << 10 }).spawn(move || eval(&compile(&src).unwrap(), &Default::default()).is_ok()).unwrap().join().expect("no overflow");
            assert!(ok);
        }
    }

    #[test]
    fn expressions() {
        let mut v = Vars::new();
        v.insert("object".into(), json!({"metadata": {"name": "skip-me", "labels": {"a": "b"}}, "spec": {"replicas": 3, "containers": [{"name": "c", "image": "nginx:1.27"}]}}));
        assert_eq!(run("object.metadata.name != 'skip-me'", &v), json!(false));
        assert_eq!(run("has(object.spec.replicas) && object.spec.replicas > 2", &v), json!(true));
        assert_eq!(run("!has(object.spec.paused)", &v), json!(true));
        assert_eq!(run("object.spec.containers.all(c, c.image.startsWith('nginx'))", &v), json!(true));
        assert_eq!(run("object.spec.containers.map(c, c.name)", &v), json!(["c"]));
        assert_eq!(run("'a' in object.metadata.labels ? size(object.metadata.labels) : 0", &v), json!(1));
        assert_eq!(run("[1, 2, 3].filter(x, x % 2 == 1).size() == 2", &v), json!(true));
        assert_eq!(run("1 + 2 * 3 - -1", &v), json!(8));
        assert_eq!(run("object.metadata.labels['a'] + '-' + string(object.spec.replicas)", &v), json!("b-3"));
        // A missing field on the side that does not decide is no error.
        assert_eq!(run("true || object.nothing.here", &v), json!(true));
        assert_eq!(run("Object{spec: Object.spec{replicas: 1337}}", &v), json!({"spec": {"replicas": 1337}}));
        assert_eq!(run("[JSONPatch{op: \"add\", path: \"/x\", value: 1}]", &v), json!([{"op": "add", "path": "/x", "value": 1}]));
        assert!(compile("... [] bad expression").unwrap_err().contains("compilation failed"));
        assert!(compile("object.metadata.name ==").unwrap_err().contains("compilation failed"));
        assert!(compile("").is_err());
    }
}

