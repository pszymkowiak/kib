//! The cost of a CRD validation rule estimated as kube-apiserver estimates it when a CRD is
//! created or updated, so that kib accepts and refuses the same rules.
//!
//! Ported from Kubernetes v1.37 and the cel-go it uses (v0.29):
//! - the sizes a schema allows: k8s.io/apiserver/pkg/cel/common/schemas.go (SchemaDeclType:
//!   maxItems, maxProperties, maxLength times 4, the longest enum value, or what fits in a
//!   3 MiB request given the smallest serialized item) and apiextensions-apiserver's
//!   model.WithTypeAndObjectMeta (metadata.name at most 253 bytes);
//! - sizes looked up by path from `self`, a map's keys of unknown size 0:
//!   apiextensions-apiserver/pkg/apiserver/schema/cel/compilation.go (sizeEstimator);
//! - the cost of each node, comprehension and function: cel-go checker/cost.go, with
//!   has() free (checker.PresenceTestHasCost(false), apiserver/pkg/cel/environment/base.go)
//!   and Kubernetes' own library functions: apiserver/pkg/cel/library/cost.go.
//!
//! WARNING (as upstream says of its own estimator): any change here changes which CRDs are
//! accepted; keep it the same as upstream's.
use crate::cel::Expr;
use serde_json::Value;
use std::collections::HashMap;

/// celconfig.MaxRequestSizeBytes.
pub const MAX_REQUEST: u64 = 3 * 1024 * 1024;
const STRING_TRAVERSAL: f64 = 0.1;
const REGEX_LENGTH: f64 = 0.25;
const ACCU: &str = "@result";

/// A range of sizes or costs, as cel-go's SizeEstimate and CostEstimate: sums and products
/// that stop at the largest u64 instead of overflowing.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Range {
    pub min: u64,
    pub max: u64,
}

impl Range {
    const UNKNOWN: Range = Range { min: 0, max: u64::MAX };
    fn fixed(n: u64) -> Range {
        Range { min: n, max: n }
    }
    fn add(self, o: Range) -> Range {
        Range { min: self.min.saturating_add(o.min), max: self.max.saturating_add(o.max) }
    }
    fn mul(self, o: Range) -> Range {
        Range { min: self.min.saturating_mul(o.min), max: self.max.saturating_mul(o.max) }
    }
    fn factor(self, f: f64) -> Range {
        Range { min: by_factor(self.min, f), max: by_factor(self.max, f) }
    }
    fn union(self, o: Range) -> Range {
        Range { min: self.min.min(o.min), max: self.max.max(o.max) }
    }
}

/// cel-go's multiplyByCostFactor: the product rounded up.
fn by_factor(x: u64, f: f64) -> u64 {
    let xf = x as f64;
    if xf > 0.0 && f > 0.0 && xf > u64::MAX as f64 / f {
        return u64::MAX;
    }
    let c = (xf * f).ceil();
    if c >= 18446744073709551616.0 { u64::MAX } else { c as u64 }
}

fn num(v: &Value) -> Option<i64> {
    v.as_i64().or_else(|| v.as_f64().map(|f| f as i64))
}

/// A node of the schema as CEL declares it (apiservercel.DeclType): a schema node (and whether
/// it is a resource's root, which always has kind, apiVersion and metadata.name), or a field
/// that only exists in CEL's view.
#[derive(Debug, Clone, Copy)]
pub enum Node<'a> {
    Sch(&'a Value, bool),
    /// A string of at most this many bytes: kind, apiVersion, metadata.name, generateName.
    Str(u64),
    /// The metadata of a resource as CEL sees it: name and generateName.
    Meta(u64, u64),
    /// A map's key (apiservercel.StringType, of no estimated size).
    Key,
}

fn int_or_string(s: &Value) -> bool {
    s["x-kubernetes-int-or-string"] == true
}

fn embedded(s: &Value) -> bool {
    s["x-kubernetes-embedded-resource"] == true
}

/// Whether CEL declares the schema at all (SchemaDeclType returns non-nil).
fn declared(s: &Value) -> bool {
    if int_or_string(s) {
        return true;
    }
    match s["type"].as_str().unwrap_or("") {
        "array" => s["items"].is_object() && declared(&s["items"]),
        "object" => !s["additionalProperties"].is_object() || declared(&s["additionalProperties"]),
        "string" | "boolean" | "number" | "integer" => true,
        _ => false,
    }
}

fn is_map(s: &Value) -> bool {
    s["type"] == "object" && s["additionalProperties"].is_object()
}

/// Whether a resource root keeps its own kind, apiVersion and metadata (model.WithTypeAndObjectMeta).
fn has_type_and_meta(s: &Value) -> bool {
    let p = &s["properties"];
    p.is_object()
        && p["kind"]["type"] == "string"
        && p["apiVersion"]["type"] == "string"
        && p["metadata"]["type"] == "object"
        && p["metadata"]["properties"].is_object()
        && p["metadata"]["properties"]["name"]["type"] == "string"
        && p["metadata"]["properties"]["generateName"]["type"] == "string"
}

/// DNS1123SubdomainMaxLength, or the schema's own maxLength when shorter (cappedLengthStringType),
/// as a string with maxLength: times 4 bytes.
fn capped(existing: &Value, cap: i64) -> u64 {
    let l = num(&existing["maxLength"]).filter(|l| *l < cap).unwrap_or(cap);
    (l.max(0) as u64).saturating_mul(4)
}

impl<'a> Node<'a> {
    /// The node a rule's `self` is: a resource root when the CRD's root or an embedded resource.
    pub fn of(s: &'a Value, root: bool) -> Node<'a> {
        Node::Sch(s, root || embedded(s))
    }

    /// The fields of an object, as CEL declares them, with a root's kind, apiVersion and metadata.
    fn field(self, name: &str) -> Option<Node<'a>> {
        match self {
            Node::Sch(s, root) => {
                if int_or_string(s) || s["type"] != "object" || is_map(s) {
                    return None;
                }
                if root && !has_type_and_meta(s) {
                    match name {
                        "kind" | "apiVersion" => return Some(Node::Str(MAX_REQUEST - 2)),
                        "metadata" => {
                            let mp = &s["properties"]["metadata"]["properties"];
                            return Some(Node::Meta(capped(&mp["name"], 253), capped(&mp["generateName"], 252)));
                        }
                        _ => {}
                    }
                }
                let p = &s["properties"][name];
                (p.is_object() && declared(p)).then(|| Node::Sch(p, embedded(p)))
            }
            Node::Meta(n, g) => match name {
                "name" => Some(Node::Str(n)),
                "generateName" => Some(Node::Str(g)),
                _ => None,
            },
            _ => None,
        }
    }

    /// A list's items or a map's values.
    fn elem(self) -> Option<Node<'a>> {
        let Node::Sch(s, _) = self else { return None };
        if int_or_string(s) {
            return None;
        }
        let e = match s["type"].as_str() {
            Some("array") => &s["items"],
            Some("object") if is_map(s) => &s["additionalProperties"],
            _ => return None,
        };
        (e.is_object() && declared(e)).then(|| Node::Sch(e, embedded(e)))
    }

    fn key(self) -> Option<Node<'a>> {
        match self {
            Node::Sch(s, _) if !int_or_string(s) && is_map(s) => Some(Node::Key),
            _ => None,
        }
    }

    /// The smallest a value of the node is serialized (DeclType.MinSerializedSize).
    pub fn min_size(self) -> u64 {
        let Node::Sch(s, _) = self else { return 2 };
        if int_or_string(s) {
            return 1;
        }
        match s["type"].as_str().unwrap_or("") {
            "array" => 2,
            "object" if is_map(s) => 2,
            "object" => {
                let required: Vec<&str> = s["required"].as_array().into_iter().flatten().filter_map(|r| r.as_str()).collect();
                let mut names: Vec<&str> = s["properties"].as_object().into_iter().flatten().map(|(k, _)| k.as_str()).collect();
                if matches!(self, Node::Sch(_, true)) && !has_type_and_meta(s) {
                    for k in ["kind", "apiVersion", "metadata"] {
                        if !names.contains(&k) {
                            names.push(k);
                        }
                    }
                }
                let mut size = 2u64;
                for name in names {
                    if !required.contains(&name) {
                        continue;
                    }
                    let Some(f) = self.field(name) else { continue };
                    if let Node::Sch(p, _) = f {
                        if p.get("default").is_some() {
                            continue;
                        }
                    }
                    size = size.saturating_add(name.len() as u64 + f.min_size() + 4);
                }
                size
            }
            "string" => match s["format"].as_str().unwrap_or("") {
                "duration" => 3,
                "date" => 12,
                "date-time" => 21,
                _ => 2,
            },
            "boolean" => 4,
            _ => 1,
        }
    }

    /// The most elements a value of the node holds (DeclType.MaxElements): items, properties,
    /// or bytes of a string.
    pub fn max_elements(self) -> u64 {
        let s = match self {
            Node::Sch(s, _) => s,
            Node::Str(n) => return n,
            Node::Meta(..) | Node::Key => return 0,
        };
        let max_length = num(&s["maxLength"]).map(|l| l.max(0) as u64);
        if int_or_string(s) {
            return max_length.map_or(MAX_REQUEST - 2, |l| l.saturating_mul(4));
        }
        match s["type"].as_str().unwrap_or("") {
            "array" => match num(&s["maxItems"]) {
                Some(n) => n.max(0) as u64,
                None => (MAX_REQUEST - 2) / (self.elem().map_or(0, |e| e.min_size()) + 1),
            },
            "object" if is_map(s) => match num(&s["maxProperties"]) {
                Some(n) => n.max(0) as u64,
                None => (MAX_REQUEST - 2) / (self.elem().map_or(0, |e| e.min_size()) + 6),
            },
            "string" => match s["format"].as_str().unwrap_or("") {
                "byte" => max_length.unwrap_or(MAX_REQUEST - 2),
                "duration" | "date-time" => 32,
                "date" => 12,
                _ => match (max_length, s["enum"].as_array()) {
                    (Some(l), _) => l.saturating_mul(4),
                    (None, Some(e)) if !e.is_empty() => e.iter().filter_map(|v| v.as_str()).map(|v| v.len() as u64).max().unwrap_or(0),
                    _ => MAX_REQUEST - 2,
                },
            },
            _ => 0,
        }
    }

    fn ty(self) -> T<'a> {
        match self {
            Node::Str(_) | Node::Key => T::Str,
            Node::Meta(..) => T::Obj(Some(self)),
            Node::Sch(s, _) => {
                if int_or_string(s) {
                    return T::Dyn;
                }
                match s["type"].as_str().unwrap_or("") {
                    "array" => T::List(Box::new(self.elem().map_or(T::Dyn, Node::ty))),
                    "object" if is_map(s) => T::Map(Box::new(T::Str), Box::new(self.elem().map_or(T::Dyn, Node::ty))),
                    "object" => T::Obj(Some(self)),
                    "string" => match s["format"].as_str().unwrap_or("") {
                        "byte" => T::Bytes,
                        "duration" => T::Dur,
                        "date" | "date-time" => T::Time,
                        _ => T::Str,
                    },
                    "boolean" => T::Bool,
                    "number" => T::Double,
                    "integer" => T::Int,
                    _ => T::Dyn,
                }
            }
        }
    }
}

/// The type the checker gives an expression, as far as cost estimation needs it.
#[derive(Debug, Clone)]
enum T<'a> {
    Bool,
    Int,
    Uint,
    Double,
    Str,
    Bytes,
    Null,
    Dur,
    Time,
    List(Box<T<'a>>),
    Map(Box<T<'a>>, Box<T<'a>>),
    /// An object of the schema (its node, when known) or a library type (a quantity, a URL).
    Obj(Option<Node<'a>>),
    Type,
    Dyn,
}

impl T<'_> {
    /// Of a constant size (cel-go's isScalar).
    fn scalar(&self) -> bool {
        matches!(self, T::Bool | T::Int | T::Uint | T::Double | T::Dur | T::Time)
    }
    fn dyn_(&self) -> bool {
        matches!(self, T::Dyn)
    }
    fn is_str(&self) -> bool {
        matches!(self, T::Str | T::Dyn)
    }
    fn is_bytes(&self) -> bool {
        matches!(self, T::Bytes | T::Dyn)
    }
    fn is_list(&self) -> bool {
        matches!(self, T::List(_) | T::Dyn)
    }
    fn is_map(&self) -> bool {
        matches!(self, T::Map(..) | T::Dyn)
    }
}

/// The sizes of a list's or map's entries, when known from literals.
#[derive(Debug, Clone, Copy)]
struct Entry {
    list: bool,
    key: Range,
    val: Range,
}

fn entry_union(a: Option<Entry>, b: Option<Entry>) -> Option<Entry> {
    let (a, b) = (a?, b?);
    Some(Entry { list: a.list, key: a.key.union(b.key), val: a.val.union(b.val) })
}

#[derive(Debug, Clone)]
struct Local<'a> {
    path: Vec<String>,
    size: Option<Range>,
    entry: Option<Entry>,
    ty: T<'a>,
}

/// What the estimate knows of an expression once costed: its cost, its field path from `self`
/// (empty when none), its size, its entries' sizes and its type.
#[derive(Debug, Clone)]
struct Info<'a> {
    cost: Range,
    path: Vec<String>,
    size: Option<Range>,
    entry: Option<Entry>,
    ty: T<'a>,
}

impl Info<'_> {
    fn size_or_unknown(&self) -> Range {
        self.size.unwrap_or(Range::UNKNOWN)
    }
}

struct Est<'a> {
    root: Node<'a>,
    vars: HashMap<String, Vec<Local<'a>>>,
}

/// The most a rule may cost (cel.EstimateCost's Max) with `self` (and `oldSelf`) the node.
pub fn max_cost(e: &Expr, root: Node) -> u64 {
    let mut est = Est { root, vars: HashMap::new() };
    est.cost(e).cost.max
}

impl<'a> Est<'a> {
    /// The size a path from `self` has (sizeEstimator.EstimateSize: the path's first element,
    /// whatever it is, stands for `self`).
    fn path_size(&self, path: &[String]) -> Option<Range> {
        if path.is_empty() {
            return None;
        }
        let mut cur = self.root;
        for p in &path[1..] {
            cur = match p.as_str() {
                "@items" | "@values" => cur.elem()?,
                "@keys" => cur.key()?,
                f => cur.field(f)?,
            };
        }
        Some(Range { min: 0, max: cur.max_elements() })
    }

    /// cel-go's computeSize: a size set by a call or comprehension, a literal's, the path's,
    /// a scalar type's, or a variable's.
    fn size(&self, set: Option<Range>, lit: Option<Range>, path: &[String], ty: &T, local: Option<Range>) -> Option<Range> {
        set.or(lit).or_else(|| self.path_size(path)).or_else(|| ty.scalar().then(|| Range::fixed(1))).or(local)
    }

    fn info(&self, cost: Range, path: Vec<String>, set: Option<Range>, entry: Option<Entry>, ty: T<'a>) -> Info<'a> {
        let size = self.size(set, None, &path, &ty, None);
        Info { cost, path, size, entry, ty }
    }

    fn push(&mut self, name: &str, l: Local<'a>) {
        self.vars.entry(name.to_string()).or_default().push(l);
    }

    fn pop(&mut self, name: &str) {
        if let Some(v) = self.vars.get_mut(name) {
            v.pop();
        }
    }

    fn cost(&mut self, e: &Expr) -> Info<'a> {
        match e {
            Expr::Lit(v) => {
                let (ty, n) = match v {
                    Value::String(s) => (T::Str, s.chars().count() as u64),
                    Value::Bool(_) => (T::Bool, 1),
                    Value::Null => (T::Null, 1),
                    Value::Number(n) if n.is_i64() => (T::Int, 1),
                    Value::Number(n) if n.is_u64() => (T::Uint, 1),
                    Value::Number(_) => (T::Double, 1),
                    _ => (T::Dyn, 1),
                };
                Info { cost: Range::fixed(0), path: vec![], size: Some(Range::fixed(n)), entry: None, ty }
            }
            Expr::Ident(n) => {
                if let Some(l) = self.vars.get(n).and_then(|v| v.last()).cloned() {
                    let size = self.size(None, None, &l.path, &l.ty, l.size);
                    return Info { cost: Range::fixed(1), path: l.path, size, entry: l.entry, ty: l.ty };
                }
                let ty = if n == "self" || n == "oldSelf" { self.root.ty() } else { T::Dyn };
                self.info(Range::fixed(1), vec![n.clone()], None, None, ty)
            }
            Expr::Member(b, f) => {
                let b = self.cost(b);
                let mut cost = b.cost;
                if matches!(b.ty, T::Map(..) | T::Obj(_)) {
                    cost = cost.add(Range::fixed(1));
                }
                let ty = match &b.ty {
                    T::Obj(Some(n)) => n.field(f).map_or(T::Dyn, Node::ty),
                    T::Map(_, v) => (**v).clone(),
                    _ => T::Dyn,
                };
                let mut path = b.path;
                path.push(f.clone());
                self.info(cost, path, None, None, ty)
            }
            Expr::Call(None, f, args) if f == "has" && args.len() == 1 => {
                // A presence test: free, but for its operand.
                let cost = match &args[0] {
                    Expr::Member(b, _) => self.cost(b).cost,
                    a => self.cost(a).cost,
                };
                self.info(cost, vec![], None, None, T::Bool)
            }
            Expr::Call(None, f, args) if f == "dyn" && args.len() == 1 => {
                let a = self.cost(&args[0]);
                Info { cost: Range::fixed(1).add(a.cost), path: vec![], size: a.size, entry: a.entry, ty: T::Dyn }
            }
            Expr::Call(Some(t), f, args) if f == "bind" && args.len() == 3 && matches!(&**t, Expr::Ident(c) if c == "cel") => {
                let Expr::Ident(var) = &args[0] else { return self.call(e, None, f, &[]) };
                let init = self.cost(&args[1]);
                self.push(var, Local { path: init.path.clone(), size: init.size, entry: init.entry, ty: init.ty.clone() });
                let body = self.cost(&args[2]);
                self.pop(var);
                // The empty list of the comprehension a bind is.
                let cost = Range::fixed(10).add(init.cost).add(body.cost);
                Info { cost, path: vec![], size: body.size, entry: body.entry, ty: body.ty }
            }
            Expr::Call(Some(t), f, args) if matches!(f.as_str(), "all" | "exists" | "exists_one" | "map" | "filter") && args.len() >= 2 && matches!(args[0], Expr::Ident(_)) => {
                self.comprehension(t, f, args)
            }
            Expr::Call(t, f, args) => self.call(e, t.as_deref(), f, args),
            Expr::List(items) => {
                let mut cost = Range::fixed(10);
                let mut val = Range { min: if items.is_empty() { 0 } else { u64::MAX }, max: 0 };
                let mut ty = None;
                for i in items {
                    let x = self.cost(i);
                    cost = cost.add(x.cost);
                    val = val.union(x.size_or_unknown());
                    ty.get_or_insert(x.ty);
                }
                let entry = Some(Entry { list: true, key: Range::fixed(1), val });
                Info { cost, path: vec![], size: Some(Range::fixed(items.len() as u64)), entry, ty: T::List(Box::new(ty.unwrap_or(T::Dyn))) }
            }
            Expr::Map(kv) => {
                let mut cost = Range::fixed(30);
                let empty = if kv.is_empty() { 0 } else { u64::MAX };
                let (mut key, mut val) = (Range { min: empty, max: 0 }, Range { min: empty, max: 0 });
                let mut ty = None;
                for (k, v) in kv {
                    let (k, v) = (self.cost(k), self.cost(v));
                    cost = cost.add(k.cost).add(v.cost);
                    key = key.union(k.size_or_unknown());
                    val = val.union(v.size_or_unknown());
                    ty.get_or_insert((k.ty, v.ty));
                }
                let (kt, vt) = ty.unwrap_or((T::Dyn, T::Dyn));
                let entry = Some(Entry { list: false, key, val });
                Info { cost, path: vec![], size: Some(Range::fixed(kv.len() as u64)), entry, ty: T::Map(Box::new(kt), Box::new(vt)) }
            }
            // A negative number is a literal to CEL's parser.
            Expr::Unary('-', a) if matches!(&**a, Expr::Lit(Value::Number(_))) => self.cost(a),
            Expr::Unary(op, a) => {
                let a = self.cost(a);
                let ty = if *op == '!' { T::Bool } else { a.ty.clone() };
                self.info(Range::fixed(1).add(a.cost), vec![], None, None, ty)
            }
            Expr::Cond(c, a, b) => {
                let (c, a, b) = (self.cost(c), self.cost(a), self.cost(b));
                let size = a.size_or_unknown().union(b.size_or_unknown());
                let entry = entry_union(a.entry, b.entry);
                let ty = if std::mem::discriminant(&a.ty) == std::mem::discriminant(&b.ty) { a.ty.clone() } else { T::Dyn };
                let cost = c.cost.add(a.cost.union(b.cost));
                self.info(cost, vec![], Some(size), entry, ty)
            }
            Expr::Index(a, b) => {
                let (a, b) = (self.cost(a), self.cost(b));
                let cost = Range::fixed(1).add(a.cost).add(b.cost);
                let ty = match &a.ty {
                    T::List(e) => (**e).clone(),
                    T::Map(_, v) => (**v).clone(),
                    _ => T::Dyn,
                };
                // index_list then index_map, as many as the operand's type allows: the path
                // is the last's, the size the first found.
                let (list, map) = (a.ty.is_list(), !a.ty.is_list() || a.ty.dyn_());
                let mut size = None;
                let mut path = vec![];
                for (on, sub) in [(list, "@items"), (map, "@values")] {
                    if !on {
                        continue;
                    }
                    path = a.path.clone();
                    path.push(sub.to_string());
                    let s = a.entry.map(|e| e.val).or(size).or_else(|| self.size(None, None, &path, &ty, None));
                    size = s;
                }
                Info { cost, path, size, entry: None, ty }
            }
            Expr::Binary(op, a, b) => {
                let name = match op.as_str() {
                    "in" => "@in",
                    o => o,
                };
                self.call(e, None, name, &[(**a).clone(), (**b).clone()])
            }
        }
    }

    /// A macro's comprehension (cel-go parser/macro.go), costed as costComprehension does:
    /// the range, the accumulator's start, and per element the loop condition and step.
    fn comprehension(&mut self, target: &Expr, f: &str, args: &[Expr]) -> Info<'a> {
        let range = self.cost(target);
        let accu = || Box::new(Expr::Ident(ACCU.into()));
        let two = args.len() == 3 && matches!(f, "all" | "exists" | "exists_one") && matches!(args[1], Expr::Ident(_));
        let vars: Vec<String> = args.iter().take(if two { 2 } else { 1 }).filter_map(|a| if let Expr::Ident(v) = a { Some(v.clone()) } else { None }).collect();
        let body = &args[vars.len()..];
        let pred = body.first().cloned().unwrap_or(Expr::Lit(Value::Bool(true)));
        let elem_ty = match &range.ty {
            T::List(e) => (**e).clone(),
            T::Map(k, _) => (**k).clone(),
            _ => T::Dyn,
        };
        let (init, cond, step, result, accu_ty) = match f {
            "all" => (Expr::Lit(Value::Bool(true)), Expr::Call(None, "@not_strictly_false".into(), vec![*accu()]), Expr::Binary("&&".into(), accu(), Box::new(pred)), *accu(), T::Bool),
            "exists" => (
                Expr::Lit(Value::Bool(false)),
                Expr::Call(None, "@not_strictly_false".into(), vec![Expr::Unary('!', accu())]),
                Expr::Binary("||".into(), accu(), Box::new(pred)),
                *accu(),
                T::Bool,
            ),
            "exists_one" => (
                Expr::Lit(Value::from(0)),
                Expr::Lit(Value::Bool(true)),
                Expr::Cond(Box::new(pred), Box::new(Expr::Binary("+".into(), accu(), Box::new(Expr::Lit(Value::from(1))))), accu()),
                Expr::Binary("==".into(), accu(), Box::new(Expr::Lit(Value::from(1)))),
                T::Int,
            ),
            "map" => {
                let (filter, fun) = if body.len() >= 2 { (Some(body[0].clone()), body[1].clone()) } else { (None, pred) };
                let add = Expr::Binary("+".into(), accu(), Box::new(Expr::List(vec![fun])));
                let step = match filter {
                    Some(c) => Expr::Cond(Box::new(c), Box::new(add), accu()),
                    None => add,
                };
                (Expr::List(vec![]), Expr::Lit(Value::Bool(true)), step, *accu(), T::List(Box::new(T::Dyn)))
            }
            _ => {
                let add = Expr::Binary("+".into(), accu(), Box::new(Expr::List(vec![Expr::Ident(vars[0].clone())])));
                (Expr::List(vec![]), Expr::Lit(Value::Bool(true)), Expr::Cond(Box::new(pred), Box::new(add), accu()), *accu(), T::List(Box::new(elem_ty.clone())))
            }
        };
        let init = self.cost(&init);
        let mut sum = range.cost.add(init.cost);
        self.push(ACCU, Local { path: init.path.clone(), size: init.size, entry: init.entry, ty: accu_ty });
        let list = range.entry.map_or(matches!(range.ty, T::List(_)), |e| e.list);
        let sub = |s: &str| {
            let mut p = range.path.clone();
            p.push(s.to_string());
            p
        };
        if two {
            let (kp, kt) = if list { (sub("@indices"), T::Int) } else { (sub("@keys"), elem_ty.clone()) };
            let vt = match &range.ty {
                T::List(e) => (**e).clone(),
                T::Map(_, v) => (**v).clone(),
                _ => T::Dyn,
            };
            self.push(&vars[0], Local { path: kp, size: range.entry.map(|e| e.key), entry: None, ty: kt });
            self.push(&vars[1], Local { path: sub(if list { "@items" } else { "@values" }), size: range.entry.map(|e| e.val), entry: None, ty: vt });
        } else {
            let (p, size) = if list { (sub("@items"), range.entry.map(|e| e.val)) } else { (sub("@keys"), range.entry.map(|e| e.key)) };
            self.push(&vars[0], Local { path: p, size, entry: None, ty: elem_ty });
        }
        let loop_cost = self.cost(&cond).cost;
        let step = self.cost(&step);
        for v in &vars {
            self.pop(v);
        }
        let result = self.cost(&result);
        self.pop(ACCU);
        sum = sum.add(result.cost);
        let count = range.size_or_unknown();
        sum = sum.add(count.mul(step.cost.add(loop_cost)));
        let (size, entry) = match init.entry {
            // A list built from the range: as many as the range, its entries as the step's.
            Some(_) => (Some(count), step.entry),
            None => (init.size, None),
        };
        Info { cost: sum, path: vec![], size, entry, ty: result.ty }
    }

    /// A function or operator's call (costCall): its target's and arguments' costs, and the
    /// function's own, the widest of the overloads the argument types allow.
    fn call(&mut self, _e: &Expr, target: Option<&Expr>, f: &str, raw: &[Expr]) -> Info<'a> {
        let args: Vec<Info<'a>> = raw.iter().map(|a| self.cost(a)).collect();
        let target = target.map(|t| self.cost(t));
        let args_cost = args.iter().fold(Range::fixed(0), |s, a| s.add(a.cost));
        let fixed1 = Range::fixed(1).add(args_cost);
        let t = target.as_ref();
        let arg = |i: usize| args.get(i).map_or(Range::UNKNOWN, Info::size_or_unknown);
        let tsize = || t.map_or(Range::UNKNOWN, Info::size_or_unknown);
        let mut result = None;
        let mut entry = None;
        let mut ty = T::Dyn;
        let own: Range = if let Some((c, r)) = self.library(f, t, &args, raw) {
            result = r;
            c.add(args_cost)
        } else {
            match f {
                "&&" | "||" => {
                    ty = T::Bool;
                    Range { min: args[0].cost.min, max: args[0].cost.max.saturating_add(args[1].cost.max) }
                }
                "==" | "!=" => {
                    ty = T::Bool;
                    eq_cost(arg(0), arg(1)).add(args_cost)
                }
                "<" | "<=" | ">" | ">=" => {
                    ty = T::Bool;
                    let (a, b) = (&args[0].ty, &args[1].ty);
                    let stringy = (a.is_str() && b.is_str()) || (a.is_bytes() && b.is_bytes());
                    let others = !matches!(a, T::Str | T::Bytes) && !matches!(b, T::Str | T::Bytes);
                    let mut c = Range { min: u64::MAX, max: 0 };
                    if stringy {
                        c = c.union(eq_cost(arg(0), arg(1)).add(args_cost));
                    }
                    if others || !stringy {
                        c = c.union(fixed1);
                    }
                    c
                }
                "+" => {
                    let (a, b) = (&args[0].ty, &args[1].ty);
                    ty = if a.dyn_() { b.clone() } else { a.clone() };
                    let sized = arg(0).add(arg(1));
                    let concrete = |x: &T| matches!(x, T::Str | T::Bytes | T::List(_));
                    let mut c = Range { min: u64::MAX, max: 0 };
                    let mut any = false;
                    if (a.is_str() && b.is_str()) || (a.is_bytes() && b.is_bytes()) {
                        c = c.union(sized.factor(STRING_TRAVERSAL).add(args_cost));
                        any = true;
                    }
                    if a.is_list() && b.is_list() {
                        c = c.union(fixed1);
                        any = true;
                    }
                    if any {
                        result = Some(sized);
                        entry = entry_union(args[0].entry, args[1].entry);
                    }
                    if !concrete(a) && !concrete(b) || !any {
                        c = c.union(fixed1);
                    }
                    c
                }
                "@in" => {
                    ty = T::Bool;
                    let b = &args[1].ty;
                    let mut c = Range { min: u64::MAX, max: 0 };
                    if b.is_list() {
                        c = c.union(arg(1).add(args_cost));
                    }
                    if b.is_map() || !b.is_list() {
                        c = c.union(fixed1);
                    }
                    c
                }
                "startsWith" | "endsWith" if t.is_some() && args.len() == 1 => {
                    ty = T::Bool;
                    arg(0).factor(STRING_TRAVERSAL).add(args_cost)
                }
                "contains" if t.is_some() && args.len() == 1 => {
                    ty = T::Bool;
                    tsize().factor(STRING_TRAVERSAL).mul(arg(0).factor(STRING_TRAVERSAL)).add(args_cost)
                }
                "matches" if (t.is_some() && args.len() == 1) || (t.is_none() && args.len() == 2) => {
                    ty = T::Bool;
                    let (s, re) = if t.is_some() { (tsize(), arg(0)) } else { (arg(0), arg(1)) };
                    s.add(Range::fixed(1)).factor(STRING_TRAVERSAL).mul(re.factor(REGEX_LENGTH)).add(args_cost)
                }
                "format" if t.is_some() => {
                    ty = T::Str;
                    tsize().factor(STRING_TRAVERSAL).add(args_cost)
                }
                // Conversions between strings and bytes, also among the overloads of a dyn's
                // conversion (whose other overloads cost 1 and say nothing of the size).
                "bytes" if args.len() == 1 && args[0].ty.is_str() => {
                    let sz = arg(0);
                    result = Some(Range { min: sz.min, max: sz.max.saturating_mul(4) });
                    let c = sz.factor(STRING_TRAVERSAL).add(args_cost);
                    if args[0].ty.dyn_() { c.union(fixed1) } else { c }
                }
                "string" if args.len() == 1 && args[0].ty.is_bytes() => {
                    let sz = arg(0);
                    result = Some(Range { min: sz.min / 4, max: sz.max });
                    let c = sz.factor(STRING_TRAVERSAL).add(args_cost);
                    if args[0].ty.dyn_() { c.union(fixed1) } else { c }
                }
                "strings.quote" if args.len() == 1 => {
                    let sz = arg(0);
                    result = Some(Range { min: sz.min.saturating_add(2), max: sz.max.saturating_mul(2).saturating_add(2) });
                    sz.factor(STRING_TRAVERSAL).add(args_cost)
                }
                _ => fixed1,
            }
        };
        if matches!(ty, T::Dyn) {
            ty = result_type(f, t, &args);
        }
        let cost = t.map_or(Range::fixed(0), |t| t.cost).add(own);
        self.info(cost, vec![], result, entry, ty)
    }

    /// Kubernetes' own estimates of its library's functions (library.CostEstimator.EstimateCallCost),
    /// asked before cel-go's: the function's cost without its arguments', and its result's size.
    fn library(&self, f: &str, t: Option<&Info<'a>>, args: &[Info<'a>], raw: &[Expr]) -> Option<(Range, Option<Range>)> {
        let size = |i: &Info| i.size_or_unknown();
        let arg = |n: usize| args.get(n).map(size);
        // A list's elements, by path when the list has one (listElementNode).
        let elem = |l: &Info<'a>| -> Option<(T<'a>, Range)> {
            let T::List(e) = &l.ty else { return None };
            let s = if l.path.is_empty() {
                Range::UNKNOWN
            } else {
                let mut p = l.path.clone();
                p.push("@items".into());
                self.path_size(&p).unwrap_or(Range::UNKNOWN)
            };
            Some(((**e).clone(), s))
        };
        let one = Range::fixed(1);
        Some(match f {
            "check" => (Range::fixed(350000), None),
            "serviceAccount" | "path" | "group" | "resource" | "subresource" | "namespace" | "name" | "allowed" | "reason" | "error" | "errored" => (one, None),
            "isSorted" | "sum" | "max" | "min" | "indexOf" | "lastIndexOf" | "includes" => {
                let t = t?;
                if let Some((et, es)) = elem(t) {
                    let mut el = one;
                    if matches!(et, T::Str | T::Bytes) {
                        el = el.add(es.factor(STRING_TRAVERSAL));
                    }
                    (size(t).mul(el), None)
                } else if f == "includes" {
                    (size(t).mul(one), None)
                } else {
                    (size(t).factor(STRING_TRAVERSAL), None)
                }
            }
            "url" | "jsonpatch.escapeKey" if args.len() == 1 => {
                let sz = arg(0)?;
                (sz.factor(STRING_TRAVERSAL), Some(sz))
            }
            "lowerAscii" | "upperAscii" | "substring" | "trim" => {
                let sz = size(t?);
                (sz.factor(STRING_TRAVERSAL), Some(sz))
            }
            "replace" if t.is_some() && args.len() >= 2 => {
                let sz = size(t?);
                let (to, with) = (arg(0)?, arg(1)?);
                let (mut count, mut kept) = (Range::fixed(0), Range::fixed(0));
                if to.min == 0 {
                    count.max = if sz.max < u64::MAX { sz.max + 1 } else { sz.max };
                    kept.max = sz.max;
                } else if with.max <= to.min {
                    count.max = 0;
                    kept.max = sz.max;
                } else {
                    count.max = (sz.max as f64 / to.min as f64).ceil() as u64;
                }
                if to.max == 0 {
                    count.min = if sz.min < u64::MAX { sz.min + 1 } else { sz.min };
                    kept.min = sz.min;
                } else if to.max <= with.min {
                    count.min = 0;
                    kept.min = sz.min;
                } else {
                    count.min = (sz.min as f64 / to.max as f64).ceil() as u64;
                }
                (sz.factor(2.0 * STRING_TRAVERSAL), Some(count.mul(with).add(kept)))
            }
            "split" => {
                let sz = size(t?);
                let mut max = sz.max;
                // A literal limit on the number of parts.
                if let Some(Expr::Lit(Value::Number(n))) = raw.get(1) {
                    if let Some(i) = n.as_i64() {
                        max = i as u64;
                    }
                }
                (sz.factor(2.0 * STRING_TRAVERSAL), Some(Range { min: 0, max }))
            }
            "join" => {
                let t = t?;
                let list = size(t);
                let mut sz = Range::fixed(0);
                if let Some((_, es)) = elem(t) {
                    sz = list.mul(es);
                }
                if let Some(sep) = arg(0) {
                    let seps = Range { min: list.min.saturating_sub(1), max: list.max.saturating_sub(1) };
                    sz = sz.add(sep.mul(seps));
                }
                (sz.factor(STRING_TRAVERSAL), Some(sz))
            }
            "find" | "findAll" if t.is_some() && !args.is_empty() => {
                let sz = size(t?);
                let c = sz.add(one).factor(STRING_TRAVERSAL).mul(arg(0)?.factor(REGEX_LENGTH));
                (c, Some(Range { min: 0, max: sz.max }))
            }
            "cidr" | "isIP" | "isCIDR" | "quantity" | "isQuantity" | "semver" | "isSemver" if !args.is_empty() => (arg(0)?.factor(STRING_TRAVERSAL), None),
            "ip" if t.is_some() => (one, None),
            "ip" if !args.is_empty() => (arg(0)?.factor(STRING_TRAVERSAL), None),
            "ip.isCanonical" if !args.is_empty() => (arg(0)?.factor(2.0 * STRING_TRAVERSAL), None),
            "masked" | "prefixLength" | "family" | "isUnspecified" | "isLoopback" | "isLinkLocalMulticast" | "isLinkLocalUnicast" | "isGlobalUnicast" => (one, None),
            "containsIP" | "containsCIDR" if !args.is_empty() => {
                let ip = Range { min: 4, max: 16 };
                let mut c = ip.add(ip).factor(STRING_TRAVERSAL);
                if f == "containsCIDR" {
                    c = c.add(ip.factor(STRING_TRAVERSAL)).add(one);
                }
                if matches!(args[0].ty, T::Str) {
                    c = c.add(arg(0)?.factor(STRING_TRAVERSAL));
                }
                (c, None)
            }
            "validate" if !args.is_empty() => (arg(0)?.factor(STRING_TRAVERSAL).factor(128.0 * REGEX_LENGTH), None),
            "format.named" => (one, None),
            "sign" | "asInteger" | "isInteger" | "asApproximateFloat" | "isGreaterThan" | "isLessThan" | "compareTo" | "add" | "sub" | "major" | "minor" | "patch" => (one, None),
            "getScheme" | "getHostname" | "getHost" | "getPort" | "getEscapedPath" | "getQuery" => (one, None),
            _ => return None,
        })
    }
}

/// cel-go's cost of comparing two values: a tenth per byte of the shorter.
fn eq_cost(a: Range, b: Range) -> Range {
    let smallest = a.max.min(b.max);
    Range { min: u64::from(smallest > 0), max: smallest }.factor(STRING_TRAVERSAL)
}

/// What a function returns, as far as the estimate needs it.
fn result_type<'a>(f: &str, t: Option<&Info<'a>>, args: &[Info<'a>]) -> T<'a> {
    match f {
        "==" | "!=" | "<" | "<=" | ">" | ">=" | "@in" | "@not_strictly_false" | "startsWith" | "endsWith" | "contains" | "matches" | "isSorted" | "isURL" | "isIP" | "isCIDR"
        | "isQuantity" | "isSemver" | "includes" | "isInteger" | "isGreaterThan" | "isLessThan" | "bool" | "check" | "allowed" | "errored" => T::Bool,
        "size" | "int" | "indexOf" | "lastIndexOf" | "compareTo" | "sign" | "asInteger" | "major" | "minor" | "patch" | "prefixLength" | "family" | "getFullYear" | "getMonth"
        | "getDayOfYear" | "getDayOfMonth" | "getDate" | "getDayOfWeek" | "getHours" | "getMinutes" | "getSeconds" | "getMilliseconds" => T::Int,
        "uint" => T::Uint,
        "double" | "asApproximateFloat" => T::Double,
        "string" | "lowerAscii" | "upperAscii" | "trim" | "replace" | "substring" | "join" | "find" | "format" | "strings.quote" | "charAt" | "getScheme" | "getHostname"
        | "getHost" | "getPort" | "getEscapedPath" | "reason" | "jsonpatch.escapeKey" => T::Str,
        "split" | "findAll" => T::List(Box::new(T::Str)),
        "bytes" => T::Bytes,
        "duration" => T::Dur,
        "timestamp" => T::Time,
        "type" => T::Type,
        "-" | "*" | "/" | "%" => args.iter().map(|a| a.ty.clone()).find(|t| !t.dyn_()).unwrap_or(T::Dyn),
        "sum" | "min" | "max" => match t.map(|t| &t.ty) {
            Some(T::List(e)) => (**e).clone(),
            _ => T::Dyn,
        },
        "quantity" | "url" | "ip" | "cidr" | "semver" | "getQuery" | "add" | "sub" | "masked" => T::Obj(None),
        _ => T::Dyn,
    }
}

/// How many times a rule may run in one object: the product of the bounds above it when all
/// are declared, else as many of its node as fit in a request (cel_validation.go,
/// compilation.go's maxCardinality).
pub fn cardinality(declared: Option<u64>, node: Node) -> u64 {
    declared.unwrap_or_else(|| MAX_REQUEST / (node.min_size() + 1))
}

/// The bound a node puts on its children's count (extractMaxElements); None when unbounded.
pub fn children_bound(s: &Value) -> Option<u64> {
    match s["type"].as_str().unwrap_or("") {
        "object" if s.get("additionalProperties").is_some() => num(&s["maxProperties"]).map(|n| n.max(0) as u64),
        "array" => num(&s["maxItems"]).map(|n| n.max(0) as u64),
        _ => Some(1),
    }
}

/// multiplyWithOverflowGuard.
pub fn times(cost: u64, n: u64) -> u64 {
    if cost == 0 { 0 } else { cost.saturating_mul(n) }
}

/// getCostErrorMessage's factor.
pub fn factor(cost: u64, limit: u64) -> String {
    let f = cost as f64 / limit as f64;
    if f > 100.0 {
        "more than 100x".into()
    } else if f < 1.5 {
        format!("{f:.6}x")
    } else {
        format!("{f:.1}x")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cost(sch: &Value, rule: &str) -> u64 {
        max_cost(&crate::cel::compile(rule).unwrap(), Node::of(sch, false))
    }

    fn with_max(mut s: Value, key: &str, max: Option<i64>) -> Value {
        if let Some(m) = max {
            s[key] = json!(m);
        }
        s
    }

    fn prim(t: &str) -> Value {
        match t {
            "duration" | "date" | "date-time" => json!({"type": "string", "format": t}),
            "int-or-string" => json!({"x-kubernetes-int-or-string": true}),
            _ => json!({"type": t}),
        }
    }

    fn array(t: &str, max: Option<i64>) -> Value {
        with_max(json!({"type": "array", "items": prim(t)}), "maxItems", max)
    }

    fn map(t: &str, max: Option<i64>) -> Value {
        with_max(json!({"type": "object", "additionalProperties": prim(t)}), "maxProperties", max)
    }

    fn map_of(item: Value, max: Option<i64>) -> Value {
        with_max(json!({"type": "object", "additionalProperties": item}), "maxProperties", max)
    }

    fn string(max: Option<i64>) -> Value {
        with_max(json!({"type": "string"}), "maxLength", max)
    }

    fn object_item() -> Value {
        json!({"type": "object", "required": ["required"], "properties": {"required": {"type": "string"}, "optional": {"type": "string"}}})
    }

    /// Kubernetes v1.37's TestCostEstimation (apiextensions-apiserver schema/cel
    /// compilation_test.go): each schema without bounds, then with them.
    #[test]
    fn costs_as_kube_apiserver_estimates_them() {
        type Gen = Box<dyn Fn(Option<i64>) -> Value>;
        let cases: Vec<(&str, Gen, i64, u64, u64)> = vec![
            ("self.all(x, true)", Box::new(|m| array("number", m)), 10, 4718591, 32),
            ("self.all(x, true)", Box::new(|m| array("string", m)), 20, 3145727, 62),
            ("self.all(x, true)", Box::new(|m| array("boolean", m)), 5, 1887437, 17),
            ("self.all(x, true)", Box::new(|m| with_max(json!({"type": "array", "items": array("number", None)}), "maxItems", m)), 100, 3145727, 302),
            ("self.all(x, true)", Box::new(|m| with_max(json!({"type": "array", "items": object_item()}), "maxItems", m)), 50, 555128, 152),
            ("self.all(x, true)", Box::new(|m| map("number", m)), 10, 1348169, 32),
            ("self.all(x, true)", Box::new(|m| map("string", m)), 3, 1179647, 11),
            ("self.all(x, true)", Box::new(|m| map("boolean", m)), 100, 943718, 302),
            ("self.contains('test')", Box::new(string), 10, 314574, 5),
            ("self.startsWith('test')", Box::new(string), 15, 2, 2),
            ("self.endsWith('test')", Box::new(string), 30, 2, 2),
            ("size(self + \"hello\") > size(\"hello\")", Box::new(string), 4, 314578, 7),
            ("self[1] == 0.0", Box::new(|m| array("number", m)), 5000, 2, 2),
            ("self[1] == self[1]", Box::new(|m| array("string", m)), 8, 314577, 314577),
            ("self.all(x, self.all(y, true))", Box::new(|m| array("number", m)), 10, u64::MAX, 352),
            ("self.all(x, self.all(y, self.all(z, true)))", Box::new(|m| array("number", m)), 10, u64::MAX, 3552),
            ("self.matches(\"x\")", Box::new(string), 50, 314574, 22),
            ("\"\".matches(\"(((((((((())))))))))[0-9]\")", Box::new(string), 10, 7, 7),
            ("self.matches(\"\")", Box::new(string), 100, 1, 1),
            ("self.all(x, x.contains(self[x]))", Box::new(|m| with_max(json!({"type": "object", "additionalProperties": string(m)}), "maxProperties", m)), 10, 2752507, 72),
            ("self[3] == 0.0", Box::new(|m| array("number", m)), 0, 2, 2),
            ("self[\"x\"] == 0.0", Box::new(|m| map("number", m)), 0, 2, 2),
            ("self == \"x\"", Box::new(string), 0, 2, 1),
            ("self == b\"x\"", Box::new(|m| with_max(json!({"type": "string", "format": "byte"}), "maxLength", m)), 0, 2, 1),
            ("self.all(x, x == 0.0)", Box::new(|m| array("number", m)), 3 * 1024 * 2048, 6291454, 25165826),
            (
                "self.all(x, x[\"y\"].required == \"z\")",
                Box::new(|m| {
                    let inner = with_max(object_item(), "maxProperties", m);
                    let item = with_max(json!({"type": "object", "additionalProperties": inner}), "maxProperties", m);
                    with_max(json!({"type": "array", "items": item}), "maxItems", m)
                }),
                10,
                7340027,
                72,
            ),
            (
                "self.all(x, x[\"y\"].required == \"z\")",
                Box::new(|m| {
                    let item = with_max(json!({"type": "object", "additionalProperties": object_item()}), "maxProperties", m);
                    json!({"type": "array", "items": item})
                }),
                10,
                7340027,
                7340027,
            ),
            ("self.all(x, true)", Box::new(|m| array("int-or-string", m)), 10, 4718591, 32),
            ("self[0] == 5", Box::new(|m| array("int-or-string", m)), 10, 3, 3),
            ("self[0] == false", Box::new(|m| array("boolean", m)), 25, 2, 2),
            ("self[0] == null", Box::new(|m| with_max(json!({"type": "array", "items": object_item()}), "maxItems", m)), 422, 2, 2),
            ("self[0][0] == -1.0", Box::new(|m| with_max(json!({"type": "array", "items": array("number", None)}), "maxItems", m)), 51, 3, 3),
            ("self.all(x, x.y == 25.2)", Box::new(|m| with_max(json!({"type": "array", "items": map("number", None)}), "maxItems", m)), 12, 6291452, 74),
            ("self[0].x > 2.0", Box::new(|m| with_max(json!({"type": "array", "items": map("number", None)}), "maxItems", m)), 3000, 4, 4),
            ("self.all(x, true)", Box::new(|m| array("duration", m)), 5, 2359295, 17),
            ("self[0].getHours() == 2", Box::new(|m| array("duration", m)), 525, 4, 4),
            ("self.all(x, true)", Box::new(|m| array("date", m)), 15, 725936, 47),
            ("self[2].getDayOfMonth() == 13", Box::new(|m| array("date", m)), 42, 4, 4),
            ("self.all(x, true)", Box::new(|m| array("date-time", m)), 25, 428963, 77),
            ("self[2].getMinutes() == 45", Box::new(|m| array("date-time", m)), 99, 4, 4),
            ("self.all(x, true)", Box::new(|m| map("int-or-string", m)), 15, 1348169, 47),
            ("self.all(x, true)", Box::new(|m| map_of(object_item(), m)), 20, 428963, 62),
            ("self.all(x, true)", Box::new(|m| map_of(map("number", None), m)), 10, 1179647, 32),
            ("self.all(x, true)", Box::new(|m| map_of(array("number", None), m)), 25, 1179647, 77),
            ("self.all(x, true)", Box::new(|m| map("duration", m)), 5, 1048577, 17),
            ("self.all(x, true)", Box::new(|m| map("date", m)), 10, 524288, 32),
            ("self.all(x, true)", Box::new(|m| map("date-time", m)), 25, 349526, 77),
            ("self.find('[0-9]+') == ''", Box::new(string), 10, 629147, 11),
            ("self.join(' ') == 'aa bb'", Box::new(|m| with_max(json!({"type": "array", "items": string(m)}), "maxItems", m)), 10, 329853068905, 43),
            ("self.isSorted() == true", Box::new(|m| with_max(json!({"type": "array", "items": string(m)}), "maxItems", m)), 10, 329854432052, 52),
            (
                "self.str.replace(self.before, self.after) == 'does not matter'",
                Box::new(|m| json!({"type": "object", "properties": {"str": string(m), "before": string(Some(2)), "after": string(Some(4))}})),
                4,
                629154,
                12,
            ),
            ("self.str.split(self.separator) == []", Box::new(|m| json!({"type": "object", "properties": {"str": string(m), "separator": string(m)}})), 10, 629160, 22),
            ("self.lowerAscii() == 'lower!'", Box::new(string), 10, 314575, 6),
            ("oldSelf.size() == self.size()", Box::new(|m| map("integer", m)), 10, 5, 5),
            ("self[\"a\"] == self[\"b\"]", Box::new(|m| map("date-time", m)), 7, 8, 8),
            ("self[\"c\"] == self[\"d\"]", Box::new(|m| map("duration", m)), 42, 8, 8),
            ("self.contains('A')", Box::new(|m| with_max(json!({"type": "string", "enum": ["A", "B", "C", "LongValue"]}), "maxLength", m)), 1000, 2, 401),
            ("isQuantity(self)", Box::new(|m| with_max(prim("int-or-string"), "maxLength", m)), 20, 314574, 9),
        ];
        for (rule, gen, max, calc, set) in cases {
            // u64::MAX: upstream only says it exceeds the limit of its test (costLimit).
            if calc == u64::MAX {
                assert!(cost(&gen(None), rule) > 100_000_000, "{rule} unbounded");
            } else {
                assert_eq!(cost(&gen(None), rule), calc, "{rule} unbounded");
            }
            assert_eq!(cost(&gen(Some(max)), rule), set, "{rule} with bounds of {max}");
        }
    }

    /// TestMetadataNameCostIsBounded: a root's metadata.name is at most 253 bytes.
    #[test]
    fn a_roots_name_is_bounded() {
        let root = json!({"type": "object"});
        for rule in ["self.metadata.name.contains('x')", "self.metadata.generateName.contains('x')"] {
            let c = max_cost(&crate::cel::compile(rule).unwrap(), Node::of(&root, true));
            assert!(c > 0 && c <= 10000, "{rule}: {c}");
        }
    }
}
