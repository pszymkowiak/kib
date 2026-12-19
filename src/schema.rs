//! A custom resource against its CRD's structural schema (openAPIV3Schema), as
//! kube-apiserver applies it: unknown fields pruned (and reported, for `fieldValidation`),
//! defaults filled in, then types, `required`, `enum`, bounds and lengths checked.
use serde_json::{Map, Value};

/// The fields of ObjectMeta: anything else in a custom resource's metadata is pruned.
const META: &[&str] = &["name", "generateName", "namespace", "uid", "resourceVersion", "generation", "creationTimestamp", "deletionTimestamp",
    "deletionGracePeriodSeconds", "labels", "annotations", "ownerReferences", "finalizers", "managedFields", "selfLink"];

/// Applies `schema` to the object; the unknown fields found (as `.spec.foo` paths), or the
/// validation errors.
pub fn apply(schema: &Value, o: &mut Value) -> Result<Vec<String>, String> {
    let mut unknown = Vec::new();
    let mut errs = Vec::new();
    if let Some(m) = o.get_mut("metadata").and_then(Value::as_object_mut) {
        let gone: Vec<String> = m.keys().filter(|k| !META.contains(&k.as_str())).cloned().collect();
        for k in gone {
            m.remove(&k);
            unknown.push(format!(".metadata.{k}"));
        }
    }
    if schema.is_object() {
        if let Some(root) = o.as_object_mut() {
            drop_nulls(schema, root);
            for (k, v) in root.iter_mut() {
                if matches!(k.as_str(), "apiVersion" | "kind" | "metadata") {
                    continue;
                }
                match schema["properties"].get(k) {
                    Some(sub) => walk(sub, v, &format!(".{k}"), &mut unknown, &mut errs),
                    None if preserves(schema) => {}
                    None => {}
                }
            }
            if !preserves(schema) {
                let gone: Vec<String> = root.keys().filter(|k| !matches!(k.as_str(), "apiVersion" | "kind" | "metadata") && schema["properties"].get(k.as_str()).is_none()).cloned().collect();
                for k in gone {
                    root.remove(&k);
                    unknown.push(format!(".{k}"));
                }
            }
            defaults(schema, root, "", &mut unknown, &mut errs);
            required(schema, root, "", &mut errs);
        }
    }
    if errs.is_empty() { Ok(unknown) } else { Err(errs.join(", ")) }
}

/// A field set to null whose schema is not nullable is dropped before defaulting and
/// validation, as the API server prunes it (a controller writing `status: null`).
fn drop_nulls(schema: &Value, m: &mut Map<String, Value>) {
    m.retain(|k, v| {
        if !v.is_null() {
            return true;
        }
        let sub = schema["properties"].get(k).or_else(|| Some(&schema["additionalProperties"]).filter(|x| x.is_object()));
        sub.map_or(true, |sub| sub["nullable"] == true)
    });
}

fn preserves(schema: &Value) -> bool {
    schema["x-kubernetes-preserve-unknown-fields"] == true
}

fn defaults(schema: &Value, obj: &mut Map<String, Value>, path: &str, unknown: &mut Vec<String>, errs: &mut Vec<String>) {
    for (k, sub) in schema["properties"].as_object().into_iter().flatten() {
        if !obj.contains_key(k) && !sub["default"].is_null() {
            let mut d = sub["default"].clone();
            walk(sub, &mut d, &format!("{path}.{k}"), unknown, errs);
            obj.insert(k.clone(), d);
        }
    }
}

fn required(schema: &Value, obj: &Map<String, Value>, path: &str, errs: &mut Vec<String>) {
    for r in schema["required"].as_array().into_iter().flatten().filter_map(Value::as_str) {
        if !obj.contains_key(r) {
            errs.push(format!("{}: Required value", field(&format!("{path}.{r}"))));
        }
    }
}

/// `spec.n` from `.spec.n`, as the API's messages write paths.
fn field(path: &str) -> &str {
    path.strip_prefix('.').unwrap_or(path)
}

fn walk(schema: &Value, v: &mut Value, path: &str, unknown: &mut Vec<String>, errs: &mut Vec<String>) {
    if v.is_null() {
        if schema["nullable"] != true && !schema["type"].is_null() {
            errs.push(format!("{}: Invalid value: \"null\": {} in body must be of type {}", field(path), field(path), s_type(schema)));
        }
        return;
    }
    let int_or_string = schema["x-kubernetes-int-or-string"] == true;
    let ty = schema["type"].as_str().unwrap_or("");
    let ok = match ty {
        _ if int_or_string => v.is_i64() || v.is_u64() || v.is_string(),
        "object" => v.is_object(),
        "array" => v.is_array(),
        "string" => v.is_string(),
        "integer" => v.is_i64() || v.is_u64() || v.as_f64().map_or(false, |f| f.fract() == 0.0),
        "number" => v.is_number(),
        "boolean" => v.is_boolean(),
        _ => true,
    };
    if !ok {
        errs.push(format!("{}: Invalid value: \"{}\": {} in body must be of type {ty}: \"{}\"", field(path), json_type(v), field(path), json_type(v)));
        return;
    }
    if let Some(choices) = schema["enum"].as_array() {
        if !choices.contains(v) {
            let list: Vec<String> = choices.iter().map(|c| c.to_string()).collect();
            errs.push(format!("{}: Unsupported value: {v}: supported values: {}", field(path), list.join(", ")));
        }
    }
    if let (Some(n), Some(min)) = (v.as_f64(), schema["minimum"].as_f64()) {
        if n < min {
            errs.push(format!("{}: Invalid value: {n}: {} in body should be greater than or equal to {min}", field(path), field(path)));
        }
    }
    if let (Some(n), Some(max)) = (v.as_f64(), schema["maximum"].as_f64()) {
        if n > max {
            errs.push(format!("{}: Invalid value: {n}: {} in body should be less than or equal to {max}", field(path), field(path)));
        }
    }
    if let Some(t) = v.as_str() {
        let len = t.chars().count() as u64;
        if schema["maxLength"].as_u64().map_or(false, |m| len > m) {
            errs.push(format!("{}: Too long: may not be more than {} bytes", field(path), schema["maxLength"]));
        }
        if schema["minLength"].as_u64().map_or(false, |m| len < m) {
            errs.push(format!("{}: Invalid value: {v}: {} in body should be at least {} chars long", field(path), field(path), schema["minLength"]));
        }
    }
    match v {
        Value::Object(m) => {
            let embedded = schema["x-kubernetes-embedded-resource"] == true;
            if embedded {
                // An embedded object's metadata is pruned like the root's.
                if let Some(meta) = m.get_mut("metadata").and_then(Value::as_object_mut) {
                    let gone: Vec<String> = meta.keys().filter(|k| !META.contains(&k.as_str())).cloned().collect();
                    for k in gone {
                        meta.remove(&k);
                        unknown.push(format!("{path}.metadata.{k}"));
                    }
                }
            }
            drop_nulls(schema, m);
            let props = schema["properties"].as_object();
            let extra = &schema["additionalProperties"];
            let keys: Vec<String> = m.keys().cloned().collect();
            for k in keys {
                let sub = props.and_then(|p| p.get(&k));
                let p = format!("{path}.{k}");
                match (sub, extra) {
                    (Some(sub), _) => {
                        if let Some(x) = m.get_mut(&k) {
                            walk(sub, x, &p, unknown, errs);
                        }
                    }
                    (None, Value::Object(_)) => {
                        if let Some(x) = m.get_mut(&k) {
                            walk(extra, x, &p, unknown, errs);
                        }
                    }
                    (None, Value::Bool(true)) => {}
                    _ if preserves(schema) || (embedded && matches!(k.as_str(), "apiVersion" | "kind" | "metadata")) => {}
                    _ => {
                        m.remove(&k);
                        unknown.push(p);
                    }
                }
            }
            defaults(schema, m, path, unknown, errs);
            required(schema, m, path, errs);
            if let Some(max) = schema["maxProperties"].as_u64() {
                if m.len() as u64 > max {
                    errs.push(format!("{}: Too many: {}: must have at most {max} items", field(path), m.len()));
                }
            }
        }
        Value::Array(items) => {
            if let Some(max) = schema["maxItems"].as_u64() {
                if items.len() as u64 > max {
                    errs.push(format!("{}: Too many: {}: must have at most {max} items", field(path), items.len()));
                }
            }
            if schema["items"].is_object() {
                for (i, x) in items.iter_mut().enumerate() {
                    walk(&schema["items"], x, &format!("{path}[{i}]"), unknown, errs);
                }
            }
        }
        _ => {}
    }
}

fn s_type(schema: &Value) -> &str {
    schema["type"].as_str().unwrap_or("object")
}

fn json_type(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) if n.is_f64() => "number",
        Value::Number(_) => "integer",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn prune_default_and_check() {
        let schema = json!({"type": "object", "properties": {"spec": {"type": "object", "required": ["size"],
            "properties": {"size": {"type": "integer", "minimum": 1}, "mode": {"type": "string", "enum": ["a", "b"], "default": "a"},
                "free": {"type": "object", "x-kubernetes-preserve-unknown-fields": true}}}}});
        let mut o = json!({"apiVersion": "e.io/v1", "kind": "Foo", "metadata": {"name": "x", "bogus": 1}, "spec": {"size": 2, "extra": true, "free": {"any": 1}}, "junk": 1});
        let unknown = apply(&schema, &mut o).unwrap();
        assert_eq!(o, json!({"apiVersion": "e.io/v1", "kind": "Foo", "metadata": {"name": "x"}, "spec": {"size": 2, "mode": "a", "free": {"any": 1}}}));
        assert!(unknown.contains(&".spec.extra".to_string()) && unknown.contains(&".junk".to_string()) && unknown.contains(&".metadata.bogus".to_string()));
        assert!(apply(&schema, &mut json!({"spec": {"size": 0}})).unwrap_err().contains("greater than or equal to 1"));
        assert!(apply(&schema, &mut json!({"spec": {}})).unwrap_err().contains("spec.size: Required value"));
        assert!(apply(&schema, &mut json!({"spec": {"size": "x"}})).is_err());
        // A null where the schema is not nullable is pruned, then defaulted; a nullable one stays.
        let schema = json!({"type": "object", "properties": {"status": {"type": "object"}, "spec": {"type": "object", "properties": {
            "mode": {"type": "string", "default": "a"}, "maybe": {"type": "string", "nullable": true}}}}});
        let mut o = json!({"status": null, "spec": {"mode": null, "maybe": null}});
        apply(&schema, &mut o).unwrap();
        assert_eq!(o, json!({"spec": {"mode": "a", "maybe": null}}));
    }
}

// ---------------------------------------------------------------- x-kubernetes-validations

/// The most one rule may cost in one evaluation (cel-go's per-call limit in kube-apiserver).
const PER_CALL_LIMIT: u64 = 1_000_000;
/// What all the rules of one object may cost together.
const RUNTIME_BUDGET: u64 = 10_000_000;
/// The most one rule's estimated cost may be, and the rules' of a whole schema times how often
/// each runs (kube-apiserver's StaticEstimatedCostLimit and StaticEstimatedCRDCostLimit).
const RULE_ESTIMATE_LIMIT: u64 = 10_000_000;
const SCHEMA_ESTIMATE_LIMIT: u64 = 100_000_000;

fn type_word(v: &Value) -> &'static str {
    match v {
        Value::Object(_) => "object",
        Value::Array(_) => "array",
        Value::String(_) => "string",
        Value::Bool(_) => "boolean",
        Value::Number(n) if n.is_f64() => "number",
        Value::Number(_) => "integer",
        Value::Null => "null",
    }
}

fn uses_old_self(rule: &str) -> bool {
    rule.match_indices("oldSelf").any(|(i, _)| {
        let before = rule[..i].chars().next_back();
        let after = rule[i + 7..].chars().next();
        !before.is_some_and(|c| c.is_alphanumeric() || c == '_') && !after.is_some_and(|c| c.is_alphanumeric() || c == '_')
    })
}

/// The custom resource's validation rules (x-kubernetes-validations), each evaluated with
/// `self` the value it is declared on and, for transition rules on an update, `oldSelf` the
/// value before: the failures, as kube-apiserver words them.
pub fn rules(schema: &Value, new: &Value, old: Option<&Value>) -> Result<(), String> {
    let mut errs = Vec::new();
    let mut spent = 0u64;
    walk_rules(schema, new, old, "", &mut errs, &mut spent);
    match errs.len() {
        0 => Ok(()),
        1 => Err(errs.remove(0)),
        _ => Err(format!("[{}]", errs.join(", "))),
    }
}

fn walk_rules(sch: &Value, v: &Value, old: Option<&Value>, path: &str, errs: &mut Vec<String>, spent: &mut u64) {
    if v.is_null() || !sch.is_object() {
        return;
    }
    let shown = if path.is_empty() { "<nil>" } else { path };
    for r in sch["x-kubernetes-validations"].as_array().into_iter().flatten() {
        let rule = r["rule"].as_str().unwrap_or("");
        let transition = uses_old_self(rule);
        let old_v = old.filter(|o| !o.is_null());
        if transition && old_v.is_none() && r["optionalOldSelf"] != true {
            continue;
        }
        if *spent > RUNTIME_BUDGET {
            errs.push(format!("{shown}: Invalid value: \"{}\": validation failed due to running out of cost budget, no further validation rules will be run", type_word(v)));
            return;
        }
        let Ok(e) = crate::cel::compile(rule) else { continue };
        let mut vars = crate::cel::Vars::new();
        vars.insert("self".into(), v.clone());
        if transition {
            vars.insert("oldSelf".into(), old_v.cloned().unwrap_or(Value::Null));
        }
        let at = match r["fieldPath"].as_str().filter(|p| !p.is_empty()) {
            Some(fp) => format!("{path}{fp}").trim_start_matches('.').to_string(),
            None => shown.to_string(),
        };
        let budget = PER_CALL_LIMIT.min(RUNTIME_BUDGET.saturating_sub(*spent).max(1));
        let (out, steps) = crate::cel::eval_limited(&e, &vars, budget);
        *spent += steps;
        let ok = match out {
            Ok(Value::Bool(b)) => b,
            Ok(other) => {
                errs.push(format!("{at}: Invalid value: \"{}\": rule evaluated to {other}, not a bool: {rule}", type_word(v)));
                continue;
            }
            Err(m) if m == crate::cel::COST_EXCEEDED => {
                errs.push(format!("{at}: Invalid value: \"{}\": call cost exceeds limit for rule: {rule}", type_word(v)));
                continue;
            }
            Err(m) => {
                errs.push(format!("{at}: Invalid value: \"{}\": {m} evaluating rule: {rule}", type_word(v)));
                continue;
            }
        };
        if ok {
            continue;
        }
        let mut msg = match r["message"].as_str().filter(|m| !m.is_empty()) {
            Some(m) => m.to_string(),
            None => format!("failed rule: {rule}"),
        };
        if let Some(me) = r["messageExpression"].as_str().filter(|m| !m.is_empty()) {
            if let Ok(Value::String(m)) = crate::cel::compile(me).and_then(|x| crate::cel::eval_limited(&x, &vars, PER_CALL_LIMIT).0) {
                if !m.trim().is_empty() && !m.contains('\n') {
                    msg = m;
                }
            }
        }
        errs.push(match r["reason"].as_str().unwrap_or("") {
            "FieldValueForbidden" => format!("{at}: Forbidden: {msg}"),
            "FieldValueRequired" => format!("{at}: Required value: {msg}"),
            "FieldValueDuplicate" => format!("{at}: Duplicate value: {}", Value::String(msg)),
            _ => format!("{at}: Invalid value: \"{}\": {msg}", type_word(v)),
        });
    }
    let join = |k: &str| if path.is_empty() { k.to_string() } else { format!("{path}.{k}") };
    match v {
        Value::Object(m) => {
            let props = sch["properties"].as_object();
            for (k, x) in m {
                let child = props.and_then(|p| p.get(k)).or_else(|| sch.get("additionalProperties").filter(|a| a.is_object()));
                if let Some(c) = child {
                    walk_rules(c, x, old.and_then(|o| o.get(k)), &join(k), errs, spent);
                }
            }
        }
        Value::Array(items) => {
            // Items are matched to their old selves only in lists of listType map, by key.
            let keys: Vec<&str> = sch["x-kubernetes-list-map-keys"].as_array().into_iter().flatten().filter_map(|k| k.as_str()).collect();
            let old_items = old.and_then(|o| o.as_array());
            for (i, x) in items.iter().enumerate() {
                let prev = (sch["x-kubernetes-list-type"] == "map" && !keys.is_empty()).then(|| old_items.and_then(|o| o.iter().find(|p| keys.iter().all(|k| p[*k] == x[*k])))).flatten();
                walk_rules(&sch["items"], x, prev, &format!("{shown}[{i}]"), errs, spent);
            }
        }
        _ => {}
    }
}

/// A schema's rules checked as a CRD is created or updated: each compiles, refers only to
/// fields the schema declares, and stays within the estimated cost limits, estimated as
/// kube-apiserver does (see celcost).
pub fn check_rules(schema: &Value, base: &str) -> Result<(), String> {
    let mut errs = Vec::new();
    let mut total = Total::default();
    check_node(schema, base, Some(1), true, &mut errs, &mut total);
    if total.sum > SCHEMA_ESTIMATE_LIMIT {
        for (at, _) in &total.expensive {
            errs.push(format!("{at}: Forbidden: contributed to estimated rule cost total exceeding cost limit for entire OpenAPIv3 schema"));
        }
        errs.push(format!("{base}: Forbidden: x-kubernetes-validations estimated rule cost total for entire OpenAPIv3 schema exceeds budget by factor of {} (try simplifying the rule, or adding maxItems, maxProperties, and maxLength where arrays, maps, and strings are declared)", crate::celcost::factor(total.sum, SCHEMA_ESTIMATE_LIMIT)));
    }
    match errs.len() {
        0 => Ok(()),
        1 => Err(errs.remove(0)),
        _ => Err(format!("[{}]", errs.join(", "))),
    }
}

/// The estimated cost of a schema's rules together, and the (at most four) most expensive
/// ones of at least 1% of the limit (TotalCost.ObserveExpressionCost).
#[derive(Default)]
struct Total {
    sum: u64,
    expensive: Vec<(String, u64)>,
}

impl Total {
    fn observe(&mut self, at: &str, cost: u64) {
        self.sum = self.sum.saturating_add(cost);
        if cost < SCHEMA_ESTIMATE_LIMIT / 100 {
            return;
        }
        self.expensive.push((at.to_string(), cost));
        self.expensive.sort_by(|a, b| b.1.cmp(&a.1));
        self.expensive.truncate(4);
    }
}

/// The rules of a node and below. `card` is how many times the node may occur when every
/// list and map above it is bounded; `root` whether it is the resource's root.
fn check_node(sch: &Value, path: &str, card: Option<u64>, root: bool, errs: &mut Vec<String>, total: &mut Total) {
    use crate::celcost::{cardinality, factor, max_cost, times, Node};
    if !sch.is_object() {
        return;
    }
    let node = Node::of(sch, root);
    for (i, r) in sch["x-kubernetes-validations"].as_array().into_iter().flatten().enumerate() {
        let rule = r["rule"].as_str().unwrap_or("");
        let at = format!("{path}.x-kubernetes-validations[{i}].rule");
        let e = match crate::cel::compile(rule) {
            Ok(e) => e,
            Err(m) => {
                errs.push(format!("{at}: Invalid value: {}: {m}", Value::String(rule.into())));
                continue;
            }
        };
        let field = |p: &[String]| -> Result<crate::cel::Ty, String> {
            match p.first().map(String::as_str) {
                Some("self") | Some("oldSelf") => field_type(sch, &p[1..]),
                _ => Ok(crate::cel::Ty::Dyn),
            }
        };
        if let Err(m) = crate::cel::check(&e, &field) {
            errs.push(format!("{at}: Invalid value: {}: compilation failed: ERROR: <input>:1:1: {m}", Value::String(rule.into())));
            continue;
        }
        // The rule's cost times how many times it may run (getExpressionCost).
        let n = cardinality(card, node);
        let cost = times(max_cost(&e, node), n);
        if cost > RULE_ESTIMATE_LIMIT {
            errs.push(format!("{at}: Forbidden: estimated rule cost exceeds budget by factor of {} (try simplifying the rule, or adding maxItems, maxProperties, and maxLength where arrays, maps, and strings are declared)", factor(cost, RULE_ESTIMATE_LIMIT)));
        }
        total.observe(&at, cost);
        if std::env::var_os("KIB_CEL_COSTS").is_some() {
            eprintln!("{at}: cost {cost} ({} times {n})", max_cost(&e, node));
        }
        // A message's expression: its cost once.
        if let Some(me) = r["messageExpression"].as_str().filter(|m| !m.trim().is_empty()) {
            if let Ok(m) = crate::cel::compile(me) {
                let at = format!("{path}.x-kubernetes-validations[{i}].messageExpression");
                let cost = max_cost(&m, node);
                if cost > RULE_ESTIMATE_LIMIT {
                    errs.push(format!("{at}: Forbidden: estimated messageExpression cost exceeds budget by factor of {} (try simplifying the rule, or adding maxItems, maxProperties, and maxLength where arrays, maps, and strings are declared)", factor(cost, RULE_ESTIMATE_LIMIT)));
                }
                total.observe(&at, cost);
            }
        }
    }
    // How many of each child there may be: the node's bound times its own, while all are bounded.
    let below = card.and_then(|c| crate::celcost::children_bound(sch).map(|b| times(c, b)));
    for (k, c) in sch["properties"].as_object().into_iter().flatten() {
        check_node(c, &format!("{path}.properties[{k}]"), below, false, errs, total);
    }
    if sch["items"].is_object() {
        check_node(&sch["items"], &format!("{path}.items"), below, false, errs, total);
    }
    if sch["additionalProperties"].is_object() {
        check_node(&sch["additionalProperties"], &format!("{path}.additionalProperties"), below, false, errs, total);
    }
}

/// The type of a path of fields below a schema node, an undefined field an error.
fn field_type(sch: &Value, path: &[String]) -> Result<crate::cel::Ty, String> {
    use crate::cel::Ty;
    let mut cur = sch;
    for name in path {
        let next = if cur["properties"][name].is_object() {
            &cur["properties"][name]
        } else if cur["additionalProperties"].is_object() {
            &cur["additionalProperties"]
        } else if cur["properties"].is_object() && cur["x-kubernetes-preserve-unknown-fields"] != true && cur["additionalProperties"] != true {
            return Err(format!("undefined field '{name}'"));
        } else {
            return Ok(Ty::Dyn);
        };
        cur = next;
    }
    if cur["x-kubernetes-int-or-string"] == true || cur["x-kubernetes-preserve-unknown-fields"] == true {
        return Ok(Ty::Dyn);
    }
    Ok(match cur["type"].as_str().unwrap_or("") {
        "integer" => Ty::Int,
        "number" => Ty::Double,
        "string" if cur["format"].as_str().unwrap_or("").is_empty() => Ty::Str,
        "boolean" => Ty::Bool,
        "object" => Ty::Map,
        "array" => Ty::List,
        _ => Ty::Dyn,
    })
}

#[cfg(test)]
mod rule_tests {
    use super::*;
    use serde_json::json;

    fn spec_schema() -> Value {
        json!({"type": "object", "properties": {"spec": {"type": "object",
            "x-kubernetes-validations": [{"rule": "self.x + self.y > 0"},
                {"rule": "self.firstArray.isSorted() && self.secondArray.isSorted() && ((self.firstArray.sum() + self.secondArray.sum()) % 2 == 0)"},
                {"rule": "self.largeArray.all(x, self.largeArray.all(y, y == x))"}],
            "properties": {"x": {"type": "integer"}, "y": {"type": "integer"},
                "firstArray": {"type": "array", "maxItems": 1000, "items": {"type": "integer"}},
                "secondArray": {"type": "array", "maxItems": 1000, "items": {"type": "integer"}},
                "largeArray": {"type": "array", "maxItems": 725, "items": {"type": "integer"}}}}}})
    }

    #[test]
    fn rules_as_the_e2e_tests_use_them() {
        let sch = spec_schema();
        assert_eq!(check_rules(&sch, "spec.validation.openAPIV3Schema"), Ok(()));
        let good = json!({"spec": {"x": 1, "y": 0, "firstArray": [1, 2], "secondArray": [3, 4], "largeArray": [2, 2]}});
        assert_eq!(rules(&sch, &good, None), Ok(()));
        let bad = json!({"spec": {"x": -1, "y": 0, "firstArray": [1, 2], "secondArray": [3, 4], "largeArray": [2, 2]}});
        assert!(rules(&sch, &bad, None).unwrap_err().contains("spec: Invalid value: \"object\": failed rule: self.x + self.y > 0"));
        let large = json!({"spec": {"x": 1, "y": 0, "firstArray": [], "secondArray": [], "largeArray": vec![20; 725]}});
        assert!(rules(&sch, &large, None).unwrap_err().contains("call cost exceeds limit"));
        // A field the schema does not declare, and a syntax error.
        let undef = json!({"type": "object", "properties": {"spec": {"type": "object", "properties": {"x": {"type": "integer"}}, "x-kubernetes-validations": [{"rule": "self.z == 100"}]}}});
        assert!(check_rules(&undef, "s").unwrap_err().contains("undefined field 'z'"));
        let syntax = json!({"type": "object", "properties": {"spec": {"type": "object", "x-kubernetes-validations": [{"rule": "self = 42"}]}}});
        assert!(check_rules(&syntax, "s").is_err());
        // Unbounded lists of unbounded lists: over budget.
        let costly = json!({"type": "object", "properties": {"spec": {"type": "object", "properties": {"x": {"type": "array",
            "items": {"type": "array", "items": {"type": "string"}, "x-kubernetes-validations": [{"rule": "self.all(s, s == 'string constant')"}]}}}}}});
        assert!(check_rules(&costly, "s").unwrap_err().contains("exceeds budget"));
    }

    #[test]
    fn transition_rules_on_update_only() {
        let sch = json!({"type": "object", "properties": {"spec": {"type": "object", "properties": {"num": {"type": "integer", "x-kubernetes-validations": [{"rule": "self > oldSelf"}]}}}}});
        assert_eq!(check_rules(&sch, "s"), Ok(()));
        assert_eq!(rules(&sch, &json!({"spec": {"num": 10}}), None), Ok(()));
        assert!(rules(&sch, &json!({"spec": {"num": 9}}), Some(&json!({"spec": {"num": 10}}))).unwrap_err().contains("failed rule"));
        assert_eq!(rules(&sch, &json!({"spec": {"num": 11}}), Some(&json!({"spec": {"num": 10}}))), Ok(()));
        let msg = json!({"type": "object", "x-kubernetes-validations": [{"rule": "self.a == 1", "messageExpression": "'a is ' + string(self.a)", "reason": "FieldValueForbidden", "fieldPath": ".a"}],
            "properties": {"a": {"type": "integer"}}});
        assert_eq!(rules(&msg, &json!({"a": 2}), None), Err("a: Forbidden: a is 2".into()));
    }
}

#[cfg(test)]
mod rule_cost_tests {
    use super::*;
    use serde_json::json;

    fn fixture(text: &str) -> Value {
        serde_json::from_str::<Value>(text).unwrap()["openAPIV3Schema"].clone()
    }

    fn rule_cost(sch: &Value, rule: &str, root: bool) -> u64 {
        crate::celcost::max_cost(&crate::cel::compile(rule).unwrap(), crate::celcost::Node::of(sch, root))
    }

    /// Rules kube-apiserver accepts that kib refused (by 1.6x, 1.0x and 32986.1x) before its
    /// estimate was upstream's: a list of objects with a required field holds at most 262143,
    /// a list of strings 1048575, and a map's keys are of no estimated size.
    #[test]
    fn rules_of_released_charts_are_accepted() {
        let pa = fixture(include_str!("../hack/testdata/crd-rules-prometheusagent.json"));
        assert_eq!(check_rules(&pa, "spec.validation.openAPIV3Schema"), Ok(()));
        let spec = &pa["properties"]["spec"];
        let rules: Vec<&str> = spec["x-kubernetes-validations"].as_array().unwrap().iter().map(|r| r["rule"].as_str().unwrap()).collect();
        assert_eq!(rule_cost(spec, rules[0], false), 5242877);
        assert_eq!(rule_cost(spec, rules[1], false), 3407871);
        let ss = fixture(include_str!("../hack/testdata/crd-rules-secretstore.json"));
        assert_eq!(check_rules(&ss, "spec.validation.openAPIV3Schema"), Ok(()));
        let headers = &ss["properties"]["spec"]["properties"]["provider"]["properties"]["openBao"]["properties"]["headers"];
        assert_eq!(rule_cost(headers, "self.all(key, !key.lowerAscii().startsWith('x-vault-'))", false), 2359292);
    }

    /// Kubernetes' "forbid validation rules where cost total exceeds total limit" case
    /// (apiextensions validation_test.go): the list's rule costs 2001 times its 100000 items,
    /// over the per-rule limit; the map's 2001 times 1000 adds to a total over the CRD's.
    #[test]
    fn rules_upstream_refuses_are_refused() {
        let sch = json!({"type": "object", "properties": {
            "list": {"type": "array", "maxItems": 100000, "items": {"type": "string", "maxLength": 5000, "x-kubernetes-validations": [{"rule": "self.contains('keyword')"}]}},
            "map": {"type": "object", "maxProperties": 1000, "additionalProperties": {"type": "string", "maxLength": 5000, "x-kubernetes-validations": [{"rule": "self.contains('keyword')"}]}},
            "field": {"type": "integer", "x-kubernetes-validations": [{"rule": "self > 50 && self < 100"}]}}});
        let base = "spec.validation.openAPIV3Schema";
        let tail = "(try simplifying the rule, or adding maxItems, maxProperties, and maxLength where arrays, maps, and strings are declared)";
        let list = format!("{base}.properties[list].items.x-kubernetes-validations[0].rule");
        let map = format!("{base}.properties[map].additionalProperties.x-kubernetes-validations[0].rule");
        let contributed = "Forbidden: contributed to estimated rule cost total exceeding cost limit for entire OpenAPIv3 schema";
        assert_eq!(check_rules(&sch, base), Err(format!("[{list}: Forbidden: estimated rule cost exceeds budget by factor of 20.0x {tail}, {list}: {contributed}, {map}: {contributed}, \
            {base}: Forbidden: x-kubernetes-validations estimated rule cost total for entire OpenAPIv3 schema exceeds budget by factor of 2.0x {tail}]")));
        // A message's expression over a list of unbounded strings: its concatenations alone.
        let msg = json!({"type": "object", "properties": {"f": {"type": "array", "items": {"type": "string"},
            "x-kubernetes-validations": [{"rule": "true", "messageExpression": "self[0] + self[1] + self[2] + self[3] + self[4] + self[5] + self[6] + self[7]"}]}}});
        let err = check_rules(&msg, base).unwrap_err();
        assert!(err.starts_with(&format!("{base}.properties[f].x-kubernetes-validations[0].messageExpression: Forbidden: estimated messageExpression cost exceeds budget by factor of ")), "{err}");
        // Bounded, the same rule is within the limits.
        let mut fine = sch.clone();
        fine["properties"]["list"]["maxItems"] = json!(1000);
        assert_eq!(check_rules(&fine, base), Ok(()));
    }

    /// A rule at the root sees metadata.name as at most 253 bytes (Kubernetes' own test).
    #[test]
    fn a_roots_name_is_bounded() {
        let sch = json!({"type": "object", "x-kubernetes-validations": [{"rule": "self.metadata.name.contains(self.metadata.name) && self.metadata.generateName.contains(self.metadata.generateName)"}]});
        assert_eq!(check_rules(&sch, "s"), Ok(()));
    }
}

#[cfg(test)]
mod cost_probe {
    #[test]
    #[ignore]
    fn costs_of_a_crd_file() {
        let Some(f) = std::env::var_os("KIB_CRD") else { return };
        let text = std::fs::read_to_string(f).unwrap();
        let v = crate::yaml::parse(&text).unwrap().value;
        for ver in v["spec"]["versions"].as_array().into_iter().flatten() {
            eprintln!("{:?}", super::check_rules(&ver["schema"]["openAPIV3Schema"], "s"));
        }
    }
}
