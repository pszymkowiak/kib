//! The four formats Kubernetes objects are written in with kib: JSON, YAML, TOML and TOON.
//! Each reads into the JSON data model and is written from it. Several objects in one text:
//! YAML documents (`---`), a JSON array or a sequence of JSON values, a `List` (its `items`),
//! or, in any format, a top-level `objects` array (TOML's `[[objects]]` tables).
use serde_json::{json, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Json,
    Yaml,
    Toml,
    Toon,
}

impl Format {
    pub fn name(s: &str) -> Option<Format> {
        Some(match s.to_ascii_lowercase().as_str() {
            "json" => Format::Json,
            "yaml" | "yml" => Format::Yaml,
            "toml" => Format::Toml,
            "toon" => Format::Toon,
            _ => return None,
        })
    }

    /// The format of a file, by its extension.
    pub fn of_path(p: &std::path::Path) -> Option<Format> {
        p.extension().and_then(|e| e.to_str()).and_then(Format::name)
    }

    /// The format a Content-Type names (JSON for anything else).
    pub fn of_media(ctype: &str) -> Format {
        let m = ctype.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
        if m.ends_with("yaml") {
            Format::Yaml
        } else if m.ends_with("toml") {
            Format::Toml
        } else if m.ends_with("toon") {
            Format::Toon
        } else {
            Format::Json
        }
    }

    /// The format an Accept header asks for first, among JSON and the three others: JSON
    /// unless YAML, TOML or TOON comes before any JSON, protobuf or wildcard.
    pub fn of_accept(accept: &str) -> Format {
        for m in accept.split(',') {
            match m.split(';').next().unwrap_or("").trim().to_ascii_lowercase().as_str() {
                "application/yaml" | "text/yaml" | "application/x-yaml" => return Format::Yaml,
                "application/toml" | "text/toml" => return Format::Toml,
                "application/toon" | "text/toon" => return Format::Toon,
                "application/json" | "*/*" | "application/*" | "application/vnd.kubernetes.protobuf" => return Format::Json,
                _ => {}
            }
        }
        Format::Json
    }

    pub fn media(self) -> &'static str {
        match self {
            Format::Json => "application/json",
            Format::Yaml => "application/yaml",
            Format::Toml => "application/toml",
            Format::Toon => "application/toon",
        }
    }

    /// A text's format by its look: JSON's brackets, TOON's array headers (`key[N]:`), TOML's
    /// `key = value` and `[table]` lines; YAML otherwise.
    pub fn sniff(text: &str) -> Format {
        let t = text.trim_start_matches('\u{feff}').trim_start();
        if (t.starts_with('{') || t.starts_with('[')) && (serde_json::from_str::<serde::de::IgnoredAny>(t).is_ok() || serde_json::Deserializer::from_str(t).into_iter::<Value>().next().is_some_and(|v| v.is_ok())) {
            return Format::Json;
        }
        let toon_header = |l: &str| {
            let Some(open) = l.find('[') else { return false };
            let Some(close) = l[open..].find(']').map(|c| open + c) else { return false };
            let n = l[open + 1..close].trim_end_matches(['|', '\t']);
            !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) && l[close + 1..].trim_start_matches(|c| c != ':').starts_with(':') && !l[..open].contains([' ', '='])
        };
        let mut lines = t.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with('#'));
        // TOML by its first line: a table header or `key = value`.
        if let Some(first) = lines.clone().next() {
            if first == "---" || first.starts_with("- ") {
                return Format::Yaml;
            }
            if first.starts_with('[') && !toon_header(first) {
                return Format::Toml;
            }
            match (first.find('='), first.find(':')) {
                (Some(e), Some(c)) if e < c => return Format::Toml,
                (Some(_), None) => return Format::Toml,
                _ => {}
            }
        }
        // TOON by an array header anywhere; YAML and TOON read objects alike otherwise.
        if lines.any(|l| toon_header(l.trim_start_matches("- "))) {
            return Format::Toon;
        }
        Format::Yaml
    }
}

/// One value, read from a text in `f`: a request body, a static pod's manifest.
pub fn parse(text: &str, f: Format) -> Result<Value, String> {
    match f {
        Format::Json => serde_json::from_str(text).map_err(|e| e.to_string()),
        Format::Yaml => crate::yaml::parse(text).map(|p| p.value),
        Format::Toml => crate::toml::parse(text),
        Format::Toon => crate::toon::parse(text),
    }
}

/// The objects of a text in `f`: several documents, arrays, Lists and `objects` arrays
/// opened into the objects they hold.
pub fn objects(text: &str, f: Format) -> Result<Vec<Value>, String> {
    let values: Vec<Value> = match f {
        Format::Json => serde_json::Deserializer::from_str(text).into_iter::<Value>().collect::<Result<_, _>>().map_err(|e| e.to_string())?,
        Format::Yaml => crate::yaml::parse_all(text)?.into_iter().map(|p| p.value).collect(),
        _ => vec![parse(text, f)?],
    };
    let mut out = Vec::new();
    for v in values {
        open(v, &mut out);
    }
    Ok(out)
}

fn open(v: Value, out: &mut Vec<Value>) {
    match v {
        Value::Array(a) => a.into_iter().for_each(|x| open(x, out)),
        Value::Object(mut m) => {
            let listed = m.get("kind").and_then(Value::as_str).is_some_and(|k| k.ends_with("List")) && m.get("items").is_some_and(Value::is_array);
            let wrapped = m.len() == 1 && m.get("objects").is_some_and(Value::is_array);
            if listed || wrapped {
                let items = m.remove(if listed { "items" } else { "objects" }).unwrap_or_default();
                open(items, out);
            } else {
                out.push(Value::Object(m));
            }
        }
        Value::Null => {}
        other => out.push(other),
    }
}

/// One value written in `f`.
pub fn write(v: &Value, f: Format) -> Result<String, String> {
    Ok(match f {
        Format::Json => {
            let mut s = serde_json::to_string_pretty(v).map_err(|e| e.to_string())?;
            s.push('\n');
            s
        }
        Format::Yaml => crate::yaml::emit(v),
        Format::Toml => crate::toml::emit(v)?,
        Format::Toon => crate::toon::emit(v),
    })
}

/// Objects written in `f`: one as it is; several as YAML documents, a JSON List, or an
/// `objects` array (TOML's `[[objects]]`, TOON's `objects[N]:`).
pub fn write_all(objs: &[Value], f: Format) -> Result<String, String> {
    match (objs, f) {
        ([one], _) => write(one, f),
        (_, Format::Yaml) => Ok(objs.iter().map(crate::yaml::emit).collect::<Vec<_>>().join("---\n")),
        (_, Format::Json) => write(&json!({"apiVersion": "v1", "kind": "List", "items": objs}), f),
        _ => write(&json!({"objects": objs}), f),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn samples() -> Vec<Value> {
        vec![
            json!({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "web", "namespace": "default", "labels": {"app": "web", "app.kubernetes.io/name": "web"},
                "annotations": {"note": "a: b # not a comment", "empty": ""}},
                "spec": {"replicas": 3, "selector": {"matchLabels": {"app": "web"}}, "strategy": {},
                    "template": {"metadata": {"labels": {"app": "web"}, "creationTimestamp": null}, "spec": {"containers": [{"name": "web", "image": "nginx:1.27",
                        "args": ["--port", "8080", "-c", "- x"], "command": [], "env": [{"name": "PORT", "value": "8080"}, {"name": "DEBUG", "value": "true"}, {"name": "N", "value": "1e3"}, {"name": "Z", "value": "007"}],
                        "ports": [{"containerPort": 8080, "protocol": "TCP"}, {"containerPort": 9090, "name": "metrics", "protocol": "TCP"}],
                        "resources": {"requests": {"cpu": "500m", "memory": "64Mi"}, "limits": {"cpu": 1, "memory": "1.5Gi"}},
                        "securityContext": {"runAsNonRoot": true, "runAsUser": 1000, "readOnlyRootFilesystem": false}}],
                        "terminationGracePeriodSeconds": 30, "nodeSelector": {"yes": "no", "on": "off", "null": "~"}}}}}),
            json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "cfg"}, "data": {
                "nginx.conf": "server {\n  listen 80;\n\n  # a comment line\n  location / { return 200 'ok'; }\n}\n",
                "no-newline": "line one\nline two", "two-newlines": "a\n\n", "indented": "  starts indented\nnext", "trailing": "space \nend",
                "tab": "a\tb", "cr": "a\r\nb", "quote": "say \"hi\" \\ back", "unicode": "héllo ✓", "dashes": "---\n...", "colon": "key: value", "hash": "#x", "brackets": "[a, b]", "empty": ""}}),
            json!({"apiVersion": "example.com/v1", "kind": "Thing", "metadata": {"name": "t"}, "spec": {
                "matrix": [[1, 2], [3, [4, 5]], [], [{"a": 1}, {"b": [true, null]}]], "rules": [{"from": [{"cidr": "10.0.0.0/8"}], "ports": [80, "http"]}, {}],
                "table": [{"k": "a", "v": 1}, {"k": "b,c", "v": 2.5}], "mixed": [{"k": 1}, {"j": 2}], "nested": {"deeper": {"deepest": {"x": {}}}},
                "numbers": {"int": 8080, "str": "8080", "neg": -1, "float": 0.25, "big": 9007199254740993u64, "whole": 2.0, "bool": true, "boolstr": "true", "nul": null, "nulstr": "null"}}}),
        ]
    }

    /// Nulls dropped from objects (TOML has none); in arrays they stay (and TOML refuses them).
    fn without_nulls(v: &Value) -> Value {
        match v {
            Value::Object(m) => Value::Object(m.iter().filter(|(_, x)| !x.is_null()).map(|(k, x)| (k.clone(), without_nulls(x))).collect()),
            Value::Array(a) => Value::Array(a.iter().map(without_nulls).collect()),
            _ => v.clone(),
        }
    }

    #[test]
    fn json_to_each_and_back_is_identical() {
        for obj in samples() {
            for f in [Format::Json, Format::Yaml, Format::Toon] {
                let text = write(&obj, f).unwrap();
                assert_eq!(parse(&text, f).unwrap(), obj, "{f:?}:\n{text}");
                // TOON without an array header looks like YAML (and reads the same as YAML
                // but for empty objects): it is known by its extension.
                if f != Format::Toon || text.contains("]:") || text.contains("}:") {
                    assert_eq!(Format::sniff(&text), f, "{f:?}:\n{text}");
                }
            }
            // TOML: the same, but for nulls (none in its data model).
            let toml_obj = without_nulls(&obj);
            let toml_obj = if obj["kind"] == "Thing" {
                let mut t = toml_obj;
                t["spec"]["matrix"][3][1]["b"] = json!([true]);
                t
            } else {
                toml_obj
            };
            let text = write(&toml_obj, Format::Toml).unwrap();
            assert_eq!(parse(&text, Format::Toml).unwrap(), toml_obj, "TOML:\n{text}");
            assert_eq!(Format::sniff(&text), Format::Toml, "{text}");
        }
    }

    #[test]
    fn what_each_format_looks_like() {
        let cm = json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "cfg", "labels": {"app": "web"}}, "data": {"port": "8080", "script": "echo one\necho two\n"}});
        assert_eq!(write(&cm, Format::Yaml).unwrap(), "apiVersion: v1\ndata:\n  port: \"8080\"\n  script: |\n    echo one\n    echo two\nkind: ConfigMap\nmetadata:\n  labels:\n    app: web\n  name: cfg\n");
        assert_eq!(write(&cm, Format::Toon).unwrap(), "apiVersion: v1\ndata:\n  port: \"8080\"\n  script: \"echo one\\necho two\\n\"\nkind: ConfigMap\nmetadata:\n  labels:\n    app: web\n  name: cfg\n");
        assert_eq!(write(&cm, Format::Toml).unwrap(), "apiVersion = \"v1\"\nkind = \"ConfigMap\"\n\n[data]\nport = \"8080\"\nscript = \"\"\"\necho one\necho two\n\"\"\"\n\n[metadata]\nname = \"cfg\"\n\n[metadata.labels]\napp = \"web\"\n");
        let pod = json!({"spec": {"containers": [{"name": "a", "image": "x", "ports": [{"containerPort": 80, "protocol": "TCP"}]}]}});
        assert_eq!(write(&pod, Format::Toon).unwrap(), "spec:\n  containers[1]:\n    - image: x\n      name: a\n      ports[1]{containerPort,protocol}:\n        80,TCP\n");
        assert_eq!(write(&pod, Format::Yaml).unwrap(), "spec:\n  containers:\n  - image: x\n    name: a\n    ports:\n    - containerPort: 80\n      protocol: TCP\n");
    }

    #[test]
    fn several_objects_in_one_text() {
        let objs = vec![json!({"kind": "A", "metadata": {"name": "a"}}), json!({"kind": "B", "metadata": {"name": "b"}})];
        for f in [Format::Json, Format::Yaml, Format::Toml, Format::Toon] {
            let text = write_all(&objs, f).unwrap();
            assert_eq!(objects(&text, f).unwrap(), objs, "{f:?}:\n{text}");
            assert_eq!(Format::sniff(&text), f, "{f:?}:\n{text}");
        }
        assert!(write_all(&objs, Format::Toml).unwrap().starts_with("[[objects]]\nkind = \"A\"\n"));
        assert!(write_all(&objs, Format::Toon).unwrap().starts_with("objects[2]:\n  - kind: A\n"));
        // YAML documents, comments and empty ones; concatenated JSON; a List.
        assert_eq!(objects("# x\n---\nkind: A\nmetadata:\n  name: a\n---\n---\n# only a comment\n---\nkind: B\nmetadata: {name: b}\n", Format::Yaml).unwrap(), objs);
        assert_eq!(objects(r#"{"kind": "A", "metadata": {"name": "a"}} {"kind": "B", "metadata": {"name": "b"}}"#, Format::Json).unwrap(), objs);
        assert_eq!(objects(&json!({"kind": "ConfigMapList", "items": objs}).to_string(), Format::Json).unwrap(), objs);
        // A YAML error in the second document says its line in the whole text.
        assert_eq!(objects("kind: A\n---\nkind: B\n  bad: 1\n", Format::Yaml).unwrap_err(), "line 4: mapping values are not allowed in this context");
    }

    #[test]
    fn media_types() {
        assert_eq!(Format::of_accept("application/yaml"), Format::Yaml);
        assert_eq!(Format::of_accept("text/toon;q=0.9, application/json"), Format::Toon);
        assert_eq!(Format::of_accept("application/json, application/yaml"), Format::Json);
        assert_eq!(Format::of_accept("application/vnd.kubernetes.protobuf, */*"), Format::Json);
        assert_eq!(Format::of_accept("application/toml"), Format::Toml);
        assert_eq!(Format::of_media("application/apply-patch+yaml"), Format::Yaml);
        assert_eq!(Format::of_media("application/toml; charset=utf-8"), Format::Toml);
        assert_eq!(Format::of_media("application/merge-patch+json"), Format::Json);
    }
}
