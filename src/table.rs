//! What `kubectl get` prints: the API server renders the rows, with the columns Kubernetes gives
//! each built-in kind (pkg/printers/internalversion/printers.go).
use crate::jsonpath::{self, Step};
use crate::obj::{class_of, default_class, s, Res};
use crate::util;
use serde_json::{json, Value};
use std::collections::BTreeSet;

/// A kind's columns: `*` for those `-o wide` adds, `:i`, `:b` and `:d` for integers,
/// booleans and dates, `:n` for a second name.
fn columns(store: &str) -> &'static str {
    match store {
        "pods" => "Name|Ready|Status|Restarts|Age|IP*|Node*|Nominated Node*|Readiness Gates*",
        "podtemplates" => "Name|Containers|Images|Pod Labels",
        "deployments" => "Name|Ready|Up-to-date|Available|Age|Containers*|Images*|Selector*",
        "replicasets" | "replicationcontrollers" => "Name|Desired:i|Current:i|Ready:i|Age|Containers*|Images*|Selector*",
        "daemonsets" => "Name|Desired:i|Current:i|Ready:i|Up-to-date:i|Available:i|Node Selector|Age|Containers*|Images*|Selector*",
        "statefulsets" => "Name|Ready|Age|Containers*|Images*",
        "jobs" => "Name|Status|Completions|Duration|Age|Containers*|Images*|Selector*",
        "cronjobs" => "Name|Schedule|Timezone|Suspend:b|Active:i|Last Schedule|Age|Containers*|Images*|Selector*",
        "controllerrevisions" => "Name|Controller|Revision|Age",
        "horizontalpodautoscalers" => "Name|Reference|Targets|MinPods|MaxPods|Replicas|Age",
        "poddisruptionbudgets" => "Name|Min Available|Max Unavailable|Allowed Disruptions:i|Age",
        "nodes" => "Name|Status|Roles|Age|Version|Internal-IP*|External-IP*|OS-Image*|Kernel-Version*|Container-Runtime*",
        "namespaces" => "Name|Status|Age",
        "componentstatuses" => "Name|Status|Message|Error",
        "events" => "Last Seen|Type|Reason|Object|Subobject*|Source*|Message|First Seen*|Count*|Name*",
        "configmaps" => "Name|Data|Age",
        "secrets" => "Name|Type|Data|Age",
        "leases" => "Name|Holder|Age",
        "resourcequotas" => "Name|Request|Limit|Age",
        "services" => "Name|Type|Cluster-IP|External-IP|Port(s)|Age|Selector*",
        "endpoints" => "Name|Endpoints|Age",
        "endpointslices" => "Name|AddressType|Ports|Endpoints|Age",
        "ingresses" => "Name|Class|Hosts|Address|Ports|Age",
        "ingressclasses" => "Name|Controller|Parameters|Age",
        "networkpolicies" => "Name|Pod-Selector|Age",
        "servicecidrs" => "Name|CIDRs|Age",
        "ipaddresses" => "Name|ParentRef",
        "persistentvolumeclaims" => "Name|Status|Volume|Capacity|Access Modes|StorageClass|VolumeAttributesClass|Age|VolumeMode*",
        "persistentvolumes" => "Name|Capacity|Access Modes|Reclaim Policy|Status|Claim|StorageClass|VolumeAttributesClass|Reason|Age|VolumeMode*",
        "storageclasses" => "Name|Provisioner|ReclaimPolicy|VolumeBindingMode|AllowVolumeExpansion|Age",
        "volumeattributesclasses" => "Name|DriverName|Age",
        "volumeattachments" => "Name|Attacher:n|PV|Node|Attached:b|Age",
        "csidrivers" => "Name|AttachRequired:b|PodInfoOnMount:b|StorageCapacity:b|TokenRequests|RequiresRepublish:b|Modes|Age",
        "csinodes" => "Name|Drivers:i|Age",
        "priorityclasses" => "Name|Value:i|Global-Default:b|Age|PreemptionPolicy",
        "podgroups" => "Name|Policy|Workload|Status|Age",
        "runtimeclasses" => "Name|Handler|Age",
        "rolebindings" | "clusterrolebindings" => "Name|Role|Age|Users*|Groups*|ServiceAccounts*",
        "certificatesigningrequests" => "Name|Age|SignerName|Requestor|RequestedDuration|Condition",
        "clustertrustbundles" => "Name|SignerName",
        "podcertificaterequests" => "Name|PodName|ServiceAccountName|NodeName|SignerName|State|UnverifiedUserAnnotations",
        "validatingwebhookconfigurations" | "mutatingwebhookconfigurations" => "Name|Webhooks:i|Age",
        "validatingadmissionpolicies" => "Name|Validations:i|ParamKind|Age",
        "mutatingadmissionpolicies" => "Name|Mutations:i|ParamKind|Age",
        "validatingadmissionpolicybindings" | "mutatingadmissionpolicybindings" => "Name|PolicyName|ParamRef|Age",
        "resourceclaims" => "Name|State|Age",
        "resourceslices" => "Name|Node|Driver|Pool|Age",
        "devicetaintrules" => "Name|Key|Value|Effect|TimeAdded|Age",
        "storageversionmigrations" => "Name|Resource|Status",
        "flowschemas" => "Name|PriorityLevel|MatchingPrecedence|DistinguisherMethod|Age|MissingPL",
        "prioritylevelconfigurations" => "Name|Type|NominalConcurrencyShares|Queues|HandSize|QueueLengthLimit|Age",
        "apiservices" => "Name|Service|Available|Age",
        "roles" | "clusterroles" | "limitranges" | "csistoragecapacities" | "customresourcedefinitions" => "Name|Created At:d",
        _ => "Name|Age",
    }
}

/// A column a CRD declares for a version of its resource, its path read once for all.
pub struct Column {
    name: Box<str>,
    kind: Box<str>,
    format: Box<str>,
    description: Box<str>,
    priority: i64,
    path: Vec<Step>,
}

/// The columns of a CRD's version, up to the first whose path is none, as the API server; none
/// declared, the age.
pub fn columns_of(declared: &Value) -> Vec<Column> {
    let age = json!([{"name": "Age", "type": "date", "jsonPath": ".metadata.creationTimestamp"}]);
    let declared = if len(declared) == 0 { &age } else { declared };
    list(declared).map_while(|c| {
        let path = s(&c["jsonPath"]);
        let description = match s(&c["description"]) { "" => format!("Custom resource definition column (in JSONPath format): {path}"), d => d.into() };
        Some(Column { name: s(&c["name"]).into(), kind: s(&c["type"]).into(), format: s(&c["format"]).into(), description: description.into(), priority: n(&c["priority"]), path: jsonpath::parse(path)? })
    }).collect()
}

/// What a declared column shows of an object: the first value its path leads to, in the column's
/// type; nothing when there is none, or one of another type.
fn declared(c: &Column, o: &Value) -> Value {
    let Some(v) = jsonpath::follow(&c.path, o).and_then(|l| l.first().copied()) else { return Value::Null };
    match (&*c.kind, v) {
        ("string", Value::Null) => json!("<no value>"),
        ("string", Value::String(_)) | ("boolean", Value::Bool(_)) | ("number", Value::Number(_)) => v.clone(),
        // As Go writes JSON.
        ("string", Value::Array(_) | Value::Object(_)) => json!(v.to_string().replace('&', "\\u0026").replace('<', "\\u003c").replace('>', "\\u003e")),
        ("string", _) => json!(v.to_string()),
        ("integer", Value::Number(x)) => x.as_i64().or(x.as_f64().map(|f| f as i64)).map_or(Value::Null, Value::from),
        ("date", Value::String(t)) => json!(if t.is_empty() { "<unknown>".into() } else { moment(t).map_or("<invalid>".into(), |at| human(util::unix() - at)) }),
        _ => Value::Null,
    }
}

/// An RFC 3339 time, in seconds since 1970.
fn moment(t: &str) -> Option<i64> {
    let zone = t.find(['Z', '+']).or_else(|| t.rfind('-').filter(|i| *i > 10))?;
    let shape = t.get(..19)?.bytes().zip(*b"0000-00-00T00:00:00").all(|(c, want)| if want == b'0' { c.is_ascii_digit() } else { c == want });
    let ahead = match &t[zone..] {
        "Z" => 0,
        z => {
            let (h, m) = z[1..].split_once(':')?;
            (h.parse::<i64>().ok()? * 60 + m.parse::<i64>().ok()?) * if z.starts_with('-') { -60 } else { 60 }
        }
    };
    (shape && zone >= 19).then(|| util::epoch(t) - ahead)
}

/// The Table of `items`, as the API server answers `kubectl get`. `include` is what the client asked
/// for beside each row: the whole `Object` (kubectl's --sort-by), `None`, or its metadata.
pub fn table(res: &Res, items: &[Value], rv: u64, include: Option<&str>) -> Value {
    let store = res.store();
    let mut defs: Vec<Value> = columns(if res.custom.is_some() { "" } else { store }).split('|').map(|c| {
        let (c, kind) = c.split_once(':').unwrap_or((c, ""));
        let name = c.trim_end_matches('*');
        let format = if name == "Name" || kind == "n" { "name" } else { "" };
        let kind = match kind { "i" => "integer", "b" => "boolean", "d" => "date", _ => "string" };
        json!({"name": name, "type": kind, "format": format, "description": name, "priority": (name.len() < c.len()) as u8})
    }).collect();
    if let Some(custom) = res.custom {
        defs.truncate(1);
        defs.extend(custom.columns.iter().map(|c| json!({"name": c.name, "type": c.kind, "format": c.format, "description": c.description, "priority": c.priority})));
    }
    let default = if store == "storageclasses" { default_class(items).map_or("", |c| s(&c["metadata"]["name"])) } else { "" };
    let mut items: Vec<&Value> = items.iter().collect();
    if store == "flowschemas" {
        items.sort_by_key(|o| n(&o["spec"]["matchingPrecedence"])); // the order they apply in
    }
    // What is large is put in place, not given to `json!`, which copies all it is given.
    let rows = items.into_iter().map(|o| {
        let object = match include {
            Some("Object") => o.clone(),
            Some("None") => Value::Null,
            _ => {
                let mut partial = json!({"kind": "PartialObjectMetadata", "apiVersion": "meta.k8s.io/v1"});
                partial["metadata"] = o["metadata"].clone();
                partial
            }
        };
        let mut row = json!({});
        row["object"] = object;
        row["cells"] = match res.custom {
            Some(custom) => std::iter::once(o["metadata"]["name"].clone()).chain(custom.columns.iter().map(|c| declared(c, o))).collect(),
            None => cells(store, o, default),
        };
        let done = match s(&o["status"]["phase"]) { "Succeeded" => "The pod has completed successfully.", "Failed" => "The pod failed.", _ => "" };
        if store == "pods" && !done.is_empty() {
            row["conditions"] = json!([{"type": "Completed", "status": "True", "reason": o["status"]["phase"], "message": done}]);
        }
        row
    }).collect();
    let mut table = json!({"kind": "Table", "apiVersion": "meta.k8s.io/v1", "metadata": {"resourceVersion": rv.to_string()}, "columnDefinitions": defs});
    table["rows"] = rows;
    table
}

/// A row's cells, each as the JSON it is: `json!` would write the code to serialize every one.
macro_rules! row {
    ($($cell:expr),* $(,)?) => { Value::Array(vec![$(Value::from($cell)),*]) };
}

fn cells(store: &str, o: &Value, default: &str) -> Value {
    let (name, spec, st) = (s(&o["metadata"]["name"]), &o["spec"], &o["status"]);
    let age = since(&o["metadata"]["creationTimestamp"]);
    let deleted = !o["metadata"]["deletionTimestamp"].is_null();
    match store {
        "pods" => pod(o),
        "podtemplates" => {
            let (names, images) = containers(&o["template"]);
            row!(name, names, images, labels(&o["template"]["metadata"]["labels"]))
        }
        "deployments" => {
            let (names, images) = containers(&spec["template"]);
            row!(name, format!("{}/{}", n(&st["readyReplicas"]), n(&spec["replicas"])), n(&st["updatedReplicas"]), n(&st["availableReplicas"]), age, names, images, selector(&spec["selector"]))
        }
        "replicasets" | "replicationcontrollers" => {
            let (names, images) = containers(&spec["template"]);
            let sel = if store == "replicasets" { selector(&spec["selector"]) } else { labels(&spec["selector"]) };
            row!(name, n(&spec["replicas"]), n(&st["replicas"]), n(&st["readyReplicas"]), age, names, images, sel)
        }
        "daemonsets" => {
            let (names, images) = containers(&spec["template"]);
            row!(name, n(&st["desiredNumberScheduled"]), n(&st["currentNumberScheduled"]), n(&st["numberReady"]), n(&st["updatedNumberScheduled"]), n(&st["numberAvailable"]),
                labels(&spec["template"]["spec"]["nodeSelector"]), age, names, images, selector(&spec["selector"]))
        }
        "statefulsets" => {
            let (names, images) = containers(&spec["template"]);
            row!(name, format!("{}/{}", n(&st["readyReplicas"]), n(&spec["replicas"])), age, names, images)
        }
        "jobs" => {
            let done = n(&st["succeeded"]);
            let completions = match (spec["completions"].as_i64(), n(&spec["parallelism"])) {
                (Some(c), _) => format!("{done}/{c}"),
                (None, p) if p > 1 => format!("{done}/1 of {p}"),
                _ => format!("{done}/1"),
            };
            let took = match (st["startTime"].as_str(), st["completionTime"].as_str()) {
                (None, _) => String::new(),
                (Some(a), None) => human(util::unix() - util::epoch(a)),
                (Some(a), Some(b)) => human(util::epoch(b) - util::epoch(a)),
            };
            let status = if is(st, "Complete") {
                "Complete"
            } else if is(st, "Failed") {
                "Failed"
            } else if deleted {
                "Terminating"
            } else {
                ["Suspended", "FailureTarget", "SuccessCriteriaMet"].into_iter().find(|c| is(st, c)).unwrap_or("Running")
            };
            let (names, images) = containers(&spec["template"]);
            row!(name, status, completions, took, age, names, images, selector(&spec["selector"]))
        }
        "cronjobs" => {
            let suspend = match spec["suspend"].as_bool() { Some(true) => "True", Some(false) => "False", None => "<unset>" };
            let last = if st["lastScheduleTime"].is_null() { "<none>".into() } else { since(&st["lastScheduleTime"]) };
            let job = &spec["jobTemplate"]["spec"];
            let (names, images) = containers(&job["template"]);
            row!(name, s(&spec["schedule"]), or(&spec["timeZone"], "<none>"), suspend, len(&st["active"]), last, age, names, images, selector(&job["selector"]))
        }
        "controllerrevisions" => {
            let by = list(&o["metadata"]["ownerReferences"]).find(|r| r["controller"] == true).map_or("<none>".to_string(), |r| {
                let group = s(&r["apiVersion"]).split_once('/').map_or(String::new(), |(g, _)| format!(".{g}"));
                format!("{}{group}/{}", s(&r["kind"]).to_lowercase(), s(&r["name"]))
            });
            row!(name, by, n(&o["revision"]), age)
        }
        "horizontalpodautoscalers" => {
            let to = &spec["scaleTargetRef"];
            row!(name, format!("{}/{}", s(&to["kind"]), s(&to["name"])), metrics(&spec["metrics"], &st["currentMetrics"]),
                spec["minReplicas"].as_i64().map_or("<unset>".into(), |m| m.to_string()), n(&spec["maxReplicas"]), n(&st["currentReplicas"]), age)
        }
        "poddisruptionbudgets" => {
            let some = |v: &Value| if v.is_null() { "N/A".to_string() } else { text(v) };
            row!(name, some(&spec["minAvailable"]), some(&spec["maxUnavailable"]), n(&st["disruptionsAllowed"]), age)
        }
        "nodes" => {
            let mut status = match condition(st, "Ready") { Some(c) if c["status"] == "True" => "Ready", Some(_) => "NotReady", None => "Unknown" }.to_string();
            if spec["unschedulable"] == true {
                status.push_str(",SchedulingDisabled");
            }
            let roles: BTreeSet<&str> = o["metadata"]["labels"].as_object().into_iter().flatten()
                .filter_map(|(k, v)| if k == "kubernetes.io/role" { v.as_str() } else { k.strip_prefix("node-role.kubernetes.io/") }).filter(|r| !r.is_empty()).collect();
            let roles = if roles.is_empty() { "<none>".into() } else { roles.into_iter().collect::<Vec<_>>().join(",") };
            let (info, unknown) = (&st["nodeInfo"], "<unknown>");
            let ip = |kind: &str| list(&st["addresses"]).find(|a| a["type"] == kind).map_or("<none>", |a| s(&a["address"]));
            let mut kernel = or(&info["kernelVersion"], unknown).to_string();
            if !s(&info["architecture"]).is_empty() {
                kernel.push_str(&format!(" ({})", s(&info["architecture"])));
            }
            row!(name, status, roles, age, s(&info["kubeletVersion"]), ip("InternalIP"), ip("ExternalIP"), or(&info["osImage"], unknown), kernel, or(&info["containerRuntimeVersion"], unknown))
        }
        "namespaces" => row!(name, s(&st["phase"]), age),
        "componentstatuses" => {
            let c = list(&o["conditions"]).find(|c| c["type"] == "Healthy");
            let status = match c { Some(c) if c["status"] == "True" => "Healthy", Some(_) => "Unhealthy", None => "Unknown" };
            row!(name, status, c.map_or("", |c| s(&c["message"])), c.map_or("", |c| s(&c["error"])))
        }
        "events" => event(o),
        "configmaps" => row!(name, len(&o["data"]) + len(&o["binaryData"]), age),
        "secrets" => row!(name, s(&o["type"]), len(&o["data"]), age),
        "leases" => row!(name, s(&spec["holderIdentity"]), age),
        "resourcequotas" => {
            let (mut requests, mut limits) = (Vec::new(), Vec::new());
            let mut hard: Vec<(&String, &Value)> = st["hard"].as_object().into_iter().flatten().collect();
            hard.sort_by_key(|(k, _)| *k);
            for (k, v) in hard {
                let used = if st["used"][k].is_null() { "0".to_string() } else { text(&st["used"][k]) };
                if k.starts_with("limits.") { &mut limits } else { &mut requests }.push(format!("{k}: {used}/{}", text(v)));
            }
            row!(name, requests.join(", "), limits.join(", "), age)
        }
        "services" => {
            let port = |p: &Value| match n(&p["nodePort"]) {
                0 => format!("{}/{}", n(&p["port"]), s(&p["protocol"])),
                np => format!("{}:{np}/{}", n(&p["port"]), s(&p["protocol"])),
            };
            let ports: Vec<String> = list(&spec["ports"]).map(port).collect();
            let mut ext: Vec<&str> = if spec["type"] == "LoadBalancer" { balancer(st) } else { Vec::new() };
            ext.extend(list(&spec["externalIPs"]).map(s));
            let ext = match (s(&spec["type"]), ext.is_empty()) {
                ("ExternalName", _) => s(&spec["externalName"]).to_string(),
                (_, false) => ext.join(","),
                ("LoadBalancer", _) => "<pending>".into(),
                _ => "<none>".into(),
            };
            row!(name, s(&spec["type"]), or(&spec["clusterIP"], "<none>"), ext, if ports.is_empty() { "<none>".into() } else { ports.join(",") }, age, labels(&spec["selector"]))
        }
        "endpoints" => {
            let mut all = Vec::new();
            for sub in list(&o["subsets"]) {
                let ports: Vec<String> = if len(&sub["ports"]) == 0 { vec![String::new()] } else { list(&sub["ports"]).map(|p| format!(":{}", n(&p["port"]))).collect() };
                all.extend(ports.iter().flat_map(|p| list(&sub["addresses"]).map(move |a| match s(&a["ip"]) {
                    ip if ip.contains(':') && !p.is_empty() => format!("[{ip}]{p}"),
                    ip => format!("{ip}{p}"),
                })));
            }
            row!(name, if len(&o["subsets"]) == 0 { "<none>".into() } else { first(&all, 3, ",") }, age)
        }
        "endpointslices" => {
            let ports: Vec<String> = list(&o["ports"]).map(|p| p["port"].as_i64().map_or_else(|| or(&p["name"], "*").to_string(), |p| p.to_string())).collect();
            let all: Vec<String> = list(&o["endpoints"]).flat_map(|e| list(&e["addresses"])).map(text).collect();
            let shown = |l: &[String]| if l.is_empty() { "<unset>".to_string() } else { first(l, 3, ",") };
            row!(name, s(&o["addressType"]), shown(&ports), shown(&all), age)
        }
        "ingresses" => {
            let rules = len(&spec["rules"]);
            let mut hosts: Vec<&str> = Vec::new();
            let mut more = false;
            for r in list(&spec["rules"]) {
                more |= hosts.len() == 3;
                if !more && !s(&r["host"]).is_empty() {
                    hosts.push(s(&r["host"]));
                }
            }
            let hosts = match (hosts.is_empty(), more) {
                (true, _) => "*".to_string(),
                (_, true) => format!("{} + {} more...", hosts.join(","), rules - 3),
                _ => hosts.join(","),
            };
            row!(name, or(&spec["ingressClassName"], "<none>"), hosts, balancer(st).join(","), if len(&spec["tls"]) > 0 { "80, 443" } else { "80" }, age)
        }
        "ingressclasses" => {
            let shown = if o["metadata"]["annotations"]["ingressclass.kubernetes.io/is-default-class"] == "true" { format!("{name} (default)") } else { name.into() };
            let p = &spec["parameters"];
            let params = if p.is_null() { "<none>".into() } else { format!("{}{}/{}", s(&p["kind"]), p["apiGroup"].as_str().map_or(String::new(), |g| format!(".{g}")), s(&p["name"])) };
            row!(shown, s(&spec["controller"]), params, age)
        }
        "networkpolicies" => row!(name, selector(&spec["podSelector"]), age),
        "servicecidrs" => row!(name, list(&spec["cidrs"]).map(s).collect::<Vec<_>>().join(","), age),
        "ipaddresses" => {
            let p = &spec["parentRef"];
            let group = match s(&p["group"]) { "" => String::new(), g => format!(".{g}") };
            let ns = match s(&p["namespace"]) { "" => String::new(), x => format!("{x}/") };
            row!(name, if p.is_null() { "<none>".into() } else { format!("{}/{ns}{}", format!("{}{group}", s(&p["resource"])).to_lowercase(), s(&p["name"])) })
        }
        "persistentvolumeclaims" => {
            let volume = s(&spec["volumeName"]);
            let (size, modes) = if volume.is_empty() { (String::new(), String::new()) } else { (size(&st["capacity"]), access_modes(&st["accessModes"])) };
            row!(name, if deleted { "Terminating" } else { s(&st["phase"]) }, volume, size, modes, class_of(o).unwrap_or(""), or(&spec["volumeAttributesClassName"], "<unset>"), age, or(&spec["volumeMode"], "<unset>"))
        }
        "persistentvolumes" => {
            let c = &spec["claimRef"];
            let claim = if c.is_null() { String::new() } else { format!("{}/{}", s(&c["namespace"]), s(&c["name"])) };
            row!(name, size(&spec["capacity"]), access_modes(&spec["accessModes"]), s(&spec["persistentVolumeReclaimPolicy"]), if deleted { "Terminating" } else { s(&st["phase"]) },
                claim, class_of(o).unwrap_or(""), or(&spec["volumeAttributesClassName"], "<unset>"), s(&st["reason"]), age, or(&spec["volumeMode"], "<unset>"))
        }
        "storageclasses" => row!(if name == default { format!("{name} (default)") } else { name.into() }, s(&o["provisioner"]), or(&o["reclaimPolicy"], "Delete"),
            or(&o["volumeBindingMode"], "Immediate"), o["allowVolumeExpansion"] == true, age),
        "volumeattributesclasses" => row!(name, s(&o["driverName"]), age),
        "volumeattachments" => row!(name, s(&spec["attacher"]), s(&spec["source"]["persistentVolumeName"]), s(&spec["nodeName"]), st["attached"] == true, age),
        "csidrivers" => {
            let tokens = if spec["tokenRequests"].is_null() { "<unset>".into() } else { list(&spec["tokenRequests"]).map(|t| s(&t["audience"])).collect::<Vec<_>>().join(",") };
            let modes = list(&spec["volumeLifecycleModes"]).map(s).collect::<Vec<_>>().join(",");
            row!(name, spec["attachRequired"] != false, spec["podInfoOnMount"] == true, spec["storageCapacity"] == true, tokens, spec["requiresRepublish"] == true,
                if modes.is_empty() { "<none>".into() } else { modes }, age)
        }
        "csinodes" => row!(name, len(&spec["drivers"]), age),
        "priorityclasses" => row!(name, n(&o["value"]), o["globalDefault"] == true, age, s(&o["preemptionPolicy"])),
        "podgroups" => {
            let mut status = match condition(st, "PodGroupInitiallyScheduled") { None => "Pending", Some(c) if c["status"] == "True" => "Scheduled", Some(_) => "Unschedulable" };
            if let Some(c) = condition(st, "DisruptionTarget") {
                status = s(&c["reason"]);
            }
            row!(name, if spec["schedulingPolicy"]["gang"].is_null() { "Basic" } else { "Gang" }, or(&spec["workloadRef"]["workloadName"], "<none>"), status, age)
        }
        "runtimeclasses" => row!(name, s(&o["handler"]), age),
        "rolebindings" | "clusterrolebindings" => {
            let who = |kind: &str| list(&o["subjects"]).filter(|x| x["kind"] == kind).map(|x| match kind {
                "ServiceAccount" => format!("{}/{}", s(&x["namespace"]), s(&x["name"])),
                _ => s(&x["name"]).to_string(),
            }).collect::<Vec<_>>().join(", ");
            row!(name, format!("{}/{}", s(&o["roleRef"]["kind"]), s(&o["roleRef"]["name"])), age, who("User"), who("Group"), who("ServiceAccount"))
        }
        "certificatesigningrequests" => {
            let has = |c: &str| condition(st, c).is_some();
            let mut status = if has("Denied") { "Denied" } else if has("Approved") { "Approved" } else { "Pending" }.to_string();
            if has("Failed") {
                status.push_str(",Failed");
            }
            if !s(&st["certificate"]).is_empty() {
                status.push_str(",Issued");
            }
            row!(name, age, or(&spec["signerName"], "<none>"), s(&spec["username"]), spec["expirationSeconds"].as_i64().map_or("<none>".into(), human), status)
        }
        "clustertrustbundles" => row!(name, or(&spec["signerName"], "<none>")),
        "podcertificaterequests" => {
            let state = list(&st["conditions"]).map(|c| s(&c["type"])).filter(|t| matches!(*t, "Issued" | "Denied" | "Failed")).last().unwrap_or("Pending");
            row!(name, s(&spec["podName"]), s(&spec["serviceAccountName"]), s(&spec["nodeName"]), s(&spec["signerName"]), state, labels(&spec["unverifiedUserAnnotations"]))
        }
        "validatingwebhookconfigurations" | "mutatingwebhookconfigurations" => row!(name, len(&o["webhooks"]), age),
        "validatingadmissionpolicies" | "mutatingadmissionpolicies" => {
            let of = if store == "validatingadmissionpolicies" { "validations" } else { "mutations" };
            let k = &spec["paramKind"];
            row!(name, len(&spec[of]), if k.is_null() { "<unset>".into() } else { format!("{}/{}", s(&k["apiVersion"]), s(&k["kind"])) }, age)
        }
        "validatingadmissionpolicybindings" | "mutatingadmissionpolicybindings" => {
            let p = &spec["paramRef"];
            let param = match (s(&p["name"]), p["selector"].is_null()) {
                ("", true) => "<unset>".to_string(),
                ("", false) => selector(&p["selector"]),
                (x, _) => format!("{}/{x}", or(&p["namespace"], "*")),
            };
            row!(name, s(&spec["policyName"]), param, age)
        }
        "resourceclaims" => {
            let state = match (deleted, !st["allocation"].is_null(), len(&st["reservedFor"]) > 0) {
                (false, false, _) => "pending",
                (true, false, _) => "deleted",
                (false, true, false) => "allocated",
                (false, true, true) => "allocated,reserved",
                (true, true, false) => "deleted,allocated",
                (true, true, true) => "deleted,allocated,reserved",
            };
            row!(name, state, age)
        }
        "resourceslices" => row!(name, s(&spec["nodeName"]), s(&spec["driver"]), s(&spec["pool"]["name"]), age),
        "devicetaintrules" => {
            let t = &spec["taint"];
            row!(name, s(&t["key"]), s(&t["value"]), s(&t["effect"]), if t["timeAdded"].is_null() { String::new() } else { since(&t["timeAdded"]) }, age)
        }
        "storageversionmigrations" => {
            let (r, state) = (&spec["resource"], list(&st["conditions"]).filter(|c| c["status"] == "True").map(|c| s(&c["type"])).filter(|t| matches!(*t, "Running" | "Failed" | "Succeeded")).last());
            row!(name, match s(&r["group"]) { "" => s(&r["resource"]).to_string(), g => format!("{}.{g}", s(&r["resource"])) }, state.unwrap_or("Unknown"))
        }
        "flowschemas" => row!(name, s(&spec["priorityLevelConfiguration"]["name"]), n(&spec["matchingPrecedence"]), or(&spec["distinguisherMethod"]["type"], "<none>"), age,
            condition(st, "Dangling").map_or("?", |c| s(&c["status"]))),
        "prioritylevelconfigurations" => {
            let (l, none) = (&spec["limited"], json!("<none>"));
            let q = &l["limitResponse"]["queuing"];
            let num = |v: &Value| if v.is_null() { none.clone() } else { v.clone() };
            row!(name, s(&spec["type"]), num(&l["nominalConcurrencyShares"]), num(&q["queues"]), num(&q["handSize"]), num(&q["queueLengthLimit"]), age)
        }
        "apiservices" => {
            let svc = &spec["service"];
            let available = condition(st, "Available").map_or("Unknown".to_string(), |c| match (s(&c["status"]), s(&c["reason"])) {
                ("True", _) => "True".into(),
                (x, "") => x.into(),
                (x, why) => format!("{x} ({why})"),
            });
            row!(name, if svc.is_null() { "Local".into() } else { format!("{}/{}", s(&svc["namespace"]), s(&svc["name"])) }, available, age)
        }
        "roles" | "clusterroles" | "limitranges" | "csistoragecapacities" | "customresourcedefinitions" => row!(name, o["metadata"]["creationTimestamp"].clone()),
        _ => row!(name, age),
    }
}

/// A pod's line: what its containers wait for or ended with says more than its phase.
fn pod(o: &Value) -> Value {
    let (meta, spec, st) = (&o["metadata"], &o["spec"], &o["status"]);
    let sidecar = |name: &Value| list(&spec["initContainers"]).any(|c| c["name"] == *name && c["restartPolicy"] == "Always");
    let total = len(&spec["containers"]) + list(&spec["initContainers"]).filter(|c| c["restartPolicy"] == "Always").count() as i64;
    let phase = s(&st["phase"]);
    let mut status = or(&st["reason"], phase).to_string();
    if condition(st, "PodScheduled").is_some_and(|c| c["reason"] == "SchedulingGated") {
        status = "SchedulingGated".into();
    }
    // Why a container ended: its reason, else its signal, else its exit code.
    let ended = |t: &Value| match (s(&t["reason"]), n(&t["signal"])) {
        ("", 0) => format!("ExitCode:{}", n(&t["exitCode"])),
        ("", sig) => format!("Signal:{sig}"),
        (why, _) => why.to_string(),
    };
    // Restarts, and when the last was: of the sidecars, of every init container, of the rest.
    let add = |sum: &mut (i64, i64), c: &Value| {
        sum.0 += n(&c["restartCount"]);
        if let Some(t) = c["lastState"]["terminated"]["finishedAt"].as_str() {
            sum.1 = sum.1.max(util::epoch(t));
        }
    };
    let (mut restarts, mut of_sidecars, mut ready, mut starting) = ((0, 0), (0, 0), 0, false);
    for (i, c) in list(&st["initContainerStatuses"]).enumerate() {
        add(&mut restarts, c);
        let (side, state) = (sidecar(&c["name"]), &c["state"]);
        if side {
            add(&mut of_sidecars, c);
        }
        if !state["terminated"].is_null() && n(&state["terminated"]["exitCode"]) == 0 {
            continue;
        }
        if side && c["started"] == true {
            ready += (c["ready"] == true) as i64;
            continue;
        }
        status = match s(&state["waiting"]["reason"]) {
            _ if !state["terminated"].is_null() => format!("Init:{}", ended(&state["terminated"])),
            "" | "PodInitializing" => format!("Init:{i}/{}", len(&spec["initContainers"])),
            why => format!("Init:{why}"),
        };
        starting = true;
        break;
    }
    if !starting || is(st, "Initialized") {
        restarts = of_sidecars;
        let (mut running, mut failed) = (false, String::new());
        for c in st["containerStatuses"].as_array().into_iter().flatten().rev() {
            add(&mut restarts, c);
            let (state, waits) = (&c["state"], s(&c["state"]["waiting"]["reason"]));
            if !waits.is_empty() {
                status = waits.into();
            } else if !state["terminated"].is_null() {
                status = ended(&state["terminated"]);
                if n(&state["terminated"]["exitCode"]) != 0 {
                    failed = status.clone();
                }
            } else if c["ready"] == true && !state["running"].is_null() {
                running = true;
                ready += 1;
            }
        }
        if status == "Completed" {
            if running && is(st, "Ready") {
                status = "Running".into();
            } else if !failed.is_empty() {
                status = failed;
            } else if running {
                status = "NotReady".into();
            }
        }
    }
    if !meta["deletionTimestamp"].is_null() {
        if st["reason"] == "NodeLost" {
            status = "Unknown".into();
        } else if !matches!(phase, "Succeeded" | "Failed") {
            status = "Terminating".into();
        }
    }
    let restarts = match restarts {
        (r, last) if r > 0 && last > 0 => format!("{r} ({} ago)", human(util::unix() - last)),
        (r, _) => r.to_string(),
    };
    let gates = len(&spec["readinessGates"]);
    let open = list(&spec["readinessGates"]).filter(|g| is(st, s(&g["conditionType"]))).count();
    row!(s(&meta["name"]), format!("{ready}/{total}"), status, restarts, since(&meta["creationTimestamp"]), or(&st["podIPs"][0]["ip"], or(&st["podIP"], "<none>")),
        or(&spec["nodeName"], "<none>"), or(&st["nominatedNodeName"], "<none>"), if gates == 0 { "<none>".into() } else { format!("{open}/{gates}") })
}

fn event(o: &Value) -> Value {
    let when = |v: &Value, or: &str| if v.is_null() { or.to_string() } else { since(v) };
    let began = when(&o["firstTimestamp"], &since(&o["eventTime"]));
    let series = &o["series"];
    let (last, count) = if series.is_null() { (when(&o["lastTimestamp"], &began), n(&o["count"]).max(1)) } else { (since(&series["lastObservedTime"]), n(&series["count"])) };
    let of = &o["involvedObject"];
    let kind = s(&of["kind"]).to_lowercase();
    let from = or(&o["source"]["component"], s(&o["reportingComponent"]));
    let from = match or(&o["source"]["host"], s(&o["reportingInstance"])) { "" => from.to_string(), at => format!("{from}, {at}") };
    row!(last, s(&o["type"]), s(&o["reason"]), match s(&of["name"]) { "" => kind, name => format!("{kind}/{name}") }, s(&of["fieldPath"]), from, s(&o["message"]).trim(), began, count, s(&o["metadata"]["name"]))
}

/// An autoscaler's metrics, what each is over what it should be: the first two, and how many more.
fn metrics(specs: &Value, now: &Value) -> String {
    if len(specs) == 0 {
        return "<none>".into();
    }
    let all: Vec<String> = list(specs).enumerate().map(|(i, m)| {
        let kind = s(&m["type"]);
        let field = match kind { "External" => "external", "Pods" => "pods", "Object" => "object", "Resource" => "resource", "ContainerResource" => "containerResource", _ => return "<unknown type>".into() };
        let (want, cur) = (&m[field]["target"], &now[i][field]["current"]);
        let over = |f: &str| format!("{}/{}", if cur[f].is_null() { "<unknown>".into() } else { text(&cur[f]) }, text(&want[f]));
        match (field, want["averageValue"].is_null()) {
            ("external" | "object", false) => format!("{} (avg)", over("averageValue")),
            ("external" | "object", true) => over("value"),
            ("pods", _) => over("averageValue"),
            (_, false) => format!("{}: {}", s(&m[field]["name"]), over("averageValue")),
            _ => {
                let pct = |v: &Value, or: &str| v.as_i64().map_or(or.to_string(), |p| format!("{p}%"));
                format!("{}: {}/{}", s(&m[field]["name"]), pct(&cur["averageUtilization"], "<unknown>"), pct(&want["averageUtilization"], "<auto>"))
            }
        }
    }).collect();
    first(&all, 2, ", ")
}

fn n(v: &Value) -> i64 {
    v.as_i64().unwrap_or(0)
}

/// How many entries a list or a map has.
fn len(v: &Value) -> i64 {
    v.as_array().map_or_else(|| v.as_object().map_or(0, |m| m.len()), Vec::len) as i64
}

fn list(v: &Value) -> impl Iterator<Item = &Value> {
    v.as_array().into_iter().flatten()
}

fn or<'a>(v: &'a Value, other: &'a str) -> &'a str {
    v.as_str().filter(|x| !x.is_empty()).unwrap_or(other)
}

/// A quantity or an int-or-string as it is written.
fn text(v: &Value) -> String {
    v.as_str().map_or_else(|| v.to_string(), String::from)
}

fn condition<'a>(st: &'a Value, kind: &str) -> Option<&'a Value> {
    list(&st["conditions"]).find(|c| c["type"] == kind)
}

fn is(st: &Value, kind: &str) -> bool {
    condition(st, kind).is_some_and(|c| c["status"] == "True")
}

/// The first `max` of a list, and how many more there are.
fn first(l: &[String], max: usize, by: &str) -> String {
    match l.len() {
        c if c > max => format!("{} + {} more...", l[..max].join(by), c - max),
        _ => l.join(by),
    }
}

/// The names and the images of a pod template's containers.
fn containers(template: &Value) -> (String, String) {
    let all = |f: &str| list(&template["spec"]["containers"]).map(|c| s(&c[f])).collect::<Vec<_>>().join(",");
    (all("name"), all("image"))
}

fn labels(v: &Value) -> String {
    let mut l: Vec<String> = v.as_object().into_iter().flatten().map(|(k, v)| format!("{k}={}", s(v))).collect();
    l.sort();
    if l.is_empty() { "<none>".into() } else { l.join(",") }
}

/// A label selector, as `kubectl get -l` takes it.
fn selector(v: &Value) -> String {
    let mut l: Vec<(&str, String)> = v["matchLabels"].as_object().into_iter().flatten().map(|(k, v)| (k.as_str(), format!("{k}={}", s(v)))).collect();
    for e in list(&v["matchExpressions"]) {
        let k = s(&e["key"]);
        let mut values: Vec<&str> = list(&e["values"]).map(s).collect();
        values.sort();
        l.push((k, match s(&e["operator"]) {
            "In" => format!("{k} in ({})", values.join(",")),
            "NotIn" => format!("{k} notin ({})", values.join(",")),
            "DoesNotExist" => format!("!{k}"),
            _ => k.to_string(),
        }));
    }
    l.sort_by_key(|(k, _)| *k);
    if l.is_empty() { "<none>".into() } else { l.into_iter().map(|(_, x)| x).collect::<Vec<_>>().join(",") }
}

/// The addresses a load balancer gave a Service or an Ingress.
fn balancer(st: &Value) -> Vec<&str> {
    let all: BTreeSet<&str> = list(&st["loadBalancer"]["ingress"]).map(|i| or(&i["ip"], s(&i["hostname"]))).filter(|a| !a.is_empty()).collect();
    all.into_iter().collect()
}

fn size(capacity: &Value) -> String {
    if capacity["storage"].is_null() { "0".into() } else { text(&capacity["storage"]) }
}

fn access_modes(v: &Value) -> String {
    [("ReadWriteOnce", "RWO"), ("ReadOnlyMany", "ROX"), ("ReadWriteMany", "RWX"), ("ReadWriteOncePod", "RWOP")].iter()
        .filter(|(long, _)| list(v).any(|m| m == long)).map(|(_, short)| *short).collect::<Vec<_>>().join(",")
}

/// How long ago a time was.
fn since(v: &Value) -> String {
    v.as_str().filter(|t| !t.is_empty()).map_or("<unknown>".into(), |t| human(util::unix() - util::epoch(t)))
}

/// A duration as Kubernetes writes it: the shorter, the finer.
fn human(secs: i64) -> String {
    let two = |a: i64, x: &str, b: i64, y: &str| if b == 0 { format!("{a}{x}") } else { format!("{a}{x}{b}{y}") };
    let (m, h) = (secs / 60, secs / 3600);
    match secs {
        i64::MIN..=-2 => "<invalid>".into(),
        -1 => "0s".into(),
        0..=119 => format!("{secs}s"),
        _ if m < 10 => two(m, "m", secs % 60, "s"),
        _ if m < 180 => format!("{m}m"),
        _ if h < 8 => two(h, "h", m % 60, "m"),
        _ if h < 48 => format!("{h}h"),
        _ if h < 24 * 8 => two(h / 24, "d", h % 24, "h"),
        _ if h < 24 * 365 * 2 => format!("{}d", h / 24),
        _ if h < 24 * 365 * 8 => two(h / 24 / 365, "y", h / 24 % 365, "d"),
        _ => format!("{}y", h / 24 / 365),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::obj;

    /// The table of one object, as kubectl would show it with `-o wide`: its column, its cell.
    fn shown(kind: &str, o: Value) -> Vec<(String, String)> {
        let t = table(obj::res(kind), &[o], 1, None);
        let (cols, cells) = (t["columnDefinitions"].as_array().unwrap(), t["rows"][0]["cells"].as_array().unwrap());
        assert_eq!(cols.len(), cells.len(), "{kind}");
        cols.iter().zip(cells).map(|(c, x)| (s(&c["name"]).to_string(), text(x))).collect()
    }

    fn cell(kind: &str, o: &Value, column: &str) -> String {
        shown(kind, o.clone()).into_iter().find(|(c, _)| c == column).unwrap().1
    }

    /// Every built-in kind has a cell for each of its columns, whatever its objects lack.
    #[test]
    fn a_cell_for_each_column() {
        for res in obj::RES.iter().filter(|r| !r.review) {
            let t = table(res, &[json!({"metadata": {"name": "a"}})], 1, None);
            assert_eq!(t["columnDefinitions"].as_array().unwrap().len(), t["rows"][0]["cells"].as_array().unwrap().len(), "{}", res.name);
            assert!(t["rows"][0]["cells"].as_array().unwrap().contains(&json!("a")), "{}", res.name);
        }
    }

    #[test]
    fn a_claim_says_its_state_and_its_volume() {
        let mut c = json!({"metadata": {"name": "data", "creationTimestamp": util::now()}, "spec": {"storageClassName": "standard", "volumeMode": "Filesystem", "accessModes": ["ReadWriteOnce"],
            "resources": {"requests": {"storage": "1Gi"}}}, "status": {"phase": "Pending"}});
        let line = |c: &Value| shown("persistentvolumeclaims", c.clone()).into_iter().map(|(_, x)| x).collect::<Vec<_>>().join("|");
        assert_eq!(line(&c), "data|Pending||||standard|<unset>|0s|Filesystem");
        c["spec"]["volumeName"] = json!("pvc-1");
        c["status"] = json!({"phase": "Bound", "capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteMany", "ReadWriteOnce"]});
        assert_eq!(line(&c), "data|Bound|pvc-1|1Gi|RWO,RWX|standard|<unset>|0s|Filesystem");
        c["metadata"]["deletionTimestamp"] = json!(util::now());
        assert_eq!(cell("persistentvolumeclaims", &c, "Status"), "Terminating");
        let v = json!({"metadata": {"name": "pvc-1"}, "spec": {"capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOncePod"], "persistentVolumeReclaimPolicy": "Delete",
            "claimRef": {"namespace": "db", "name": "data"}, "storageClassName": "standard"}, "status": {"phase": "Released"}});
        assert_eq!(shown("persistentvolumes", v).into_iter().map(|(_, x)| x).collect::<Vec<_>>().join("|"), "pvc-1|1Gi|RWOP|Delete|Released|db/data|standard|<unset>||<unknown>|<unset>");
    }

    #[test]
    fn a_pod_says_what_its_containers_wait_for() {
        let status = |spec: Value, st: Value| {
            let p = json!({"metadata": {"name": "p"}, "spec": spec, "status": st});
            (cell("pods", &p, "Ready"), cell("pods", &p, "Status"), cell("pods", &p, "Restarts"))
        };
        let is = |a: (String, String, String), b: (&str, &str, &str)| assert_eq!((a.0.as_str(), a.1.as_str(), a.2.as_str()), b);
        let two = json!({"containers": [{"name": "a"}, {"name": "b"}]});
        let run = |ready: bool| json!({"name": "a", "ready": ready, "restartCount": 0, "state": {"running": {}}});
        let end = |code: i64, why: &str| json!({"name": "b", "restartCount": 0, "state": {"terminated": {"exitCode": code, "reason": why}}});
        let ready = json!([{"type": "Ready", "status": "True"}]);
        is(status(two.clone(), json!({"phase": "Running", "containerStatuses": [run(true), run(true)]})), ("2/2", "Running", "0"));
        // One of two is over: what the pod is depends on how it ended, and on whether the pod is Ready.
        is(status(two.clone(), json!({"phase": "Running", "conditions": ready, "containerStatuses": [run(true), end(0, "Completed")]})), ("1/2", "Running", "0"));
        is(status(two.clone(), json!({"phase": "Running", "containerStatuses": [run(true), end(0, "Completed")]})), ("1/2", "NotReady", "0"));
        is(status(two.clone(), json!({"phase": "Failed", "containerStatuses": [end(0, "Completed"), end(1, "Error")]})), ("0/2", "Error", "0"));
        is(status(two.clone(), json!({"phase": "Failed", "reason": "Evicted"})), ("0/2", "Evicted", "0"));
        is(status(two, json!({"phase": "Pending", "conditions": [{"type": "PodScheduled", "status": "False", "reason": "SchedulingGated"}]})), ("0/2", "SchedulingGated", "0"));
        // Init containers, one of them a sidecar.
        let init = json!({"initContainers": [{"name": "one"}, {"name": "side", "restartPolicy": "Always"}, {"name": "two"}], "containers": [{"name": "a"}]});
        let done = json!({"name": "one", "restartCount": 2, "state": {"terminated": {"exitCode": 0, "reason": "Completed"}}});
        let side = json!({"name": "side", "started": true, "ready": true, "restartCount": 1, "state": {"running": {}}});
        let wait = json!([{"name": "a", "restartCount": 0, "state": {"waiting": {"reason": "PodInitializing"}}}]);
        is(status(init.clone(), json!({"phase": "Pending", "initContainerStatuses": [done, side, {"name": "two", "state": {"running": {}}}], "containerStatuses": wait})), ("1/2", "Init:2/3", "3"));
        is(status(init.clone(), json!({"phase": "Pending", "initContainerStatuses": [{"name": "one", "restartCount": 4, "state": {"waiting": {"reason": "CrashLoopBackOff"}}}], "containerStatuses": wait})), ("0/2", "Init:CrashLoopBackOff", "4"));
        is(status(init.clone(), json!({"phase": "Pending", "initContainerStatuses": [{"name": "one", "state": {"terminated": {"exitCode": 3}}}], "containerStatuses": wait})), ("0/2", "Init:ExitCode:3", "0"));
        // Once they are done their restarts no longer count, the sidecar's do.
        is(status(init, json!({"phase": "Running", "initContainerStatuses": [done, side, {"name": "two", "state": {"terminated": {"exitCode": 0}}}], "containerStatuses": [run(true)]})), ("2/2", "Running", "1"));
    }

    #[test]
    fn a_duration_is_finer_when_it_is_short() {
        for (secs, shown) in [(-5, "<invalid>"), (-1, "0s"), (119, "119s"), (120, "2m"), (599, "9m59s"), (600, "10m"), (10799, "179m"), (10800, "3h"), (28799, "7h59m"), (28800, "8h"), (172799, "47h"),
            (172800, "2d"), (176400, "2d1h"), (691200, "8d"), (63071999, "729d"), (63072000, "2y"), (63158400, "2y1d"), (315360000, "10y")] {
            assert_eq!(human(secs), shown, "{secs} s");
        }
    }

    #[test]
    fn selectors_and_long_lists_are_kubectl_s() {
        let sel = json!({"matchLabels": {"b": "2", "a": "1"}, "matchExpressions": [{"key": "c", "operator": "NotIn", "values": ["y", "x"]}, {"key": "ab", "operator": "Exists"}, {"key": "z", "operator": "DoesNotExist"}]});
        assert_eq!((selector(&sel).as_str(), selector(&Value::Null).as_str()), ("a=1,ab,b=2,c notin (x,y),!z", "<none>"));
        let ends = json!({"metadata": {"name": "e"}, "subsets": [{"addresses": [{"ip": "10.0.0.1"}, {"ip": "10.0.0.2"}], "ports": [{"port": 80}, {"port": 443}]}]});
        assert_eq!(cell("endpoints", &ends, "Endpoints"), "10.0.0.1:80,10.0.0.2:80,10.0.0.1:443 + 1 more...");
        let hpa = json!({"metadata": {"name": "h"}, "spec": {"scaleTargetRef": {"kind": "Deployment", "name": "web"}, "maxReplicas": 9, "metrics": [
            {"type": "Resource", "resource": {"name": "cpu", "target": {"averageUtilization": 80}}}, {"type": "Pods", "pods": {"target": {"averageValue": "10"}}}, {"type": "External", "external": {"target": {"value": "5"}}}]},
            "status": {"currentMetrics": [{"type": "Resource", "resource": {"current": {"averageUtilization": 12}}}]}});
        assert_eq!(cell("horizontalpodautoscalers", &hpa, "Targets"), "cpu: 12%/80%, <unknown>/10 + 1 more...");
        let classes = [("old", "2026-01-01T00:00:00Z"), ("new", "2026-02-01T00:00:00Z")].map(|(name, at)| json!({"provisioner": "p", "metadata": {"name": name, "creationTimestamp": at, "annotations": {"storageclass.kubernetes.io/is-default-class": "true"}}}));
        let t = table(obj::res("storageclasses"), &classes, 1, None);
        assert_eq!((&t["rows"][0]["cells"][0], &t["rows"][1]["cells"][0]), (&json!("old"), &json!("new (default)")));
    }

    fn custom(columns: Value) -> &'static Res {
        let c = obj::Custom { store: "certs.e.io".into(), schema: Value::Null, storage: "v1".into(), conversion: Value::Null, versions: 1, columns: columns_of(&columns) };
        Box::leak(Box::new(Res { group: "e.io", name: "certs", kind: "Cert", custom: Some(Box::leak(Box::new(c))), ..*obj::res("pods") }))
    }

    #[test]
    fn a_custom_resource_shows_the_columns_its_definition_declares() {
        let ago = |s: i64| util::stamp(util::unix() - s);
        let res = custom(json!([
            {"name": "Ready", "type": "string", "jsonPath": ".status.conditions[?(@.type==\"Ready\")].status"},
            {"name": "Hosts", "type": "string", "jsonPath": ".spec.hosts", "description": "Its names", "priority": 1},
            {"name": "Days", "type": "integer", "format": "int32", "jsonPath": ".spec.days"},
            {"name": "Share", "type": "number", "jsonPath": ".spec.share"},
            {"name": "Paused", "type": "boolean", "jsonPath": ".spec.paused"},
            {"name": "Renewed", "type": "date", "jsonPath": ".status.renewed"},
            {"name": "Age", "type": "date", "jsonPath": ".metadata.creationTimestamp"}]));
        let one = json!({"metadata": {"name": "a", "creationTimestamp": ago(7300)}, "spec": {"hosts": ["a.e.io", "<b>"], "days": 90.7, "share": 0.5, "paused": false},
            "status": {"renewed": "yesterday", "conditions": [{"type": "Issuing", "status": "False"}, {"type": "Ready", "status": "True"}]}});
        let two = json!({"metadata": {"name": "b"}, "spec": {"days": "90", "hosts": null, "paused": "no"}, "status": {"renewed": "", "conditions": []}});
        let t = table(res, &[one, two], 1, None);
        assert_eq!(t["rows"][0]["cells"], json!(["a", "True", "[\"a.e.io\",\"\\u003cb\\u003e\"]", 90, 0.5, false, "<invalid>", "121m"]));
        assert_eq!(t["rows"][1]["cells"], json!(["b", null, "<no value>", null, null, null, "<unknown>", null]));
        assert_eq!(t["columnDefinitions"][0]["format"], "name");
        assert_eq!(t["columnDefinitions"][2], json!({"name": "Hosts", "type": "string", "format": "", "description": "Its names", "priority": 1}));
        assert_eq!(t["columnDefinitions"][3], json!({"name": "Days", "type": "integer", "format": "int32", "description": "Custom resource definition column (in JSONPath format): .spec.days", "priority": 0}));
        // None declared: its age. One whose path is none: those before it.
        let names = |columns: Value| table(custom(columns), &[], 1, None)["columnDefinitions"].as_array().unwrap().iter().map(|c| s(&c["name"]).to_string()).collect::<Vec<_>>();
        assert_eq!(names(Value::Null), ["Name", "Age"]);
        assert_eq!(names(json!([{"name": "A", "type": "string", "jsonPath": ".a"}, {"name": "B", "type": "string", "jsonPath": ".b["}, {"name": "C", "type": "string", "jsonPath": ".c"}])), ["Name", "A"]);
    }

    #[test]
    fn a_moment_is_read_with_its_zone() {
        let at = util::epoch("2026-12-25T12:00:00Z");
        for (t, want) in [("2026-12-25T12:00:00Z", Some(at)), ("2026-12-25T12:00:00.123456Z", Some(at)), ("2026-12-25T14:00:00+02:00", Some(at)), ("2026-12-25T06:30:00-05:30", Some(at)),
            ("2026-12-25", None), ("2026-12-25T12:00:00", None), ("2026-12-25 12:00:00Z", None), ("soon", None), ("2026-12-25T12:00:00+2", None)] {
            assert_eq!(moment(t), want, "{t}");
        }
    }

    #[test]
    fn a_row_carries_what_the_client_asked_for() {
        let pod = json!({"kind": "Pod", "metadata": {"name": "p"}, "status": {"startTime": "2026-01-01T00:00:00Z"}});
        let object = |include| table(obj::res("pods"), &[pod.clone()], 1, include)["rows"][0]["object"].take();
        assert_eq!((object(Some("Object")), object(Some("None"))), (pod.clone(), Value::Null));
        assert_eq!(object(None), json!({"kind": "PartialObjectMetadata", "apiVersion": "meta.k8s.io/v1", "metadata": {"name": "p"}}));
    }
}
