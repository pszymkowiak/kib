# Formats: YAML, JSON, TOML, TOON

Objects can be written in any of four formats. `kib apply -f FILE|DIR|-`
(server-side apply against kib or any Kubernetes, `--server URL` or a
kubeconfig) prints `created`, `configured` or `unchanged` for each;
`kib convert -f FILE --to yaml|json|toml|toon` rewrites them. The format comes
from the file's extension, `--from`, or how the text looks. The API server
reads bodies sent as `application/yaml`, `application/toml`,
`application/toon` (or `text/toon`), and answers in the format `Accept` asks
for first. Errors and watches stay JSON. Static pods may be `.toml` or `.toon`
files too.

```yaml
apiVersion: v1
kind: ConfigMap
metadata: {name: web}
data: {port: "8080"}
```
```json
{"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "web"}, "data": {"port": "8080"}}
```
```toml
apiVersion = "v1"
kind = "ConfigMap"
[metadata]
name = "web"
[data]
port = "8080"
```
```
apiVersion: v1
kind: ConfigMap
metadata:
  name: web
data:
  port: "8080"
```

That last one is TOON. Arrays get a length and, when their objects are all
flat, a table: `ports[2]{containerPort,protocol}:` then one `80,TCP` row per
item. You can put several objects in one file: YAML documents (`---`), a JSON
array or `List`, or a top-level `objects` array in any format (`[[objects]]`
tables in TOML, `objects[N]:` in TOON). TOML has no null, so a null field is
left out. A TOON file with no array looks like YAML; give it the `.toon`
extension (or `--from toon`) so an empty object is not read as YAML's null.
`kib apply` merges what the file gives into what the server holds. On a kib
server, a field taken out of the file stays: kib's server-side apply keeps no
managed fields to know it was kib's. Kubernetes keeps them, so there the field
is removed.
