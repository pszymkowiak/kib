# Security

kib runs workloads as root on its nodes and holds a cluster's secrets: please report a
vulnerability privately, never in a public issue.

## Reporting

Use GitHub's private vulnerability reporting: the repository's **Security** tab, then
**Report a vulnerability**. Say what is affected (version, component: API server, node,
runtime, self-update), how to reproduce it, and its impact as you see it.

You get an answer within 7 days. A fix is released as a patch version; the advisory is
published once the fix is out, crediting you unless you ask otherwise.

## Supported versions

Only the latest release gets security fixes. kib updates itself daily to signed releases
([docs/update.md](docs/update.md)), so installations reach a fix without anyone acting.

## What kib itself protects

- Releases are signed (Ed25519); kib's self-update refuses an unsigned or altered one.
- The API refuses to listen beyond loopback without TLS and a token.
- The usage report never carries anything you named, private images, addresses or contents ([TELEMETRY.md](TELEMETRY.md)).
