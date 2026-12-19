# Contributing

Thanks for helping. kib is one Rust binary; the bar for a change is that it keeps kib
conformant and small.

## Before a pull request

```
cargo test --release            # unit tests
hack/cluster.sh up 3            # a 3-node kib cluster in Docker (needs Docker)
hack/conformance.sh             # the Kubernetes conformance suite against it, if you touch the API or the node
hack/cluster.sh down
```

- Keep changes focused: one behaviour per pull request, with a test showing it.
- Match upstream Kubernetes behaviour: when kib differs, say why in the code and the docs.
- No new dependency without a reason in the pull request.
- Numbers in docs and the README are measured, with the machine stated; no estimates.

## Reporting a bug

Open an issue with the kib version (`kib version`), the command or manifest, what you
expected and what happened, and the node's log (`journalctl -u kib-node`) around it.
Security issues go through [SECURITY.md](SECURITY.md), not issues.

## License

Contributions are under the Apache License 2.0, as the rest of kib ([LICENSE](LICENSE)).
