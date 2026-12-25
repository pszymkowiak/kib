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

## Branches

- **`dev`** takes the pull requests. Each merge publishes a pre-release for Linux, `vX.Y.Z-rc.N`
  (the ten latest are kept), and every night the conformance suite runs on it.
- **`main`** is what users run: merging `dev` into it publishes the release, for every platform,
  and nodes update themselves to it. Nothing else is merged there, but a `hotfix/…` branch that
  cannot wait for `dev`.
- A pull request that changes something for users adds its lines to `NEXT.md`, the notes of the
  next release. The version is already the next one on `dev`: leave it, or set a larger one with
  `hack/version.sh X.Y.Z`.

## Reporting a bug

Open an issue with the kib version (`kib version`), the command or manifest, what you
expected and what happened, and the node's log (`journalctl -u kib-node`) around it.
Security issues go through [SECURITY.md](SECURITY.md), not issues.

## License

Contributions are under the Apache License 2.0, as the rest of kib ([LICENSE](LICENSE)).
