# Self-update

kib updates itself once a day, on by default. One line in the setup's configuration turns it
off (`/etc/kib/kib.toon`, `/etc/kib/node.toon`):

```
auto-update: off
```

or `--auto-update off` on the command line, or `KIB_AUTO_UPDATE=0` in the environment (the
unit's `Environment=`). Nothing else changes: `kib update --check` and `kib update --now` still
work by hand.

## How it works

1. **When.** Each installation draws a minute of the day (UTC) once and keeps it in
   `<dir>/update/state.json` (`--dir`, default `/var/lib/kib`): a fleet does not update, nor
   restart, at the same time. A kib started after that minute waits for the next day: a fleet
   rebooting does not update on the way up.
2. **What.** It lists the releases (`https://api.github.com/repos/pszymkowiak/kib/releases`,
   drafts and pre-releases left out) and takes the highest version its channel allows that is
   not skipped here:

   | `update-channel` | takes |
   |---|---|
   | `patch` | x.y.z to x.y.(z+n) only |
   | `minor` (default) | x.y.z to x.(y+n).*: never a new major version |
   | `latest` | any newer version |

   It never goes back to an older version.
3. **Only when healthy.** Every kib server or node writes its health every 5 s to
   `/run/kib/health/<pid>.json` (version, role, unit, binary, whether the API's `/readyz`
   answers 200 or the node's Lease was renewed in the last 40 s). The update waits for another
   day unless every kib running the same binary here is healthy: what fails afterwards is then
   the new version's. A node that never registers (static pods only, no API server) never
   reports healthy, so never updates itself.
4. **Download and verification.** `kib-<v>-linux-<arch>.tar.gz`, `SHA256SUMS` and
   `SHA256SUMS.sig` from the release. The Ed25519 signature of `SHA256SUMS` must check with the
   public key compiled into the running binary, then the archive's SHA-256 must be the one
   `SHA256SUMS` lists; then the new binary must run and say `kib <v>`. Anything else (unsigned,
   bad signature, tampered archive, wrong version) is refused: a warning, and another try the
   next day.
5. **Switch.** The new binary goes next to the old one, as the installation is laid out:

   | the service starts | the new binary | the old one |
   |---|---|---|
   | `/usr/bin/kib`, `/usr/local/bin/kib` (a file) | renamed over it, atomically | kept as `kib.previous` |
   | `/usr/local/bin/kib-0.5.38` (a versioned name) | `/usr/local/bin/kib-<v>`; the unit's `ExecStart` (unit file or drop-in) changed, `systemctl daemon-reload` | left in place |
   | `/usr/local/bin/kib` -> `kib-0.5.38` (a link) | `kib-<v>` beside the target, the link changed atomically | left in place |

6. **Restart and health.** A guard, `kib update-guard`, running the *old* binary in a
   transient systemd unit of its own (`kib-update-guard-<time>`, see `journalctl -u
   'kib-update-guard-*'`), restarts the services (servers first, then nodes) and waits for each
   to report healthy on the new version within 120 s, and to stay so 10 s more. Pods keep
   running across the restart: kib takes them back, as on any restart (`KillMode=process` in
   kib-node.service; a `kib serve` in a unit that kills its whole cgroup on restart would lose
   them, update or not).
7. **Rollback.** Should one not report healthy in time (it exits at start, crash-loops, never
   becomes ready), the guard puts the old binary back (the rename, the unit's `ExecStart` or the
   link undone), restarts the services, waits for them healthy on the old version, and records
   the new version as skipped in `<dir>/update/state.json` (`skipped`): it is never tried
   again here; a later one is. To try it again, remove it from `skipped`.

kib not under systemd updates itself the same way, except that it execs the new binary (same
pid) and the guard is a process of its own; on a rollback it stops the new process and starts
the old binary with the same arguments.

Every step is logged at info (the check's result, the download, the verification, the switch,
the health, a rollback), and noted in `<dir>/update/history`.

## Commands and settings

```
kib update --check     what it would do: the kib running here, their health, the channel,
                       the version it would move to or why not, the versions skipped
kib update --now       do it now, with the same checks (for every kib server and node here)
```

Both read the settings of the kib running here (its configuration file's); those given on the
command line win. In the configuration files, each key is a flag without its dashes:

| key | default | |
|---|---|---|
| `auto-update` | on | `off` (or `false`) turns the daily update off |
| `update-channel` | `minor` | `patch`, `minor` or `latest` |
| `update-token-file` | | a GitHub token, sent to the releases API. Needed only while the repository is private; any read-only token for its contents |
| `update-url` | GitHub's API | where releases are listed, in GitHub's format (`tag_name`, `assets[].name`, `assets[].url`). For tests (a local release server) |

## Security model

- A release is taken only if `SHA256SUMS.sig` is an Ed25519 signature of `SHA256SUMS` by the
  release key, whose public half is compiled into kib (`RELEASE_KEY` in `src/update.rs`).
  Neither GitHub, a token, TLS nor the release server is trusted with that: a compromised
  release page, a man in the middle or a mirror cannot make kib run a binary the key did not sign.
- The private key never is in the repository: it is the GitHub secret `KIB_SIGNING_KEY` (the
  release workflow signs with it) and is kept by the owner in a secret manager.
- The release key's public half is `5IUqq9IwqDeAARtMFGS8f6m3ziIpY1bs0cf8xiEYDzM=`, compiled in from
  0.5.46; kibs before it have no key and never update themselves (they are updated once by hand).
  A build whose `RELEASE_KEY` is empty refuses to run the updater: "no release key compiled in".
- A build may compile in another public key with `KIB_UPDATE_PUBKEY=<base64>` at build time
  (test builds, a fork signing its own releases). Release builds do not set it.
- What it protects against is a forged release; not against the key's owner signing a bad
  one: health checks and the rollback cover a release that does not run.

## Pre-releases

Each change merged into `dev` is published as `vX.Y.Z-rc.N`, to try it before its release. No node
updates itself to one, whatever its channel. One is installed by its name
(`KIB_VERSION=X.Y.Z-rc.N`, [install.md](install.md)), and a kib installed so no longer updates
itself: put a release back the same way.

## The release key

Made once by the owner:

```
hack/sign-release.sh keygen ~/.config/kib/release-signing.pem   # prints the public key
gh secret set KIB_SIGNING_KEY < ~/.config/kib/release-signing.pem
```

Paste the printed public key as `RELEASE_KEY` in `src/update.rs`, commit, release: releases
from then on are signed by `.github/workflows/release.yml` (the step is skipped with a warning
while the secret is unset). Kibs before that release have no key and never update themselves:
they are updated once by hand.

A release made or re-made by hand is signed locally before its files are uploaded:

```
sha256sum kib-*.tar.gz ... > dist/SHA256SUMS
KIB_SIGNING_KEY=~/.config/kib/release-signing.pem hack/sign-release.sh dist
gh release upload vX.Y.Z dist/SHA256SUMS dist/SHA256SUMS.sig --clobber
```

`hack/sign-release.sh pubkey` prints the public key of `$KIB_SIGNING_KEY`.

## High availability

Servers of a replicated control plane (`--raft-peers`) update at their own random minutes. A
server does not update while its Raft group has no leader; the leader does not update while a
voter is not following it (restarting, or updating). A follower cannot see the other followers:
that two of them update within the same minutes is left to the random times, and each one's
restart is checked healthy (its `/readyz`) before the guard ends.

## Limits

- A machine rebooting during the 2 minutes of the health check loses the guard: the new
  version is then kept as it is, without its check (the next update notices the unfinished one
  after 15 minutes and forgets it).
- Versioned binaries (`kib-<v>`) of earlier versions are not removed.
- kib in a container (the `kib-node` image) does not update itself: the image sets
  `KIB_AUTO_UPDATE=0`; update the image.

## Testing it

A build with a test key: `KIB_UPDATE_PUBKEY=$(hack/sign-release.sh pubkey) cargo build ...`
with `KIB_SIGNING_KEY` a test key from `hack/sign-release.sh keygen`. A release server is any
HTTP server holding a `releases` file in GitHub's format whose assets' `url`s point at it, set
with `update-url`. `hack/update-e2e.sh` does it all in a systemd container.
