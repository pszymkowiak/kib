# Packaging and releases

Merging `dev` into `main` publishes a release (`.github/workflows/cd.yml`, [CONTRIBUTING.md](../CONTRIBUTING.md)),
as Terraform and kubectl publish theirs:

| What | Where | How users get it |
|---|---|---|
| Static binaries, x86_64 and arm64 (musl) | GitHub release, with `SHA256SUMS` | `curl -L …/kib-X.Y.Z-linux-amd64.tar.gz \| tar xz` |
| macOS binaries, arm64 and x86_64 (client and control plane) | GitHub release, with `SHA256SUMS` | `curl -L …/kib-X.Y.Z-darwin-arm64.tar.gz \| tar xz` |
| `.deb` (Debian, Ubuntu) | signed APT repository on GitHub Pages | `apt install kib` |
| `.rpm` (RHEL, Fedora, Rocky, Alma, openSUSE) | signed YUM repository on GitHub Pages | `dnf install kib` |
| `.apk` (Alpine), Arch package | GitHub release | `apk add --allow-untrusted kib-*.apk`, `pacman -U kib-*.pkg.tar.zst` |
| Node image, amd64 and arm64 | `ghcr.io/<owner>/kib-node` | `docker run --privileged …` (see `hack/cluster.sh`) |
| Homebrew formula (Linux, macOS) | the [homebrew-tap](https://github.com/pszymkowiak/homebrew-tap) repository | `brew install pszymkowiak/tap/kib` |

Or with the script, which needs no package repository and starts the services:
`curl -fsSL https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh | sudo sh` (see
[docs/install.md](../docs/install.md)). It carries copies of `packaging/systemd/*.service` and
`packaging/*.toon` (a unit test keeps them equal) and installs `/usr/local/bin/kib`.

The packages install `/usr/bin/kib`, the systemd units `kib-server` and `kib-node`, and
`/etc/kib/kib.toon` and `/etc/kib/node.toon` (kept on upgrade).

APT:

    curl -fsSL https://<owner>.github.io/kib/kib.gpg | sudo gpg --dearmor -o /usr/share/keyrings/kib.gpg
    echo "deb [signed-by=/usr/share/keyrings/kib.gpg] https://<owner>.github.io/kib/apt stable main" | sudo tee /etc/apt/sources.list.d/kib.list
    sudo apt update && sudo apt install kib

YUM/DNF (dnf 4: RHEL, Rocky and Alma 8 and 9, Fedora up to 40):

    sudo dnf config-manager --add-repo https://<owner>.github.io/kib/rpm/kib.repo
    sudo dnf install kib

DNF 5 (Fedora 41 and later), whose `config-manager` takes a subcommand:

    sudo dnf config-manager addrepo --from-repofile=https://<owner>.github.io/kib/rpm/kib.repo
    sudo dnf install kib

The APT and YUM repositories are served since 0.5.65. The Homebrew formula is not made here: the tap
looks for kib's latest release every hour, verifies its signature, and updates itself.

Secrets the workflow needs (each step is skipped without its secret): `GPG_PRIVATE_KEY` and
`GPG_PASSPHRASE` to sign the repositories.

macOS: the node (`kib node`, `kib serve`, `kib pull`) uses Linux namespaces, cgroups,
mounts and crun, so those modules build only for Linux (`#[cfg(target_os = "linux")]`
in `src/main.rs`); on macOS the commands say they need Linux and exit 1. What is left
is the client (`kib tui`, `kib apply`, `kib convert`, `kib version`) and the control
plane (`kib server`: API, store, scheduler, controllers), built natively on a
`macos-15` runner for both architectures and signed ad hoc. On Linux nothing changes.
CI's `macos` job builds and runs it on every push. From Linux, without an Apple
toolchain, `cargo check --release --target aarch64-apple-darwin` (or `x86_64-apple-darwin`)
works once `CC_<target>` names a stand-in compiler for the C code of ring and mimalloc
that writes empty objects: a check never links them.

Windows (winget) would need the same for its own system calls; not done.

## Repository signing key

`kib-archive-keyring.asc` is the public GPG key the APT and YUM repositories are signed with
(fingerprint `C1DE 6413 7555 7A07 DBA7  D021 3553 E2BA D499 01DB`). Its private key is the
GitHub secret `GPG_PRIVATE_KEY`, kept by the owner out of the repository.
