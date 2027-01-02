# Installing kib

`install.sh`, at the root of the repository, installs kib the way the k3s or rustup
scripts do, on Debian, Ubuntu, Fedora, RHEL, Rocky, Alma, openSUSE, Alpine and Arch, x86_64
or aarch64:

```sh
curl -fsSL https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh | sudo sh
```

or from a checkout: `sudo sh install.sh`. With no setting it makes a working single-host
cluster (the control plane and a node on this machine, the API on `127.0.0.1:6443`) and ends
with the command to use it:

```sh
sudo kubectl --kubeconfig /etc/kib/admin.kubeconfig get nodes
```

## What it does

Every step is printed as it runs; `--dry-run` prints them (the files' content too, secrets
excepted) and changes nothing:

```sh
curl -fsSL https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh | sh -s -- --dry-run
```

1. Refuses to set up a node where kubelet runs (`systemctl is-active kubelet`, or a kubelet
   process): two node agents would fight over the same pods, their network and volumes, and
   `kib node` refuses as well. `KIB_TAKE_OVER=1` writes `take-over: true` in `node.toon`
   (`kib node --take-over`) instead.
2. Installs what the node calls, with the distribution's package manager: `crun`, `iproute2`
   (`iproute` on Fedora/RHEL), `iptables`, and `openssl` for `KIB_TLS=self-signed`.
   `KIB_SKIP_DEPS=1` installs nothing and prints the command that would.
3. Reads the latest release from the GitHub API (or takes `KIB_VERSION`), downloads
   `kib-<version>-linux-<arch>.tar.gz`, `SHA256SUMS` and `SHA256SUMS.sig` from it. It checks
   the signature of `SHA256SUMS` with the release key (Ed25519, the key kib's self-update uses,
   [update.md](update.md)), then the archive's checksum, and refuses to install on a bad
   signature, a checksum mismatch, or a missing `SHA256SUMS`. The signature check needs
   OpenSSL 3, and releases before 0.5.46 are unsigned: then only the checksum is verified, and
   the script warns so. A release built without CI may have no
   arm64 archive: the script says so, with what the release has.
4. Installs `/usr/local/bin/kib` (`KIB_BIN_DIR`), by moving a new file over the old one.
5. Writes `/etc/kib/kib.toon` and `/etc/kib/node.toon` (the files the packages ship, see
   [packaging](../packaging/README.md)) and the units `kib-server` and `kib-node` in
   `/etc/systemd/system`, with `ExecStart` pointing at the installed binary. An existing
   `*.toon` is kept: `KIB_RECONFIGURE=1` replaces it (the old one saved as `.bak`).
6. Enables and starts the units (or restarts them, to run the new binary), unless
   `KIB_NO_START=1` or systemd does not run (then it prints the commands to run).
7. Writes `/etc/kib/admin.kubeconfig` (mode 600) for this host's API.

The script sends nothing anywhere but the requests to GitHub for the release. kib itself sends anonymous
usage statistics once a day ([TELEMETRY.md](../TELEMETRY.md)): `sudo kib telemetry off` stops them, and
`KIB_TELEMETRY=off` in the script's environment does it before the first start.

## Settings

All are environment variables, all optional. With `curl … | sudo sh`, put them after `sudo`:
`curl … | sudo KIB_ROLE=server KIB_TLS=self-signed sh`.

| Variable | Default | |
|---|---|---|
| `KIB_ROLE` | `serve` | `serve`: control plane and node on this host; `server`: control plane only; `node`: join a control plane |
| `KIB_VERSION` | latest | a release, `0.5.75` or `v0.5.75` |
| `KIB_BIN_DIR` | `/usr/local/bin` | where the binary goes |
| `KIB_SKIP_DEPS` | | `1`: install no package, only say what lacks |
| `KIB_ISCSI` | | `1`: also install and start `iscsid` (`open-iscsi`), for CSI drivers such as Longhorn |
| `KIB_NO_START` | | `1`: write everything, start nothing |
| `KIB_RECONFIGURE` | | `1`: replace existing `/etc/kib/*.toon` (the old ones kept as `.bak`; usage statistics turned off stay off) |
| `KIB_TAKE_OVER` | | `1`: set up the node although kubelet runs here |
| `KIB_TLS` | | `self-signed`: listen on `0.0.0.0:6443` with TLS and a token (server, serve) |
| `KIB_SANS` | | more names or addresses for the server certificate, comma-separated |
| `KIB_SERVER` | | node: the control plane's URL, required |
| `KIB_JOIN_KEY`, `KIB_JOIN_KEY_FILE` | | node: a join key, which lets a machine in as a node and nothing more ([join-keys.md](join-keys.md)): `sudo kib token create` on the server |
| `KIB_TOKEN`, `KIB_TOKEN_FILE` | | node: instead, the administrator's token (the server's `/etc/kib/token`): whoever takes the machine then has the whole cluster |
| `KIB_CA`, `KIB_CA_FILE` | | node: the CA of the server's certificate, PEM or its base64 |
| `KIB_NODE_NAME` | the hostname | node name |
| `KIB_NODE_ADDRESS` | this host's address toward the server | the address the node reports |
| `KIB_GITHUB_TOKEN` | | only while the repository is private: a token for the API and the download |
| `KIB_REPO` | `pszymkowiak/kib` | another fork's releases |

## A cluster of several machines

kib refuses to serve its API beyond loopback without TLS and a token (anyone who reaches it
could run code on the host). `KIB_TLS=self-signed` makes both with openssl in `/etc/kib`:
a CA (`ca.pem`, kept on later runs so the nodes keep trusting it), a server certificate for
the host's names and addresses, those of the `kubernetes` Service (`10.96.0.1`,
`kubernetes.default.svc`…, by which pods reach the API) and `KIB_SANS`, and a token. On the first
machine:

```sh
curl -fsSL https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh | sudo KIB_TLS=self-signed sh
```

It ends with the exact command a machine joins with as a node. It holds a **join key**, good for
24 hours, with which a machine can become a node and nothing else ([join-keys.md](join-keys.md));
`sudo kib token create --print-join-command` on the server makes another:

```sh
curl -fsSL https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh | sudo KIB_ROLE=node KIB_SERVER=https://192.168.1.10:6443 KIB_JOIN_KEY=… KIB_CA=… KIB_VERSION=0.5.68 sh
```

The node gets a certificate of its own (`/var/lib/kib/node.pem`), renews it by itself, and the
script then deletes the key from the machine. A node installed with `KIB_TOKEN` before 0.5.68 keeps
working; [join-keys.md](join-keys.md#moving-a-cluster-made-before) takes the administrator's token
off it.

A node without `KIB_SERVER` is refused; with an `https://` server it needs a key. Without
a CA it checks the server's certificate against the system's CAs (a certificate of your own,
from a public CA).

**Installed with 0.5.70 or before.** The certificate did not name the `kubernetes` Service: a pod
that checks it, as the clients of operators and controllers do, refuses the API (`x509: certificate is
valid for …, not 10.96.0.1`). kib's updates do not change certificates; the server's log says it as
it starts. Run the same line again on the server, `KIB_TLS=self-signed` included (and `KIB_ROLE=server`
if it was given): the certificate is made again, signed by the same CA, with every name it had. The
token, the configuration and the nodes stay as they are, and running pods keep running while kib
restarts. After a change of `service-network` or `cluster-domain`, the same.

A server installed without TLS is opened later with
`KIB_TLS=self-signed KIB_RECONFIGURE=1`. With a certificate of your own, set `tls-cert`,
`tls-key` and `token-file` in `/etc/kib/kib.toon` instead.

To survive the loss of that first machine, three of them share the control plane:
`sudo kib promote` on it, then on two of its nodes ([ha.md](ha.md#growing-from-one-server-to-several)).

## Uninstall

```sh
curl -fsSL https://raw.githubusercontent.com/pszymkowiak/kib/main/install.sh | sudo sh -s -- --uninstall
```

(or `KIB_UNINSTALL=1`) stops and removes the units, the binary and `/etc/kib`. It keeps
`/var/lib/kib` (the state, images and pod data) and the pods' containers, which outlive the
node agent: `KIB_PURGE=1` also stops those, unmounts what is mounted under `/var/lib/kib`,
deletes it, and removes the pods' network namespaces, the `kib0` and `kib0-net` interfaces and the iptables and
nftables rules kib made. Without it the rules stay, as the pods do.

## Windows

kib runs on Windows inside WSL 2, in a distribution with systemd (Ubuntu has it on): the same
line, typed in its terminal. From Windows, `kubectl.exe` and a browser reach the API and the
NodePorts on `127.0.0.1`.

WSL stops a distribution that nobody uses, 15 seconds after its last terminal closes, and kib with
it: its pods start again when it is opened. To keep it running, in `%UserProfile%\.wslconfig`
([Microsoft's reference](https://learn.microsoft.com/en-us/windows/wsl/wsl-config)):

```ini
[general]
instanceIdleTimeout=-1
```

then `wsl --shutdown`, which stops every distribution, for WSL to read it.

All the distributions of a machine share one network: kib's bridge and iptables rules are seen from
the others, and stay after `wsl --unregister`. Uninstall kib first, with `KIB_PURGE=1`.

## Packages

The same units and configuration come as `.deb`, `.rpm`, `.apk` and Arch packages, in signed
APT and YUM repositories: see [packaging](../packaging/README.md).
They install the binary in `/usr/bin` and start nothing.

With Homebrew, on macOS and Linux: `brew install pszymkowiak/tap/kib`. It installs the binary alone,
without units nor configuration.
