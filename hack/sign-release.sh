#!/bin/sh
# Signs a release's SHA256SUMS for kib's self-update (docs/update.md): an Ed25519 signature,
# the raw 64 bytes in base64, written to SHA256SUMS.sig beside it. kib checks it with the
# public key compiled into it (RELEASE_KEY in src/update.rs) before taking any release.
#
#   hack/sign-release.sh keygen KEYFILE   makes a key pair: the private key in KEYFILE (keep it
#                                         out of the repository), the public key printed, to
#                                         paste as RELEASE_KEY
#   hack/sign-release.sh pubkey           prints the public key of $KIB_SIGNING_KEY
#   hack/sign-release.sh DIR|SHA256SUMS   signs DIR/SHA256SUMS with $KIB_SIGNING_KEY (a PEM file)
#
# Needs OpenSSL 3 (Ed25519 signing of a raw message: pkeyutl -rawin).
set -eu

pub() { openssl pkey -in "$1" -pubout -outform DER | tail -c 32 | base64 -w0; echo; }

case "${1:-}" in
  keygen)
    out=${2:?keygen KEYFILE}
    [ -e "$out" ] && { echo "$out exists: not overwritten" >&2; exit 1; }
    (umask 077; openssl genpkey -algorithm ed25519 -out "$out")
    echo "private key: $out (store it as the GitHub secret KIB_SIGNING_KEY: gh secret set KIB_SIGNING_KEY < $out)" >&2
    echo "public key, for RELEASE_KEY in src/update.rs:" >&2
    pub "$out"
    ;;
  pubkey)
    pub "${KIB_SIGNING_KEY:?the private key file}"
    ;;
  "")
    echo "usage: $0 keygen KEYFILE | pubkey | DIR|SHA256SUMS" >&2; exit 2
    ;;
  *)
    key=${KIB_SIGNING_KEY:?KIB_SIGNING_KEY: the private key file}
    sums=$1; [ -d "$sums" ] && sums=$sums/SHA256SUMS
    [ -f "$sums" ] || { echo "$sums: no such file" >&2; exit 1; }
    sig=$(openssl pkeyutl -sign -inkey "$key" -rawin -in "$sums" | base64 -w0)
    printf '%s\n' "$sig" > "$sums.sig"
    # Checked at once with the public key, as kib will.
    tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
    openssl pkey -in "$key" -pubout -out "$tmp/pub.pem"
    base64 -d "$sums.sig" > "$tmp/sig"
    openssl pkeyutl -verify -pubin -inkey "$tmp/pub.pem" -rawin -in "$sums" -sigfile "$tmp/sig" > /dev/null
    echo "$sums.sig: signed and verified with $(pub "$key")"
    ;;
esac
