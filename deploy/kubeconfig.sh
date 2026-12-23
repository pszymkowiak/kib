#!/bin/bash
# Prints a kubeconfig for a cluster made by deploy/terraform or deploy/pulumi: the CA and the
# token read from the cloud's secret store with your own credentials (aws, az or gcloud).
#
#   kubeconfig.sh aws REGION PREFIX URL       (PREFIX: the cluster's name and a slash, kib/)
#   kubeconfig.sh azure VAULT URL             (VAULT: either of the cluster's, kib-nd-... or kib-cp-...)
#   kubeconfig.sh gcp PROJECT PREFIX URL      (PREFIX: the cluster's name and a dash, kib-)
#
#   kubeconfig.sh aws eu-west-1 kib/ https://kib-api-123.elb.eu-west-1.amazonaws.com:6443 > kubeconfig
#   KUBECONFIG=$PWD/kubeconfig kubectl get nodes
set -euo pipefail

usage() {
  sed -n '2,10p' "$0" >&2
  exit 2
}

[ $# -ge 1 ] || usage
cloud=$1
shift
case "$cloud" in
  aws)
    [ $# -eq 3 ] || usage
    get() { aws --region "$1" secretsmanager get-secret-value --secret-id "$2$3" --query SecretString --output text; }
    ca=$(get "$1" "$2" ca-crt)
    token=$(get "$1" "$2" token)
    url=$3
    ;;
  azure)
    [ $# -eq 2 ] || usage
    get() { az keyvault secret show --vault-name "$1" --name "$2" --query value -o tsv; }
    # The CA is in the vault nodes read, the token in the servers' (a cluster made before the
    # join key has it in the nodes' too).
    ca=$(get "${1/-cp-/-nd-}" ca-crt)
    token=$(get "${1/-nd-/-cp-}" token || get "${1/-cp-/-nd-}" token)
    url=$2
    ;;
  gcp)
    [ $# -eq 3 ] || usage
    get() { gcloud secrets versions access latest --project "$1" --secret "$2$3"; }
    ca=$(get "$1" "$2" ca-crt)
    token=$(get "$1" "$2" token)
    url=$3
    ;;
  *) usage ;;
esac

if [ -z "$ca" ] || [ -z "$token" ]; then
  echo "no CA or token yet: the first server writes them a few minutes after it boots" >&2
  exit 1
fi
name=kib-$cloud
cat << EOF
apiVersion: v1
kind: Config
clusters:
- name: $name
  cluster:
    server: $url
    certificate-authority-data: $(printf '%s\n' "$ca" | base64 | tr -d '\n')
users:
- name: $name
  user:
    token: $(printf '%s' "$token" | tr -d '\n')
contexts:
- name: $name
  context:
    cluster: $name
    user: $name
current-context: $name
EOF
