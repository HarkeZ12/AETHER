#!/usr/bin/env bash
# Generate a short-lived lab CA and issue separate identities in a new directory.
set -euo pipefail
umask 077
out=${1:?Supply a new private directory outside the repository}
ip=${2:-127.0.0.1}
[[ $ip =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]] || exit 2
mkdir -m 700 -- "$out"
cd "$out"
openssl req -new -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -days 7 -subj /CN=AETHER-lab -addext basicConstraints=critical,CA:TRUE \
  -addext keyUsage=critical,keyCertSign,cRLSign -keyout ca.key -out ca.pem
issue() {
  local name=$1 role=$2 san=$3
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -subj "/CN=$name" -out "$name.csr" -keyout "$name.key"
  openssl x509 -req -in "$name.csr" -CA ca.pem -CAkey ca.key -CAcreateserial \
    -days 3 -out "$name.pem" -extfile <(printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=%s\nsubjectAltName=%s\n' "$role" "$san")
}
issue server serverAuth "IP:$ip,IP:127.0.0.1"
issue generator clientAuth DNS:generator.aether
for id in w1 w2 w3; do issue "$id" clientAuth "DNS:$id.worker.aether"; done
openssl verify -CAfile ca.pem -purpose sslserver -verify_ip "$ip" server.pem
openssl verify -CAfile ca.pem -purpose sslclient generator.pem w1.pem w2.pem w3.pem
