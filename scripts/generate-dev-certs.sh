#!/usr/bin/env bash
set -euo pipefail

# Development-only PKI. Generated private keys are git-ignored.
cert_dir=${1:-edge-certificates}
mkdir -p "$cert_dir"
openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
  -keyout "$cert_dir/ca.key" -out "$cert_dir/ca.crt" \
  -subj '/CN=EdgeVault Development CA' >/dev/null 2>&1
for node in edge-node-1 edge-node-2 edge-node-3 edgevault-router; do
  openssl req -newkey rsa:2048 -nodes -keyout "$cert_dir/$node.key" -out "$cert_dir/$node.csr" -subj "/CN=$node" >/dev/null 2>&1
  openssl x509 -req -in "$cert_dir/$node.csr" -CA "$cert_dir/ca.crt" -CAkey "$cert_dir/ca.key" -CAcreateserial -days 14 \
    -out "$cert_dir/$node.crt" -extfile <(printf 'subjectAltName=DNS:%s,DNS:localhost\n' "$node") >/dev/null 2>&1
  rm "$cert_dir/$node.csr"
done
echo "Generated development CA and node certificates in $cert_dir"
