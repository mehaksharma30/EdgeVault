#!/usr/bin/env bash
# Run once in a fresh, trusted namespace. Review your kubectl context first.
set -euo pipefail
ns=${1:?namespace required}
kubectl create namespace "$ns"
create() { kubectl -n "$ns" create "$@"; }
create secret generic edgevault-runtime --from-env-file=.env
for n in edge-node-{1..3} edgevault-router; do
  create secret generic "$n" --from-file="edge-certificates/$n/$n.crt" --from-file="edge-certificates/$n/$n.key" --from-file=edge-certificates/ca.crt
done
create configmap edgevault-ca --from-file=edge-certificates/ca.crt
create configmap edgevault-agent --from-file=scripts/node_agent.py
create configmap edgevault-schema --from-file=services/control-plane/migrations
create configmap prometheus --from-file=prometheus
create configmap panels --from-file=grafana/dashboards
create configmap provider --from-file=grafana/provisioning/dashboards
create configmap sources --from-file=grafana/provisioning/datasources
