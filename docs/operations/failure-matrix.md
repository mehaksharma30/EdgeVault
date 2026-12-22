# Operator runbook

Start with the [live alerts](http://127.0.0.1:9090/alerts), the console and `docker compose ps`. The seven Prometheus rules evaluate locally. External notifications require a separately configured Alertmanager.

| Alert | First action | Recovery signal |
|---|---|---|
| TargetDown | Inspect logs and scrape configuration. Restart the affected service | All four targets up |
| StaleHeartbeat | Check the matching agent, metrics port and control credentials. Drain an unstable node | Fresh healthy heartbeat, then resume |
| Drift | Inspect the latest deployment, constraints and node logs. Roll back the latest eligible change | Desired and reported versions match |
| MissingReplica | Check free space and all source hashes. Quarantine conflicting bytes offline and run Repair | Matching bytes and verified_at advances |
| Expiry | Import a trusted SAN-matched leaf, stage its key on one node and probe it before the next | Served fingerprint matches and expiry advances |
| CacheDown | Restore Redis connectivity. Reads fall back to PostgreSQL | redis_up returns to 1 and hits resume |
| TransferErrors | Check tickets, limits, certificate dates, disk and upstream health. Retry partial downloads from a verified offset | Failures subside and the digest matches |

Keep the original leaf and matching private key until rollout verification. For manual certificate rollback deploy the previous valid pair to the affected node and verify a new TLS handshake. A revoked or expired issuer requires replacing the trust chain. The generated CA lasts 30 days and bootstrap leaves last 14 days. The router certificate is separate and needs a restart after replacement.

Back up PostgreSQL, object storage, per-node data and secret material separately. Restore the metadata and matching keys before allowing traffic. The local system has no automatic database failover or cross-region backups.
