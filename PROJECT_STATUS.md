# EdgeVault implementation status

Last updated: 2026-12-21

## Origin and scope

No source files or Git repository were present in the supplied workspace. This
repository is a December 2026 reimplementation and extension of the Fall 2025
academic project concept; it makes no claim about historical code or commits.

## Validation history

| Component | Verification |
| --- | --- |
| Rust toolchain | Installed Rust 1.100.1; `cargo fmt --check`, `cargo build`, `cargo clippy -- -D warnings`, and `cargo test` pass. |
| Compose fleet | Docker Desktop 29.10.1 ran PostgreSQL, Redis, control plane, dashboard, and three TLS edge nodes locally. |
| Edge delivery | Real Compose TLS transfer validated with SHA-256 verification and Prometheus endpoint. |
| TLS reload | Certificate/key replacement rejected by the old trust anchor and accepted by the new trust anchor without restarting the node. |
| Concurrency | A corrected graceful TLS shutdown produced 20/20 successful requests at 10 concurrent local clients; exact values in `results/benchmark-2026-12-21-local-tls.json`. |
| Control plane | Three nodes were registered and heartbeated, and a local certificate was advanced to `active`; immutable config version creation was verified against PostgreSQL. |
| Fault isolation | Stopping node 1 made its direct endpoint unavailable while node 2 completed an independent TLS transfer; node 1 then restarted and recovered. |
| Routing | TLS router used live control-plane health and completed a bounded retry to node 2 while node 1 was stopped, then node 1 recovered. |
| Heartbeats | Per-node local agents register nodes and post live heartbeats roughly every three seconds to the control plane. |
| Python | Workspace virtualenv installed; Ruff, compilation, and ten tests pass. |
| Dashboard | Next.js 16.5.3 production build passes; `npm audit --omit=dev` reports zero vulnerabilities; the live dashboard rendered the three-node fleet and active certificate. |
| Metrics | Prometheus 3.2.1 scraped real transfer counters from the edge-node metrics endpoints; Grafana 11.5.1 started locally. |
| Authenticated file workflow | An authenticated upload created immutable file metadata, SHA-256 records, and verified replicas on all three TLS edge nodes. A token-gated TLS download matched the recorded checksum. |
| Replica repair | With node 3 stopped, a new version replicated to nodes 1–2 and recorded node 3 as failed. After restart, a repair copied from node 2 and verified all three replicas. |
| Configuration rollout | An immutable version-2 configuration completed an all-node rollout; all three local agents acknowledged its exact checksum and nodes now report config v2. |
| Certificate coordination | The control plane parsed a real PEM certificate, verified its SHA-256 fingerprint, deployed it to node 1, and received a local on-disk fingerprint acknowledgment for certificate v2. |
| Dynamic configuration | A v3 rollout wrote runtime configuration through every node agent; the Rust node watcher applied it without restart and exposed `edgevault_runtime_config_version 3`. |
| Redis cache | The control-plane node inventory uses Redis with a 5-second TTL and invalidation on node writes. Two real reads produced one miss and one hit; the cache metrics were scraped by Prometheus. |
| Redis degradation | Redis was stopped while the control plane remained available for a node-inventory read; the cache error counter increased and Redis was restarted. |
| Fleet certificate hot rotation | The control plane validated and staged a per-node TLS bundle; all three agents atomically installed it and the Rust nodes hot-reloaded it. A 20-client run completed 300 requests. A later probe verified node 1 and the agents acknowledged v4. That run did not measure overlap. |
| Configuration recovery | The node agent now persists `edgevault-config.last-known-good.json`, reports its active runtime version, and supports drift reporting. A canary v4 configuration was applied live, then a rollback rollout reapplied v3; the Rust metrics returned to config version 3 without a node restart. |

## Current implementation

- Rust data plane: bounded async connections, per-client limits, request parsing,
  lexical plus canonical path containment, streamed range delivery, SHA-256,
  TLS with hostname-verifying client support, TLS material hot reload, graceful
  TLS close, JSON logs, and Prometheus text metrics.
- Python control plane: PostgreSQL schema and API for edge registration,
  heartbeats, node draining, immutable configuration rollout acknowledgments,
  PEM certificate parsing/deployment acknowledgments, audit events, immutable
  file versions, replica records, bounded repair and authenticated download
  capabilities.
- Operations: Compose topology for PostgreSQL, Redis, control plane, three TLS
  edge nodes, and dashboard; development PKI generator; CI and a TLS router.

## Release checklist and evidence
- [x] Scope downloads to a single immutable path and five-minute lifetime. Rust rejects missing credentials and invalid signatures. Bind Compose ports to loopback and isolate CA signing material from containers.
- [x] Added recurring checksum checks, bounded repair with PostgreSQL row locks and S3 fallback. Added version-zero bootstrap for first-rollout rollback, live idle timeout, scoped API roles and health metrics.
- [x] Connections held at a TLS barrier across three nodes, then released for SHA-256 verification. Results include setup, request latency, CPU time and memory samples. Provisioned Grafana and seven Prometheus rules.
- [x] Live rotation, canary promotion and rollback, replica repair, Redis and control outages and edge failover completed with zero transfer errors. Promtool validated seven rules and all four scrape targets were up.
- [x] 10 Python tests passed including a 64 KiB loopback S3 HTTP round trip with Moto, encryption metadata, missing object and digest mismatch. Rust tests and Clippy passed after removing rustls-pemfile.
- [x] Next.js production build and Chrome E2E verified all 12 admin views, upload and byte-for-byte download, viewer navigation and sign-out. Captured four real views. Terraform 1.10.5 initialized the AWS provider and validated without applying.
- [x] Strict kubeconform validation accepted all 27 private Kubernetes resources. Cluster and cloud deployment remain unexecuted.
- [x] Verified all three replicas recovered automatically after simultaneous loss in a fresh Compose project using Moto. Grafana returned ten panels and a healthy Prometheus datasource. Saved raw recovery evidence and benchmark methodology.
- [x] Documented startup, API, EV/1 wire format, operational recovery, trust boundaries, release review and limitations. Smoke checks include denial of invalid and cross-path tickets.
- [x] Integrated 13-service stack passed a fresh build, authenticated traffic and browser smoke tests. Terraform, Kubernetes preparation, private deployment and operator guides are included. No cloud services or external alert destinations were activated.
- [x] Publication review passed. Gitleaks and direct comparisons against local credentials and key material found no leaks. Reviewed screenshot contents, loopback bindings and authorization. Cargo audit, pip-audit and npm audit reported no known vulnerabilities. See docs/security/threat-model.md for residual risks.
- [x] Verified anonymous public repository access and full and ranged CLI downloads. Reproduced a missing .env in the initial CI manifest check and confirmed clean-checkout validation after bootstrap.
