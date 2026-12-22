# EdgeVault

A three-node file delivery system built with Rust, Tokio and rustls. A Python control plane coordinates immutable file versions, replica repair, certificate rotation and staged configuration changes. The Next.js console reads live fleet state and Prometheus metrics.

**Local validation** · 1,000 simultaneous TLS connections across three nodes, 1,000 checksum-verified transfers and zero failures in that burst. A separate six-client rotation run completed 1,136 transfers with zero failures, including 1,002 during the change. [Methodology, percentiles, resource use and limitations](docs/benchmarks.md)

![Live EdgeVault console showing three healthy nodes](docs/screenshots/fleet-overview.png)

## Start locally

Use Docker Compose v2, Bash, OpenSSL and Python 3.12. Run as your normal user from the repository root. The first build compiles Rust and creates local development credentials.

```bash
python3 scripts/bootstrap.py
docker compose up --build -d --wait
docker compose ps
grep '^EDGEVAULT_ADMIN_TOKEN=' .env
```

Open the [console](http://127.0.0.1:3000) and paste only the value after the equals sign. Keep the token private. Wait for three healthy heartbeats. In **Files**, upload a small file, check all three copies under **Replication**, then download and compare it. For a read-only session use the generated viewer token. [Setup, API and troubleshooting](docs/operations/local-development.md)

## How it works

```mermaid
flowchart LR
  UI[Next.js console] --> API[FastAPI control plane]
  API --> DB[(PostgreSQL)]
  API --> Cache[(Redis inventory)]
  API --> S3[(Optional S3)]
  API -->|EV/1 PUT over TLS| Fleet[Three Rust edges]
  Agents[Node agents] -->|Heartbeat and reconcile| API
  Agents -->|Runtime limits and TLS files| Fleet
  Client[Python client] -->|Signed GET over TLS| Router[TLS router]
  Router -->|Health snapshot| API
  Router -->|Verified TLS| Fleet
  Prom[Prometheus] --> Fleet
  Prom --> API
  UI --> Prom
  Grafana --> Prom
```

- **Data plane** uses bounded connections, range delivery, file-scoped tickets, streamed I/O and SHA-256 verification.
- **Control plane** records versions, deployment acknowledgments and audit events in PostgreSQL. Redis caches inventory for five seconds. A background reconciler verifies replicas and retries failed repairs.
- **Operations** include draining, certificate imports and hot deployment, canary promotion and rollback, health alerts and role-scoped access. [Rotation history](docs/screenshots/rotation-history.png) · [Deployments](docs/screenshots/deployments.png) · [Performance](docs/screenshots/performance.png)

## Verify and operate

| Resource | Purpose |
|---|---|
| [Architecture](docs/architecture/plan.md) | Protocol, consistency and failure boundaries |
| [Local guide](docs/operations/local-development.md) | Tests, API examples, dashboards and shutdown |
| [Failure runbook](docs/operations/failure-matrix.md) | Alerts, recovery and rollback |
| [Deployment](docs/operations/deployment.md) | Private AWS, Kubernetes and dashboard configuration |
| [Security model](docs/security/threat-model.md) | Trust assumptions and hardening requirements |
| [Release evidence](PROJECT_STATUS.md) | Checks performed and deployment limits |

This is a local, single-host demonstration. Keep the management services private. The infrastructure definitions were validated offline with respect to cloud resources. No hosted system is required.
