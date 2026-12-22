# Architecture and protocol

The FastAPI service is the metadata authority. A single PostgreSQL transaction serializes version assignment per file key with an advisory lock. Uploads are bounded in memory, defaulting to 64 MiB. Optional S3 writes precede replication. Edge uploads use an authenticated TLS PUT, a temporary file, SHA-256 comparison and no-overwrite publication. An existing matching object makes retries idempotent. A failed database commit can leave unreferenced external objects. These need operator reconciliation.

```mermaid
sequenceDiagram
  participant C as Client
  participant A as Control API
  participant P as PostgreSQL
  participant E as Rust edges
  participant R as Router
  C->>A: Upload bytes and file key
  A->>P: Lock key and allocate version
  A->>E: Replicate over TLS
  E-->>A: Verified object digest
  A->>P: Commit replicas and jobs
  C->>A: Request version ticket
  A-->>C: Signed path and expiry
  C->>R: TLS GET with ticket
  R->>E: Forward to eligible edge over TLS
  E-->>R: Header and payload
  R-->>C: Relay bytes for verification
```

## Wire format

One UTF-8 header line per TLS connection. Fields use spaces, lines end in LF. PUT and successful GET carry exactly the declared number of bytes after the header. The digest describes the whole file. Range clients need a trusted range digest or whole-file reassembly for independent verification.

```text
EV/1 GET <request-id> <path> <offset> [length] <ticket>
EV/1 PUT <request-id> <path> <bytes> <sha256> <replication-token>
EV/1 OK <request-id> <bytes> <sha256>
EV/1 ERR <request-id> <code>
```

The least-connections router refreshes inventory each second, excludes draining and unhealthy nodes, and tries up to two distinct targets before forwarding response bytes. Redis stores inventory for five seconds with write invalidation. During an API outage a warm router retains its last snapshot for at most five minutes. Ticket expiry still applies. A cold router needs the API.

## Reconciliation

Agents poll roughly every three seconds. A canary targets the first eligible node in sorted order. The agent checks the immutable JSON checksum, replaces the runtime file, and compares the live version and limits before acknowledging. A promoted canary adds remaining targets. Rollback creates a new rollout pointing to the common previous version. Startup falls back to a persisted validated snapshot if the main runtime file is unreadable.

Certificate imports check development trust, dates and identity. Bundle staging verifies the matching key and target SAN. Agents install the pair, probe the served SHA-256 fingerprint and restore prior files if validation fails. Separate key and certificate renames can briefly expose a mismatched pair to the watcher. Rust keeps the previously loaded resolver on parse failure.

The repair loop selects up to twelve eligible records every four seconds using row locks and skips recently checked records. It verifies a complete source against database metadata before attempting repair. Retry jobs back off and exhaust after five attempts. A conflicting immutable file requires manual quarantine. See the [runbook](../operations/failure-matrix.md).
