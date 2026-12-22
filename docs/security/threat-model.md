# Trust boundaries

This release targets a trusted, single-operator development network. Only repository source and sanitized test evidence are intended for public distribution.

- Rust accepts TLS connections and validates file-scoped HMAC-SHA256 tickets against the expiry and path. A ticket permits repeated reads and ranges for five minutes. Clock skew can affect validity. The shared replication token is separate.
- Administrative, viewer and agent tokens are random bearer credentials. Agents share one identity and can represent other configured agents. Audit actors identify roles, not individuals. Revoke leaked credentials by replacing them in the private environment and recreating affected services.
- Management HTTP runs on a private Docker network and loopback. Anyone controlling the host, Docker socket, worker or relevant volumes may obtain credentials. Treat proxy logs, staging directories, previous TLS keys, development CA files and database backups as sensitive. Never place real production keys in this demonstration.
- Node storage is trusted. Canonical paths, bounded inputs, streaming and no-overwrite writes reduce accidental exposure. A malicious local filesystem writer remains outside the threat model. Expired transfers can leave partial files.
- Console login state lives in memory. Prometheus, Redis, PostgreSQL and the development API must stay isolated. Use private ingress, strong identity, per-node credentials, transport protection, managed signing and key distribution, network policy, quotas and backup testing before multi-tenant use.
- Optional S3 uses the SDK credential chain, SHA-256 verification and AES256 server-side encryption. Only the isolated emulator uses HTTP. Use trusted HTTPS endpoints in deployment. IAM instance profiles are shared by workloads that can reach instance metadata.

Review includes staged-file and history scanning, dependency audits, access-control tests and source inspection. It does not certify the security of operating systems, container base images or a deployed environment.
