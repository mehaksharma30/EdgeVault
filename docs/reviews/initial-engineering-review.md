# Release review

The original prototype scope has been superseded by the [release evidence](../../PROJECT_STATUS.md). The design keeps a single PostgreSQL authority and bounded Rust delivery tasks. Horizontal scaling of the API would require distributed quota enforcement and shared secure certificate distribution. Full-file checksumming on reads and periodic verification increase I/O and CPU. The local benchmarks exercise small, frequently reused files.

For a technical walkthrough, explain the difference between an open TLS connection and a completed transfer, why rotation needs a live peer probe, why rollback is a new rollout, and why retrying after the first response bytes can duplicate content. Use the [timings](../benchmarks.md) to separate setup costs from data transfer.
