# ADR 0001: Tokio for the data plane

**Status:** accepted for the first increment, 2026-12-21.

The prior academic concept demonstrated `Arc`, `Mutex`, and atomics in a
multithreaded server. This reimplementation selects Tokio's async runtime for
network and file I/O because waiting on sockets and disks should not reserve an
OS thread per connection. Tokio still runs work across a bounded worker pool.

`Semaphore` gates admission before task creation. `Mutex<HashMap>` is used only
for a short per-client accounting update. Atomics track simple counters without
locks. A cancellation token stops acceptance on shutdown. This is not a claim
that async is always superior: a CPU-heavy checksum can contend for runtime
workers and should later move to a bounded blocking pool or be cached.

Alternatives considered: blocking threads per connection (simple but higher
memory/scheduler overhead under many idle clients) and a purely single-threaded
poller (lower coordination but poorer disk/CPU isolation).
