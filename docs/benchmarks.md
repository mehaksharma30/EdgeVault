# Local benchmark report

Run started 2026-12-22T02:01:17.668724+00:00 on an Apple M5 Max with 18 logical CPUs, 48 GiB RAM and macOS arm64. Docker Desktop exposed 18 CPUs and 8,317,202,432 bytes of memory. The three release-mode Rust containers shared the same host with the load generator. All addresses were loopback. The [raw samples and fingerprints](../results/release.json) and [driver](../scripts/exercise.py) are part of this release.

## Simultaneous TLS capacity

Each client established a trusted, hostname-verified TLS connection. The driver waited for all handshakes, counted open client streams and independently sampled each node's active connection gauge. It then released one EV/1 GET per connection. Each response had to match the request ID, size, header digest and SHA-256 of the same 65,536-byte random file. Rates cover the release-to-completion interval. The final column also includes setup and pre-release measurements. Latency is the nearest-rank percentile of individual successful requests from dispatch through verification and close.

| Open | Node counts | OK / failed | GET/s | MiB/s | p50 / p95 / p99 ms | With setup (s) |
|---:|:---|---:|---:|---:|---:|---:|
| 100 | 34 / 33 / 33 | 100 / 0 | 2840.77 | 177.55 | 32.50 / 34.45 / 34.77 | 0.237 |
| 300 | 100 / 100 / 100 | 300 / 0 | 3476.59 | 217.29 | 67.90 / 81.00 / 83.16 | 0.524 |
| 500 | 167 / 167 / 166 | 500 / 0 | 3443.42 | 215.21 | 114.04 / 135.90 / 138.97 | 0.823 |
| 1000 | 334 / 333 / 333 | 1000 / 0 | 3401.73 | 212.61 | 210.72 / 277.78 / 283.66 | 1.604 |

| Open | Edge CPU seconds | Sample interval (s) | Edge memory before / held / after (MiB) |
|---:|---:|---:|---:|
| 100 | 0.263 | 0.410 | 34.88 / 55.22 / 71.82 |
| 300 | 0.597 | 0.683 | 70.65 / 117.96 / 121.41 |
| 500 | 0.921 | 0.984 | 121.61 / 193.43 / 140.29 |
| 1000 | 1.735 | 1.788 | 140.97 / 314.57 / 284.63 |

The driver sums cgroup v2 cpu.stat usage and memory.current across the three edge containers. Memory snapshots include cache and may miss peaks. One burst per level measures concurrent connections and warm local reads. It does not establish sustained internet throughput, simultaneous CPU execution, or independent-host capacity. Including setup, the 1,000-connection run delivered 623.31 files/s. Default admission limits are 128 total and 64 per client per node. The capacity override raises these to 420 and 380 and allows 640 MiB per node.

## Changes and failures during traffic

Six client loops opened fresh TLS sessions, checked file integrity, and paused 40 ms between requests. The rotation test contacted edges directly, two loops each. Other scenarios used the TLS router. The action interval begins before the operation and ends after its verification, including service recovery. The overlap column counts completions during that interval. Rates include the pauses and latency includes handshakes.

| Scenario | OK / failed | Overlap | GET/s | MiB/s | p50 / p95 / p99 ms |
|:---|---:|---:|---:|---:|---:|
| Canary, promote and roll back | 1122 / 0 | 996 | 113.99 | 7.12 | 11.49 / 13.56 / 15.00 |
| TLS rotation | 1136 / 0 | 1002 | 120.19 | 7.51 | 8.31 / 13.31 / 15.50 |
| Missing replica | 1326 / 0 | 1194 | 118.04 | 7.38 | 9.56 / 13.51 / 15.20 |
| Redis stop/start | 516 / 0 | 384 | 113.28 | 7.08 | 11.59 / 14.07 / 16.51 |
| Control API stop/start | 602 / 0 | 474 | 113.88 | 7.12 | 11.40 / 14.16 / 15.13 |
| First edge stop/start | 762 / 0 | 630 | 114.35 | 7.15 | 11.33 / 14.47 / 18.53 |

Configuration v5 changed the byte limit on one node, then all three, then restored v3 with no drift. The router used a previously issued ticket and cached fleet state during the brief control outage. Failover covers selection and retry before response bytes are sent. A broken mid-stream transfer needs a client retry.

### Rotation v5

Each node received a distinct locally signed leaf. The driver waited for activation and checked the live certificate before moving on. All three started on SHA-256 `620019b71ef1649029c1e15cdf0d809cedc9f1f5719e8a60bcdceec099b9dd1e` (707 responses). Each new fingerprint was observed during verified delivery.

| Node | SHA-256 after rotation | Responses |
|---|---|---:|
| edge-node-1 | `63f4baacb6905fa0796959860c22fba3371663c8637adfe2d0611a9d78e44022` | 281 |
| edge-node-2 | `70a7868d0264a75474a576a73d29833c0400659c79a9edc3413b66f836efa223` | 114 |
| edge-node-3 | `3b548c3fe10d62ca73caf568d78fe2783c9a49fc01afdc9f05b249a44bb99989` | 34 |

The [earlier v4 sample](../results/certificate-rotation-traffic.json) used 20 clients for 300 successful 30-byte requests in 0.427 seconds. Its 703 GET/s and 23.62 / 68.17 / 75.49 ms percentiles describe a different workload. A later probe confirmed the old fingerprint above on node 1. That sample did not measure overlap.

### Cache and storage

Twelve serial inventory reads after deleting the Redis key had median 2.67 ms. Twelve subsequent warm-path reads had median 0.91 ms. This compares metadata requests only. Heartbeats can invalidate the key during sampling. File payloads bypass Redis. The [isolated recovery run](../results/s3-recovery.json) moved all three local copies offline, verified the fallback download and checked each automatically restored file against its original bytes. Moto emulated S3 locally.

## Reproduction

Use a disposable local installation with Docker cgroup v2, at least 1,100 usable descriptors, a current development CA, and no unrelated clients. The driver changes fleet state, issues certificates, moves a generated replica, stops and restarts services and overwrites the local release JSON. Commit or copy earlier evidence first. It stops increasing load if the descriptor budget or measured connection count is insufficient.

```bash
python3 scripts/bootstrap.py
docker compose -f docker-compose.yml -f compose.bench.yml up -d --build --wait
ulimit -n 2048
.venv/bin/python scripts/exercise.py capacity
docker compose up -d --wait
.venv/bin/python scripts/s3_test.py
```

The S3 driver builds a separate project, generates new credentials, exposes a single ephemeral loopback API port and removes only its own temporary volumes. See the [local guide](operations/local-development.md) for Python setup.
