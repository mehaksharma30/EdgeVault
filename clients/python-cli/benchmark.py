#!/usr/bin/env python3
"""Controlled local EV/1 TLS benchmark; emits measured JSON, never synthetic data."""

import argparse
import asyncio
import json
import math
import ssl
import statistics
import sys
import time
import uuid
from pathlib import Path


async def request(
    host: str, port: int, remote: str, context: ssl.SSLContext, server_name: str, access_token: str | None
) -> tuple[bool, float, int]:
    started = time.perf_counter()
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=context, server_hostname=server_name), timeout=10
        )
        identifier = str(uuid.uuid4())
        token_suffix = f" {access_token}" if access_token else ""
        writer.write(f"EV/1 GET {identifier} {remote} 0{token_suffix}\n".encode())
        await writer.drain()
        header = (await asyncio.wait_for(reader.readline(), timeout=10)).decode().split()
        if len(header) != 5 or header[:2] != ["EV/1", "OK"] or header[2] != identifier:
            raise RuntimeError("unexpected server response")
        remaining = int(header[3])
        while remaining:
            block = await asyncio.wait_for(reader.read(min(65536, remaining)), timeout=10)
            if not block:
                raise RuntimeError("short transfer")
            remaining -= len(block)
        writer.close()
        await writer.wait_closed()
        return True, time.perf_counter() - started, int(header[3])
    except (OSError, TimeoutError, RuntimeError, ValueError) as error:
        print(f"request failed: {error}", file=sys.stderr)
        return False, time.perf_counter() - started, 0


def percentile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, math.ceil(fraction * len(ordered)) - 1)]


async def run(args: argparse.Namespace) -> dict[str, object]:
    context = ssl.create_default_context(cafile=str(args.ca_file))
    context.check_hostname = True
    semaphore = asyncio.Semaphore(args.clients)

    async def bounded() -> tuple[bool, float, int]:
        async with semaphore:
            return await request(
                args.host, args.port, args.remote, context, args.server_name or args.host, args.access_token
            )

    started = time.perf_counter()
    results = await asyncio.gather(*(bounded() for _ in range(args.requests)))
    elapsed = time.perf_counter() - started
    successful = [result for result in results if result[0]]
    latencies = [result[1] * 1_000 for result in successful]
    transferred = sum(result[2] for result in successful)
    return {
        "clients": args.clients,
        "requests": args.requests,
        "successful": len(successful),
        "failed": len(results) - len(successful),
        "elapsed_seconds": elapsed,
        "requests_per_second": len(results) / elapsed if elapsed else 0,
        "bytes_transferred": transferred,
        "throughput_bytes_per_second": transferred / elapsed if elapsed else 0,
        "latency_ms": {
            "p50": percentile(latencies, 0.50),
            "p95": percentile(latencies, 0.95),
            "p99": percentile(latencies, 0.99),
            "mean": statistics.fmean(latencies) if latencies else 0,
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("remote")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=7101)
    parser.add_argument("--ca-file", type=Path, required=True)
    parser.add_argument("--server-name")
    parser.add_argument("--clients", type=int, default=10)
    parser.add_argument("--requests", type=int, default=100)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--access-token")
    args = parser.parse_args()
    if args.clients < 1 or args.requests < 1 or args.clients > 1_000:
        parser.error("clients must be 1..1000 and requests must be positive")
    result = asyncio.run(run(args))
    encoded = json.dumps(result, indent=2)
    if args.output:
        args.output.write_text(encoded + "\n")
    print(encoded)
    return 0 if result["failed"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
