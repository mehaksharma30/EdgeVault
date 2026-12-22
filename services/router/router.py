"""Bounded TLS-terminating EdgeVault router for local development.

It uses live control-plane health, skips draining/stale nodes, and retries a
connection failure once on a different node. This is intentionally a data-plane
proxy, not an HTTP API gateway: the EV/1 response is relayed unchanged.
"""

import asyncio
import json
import os
import ssl
import time
from collections import defaultdict
from contextlib import suppress
from itertools import cycle
from urllib.request import Request, urlopen

CONTROL_URL = os.getenv("EDGEVAULT_CONTROL_URL", "http://control-plane:8000")
NODES = [
    tuple(item.split("=", 1))
    for item in os.getenv(
        "EDGEVAULT_NODE_ENDPOINTS",
        "edge-node-1=edge-node-1:7100,edge-node-2=edge-node-2:7100,edge-node-3=edge-node-3:7100",
    ).split(",")
]
ACTIVE: defaultdict[str, int] = defaultdict(int)
ROUND_ROBIN = cycle(NODES)


def control_nodes() -> dict[str, dict]:
    with urlopen(
        Request(f"{CONTROL_URL}/v1/nodes", headers={"Authorization": "Bearer " + os.environ["EDGEVAULT_AGENT_TOKEN"]}),
        timeout=2,
    ) as response:
        return {node["node_key"]: node for node in json.load(response)}


records = {}
last_success = 0.0


async def refresh():
    global records, last_success
    while True:
        try:
            records = await asyncio.to_thread(control_nodes)
            last_success = time.monotonic()
        except (OSError, ValueError):
            pass
        await asyncio.sleep(1)


def healthy_candidates() -> list[tuple[str, str]]:
    if time.monotonic() - last_success > 300:
        return []
    return [
        (name, endpoint)
        for name, endpoint in NODES
        if records.get(name, {}).get("healthy") and not records[name].get("draining")
    ]


def choose(candidates: list[tuple[str, str]]) -> tuple[str, str]:
    strategy = os.getenv("EDGEVAULT_ROUTING_STRATEGY", "least-connections")
    if strategy == "round-robin":
        for candidate in ROUND_ROBIN:
            if candidate in candidates:
                return candidate
    return min(candidates, key=lambda item: ACTIVE[item[0]])


async def copy_exact(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, count: int) -> None:
    remaining = count
    while remaining:
        data = await reader.read(min(64 * 1024, remaining))
        if not data:
            raise ConnectionError("upstream ended transfer early")
        writer.write(data)
        await writer.drain()
        remaining -= len(data)


async def route(
    client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter, upstream_context: ssl.SSLContext
) -> None:
    try:
        request = await asyncio.wait_for(client_reader.readline(), timeout=30)
        if len(request) > 1024 or not request.startswith(b"EV/1 GET "):
            client_writer.write(b"EV/1 ERR unknown bad_request\n")
            await client_writer.drain()
            return
        attempted: set[str] = set()
        for _ in range(2):
            candidates = [item for item in healthy_candidates() if item[0] not in attempted]
            if not candidates:
                client_writer.write(b"EV/1 ERR unknown no_healthy_node\n")
                await client_writer.drain()
                return
            name, endpoint = choose(candidates)
            attempted.add(name)
            host, port_text = endpoint.rsplit(":", 1)
            upstream_writer = None
            sent = False
            ACTIVE[name] += 1
            try:
                upstream_reader, upstream_writer = await asyncio.wait_for(
                    asyncio.open_connection(host, int(port_text), ssl=upstream_context, server_hostname=name), timeout=5
                )
                upstream_writer.write(request)
                await upstream_writer.drain()
                header = await asyncio.wait_for(upstream_reader.readline(), timeout=30)
                if not header or (
                    header.rstrip().endswith(b" not_found") and len(candidates) > 1 and len(attempted) < 2
                ):
                    continue
                sent = True
                client_writer.write(header)
                await client_writer.drain()
                fields = header.split()
                if len(fields) == 5 and fields[:2] == [b"EV/1", b"OK"]:
                    await asyncio.wait_for(copy_exact(upstream_reader, client_writer, int(fields[3])), 120)
                return
            except (OSError, TimeoutError, ValueError):
                if sent:
                    return
            finally:
                if upstream_writer:
                    upstream_writer.close()
                ACTIVE[name] -= 1
        client_writer.write(b"EV/1 ERR unknown upstream_unavailable\n")
        await client_writer.drain()
    finally:
        client_writer.close()
        with suppress(Exception):
            await client_writer.wait_closed()


async def main() -> None:
    incoming = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    incoming.load_cert_chain(os.environ["EDGEVAULT_TLS_CERT"], os.environ["EDGEVAULT_TLS_KEY"])
    upstream = ssl.create_default_context(cafile=os.environ["EDGEVAULT_CA_CERT"])
    host, port = os.getenv("EDGEVAULT_LISTEN", "0.0.0.0:7200").rsplit(":", 1)
    server = await asyncio.start_server(
        lambda r, w: route(r, w, upstream), host, int(port), ssl=incoming, limit=128 * 1024
    )
    async with server:
        await asyncio.gather(refresh(), server.serve_forever())


if __name__ == "__main__":
    asyncio.run(main())
