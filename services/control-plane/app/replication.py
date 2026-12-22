"""TLS EV/1 replication primitives used by the control plane.

The control plane remains the metadata authority.  Payload bytes travel only
over authenticated local TLS connections to the edge nodes; no binary content
is placed in PostgreSQL.
"""

import asyncio
import hashlib
import hmac
import os
import ssl
import time
from contextlib import suppress
from uuid import uuid4

CA_FILE = os.getenv("EDGEVAULT_CA_CERT", "/certs/ca.crt")
REPLICATION_TOKEN = os.getenv("EDGEVAULT_REPLICATION_TOKEN", "")
ENDPOINTS = {
    item.split("=", 1)[0]: item.split("=", 1)[1]
    for item in os.getenv(
        "EDGEVAULT_NODE_ENDPOINTS",
        "edge-node-1=edge-node-1:7100,edge-node-2=edge-node-2:7100,edge-node-3=edge-node-3:7100",
    ).split(",")
}


def ticket(path: str, key: str) -> tuple[str, int]:
    expiry = int(time.time()) + 300
    mac = hmac.digest(key.encode(), f"{expiry}:{path}".encode(), "sha256").hex()
    return f"{expiry}.{mac}", expiry


def _context() -> ssl.SSLContext:
    return ssl.create_default_context(cafile=CA_FILE)


async def put_bytes(node_key: str, storage_path: str, payload: bytes, checksum: str) -> None:
    endpoint = ENDPOINTS[node_key]
    host, port = endpoint.rsplit(":", 1)
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(host, int(port), ssl=_context(), server_hostname=node_key), timeout=10
    )
    try:
        request_id = str(uuid4())
        writer.write(f"EV/1 PUT {request_id} {storage_path} {len(payload)} {checksum} {REPLICATION_TOKEN}\n".encode())
        writer.write(payload)
        await writer.drain()
        line = await asyncio.wait_for(reader.readline(), timeout=30)
    finally:
        writer.close()
        with suppress(OSError, TimeoutError):
            await asyncio.wait_for(writer.wait_closed(), 2)
    fields = line.decode(errors="replace").split()
    if len(fields) != 5 or fields[:3] != ["EV/1", "OK", request_id] or fields[4] != checksum:
        raise RuntimeError(f"node {node_key} rejected replication: {line.decode(errors='replace').strip()}")


async def get_bytes(node_key: str, storage_path: str, access_token: str) -> tuple[bytes, str]:
    endpoint = ENDPOINTS[node_key]
    host, port = endpoint.rsplit(":", 1)
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(host, int(port), ssl=_context(), server_hostname=node_key), timeout=10
    )
    try:
        request_id = str(uuid4())
        access_token, _ = ticket(storage_path, access_token)
        writer.write(f"EV/1 GET {request_id} {storage_path} 0 {access_token}\n".encode())
        await writer.drain()
        fields = (await asyncio.wait_for(reader.readline(), timeout=30)).decode().split()
        if len(fields) != 5 or fields[:3] != ["EV/1", "OK", request_id]:
            writer.close()
            await writer.wait_closed()
            raise RuntimeError(f"node {node_key} refused read")
        size, checksum = int(fields[3]), fields[4]
        if size > int(os.getenv("EDGEVAULT_MAX_UPLOAD_BYTES", "67108864")) or size < 0:
            writer.close()
            raise RuntimeError("invalid size")
        payload = await asyncio.wait_for(reader.readexactly(size), timeout=60)
    finally:
        writer.close()
        with suppress(OSError, TimeoutError):
            await asyncio.wait_for(writer.wait_closed(), 2)
    if hashlib.sha256(payload).hexdigest() != checksum:
        raise RuntimeError("source checksum mismatch")
    return payload, checksum
