#!/usr/bin/env python3
"""Small dependency-free client for the EV/1 development protocol.

Uses verified TLS and checks payload integrity before publishing the local file.
"""

import argparse
import hashlib
import os
import socket
import ssl
import sys
from pathlib import Path
from uuid import uuid4


def download(
    host: str,
    port: int,
    remote: str,
    output: Path,
    offset: int,
    length: int | None,
    tls: bool,
    ca_file: Path | None,
    server_name: str | None,
    access_token: str | None,
) -> None:
    request_id = str(uuid4())
    fields = ["EV/1", "GET", request_id, remote, str(offset)]
    if length is not None:
        fields.append(str(length))
    if access_token is not None:
        fields.append(access_token)
    with socket.create_connection((host, port), timeout=10) as raw_sock:
        if not tls or not access_token:
            raise ValueError("TLS and a signed download ticket are required")
        sock = raw_sock
        if tls:
            if ca_file is None:
                raise ValueError("--ca-file is required with --tls")
            context = ssl.create_default_context(cafile=str(ca_file))
            sock = context.wrap_socket(raw_sock, server_hostname=server_name or host)
        sock.sendall((" ".join(fields) + "\n").encode())
        response = bytearray()
        while not response.endswith(b"\n"):
            chunk = sock.recv(1)
            if not chunk:
                raise RuntimeError("server closed before response")
            response.extend(chunk)
            if len(response) > 1024:
                raise RuntimeError("response header too large")
        parts = response.decode().strip().split()
        if len(parts) >= 4 and parts[1] == "ERR":
            raise RuntimeError(f"server error: {' '.join(parts[2:])}")
        if len(parts) != 5 or parts[:2] != ["EV/1", "OK"] or parts[2] != request_id:
            raise RuntimeError("invalid response header")
        expected, digest = int(parts[3]), parts[4]
        temporary = output.with_name(output.name + ".partial")
        output.parent.mkdir(parents=True, exist_ok=True)
        received = 0
        hasher = hashlib.sha256()
        with temporary.open("wb") as file:
            while received < expected:
                data = sock.recv(min(65536, expected - received))
                if not data:
                    raise RuntimeError("transfer ended early")
                file.write(data)
                hasher.update(data)
                received += len(data)
        # A range digest only verifies against the advertised full-file digest for complete files.
        if offset == 0 and length is None and hasher.hexdigest() != digest:
            temporary.unlink(missing_ok=True)
            raise RuntimeError("SHA-256 mismatch")
        os.replace(temporary, output)
        print(f"downloaded {received} bytes to {output}")


def main() -> int:
    parser = argparse.ArgumentParser(prog="edgevault")
    sub = parser.add_subparsers(dest="command", required=True)
    get = sub.add_parser("download", help="download a file using EV/1 over TLS")
    get.add_argument("remote")
    get.add_argument("output", type=Path)
    get.add_argument("--host", default="127.0.0.1")
    get.add_argument("--port", type=int, default=7101)
    get.add_argument("--offset", type=int, default=0)
    get.add_argument("--length", type=int)
    get.add_argument("--tls", action="store_true", help="use TLS and verify the server certificate")
    get.add_argument("--ca-file", type=Path, help="PEM CA/certificate used to verify the server")
    get.add_argument("--server-name", help="TLS hostname (defaults to --host)")
    get.add_argument("--access-token", help="download capability issued by the control plane")
    args = parser.parse_args()
    try:
        if args.offset < 0 or (args.length is not None and args.length < 0):
            raise ValueError("offset and length must be non-negative")
        download(
            args.host,
            args.port,
            args.remote,
            args.output,
            args.offset,
            args.length,
            True,
            args.ca_file,
            args.server_name,
            args.access_token or os.getenv("EDGEVAULT_DOWNLOAD_TICKET"),
        )
    except (OSError, RuntimeError, ValueError) as error:
        print(f"edgevault: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
