"""Local release exercise. Run from the root on a disposable Compose fleet."""

import asyncio
import hashlib
import json
import math
import os
import resource
import ssl
import subprocess
import sys
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa

env = dict(line.split("=", 1) for line in Path(".env").read_text().splitlines() if "=" in line)
ctx = ssl.create_default_context(cafile="edge-certificates/ca.crt")
payload = os.urandom(65536)
sha = hashlib.sha256(payload).hexdigest()
nodes = [f"edge-node-{i}" for i in range(1, 4)]
clock = time.perf_counter


def call(path, body=None, role="ADMIN"):
    headers = {"Authorization": "Bearer " + env[f"EDGEVAULT_{role}_TOKEN"], "Content-Type": "application/json"}
    if isinstance(body, bytes):
        headers.update({"X-EdgeVault-File-Key": "verification/release.bin", "Content-Type": "application/octet-stream"})
    elif body is not None:
        body = json.dumps(body).encode()
    with urlopen(Request("http://127.0.0.1:8000/v1/" + path, body, headers), timeout=35) as response:
        return response.read() if path.endswith("/content") else json.load(response)


def compose(*args):
    return subprocess.check_output(["docker", "compose", *args], text=True, timeout=45).strip()


def metric(port, key):
    with urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3) as res:
        return next(
            float(line.split()[1])
            for line in res.read().decode().splitlines()
            if line.startswith("edgevault_" + key + " ")
        )


def check(condition):
    for _ in range(90):
        try:
            if condition():
                return
        except (OSError, StopIteration):
            pass
        time.sleep(0.5)
    raise RuntimeError("Condition did not converge")


def observe():
    return [int(metric(9101 + i, "runtime_config_version")) for i in range(3)]


def rollout():
    configs = call("configurations")
    baseline = observe()
    assert len(set(baseline)) == 1
    v = configs[0]["version"] + 1
    size = 2000000 + v
    body = {"version": v, "content_json": json.dumps({"max_file_bytes": size, "idle_timeout_seconds": 29})}
    call("configurations", body)
    try:
        call("configurations", body)
        raise AssertionError("duplicate")
    except HTTPError as e:
        assert e.code == 409
    rid = call("configuration-rollouts", {"configuration_version": v, "strategy": "canary"})["id"]
    path = "configuration-rollouts/" + rid
    check(lambda: observe() == [v, *baseline[1:]] and call("nodes")[0]["config_version"] == v)
    call(path + "/promote", {})
    check(lambda: observe() == [v] * 3 and call("configuration-rollouts")[0]["state"] == "complete")
    assert all(metric(9101 + i, "max_file_bytes") == size for i in range(3))
    call(path + "/rollback", {})
    check(lambda: observe() == baseline and call("configuration-rollouts")[0]["state"] == "complete")
    assert all(not n["drifted"] for n in call("configuration-drift"))
    return {"baseline": baseline, "canary": v, "promoted": 3, "restored": observe()}


def rotate():
    root = Path("edge-certificates")
    ca = x509.load_pem_x509_certificate((root / "ca.crt").read_bytes())
    signer = serialization.load_pem_private_key((root / "ca.key").read_bytes(), None)
    version = 1 + max([c["version"] for c in call("certificates")] + [0])
    prior = {}
    for i, node in enumerate(nodes):
        import socket

        with (
            socket.create_connection(("127.0.0.1", 7101 + i), timeout=3) as raw,
            ctx.wrap_socket(raw, server_hostname=node) as client,
        ):
            prior[node] = hashlib.sha256(client.getpeercert(True)).hexdigest()
    targets = {}
    for i, node in enumerate(nodes):
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        now = datetime.now(UTC)
        leaf = (
            x509.CertificateBuilder()
            .issuer_name(ca.subject)
            .subject_name(x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, node)]))
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=1))
            .not_valid_after(min(now + timedelta(days=14), ca.not_valid_after_utc))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName(node)]), critical=False)
            .sign(signer, hashes.SHA256())
        )
        public = leaf.public_bytes(serialization.Encoding.PEM).decode()
        private = key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        ).decode()
        cert = call("certificates/import", {"certificate_pem": public, "version": version})
        targets[node] = cert["fingerprint_sha256"]
        call(
            "certificates/" + cert["id"] + "/deploy-bundles",
            {"bundles": {node: {"certificate_pem": public, "private_key_pem": private}}},
        )
        check(lambda cert=cert: any(c["id"] == cert["id"] and c["state"] == "active" for c in call("certificates")))
        with (
            socket.create_connection(("127.0.0.1", 7101 + i), timeout=3) as raw,
            ctx.wrap_socket(raw, server_hostname=node) as client,
        ):
            assert hashlib.sha256(client.getpeercert(True)).hexdigest() == targets[node] != prior[node]
    return {"old": prior, "new": targets, "version": version}


def resources():
    from concurrent.futures import ThreadPoolExecutor

    def sample(name):
        values = compose(
            "exec", "-T", name, "cat", "/sys/fs/cgroup/cpu.stat", "/sys/fs/cgroup/memory.current"
        ).splitlines()
        return int(values[0].split()[1]), int(values[-1])

    with ThreadPoolExecutor(3) as pool:
        return list(map(sum, zip(*pool.map(sample, nodes), strict=True)))


def summary(times, errors, elapsed):
    times.sort()
    n = len(times)
    return {
        "success": n,
        "failed": sum(errors.values()),
        "errors": dict(errors),
        "seconds": elapsed,
        "rps": n / elapsed,
        "bytes_per_sec": n * len(payload) / elapsed,
        "latency_ms": {f"p{p}": times[math.ceil(n * p / 100) - 1] * 1000 if n else None for p in [50, 95, 99]},
    }


async def connect(index):
    port, name = (7200, "edgevault-router") if index < 0 else (7101 + index, nodes[index])
    return await asyncio.wait_for(asyncio.open_connection("127.0.0.1", port, ssl=ctx, server_hostname=name), 10)


async def get(pair, grant):
    reader, writer = pair
    try:
        fingerprint = hashlib.sha256(writer.get_extra_info("ssl_object").getpeercert(True)).hexdigest()
        rid = str(uuid4())
        writer.write(f"EV/1 GET {rid} {grant['storage_path']} 0 {grant['access_token']}\n".encode())
        await writer.drain()
        header = (await reader.readline()).decode().split()
        if header != ["EV/1", "OK", rid, str(len(payload)), sha]:
            raise ValueError("response mismatch")
        if hashlib.sha256(await reader.readexactly(len(payload))).hexdigest() != sha:
            raise ValueError("integrity")
        return fingerprint
    finally:
        writer.close()
        await writer.wait_closed()


async def burst(n, grant):
    begin = clock()
    before = await asyncio.to_thread(resources)
    start = clock()
    pairs = await asyncio.gather(*(connect(i % 3) for i in range(n)), return_exceptions=True)
    active = [int(metric(9101 + i, "active_connections")) for i in range(3)]
    held = await asyncio.to_thread(resources)
    ready = sum(not isinstance(p, Exception) and not p[0].at_eof() for p in pairs)
    times = []
    errors = Counter()

    async def one(p):
        if isinstance(p, Exception):
            errors[type(p).__name__] += 1
            return
        t = clock()
        try:
            await asyncio.wait_for(get(p, grant), 15)
            times.append(clock() - t)
        except (OSError, ValueError, asyncio.IncompleteReadError) as exc:
            errors[type(exc).__name__] += 1

    release = clock()
    await asyncio.gather(*(one(p) for p in pairs))
    end = clock()
    after = await asyncio.to_thread(resources)
    return dict(
        summary(times, errors, end - release),
        target=n,
        simultaneous=ready,
        server_active=active,
        with_setup_seconds=end - start,
        edge_cpu_seconds=(after[0] - before[0]) / 1e6,
        edge_sample_seconds=clock() - begin,
        edge_memory_bytes=[before[1], held[1], after[1]],
    )


async def during(action, grant, direct=False):
    times = []
    errors = Counter()
    seen = Counter()
    stop = False

    async def loop(i):
        while not stop:
            t = clock()
            try:
                fp = await asyncio.wait_for(get(await connect(i % 3 if direct else -1), grant), 10)
                seen[fp] += 1
                times.append(clock() - t)
            except (OSError, ValueError, asyncio.IncompleteReadError) as exc:
                errors[type(exc).__name__] += 1
            await asyncio.sleep(0.04)

    begin = clock()
    workers = [asyncio.create_task(loop(i)) for i in range(6)]
    try:
        await asyncio.sleep(0.5)
        count = len(times)
        evidence = await asyncio.to_thread(action)
        overlap = len(times) - count
        await asyncio.sleep(0.6)
    finally:
        stop = True
        await asyncio.gather(*workers)
    assert overlap > 0
    return dict(
        summary(times, errors, clock() - begin),
        clients=6,
        success_during_action=overlap,
        served_fingerprints=dict(seen),
        evidence=evidence,
    )


def outage(service):
    try:
        compose("stop", "-t", "2", service)
        if service == "redis":
            assert len(call("nodes")) == 3 and metric(8000, "redis_up") == 0
        time.sleep(3)
    finally:
        compose("start", service)
    if service == "redis":
        check(lambda: metric(8000, "redis_up") == 1)
    if service == "edge-node-1":
        check(lambda: metric(9101, "runtime_config_version") >= 0)
    check(lambda: len(call("nodes")) == 3)
    return {"stopped_and_restarted": service}


def cache_test():
    evidence = {}
    for mode in ["cold", "warm"]:
        values = []
        for _ in range(12):
            if mode == "cold":
                compose("exec", "-T", "redis", "redis-cli", "DEL", "edgevault:nodes")
            t = clock()
            call("nodes")
            values.append((clock() - t) * 1000)
        evidence[mode + "_inventory_ms"] = values
    return evidence


async def main():
    check(lambda: sum(n["healthy"] for n in call("nodes")) == 3)
    for path, body, role, code in [
        ("configurations", {"version": 900, "content_json": "{}"}, "ADMIN", 422),
        ("files", payload, "VIEWER", 403),
        ("files", payload, "AGENT", 403),
        ("audit-events", None, "VIEWER", 403),
    ]:
        try:
            call(path, body, role)
            raise AssertionError(path)
        except HTTPError as exc:
            assert exc.code == code
    item = call("files", payload)
    assert len(item["replicated_to"]) == 3
    endpoint = "files/" + item["id"]
    grant = call(endpoint + "/download-token", {})
    assert call(endpoint + "/content") == payload
    check(lambda: any(n["healthy"] and not n["draining"] for n in call("nodes")))
    for attempt in range(10):
        try:
            await get(await connect(-1), grant)
            break
        except (ValueError, OSError):
            if attempt == 9:
                raise
            await asyncio.sleep(1)
    for path, token in ((grant["storage_path"], "invalid"), (grant["storage_path"] + "x", grant["access_token"])):
        reader, writer = await connect(0)
        writer.write(f"EV/1 GET check {path} 0 {token}\n".encode())
        await writer.drain()
        assert (await asyncio.wait_for(reader.readline(), 3)).split() == [b"EV/1", b"ERR", b"check", b"unauthorized"]
        writer.close()
        await writer.wait_closed()
    print("Verified authorized upload, replication, TLS and role checks", flush=True)
    if "smoke" in sys.argv:
        return

    def missing():
        target = Path("edge-data/node-3") / grant["storage_path"]
        assert target.read_bytes() == payload
        target.rename(target.with_suffix(".test-backup"))
        try:
            check(lambda: target.exists() and target.read_bytes() == payload)
        finally:
            if not target.exists():
                target.with_suffix(".test-backup").rename(target)
            elif target.read_bytes() == payload:
                target.with_suffix(".test-backup").unlink()
        return {"verified_sha256": sha}

    report = {"fixture_bytes": len(payload), "sha256": sha, "started": datetime.now(UTC).isoformat()}

    def save(key, result):
        report[key] = result
        Path("results/release.json").write_text(json.dumps(report, indent=2) + "\n")
        print(key, str(result)[:260], flush=True)

    if "capacity" in sys.argv:
        for n in [100, 300, 500, 1000]:
            if resource.getrlimit(resource.RLIMIT_NOFILE)[0] < n + 100:
                break
            row = await burst(n, grant)
            save(str(n), row)
            if row["failed"] or row["simultaneous"] != n or sum(row["server_active"]) < n:
                break
    save("cache", await asyncio.to_thread(cache_test))
    for name, fn in [
        ("configuration", rollout),
        ("rotation", rotate),
        ("repair", missing),
        ("redis", lambda: outage("redis")),
        ("control", lambda: outage("control-plane")),
        ("failover", lambda: outage("edge-node-1")),
    ]:
        grant = call(endpoint + "/download-token", {})
        row = await during(fn, grant, name == "rotation")
        save(name, row)
        if name == "rotation":
            assert all(
                fp in row["served_fingerprints"] for key in ["old", "new"] for fp in row["evidence"][key].values()
            )
    assert any(e["action"] == "replica.repair" and e["resource_id"] == item["id"] for e in call("audit-events"))
    assert not any(r.get("failed") for r in report.values() if isinstance(r, dict))


if __name__ == "__main__":
    asyncio.run(main())
