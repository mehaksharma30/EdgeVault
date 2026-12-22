"""Registers and heartbeats one Compose edge node using only local credentials."""

import hashlib
import json
import os
import shutil
import socket
import ssl
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

base = os.environ["EDGEVAULT_CONTROL_URL"]
token = os.environ["EDGEVAULT_AGENT_TOKEN"]
key = os.environ["EDGEVAULT_NODE_KEY"]
node_host = os.environ["EDGEVAULT_NODE_HOST"]
node_port = int(os.environ.get("EDGEVAULT_NODE_PORT", "7100"))
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
node_id = None


def observed():
    with urlopen(f"http://{node_host}:9100/metrics", timeout=2) as r:
        return {
            k: int(v)
            for k, v in (
                line.split()
                for line in r.read().decode().splitlines()
                if line.startswith("edgevault_") and len(line.split()) == 2
            )
        }


def peer():
    context = ssl.create_default_context(cafile="/certs/ca.crt")
    with (
        socket.create_connection((node_host, node_port), timeout=2) as raw,
        context.wrap_socket(raw, server_hostname=key) as tls,
    ):
        return hashlib.sha256(tls.getpeercert(True)).hexdigest()


def install(cert):
    wanted = cert["fingerprint_sha256"]
    active = peer()
    if active == wanted or not cert["certificate_path"]:
        return active
    stage = Path("/certs/staging") / key / cert["certificate_id"]
    files = [
        (stage / "certificate.pem", Path(os.environ["EDGEVAULT_CERT_PATH"])),
        (stage / "private-key.pem", Path(os.environ["EDGEVAULT_KEY_PATH"])),
    ]
    for src, dst in files:
        if src.is_symlink() or not src.is_file():
            return active
        shutil.copyfile(dst, str(dst) + ".previous")
    try:
        for src, dst in files:
            tmp = str(dst) + ".next"
            shutil.copyfile(src, tmp)
            os.replace(tmp, dst)
        for _ in range(15):
            time.sleep(0.3)
            if peer() == wanted:
                return wanted
    except OSError:
        pass
    for _, dst in files:
        os.replace(str(dst) + ".previous", dst)
    return active


os.umask(0o077)
while True:
    try:
        if node_id is None:
            body = json.dumps({"node_key": key, "region": "local-simulated"}).encode()
            try:
                with urlopen(Request(f"{base}/v1/nodes", body, headers, method="POST"), timeout=3) as response:
                    node_id = json.load(response)["id"]
            except HTTPError as error:
                if error.code != 409:
                    raise
                with urlopen(Request(f"{base}/v1/nodes", headers=headers), timeout=3) as response:
                    node_id = next(node["id"] for node in json.load(response) if node["node_key"] == key)
        metrics = observed()
        heartbeat = json.dumps(
            {
                "active_connections": metrics["edgevault_active_connections"],
                "reported_config_version": metrics["edgevault_runtime_config_version"],
            }
        ).encode()
        with urlopen(Request(f"{base}/v1/nodes/{node_id}/heartbeat", heartbeat, headers, method="POST"), timeout=3):
            pass
        # The agent acknowledges only a parseable, checksum-matching immutable
        # configuration. The data plane keeps its prior settings if the control
        # plane is unavailable, which is the intended last-known-good behavior.
        with urlopen(
            Request(f"{base}/v1/nodes/{node_id}/desired-configuration", headers=headers), timeout=3
        ) as response:
            desired = json.load(response)["desired"]
        if desired:
            if hashlib.sha256(desired["content_json"].encode()).hexdigest() != desired["checksum_sha256"]:
                raise ValueError("checksum mismatch")
            runtime = json.loads(desired["content_json"])
            if not isinstance(runtime.get("max_file_bytes"), int) or runtime["max_file_bytes"] <= 0:
                raise ValueError("configuration requires a positive max_file_bytes")
            runtime["version"] = desired["version"]
            temporary = "/data/.edgevault-config.json.partial"
            current = "/data/edgevault-config.json"
            if os.path.exists(current) and metrics["edgevault_runtime_config_version"] != desired["version"]:
                shutil.copyfile(current, "/data/edgevault-config.last-known-good.json")
            with open(temporary, "wt", encoding="utf-8") as config_file:
                json.dump(runtime, config_file, sort_keys=True)
                config_file.flush()
                os.fsync(config_file.fileno())
            os.replace(temporary, current)
            for _ in range(12):
                time.sleep(0.25)
                stats = observed()
                if (
                    stats["edgevault_runtime_config_version"] == runtime["version"]
                    and stats["edgevault_max_file_bytes"] == runtime["max_file_bytes"]
                    and stats["edgevault_idle_seconds"] == runtime.get("idle_timeout_seconds", 30)
                ):
                    break
            else:
                raise ValueError("runtime did not apply requested configuration")
            shutil.copyfile(current, "/data/.good")
            os.replace("/data/.good", "/data/edgevault-config.last-known-good.json")
            ack = json.dumps({"state": "applied", "checksum_sha256": desired["checksum_sha256"]}).encode()
            with urlopen(
                Request(
                    f"{base}/v1/configuration-rollouts/{desired['rollout_id']}/nodes/{node_id}/ack",
                    ack,
                    headers,
                    method="POST",
                ),
                timeout=3,
            ):
                pass
        with urlopen(Request(f"{base}/v1/nodes/{node_id}/desired-certificate", headers=headers), timeout=3) as response:
            certificate = json.load(response)["desired"]
        if certificate:
            fingerprint = install(certificate)
            ack = json.dumps({"fingerprint_sha256": fingerprint}).encode()
            with urlopen(
                Request(
                    f"{base}/v1/certificate-deployments/{certificate['deployment_id']}/ack", ack, headers, method="POST"
                ),
                timeout=3,
            ):
                pass
    except (OSError, ValueError, KeyError, StopIteration) as error:
        print(json.dumps({"node": key, "error": type(error).__name__}), flush=True)
        node_id = None
    time.sleep(3)
