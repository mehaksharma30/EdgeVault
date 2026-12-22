"""Check first boot and disaster recovery in a unique temporary Compose project."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import uuid4

root = Path.cwd()
(root / "work").mkdir(exist_ok=True)
with tempfile.TemporaryDirectory(dir=root / "work") as tmp:
    here = Path(tmp)
    project = "evtest" + uuid4().hex[:12]

    def compose(*args):
        return subprocess.check_output(["docker", "compose", "-p", project, *args], cwd=here, text=True).strip()

    for f in [
        ".env.example",
        "docker-compose.yml",
        "scripts/bootstrap.py",
        "scripts/node_agent.py",
        "scripts/generate-dev-certs.sh",
    ]:
        (here / f).parent.mkdir(exist_ok=True)
        shutil.copy(root / f, here / f)
    subprocess.run([sys.executable, "scripts/bootstrap.py"], cwd=here, check=True)
    text = (here / "docker-compose.yml").read_text().replace("./services/", str(root) + "/services/")
    text = "\n".join(line for line in text.splitlines() if not line.strip().startswith("ports:"))
    text = text.replace(
        "  control-plane:\n",
        """  object-store:
    image: motoserver/moto:5.1.12
  control-plane:
    ports: ["127.0.0.1::8000"]
    environment:
      EDGEVAULT_OBJECT_BACKEND: s3
      EDGEVAULT_S3_ENDPOINT: http://object-store:5000
      EDGEVAULT_S3_BUCKET: ev-test
      AWS_ACCESS_KEY_ID: test
      AWS_SECRET_ACCESS_KEY: test
""",
    )
    (here / "docker-compose.yml").write_text(text + "\n")
    env = dict(line.split("=", 1) for line in (here / ".env").read_text().splitlines() if "=" in line)
    try:
        compose(
            "up",
            "--build",
            "-d",
            "--wait",
            "--wait-timeout",
            "120",
            "object-store",
            "redis",
            "node-agent-1",
            "node-agent-2",
            "node-agent-3",
        )
        host = compose("port", "control-plane", "8000")
        assert host.startswith("127.0.0.1:")

        def call(path, body=None):
            headers = {
                "Authorization": "Bearer " + env["EDGEVAULT_ADMIN_TOKEN"],
                "X-EdgeVault-File-Key": "recovery.bin",
                "Content-Type": "application/json",
            }
            with urlopen(Request("http://" + host + "/v1/" + path, body, headers), timeout=30) as response:
                return response.read() if path.endswith("content") else json.load(response)

        compose(
            "exec",
            "-T",
            "control-plane",
            "python",
            "-c",
            "from app.object_store import configured_store; s=configured_store(); s.client.create_bucket(Bucket=s.bucket)",
        )
        for _ in range(30):
            if len(call("nodes")) == 3:
                break
            time.sleep(1)
        data = os.urandom(65536)
        info = call("files", data)
        assert len(info["replicated_to"]) == 3
        path = "files/" + info["id"]
        key = call(path + "/download-token", b"{}")["storage_path"]
        files = [here / "edge-data" / f"node-{i}" / key for i in range(1, 4)]
        for file in files:
            assert file.resolve().is_relative_to(here.resolve()) and file.read_bytes() == data
            file.rename(file.with_suffix(".offline"))
        assert call(path + "/content") == data
        for _ in range(45):
            if all(f.exists() and f.read_bytes() == data for f in files):
                break
            time.sleep(1)
        assert all(f.read_bytes() == data for f in files)
        repairs = [
            e["detail"]
            for e in call("audit-events")
            if e["resource_id"] == info["id"] and e["action"] == "replica.repair"
        ]
        assert {r["target"] for r in repairs} == {"edge-node-1", "edge-node-2", "edge-node-3"}, repairs
        assert any(r["source"] == "s3" for r in repairs), repairs
        print(
            json.dumps(
                {
                    "repairs": repairs,
                    "replicas_restored": len(files),
                    "bytes": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                }
            )
        )
    finally:
        compose("down", "--volumes", "--timeout", "3")
