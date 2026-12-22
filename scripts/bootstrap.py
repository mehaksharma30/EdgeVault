"""Initialize private local development state without regenerating existing keys."""

import os
import secrets
import shutil
import subprocess
from pathlib import Path

os.umask(0o077)
env = Path(".env")
defaults = dict(line.split("=", 1) for line in Path(".env.example").read_text().splitlines() if "=" in line)
existing = dict(line.split("=", 1) for line in env.read_text().splitlines() if "=" in line) if env.exists() else {}
values = defaults | existing
for key, value in values.items():
    if key.endswith(("_TOKEN", "_PASSWORD")) and (
        not value or value.startswith(("replace-before", "local-file-access", "local-replication", "change-me-"))
    ):
        if key == "POSTGRES_PASSWORD" and key in existing:
            continue
        values[key] = secrets.token_hex(32)
if "DATABASE_URL" not in existing:
    values["DATABASE_URL"] = values["DATABASE_URL"].replace(defaults["POSTGRES_PASSWORD"], values["POSTGRES_PASSWORD"])
values["LOCAL_UID"] = str(os.getuid() or 10001)
env.write_text("".join(f"{k}={v}\n" for k, v in values.items()))
env.chmod(0o600)
root = Path("edge-certificates")
if not (root / "ca.crt").exists():
    subprocess.run(["bash", "scripts/generate-dev-certs.sh"], check=True)
for i in range(1, 4):
    (Path("edge-data") / f"node-{i}").mkdir(parents=True, exist_ok=True)
    (root / "staging" / f"edge-node-{i}").mkdir(parents=True, exist_ok=True)
for node in ("edge-node-1", "edge-node-2", "edge-node-3", "edgevault-router"):
    directory = root / node
    directory.mkdir(exist_ok=True)
    for name in ("ca.crt", node + ".crt", node + ".key"):
        if not (directory / name).exists():
            shutil.copyfile(root / name, directory / name)
        (directory / name).chmod(0o600 if name.endswith(".key") else 0o644)
(root / "ca.crt").chmod(0o644)
