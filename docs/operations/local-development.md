# Local operation and API

Use Python 3.12, OpenSSL, Bash and Docker Compose v2. Run from the checkout as a non-root user. Allow Docker enough memory for three Rust builds and the Next.js build. A fresh volume runs SQL files 0001 through 0005 in order. Existing PostgreSQL installations require a backup and manual application of only missing migrations. Bootstrap preserves existing passwords and key material. Editing .env alone does not reset a password in an initialized database.

```bash
python3 scripts/bootstrap.py
docker compose up -d --build --wait
docker compose ps
curl -fsS http://127.0.0.1:8000/healthz
grep '^EDGEVAULT_ADMIN_TOKEN=' .env
```

Use the private value in the [console](http://127.0.0.1:3000). Reloading clears the in-memory login. The API [reference](http://127.0.0.1:8000/docs) and [schema](http://127.0.0.1:8000/openapi.json) are served locally. The [Prometheus targets](http://127.0.0.1:9090/targets) should show the API and three edges. [Grafana](http://127.0.0.1:3001/d/edgevault-fleet) uses admin and GRAFANA_ADMIN_PASSWORD. Node metrics use ports 9101–9103. TLS data ports are 7101–7103 and 7200 for the router. Never share the output of environment or expanded Compose configuration commands.

## Upload and fetch through the router

The following example uses curl and jq. Run only with your locally generated .env in a private terminal. Wait for three healthy nodes first. A request uses a raw binary body with a safe relative file key. The upload response id identifies the version, also called version_id in the file list.

```bash
set -eu
base=http://127.0.0.1:8000/v1
key=$(sed -n 's/^EDGEVAULT_ADMIN_TOKEN=//p' .env)
api() { curl -fsS -H "Authorization: Bearer $key" "$@"; }
api "$base/nodes" | jq
id=$(api -H 'X-EdgeVault-File-Key: readme.md' --data-binary @README.md "$base/files" | jq -er .id)
grant=$(api -X POST "$base/files/$id/download-token")
mkdir -p work
EDGEVAULT_DOWNLOAD_TICKET=$(printf '%s' "$grant" | jq -er .access_token) \
  python3 clients/python-cli/edgevault.py download \
  "$(printf '%s' "$grant" | jq -er .storage_path)" work/received.md \
  --tls --port 7200 --ca-file edge-certificates/ca.crt --server-name edgevault-router
cmp README.md work/received.md
unset grant key
```

## Operations reference

All paths below are relative to /v1. Use a Bearer token. Readers can inspect inventory and configuration. Administrators can retrieve content, read audit logs and change state. Agents register configured node names, heartbeat, pull desired state and acknowledge changes. Errors include 401 for missing credentials, 403 for insufficient rights, 409 for conflicting state, 422 for invalid input and 503 for unavailable sources.

| Method and path | Input or effect |
|---|---|
| GET nodes, files, replicas, settings | Inventory, immutable versions, verification state and runtime settings |
| POST nodes/{id}/drain or resume | Change eligibility for new routed reads |
| POST files/{version_id}/repair | JSON with target_node_key. Source must pass digest validation |
| GET files/{version_id}/content | Admin download from an intact edge or optional S3 fallback |
| POST configurations | Positive version and content_json string containing max_file_bytes and idle_timeout_seconds |
| POST configuration-rollouts | configuration_version, strategy canary or all-at-once, optional node_keys |
| POST configuration-rollouts/{id}/promote or rollback | Require successful canary before promotion. Only the latest eligible rollout can be reversed |
| GET configuration-drift, configuration-rollouts | Compare reported versions and inspect deployment state |
| POST certificates/import | PEM leaf in certificate_pem and positive version |
| POST certificates/{id}/deploy-bundles | bundles keyed by node name, each with certificate_pem and private_key_pem. Use one matching leaf per import |
| GET certificates, rotations, audit-events | Certificate metadata, per-node outcomes and recent privileged events |

## Test and stop

```bash
python3 -m venv .venv
.venv/bin/pip install -r services/control-plane/requirements.txt pytest ruff 'moto[server]>=5.1,<6' playwright
PYTHONPATH=services/control-plane .venv/bin/python -m pytest -q tests
.venv/bin/ruff check services scripts clients tests
cargo fmt --manifest-path services/edge-node/Cargo.toml --check
cargo clippy --manifest-path services/edge-node/Cargo.toml -- -D warnings
cargo test --manifest-path services/edge-node/Cargo.toml
npm --prefix dashboard ci
npm --prefix dashboard run build
npm --prefix dashboard run lint
.venv/bin/python scripts/exercise.py smoke
.venv/bin/python scripts/console_test.py
.venv/bin/python scripts/s3_test.py
docker compose down
```

Use Node 22 and a local Chrome installation for the browser test. Add capture only on a disposable fleet to regenerate screenshots. See [load testing](../benchmarks.md) for failure injection. Normal shutdown retains volumes, private files and local edge objects. For a new isolated environment start in a fresh checkout and use a unique Compose project name and free ports.
