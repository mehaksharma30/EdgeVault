import asyncio
import hashlib
import os
import secrets

import pytest
from app.main import valid_config
from app.object_store import ObjectStoreError, configured_store
from app.replication import ticket
from moto.server import ThreadedMotoServer


@pytest.mark.parametrize(
    "size,timeout,accepted",
    [(1, 2, True), (2**40, 120, True), (True, 3, False), (0, 30, False), (3, 121, False), (5, 1, False)],
)
def test_config(size, timeout, accepted):
    assert valid_config({"max_file_bytes": size, "idle_timeout_seconds": timeout}) is accepted


def test_ticket(monkeypatch):
    monkeypatch.setattr("app.replication.time.time", lambda: 1000)
    key = secrets.token_hex()
    value, expiry = ticket("immutable/1", key)
    assert expiry == 1300 and value.startswith("1300.")
    assert ticket("immutable/2", key)[0] != value


def test_object_store(monkeypatch):
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        _, port = server.get_host_and_port()
        for key, value in {
            "EDGEVAULT_OBJECT_BACKEND": "s3",
            "EDGEVAULT_S3_ENDPOINT": f"http://127.0.0.1:{port}",
            "EDGEVAULT_S3_BUCKET": "edgevault-test",
            "AWS_ACCESS_KEY_ID": "test",
            "AWS_SECRET_ACCESS_KEY": "test",
            "AWS_REGION": "us-east-1",
        }.items():
            monkeypatch.setenv(key, value)
        store = configured_store()
        store.client.create_bucket(Bucket=store.bucket)
        payload = os.urandom(65536)
        sha = hashlib.sha256(payload).hexdigest()
        path = "objects/1"
        asyncio.run(store.put(path, payload, sha))
        assert asyncio.run(store.get(path, sha)) == payload
        meta = store.client.head_object(Bucket=store.bucket, Key=path)
        assert meta["Metadata"]["sha256"] == sha and meta["ServerSideEncryption"] == "AES256"
        with pytest.raises(ObjectStoreError):
            asyncio.run(store.put(path, payload, "0" * 64))
        with pytest.raises(ObjectStoreError):
            asyncio.run(store.get(path, "0" * 64))
        with pytest.raises(ObjectStoreError):
            asyncio.run(store.get("missing", sha))
    finally:
        server.stop()
