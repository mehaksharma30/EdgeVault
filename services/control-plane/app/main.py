"""EdgeVault control plane and reconciliation worker."""

import asyncio
import hashlib
import json
import logging
import os
import re
import secrets
import time
from collections import Counter
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat, load_pem_private_key
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse, Response
from prometheus_client import Histogram, generate_latest
from pydantic import BaseModel, Field
from redis.exceptions import RedisError
from sqlalchemy import BigInteger, Boolean, DateTime, ForeignKey, Integer, String, Text, func, select, text
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from .cache import cache
from .domain import CertificateState, can_transition
from .object_store import configured_store
from .replication import ENDPOINTS, get_bytes, put_bytes, ticket

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+asyncpg://edgevault@postgres:5432/edgevault")
actor = ContextVar("actor", default="reconciler")
ADMIN_TOKEN = os.getenv("EDGEVAULT_ADMIN_TOKEN", "")
FILE_ACCESS_TOKEN = os.getenv("EDGEVAULT_FILE_ACCESS_TOKEN", "")
MAX_UPLOAD_BYTES = int(os.getenv("EDGEVAULT_MAX_UPLOAD_BYTES", str(64 * 1024 * 1024)))
OBJECT_STORE = configured_store()
engine = create_async_engine(DATABASE_URL, pool_pre_ping=True, pool_size=10, max_overflow=10)
Session = async_sessionmaker(engine, expire_on_commit=False)


class Base(DeclarativeBase):
    pass


class EdgeNode(Base):
    __tablename__ = "edge_nodes"
    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    node_key: Mapped[str] = mapped_column(String(128), unique=True, index=True)
    region: Mapped[str] = mapped_column(String(64))
    draining: Mapped[bool] = mapped_column(Boolean, default=False)
    config_version: Mapped[int] = mapped_column(Integer, default=0)
    certificate_version: Mapped[int] = mapped_column(Integer, default=0)
    reported_config_version: Mapped[int] = mapped_column(Integer, default=0)
    last_heartbeat: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class NodeHeartbeat(Base):
    __tablename__ = "node_heartbeats"
    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    node_id: Mapped[UUID] = mapped_column(ForeignKey("edge_nodes.id", ondelete="CASCADE"), index=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    active_connections: Mapped[int] = mapped_column(Integer)


class Certificate(Base):
    __tablename__ = "certificates"
    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    fingerprint_sha256: Mapped[str] = mapped_column(String(64), unique=True)
    subject: Mapped[str] = mapped_column(String(512))
    issuer: Mapped[str] = mapped_column(String(512))
    san_json: Mapped[str] = mapped_column(Text, default="[]")
    not_before: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    not_after: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    version: Mapped[int] = mapped_column(Integer)
    lifecycle_state: Mapped[str] = mapped_column(String(32), default=CertificateState.PENDING.value)


class ConfigurationVersion(Base):
    __tablename__ = "configuration_versions"
    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    version: Mapped[int] = mapped_column(Integer, unique=True)
    content_json: Mapped[str] = mapped_column(Text)
    checksum_sha256: Mapped[str] = mapped_column(String(64), unique=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class FileObject(Base):
    __tablename__ = "file_objects"
    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    file_key: Mapped[str] = mapped_column(String(512), unique=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class FileVersion(Base):
    __tablename__ = "file_versions"
    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    file_id: Mapped[UUID] = mapped_column(ForeignKey("file_objects.id", ondelete="CASCADE"))
    version: Mapped[int] = mapped_column(Integer)
    storage_path: Mapped[str] = mapped_column(String(768), unique=True)
    checksum_sha256: Mapped[str] = mapped_column(String(64))
    byte_size: Mapped[int] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class FileReplica(Base):
    __tablename__ = "file_replicas"
    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    file_version_id: Mapped[UUID] = mapped_column(ForeignKey("file_versions.id", ondelete="CASCADE"))
    node_id: Mapped[UUID] = mapped_column(ForeignKey("edge_nodes.id", ondelete="CASCADE"))
    state: Mapped[str] = mapped_column(String(24), default="pending")
    checksum_sha256: Mapped[str | None] = mapped_column(String(64))
    verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[str | None] = mapped_column(Text)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ReplicationJob(Base):
    __tablename__ = "replication_jobs"
    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    idempotency_key: Mapped[str] = mapped_column(String(256), unique=True)
    file_version_id: Mapped[UUID] = mapped_column(ForeignKey("file_versions.id", ondelete="CASCADE"))
    node_id: Mapped[UUID] = mapped_column(ForeignKey("edge_nodes.id", ondelete="CASCADE"))
    state: Mapped[str] = mapped_column(String(24), default="queued")
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(Text)


class AuditEvent(Base):
    __tablename__ = "audit_events"
    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    actor: Mapped[str] = mapped_column(String(128))
    action: Mapped[str] = mapped_column(String(128))
    resource_type: Mapped[str] = mapped_column(String(64))
    resource_id: Mapped[str] = mapped_column(String(128))
    detail_json: Mapped[str] = mapped_column(Text, default="{}")


class ConfigurationRollout(Base):
    __tablename__ = "configuration_rollouts"
    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    configuration_id: Mapped[UUID] = mapped_column(ForeignKey("configuration_versions.id", ondelete="RESTRICT"))
    state: Mapped[str] = mapped_column(String(24), default="pending")
    strategy: Mapped[str] = mapped_column(String(24), default="canary")
    target_json: Mapped[str] = mapped_column(Text)
    previous_version: Mapped[int] = mapped_column(Integer, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ConfigurationAcknowledgment(Base):
    __tablename__ = "configuration_acknowledgments"
    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    rollout_id: Mapped[UUID] = mapped_column(ForeignKey("configuration_rollouts.id", ondelete="CASCADE"))
    node_id: Mapped[UUID] = mapped_column(ForeignKey("edge_nodes.id", ondelete="CASCADE"))
    state: Mapped[str] = mapped_column(String(24), default="pending")
    applied_checksum_sha256: Mapped[str | None] = mapped_column(String(64))
    error: Mapped[str | None] = mapped_column(Text)
    acknowledged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class CertificateDeployment(Base):
    __tablename__ = "certificate_deployments"
    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    certificate_id: Mapped[UUID] = mapped_column(ForeignKey("certificates.id", ondelete="CASCADE"))
    node_id: Mapped[UUID] = mapped_column(ForeignKey("edge_nodes.id", ondelete="CASCADE"))
    state: Mapped[str] = mapped_column(String(24), default="pending")
    acknowledged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error: Mapped[str | None] = mapped_column(Text)
    certificate_path: Mapped[str | None] = mapped_column(String(768))
    key_path: Mapped[str | None] = mapped_column(String(768))


async def db_session():
    async with Session() as session:
        yield session


async def require_admin(request: Request):
    if request.state.role not in ("admin", "agent"):
        raise HTTPException(403, "operator required")


class NodeRegistration(BaseModel):
    node_key: str = Field(pattern=r"^[a-zA-Z0-9._-]{1,128}$")
    region: str = Field(min_length=1, max_length=64)


class Heartbeat(BaseModel):
    active_connections: int = Field(ge=0)
    reported_config_version: int = Field(default=0, ge=0)


class CertificateRegistration(BaseModel):
    fingerprint_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    subject: str
    issuer: str
    san_json: str = "[]"
    not_before: datetime
    not_after: datetime
    version: int = Field(ge=1)


class CertificateTransition(BaseModel):
    state: CertificateState


class ConfigurationInput(BaseModel):
    version: int = Field(ge=1)
    content_json: str = Field(min_length=2, max_length=1_000_000)


class RepairInput(BaseModel):
    target_node_key: str = Field(pattern=r"^[a-zA-Z0-9._-]{1,128}$")


class RolloutInput(BaseModel):
    configuration_version: int = Field(ge=1)
    strategy: str = Field(pattern=r"^(canary|all-at-once)$")
    node_keys: list[str] = Field(default_factory=list, max_length=100)


class AcknowledgmentInput(BaseModel):
    state: str = Field(pattern=r"^(applied|failed)$")
    checksum_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    error: str | None = Field(default=None, max_length=1000)


class CertificatePemInput(BaseModel):
    certificate_pem: str = Field(min_length=64, max_length=20000)
    version: int = Field(ge=1)


class CertificateDeploymentInput(BaseModel):
    node_keys: list[str] = Field(min_length=1, max_length=100)


class CertificateBundle(BaseModel):
    certificate_pem: str = Field(min_length=64, max_length=20000)
    private_key_pem: str = Field(min_length=64, max_length=20000)


class CertificateBundleDeploymentInput(BaseModel):
    bundles: dict[str, CertificateBundle] = Field(min_length=1, max_length=100)


class CertificateAckInput(BaseModel):
    fingerprint_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


async def record_audit(db: AsyncSession, action: str, resource_type: str, resource_id: str, detail: dict | None = None):
    db.add(
        AuditEvent(
            actor=actor.get(),
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            detail_json=json.dumps(detail or {}, sort_keys=True),
        )
    )


def version_path(file_id: UUID, version: int) -> str:
    return f"objects/{file_id}/v{version}"


@asynccontextmanager
async def lifespan(_app):
    if len(ADMIN_TOKEN) < 32 or len(FILE_ACCESS_TOKEN) < 32 or len(os.getenv("EDGEVAULT_REPLICATION_TOKEN", "")) < 32:
        raise RuntimeError("Run scripts/bootstrap.py before startup")
    task = asyncio.create_task(reconcile())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        await cache.client.aclose()
        await engine.dispose()


app = FastAPI(title="EdgeVault Control Plane", version="1.0.0", lifespan=lifespan)
latency = Histogram("edgevault_api_seconds", "HTTP request duration", ["method"])
budgets = Counter()
window = 0


@app.exception_handler(RequestValidationError)
async def validation_error(request, exc):
    return JSONResponse({"detail": "Invalid request fields", "fields": [e["loc"] for e in exc.errors()]}, 422)


@app.exception_handler(IntegrityError)
async def duplicate(request, exc):
    return JSONResponse({"detail": "Duplicate or conflicting record"}, 409)


@app.middleware("http")
async def gate(request, call_next):
    global window
    path = request.scope["path"]
    start = time.monotonic()
    rid = str(uuid4())
    if path.startswith("/v1/"):
        epoch = int(start // 60)
        if epoch != window:
            budgets.clear()
            window = epoch
        auth = request.headers.get("authorization", "").encode()
        role = next(
            (
                r
                for r, t in [
                    ("admin", ADMIN_TOKEN),
                    ("agent", os.getenv("EDGEVAULT_AGENT_TOKEN", "")),
                    ("reader", os.getenv("EDGEVAULT_VIEWER_TOKEN", "")),
                ]
                if len(t) >= 32 and secrets.compare_digest(auth, ("Bearer " + t).encode())
            ),
            None,
        )
        key = (request.client.host if request.client else "-", role)
        budgets[key] += 1
        if budgets[key] > (120 if not role else 3000):
            return JSONResponse({"detail": "Rate limit exceeded"}, 429)
        if not role:
            return JSONResponse({"detail": "Authentication required"}, 401)
        if role == "agent" and not (
            path == "/v1/nodes"
            or path.endswith(("/heartbeat", "/desired-configuration", "/desired-certificate", "/ack"))
        ):
            return JSONResponse({"detail": "Agent scope required"}, 403)
        if role == "reader" and (
            request.method != "GET"
            or path.rstrip("/").endswith(("/desired-certificate", "/desired-configuration", "/audit-events"))
        ):
            return JSONResponse({"detail": "Administrator required"}, 403)
        request.state.role = role
        actor.set(role)
    response = await call_next(request)
    response.headers["X-Request-ID"] = rid
    response.headers["Cache-Control"] = "no-store"
    latency.labels(request.method).observe(time.monotonic() - start)
    if request.method == "POST" and not path.endswith("/heartbeat"):
        logging.getLogger("uvicorn.error").info(
            json.dumps({"request_id": rid, "route": path, "status": response.status_code})
        )
    return response


@app.get("/healthz")
async def healthz():
    return {"status": "ok", "time": datetime.now(UTC)}


@app.get("/metrics", include_in_schema=False)
async def metrics(db: AsyncSession = Depends(db_session)):
    data = f"# TYPE edgevault_control_cache_hits_total counter\nedgevault_control_cache_hits_total {cache.hits}\n# TYPE edgevault_control_cache_misses_total counter\nedgevault_control_cache_misses_total {cache.misses}\n# TYPE edgevault_control_cache_errors_total counter\nedgevault_control_cache_errors_total {cache.errors}\n"
    for name, sql in {
        "unverified_replicas": "SELECT count(*) FROM file_replicas WHERE state!='verified'",
        "drift": "SELECT count(*) FROM edge_nodes WHERE config_version!=reported_config_version",
        "unavailable": "SELECT count(*) FROM edge_nodes WHERE last_heartbeat IS NULL OR last_heartbeat < now()-interval '30 seconds'",
        "expiry_seconds": "SELECT coalesce(min(extract(epoch from (not_after-now()))),-1) FROM certificates WHERE lifecycle_state='active'",
        "repairs": "SELECT count(*) FROM audit_events WHERE action='replica.repair'",
    }.items():
        data += f"edgevault_{name} {await db.scalar(text(sql))}\n"
    try:
        stats = await cache.client.info("stats")
        data += f"edgevault_redis_up 1\nedgevault_redis_evictions_total {stats['evicted_keys']}\n"
    except (OSError, RuntimeError, RedisError):
        data += "edgevault_redis_up 0\n"
    return PlainTextResponse(data + generate_latest().decode(), media_type="text/plain; version=0.0.4")


@app.get("/v1/nodes")
async def list_nodes(db: AsyncSession = Depends(db_session)):
    async def produce():
        nodes = (await db.scalars(select(EdgeNode).order_by(EdgeNode.node_key))).all()
        now = datetime.now(UTC)
        return json.dumps(
            [
                {
                    "id": str(n.id),
                    "node_key": n.node_key,
                    "region": n.region,
                    "draining": n.draining,
                    "config_version": n.config_version,
                    "certificate_version": n.certificate_version,
                    "reported_config_version": n.reported_config_version,
                    "last_heartbeat": n.last_heartbeat,
                    "healthy": bool(n.last_heartbeat and (now - n.last_heartbeat).total_seconds() < 30),
                }
                for n in nodes
            ],
            default=str,
        )

    return json.loads(await cache.json("edgevault:nodes", 5, produce))


@app.post("/v1/nodes", dependencies=[Depends(require_admin)], status_code=201)
async def register_node(body: NodeRegistration, db: AsyncSession = Depends(db_session)):
    if body.node_key not in ENDPOINTS:
        raise HTTPException(422, "Unknown node")
    node = await db.scalar(select(EdgeNode).where(EdgeNode.node_key == body.node_key))
    if node:
        raise HTTPException(409, "node_key already registered")
    node = EdgeNode(**body.model_dump())
    db.add(node)
    await record_audit(db, "node.register", "node", node.node_key)
    await db.commit()
    await cache.invalidate("edgevault:nodes")
    return {"id": str(node.id)}


@app.post("/v1/nodes/{node_id}/heartbeat", dependencies=[Depends(require_admin)])
async def heartbeat(node_id: UUID, body: Heartbeat, db: AsyncSession = Depends(db_session)):
    node = await db.get(EdgeNode, node_id)
    if not node:
        raise HTTPException(404, "node not found")
    node.last_heartbeat = datetime.now(UTC)
    node.reported_config_version = body.reported_config_version
    db.add(NodeHeartbeat(node_id=node_id, active_connections=body.active_connections))
    await db.commit()
    await cache.invalidate("edgevault:nodes")
    return {"accepted": True}


@app.post("/v1/nodes/{node_id}/drain", dependencies=[Depends(require_admin)])
async def drain(node_id: UUID, db: AsyncSession = Depends(db_session)):
    node = await db.get(EdgeNode, node_id)
    if not node:
        raise HTTPException(404, "node not found")
    node.draining = True
    await record_audit(db, "node.drain", "node", node.node_key)
    await db.commit()
    await cache.invalidate("edgevault:nodes")
    return {"draining": True}


@app.get("/v1/certificates")
async def list_certificates(db: AsyncSession = Depends(db_session)):
    values = (await db.scalars(select(Certificate).order_by(Certificate.not_after))).all()
    return [
        {
            "id": str(c.id),
            "fingerprint_sha256": c.fingerprint_sha256,
            "subject": c.subject,
            "issuer": c.issuer,
            "not_after": c.not_after,
            "version": c.version,
            "state": c.lifecycle_state,
        }
        for c in values
    ]


@app.post("/v1/certificates", dependencies=[Depends(require_admin)], status_code=201)
async def register_certificate(body: CertificateRegistration, db: AsyncSession = Depends(db_session)):
    if (
        not body.not_after.tzinfo
        or not body.not_before.tzinfo
        or body.not_after <= body.not_before
        or body.not_after <= datetime.now(UTC)
    ):
        raise HTTPException(422, "certificate validity interval is invalid or expired")
    if await db.scalar(select(Certificate).where(Certificate.fingerprint_sha256 == body.fingerprint_sha256)):
        raise HTTPException(409, "certificate already registered")
    cert = Certificate(**body.model_dump())
    db.add(cert)
    await record_audit(db, "certificate.register", "certificate", cert.fingerprint_sha256)
    await db.commit()
    return {"id": str(cert.id), "state": cert.lifecycle_state}


@app.post("/v1/certificates/import", dependencies=[Depends(require_admin)], status_code=201)
async def import_certificate(body: CertificatePemInput, db: AsyncSession = Depends(db_session)):
    try:
        parsed = x509.load_pem_x509_certificate(body.certificate_pem.encode())
    except ValueError as error:
        raise HTTPException(422, "invalid PEM certificate") from error
    validate_leaf(parsed)
    fingerprint = parsed.fingerprint(hashes.SHA256()).hex()
    if await db.scalar(select(Certificate).where(Certificate.fingerprint_sha256 == fingerprint)):
        raise HTTPException(409, "certificate already registered")
    try:
        san = [
            str(entry.value) for entry in parsed.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
        ]
    except x509.ExtensionNotFound:
        san = []
    cert = Certificate(
        fingerprint_sha256=fingerprint,
        subject=parsed.subject.rfc4514_string(),
        issuer=parsed.issuer.rfc4514_string(),
        san_json=json.dumps(san),
        not_before=parsed.not_valid_before_utc,
        not_after=parsed.not_valid_after_utc,
        version=body.version,
        lifecycle_state=CertificateState.VALIDATED.value,
    )
    db.add(cert)
    await record_audit(db, "certificate.import", "certificate", fingerprint, {"version": body.version})
    await db.commit()
    return {
        "id": str(cert.id),
        "fingerprint_sha256": fingerprint,
        "state": cert.lifecycle_state,
        "not_after": cert.not_after,
    }


@app.post("/v1/certificates/{certificate_id}/deploy", dependencies=[Depends(require_admin)], status_code=201)
async def deploy_certificate(
    certificate_id: UUID, body: CertificateDeploymentInput, db: AsyncSession = Depends(db_session)
):
    cert = await db.get(Certificate, certificate_id)
    if not cert or cert.lifecycle_state not in {
        CertificateState.VALIDATED.value,
        CertificateState.ACTIVE.value,
        CertificateState.ROTATING.value,
    }:
        raise HTTPException(409, "certificate is not eligible for deployment")
    nodes = (await db.scalars(select(EdgeNode).where(EdgeNode.node_key.in_(body.node_keys)))).all()
    if len(nodes) != len(set(body.node_keys)):
        raise HTTPException(404, "one or more deployment nodes do not exist")
    for node in nodes:
        existing = await db.scalar(
            select(CertificateDeployment).where(
                CertificateDeployment.certificate_id == certificate_id, CertificateDeployment.node_id == node.id
            )
        )
        if not existing:
            db.add(CertificateDeployment(certificate_id=certificate_id, node_id=node.id))
    cert.lifecycle_state = CertificateState.ROTATING.value
    await record_audit(db, "certificate.deploy", "certificate", str(certificate_id), {"nodes": body.node_keys})
    await db.commit()
    return {"certificate_id": str(certificate_id), "targets": body.node_keys, "state": cert.lifecycle_state}


@app.post("/v1/certificates/{certificate_id}/deploy-bundles", dependencies=[Depends(require_admin)], status_code=201)
async def deploy_certificate_bundles(
    certificate_id: UUID, body: CertificateBundleDeploymentInput, db: AsyncSession = Depends(db_session)
):
    """Stage per-node TLS pairs locally; agents atomically install them for hot reload.

    This endpoint is intentionally for the local Compose control plane. Production
    deployments must replace its shared-volume transport with a secret manager.
    """
    cert = await db.get(Certificate, certificate_id)
    if not cert:
        raise HTTPException(404, "certificate not found")
    nodes = (await db.scalars(select(EdgeNode).where(EdgeNode.node_key.in_(body.bundles.keys())))).all()
    if cert.lifecycle_state not in {"validated", "active", "rotating", "retired"}:
        raise HTTPException(409, "Import a valid certificate first")
    if len(nodes) != len(body.bundles):
        raise HTTPException(404, "one or more bundle nodes do not exist")
    staged: dict[str, tuple[str, str]] = {}
    for node in nodes:
        bundle = body.bundles[node.node_key]
        try:
            leaf = x509.load_pem_x509_certificate(bundle.certificate_pem.encode())
            private_key = load_pem_private_key(bundle.private_key_pem.encode(), password=None)
        except ValueError as error:
            raise HTTPException(422, f"invalid TLS bundle for {node.node_key}") from error
        validate_leaf(leaf, node.node_key)
        if leaf.fingerprint(hashes.SHA256()).hex() != cert.fingerprint_sha256:
            raise HTTPException(422, f"certificate fingerprint mismatch for {node.node_key}")
        if leaf.public_key().public_bytes(
            Encoding.DER, PublicFormat.SubjectPublicKeyInfo
        ) != private_key.public_key().public_bytes(Encoding.DER, PublicFormat.SubjectPublicKeyInfo):
            raise HTTPException(422, f"private key does not match certificate for {node.node_key}")
        base = Path("/certs/staging") / node.node_key / str(certificate_id)
        base.mkdir(parents=True, exist_ok=True)
        cert_path, key_path = base / "certificate.pem", base / "private-key.pem"
        cert_path.write_text(bundle.certificate_pem)
        with os.fdopen(os.open(key_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600), "w") as out:
            out.write(bundle.private_key_pem)
        os.chmod(cert_path, 0o644)
        os.chmod(key_path, 0o600)
        staged[node.node_key] = (str(cert_path), str(key_path))
    for node in nodes:
        existing = await db.scalar(
            select(CertificateDeployment).where(
                CertificateDeployment.certificate_id == certificate_id, CertificateDeployment.node_id == node.id
            )
        )
        cert_path, key_path = staged[node.node_key]
        if existing:
            existing.state, existing.error, existing.certificate_path, existing.key_path = (
                "pending",
                None,
                cert_path,
                key_path,
            )
        else:
            db.add(
                CertificateDeployment(
                    certificate_id=certificate_id, node_id=node.id, certificate_path=cert_path, key_path=key_path
                )
            )
    cert.lifecycle_state = CertificateState.ROTATING.value
    await record_audit(db, "certificate.stage_bundles", "certificate", str(certificate_id), {"nodes": sorted(staged)})
    await db.commit()
    return {"certificate_id": str(certificate_id), "targets": sorted(staged), "state": cert.lifecycle_state}


@app.get("/v1/nodes/{node_id}/desired-certificate", dependencies=[Depends(require_admin)])
async def desired_certificate(node_id: UUID, db: AsyncSession = Depends(db_session)):
    row = (
        await db.execute(
            select(CertificateDeployment, Certificate)
            .join(Certificate, Certificate.id == CertificateDeployment.certificate_id)
            .where(CertificateDeployment.node_id == node_id, CertificateDeployment.state == "pending")
            .order_by(Certificate.version.desc())
        )
    ).first()
    if not row:
        return {"desired": None}
    deployment, cert = row
    return {
        "desired": {
            "deployment_id": str(deployment.id),
            "certificate_id": str(cert.id),
            "fingerprint_sha256": cert.fingerprint_sha256,
            "version": cert.version,
            "certificate_path": deployment.certificate_path,
            "key_path": deployment.key_path,
        }
    }


@app.post("/v1/certificate-deployments/{deployment_id}/ack", dependencies=[Depends(require_admin)])
async def acknowledge_certificate(
    deployment_id: UUID, body: CertificateAckInput, db: AsyncSession = Depends(db_session)
):
    deployment = await db.get(CertificateDeployment, deployment_id, with_for_update=True)
    if not deployment:
        raise HTTPException(404, "certificate deployment not found")
    cert = await db.get(Certificate, deployment.certificate_id, with_for_update=True)
    if not cert:
        raise HTTPException(404, "certificate not found")
    if deployment.state != "pending":
        raise HTTPException(409, "Deployment has finished")
    if body.fingerprint_sha256 != cert.fingerprint_sha256:
        cert.lifecycle_state = "failed"
        await record_audit(db, "certificate.rollback", "certificate", str(cert.id))
        deployment.state, deployment.error = "failed", "loaded fingerprint does not match target certificate"
        await db.commit()
        return {"state": "failed"}
    deployment.state, deployment.acknowledged_at, deployment.error = "acknowledged", datetime.now(UTC), None
    node = await db.get(EdgeNode, deployment.node_id)
    if node:
        node.certificate_version = cert.version
        await cache.invalidate("edgevault:nodes")
    states = (
        await db.scalars(select(CertificateDeployment.state).where(CertificateDeployment.certificate_id == cert.id))
    ).all()
    if states and all(state == "acknowledged" for state in states):
        cert.lifecycle_state = CertificateState.ACTIVE.value
        await retire_unused(db, cert)
    await record_audit(
        db,
        "certificate.ack",
        "certificate",
        str(cert.id),
        {"deployment": str(deployment_id), "node": str(deployment.node_id)},
    )
    await db.commit()
    return {"state": deployment.state, "certificate_state": cert.lifecycle_state}


@app.post("/v1/certificates/{certificate_id}/state", dependencies=[Depends(require_admin)])
async def transition_certificate(
    certificate_id: UUID, body: CertificateTransition, db: AsyncSession = Depends(db_session)
):
    cert = await db.get(Certificate, certificate_id)
    if not cert:
        raise HTTPException(404, "certificate not found")
    if body.state in {CertificateState.ACTIVE, CertificateState.VALIDATED}:
        raise HTTPException(409, "Import PEM and verify a live deployment")
    current = CertificateState(cert.lifecycle_state)
    if not can_transition(current, body.state):
        raise HTTPException(409, f"invalid transition {current} -> {body.state}")
    await record_audit(db, "certificate.transition", "certificate", str(cert.id), {"state": body.state.value})
    cert.lifecycle_state = body.state.value
    await db.commit()
    return {"state": cert.lifecycle_state}


@app.post("/v1/configurations", dependencies=[Depends(require_admin)], status_code=201)
async def create_configuration(body: ConfigurationInput, db: AsyncSession = Depends(db_session)):
    try:
        content = json.loads(body.content_json)
    except json.JSONDecodeError as error:
        raise HTTPException(422, "content_json must be valid JSON") from error
    if not valid_config(content) or set(content) - {"max_file_bytes", "idle_timeout_seconds"}:
        raise HTTPException(422, "configuration requires a positive integer max_file_bytes")
    digest = hashlib.sha256(body.content_json.encode()).hexdigest()
    if body.version > 2147483647 or body.version <= (
        await db.scalar(select(func.max(ConfigurationVersion.version))) or 0
    ):
        raise HTTPException(409, "configuration version exists")
    value = ConfigurationVersion(**body.model_dump(), checksum_sha256=digest)
    db.add(value)
    await record_audit(db, "configuration.create", "configuration", str(body.version), {"checksum": digest})
    await db.commit()
    return {"id": str(value.id), "checksum_sha256": digest}


@app.get("/v1/configurations")
async def list_configurations(db: AsyncSession = Depends(db_session)):
    rows = (await db.scalars(select(ConfigurationVersion).order_by(ConfigurationVersion.version.desc()))).all()
    return [
        {
            "id": str(row.id),
            "version": row.version,
            "checksum_sha256": row.checksum_sha256,
            "content_json": row.content_json,
            "created_at": row.created_at,
        }
        for row in rows
    ]


@app.post("/v1/configuration-rollouts", dependencies=[Depends(require_admin)], status_code=201)
async def create_rollout(body: RolloutInput, db: AsyncSession = Depends(db_session)):
    config = await db.scalar(
        select(ConfigurationVersion).where(ConfigurationVersion.version == body.configuration_version)
    )
    if not config:
        raise HTTPException(404, "configuration version not found")
    nodes = (await db.scalars(select(EdgeNode).where(EdgeNode.draining.is_(False)).order_by(EdgeNode.node_key))).all()
    if body.node_keys:
        wanted = set(body.node_keys)
        nodes = [node for node in nodes if node.node_key in wanted]
    if not nodes:
        raise HTTPException(422, "rollout has no eligible nodes")
    if not valid_config(json.loads(config.content_json)) or (body.node_keys and len(nodes) != len(set(body.node_keys))):
        raise HTTPException(422, "Invalid configuration or target set")
    await db.execute(text("SELECT pg_advisory_xact_lock(697122)"))
    if await db.scalar(select(ConfigurationRollout).where(ConfigurationRollout.state == "active")):
        raise HTTPException(409, "A rollout is in progress")
    if len({n.config_version for n in nodes}) != 1:
        raise HTTPException(409, "Select targets at a common baseline")
    targets = nodes[:1] if body.strategy == "canary" else nodes
    rollout = ConfigurationRollout(
        configuration_id=config.id,
        strategy=body.strategy,
        state="active",
        target_json=json.dumps([str(node.id) for node in nodes]),
        previous_version=min((node.config_version for node in targets), default=0),
    )
    db.add(rollout)
    await db.flush()
    for node in targets:
        db.add(ConfigurationAcknowledgment(rollout_id=rollout.id, node_id=node.id))
    await record_audit(
        db,
        "configuration.rollout",
        "configuration",
        str(config.version),
        {"strategy": body.strategy, "targets": [node.node_key for node in targets]},
    )
    await db.commit()
    return {
        "id": str(rollout.id),
        "configuration_version": config.version,
        "targets": [node.node_key for node in targets],
        "state": rollout.state,
    }


@app.get("/v1/configuration-rollouts")
async def list_rollouts(db: AsyncSession = Depends(db_session)):
    rows = (
        await db.execute(
            select(ConfigurationRollout, ConfigurationVersion)
            .join(ConfigurationVersion, ConfigurationVersion.id == ConfigurationRollout.configuration_id)
            .order_by(ConfigurationRollout.created_at.desc())
        )
    ).all()
    return [
        {
            "id": str(rollout.id),
            "state": rollout.state,
            "strategy": rollout.strategy,
            "configuration_version": config.version,
            "created_at": rollout.created_at,
            "completed_at": rollout.completed_at,
        }
        for rollout, config in rows
    ]


@app.get("/v1/nodes/{node_id}/desired-configuration", dependencies=[Depends(require_admin)])
async def desired_configuration(node_id: UUID, db: AsyncSession = Depends(db_session)):
    row = (
        await db.execute(
            select(ConfigurationAcknowledgment, ConfigurationRollout, ConfigurationVersion)
            .join(ConfigurationRollout, ConfigurationRollout.id == ConfigurationAcknowledgment.rollout_id)
            .join(ConfigurationVersion, ConfigurationVersion.id == ConfigurationRollout.configuration_id)
            .where(
                ConfigurationAcknowledgment.node_id == node_id,
                ConfigurationAcknowledgment.state == "pending",
                ConfigurationRollout.state == "active",
            )
            .order_by(ConfigurationRollout.created_at.desc())
        )
    ).first()
    if not row:
        return {"desired": None}
    _acknowledgment, rollout, config = row
    return {
        "desired": {
            "rollout_id": str(rollout.id),
            "version": config.version,
            "checksum_sha256": config.checksum_sha256,
            "content_json": config.content_json,
        }
    }


@app.post("/v1/configuration-rollouts/{rollout_id}/nodes/{node_id}/ack", dependencies=[Depends(require_admin)])
async def acknowledge_configuration(
    rollout_id: UUID, node_id: UUID, body: AcknowledgmentInput, db: AsyncSession = Depends(db_session)
):
    ack = await db.scalar(
        select(ConfigurationAcknowledgment).where(
            ConfigurationAcknowledgment.rollout_id == rollout_id, ConfigurationAcknowledgment.node_id == node_id
        )
    )
    if not ack:
        raise HTTPException(404, "rollout acknowledgment not found")
    rollout = await db.get(ConfigurationRollout, rollout_id, with_for_update=True)
    config = await db.get(ConfigurationVersion, rollout.configuration_id) if rollout else None
    if not rollout or not config or rollout.state != "active":
        raise HTTPException(409, "rollout is not active")
    if ack.state != "pending":
        raise HTTPException(409, "Already acknowledged")
    if body.state == "applied" and body.checksum_sha256 != config.checksum_sha256:
        raise HTTPException(422, "acknowledgment checksum does not match immutable configuration")
    ack.state, ack.applied_checksum_sha256, ack.error, ack.acknowledged_at = (
        body.state,
        body.checksum_sha256,
        body.error,
        datetime.now(UTC),
    )
    node = await db.get(EdgeNode, node_id)
    if body.state == "applied" and node:
        node.config_version = config.version
        node.reported_config_version = config.version
    states = (
        await db.scalars(
            select(ConfigurationAcknowledgment.state).where(ConfigurationAcknowledgment.rollout_id == rollout_id)
        )
    ).all()
    if all(value == "applied" for value in states) and rollout.strategy != "canary":
        rollout.state, rollout.completed_at = "complete", datetime.now(UTC)
    elif body.state == "failed":
        rollout.state = "failed"
    await record_audit(db, "configuration.ack", "rollout", str(rollout_id), {"node": str(node_id), "state": body.state})
    await db.commit()
    await cache.invalidate("edgevault:nodes")
    return {"state": ack.state, "rollout_state": rollout.state}


@app.post("/v1/configuration-rollouts/{rollout_id}/promote", dependencies=[Depends(require_admin)])
async def promote_canary(rollout_id: UUID, db: AsyncSession = Depends(db_session)):
    rollout = await db.get(ConfigurationRollout, rollout_id, with_for_update=True)
    if not rollout or rollout.strategy != "canary" or rollout.state != "active":
        raise HTTPException(409, "only an active canary rollout can be promoted")
    current = (
        await db.scalars(
            select(ConfigurationAcknowledgment).where(ConfigurationAcknowledgment.rollout_id == rollout_id)
        )
    ).all()
    if not current or any(ack.state != "applied" for ack in current):
        raise HTTPException(409, "canary must acknowledge successfully before promotion")
    existing = {ack.node_id for ack in current}
    for node in (await db.scalars(select(EdgeNode).where(EdgeNode.draining.is_(False)))).all():
        if str(node.id) in json.loads(rollout.target_json) and node.id not in existing:
            db.add(ConfigurationAcknowledgment(rollout_id=rollout_id, node_id=node.id))
    rollout.strategy = "canary-promoted"
    if len(existing) == len(json.loads(rollout.target_json)):
        rollout.state, rollout.completed_at = "complete", datetime.now(UTC)
    await record_audit(db, "configuration.promote", "rollout", str(rollout_id))
    await db.commit()
    return {"state": rollout.state, "promoted": True}


@app.post("/v1/configuration-rollouts/{rollout_id}/rollback", dependencies=[Depends(require_admin)])
async def rollback_rollout(rollout_id: UUID, db: AsyncSession = Depends(db_session)):
    rollout = await db.get(ConfigurationRollout, rollout_id, with_for_update=True)
    if not rollout:
        raise HTTPException(404, "rollout not found")
    if (
        rollout.state == "rolled_back"
        or rollout.strategy == "rollback"
        or await db.scalar(select(ConfigurationRollout).where(ConfigurationRollout.created_at > rollout.created_at))
    ):
        raise HTTPException(409, "Only latest non-reverted rollout may be rolled back")
    previous = await db.scalar(
        select(ConfigurationVersion).where(ConfigurationVersion.version == rollout.previous_version)
    )
    if not previous or not valid_config(json.loads(previous.content_json)):
        raise HTTPException(409, "previous immutable configuration is unavailable for rollback")
    acks = (
        await db.scalars(
            select(ConfigurationAcknowledgment).where(ConfigurationAcknowledgment.rollout_id == rollout_id)
        )
    ).all()
    replacement = ConfigurationRollout(
        configuration_id=previous.id,
        strategy="rollback",
        state="active",
        target_json=json.dumps([str(ack.node_id) for ack in acks]),
        previous_version=0,
    )
    db.add(replacement)
    await db.flush()
    for ack in acks:
        db.add(ConfigurationAcknowledgment(rollout_id=replacement.id, node_id=ack.node_id))
    rollout.state, rollout.completed_at = "rolled_back", datetime.now(UTC)
    await record_audit(
        db, "configuration.rollback", "rollout", str(rollout_id), {"restored_version": rollout.previous_version}
    )
    await db.commit()
    return {
        "state": rollout.state,
        "restored_version": rollout.previous_version,
        "rollback_rollout_id": str(replacement.id),
    }


@app.get("/v1/configuration-drift")
async def configuration_drift(db: AsyncSession = Depends(db_session)):
    now = datetime.now(UTC)
    nodes = (await db.scalars(select(EdgeNode).order_by(EdgeNode.node_key))).all()
    return [
        {
            "node_key": node.node_key,
            "desired_version": node.config_version,
            "reported_version": node.reported_config_version,
            "drifted": node.config_version != node.reported_config_version,
            "healthy": bool(node.last_heartbeat and (now - node.last_heartbeat).total_seconds() < 30),
        }
        for node in nodes
    ]


@app.get("/v1/files")
async def list_files(db: AsyncSession = Depends(db_session)):
    rows = (
        await db.execute(
            select(FileObject, FileVersion)
            .join(FileVersion, FileVersion.file_id == FileObject.id)
            .order_by(FileObject.file_key, FileVersion.version.desc())
        )
    ).all()
    return [
        {
            "file_id": str(obj.id),
            "file_key": obj.file_key,
            "version_id": str(version.id),
            "version": version.version,
            "byte_size": version.byte_size,
            "checksum_sha256": version.checksum_sha256,
            "storage_path": version.storage_path,
            "created_at": version.created_at,
        }
        for obj, version in rows
    ]


@app.get("/v1/files/{file_id}")
async def get_file(file_id: UUID, db: AsyncSession = Depends(db_session)):
    version = await db.scalar(select(FileVersion).where(FileVersion.id == file_id))
    if not version:
        raise HTTPException(404, "file version not found")
    obj = await db.get(FileObject, version.file_id)
    replicas = (
        await db.execute(
            select(FileReplica, EdgeNode)
            .join(EdgeNode, EdgeNode.id == FileReplica.node_id)
            .where(FileReplica.file_version_id == file_id)
        )
    ).all()
    return {
        "id": str(version.id),
        "file_key": obj.file_key if obj else "unknown",
        "version": version.version,
        "storage_path": version.storage_path,
        "byte_size": version.byte_size,
        "checksum_sha256": version.checksum_sha256,
        "replicas": [
            {
                "node_key": node.node_key,
                "state": replica.state,
                "attempts": replica.attempts,
                "last_error": replica.last_error,
                "verified_at": replica.verified_at,
            }
            for replica, node in replicas
        ],
    }


@app.post("/v1/files", dependencies=[Depends(require_admin)], status_code=201)
async def upload_file(request: Request, db: AsyncSession = Depends(db_session)):
    file_key = request.headers.get("x-edgevault-file-key", "")
    if (
        not re.fullmatch(r"[A-Za-z0-9_./ -]{1,512}", file_key)
        or len(file_key) > 512
        or file_key.startswith("/")
        or ".." in file_key.split("/")
    ):
        raise HTTPException(422, "x-edgevault-file-key must be a safe relative key")
    declared_length = request.headers.get("content-length")
    if declared_length and (not declared_length.isdecimal() or int(declared_length) > MAX_UPLOAD_BYTES):
        raise HTTPException(413, "upload exceeds configured limit")
    payload = bytearray()
    async for chunk in request.stream():
        if len(payload) + len(chunk) > MAX_UPLOAD_BYTES:
            raise HTTPException(413, "Oversized upload")
        payload.extend(chunk)
    await db.execute(text("SELECT pg_advisory_xact_lock(hashtext(:name))"), {"name": file_key})
    if not payload or len(payload) > MAX_UPLOAD_BYTES:
        raise HTTPException(413, "empty or oversized upload")
    checksum = hashlib.sha256(payload).hexdigest()
    obj = await db.scalar(select(FileObject).where(FileObject.file_key == file_key))
    if obj is None:
        obj = FileObject(file_key=file_key)
        db.add(obj)
        await db.flush()
    latest = await db.scalar(select(func.max(FileVersion.version)).where(FileVersion.file_id == obj.id))
    version_number = (latest or 0) + 1
    version = FileVersion(
        file_id=obj.id,
        version=version_number,
        storage_path=version_path(obj.id, version_number),
        checksum_sha256=checksum,
        byte_size=len(payload),
    )
    db.add(version)
    await db.flush()
    nodes = (await db.scalars(select(EdgeNode))).all()
    if not nodes:
        raise HTTPException(503, "no nodes available for replication")
    replicas = []
    for node in nodes:
        replica = FileReplica(file_version_id=version.id, node_id=node.id, state="pending")
        db.add(replica)
        db.add(ReplicationJob(idempotency_key=f"{version.id}:{node.id}", file_version_id=version.id, node_id=node.id))
        replicas.append((node, replica))
    await record_audit(
        db,
        "file.upload",
        "file_version",
        str(version.id),
        {"file_key": file_key, "checksum": checksum, "bytes": len(payload)},
    )
    if OBJECT_STORE:
        try:
            await OBJECT_STORE.put(version.storage_path, payload, checksum)
        except RuntimeError as error:
            await db.rollback()
            await record_audit(
                db, "file.object_store_failed", "file_version", "upload", {"error": type(error).__name__}
            )
            await db.commit()
            raise HTTPException(503, "durable object store write failed") from error
    await db.flush()
    failures = []
    for node, replica in replicas:
        replica.attempts += 1
        try:
            await put_bytes(node.node_key, version.storage_path, payload, checksum)
            replica.state, replica.checksum_sha256, replica.verified_at, replica.last_error = (
                "verified",
                checksum,
                datetime.now(UTC),
                None,
            )
            job = await db.scalar(
                select(ReplicationJob).where(ReplicationJob.idempotency_key == f"{version.id}:{node.id}")
            )
            if job:
                job.state, job.attempts, job.last_error = "complete", 1, None
        except (OSError, RuntimeError, TimeoutError) as error:
            replica.state, replica.last_error = "failed", str(error)[:1000]
            failures.append(node.node_key)
            job = await db.scalar(
                select(ReplicationJob).where(ReplicationJob.idempotency_key == f"{version.id}:{node.id}")
            )
            if job:
                job.state, job.attempts, job.last_error, job.next_attempt_at = (
                    "retry",
                    1,
                    str(error)[:1000],
                    datetime.now(UTC) + timedelta(seconds=10),
                )
    if len(failures) == len(nodes) and not OBJECT_STORE:
        raise HTTPException(503, "No replica accepted the upload")
    await db.commit()
    return {
        "id": str(version.id),
        "version": version.version,
        "checksum_sha256": checksum,
        "replicated_to": [node.node_key for node, replica in replicas if replica.state == "verified"],
        "failed_nodes": failures,
    }


@app.post("/v1/files/{file_id}/download-token", dependencies=[Depends(require_admin)])
async def issue_download_token(file_id: UUID, db: AsyncSession = Depends(db_session)):
    version = await db.get(FileVersion, file_id)
    if not version:
        raise HTTPException(404, "file version not found")
    if not FILE_ACCESS_TOKEN:
        raise HTTPException(503, "file access authorization is not configured")
    await record_audit(db, "file.authorize_download", "file_version", str(file_id))
    await db.commit()
    token, expiry = ticket(version.storage_path, FILE_ACCESS_TOKEN)
    return {
        "storage_path": version.storage_path,
        "access_token": token,
        "expires_at": expiry,
        "checksum_sha256": version.checksum_sha256,
    }


@app.post("/v1/files/{file_id}/repair", dependencies=[Depends(require_admin)])
async def repair_file(file_id: UUID, body: RepairInput, db: AsyncSession = Depends(db_session)):
    version = await db.get(FileVersion, file_id)
    target = await db.scalar(select(EdgeNode).where(EdgeNode.node_key == body.target_node_key))
    if not version or not target:
        raise HTTPException(404, "file version or target node not found")
    replica = await db.scalar(
        select(FileReplica)
        .where(FileReplica.file_version_id == file_id, FileReplica.node_id == target.id)
        .with_for_update()
    )
    if not replica:
        raise HTTPException(404, "No replica record")
    return await repair(db, replica, version, target)


@app.get("/v1/audit-events")
async def list_audit_events(limit: int = 100, db: AsyncSession = Depends(db_session)):
    limit = min(max(limit, 1), 500)
    rows = (await db.scalars(select(AuditEvent).order_by(AuditEvent.occurred_at.desc()).limit(limit))).all()
    return [
        {
            "occurred_at": row.occurred_at,
            "actor": row.actor,
            "action": row.action,
            "resource_type": row.resource_type,
            "resource_id": row.resource_id,
            "detail": json.loads(row.detail_json),
        }
        for row in rows
    ]


def valid_config(data):
    return (
        isinstance(data, dict)
        and type(data.get("max_file_bytes")) is int
        and 1 <= data["max_file_bytes"] <= 2**40
        and type(data.get("idle_timeout_seconds", 30)) is int
        and 2 <= data.get("idle_timeout_seconds", 30) <= 120
    )


def validate_leaf(leaf, node=None):
    ca = x509.load_pem_x509_certificate(Path(os.getenv("EDGEVAULT_CA_CERT", "/certs/ca.crt")).read_bytes())
    try:
        leaf.verify_directly_issued_by(ca)
        names = leaf.extensions.get_extension_for_class(x509.SubjectAlternativeName).value.get_values_for_type(
            x509.DNSName
        )
        now = datetime.now(UTC)
        if not names or (node and node not in names) or not leaf.not_valid_before_utc <= now < leaf.not_valid_after_utc:
            raise ValueError("invalid DNS or validity")
        for ext in leaf.extensions:
            if isinstance(ext.value, x509.BasicConstraints) and ext.value.ca:
                raise ValueError("CA leaf")
            if (
                isinstance(ext.value, x509.ExtendedKeyUsage)
                and x509.oid.ExtendedKeyUsageOID.SERVER_AUTH not in ext.value
            ):
                raise ValueError("missing serverAuth")
    except Exception as exc:
        raise HTTPException(422, "Invalid issuer, SAN, usage or validity") from exc


async def retire_unused(db, cert):
    await db.flush()
    await db.execute(
        text("""UPDATE certificates c SET lifecycle_state='retired'
        WHERE c.lifecycle_state='active' AND c.id!=:id AND EXISTS
        (SELECT 1 FROM certificate_deployments d WHERE d.certificate_id=c.id)
        AND NOT EXISTS (SELECT 1 FROM (SELECT DISTINCT ON (node_id) certificate_id
        FROM certificate_deployments WHERE state='acknowledged' ORDER BY node_id,acknowledged_at DESC) latest
        WHERE latest.certificate_id=c.id)"""),
        {"id": cert.id},
    )


@app.post("/v1/nodes/{node_id}/resume")
async def resume(node_id: UUID, db: AsyncSession = Depends(db_session)):
    node = await db.get(EdgeNode, node_id)
    if not node:
        raise HTTPException(404, "Unknown node")
    node.draining = False
    await record_audit(db, "node.resume", "node", node.node_key)
    await db.commit()
    await cache.invalidate("edgevault:nodes")
    return {"draining": False}


async def source_bytes(db, version, exclude=None):
    rows = await db.scalars(
        select(EdgeNode)
        .join(FileReplica)
        .where(FileReplica.file_version_id == version.id, FileReplica.state == "verified", EdgeNode.id != exclude)
    )
    for node in rows:
        try:
            data, digest = await get_bytes(node.node_key, version.storage_path, FILE_ACCESS_TOKEN)
            if digest == version.checksum_sha256 and len(data) == version.byte_size:
                return data, node.node_key
        except (OSError, EOFError, RuntimeError, ValueError):
            continue
    if OBJECT_STORE:
        return await OBJECT_STORE.get(version.storage_path, version.checksum_sha256), "s3"
    raise RuntimeError("No intact replica")


@app.get("/v1/files/{file_id}/content")
async def file_content(file_id: UUID, request: Request, db: AsyncSession = Depends(db_session)):
    if request.state.role != "admin":
        raise HTTPException(403, "Operator required")
    version = await db.get(FileVersion, file_id)
    if not version:
        raise HTTPException(404, "Unknown file")
    try:
        payload, source = await source_bytes(db, version)
    except RuntimeError as exc:
        raise HTTPException(503, "No verified source") from exc
    await record_audit(db, "file.download", "file_version", str(file_id), {"source": source})
    await db.commit()
    return Response(
        payload,
        media_type="application/octet-stream",
        headers={"X-SHA256": version.checksum_sha256, "Content-Disposition": "attachment"},
    )


async def repair(db, replica, version, target):
    job = await db.scalar(
        select(ReplicationJob).where(ReplicationJob.file_version_id == version.id, ReplicationJob.node_id == target.id)
    )
    replica.updated_at = datetime.now(UTC)
    replica.attempts += 1
    if job:
        job.attempts += 1
    try:
        data, source = await source_bytes(db, version, target.id)
        await put_bytes(target.node_key, version.storage_path, data, version.checksum_sha256)
        replica.state, replica.checksum_sha256, replica.verified_at, replica.last_error = (
            "verified",
            version.checksum_sha256,
            datetime.now(UTC),
            None,
        )
        if job:
            job.state, job.next_attempt_at, job.last_error = "complete", None, None
        await record_audit(
            db, "replica.repair", "file_version", str(version.id), {"target": target.node_key, "source": source}
        )
        await db.commit()
        return {"repaired": True, "target": target.node_key, "source": source}
    except (RuntimeError, EOFError, ValueError, OSError) as exc:
        replica.state, replica.last_error = "failed", type(exc).__name__
        if job:
            job.state = "exhausted" if job.attempts >= 5 else "retry"
            job.next_attempt_at = datetime.now(UTC) + timedelta(seconds=2 ** min(job.attempts, 6))
            job.last_error = replica.last_error
        await record_audit(db, "replica.failed", "file_version", str(version.id), {"node": target.node_key})
        await db.commit()
        raise HTTPException(502, "Repair unavailable") from exc


@app.post("/v1/maintenance/repair")
async def check_replicas(db: AsyncSession = Depends(db_session)):
    checked = 0
    for _ in range(12):
        row = (
            await db.execute(
                select(FileReplica, FileVersion, EdgeNode, ReplicationJob)
                .join(FileVersion, FileVersion.id == FileReplica.file_version_id)
                .join(EdgeNode, EdgeNode.id == FileReplica.node_id)
                .join(
                    ReplicationJob,
                    (ReplicationJob.file_version_id == FileVersion.id) & (ReplicationJob.node_id == EdgeNode.id),
                )
                .where(
                    FileReplica.updated_at < func.now() - timedelta(seconds=10),
                    EdgeNode.last_heartbeat > func.now() - timedelta(seconds=15),
                    (ReplicationJob.state != "exhausted"),
                    (ReplicationJob.next_attempt_at.is_(None)) | (ReplicationJob.next_attempt_at <= func.now()),
                )
                .order_by(FileReplica.updated_at)
                .limit(1)
                .with_for_update(of=FileReplica, skip_locked=True)
            )
        ).first()
        if not row:
            break
        replica, version, node, job = row
        replica.updated_at = datetime.now(UTC)
        checked += 1
        try:
            data, digest = await get_bytes(node.node_key, version.storage_path, FILE_ACCESS_TOKEN)
            if digest != version.checksum_sha256 or len(data) != version.byte_size:
                raise RuntimeError("Invalid replica")
            replica.state, replica.verified_at, replica.last_error = "verified", datetime.now(UTC), None
            job.state, job.last_error, job.next_attempt_at = "complete", None, None
            await db.commit()
        except (RuntimeError, OSError, ValueError, EOFError):
            if job.state == "complete":
                job.attempts = 0
            with suppress(HTTPException):
                await repair(db, replica, version, node)
    return {"checked": checked}


async def reconcile():
    while True:
        await asyncio.sleep(4)
        try:
            async with Session() as db:
                await check_replicas(db)
        except Exception:
            logging.getLogger(__name__).exception("Replica check failed")


@app.get("/v1/replicas")
async def replicas(db: AsyncSession = Depends(db_session)):
    rows = await db.execute(
        select(FileReplica, FileVersion, FileObject, EdgeNode)
        .join(FileVersion, FileVersion.id == FileReplica.file_version_id)
        .join(FileObject, FileObject.id == FileVersion.file_id)
        .join(EdgeNode, EdgeNode.id == FileReplica.node_id)
        .order_by(FileVersion.created_at.desc())
    )
    return [
        {
            "file_key": o.file_key,
            "version": v.version,
            "node_key": n.node_key,
            "state": r.state,
            "verified_at": r.verified_at,
            "attempts": r.attempts,
            "version_id": v.id,
        }
        for r, v, o, n in rows
    ]


@app.get("/v1/rotations")
async def rotations(db: AsyncSession = Depends(db_session)):
    rows = await db.execute(
        select(CertificateDeployment, Certificate, EdgeNode)
        .join(Certificate, Certificate.id == CertificateDeployment.certificate_id)
        .join(EdgeNode, EdgeNode.id == CertificateDeployment.node_id)
        .order_by(CertificateDeployment.acknowledged_at.desc())
    )
    return [
        {
            "node_key": n.node_key,
            "version": c.version,
            "state": d.state,
            "acknowledged_at": d.acknowledged_at,
            "fingerprint": c.fingerprint_sha256,
            "error": d.error,
        }
        for d, c, n in rows
    ]


@app.get("/v1/settings")
async def settings(request: Request):
    return {
        "role": request.state.role,
        "storage": "S3 + edge" if OBJECT_STORE else "Edge replicas",
        "upload_limit": MAX_UPLOAD_BYTES,
        "cache_ttl_seconds": 5,
        "ticket_seconds": 300,
        "nodes": list(ENDPOINTS),
    }
