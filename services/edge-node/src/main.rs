//! EdgeVault's bounded, streaming TCP/TLS file-delivery data plane.
//! Protocol: `EV/1 GET <id> <relative-path> <offset> [length] <ticket>`.

use anyhow::{bail, Context};
use arc_swap::ArcSwapOption;
use rustls::{
    pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
    ServerConfig,
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    env, io,
    path::{Component, Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{
    fs::File,
    io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    sync::{Mutex, Semaphore},
    time::timeout,
};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

const PROTOCOL_VERSION: &str = "EV/1";
const REQUEST_LINE_MAX: usize = 1024;
const COPY_BUFFER: usize = 64 * 1024;

struct Limits {
    idle_timeout: AtomicU64,
    tls_handshake_timeout: Duration,
    max_per_client: usize,
}

struct State {
    root: PathBuf,
    limits: Limits,
    accepting: AtomicBool,
    active_connections: AtomicU64,
    requests_total: AtomicU64,
    transfers_ok: AtomicU64,
    transfers_failed: AtomicU64,
    bytes_transferred: AtomicU64,
    uploads_total: AtomicU64,
    upload_failures_total: AtomicU64,
    max_file_bytes: AtomicU64,
    applied_config_version: AtomicU64,
    config_reload_total: AtomicU64,
    config_reload_failed_total: AtomicU64,
    connection_slots: Arc<Semaphore>,
    clients: Mutex<HashMap<String, usize>>,
    tls: ArcSwapOption<ServerConfig>,
    shutdown: CancellationToken,
    access_token: Option<String>,
    replication_token: Option<String>,
    config_path: PathBuf,
}
#[derive(Debug)]
struct Request {
    id: String,
    path: PathBuf,
    offset: u64,
    length: Option<u64>,
    access_token: Option<String>,
}
#[derive(Debug)]
struct PutRequest {
    id: String,
    path: PathBuf,
    size: u64,
    checksum: String,
    token: String,
}

fn config(name: &str, default: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}
fn safe_relative_path(raw: &str) -> Result<PathBuf, &'static str> {
    let candidate = Path::new(raw);
    if raw.is_empty()
        || candidate.is_absolute()
        || candidate.components().any(|p| {
            matches!(
                p,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err("invalid_path");
    }
    Ok(candidate.to_owned())
}
fn parse_request(line: &str) -> Result<Request, &'static str> {
    let fields: Vec<_> = line.split_whitespace().collect();
    if !(5..=7).contains(&fields.len()) || fields[0] != PROTOCOL_VERSION || fields[1] != "GET" {
        return Err("bad_request");
    }
    if fields[2].is_empty()
        || fields[2].len() > 128
        || !fields[2]
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err("invalid_request_id");
    }
    let offset = fields[4].parse().map_err(|_| "bad_offset")?;
    let (length, access_token) = match fields.len() {
        5 => (None, None),
        6 => match fields[5].parse() {
            Ok(length) => (Some(length), None),
            Err(_) => (None, Some(fields[5].to_owned())),
        },
        7 => (
            Some(fields[5].parse().map_err(|_| "bad_length")?),
            Some(fields[6].to_owned()),
        ),
        _ => unreachable!(),
    };
    Ok(Request {
        id: fields[2].to_owned(),
        path: safe_relative_path(fields[3])?,
        offset,
        length,
        access_token,
    })
}
fn parse_put(line: &str) -> Result<PutRequest, &'static str> {
    let fields: Vec<_> = line.split_whitespace().collect();
    if fields.len() != 7 || fields[0] != PROTOCOL_VERSION || fields[1] != "PUT" {
        return Err("bad_request");
    }
    if fields[2].is_empty()
        || fields[2].len() > 128
        || !fields[2]
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err("invalid_request_id");
    }
    if fields[5].len() != 64 || !fields[5].bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("bad_checksum");
    }
    Ok(PutRequest {
        id: fields[2].to_owned(),
        path: safe_relative_path(fields[3])?,
        size: fields[4].parse().map_err(|_| "bad_size")?,
        checksum: fields[5].to_ascii_lowercase(),
        token: fields[6].to_owned(),
    })
}
fn load_tls_config(cert_path: &Path, key_path: &Path) -> anyhow::Result<ServerConfig> {
    let cert_chain = CertificateDer::pem_file_iter(cert_path)?
        .collect::<Result<Vec<_>, _>>()
        .context("parse certificate PEM")?;
    if cert_chain.is_empty() {
        bail!("certificate chain is empty");
    }
    let key = PrivateKeyDer::from_pem_file(key_path).context("read private key PEM")?;
    ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(cert_chain, key)
        .context("certificate and private key do not match")
}
async fn send_error<S: AsyncWrite + Unpin>(stream: &mut S, id: &str, code: &str) -> io::Result<()> {
    stream
        .write_all(format!("{PROTOCOL_VERSION} ERR {id} {code}\n").as_bytes())
        .await
}
async fn client_enter(state: &State, client: &str) -> bool {
    let mut clients = state.clients.lock().await;
    let count = clients.entry(client.to_owned()).or_default();
    if *count >= state.limits.max_per_client {
        return false;
    }
    *count += 1;
    true
}
async fn client_exit(state: &State, client: &str) {
    let mut clients = state.clients.lock().await;
    if let Some(count) = clients.get_mut(client) {
        *count -= 1;
        if *count == 0 {
            clients.remove(client);
        }
    }
}
async fn digest_file(path: &Path) -> io::Result<String> {
    let mut file = File::open(path).await?;
    let mut hash = Sha256::new();
    let mut buffer = [0_u8; COPY_BUFFER];
    loop {
        let n = file.read(&mut buffer).await?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(hex::encode(hash.finalize()))
}
fn authorized(key: &Option<String>, request: &Request) -> bool {
    use aws_lc_rs::hmac;
    let (Some(secret), Some(token)) = (key, &request.access_token) else {
        return false;
    };
    let Some((exp, mac)) = token.split_once('.') else {
        return false;
    };
    let Ok(expiry) = exp.parse::<u64>() else {
        return false;
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    if expiry <= now || expiry > now + 330 {
        return false;
    }
    let Ok(signature) = hex::decode(mac) else {
        return false;
    };
    let message = format!("{}:{}", exp, request.path.display());
    hmac::verify(
        &hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()),
        message.as_bytes(),
        &signature,
    )
    .is_ok()
}
fn matches_token(expected: &Option<String>, supplied: Option<&str>) -> bool {
    match expected {
        None => false,
        Some(expected) => supplied
            .map(|token| bool::from(expected.as_bytes().ct_eq(token.as_bytes())))
            .unwrap_or(false),
    }
}
async fn read_request_line<S: AsyncRead + Unpin>(stream: &mut S) -> io::Result<String> {
    let mut line = Vec::with_capacity(128);
    while line.len() <= REQUEST_LINE_MAX {
        let mut byte = [0_u8; 1];
        if stream.read(&mut byte).await? == 0 {
            break;
        }
        line.push(byte[0]);
        if byte[0] == b'\n' {
            break;
        }
    }
    String::from_utf8(line)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "request is not UTF-8"))
}
async fn receive_put<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    state: &State,
    request: PutRequest,
) -> io::Result<bool> {
    if !matches_token(&state.replication_token, Some(&request.token)) {
        send_error(stream, &request.id, "unauthorized").await?;
        return Ok(false);
    }
    if request.size > state.max_file_bytes.load(Ordering::Relaxed) {
        send_error(stream, &request.id, "file_too_large").await?;
        return Ok(false);
    }
    let parts: Vec<_> = request.path.iter().collect();
    if parts.len() != 3
        || parts[0] != "objects"
        || parts.iter().any(|p| p.to_string_lossy().starts_with('.'))
    {
        send_error(stream, &request.id, "invalid_path").await?;
        return Ok(false);
    }
    let target = state.root.join(&request.path);
    for p in [
        state.root.join("objects"),
        state.root.join("objects").join(parts[1]),
        target.clone(),
    ] {
        if p.is_symlink() {
            return Err(io::Error::other("unsafe symlink"));
        }
    }
    let Some(parent) = target.parent() else {
        send_error(stream, &request.id, "invalid_path").await?;
        return Ok(false);
    };
    tokio::fs::create_dir_all(parent).await?;
    let canonical_parent = tokio::fs::canonicalize(parent).await?;
    if !canonical_parent.starts_with(&state.root) {
        send_error(stream, &request.id, "invalid_path").await?;
        return Ok(false);
    }
    let temporary = parent.join(format!(".{}.{}.partial", request.id, std::process::id()));
    let mut file = File::options()
        .write(true)
        .create_new(true)
        .open(&temporary)
        .await?;
    let mut digest = Sha256::new();
    let mut remaining = request.size;
    let mut buffer = [0_u8; COPY_BUFFER];
    while remaining > 0 {
        let n = stream
            .read(&mut buffer[..remaining.min(COPY_BUFFER as u64) as usize])
            .await?;
        if n == 0 {
            let _ = tokio::fs::remove_file(&temporary).await;
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "upload ended early",
            ));
        }
        file.write_all(&buffer[..n]).await?;
        digest.update(&buffer[..n]);
        remaining -= n as u64;
    }
    file.sync_all().await?;
    drop(file);
    let checksum = hex::encode(digest.finalize());
    if checksum != request.checksum {
        let _ = tokio::fs::remove_file(&temporary).await;
        send_error(stream, &request.id, "checksum_mismatch").await?;
        return Ok(false);
    }
    let published = tokio::fs::hard_link(&temporary, &target).await;
    tokio::fs::remove_file(&temporary).await?;
    if let Err(e) = published {
        if e.kind() != io::ErrorKind::AlreadyExists || digest_file(&target).await? != checksum {
            send_error(stream, &request.id, "immutable_conflict").await?;
            return Ok(false);
        }
    }
    stream
        .write_all(format!("{PROTOCOL_VERSION} OK {} 0 {checksum}\n", request.id).as_bytes())
        .await?;
    stream.flush().await?;
    state.uploads_total.fetch_add(1, Ordering::Relaxed);
    Ok(true)
}

/// `true` means a complete file transfer, not merely a syntactically valid response.
async fn transfer<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    peer: String,
    state: Arc<State>,
) -> io::Result<bool> {
    if !client_enter(&state, &peer).await {
        send_error(&mut stream, "unknown", "client_limit").await?;
        return Ok(false);
    }
    let result = timeout(Duration::from_secs(180), async {
        let line = match timeout(
            Duration::from_secs(state.limits.idle_timeout.load(Ordering::Acquire)),
            read_request_line(&mut stream),
        )
        .await
        {
            Ok(Ok(line)) => line,
            Ok(Err(error)) => return Err(error),
            Err(_) => {
                send_error(&mut stream, "unknown", "idle_timeout").await?;
                return Ok(false);
            }
        };
        if line.len() > REQUEST_LINE_MAX {
            send_error(&mut stream, "unknown", "request_too_large").await?;
            return Ok(false);
        }
        if line.split_whitespace().nth(1) == Some("PUT") {
            let request = match parse_put(&line) {
                Ok(request) => request,
                Err(code) => {
                    send_error(&mut stream, "unknown", code).await?;
                    return Ok(false);
                }
            };
            state.requests_total.fetch_add(1, Ordering::Relaxed);
            let outcome = receive_put(&mut stream, &state, request).await;
            if !matches!(outcome, Ok(true)) {
                state.upload_failures_total.fetch_add(1, Ordering::Relaxed);
            }
            return outcome;
        }
        let request = match parse_request(&line) {
            Ok(request) => request,
            Err(code) => {
                send_error(&mut stream, "unknown", code).await?;
                return Ok(false);
            }
        };
        state.requests_total.fetch_add(1, Ordering::Relaxed);
        if !authorized(&state.access_token, &request) {
            send_error(&mut stream, &request.id, "unauthorized").await?;
            return Ok(false);
        }
        // Canonical containment blocks a safe-looking path that enters an out-of-root symlink.
        let path = match tokio::fs::canonicalize(state.root.join(&request.path)).await {
            Ok(path) if path.starts_with(&state.root) => path,
            _ => {
                send_error(&mut stream, &request.id, "not_found").await?;
                return Ok(false);
            }
        };
        let meta = match tokio::fs::metadata(&path).await {
            Ok(meta) if meta.is_file() => meta,
            _ => {
                send_error(&mut stream, &request.id, "not_found").await?;
                return Ok(false);
            }
        };
        if meta.len() > state.max_file_bytes.load(Ordering::Relaxed) {
            send_error(&mut stream, &request.id, "file_too_large").await?;
            return Ok(false);
        }
        if request.offset > meta.len() {
            send_error(&mut stream, &request.id, "range_not_satisfiable").await?;
            return Ok(false);
        }
        let count = request
            .length
            .unwrap_or(meta.len() - request.offset)
            .min(meta.len() - request.offset);
        let digest = digest_file(&path).await?;
        stream
            .write_all(
                format!("{PROTOCOL_VERSION} OK {} {count} {digest}\n", request.id).as_bytes(),
            )
            .await?;
        let mut file = File::open(&path).await?;
        file.seek(io::SeekFrom::Start(request.offset)).await?;
        let mut remaining = count;
        let mut buffer = [0_u8; COPY_BUFFER];
        while remaining > 0 {
            let n = file
                .read(&mut buffer[..remaining.min(COPY_BUFFER as u64) as usize])
                .await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "file changed during transfer",
                ));
            }
            stream.write_all(&buffer[..n]).await?;
            remaining -= n as u64;
        }
        stream.flush().await?;
        // Emit TLS close_notify (or half-close plaintext) after the final byte.
        // Dropping a busy TLS stream can otherwise surface as ECONNRESET to clients.
        stream.shutdown().await?;
        state.bytes_transferred.fetch_add(count, Ordering::Relaxed);
        Ok(true)
    })
    .await
    .unwrap_or_else(|_| Err(io::Error::new(io::ErrorKind::TimedOut, "transfer timeout")));
    client_exit(&state, &peer).await;
    result
}
async fn metrics_server(address: String, state: Arc<State>) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&address).await?;
    info!(%address, "metrics endpoint started");
    loop {
        let (mut stream, _) = listener.accept().await?;
        let mut body = format!("# TYPE edgevault_active_connections gauge\nedgevault_active_connections {}\n# TYPE edgevault_requests_total counter\nedgevault_requests_total {}\n# TYPE edgevault_transfer_success_total counter\nedgevault_transfer_success_total {}\n# TYPE edgevault_transfer_failure_total counter\nedgevault_transfer_failure_total {}\n# TYPE edgevault_bytes_transferred_total counter\nedgevault_bytes_transferred_total {}\n# TYPE edgevault_replication_uploads_total counter\nedgevault_replication_uploads_total {}\n# TYPE edgevault_replication_upload_failures_total counter\nedgevault_replication_upload_failures_total {}\n# TYPE edgevault_runtime_config_version gauge\nedgevault_runtime_config_version {}\n# TYPE edgevault_runtime_config_reload_total counter\nedgevault_runtime_config_reload_total {}\n# TYPE edgevault_runtime_config_reload_failed_total counter\nedgevault_runtime_config_reload_failed_total {}\n", state.active_connections.load(Ordering::Relaxed), state.requests_total.load(Ordering::Relaxed), state.transfers_ok.load(Ordering::Relaxed), state.transfers_failed.load(Ordering::Relaxed), state.bytes_transferred.load(Ordering::Relaxed), state.uploads_total.load(Ordering::Relaxed), state.upload_failures_total.load(Ordering::Relaxed), state.applied_config_version.load(Ordering::Relaxed), state.config_reload_total.load(Ordering::Relaxed), state.config_reload_failed_total.load(Ordering::Relaxed));
        body.push_str(&format!(
            "edgevault_max_file_bytes {}\nedgevault_idle_seconds {}\n",
            state.max_file_bytes.load(Ordering::Acquire),
            state.limits.idle_timeout.load(Ordering::Acquire)
        ));
        tokio::spawn(async move {
            let mut request = [0; 1024];
            let _ = timeout(Duration::from_secs(1), stream.read(&mut request)).await;
            let _ = stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\n\r\n{}", body.len(), body).as_bytes()).await;
        });
    }
}
fn spawn_tls_reloader(state: Arc<State>, cert_path: PathBuf, key_path: PathBuf) {
    tokio::spawn(async move {
        let mut last = (None, None);
        let mut ticker = tokio::time::interval(Duration::from_secs(2));
        loop {
            ticker.tick().await;
            let modified = (
                std::fs::metadata(&cert_path)
                    .and_then(|m| m.modified())
                    .ok(),
                std::fs::metadata(&key_path).and_then(|m| m.modified()).ok(),
            );
            if modified == last {
                continue;
            }
            match load_tls_config(&cert_path, &key_path) {
                Ok(config) => {
                    state.tls.store(Some(Arc::new(config)));
                    last = modified;
                    info!("TLS material reloaded for new connections");
                }
                Err(error) => {
                    warn!(%error, "TLS reload rejected; retaining last known-good configuration")
                }
            }
        }
    });
}
fn apply_runtime(state: &State, path: &Path) -> anyhow::Result<()> {
    let data: serde_json::Value = serde_json::from_slice(&std::fs::read(path)?)?;
    let version = data["version"].as_u64().context("version")?;
    let limit = data["max_file_bytes"].as_u64().context("max_file_bytes")?;
    let idle = match data.get("idle_timeout_seconds") {
        Some(v) => v.as_u64().context("idle_timeout_seconds")?,
        None => 30,
    };
    if !(1..=1 << 40).contains(&limit) || !(2..=120).contains(&idle) || version > i32::MAX as u64 {
        bail!("invalid runtime limits")
    }
    state.max_file_bytes.store(limit, Ordering::Release);
    state.limits.idle_timeout.store(idle, Ordering::Release);
    state
        .applied_config_version
        .store(version, Ordering::Release);
    state.config_reload_total.fetch_add(1, Ordering::Relaxed);
    info!(version, limit, idle, "runtime configuration applied");
    Ok(())
}
fn spawn_config_reloader(state: Arc<State>) -> anyhow::Result<()> {
    let backup = state.root.join("edgevault-config.last-known-good.json");
    if state.config_path.exists() || backup.exists() {
        apply_runtime(&state, &state.config_path).or_else(|_| apply_runtime(&state, &backup))?;
    }
    tokio::spawn(async move {
        let mut last = None;
        loop {
            let modified = std::fs::metadata(&state.config_path)
                .and_then(|m| m.modified())
                .ok();
            if modified.is_some() && modified != last {
                if let Err(error) = apply_runtime(&state, &state.config_path) {
                    state
                        .config_reload_failed_total
                        .fetch_add(1, Ordering::Relaxed);
                    warn!(%error,"retaining previous limits");
                }
                last = modified;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });
    Ok(())
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter("info")
        .init();
    let address = env::var("EDGEVAULT_LISTEN").unwrap_or_else(|_| "0.0.0.0:7100".into());
    let configured_root =
        PathBuf::from(env::var("EDGEVAULT_STORAGE_ROOT").unwrap_or_else(|_| "/data".into()));
    std::fs::create_dir_all(&configured_root)?;
    let root = configured_root.canonicalize()?;
    let state = Arc::new(State {
        root,
        limits: Limits {
            idle_timeout: AtomicU64::new(config("EDGEVAULT_IDLE_TIMEOUT_SECS", 30)),
            tls_handshake_timeout: Duration::from_secs(config(
                "EDGEVAULT_TLS_HANDSHAKE_TIMEOUT_SECS",
                10,
            )),
            // Defaults permit the documented 10-client local benchmark while still
            // bounding a single client/IP below the process-wide 128 connections.
            max_per_client: config("EDGEVAULT_MAX_PER_CLIENT", 64) as usize,
        },
        accepting: AtomicBool::new(true),
        active_connections: AtomicU64::new(0),
        requests_total: AtomicU64::new(0),
        transfers_ok: AtomicU64::new(0),
        transfers_failed: AtomicU64::new(0),
        bytes_transferred: AtomicU64::new(0),
        uploads_total: AtomicU64::new(0),
        upload_failures_total: AtomicU64::new(0),
        max_file_bytes: AtomicU64::new(config("EDGEVAULT_MAX_FILE_BYTES", 1 << 30)),
        applied_config_version: AtomicU64::new(0),
        config_reload_total: AtomicU64::new(0),
        config_reload_failed_total: AtomicU64::new(0),
        connection_slots: Arc::new(Semaphore::new(
            config("EDGEVAULT_MAX_CONNECTIONS", 128) as usize
        )),
        clients: Mutex::new(HashMap::new()),
        tls: ArcSwapOption::empty(),
        shutdown: CancellationToken::new(),
        access_token: env::var("EDGEVAULT_FILE_ACCESS_TOKEN")
            .ok()
            .filter(|v| !v.is_empty()),
        replication_token: env::var("EDGEVAULT_REPLICATION_TOKEN")
            .ok()
            .filter(|v| !v.is_empty()),
        config_path: PathBuf::from(
            env::var("EDGEVAULT_RUNTIME_CONFIG")
                .unwrap_or_else(|_| "/data/edgevault-config.json".into()),
        ),
    });
    if let (Ok(cert), Ok(key)) = (
        env::var("EDGEVAULT_TLS_CERT"),
        env::var("EDGEVAULT_TLS_KEY"),
    ) {
        let cert_path = PathBuf::from(cert);
        let key_path = PathBuf::from(key);
        // Fail closed: a TLS-configured node never opens a plaintext acceptance window.
        state
            .tls
            .store(Some(Arc::new(load_tls_config(&cert_path, &key_path)?)));
        spawn_tls_reloader(state.clone(), cert_path, key_path);
    } else {
        bail!("TLS certificate and key required");
    }
    if let Ok(metrics) = env::var("EDGEVAULT_METRICS_LISTEN") {
        tokio::spawn(metrics_server(metrics, state.clone()));
    }
    spawn_config_reloader(state.clone())?;
    let listener = TcpListener::bind(&address).await?;
    info!(%address, protocol = PROTOCOL_VERSION, "edge node started");
    let shutdown = state.shutdown.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        shutdown.cancel();
    });
    loop {
        tokio::select! { _ = state.shutdown.cancelled() => { state.accepting.store(false, Ordering::Release); info!("shutdown requested"); break; }, accepted = listener.accept() => { let (stream, addr) = accepted?; let Ok(permit) = state.connection_slots.clone().try_acquire_owned() else { let mut stream = stream; let _ = send_error(&mut stream, "unknown", "server_busy").await; continue; }; state.active_connections.fetch_add(1, Ordering::AcqRel); let state = state.clone(); let peer = addr.ip().to_string(); tokio::spawn(async move { let _permit = permit; let completed = if let Some(config) = state.tls.load_full() { match timeout(state.limits.tls_handshake_timeout, TlsAcceptor::from(config).accept(stream)).await { Ok(Ok(tls)) => transfer(tls, peer, state.clone()).await, Ok(Err(error)) => { warn!(%error, "TLS handshake failed"); Ok(false) }, Err(_) => { warn!("TLS handshake timed out"); Ok(false) } } } else { transfer(stream, peer, state.clone()).await }; match completed { Ok(true) => { state.transfers_ok.fetch_add(1, Ordering::Relaxed); }, Ok(false) | Err(_) => { state.transfers_failed.fetch_add(1, Ordering::Relaxed); } } state.active_connections.fetch_sub(1, Ordering::AcqRel); }); } }
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fail_closed() {
        assert!(!matches_token(&None, Some("x")));
        assert!(!authorized(
            &Some("test".into()),
            &parse_request("EV/1 GET a obj 0 1.dead").unwrap()
        ));
    }
    #[test]
    fn rejects_path_escape() {
        assert!(safe_relative_path("../secret").is_err());
        assert!(safe_relative_path("/etc/passwd").is_err());
    }
    #[test]
    fn parses_range_request() {
        let request = parse_request("EV/1 GET abc-123 file.txt 4 7").unwrap();
        assert_eq!(request.offset, 4);
        assert_eq!(request.length, Some(7));
    }
    #[test]
    fn rejects_bad_identifier() {
        assert_eq!(
            parse_request("EV/1 GET ! bad 0").unwrap_err(),
            "invalid_request_id"
        );
    }
}
