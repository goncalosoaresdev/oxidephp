mod redis;

use anyhow::{anyhow, Context, Result};
use arc_swap::ArcSwapOption;
use bytes::{Bytes, BytesMut};
use crossbeam_channel::{bounded, select, Receiver, Sender};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Uri};
use parking_lot::Mutex;
use oxide_php_sys::{
    runtime_php_init, runtime_php_run_worker, runtime_php_shutdown, runtime_php_version,
    RuntimeCAmqpDelivery, RuntimeCAmqpPublish, RuntimeCRequest, RuntimeEvent, RuntimeHeader,
    RuntimeRustCallbacks, RuntimeUploadedFile, RuntimeWorkerOptions, RUNTIME_AFTER_CONTINUE,
    RUNTIME_AFTER_GC, RUNTIME_AFTER_RECYCLE, RUNTIME_AMQP_ACK, RUNTIME_AMQP_ERROR,
    RUNTIME_AMQP_NACK, RUNTIME_AMQP_REJECT, RUNTIME_AMQP_REJECT_REQUEUE, RUNTIME_AMQP_REQUEUE,
    RUNTIME_AMQP_TIMEOUT, RUNTIME_EVENT_IO_DONE, RUNTIME_EVENT_REQUEST, RUNTIME_EVENT_SHUTDOWN,
    RUNTIME_IO_KIND_HTTP, RUNTIME_IO_KIND_REDIS, RUNTIME_IO_KIND_SLEEP,
};
use redis::AsyncRedisPool;
use std::collections::HashMap;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::fmt;
use std::fs::OpenOptions;
use std::future::Future;
use std::io::Write;
use std::path::PathBuf;
use std::pin::Pin;
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};
use tracing::{error, info, warn};

const MAX_PENDING_IO_OPS: usize = 1024;
const MAX_ASYNC_HTTP_BODY_BYTES: usize = 16 * 1024 * 1024;
const STREAM_CHUNK_SEND_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_UPLOADED_FILES: usize = 64;
const MAX_MULTIPART_PARTS: usize = 1000;
const DECODE_ARENA_SHRINK_THRESHOLD: usize = 64 * 1024;
const UPLOAD_ERR_OK: c_int = 0;
const UPLOAD_ERR_NO_FILE: c_int = 4;
const UPLOAD_ERR_CANT_WRITE: c_int = 7;

static UPLOAD_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Returns the embedded `libphp` version compiled into this runtime (e.g. `"8.4.5"`).
pub fn php_version() -> &'static str {
    unsafe {
        let ptr = runtime_php_version();
        if ptr.is_null() {
            "unknown"
        } else {
            CStr::from_ptr(ptr).to_str().unwrap_or("unknown")
        }
    }
}

/// Detect effective CPU count honoring Linux cgroup v2 (`cpu.max`) and v1 (`cfs_quota_us`),
/// preventing Tokio and PHP worker thread oversubscription in containerized environments.
pub fn detect_container_cpus() -> usize {
    let host_cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2);

    if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/cpu.max") {
        let mut parts = content.split_whitespace();
        if let (Some(quota_str), Some(period_str)) = (parts.next(), parts.next()) {
            if quota_str != "max" {
                if let (Ok(quota), Ok(period)) =
                    (quota_str.parse::<u64>(), period_str.parse::<u64>())
                {
                    if quota > 0 && period > 0 {
                        let cpus = quota.div_ceil(period) as usize;
                        return cpus.clamp(1, host_cpus);
                    }
                }
            }
        }
    }

    if let (Ok(q), Ok(p)) = (
        std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_quota_us"),
        std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_period_us"),
    ) {
        if let (Ok(quota), Ok(period)) = (q.trim().parse::<i64>(), p.trim().parse::<i64>()) {
            if quota > 0 && period > 0 {
                let cpus = ((quota + period - 1) / period) as usize;
                return cpus.clamp(1, host_cpus);
            }
        }
    }

    host_cpus.max(1)
}

#[derive(Debug, Clone)]
pub struct PhpRequest {
    pub method: Method,
    pub uri: Uri,
    pub body: Bytes,
    pub remote_addr: Arc<str>,
    pub headers: Arc<HeaderMap>,
}

#[inline]
fn static_cgi_header_key(name: &str) -> Option<&'static str> {
    // http::HeaderName::as_str() is guaranteed lowercase ASCII, enabling exact byte matches.
    match name {
        "host" => Some("HTTP_HOST"),
        "accept" => Some("HTTP_ACCEPT"),
        "cookie" => Some("HTTP_COOKIE"),
        "origin" => Some("HTTP_ORIGIN"),
        "referer" => Some("HTTP_REFERER"),
        "user-agent" => Some("HTTP_USER_AGENT"),
        "connection" => Some("HTTP_CONNECTION"),
        "x-request-id" => Some("HTTP_X_REQUEST_ID"),
        "traceparent" => Some("HTTP_TRACEPARENT"),
        "tracestate" => Some("HTTP_TRACESTATE"),
        "authorization" => Some("HTTP_AUTHORIZATION"),
        "cache-control" => Some("HTTP_CACHE_CONTROL"),
        "if-none-match" => Some("HTTP_IF_NONE_MATCH"),
        "accept-encoding" => Some("HTTP_ACCEPT_ENCODING"),
        "accept-language" => Some("HTTP_ACCEPT_LANGUAGE"),
        "x-forwarded-for" => Some("HTTP_X_FORWARDED_FOR"),
        "x-forwarded-host" => Some("HTTP_X_FORWARDED_HOST"),
        "x-requested-with" => Some("HTTP_X_REQUESTED_WITH"),
        "x-forwarded-proto" => Some("HTTP_X_FORWARDED_PROTO"),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy)]
enum StrRef {
    Direct(*const c_char, usize),
    Arena(usize, usize),
}

// Safety: Direct pointers are only populated from the worker-local PhpRequest currently executing
// on the same OS thread and never outlive that request; Arena indices are plain offsets.
unsafe impl Send for StrRef {}

impl StrRef {
    #[inline]
    fn from_str(s: &str) -> Self {
        Self::Direct(s.as_ptr() as *const c_char, s.len())
    }

    #[inline]
    fn push_arena(arena: &mut String, s: &str) -> Self {
        let start = arena.len();
        arena.push_str(s);
        Self::Arena(start, arena.len())
    }

    #[inline]
    fn resolve(self, arena: &str) -> (*const c_char, usize) {
        match self {
            Self::Direct(ptr, len) => (ptr, len),
            Self::Arena(start, end) => {
                let slice = &arena.as_bytes()[start..end];
                (slice.as_ptr() as *const c_char, slice.len())
            }
        }
    }
}

#[inline]
fn push_c_header(dst: &mut Vec<RuntimeHeader>, k: &str, v: &str) {
    dst.push(RuntimeHeader {
        name: k.as_ptr() as *const c_char,
        name_len: k.len(),
        value: v.as_ptr() as *const c_char,
        value_len: v.len(),
    });
}

fn resolve_c_headers(src: &[(StrRef, StrRef)], arena: &str, dst: &mut Vec<RuntimeHeader>) {
    dst.clear();
    dst.reserve(src.len());
    for &(k, v) in src {
        let (kp, kl) = k.resolve(arena);
        let (vp, vl) = v.resolve(arena);
        dst.push(RuntimeHeader {
            name: kp,
            name_len: kl,
            value: vp,
            value_len: vl,
        });
    }
}

fn percent_decode_ref(input: &str, arena: &mut String, scratch: &mut Vec<u8>) -> StrRef {
    if memchr::memchr2(b'%', b'+', input.as_bytes()).is_none() {
        return StrRef::from_str(input);
    }
    let bytes = input.as_bytes();
    scratch.clear();
    scratch.reserve(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                scratch.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(h), Some(l)) = (from_hex(bytes[i + 1]), from_hex(bytes[i + 2])) {
                    scratch.push((h << 4) | l);
                    i += 3;
                } else {
                    scratch.push(b'%');
                    i += 1;
                }
            }
            b => {
                scratch.push(b);
                i += 1;
            }
        }
    }
    let start = arena.len();
    match std::str::from_utf8(scratch) {
        Ok(s) => arena.push_str(s),
        Err(_) => arena.push_str(&String::from_utf8_lossy(scratch)),
    }
    StrRef::Arena(start, arena.len())
}

fn parse_cookies(
    raw: &str,
    arena: &mut String,
    scratch: &mut Vec<u8>,
    out: &mut Vec<(StrRef, StrRef)>,
) {
    for part in raw.split(';') {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=') {
            out.push((
                StrRef::from_str(k.trim()),
                percent_decode_ref(v.trim(), arena, scratch),
            ));
        }
    }
}

fn parse_urlencoded(
    raw: &str,
    arena: &mut String,
    scratch: &mut Vec<u8>,
    out: &mut Vec<(StrRef, StrRef)>,
) {
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        out.push((
            percent_decode_ref(k, arena, scratch),
            percent_decode_ref(v, arena, scratch),
        ));
    }
}

fn parse_host_and_port(host: &str, is_https: bool) -> (&str, &str) {
    let trimmed = host.trim();
    if trimmed.is_empty() {
        return ("localhost", "8080");
    }
    let default_port = if is_https { "443" } else { "80" };
    if let Some(rest) = trimmed.strip_prefix('[') {
        if let Some(end_bracket) = rest.find(']') {
            let host_part = &trimmed[..=end_bracket + 1];
            let after = &rest[end_bracket + 1..];
            if let Some(port) = after.strip_prefix(':') {
                if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) {
                    return (host_part, port);
                }
            }
            return (host_part, default_port);
        }
    }
    if let Some((h, p)) = trimmed.rsplit_once(':') {
        if !h.is_empty() && !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()) {
            return (h, p);
        }
    }
    (trimmed, default_port)
}

#[derive(Debug, Clone)]
struct UploadedFileStaging {
    field_name: String,
    filename: String,
    mime_type: String,
    tmp_path: String,
    size: usize,
    error: c_int,
}

fn cleanup_temp_paths(paths: &mut Vec<PathBuf>) {
    for path in paths.drain(..) {
        let _ = std::fs::remove_file(path);
    }
}

fn cleanup_uploaded_files(files: &mut Vec<UploadedFileStaging>) {
    for f in files.drain(..) {
        if !f.tmp_path.is_empty() {
            let _ = std::fs::remove_file(&f.tmp_path);
        }
    }
}

fn extract_multipart_boundary(content_type: &str) -> Option<String> {
    let mut parts = content_type.split(';');
    let media_type = parts.next()?.trim();
    if !media_type.eq_ignore_ascii_case("multipart/form-data") {
        return None;
    }
    for param in parts {
        let trimmed = param.trim();
        if let Some((k, v)) = trimmed.split_once('=') {
            if k.trim().eq_ignore_ascii_case("boundary") {
                let mut val = v.trim();
                if val.len() >= 2 && val.starts_with('"') && val.ends_with('"') {
                    val = &val[1..val.len() - 1];
                }
                if !val.is_empty() && val.len() <= 256 {
                    return Some(val.to_string());
                }
            }
        }
    }
    None
}

#[inline]
fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    memchr::memmem::find(haystack, needle)
}

fn parse_disposition_param(header_val: &str, param_name: &str) -> Option<String> {
    for part in header_val.split(';').skip(1) {
        let trimmed = part.trim();
        let Some((k, v)) = trimmed.split_once('=') else {
            continue;
        };
        if !k.trim().eq_ignore_ascii_case(param_name) {
            continue;
        }
        let val = v.trim();
        if val.len() >= 2 && val.starts_with('"') && val.ends_with('"') {
            let inner = &val[1..val.len() - 1];
            let mut unescaped = String::with_capacity(inner.len());
            let mut chars = inner.chars();
            while let Some(c) = chars.next() {
                if c == '\\' {
                    if let Some(next_c) = chars.next() {
                        unescaped.push(next_c);
                    }
                } else {
                    unescaped.push(c);
                }
            }
            return Some(unescaped);
        }
        return Some(val.to_string());
    }
    None
}

fn write_upload_temp_file(data: &[u8]) -> std::io::Result<PathBuf> {
    let pid = std::process::id();
    let dir = std::env::temp_dir();
    for _ in 0..8 {
        let seq = UPLOAD_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = dir.join(format!("oxide-upload-{pid}-{seq}.tmp"));
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        match opts.open(&path) {
            Ok(mut file) => {
                file.write_all(data)?;
                return Ok(path);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "Could not allocate unique upload temp file",
    ))
}

fn parse_multipart_form_data(
    body: &[u8],
    boundary: &str,
    arena: &mut String,
    post_params: &mut Vec<(StrRef, StrRef)>,
    uploaded_files: &mut Vec<UploadedFileStaging>,
) {
    let mut delim = Vec::with_capacity(boundary.len() + 2);
    delim.extend_from_slice(b"--");
    delim.extend_from_slice(boundary.as_bytes());
    let delim_finder = memchr::memmem::Finder::new(&delim);

    let Some(first_pos) = delim_finder.find(body) else {
        return;
    };
    let mut pos = first_pos + delim.len();
    let mut part_count = 0usize;

    while pos < body.len() && part_count < MAX_MULTIPART_PARTS {
        // Closing boundary "--"
        if body[pos..].starts_with(b"--") {
            break;
        }
        if body[pos..].starts_with(b"\r\n") {
            pos += 2;
        } else if body[pos..].starts_with(b"\n") {
            pos += 1;
        } else {
            break;
        }

        let Some(rel_next) = delim_finder.find(&body[pos..]) else {
            break;
        };
        let part_end = pos + rel_next;
        let mut part = &body[pos..part_end];
        pos = part_end + delim.len();
        part_count += 1;

        // Strip single CRLF or LF preceding the next boundary delimiter
        if part.ends_with(b"\r\n") {
            part = &part[..part.len() - 2];
        } else if part.ends_with(b"\n") {
            part = &part[..part.len() - 1];
        }

        let (hdr_bytes, data) = if let Some(sep) = find_bytes(part, b"\r\n\r\n") {
            (&part[..sep], &part[sep + 4..])
        } else if let Some(sep) = find_bytes(part, b"\n\n") {
            (&part[..sep], &part[sep + 2..])
        } else {
            continue;
        };

        let hdr_str = String::from_utf8_lossy(hdr_bytes);
        let mut field_name: Option<String> = None;
        let mut filename: Option<String> = None;
        let mut mime_type: Option<String> = None;

        for line in hdr_str.lines() {
            let line = line.trim_end_matches('\r');
            let Some((hname, hval)) = line.split_once(':') else {
                continue;
            };
            if hname.trim().eq_ignore_ascii_case("content-disposition") {
                field_name = parse_disposition_param(hval, "name");
                filename = parse_disposition_param(hval, "filename");
            } else if hname.trim().eq_ignore_ascii_case("content-type") {
                mime_type = Some(hval.trim().to_string());
            }
        }

        let Some(name) = field_name else {
            continue;
        };

        if let Some(orig_name) = filename {
            if uploaded_files.len() >= MAX_UPLOADED_FILES {
                continue;
            }
            if orig_name.is_empty() && data.is_empty() {
                uploaded_files.push(UploadedFileStaging {
                    field_name: name,
                    filename: String::new(),
                    mime_type: String::new(),
                    tmp_path: String::new(),
                    size: 0,
                    error: UPLOAD_ERR_NO_FILE,
                });
                continue;
            }
            let ct = mime_type.unwrap_or_else(|| "application/octet-stream".to_string());
            match write_upload_temp_file(data) {
                Ok(path) => {
                    uploaded_files.push(UploadedFileStaging {
                        field_name: name,
                        filename: orig_name,
                        mime_type: ct,
                        tmp_path: path.to_string_lossy().into_owned(),
                        size: data.len(),
                        error: UPLOAD_ERR_OK,
                    });
                }
                Err(e) => {
                    warn!(error = %e, field = %name, "Failed to write uploaded temp file");
                    uploaded_files.push(UploadedFileStaging {
                        field_name: name,
                        filename: orig_name,
                        mime_type: ct,
                        tmp_path: String::new(),
                        size: 0,
                        error: UPLOAD_ERR_CANT_WRITE,
                    });
                }
            }
        } else {
            let key_ref = StrRef::push_arena(arena, &name);
            let val_ref = match std::str::from_utf8(data) {
                Ok(s) => StrRef::from_str(s),
                Err(_) => StrRef::push_arena(arena, &String::from_utf8_lossy(data)),
            };
            post_params.push((key_ref, val_ref));
        }
    }
}

#[cfg(test)]
fn percent_decode(input: &str) -> String {
    let mut arena = String::new();
    let mut scratch = Vec::new();
    let r = percent_decode_ref(input, &mut arena, &mut scratch);
    match r {
        StrRef::Direct(_, _) => input.to_string(),
        StrRef::Arena(s, e) => arena[s..e].to_string(),
    }
}

#[inline]
fn from_hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub struct PhpResponse {
    pub status: u16,
    pub headers: HeaderMap,
    pub body: Bytes,
}

#[derive(Debug)]
pub struct PhpStreamResponse {
    pub status: u16,
    pub headers: HeaderMap,
    pub chunks: mpsc::Receiver<Bytes>,
}

#[derive(Debug)]
pub enum PhpExecutionOutput {
    Full(PhpResponse),
    Stream(PhpStreamResponse),
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Incoming AMQP delivery handed from `oxide-amqp` into an embedded ZTS PHP worker.
#[derive(Debug, Clone, Default)]
pub struct AmqpDelivery {
    pub queue: String,
    pub consumer_tag: String,
    pub delivery_tag: u64,
    pub redelivered: bool,
    pub exchange: String,
    pub routing_key: String,
    pub body: Bytes,
    pub headers: Vec<(String, String)>,
    pub content_type: String,
    pub content_encoding: String,
    pub correlation_id: String,
    pub reply_to: String,
    pub message_id: String,
    pub message_type: String,
    pub app_id: String,
    pub user_id: String,
    pub expiration: String,
    pub timestamp: u64,
    pub priority: u8,
    pub delivery_mode: u8,
}

/// Outcome returned by a PHP AMQP handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AmqpAction {
    Ack,
    Nack { requeue: bool },
    Reject { requeue: bool },
    Error(String),
    Timeout,
}

/// Outbound AMQP publish request submitted by PHP via `oxide_amqp_publish()`.
#[derive(Debug, Clone)]
pub struct AmqpPublishRequest {
    pub exchange: String,
    pub routing_key: String,
    pub body: Bytes,
    pub headers: Vec<(String, String)>,
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub correlation_id: Option<String>,
    pub reply_to: Option<String>,
    pub message_id: Option<String>,
    pub message_type: Option<String>,
    pub app_id: Option<String>,
    pub user_id: Option<String>,
    pub expiration: Option<String>,
    pub timestamp: Option<u64>,
    pub priority: Option<u8>,
    pub delivery_mode: u8,
    pub mandatory: bool,
    pub confirm: bool,
}

/// Async AMQP publisher trait implemented by `oxide-amqp` so `oxide-php` stays broker-agnostic.
pub trait AmqpPublisher: Send + Sync {
    fn publish(&self, request: AmqpPublishRequest) -> BoxFuture<'_, Result<()>>;
}

#[derive(Clone)]
pub struct WorkerPoolConfig {
    pub script_path: PathBuf,
    pub workers: usize,
    pub queue_capacity: usize,
    pub max_requests: u64,
    pub max_memory_mb: usize,
    pub gc_interval: u64,
    pub request_timeout_secs: u64,
    pub startup_timeout_secs: u64,
    pub expose_errors: bool,
    pub php_ini: Option<String>,
    pub amqp_publisher: Option<Arc<dyn AmqpPublisher>>,
}

impl fmt::Debug for WorkerPoolConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerPoolConfig")
            .field("script_path", &self.script_path)
            .field("workers", &self.workers)
            .field("queue_capacity", &self.queue_capacity)
            .field("max_requests", &self.max_requests)
            .field("max_memory_mb", &self.max_memory_mb)
            .field("gc_interval", &self.gc_interval)
            .field("request_timeout_secs", &self.request_timeout_secs)
            .field("startup_timeout_secs", &self.startup_timeout_secs)
            .field("expose_errors", &self.expose_errors)
            .field("php_ini", &self.php_ini)
            .field("amqp_publisher", &self.amqp_publisher.is_some())
            .finish()
    }
}

impl Default for WorkerPoolConfig {
    fn default() -> Self {
        let cpus = detect_container_cpus();
        Self {
            script_path: PathBuf::from("worker.php"),
            workers: cpus,
            queue_capacity: cpus * 64,
            max_requests: 0,
            max_memory_mb: 128,
            gc_interval: 250,
            request_timeout_secs: 30,
            startup_timeout_secs: 30,
            expose_errors: false,
            php_ini: None,
            amqp_publisher: None,
        }
    }
}

#[derive(Debug, Default)]
pub struct PoolStats {
    pub php_requests: AtomicU64,
    pub cancelled_requests: AtomicU64,
    pub worker_recycles: AtomicU64,
    pub worker_restarts: AtomicU64,
    pub gc_runs: AtomicU64,
    pub async_io_ops: AtomicU64,
    pub active_workers: AtomicUsize,
    pub peak_php_memory_bytes: AtomicUsize,
    worker_memory_bytes: Box<[AtomicUsize]>,
}

#[derive(Debug, Clone)]
pub struct PoolStatsSnapshot {
    pub php_requests: u64,
    pub cancelled_requests: u64,
    pub worker_recycles: u64,
    pub worker_restarts: u64,
    pub gc_runs: u64,
    pub async_io_ops: u64,
    pub active_workers: usize,
    pub current_php_memory_bytes: usize,
    pub worker_max_php_memory_bytes: usize,
    pub peak_php_memory_bytes: usize,
}

impl PoolStats {
    fn with_workers(workers: usize) -> Self {
        Self {
            worker_memory_bytes: (0..workers)
                .map(|_| AtomicUsize::new(0))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            ..Self::default()
        }
    }

    #[inline]
    fn record_worker_memory(&self, worker_id: usize, memory_bytes: usize) {
        if let Some(slot) = self.worker_memory_bytes.get(worker_id) {
            slot.store(memory_bytes, Ordering::Relaxed);
        }
    }

    pub fn snapshot(&self) -> PoolStatsSnapshot {
        let mut current_total = 0usize;
        let mut current_max = 0usize;
        for slot in self.worker_memory_bytes.iter() {
            let v = slot.load(Ordering::Relaxed);
            current_total = current_total.saturating_add(v);
            if v > current_max {
                current_max = v;
            }
        }
        PoolStatsSnapshot {
            php_requests: self.php_requests.load(Ordering::Relaxed),
            cancelled_requests: self.cancelled_requests.load(Ordering::Relaxed),
            worker_recycles: self.worker_recycles.load(Ordering::Relaxed),
            worker_restarts: self.worker_restarts.load(Ordering::Relaxed),
            gc_runs: self.gc_runs.load(Ordering::Relaxed),
            async_io_ops: self.async_io_ops.load(Ordering::Relaxed),
            active_workers: self.active_workers.load(Ordering::Relaxed),
            current_php_memory_bytes: current_total,
            worker_max_php_memory_bytes: current_max,
            peak_php_memory_bytes: self.peak_php_memory_bytes.load(Ordering::Relaxed),
        }
    }
}

struct Job {
    request: PhpRequest,
    respond_to: oneshot::Sender<PhpExecutionOutput>,
    _permit: OwnedSemaphorePermit,
}

struct AmqpJob {
    delivery: AmqpDelivery,
    respond_to: oneshot::Sender<AmqpAction>,
    _permit: OwnedSemaphorePermit,
}

struct PendingResponder {
    respond_to: Option<oneshot::Sender<PhpExecutionOutput>>,
    _permit: OwnedSemaphorePermit,
    temp_files: Vec<PathBuf>,
}

impl Drop for PendingResponder {
    fn drop(&mut self) {
        cleanup_temp_paths(&mut self.temp_files);
    }
}

struct IoCompletion {
    op_id: u64,
    kind: c_int,
    ok: bool,
    http_status: u16,
    http_headers: Vec<(String, String)>,
    body: Bytes,
    error: String,
}

struct WorkerState {
    worker_id: usize,
    rx: Receiver<Job>,
    amqp_rx: Receiver<AmqpJob>,
    io_tx: Sender<IoCompletion>,
    io_rx: Receiver<IoCompletion>,
    tokio_handle: tokio::runtime::Handle,
    http_client: reqwest::Client,
    redis_pool: AsyncRedisPool,
    amqp_publisher: Option<Arc<dyn AmqpPublisher>>,

    stats: Arc<PoolStats>,
    ready_tx: Option<Sender<Result<(), String>>>,
    max_requests: u64,
    max_memory_bytes: usize,
    gc_interval: u64,
    requests_on_worker: u64,

    /* Sync single-request mode state */
    current_job: Option<Job>,
    active_stream_tx: Option<mpsc::Sender<Bytes>>,
    active_stream_permit: Option<OwnedSemaphorePermit>,
    response_sent: bool,
    php_request_counted: bool,

    /* AMQP consumer mode state */
    current_amqp_job: Option<AmqpJob>,
    amqp_outcome_sent: bool,
    amqp_channel_closed: bool,

    /* Async Fiber mode state (multiple concurrent requests per ZTS thread) */
    next_req_id: u64,
    next_op_id: u64,
    pending_io_ops: usize,
    in_flight_jobs: HashMap<u64, PendingResponder>,
    last_polled_req: Option<PhpRequest>,
    last_io_completion: Option<IoCompletion>,
    http_channel_closed: bool,

    /* Reusable lazy Laravel hydration staging buffers (zero per-request heap allocs) */
    decode_arena: String,
    decode_scratch: Vec<u8>,
    custom_header_spans: Vec<(usize, usize)>,
    server_var_refs: Vec<(StrRef, StrRef)>,
    query_params: Vec<(StrRef, StrRef)>,
    cookies: Vec<(StrRef, StrRef)>,
    post_params: Vec<(StrRef, StrRef)>,
    uploaded_files: Vec<UploadedFileStaging>,

    /* C FFI pointer staging vectors */
    c_headers: Vec<RuntimeHeader>,
    c_server_vars: Vec<RuntimeHeader>,
    c_query_params: Vec<RuntimeHeader>,
    c_cookies: Vec<RuntimeHeader>,
    c_post_params: Vec<RuntimeHeader>,
    c_uploaded_files: Vec<RuntimeUploadedFile>,
    c_io_headers: Vec<RuntimeHeader>,
    c_amqp_headers: Vec<RuntimeHeader>,
}

impl Drop for WorkerState {
    fn drop(&mut self) {
        cleanup_uploaded_files(&mut self.uploaded_files);
    }
}

pub struct WorkerPool {
    tx: ArcSwapOption<Sender<Job>>,
    amqp_tx: ArcSwapOption<Sender<AmqpJob>>,
    limiter: Arc<Semaphore>,
    handles: Mutex<Vec<JoinHandle<()>>>,
    stats: Arc<PoolStats>,
    shutdown_called: Arc<AtomicBool>,
}

impl WorkerPool {
    pub fn start(config: WorkerPoolConfig) -> Result<Self> {
        let script_str = config
            .script_path
            .to_str()
            .ok_or_else(|| anyhow!("Script path is not valid UTF-8"))?;
        let script_cstr = CString::new(script_str).context("Invalid script path")?;

        if !config.script_path.exists() {
            return Err(anyhow!(
                "Worker script does not exist: {}",
                config.script_path.display()
            ));
        }

        let tokio_handle = tokio::runtime::Handle::current();
        let http_client = reqwest::Client::builder()
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(256)
            .tcp_nodelay(true)
            .timeout(Duration::from_secs(config.request_timeout_secs.max(1)))
            .build()
            .context("Failed to build shared async reqwest HTTP client")?;
        let redis_pool =
            AsyncRedisPool::new(Duration::from_secs(config.request_timeout_secs.max(1)));

        let workers = config.workers.max(1);
        let default_ini = concat!(
            "html_errors=0\n",
            "implicit_flush=0\n",
            "max_execution_time=0\n",
            "display_errors=0\n",
            "log_errors=1\n"
        );
        let ini_str = config.php_ini.as_deref().unwrap_or(default_ini);
        let ini_cstr = CString::new(ini_str).context("Invalid PHP INI string")?;

        let init_rc = unsafe { runtime_php_init(workers as c_int, ini_cstr.as_ptr()) };
        if init_rc != 0 {
            return Err(anyhow!("Failed to initialize embedded libphp engine"));
        }

        let max_in_flight = config.queue_capacity.max(workers * 2);
        let (tx, rx) = bounded::<Job>(max_in_flight);
        let (amqp_tx, amqp_rx) = bounded::<AmqpJob>(max_in_flight);
        let (ready_tx, ready_rx) = bounded::<Result<(), String>>(workers);
        let limiter = Arc::new(Semaphore::new(max_in_flight));
        let stats = Arc::new(PoolStats::with_workers(workers));
        let shutdown_called = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::with_capacity(workers);

        let max_memory_bytes = config.max_memory_mb.saturating_mul(1024 * 1024);
        let worker_options = RuntimeWorkerOptions {
            request_timeout_secs: config.request_timeout_secs,
            expose_errors: if config.expose_errors { 1 } else { 0 },
        };

        for worker_id in 0..workers {
            let rx_clone = rx.clone();
            let amqp_rx_clone = amqp_rx.clone();
            let ready_tx_clone = ready_tx.clone();
            let stats_clone = Arc::clone(&stats);
            let shutdown_clone = Arc::clone(&shutdown_called);
            let script_clone = script_cstr.clone();
            let max_requests = config.max_requests;
            let gc_interval = config.gc_interval;
            let handle_clone = tokio_handle.clone();
            let client_clone = http_client.clone();
            let redis_clone = redis_pool.clone();
            let publisher_clone = config.amqp_publisher.clone();

            let handle = thread::Builder::new()
                .name(format!("php-worker-{worker_id}"))
                .spawn(move || {
                    stats_clone.active_workers.fetch_add(1, Ordering::Relaxed);
                    let (io_tx, io_rx) = bounded::<IoCompletion>(MAX_PENDING_IO_OPS);
                    let mut state = Box::new(WorkerState {
                        worker_id,
                        rx: rx_clone,
                        amqp_rx: amqp_rx_clone,
                        io_tx,
                        io_rx,
                        tokio_handle: handle_clone,
                        http_client: client_clone,
                        redis_pool: redis_clone,
                        amqp_publisher: publisher_clone,
                        stats: Arc::clone(&stats_clone),
                        ready_tx: Some(ready_tx_clone),
                        max_requests,
                        max_memory_bytes,
                        gc_interval,
                        requests_on_worker: 0,
                        current_job: None,
                        active_stream_tx: None,
                        active_stream_permit: None,
                        response_sent: false,
                        php_request_counted: false,
                        current_amqp_job: None,
                        amqp_outcome_sent: false,
                        amqp_channel_closed: false,
                        next_req_id: 1,
                        next_op_id: 1,
                        pending_io_ops: 0,
                        in_flight_jobs: HashMap::with_capacity(128),
                        last_polled_req: None,
                        last_io_completion: None,
                        http_channel_closed: false,
                        decode_arena: String::with_capacity(1024),
                        decode_scratch: Vec::with_capacity(256),
                        custom_header_spans: Vec::with_capacity(8),
                        server_var_refs: Vec::with_capacity(24),
                        query_params: Vec::with_capacity(8),
                        cookies: Vec::with_capacity(8),
                        post_params: Vec::with_capacity(8),
                        uploaded_files: Vec::new(),
                        c_headers: Vec::with_capacity(16),
                        c_server_vars: Vec::with_capacity(24),
                        c_query_params: Vec::with_capacity(8),
                        c_cookies: Vec::with_capacity(8),
                        c_post_params: Vec::with_capacity(8),
                        c_uploaded_files: Vec::new(),
                        c_io_headers: Vec::with_capacity(16),
                        c_amqp_headers: Vec::with_capacity(16),
                    });

                    let callbacks = RuntimeRustCallbacks {
                        next_request: Some(cb_next_request),
                        send_response: Some(cb_send_response),
                        start_stream: Some(cb_start_stream),
                        send_chunk: Some(cb_send_chunk),
                        finish_stream: Some(cb_finish_stream),
                        after_request: Some(cb_after_request),
                        log_message: Some(cb_log_message),
                        poll_event: Some(cb_poll_event),
                        finish_request: Some(cb_finish_request),
                        submit_sleep: Some(cb_submit_sleep),
                        submit_http: Some(cb_submit_http),
                        submit_redis: Some(cb_submit_redis),
                        next_amqp_delivery: Some(cb_next_amqp_delivery),
                        finish_amqp_delivery: Some(cb_finish_amqp_delivery),
                        publish_amqp: Some(cb_publish_amqp),
                    };

                    const MAX_RAPID_CRASHES: u32 = 5;
                    let mut rapid_crashes: u32 = 0;

                    loop {
                        let run_started = Instant::now();
                        let state_ptr = (&mut *state as *mut WorkerState) as *mut c_void;
                        let rc = unsafe {
                            runtime_php_run_worker(
                                script_clone.as_ptr(),
                                state_ptr,
                                &callbacks,
                                &worker_options,
                            )
                        };

                        // Fail fast during initial startup readiness barrier
                        if let Some(rtx) = state.ready_tx.take() {
                            let _ = rtx.send(Err(format!(
                                "PHP worker {worker_id} exited before becoming ready (rc={rc})"
                            )));
                            break;
                        }

                        // Clean up any leftover per-request resources on unexpected exit
                        state.active_stream_tx.take();
                        state.active_stream_permit.take();
                        state.current_job.take();
                        if let Some(amqp_job) = state.current_amqp_job.take() {
                            if !state.amqp_outcome_sent {
                                let _ = amqp_job.respond_to.send(AmqpAction::Error(
                                    "PHP worker exited unexpectedly before completing AMQP delivery"
                                        .to_string(),
                                ));
                            }
                        }
                        state.in_flight_jobs.clear();
                        state.pending_io_ops = 0;
                        state.requests_on_worker = 0;
                        stats_clone.record_worker_memory(worker_id, 0);
                        cleanup_uploaded_files(&mut state.uploaded_files);

                        if shutdown_clone.load(Ordering::Acquire)
                            || state.http_channel_closed
                            || state.amqp_channel_closed
                        {
                            break;
                        }

                        if run_started.elapsed() >= Duration::from_secs(10) {
                            rapid_crashes = 0;
                        } else {
                            rapid_crashes += 1;
                        }

                        if rapid_crashes > MAX_RAPID_CRASHES {
                            error!(
                                worker_id,
                                rc,
                                rapid_crashes,
                                "PHP worker exceeded rapid restart limit; stopping worker thread"
                            );
                            break;
                        }

                        let backoff_ms = (100u64 << rapid_crashes.saturating_sub(1).min(4)).min(2000);
                        stats_clone.worker_restarts.fetch_add(1, Ordering::Relaxed);
                        warn!(
                            worker_id,
                            rc,
                            rapid_crashes,
                            backoff_ms,
                            "PHP worker exited unexpectedly; respawning fresh ZTS context"
                        );

                        // Interruptible backoff sleep so SIGTERM exits immediately
                        let sleep_deadline = Instant::now() + Duration::from_millis(backoff_ms);
                        while Instant::now() < sleep_deadline {
                            if shutdown_clone.load(Ordering::Acquire) {
                                break;
                            }
                            thread::sleep(Duration::from_millis(25));
                        }
                        if shutdown_clone.load(Ordering::Acquire) {
                            break;
                        }
                    }

                    stats_clone.record_worker_memory(worker_id, 0);
                    stats_clone.active_workers.fetch_sub(1, Ordering::Release);
                })
                .context("Failed to spawn PHP worker thread")?;

            handles.push(handle);
        }

        drop(ready_tx);

        let pool = Self {
            tx: ArcSwapOption::from(Some(Arc::new(tx))),
            amqp_tx: ArcSwapOption::from(Some(Arc::new(amqp_tx))),
            limiter,
            handles: Mutex::new(handles),
            stats,
            shutdown_called,
        };

        // Fail-fast startup readiness barrier: wait for every worker to finish booting
        let startup_timeout = Duration::from_secs(config.startup_timeout_secs.max(1));
        let deadline = Instant::now() + startup_timeout;
        let mut ready_count = 0usize;

        while ready_count < workers {
            match ready_rx.recv_deadline(deadline) {
                Ok(Ok(())) => {
                    ready_count += 1;
                }
                Ok(Err(err_msg)) => {
                    pool.shutdown();
                    return Err(anyhow!(
                        "PHP worker pool failed to start: {err_msg}"
                    ));
                }
                Err(_) => {
                    pool.shutdown();
                    return Err(anyhow!(
                        "Timed out after {}s waiting for PHP workers to boot ({ready_count}/{workers} ready)",
                        startup_timeout.as_secs()
                    ));
                }
            }
        }

        info!(
            php_version = php_version(),
            workers,
            max_in_flight,
            gc_interval = config.gc_interval,
            request_timeout_secs = config.request_timeout_secs,
            expose_errors = config.expose_errors,
            script = %config.script_path.display(),
            max_requests = config.max_requests,
            max_memory_mb = config.max_memory_mb,
            "Started embedded libphp ZTS worker pool (all workers ready)"
        );

        Ok(pool)
    }

    pub fn stats(&self) -> PoolStatsSnapshot {
        self.stats.snapshot()
    }

    pub fn active_workers(&self) -> usize {
        self.stats.active_workers.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn peak_memory_bytes(&self) -> usize {
        self.stats.peak_php_memory_bytes.load(Ordering::Relaxed)
    }

    pub async fn execute(&self, request: PhpRequest) -> Result<PhpExecutionOutput> {
        let permit = match Arc::clone(&self.limiter).try_acquire_owned() {
            Ok(p) => p,
            Err(tokio::sync::TryAcquireError::Closed) => {
                return Err(anyhow!("PHP worker pool closed"));
            }
            Err(tokio::sync::TryAcquireError::NoPermits) => Arc::clone(&self.limiter)
                .acquire_owned()
                .await
                .map_err(|_| anyhow!("PHP worker pool closed"))?,
        };

        let (resp_tx, resp_rx) = oneshot::channel();
        let job = Job {
            request,
            respond_to: resp_tx,
            _permit: permit,
        };

        {
            let tx_guard = self.tx.load();
            let tx = tx_guard
                .as_ref()
                .ok_or_else(|| anyhow!("PHP worker pool is shutting down"))?;
            tx.try_send(job)
                .map_err(|_| anyhow!("PHP worker pool queue closed or saturated"))?;
        }

        resp_rx
            .await
            .map_err(|_| anyhow!("PHP worker dropped response channel"))
    }

    pub async fn execute_amqp(&self, delivery: AmqpDelivery) -> Result<AmqpAction> {
        let permit = match Arc::clone(&self.limiter).try_acquire_owned() {
            Ok(p) => p,
            Err(tokio::sync::TryAcquireError::Closed) => {
                return Err(anyhow!("PHP worker pool closed"));
            }
            Err(tokio::sync::TryAcquireError::NoPermits) => Arc::clone(&self.limiter)
                .acquire_owned()
                .await
                .map_err(|_| anyhow!("PHP worker pool closed"))?,
        };

        let (resp_tx, resp_rx) = oneshot::channel();
        let job = AmqpJob {
            delivery,
            respond_to: resp_tx,
            _permit: permit,
        };

        {
            let tx_guard = self.amqp_tx.load();
            let tx = tx_guard
                .as_ref()
                .ok_or_else(|| anyhow!("PHP worker pool is shutting down"))?;
            tx.try_send(job)
                .map_err(|_| anyhow!("PHP worker pool AMQP queue closed or saturated"))?;
        }

        resp_rx
            .await
            .map_err(|_| anyhow!("PHP worker dropped AMQP response channel"))
    }

    pub fn shutdown(&self) {
        self.shutdown_with_timeout(Duration::from_secs(5));
    }

    pub fn shutdown_with_timeout(&self, timeout: Duration) {
        if self.shutdown_called.swap(true, Ordering::SeqCst) {
            return;
        }
        info!("Shutting down PHP worker pool");
        self.limiter.close();
        self.tx.store(None);
        self.amqp_tx.store(None);

        let deadline = Instant::now() + timeout;
        while self.stats.active_workers.load(Ordering::Acquire) > 0 {
            if Instant::now() >= deadline {
                let stuck = self.stats.active_workers.load(Ordering::Acquire);
                error!(
                    stuck_workers = stuck,
                    timeout_secs = timeout.as_secs(),
                    "Timed out waiting for PHP worker thread(s) to exit; skipping libphp teardown"
                );
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }

        let handles: Vec<JoinHandle<()>> = self.handles.lock().drain(..).collect();
        for handle in handles {
            let _ = handle.join();
        }
        unsafe {
            runtime_php_shutdown();
        }
        info!("Embedded libphp engine shut down cleanly");
    }
}

impl Drop for WorkerPool {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn fill_c_headers<K: AsRef<str>, V: AsRef<str>>(src: &[(K, V)], dst: &mut Vec<RuntimeHeader>) {
    dst.clear();
    dst.reserve(src.len());
    for (k, v) in src {
        let ks = k.as_ref();
        let vs = v.as_ref();
        dst.push(RuntimeHeader {
            name: ks.as_ptr() as *const c_char,
            name_len: ks.len(),
            value: vs.as_ptr() as *const c_char,
            value_len: vs.len(),
        });
    }
}

fn fill_c_uploaded_files(src: &[UploadedFileStaging], dst: &mut Vec<RuntimeUploadedFile>) {
    dst.clear();
    dst.reserve(src.len());
    for f in src {
        dst.push(RuntimeUploadedFile {
            field_name: f.field_name.as_ptr() as *const c_char,
            field_name_len: f.field_name.len(),
            filename: f.filename.as_ptr() as *const c_char,
            filename_len: f.filename.len(),
            mime_type: f.mime_type.as_ptr() as *const c_char,
            mime_type_len: f.mime_type.len(),
            tmp_path: f.tmp_path.as_ptr() as *const c_char,
            tmp_path_len: f.tmp_path.len(),
            size: f.size,
            error: f.error,
        });
    }
}

#[allow(clippy::too_many_arguments)]
fn populate_c_request(
    req: &PhpRequest,
    needs_laravel_hydration: bool,
    decode_arena: &mut String,
    decode_scratch: &mut Vec<u8>,
    custom_header_spans: &mut Vec<(usize, usize)>,
    server_var_refs: &mut Vec<(StrRef, StrRef)>,
    query_params: &mut Vec<(StrRef, StrRef)>,
    cookies: &mut Vec<(StrRef, StrRef)>,
    post_params: &mut Vec<(StrRef, StrRef)>,
    uploaded_files: &mut Vec<UploadedFileStaging>,
    c_headers: &mut Vec<RuntimeHeader>,
    c_server_vars: &mut Vec<RuntimeHeader>,
    c_query_params: &mut Vec<RuntimeHeader>,
    c_cookies: &mut Vec<RuntimeHeader>,
    c_post_params: &mut Vec<RuntimeHeader>,
    c_uploaded_files: &mut Vec<RuntimeUploadedFile>,
    out: &mut RuntimeCRequest,
) {
    let method_str = req.method.as_str();
    let path_str = req.uri.path();
    let query_str = req.uri.query().unwrap_or("");
    let uri_str = req
        .uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or(path_str);

    out.method = method_str.as_ptr() as *const c_char;
    out.method_len = method_str.len();
    out.uri = uri_str.as_ptr() as *const c_char;
    out.uri_len = uri_str.len();
    out.path = path_str.as_ptr() as *const c_char;
    out.path_len = path_str.len();
    out.query = query_str.as_ptr() as *const c_char;
    out.query_len = query_str.len();
    out.body = req.body.as_ptr() as *const c_char;
    out.body_len = req.body.len();
    out.remote_addr = req.remote_addr.as_ptr() as *const c_char;
    out.remote_addr_len = req.remote_addr.len();

    if !needs_laravel_hydration {
        c_headers.clear();
        c_headers.reserve(req.headers.len());
        for (name, value) in req.headers.iter() {
            if let Ok(v) = value.to_str() {
                push_c_header(c_headers, name.as_str(), v);
            }
        }
        out.headers = c_headers.as_ptr();
        out.headers_len = c_headers.len();
        out.server_vars = std::ptr::null();
        out.server_vars_len = 0;
        out.query_params = std::ptr::null();
        out.query_params_len = 0;
        out.cookies = std::ptr::null();
        out.cookies_len = 0;
        out.post_params = std::ptr::null();
        out.post_params_len = 0;
        out.uploaded_files = std::ptr::null();
        out.uploaded_files_len = 0;
        return;
    }

    // Laravel hydration reads creq->server_vars directly; skip redundant c_headers pass.
    out.headers = std::ptr::null();
    out.headers_len = 0;

    decode_arena.clear();
    if decode_arena.capacity() > DECODE_ARENA_SHRINK_THRESHOLD {
        decode_arena.shrink_to(1024);
    }
    if decode_scratch.capacity() > DECODE_ARENA_SHRINK_THRESHOLD {
        decode_scratch.clear();
        decode_scratch.shrink_to(256);
    }
    custom_header_spans.clear();
    server_var_refs.clear();
    query_params.clear();
    cookies.clear();
    post_params.clear();
    uploaded_files.clear();
    c_server_vars.clear();

    // Single pass over req.headers: stage CGI server vars and arena-backed strings BEFORE
    // taking any raw pointers into decode_arena.
    let mut host_header: Option<&str> = None;
    let mut forwarded_https = false;
    let mut is_form_urlencoded = false;
    let mut multipart_boundary: Option<String> = None;

    server_var_refs.reserve(req.headers.len() + 2);
    for (name, value) in req.headers.iter() {
        let Ok(v) = value.to_str() else {
            continue;
        };
        let n = name.as_str();
        let val_ref = StrRef::from_str(v);
        if *name == http::header::HOST {
            host_header = Some(v);
            server_var_refs.push((StrRef::from_str("HTTP_HOST"), val_ref));
        } else if *name == http::header::CONTENT_TYPE {
            server_var_refs.push((StrRef::from_str("CONTENT_TYPE"), val_ref));
            server_var_refs.push((StrRef::from_str("HTTP_CONTENT_TYPE"), val_ref));
            if v.len() >= 33
                && v.as_bytes()[..33].eq_ignore_ascii_case(b"application/x-www-form-urlencoded")
            {
                is_form_urlencoded = true;
            } else if v.len() >= 19
                && v.as_bytes()[..19].eq_ignore_ascii_case(b"multipart/form-data")
            {
                multipart_boundary = extract_multipart_boundary(v);
            }
        } else if *name == http::header::CONTENT_LENGTH {
            server_var_refs.push((StrRef::from_str("CONTENT_LENGTH"), val_ref));
            server_var_refs.push((StrRef::from_str("HTTP_CONTENT_LENGTH"), val_ref));
        } else {
            if *name == http::header::COOKIE {
                parse_cookies(v, decode_arena, decode_scratch, cookies);
            } else if n == "x-forwarded-proto" && v.trim().eq_ignore_ascii_case("https") {
                forwarded_https = true;
            }
            if let Some(static_key) = static_cgi_header_key(n) {
                server_var_refs.push((StrRef::from_str(static_key), val_ref));
            } else {
                let start = decode_arena.len();
                decode_arena.push_str("HTTP_");
                for b in n.bytes() {
                    if b == b'-' {
                        decode_arena.push('_');
                    } else {
                        decode_arena.push(b.to_ascii_uppercase() as char);
                    }
                }
                let end = decode_arena.len();
                custom_header_spans.push((start, end));
                server_var_refs.push((StrRef::Arena(start, end), val_ref));
            }
        }
    }

    if !query_str.is_empty() {
        parse_urlencoded(query_str, decode_arena, decode_scratch, query_params);
    }

    if let Some(boundary) = multipart_boundary {
        if !req.body.is_empty() {
            parse_multipart_form_data(
                &req.body,
                &boundary,
                decode_arena,
                post_params,
                uploaded_files,
            );
        }
    } else if is_form_urlencoded && !req.body.is_empty() {
        if let Ok(body_str) = std::str::from_utf8(&req.body) {
            parse_urlencoded(body_str, decode_arena, decode_scratch, post_params);
        }
    }

    // decode_arena is now frozen — materialize all C FFI pointer tables in tight linear loops.
    let (server_name, server_port) = host_header
        .map(|h| parse_host_and_port(h, forwarded_https))
        .unwrap_or(("localhost", "8080"));

    c_server_vars.reserve(server_var_refs.len() + 11);
    push_c_header(c_server_vars, "REQUEST_METHOD", method_str);
    push_c_header(c_server_vars, "REQUEST_URI", uri_str);
    push_c_header(c_server_vars, "PATH_INFO", path_str);
    push_c_header(c_server_vars, "QUERY_STRING", query_str);
    push_c_header(c_server_vars, "REMOTE_ADDR", &req.remote_addr);
    push_c_header(c_server_vars, "SERVER_PROTOCOL", "HTTP/1.1");
    push_c_header(c_server_vars, "SERVER_NAME", server_name);
    push_c_header(c_server_vars, "SERVER_PORT", server_port);
    push_c_header(c_server_vars, "SCRIPT_NAME", "/index.php");
    push_c_header(c_server_vars, "PHP_SELF", "/index.php");

    for &(k, v) in server_var_refs.iter() {
        let (kp, kl) = k.resolve(decode_arena);
        let (vp, vl) = v.resolve(decode_arena);
        c_server_vars.push(RuntimeHeader {
            name: kp,
            name_len: kl,
            value: vp,
            value_len: vl,
        });
    }

    if host_header.is_none() {
        push_c_header(c_server_vars, "HTTP_HOST", "localhost");
    }

    resolve_c_headers(query_params, decode_arena, c_query_params);
    resolve_c_headers(cookies, decode_arena, c_cookies);
    resolve_c_headers(post_params, decode_arena, c_post_params);
    fill_c_uploaded_files(uploaded_files, c_uploaded_files);

    out.server_vars = c_server_vars.as_ptr();
    out.server_vars_len = c_server_vars.len();
    out.query_params = c_query_params.as_ptr();
    out.query_params_len = c_query_params.len();
    out.cookies = c_cookies.as_ptr();
    out.cookies_len = c_cookies.len();
    out.post_params = c_post_params.as_ptr();
    out.post_params_len = c_post_params.len();
    out.uploaded_files = c_uploaded_files.as_ptr();
    out.uploaded_files_len = c_uploaded_files.len();
}

unsafe fn parse_c_response_headers(
    headers: *const RuntimeHeader,
    headers_len: usize,
) -> HeaderMap {
    let mut out = HeaderMap::with_capacity(headers_len + 4);
    if headers.is_null() || headers_len == 0 {
        return out;
    }
    let hdr_slice = slice::from_raw_parts(headers, headers_len);
    for h in hdr_slice {
        if h.name.is_null() || h.value.is_null() {
            continue;
        }
        let name_bytes = slice::from_raw_parts(h.name.cast::<u8>(), h.name_len);
        let val_bytes = slice::from_raw_parts(h.value.cast::<u8>(), h.value_len);
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(name_bytes),
            HeaderValue::from_bytes(val_bytes),
        ) {
            if hn == http::header::TRANSFER_ENCODING || hn == http::header::CONTENT_LENGTH {
                continue;
            }
            out.append(hn, hv);
        }
    }
    out
}

unsafe fn parse_c_headers(
    headers: *const RuntimeHeader,
    headers_len: usize,
) -> Vec<(HeaderName, HeaderValue)> {
    let mut out = Vec::with_capacity(headers_len);
    if headers.is_null() || headers_len == 0 {
        return out;
    }
    let hdr_slice = slice::from_raw_parts(headers, headers_len);
    for h in hdr_slice {
        if h.name.is_null() || h.value.is_null() {
            continue;
        }
        let name_bytes = slice::from_raw_parts(h.name.cast::<u8>(), h.name_len);
        let val_bytes = slice::from_raw_parts(h.value.cast::<u8>(), h.value_len);
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(name_bytes),
            HeaderValue::from_bytes(val_bytes),
        ) {
            out.push((hn, hv));
        }
    }
    out
}

/* ---------------- Sync Single-Request Mode Callbacks ---------------- */

#[inline]
fn signal_worker_ready(state: &mut WorkerState) {
    if let Some(rtx) = state.ready_tx.take() {
        let _ = rtx.send(Ok(()));
    }
}

unsafe extern "C" fn cb_next_request(
    rust_ctx: *mut c_void,
    needs_laravel_hydration: c_int,
    out_req: *mut RuntimeCRequest,
) -> c_int {
    let state = &mut *(rust_ctx as *mut WorkerState);
    signal_worker_ready(state);

    loop {
        match state.rx.recv() {
            Ok(job) => {
                // Skip requests whose client already disconnected or timed out in the queue
                if job.respond_to.is_closed() {
                    state
                        .stats
                        .cancelled_requests
                        .fetch_add(1, Ordering::Relaxed);
                    drop(job);
                    continue;
                }
                cleanup_uploaded_files(&mut state.uploaded_files);
                state.current_job = Some(job);
                state.active_stream_tx = None;
                state.active_stream_permit = None;
                state.response_sent = false;
                state.php_request_counted = false;
                let req = &state.current_job.as_ref().unwrap().request;

                populate_c_request(
                    req,
                    needs_laravel_hydration != 0,
                    &mut state.decode_arena,
                    &mut state.decode_scratch,
                    &mut state.custom_header_spans,
                    &mut state.server_var_refs,
                    &mut state.query_params,
                    &mut state.cookies,
                    &mut state.post_params,
                    &mut state.uploaded_files,
                    &mut state.c_headers,
                    &mut state.c_server_vars,
                    &mut state.c_query_params,
                    &mut state.c_cookies,
                    &mut state.c_post_params,
                    &mut state.c_uploaded_files,
                    &mut *out_req,
                );
                return 1;
            }
            Err(_) => return 0,
        }
    }
}

unsafe extern "C" fn cb_send_response(
    rust_ctx: *mut c_void,
    status: u16,
    headers: *const RuntimeHeader,
    headers_len: usize,
    body: *const u8,
    body_len: usize,
) {
    let state = &mut *(rust_ctx as *mut WorkerState);
    if state.response_sent {
        return;
    }
    state.response_sent = true;

    let resp_headers = parse_c_response_headers(headers, headers_len);
    let body_bytes = if !body.is_null() && body_len > 0 {
        Bytes::copy_from_slice(slice::from_raw_parts(body, body_len))
    } else {
        Bytes::new()
    };

    if let Some(job) = state.current_job.take() {
        let Job {
            respond_to,
            _permit,
            ..
        } = job;
        // Retain the concurrency permit until cb_after_request so backpressure accounts
        // for post-response $kernel->terminate() / flush work while the client gets bytes immediately.
        state.active_stream_permit = Some(_permit);
        if !state.php_request_counted {
            state.php_request_counted = true;
            state.stats.php_requests.fetch_add(1, Ordering::Relaxed);
        }
        let _ = respond_to.send(PhpExecutionOutput::Full(PhpResponse {
            status,
            headers: resp_headers,
            body: body_bytes,
        }));
    }
}

unsafe extern "C" fn cb_start_stream(
    rust_ctx: *mut c_void,
    status: u16,
    headers: *const RuntimeHeader,
    headers_len: usize,
) -> c_int {
    let state = &mut *(rust_ctx as *mut WorkerState);
    if state.response_sent {
        return 0;
    }
    let Some(job) = state.current_job.take() else {
        return 0;
    };

    let Job {
        respond_to,
        _permit,
        ..
    } = job;

    let resp_headers = parse_c_response_headers(headers, headers_len);
    let (chunk_tx, chunk_rx) = mpsc::channel::<Bytes>(16);

    state.response_sent = true;
    state.active_stream_tx = Some(chunk_tx);
    state.active_stream_permit = Some(_permit);
    if !state.php_request_counted {
        state.php_request_counted = true;
        state.stats.php_requests.fetch_add(1, Ordering::Relaxed);
    }

    let send_ok = respond_to
        .send(PhpExecutionOutput::Stream(PhpStreamResponse {
            status,
            headers: resp_headers,
            chunks: chunk_rx,
        }))
        .is_ok();

    if send_ok {
        1
    } else {
        state.active_stream_tx = None;
        state.active_stream_permit = None;
        0
    }
}

fn send_stream_chunk_blocking(
    tokio_handle: &tokio::runtime::Handle,
    tx: &tokio::sync::mpsc::Sender<Bytes>,
    data: Bytes,
    timeout: Duration,
) -> bool {
    match tx.try_send(data) {
        Ok(()) => true,
        Err(tokio::sync::mpsc::error::TrySendError::Full(data)) => {
            matches!(
                tokio_handle.block_on(async { tokio::time::timeout(timeout, tx.send(data)).await }),
                Ok(Ok(()))
            )
        }
        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => false,
    }
}

unsafe extern "C" fn cb_send_chunk(
    rust_ctx: *mut c_void,
    chunk: *const u8,
    chunk_len: usize,
) -> c_int {
    let state = &mut *(rust_ctx as *mut WorkerState);
    let Some(tx) = state.active_stream_tx.as_ref() else {
        return 0;
    };
    if chunk.is_null() || chunk_len == 0 {
        return 1;
    }
    let data = Bytes::copy_from_slice(slice::from_raw_parts(chunk, chunk_len));
    if send_stream_chunk_blocking(&state.tokio_handle, tx, data, STREAM_CHUNK_SEND_TIMEOUT) {
        1
    } else {
        state.active_stream_tx = None;
        state.active_stream_permit = None;
        0
    }
}

unsafe extern "C" fn cb_finish_stream(rust_ctx: *mut c_void) {
    let state = &mut *(rust_ctx as *mut WorkerState);
    state.active_stream_tx.take();
    state.active_stream_permit.take();
}

unsafe extern "C" fn cb_after_request(rust_ctx: *mut c_void, memory_bytes: usize) -> c_int {
    let state = &mut *(rust_ctx as *mut WorkerState);
    state.active_stream_tx.take();
    state.active_stream_permit.take();
    cleanup_uploaded_files(&mut state.uploaded_files);

    if let Some(job) = state.current_job.take() {
        if !state.response_sent {
            let mut headers = HeaderMap::with_capacity(2);
            headers.insert(
                http::header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain"),
            );
            let _ = job.respond_to.send(PhpExecutionOutput::Full(PhpResponse {
                status: 500,
                headers,
                body: Bytes::from_static(b"Empty response from PHP worker"),
            }));
        }
    }

    if let Some(amqp_job) = state.current_amqp_job.take() {
        if !state.amqp_outcome_sent {
            let _ = amqp_job.respond_to.send(AmqpAction::Error(
                "PHP worker finished without AMQP delivery outcome".to_string(),
            ));
        }
    }

    record_request_and_decide_housekeeping(state, memory_bytes)
}

fn record_request_and_decide_housekeeping(state: &mut WorkerState, memory_bytes: usize) -> c_int {
    state.requests_on_worker += 1;
    if state.php_request_counted {
        state.php_request_counted = false;
    } else {
        state.stats.php_requests.fetch_add(1, Ordering::Relaxed);
    }
    state.stats.record_worker_memory(state.worker_id, memory_bytes);
    state
        .stats
        .peak_php_memory_bytes
        .fetch_max(memory_bytes, Ordering::Relaxed);

    let hit_req_limit =
        state.max_requests > 0 && state.requests_on_worker >= state.max_requests;
    let hit_mem_limit =
        state.max_memory_bytes > 0 && memory_bytes >= state.max_memory_bytes;

    if hit_req_limit || hit_mem_limit {
        warn!(
            worker_id = state.worker_id,
            requests = state.requests_on_worker,
            memory_mb = memory_bytes / (1024 * 1024),
            "Recycling PHP worker"
        );
        state.requests_on_worker = 0;
        state.stats.record_worker_memory(state.worker_id, 0);
        state.stats.worker_recycles.fetch_add(1, Ordering::Relaxed);
        return RUNTIME_AFTER_RECYCLE;
    }

    if state.gc_interval > 0 && state.requests_on_worker.is_multiple_of(state.gc_interval) {
        state.stats.gc_runs.fetch_add(1, Ordering::Relaxed);
        return RUNTIME_AFTER_GC;
    }

    RUNTIME_AFTER_CONTINUE
}

/* ---------------- Async Fiber Event Loop & Tokio I/O Callbacks ---------------- */

fn emit_io_completion(state: &mut WorkerState, comp: IoCompletion, out_event: &mut RuntimeEvent) -> c_int {
    state.pending_io_ops = state.pending_io_ops.saturating_sub(1);
    state.last_io_completion = Some(comp);
    let c = state.last_io_completion.as_ref().unwrap();
    fill_c_headers(&c.http_headers, &mut state.c_io_headers);

    out_event.event_type = RUNTIME_EVENT_IO_DONE;
    out_event.id = c.op_id;
    out_event.io_kind = c.kind;
    out_event.io_ok = if c.ok { 1 } else { 0 };
    out_event.http_status = c.http_status;
    out_event.http_headers = state.c_io_headers.as_ptr();
    out_event.http_headers_len = state.c_io_headers.len();
    out_event.io_body = c.body.as_ptr();
    out_event.io_body_len = c.body.len();
    out_event.io_error = c.error.as_ptr() as *const c_char;
    out_event.io_error_len = c.error.len();
    RUNTIME_EVENT_IO_DONE
}

fn emit_new_request(
    state: &mut WorkerState,
    job: Job,
    needs_laravel_hydration: bool,
    out_event: &mut RuntimeEvent,
    out_req: &mut RuntimeCRequest,
) -> c_int {
    let req_id = state.next_req_id;
    state.next_req_id = state.next_req_id.wrapping_add(1).max(1);

    let Job {
        request,
        respond_to,
        _permit,
    } = job;
    state.last_polled_req = Some(request);
    let req_ref = state.last_polled_req.as_ref().unwrap();

    populate_c_request(
        req_ref,
        needs_laravel_hydration,
        &mut state.decode_arena,
        &mut state.decode_scratch,
        &mut state.custom_header_spans,
        &mut state.server_var_refs,
        &mut state.query_params,
        &mut state.cookies,
        &mut state.post_params,
        &mut state.uploaded_files,
        &mut state.c_headers,
        &mut state.c_server_vars,
        &mut state.c_query_params,
        &mut state.c_cookies,
        &mut state.c_post_params,
        &mut state.c_uploaded_files,
        out_req,
    );

    // Transfer temp-file cleanup ownership to PendingResponder for concurrent Fiber lifetime
    let temp_files: Vec<PathBuf> = state
        .uploaded_files
        .iter()
        .filter(|f| !f.tmp_path.is_empty())
        .map(|f| PathBuf::from(&f.tmp_path))
        .collect();

    state.in_flight_jobs.insert(
        req_id,
        PendingResponder {
            respond_to: Some(respond_to),
            _permit,
            temp_files,
        },
    );

    out_event.event_type = RUNTIME_EVENT_REQUEST;
    out_event.id = req_id;
    RUNTIME_EVENT_REQUEST
}

unsafe extern "C" fn cb_poll_event(
    rust_ctx: *mut c_void,
    active_fibers: u32,
    max_fibers: u32,
    needs_laravel_hydration: c_int,
    out_event: *mut RuntimeEvent,
    out_req: *mut RuntimeCRequest,
) -> c_int {
    let state = &mut *(rust_ctx as *mut WorkerState);
    signal_worker_ready(state);
    let out_ev = &mut *out_event;
    let out_r = &mut *out_req;
    let hydrate = needs_laravel_hydration != 0;

    // 1. Always prioritize ready I/O completions so in-flight Fibers finish with minimal latency
    if let Ok(comp) = state.io_rx.try_recv() {
        return emit_io_completion(state, comp, out_ev);
    }

    // 2. If Fiber slots are full or HTTP intake is closed, wait only on pending I/O completions
    if active_fibers >= max_fibers || state.http_channel_closed {
        if state.http_channel_closed && (active_fibers == 0 || state.pending_io_ops == 0) {
            out_ev.event_type = RUNTIME_EVENT_SHUTDOWN;
            return RUNTIME_EVENT_SHUTDOWN;
        }
        if state.pending_io_ops == 0 {
            out_ev.event_type = RUNTIME_EVENT_SHUTDOWN;
            return RUNTIME_EVENT_SHUTDOWN;
        }
        return match state.io_rx.recv() {
            Ok(comp) => emit_io_completion(state, comp, out_ev),
            Err(_) => {
                out_ev.event_type = RUNTIME_EVENT_SHUTDOWN;
                RUNTIME_EVENT_SHUTDOWN
            }
        };
    }

    // 3. Multiplex I/O completions and new HTTP requests on the same OS thread
    loop {
        select! {
            recv(state.io_rx) -> io_res => {
                return match io_res {
                    Ok(comp) => emit_io_completion(state, comp, out_ev),
                    Err(_) => {
                        out_ev.event_type = RUNTIME_EVENT_SHUTDOWN;
                        RUNTIME_EVENT_SHUTDOWN
                    }
                };
            }
            recv(state.rx) -> req_res => {
                match req_res {
                    Ok(job) => {
                        if job.respond_to.is_closed() {
                            state
                                .stats
                                .cancelled_requests
                                .fetch_add(1, Ordering::Relaxed);
                            drop(job);
                            continue;
                        }
                        return emit_new_request(state, job, hydrate, out_ev, out_r);
                    }
                    Err(_) => {
                        state.http_channel_closed = true;
                        if active_fibers == 0 || state.pending_io_ops == 0 {
                            out_ev.event_type = RUNTIME_EVENT_SHUTDOWN;
                            return RUNTIME_EVENT_SHUTDOWN;
                        }
                        // Drain remaining active fibers' pending I/O completions cleanly before exit
                        return match state.io_rx.recv() {
                            Ok(comp) => emit_io_completion(state, comp, out_ev),
                            Err(_) => {
                                out_ev.event_type = RUNTIME_EVENT_SHUTDOWN;
                                RUNTIME_EVENT_SHUTDOWN
                            }
                        };
                    }
                }
            }
        }
    }
}

unsafe extern "C" fn cb_finish_request(
    rust_ctx: *mut c_void,
    req_id: u64,
    status: u16,
    headers: *const RuntimeHeader,
    headers_len: usize,
    body: *const u8,
    body_len: usize,
    memory_bytes: usize,
) -> c_int {
    let state = &mut *(rust_ctx as *mut WorkerState);

    let resp_headers = parse_c_response_headers(headers, headers_len);
    let body_bytes = if !body.is_null() && body_len > 0 {
        Bytes::copy_from_slice(slice::from_raw_parts(body, body_len))
    } else {
        Bytes::new()
    };

    if let Some(mut pending) = state.in_flight_jobs.remove(&req_id) {
        if let Some(tx) = pending.respond_to.take() {
            let _ = tx.send(PhpExecutionOutput::Full(PhpResponse {
                status,
                headers: resp_headers,
                body: body_bytes,
            }));
        }
    }

    record_request_and_decide_housekeeping(state, memory_bytes)
}

unsafe extern "C" fn cb_submit_sleep(rust_ctx: *mut c_void, delay_ms: u64) -> u64 {
    let state = &mut *(rust_ctx as *mut WorkerState);
    if state.pending_io_ops >= MAX_PENDING_IO_OPS {
        warn!(
            worker_id = state.worker_id,
            max_pending_io_ops = MAX_PENDING_IO_OPS,
            "Rejecting async sleep: per-worker pending I/O limit reached"
        );
        return 0;
    }

    let op_id = state.next_op_id;
    state.next_op_id = state.next_op_id.wrapping_add(1).max(1);
    state.pending_io_ops += 1;
    state.stats.async_io_ops.fetch_add(1, Ordering::Relaxed);

    let io_tx = state.io_tx.clone();
    state.tokio_handle.spawn(async move {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        let _ = io_tx.send(IoCompletion {
            op_id,
            kind: RUNTIME_IO_KIND_SLEEP,
            ok: true,
            http_status: 0,
            http_headers: Vec::new(),
            body: Bytes::new(),
            error: String::new(),
        });
    });

    op_id
}

unsafe extern "C" fn cb_submit_http(
    rust_ctx: *mut c_void,
    method: *const c_char,
    method_len: usize,
    url: *const c_char,
    url_len: usize,
    headers: *const RuntimeHeader,
    headers_len: usize,
    body: *const u8,
    body_len: usize,
) -> u64 {
    let state = &mut *(rust_ctx as *mut WorkerState);
    if state.pending_io_ops >= MAX_PENDING_IO_OPS {
        warn!(
            worker_id = state.worker_id,
            max_pending_io_ops = MAX_PENDING_IO_OPS,
            "Rejecting async HTTP op: per-worker pending I/O limit reached"
        );
        return 0;
    }

    let op_id = state.next_op_id;
    state.next_op_id = state.next_op_id.wrapping_add(1).max(1);
    state.pending_io_ops += 1;
    state.stats.async_io_ops.fetch_add(1, Ordering::Relaxed);

    let method_str = String::from_utf8_lossy(slice::from_raw_parts(method.cast::<u8>(), method_len))
        .into_owned();
    let url_str =
        String::from_utf8_lossy(slice::from_raw_parts(url.cast::<u8>(), url_len)).into_owned();
    let req_headers = parse_c_headers(headers, headers_len);
    let req_body = if !body.is_null() && body_len > 0 {
        Bytes::copy_from_slice(slice::from_raw_parts(body, body_len))
    } else {
        Bytes::new()
    };

    let io_tx = state.io_tx.clone();
    let client = state.http_client.clone();

    state.tokio_handle.spawn(async move {
        let result = async {
            let http_method = reqwest::Method::from_bytes(method_str.as_bytes())
                .map_err(|e| format!("Invalid HTTP method: {e}"))?;
            let mut builder = client.request(http_method, &url_str);
            for (k, v) in req_headers {
                // Skip hop-by-hop host header so reqwest sets target host cleanly
                if k == http::header::HOST || k == http::header::CONTENT_LENGTH {
                    continue;
                }
                builder = builder.header(k, v);
            }
            if !req_body.is_empty() {
                builder = builder.body(req_body);
            }
            let mut resp = builder
                .send()
                .await
                .map_err(|e| format!("Async HTTP request failed: {e}"))?;
            let status = resp.status().as_u16();
            if let Some(cl) = resp.content_length() {
                if cl > MAX_ASYNC_HTTP_BODY_BYTES as u64 {
                    return Err(format!(
                        "Async HTTP response exceeds max allowed size ({MAX_ASYNC_HTTP_BODY_BYTES} bytes)"
                    ));
                }
            }
            let mut out_headers = Vec::with_capacity(resp.headers().len());
            for (k, v) in resp.headers() {
                if let Ok(vs) = v.to_str() {
                    out_headers.push((k.as_str().to_string(), vs.to_string()));
                }
            }
            let mut body_buf = BytesMut::new();
            while let Some(chunk) = resp
                .chunk()
                .await
                .map_err(|e| format!("Failed reading async HTTP body: {e}"))?
            {
                if body_buf.len().saturating_add(chunk.len()) > MAX_ASYNC_HTTP_BODY_BYTES {
                    return Err(format!(
                        "Async HTTP response exceeds max allowed size ({MAX_ASYNC_HTTP_BODY_BYTES} bytes)"
                    ));
                }
                body_buf.extend_from_slice(&chunk);
            }
            Ok::<_, String>((status, out_headers, body_buf.freeze()))
        }
        .await;

        let comp = match result {
            Ok((status, out_headers, body)) => IoCompletion {
                op_id,
                kind: RUNTIME_IO_KIND_HTTP,
                ok: true,
                http_status: status,
                http_headers: out_headers,
                body,
                error: String::new(),
            },
            Err(err_msg) => IoCompletion {
                op_id,
                kind: RUNTIME_IO_KIND_HTTP,
                ok: false,
                http_status: 0,
                http_headers: Vec::new(),
                body: Bytes::new(),
                error: err_msg,
            },
        };
        let _ = io_tx.send(comp);
    });

    op_id
}

unsafe extern "C" fn cb_submit_redis(
    rust_ctx: *mut c_void,
    url: *const c_char,
    url_len: usize,
    args: *const RuntimeHeader,
    args_len: usize,
) -> u64 {
    let state = &mut *(rust_ctx as *mut WorkerState);
    if args.is_null() || args_len == 0 {
        return 0;
    }
    if state.pending_io_ops >= MAX_PENDING_IO_OPS {
        warn!(
            worker_id = state.worker_id,
            max_pending_io_ops = MAX_PENDING_IO_OPS,
            "Rejecting async Redis op: per-worker pending I/O limit reached"
        );
        return 0;
    }

    let url_str = if !url.is_null() && url_len > 0 {
        String::from_utf8_lossy(slice::from_raw_parts(url.cast::<u8>(), url_len)).into_owned()
    } else {
        std::env::var("OXIDE_REDIS_URL").unwrap_or_default()
    };

    let raw_args = slice::from_raw_parts(args, args_len);
    let mut cmd_args = Vec::with_capacity(args_len);
    for a in raw_args {
        if a.value.is_null() || a.value_len == 0 {
            cmd_args.push(Bytes::new());
        } else {
            cmd_args.push(Bytes::copy_from_slice(slice::from_raw_parts(
                a.value.cast::<u8>(),
                a.value_len,
            )));
        }
    }

    let op_id = state.next_op_id;
    state.next_op_id = state.next_op_id.wrapping_add(1).max(1);
    state.pending_io_ops += 1;
    state.stats.async_io_ops.fetch_add(1, Ordering::Relaxed);

    let io_tx = state.io_tx.clone();
    let redis_pool = state.redis_pool.clone();

    state.tokio_handle.spawn(async move {
        let comp = match redis_pool.execute(&url_str, &cmd_args).await {
            Ok(resp_bytes) => IoCompletion {
                op_id,
                kind: RUNTIME_IO_KIND_REDIS,
                ok: true,
                http_status: 0,
                http_headers: Vec::new(),
                body: resp_bytes,
                error: String::new(),
            },
            Err(err_msg) => IoCompletion {
                op_id,
                kind: RUNTIME_IO_KIND_REDIS,
                ok: false,
                http_status: 0,
                http_headers: Vec::new(),
                body: Bytes::new(),
                error: err_msg,
            },
        };
        let _ = io_tx.send(comp);
    });

    op_id
}

/* ---------------- AMQP Consumer & Publisher Callbacks ---------------- */

fn populate_c_amqp_delivery(
    del: &AmqpDelivery,
    c_headers: &mut Vec<RuntimeHeader>,
    out: &mut RuntimeCAmqpDelivery,
) {
    fill_c_headers(&del.headers, c_headers);
    out.queue = del.queue.as_ptr() as *const c_char;
    out.queue_len = del.queue.len();
    out.consumer_tag = del.consumer_tag.as_ptr() as *const c_char;
    out.consumer_tag_len = del.consumer_tag.len();
    out.delivery_tag = del.delivery_tag;
    out.redelivered = if del.redelivered { 1 } else { 0 };
    out.exchange = del.exchange.as_ptr() as *const c_char;
    out.exchange_len = del.exchange.len();
    out.routing_key = del.routing_key.as_ptr() as *const c_char;
    out.routing_key_len = del.routing_key.len();
    out.body = del.body.as_ptr();
    out.body_len = del.body.len();
    out.headers = c_headers.as_ptr();
    out.headers_len = c_headers.len();

    out.content_type = del.content_type.as_ptr() as *const c_char;
    out.content_type_len = del.content_type.len();
    out.content_encoding = del.content_encoding.as_ptr() as *const c_char;
    out.content_encoding_len = del.content_encoding.len();
    out.correlation_id = del.correlation_id.as_ptr() as *const c_char;
    out.correlation_id_len = del.correlation_id.len();
    out.reply_to = del.reply_to.as_ptr() as *const c_char;
    out.reply_to_len = del.reply_to.len();
    out.message_id = del.message_id.as_ptr() as *const c_char;
    out.message_id_len = del.message_id.len();
    out.message_type = del.message_type.as_ptr() as *const c_char;
    out.message_type_len = del.message_type.len();
    out.app_id = del.app_id.as_ptr() as *const c_char;
    out.app_id_len = del.app_id.len();
    out.user_id = del.user_id.as_ptr() as *const c_char;
    out.user_id_len = del.user_id.len();
    out.expiration = del.expiration.as_ptr() as *const c_char;
    out.expiration_len = del.expiration.len();
    out.timestamp = del.timestamp;
    out.priority = del.priority;
    out.delivery_mode = del.delivery_mode;
}

unsafe fn opt_c_str(ptr: *const c_char, len: usize) -> Option<String> {
    if ptr.is_null() || len == 0 {
        return None;
    }
    Some(String::from_utf8_lossy(slice::from_raw_parts(ptr.cast::<u8>(), len)).into_owned())
}

unsafe fn parse_c_kv_headers(headers: *const RuntimeHeader, headers_len: usize) -> Vec<(String, String)> {
    let mut out = Vec::with_capacity(headers_len);
    if headers.is_null() || headers_len == 0 {
        return out;
    }
    let hdr_slice = slice::from_raw_parts(headers, headers_len);
    for h in hdr_slice {
        if h.name.is_null() || h.value.is_null() || h.name_len == 0 {
            continue;
        }
        let k = String::from_utf8_lossy(slice::from_raw_parts(h.name.cast::<u8>(), h.name_len))
            .into_owned();
        let v = String::from_utf8_lossy(slice::from_raw_parts(h.value.cast::<u8>(), h.value_len))
            .into_owned();
        out.push((k, v));
    }
    out
}

unsafe fn write_c_err(
    msg: &str,
    err_buf: *mut c_char,
    err_buf_cap: usize,
    out_err_len: *mut usize,
) {
    if !err_buf.is_null() && err_buf_cap > 0 {
        let bytes = msg.as_bytes();
        let copy_len = bytes.len().min(err_buf_cap);
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), err_buf.cast::<u8>(), copy_len);
        if !out_err_len.is_null() {
            *out_err_len = copy_len;
        }
    } else if !out_err_len.is_null() {
        *out_err_len = 0;
    }
}

unsafe extern "C" fn cb_next_amqp_delivery(
    rust_ctx: *mut c_void,
    out_delivery: *mut RuntimeCAmqpDelivery,
) -> c_int {
    let state = &mut *(rust_ctx as *mut WorkerState);
    signal_worker_ready(state);

    loop {
        match state.amqp_rx.recv() {
            Ok(job) => {
                if job.respond_to.is_closed() {
                    state
                        .stats
                        .cancelled_requests
                        .fetch_add(1, Ordering::Relaxed);
                    drop(job);
                    continue;
                }
                state.current_amqp_job = Some(job);
                state.amqp_outcome_sent = false;
                let del = &state.current_amqp_job.as_ref().unwrap().delivery;
                populate_c_amqp_delivery(del, &mut state.c_amqp_headers, &mut *out_delivery);
                return 1;
            }
            Err(_) => {
                state.amqp_channel_closed = true;
                return 0;
            }
        }
    }
}

unsafe extern "C" fn cb_finish_amqp_delivery(
    rust_ctx: *mut c_void,
    outcome: c_int,
    error_msg: *const c_char,
    error_len: usize,
) {
    let state = &mut *(rust_ctx as *mut WorkerState);
    if state.amqp_outcome_sent {
        return;
    }
    state.amqp_outcome_sent = true;

    let action = match outcome {
        RUNTIME_AMQP_ACK => AmqpAction::Ack,
        RUNTIME_AMQP_NACK => AmqpAction::Nack { requeue: false },
        RUNTIME_AMQP_REQUEUE => AmqpAction::Nack { requeue: true },
        RUNTIME_AMQP_REJECT => AmqpAction::Reject { requeue: false },
        RUNTIME_AMQP_REJECT_REQUEUE => AmqpAction::Reject { requeue: true },
        RUNTIME_AMQP_TIMEOUT => AmqpAction::Timeout,
        RUNTIME_AMQP_ERROR | _ => {
            let msg = if !error_msg.is_null() && error_len > 0 {
                String::from_utf8_lossy(slice::from_raw_parts(error_msg.cast::<u8>(), error_len))
                    .into_owned()
            } else {
                "PHP AMQP handler error".to_string()
            };
            AmqpAction::Error(msg)
        }
    };

    if let Some(job) = state.current_amqp_job.take() {
        let _ = job.respond_to.send(action);
    }
}

unsafe extern "C" fn cb_publish_amqp(
    rust_ctx: *mut c_void,
    req_ptr: *const RuntimeCAmqpPublish,
    err_buf: *mut c_char,
    err_buf_cap: usize,
    out_err_len: *mut usize,
) -> c_int {
    let state = &mut *(rust_ctx as *mut WorkerState);
    if req_ptr.is_null() {
        write_c_err("Null AMQP publish request", err_buf, err_buf_cap, out_err_len);
        return 0;
    }
    let Some(publisher) = state.amqp_publisher.as_ref().cloned() else {
        write_c_err(
            "AMQP publisher is not configured (set OXIDE_AMQP_URL)",
            err_buf,
            err_buf_cap,
            out_err_len,
        );
        return 0;
    };

    let c_req = &*req_ptr;
    let exchange = opt_c_str(c_req.exchange, c_req.exchange_len).unwrap_or_default();
    let routing_key = opt_c_str(c_req.routing_key, c_req.routing_key_len).unwrap_or_default();
    let body = if !c_req.body.is_null() && c_req.body_len > 0 {
        Bytes::copy_from_slice(slice::from_raw_parts(c_req.body, c_req.body_len))
    } else {
        Bytes::new()
    };
    let headers = parse_c_kv_headers(c_req.headers, c_req.headers_len);

    let pub_req = AmqpPublishRequest {
        exchange,
        routing_key,
        body,
        headers,
        content_type: opt_c_str(c_req.content_type, c_req.content_type_len),
        content_encoding: opt_c_str(c_req.content_encoding, c_req.content_encoding_len),
        correlation_id: opt_c_str(c_req.correlation_id, c_req.correlation_id_len),
        reply_to: opt_c_str(c_req.reply_to, c_req.reply_to_len),
        message_id: opt_c_str(c_req.message_id, c_req.message_id_len),
        message_type: opt_c_str(c_req.message_type, c_req.message_type_len),
        app_id: opt_c_str(c_req.app_id, c_req.app_id_len),
        user_id: opt_c_str(c_req.user_id, c_req.user_id_len),
        expiration: opt_c_str(c_req.expiration, c_req.expiration_len),
        timestamp: (c_req.timestamp > 0).then_some(c_req.timestamp),
        priority: (c_req.priority > 0).then_some(c_req.priority),
        delivery_mode: if c_req.delivery_mode == 0 {
            2
        } else {
            c_req.delivery_mode
        },
        mandatory: c_req.mandatory != 0,
        confirm: c_req.confirm != 0,
    };

    match state.tokio_handle.block_on(publisher.publish(pub_req)) {
        Ok(()) => {
            if !out_err_len.is_null() {
                *out_err_len = 0;
            }
            1
        }
        Err(e) => {
            let msg = format!("{e:#}");
            warn!(worker_id = state.worker_id, error = %msg, "AMQP publish failed");
            write_c_err(&msg, err_buf, err_buf_cap, out_err_len);
            0
        }
    }
}

unsafe extern "C" fn cb_log_message(
    rust_ctx: *mut c_void,
    message: *const c_char,
    len: usize,
) {
    if message.is_null() || len == 0 {
        return;
    }
    let msg = String::from_utf8_lossy(slice::from_raw_parts(message.cast::<u8>(), len));
    if !rust_ctx.is_null() {
        let state = &*(rust_ctx as *const WorkerState);
        warn!(worker_id = state.worker_id, "[php] {}", msg.trim_end());
    } else {
        warn!("[php] {}", msg.trim_end());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refs_to_strings(refs: &[(StrRef, StrRef)], arena: &str) -> Vec<(String, String)> {
        refs.iter()
            .map(|&(k, v)| unsafe {
                let (kp, kl) = k.resolve(arena);
                let (vp, vl) = v.resolve(arena);
                let ks = std::str::from_utf8(slice::from_raw_parts(kp.cast::<u8>(), kl))
                    .unwrap()
                    .to_string();
                let vs = std::str::from_utf8(slice::from_raw_parts(vp.cast::<u8>(), vl))
                    .unwrap()
                    .to_string();
                (ks, vs)
            })
            .collect()
    }

    #[test]
    fn test_percent_decode_and_urlencoded() {
        assert_eq!(percent_decode("hello+world%21"), "hello world!");
        assert_eq!(percent_decode("plain"), "plain");
        assert_eq!(percent_decode("%ZZ"), "%ZZ");

        let mut arena = String::new();
        let mut scratch = Vec::new();
        let mut params = Vec::new();
        parse_urlencoded("a=1&b=hello+world&empty=&noval", &mut arena, &mut scratch, &mut params);
        assert_eq!(
            refs_to_strings(&params, &arena),
            vec![
                ("a".to_string(), "1".to_string()),
                ("b".to_string(), "hello world".to_string()),
                ("empty".to_string(), "".to_string()),
                ("noval".to_string(), "".to_string()),
            ]
        );
    }

    #[test]
    fn test_parse_cookies() {
        let mut arena = String::new();
        let mut scratch = Vec::new();
        let mut cookies = Vec::new();
        parse_cookies("session=abc%20123; theme=dark; malformed", &mut arena, &mut scratch, &mut cookies);
        assert_eq!(
            refs_to_strings(&cookies, &arena),
            vec![
                ("session".to_string(), "abc 123".to_string()),
                ("theme".to_string(), "dark".to_string()),
            ]
        );
    }

    #[test]
    fn test_lazy_laravel_hydration_and_skip_mode() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::HOST, HeaderValue::from_static("api.example.com"));
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        headers.insert(http::header::COOKIE, HeaderValue::from_static("sid=xyz"));
        headers.insert(
            HeaderName::from_static("x-custom-header"),
            HeaderValue::from_static("val"),
        );
        let req = PhpRequest {
            method: Method::POST,
            uri: "/users?page=2&q=rust+php".parse().unwrap(),
            body: Bytes::from_static(b"name=Alice+Smith&role=admin"),
            remote_addr: Arc::from("10.0.0.5"),
            headers: Arc::new(headers),
        };

        let mut decode_arena = String::new();
        let mut decode_scratch = Vec::new();
        let mut custom_header_spans = Vec::new();
        let mut server_var_refs = Vec::new();
        let mut query_params = Vec::new();
        let mut cookies = Vec::new();
        let mut post_params = Vec::new();
        let mut uploaded_files = Vec::new();
        let mut c_headers = Vec::new();
        let mut c_server_vars = Vec::new();
        let mut c_query_params = Vec::new();
        let mut c_cookies = Vec::new();
        let mut c_post_params = Vec::new();
        let mut c_uploaded_files = Vec::new();
        let mut creq = RuntimeCRequest {
            method: std::ptr::null(),
            method_len: 0,
            uri: std::ptr::null(),
            uri_len: 0,
            path: std::ptr::null(),
            path_len: 0,
            query: std::ptr::null(),
            query_len: 0,
            body: std::ptr::null(),
            body_len: 0,
            remote_addr: std::ptr::null(),
            remote_addr_len: 0,
            headers: std::ptr::null(),
            headers_len: 0,
            server_vars: std::ptr::null(),
            server_vars_len: 0,
            query_params: std::ptr::null(),
            query_params_len: 0,
            cookies: std::ptr::null(),
            cookies_len: 0,
            post_params: std::ptr::null(),
            post_params_len: 0,
            uploaded_files: std::ptr::null(),
            uploaded_files_len: 0,
        };

        // Pure PHP mode skips Laravel hydration completely
        populate_c_request(
            &req,
            false,
            &mut decode_arena,
            &mut decode_scratch,
            &mut custom_header_spans,
            &mut server_var_refs,
            &mut query_params,
            &mut cookies,
            &mut post_params,
            &mut uploaded_files,
            &mut c_headers,
            &mut c_server_vars,
            &mut c_query_params,
            &mut c_cookies,
            &mut c_post_params,
            &mut c_uploaded_files,
            &mut creq,
        );
        assert_eq!(creq.server_vars_len, 0);
        assert_eq!(creq.query_params_len, 0);
        assert!(custom_header_spans.is_empty());

        // Laravel mode hydrates lazily with zero per-param String allocs
        populate_c_request(
            &req,
            true,
            &mut decode_arena,
            &mut decode_scratch,
            &mut custom_header_spans,
            &mut server_var_refs,
            &mut query_params,
            &mut cookies,
            &mut post_params,
            &mut uploaded_files,
            &mut c_headers,
            &mut c_server_vars,
            &mut c_query_params,
            &mut c_cookies,
            &mut c_post_params,
            &mut c_uploaded_files,
            &mut creq,
        );
        assert_eq!(
            refs_to_strings(&query_params, &decode_arena),
            vec![
                ("page".to_string(), "2".to_string()),
                ("q".to_string(), "rust php".to_string()),
            ]
        );
        assert_eq!(
            refs_to_strings(&post_params, &decode_arena),
            vec![
                ("name".to_string(), "Alice Smith".to_string()),
                ("role".to_string(), "admin".to_string()),
            ]
        );
        assert_eq!(
            refs_to_strings(&cookies, &decode_arena),
            vec![("sid".to_string(), "xyz".to_string())]
        );
        assert_eq!(custom_header_spans.len(), 1);
        let (s, e) = custom_header_spans[0];
        assert_eq!(&decode_arena[s..e], "HTTP_X_CUSTOM_HEADER");
        assert!(creq.server_vars_len >= 14);
    }

    #[test]
    fn test_parse_host_and_port() {
        assert_eq!(parse_host_and_port("api.example.com:8443", false), ("api.example.com", "8443"));
        assert_eq!(parse_host_and_port("api.example.com", false), ("api.example.com", "80"));
        assert_eq!(parse_host_and_port("api.example.com", true), ("api.example.com", "443"));
        assert_eq!(parse_host_and_port("[::1]:9000", false), ("[::1]", "9000"));
        assert_eq!(parse_host_and_port("[::1]", true), ("[::1]", "443"));
    }

    #[test]
    fn test_multipart_form_data_parsing_and_cleanup() {
        let ct = "multipart/form-data; boundary=\"----TestBoundary123\"";
        let boundary = extract_multipart_boundary(ct).expect("boundary");
        assert_eq!(boundary, "----TestBoundary123");

        let mut body = Vec::new();
        body.extend_from_slice(
            b"------TestBoundary123\r\n\
Content-Disposition: form-data; name=\"title\"\r\n\r\n\
Quarterly Report\r\n\
------TestBoundary123\r\n\
Content-Disposition: form-data; name=\"tags[]\"\r\n\r\n\
finance\r\n\
------TestBoundary123\r\n\
Content-Disposition: form-data; name=\"attachment\"; filename=\"report.bin\"\r\n\
Content-Type: application/octet-stream\r\n\r\n",
        );
        let binary_payload: &[u8] = b"\x00\x01\x02\r\nBINARY\xff\xfe";
        body.extend_from_slice(binary_payload);
        body.extend_from_slice(b"\r\n------TestBoundary123--\r\n");

        let mut arena = String::new();
        let mut post_params = Vec::new();
        let mut uploaded_files = Vec::new();
        parse_multipart_form_data(&body, &boundary, &mut arena, &mut post_params, &mut uploaded_files);

        assert_eq!(
            refs_to_strings(&post_params, &arena),
            vec![
                ("title".to_string(), "Quarterly Report".to_string()),
                ("tags[]".to_string(), "finance".to_string()),
            ]
        );
        assert_eq!(uploaded_files.len(), 1);
        assert_eq!(uploaded_files[0].field_name, "attachment");
        assert_eq!(uploaded_files[0].filename, "report.bin");
        assert_eq!(uploaded_files[0].mime_type, "application/octet-stream");
        assert_eq!(uploaded_files[0].error, UPLOAD_ERR_OK);
        assert_eq!(uploaded_files[0].size, binary_payload.len());

        let tmp_path = PathBuf::from(&uploaded_files[0].tmp_path);
        assert!(tmp_path.exists());
        assert_eq!(std::fs::read(&tmp_path).unwrap(), binary_payload);

        cleanup_uploaded_files(&mut uploaded_files);
        assert!(!tmp_path.exists());
    }

    #[test]
    fn test_detect_container_cpus_at_least_one() {
        assert!(detect_container_cpus() >= 1);
    }

    #[test]
    fn test_send_stream_chunk_from_non_tokio_os_thread() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let handle = rt.handle().clone();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);

        // Run on a raw OS thread outside any Tokio runtime context (just like php-worker-N)
        let res = std::thread::spawn(move || {
            // 1. Uncontended fast path via try_send
            let ok1 = send_stream_chunk_blocking(
                &handle,
                &tx,
                Bytes::from_static(b"chunk-1"),
                Duration::from_millis(50),
            );
            // 2. Full channel -> must enter Tokio reactor inside async block and time out cleanly (no panic!)
            let ok2 = send_stream_chunk_blocking(
                &handle,
                &tx,
                Bytes::from_static(b"chunk-2"),
                Duration::from_millis(20),
            );
            (ok1, ok2)
        })
        .join()
        .expect("OS thread must not panic with 'there is no reactor running'");

        assert_eq!(res, (true, false));
        assert_eq!(rx.try_recv().unwrap(), Bytes::from_static(b"chunk-1"));
    }

    #[test]
    fn test_pool_stats_live_memory_tracks_sum_max_and_reset() {
        let stats = PoolStats::with_workers(3);
        stats.record_worker_memory(0, 10_000_000);
        stats.record_worker_memory(1, 25_000_000);
        stats.record_worker_memory(2, 15_000_000);
        stats.peak_php_memory_bytes.fetch_max(25_000_000, Ordering::Relaxed);

        let snap1 = stats.snapshot();
        assert_eq!(snap1.current_php_memory_bytes, 50_000_000);
        assert_eq!(snap1.worker_max_php_memory_bytes, 25_000_000);
        assert_eq!(snap1.peak_php_memory_bytes, 25_000_000);

        // Simulate worker 1 recycle: live gauges drop immediately while peak retains high-water mark
        stats.record_worker_memory(1, 0);
        let snap2 = stats.snapshot();
        assert_eq!(snap2.current_php_memory_bytes, 25_000_000);
        assert_eq!(snap2.worker_max_php_memory_bytes, 15_000_000);
        assert_eq!(snap2.peak_php_memory_bytes, 25_000_000);
    }

    #[test]
    fn test_populate_c_amqp_delivery_maps_all_fields() {
        let delivery = AmqpDelivery {
            queue: "orders.created".into(),
            consumer_tag: "oxidephp-1".into(),
            delivery_tag: 42,
            redelivered: true,
            exchange: "domain.events".into(),
            routing_key: "order.created".into(),
            body: Bytes::from_static(b"{\"id\":123}"),
            headers: vec![
                ("x-trace-id".into(), "abc-123".into()),
                ("x-delivery-count".into(), "2".into()),
            ],
            content_type: "application/json".into(),
            content_encoding: "utf-8".into(),
            correlation_id: "corr-9".into(),
            reply_to: "reply.q".into(),
            message_id: "msg-77".into(),
            message_type: "OrderCreated".into(),
            app_id: "checkout".into(),
            user_id: "guest".into(),
            expiration: "60000".into(),
            timestamp: 1_700_000_000,
            priority: 5,
            delivery_mode: 2,
        };

        let mut c_headers = Vec::new();
        let mut out = unsafe { std::mem::zeroed::<RuntimeCAmqpDelivery>() };
        populate_c_amqp_delivery(&delivery, &mut c_headers, &mut out);

        assert_eq!(out.delivery_tag, 42);
        assert_eq!(out.redelivered, 1);
        assert_eq!(out.queue_len, "orders.created".len());
        assert_eq!(out.routing_key_len, "order.created".len());
        assert_eq!(out.body_len, 10);
        assert_eq!(out.headers_len, 2);
        assert_eq!(out.timestamp, 1_700_000_000);
        assert_eq!(out.priority, 5);
        assert_eq!(out.delivery_mode, 2);
    }
}
