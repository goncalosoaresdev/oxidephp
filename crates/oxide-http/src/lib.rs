use anyhow::{Context as _, Result};
use arc_swap::ArcSwap;
use bytes::Bytes;
use flate2::{Compress, Compression, FlushCompress, Status};
use http::header::{self, HeaderMap, HeaderName, HeaderValue};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use hyper_util::server::graceful::GracefulShutdown;
use moka::future::Cache;
use moka::Expiry;
use oxide_php::{PhpExecutionOutput, PhpRequest, PhpResponse, PhpStreamResponse, WorkerPool};
use serde::Serialize;
use std::cell::RefCell;
use std::collections::HashSet;
use std::convert::Infallible;
use std::fmt::Write as _;
use std::io::SeekFrom;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::ops::Deref;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::{mpsc, watch, Semaphore};
use tracing::{error, info, warn};

const COMPRESS_MIN_BYTES: usize = 256;
const ASYNC_COMPRESS_THRESHOLD: usize = 16 * 1024;
const STATIC_INLINE_MAX_BYTES: u64 = 256 * 1024;
const STATIC_STREAM_CHUNK_BYTES: usize = 64 * 1024;
const STATIC_DIR_REFRESH_MS: u64 = 2_000;
const STATIC_CACHE_MAX_ENTRIES: u64 = 256;
const STATIC_CACHE_TTL_SECS: u64 = 5;

const X_REQUEST_ID_NAME: HeaderName = HeaderName::from_static("x-request-id");
const X_OXIDE_CACHE_NAME: HeaderName = HeaderName::from_static("x-oxide-cache");
const X_OXIDE_LOAD_NAME: HeaderName = HeaderName::from_static("x-oxide-load");
const X_OXIDE_DRAINING_NAME: HeaderName = HeaderName::from_static("x-oxide-draining");
const X_OXIDE_DEADLINE_MS_NAME: HeaderName = HeaderName::from_static("x-oxide-deadline-ms");
const X_OXIDE_CACHE_TAGS_NAME: HeaderName = HeaderName::from_static("x-oxide-cache-tags");
const X_OXIDE_PURGE_TAGS_NAME: HeaderName = HeaderName::from_static("x-oxide-purge-tags");
const X_FORWARDED_FOR_NAME: HeaderName = HeaderName::from_static("x-forwarded-for");
const TRACEPARENT_NAME: HeaderName = HeaderName::from_static("traceparent");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IpCidr {
    V4 { net: u32, mask: u32 },
    V6 { net: u128, mask: u128 },
    Any,
}

impl IpCidr {
    fn from_v4(addr: Ipv4Addr, prefix: u8) -> Self {
        let mask = if prefix == 0 {
            0
        } else {
            !0u32 << (32 - prefix)
        };
        Self::V4 {
            net: u32::from(addr) & mask,
            mask,
        }
    }

    fn from_v6(addr: Ipv6Addr, prefix: u8) -> Self {
        let mask = if prefix == 0 {
            0
        } else {
            !0u128 << (128 - prefix)
        };
        Self::V6 {
            net: u128::from(addr) & mask,
            mask,
        }
    }

    #[inline]
    fn contains(&self, ip: IpAddr) -> bool {
        match (*self, ip) {
            (IpCidr::Any, _) => true,
            (IpCidr::V4 { net, mask }, IpAddr::V4(v4)) => (u32::from(v4) & mask) == net,
            (IpCidr::V6 { net, mask }, IpAddr::V6(v6)) => (u128::from(v6) & mask) == net,
            // Handle IPv4-mapped IPv6 peer addresses (::ffff:10.0.0.1) against IPv4 CIDRs
            (IpCidr::V4 { net, mask }, IpAddr::V6(v6)) => v6
                .to_ipv4_mapped()
                .is_some_and(|v4| (u32::from(v4) & mask) == net),
            _ => false,
        }
    }
}

/// Trusted reverse-proxy IP/CIDR list for safe `X-Forwarded-For` client IP resolution.
#[derive(Debug, Clone, Default)]
pub struct TrustedProxies {
    cidrs: Vec<IpCidr>,
}

impl TrustedProxies {
    pub fn parse(specs: &[String]) -> Result<Self> {
        let mut cidrs = Vec::new();
        for raw in specs {
            let s = raw.trim();
            if s.is_empty() {
                continue;
            }
            if s == "*" {
                cidrs.push(IpCidr::Any);
                continue;
            }
            if s.eq_ignore_ascii_case("private") {
                cidrs.push(IpCidr::from_v4(Ipv4Addr::new(127, 0, 0, 0), 8));
                cidrs.push(IpCidr::from_v4(Ipv4Addr::new(10, 0, 0, 0), 8));
                cidrs.push(IpCidr::from_v4(Ipv4Addr::new(172, 16, 0, 0), 12));
                cidrs.push(IpCidr::from_v4(Ipv4Addr::new(192, 168, 0, 0), 16));
                cidrs.push(IpCidr::from_v6(Ipv6Addr::LOCALHOST, 128));
                cidrs.push(IpCidr::from_v6(
                    Ipv6Addr::new(0xfc00, 0, 0, 0, 0, 0, 0, 0),
                    7,
                ));
                cidrs.push(IpCidr::from_v6(
                    Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 0),
                    10,
                ));
                continue;
            }
            if let Some((ip_part, prefix_part)) = s.split_once('/') {
                let ip: IpAddr = ip_part
                    .trim()
                    .parse()
                    .map_err(|_| anyhow::anyhow!("Invalid IP in trusted proxy CIDR '{s}'"))?;
                let prefix: u8 = prefix_part
                    .trim()
                    .parse()
                    .map_err(|_| anyhow::anyhow!("Invalid prefix length in CIDR '{s}'"))?;
                match ip {
                    IpAddr::V4(v4) if prefix <= 32 => cidrs.push(IpCidr::from_v4(v4, prefix)),
                    IpAddr::V6(v6) if prefix <= 128 => cidrs.push(IpCidr::from_v6(v6, prefix)),
                    _ => anyhow::bail!("Prefix length out of range in CIDR '{s}'"),
                }
            } else {
                let ip: IpAddr = s
                    .parse()
                    .map_err(|_| anyhow::anyhow!("Invalid trusted proxy IP '{s}'"))?;
                match ip {
                    IpAddr::V4(v4) => cidrs.push(IpCidr::from_v4(v4, 32)),
                    IpAddr::V6(v6) => cidrs.push(IpCidr::from_v6(v6, 128)),
                }
            }
        }
        Ok(Self { cidrs })
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.cidrs.is_empty()
    }

    #[inline]
    fn is_trusted(&self, ip: IpAddr) -> bool {
        self.cidrs.iter().any(|c| c.contains(ip))
    }

    /// Resolve the real client IP using the standard anti-spoofing rightmost-untrusted
    /// walk over `X-Forwarded-For`, only when the direct TCP peer is trusted.
    #[inline]
    fn resolve_client_ip(
        &self,
        peer_ip: IpAddr,
        peer_ip_str: &Arc<str>,
        headers: &HeaderMap,
    ) -> Arc<str> {
        if self.cidrs.is_empty() || !self.is_trusted(peer_ip) {
            return Arc::clone(peer_ip_str);
        }
        let mut leftmost_valid: Option<&str> = None;
        for val in headers.get_all(&X_FORWARDED_FOR_NAME).iter().rev() {
            let Ok(raw) = val.to_str() else {
                continue;
            };
            for part in raw.rsplit(',') {
                let candidate = part.trim();
                let Ok(parsed) = candidate.parse::<IpAddr>() else {
                    continue;
                };
                leftmost_valid = Some(candidate);
                if !self.is_trusted(parsed) {
                    return Arc::from(candidate);
                }
            }
        }
        match leftmost_valid {
            Some(ip) => Arc::from(ip),
            None => Arc::clone(peer_ip_str),
        }
    }
}

const HEALTHZ_OK_BODY: &[u8] = br#"{"status":"ok"}"#;
const HEALTHZ_OK_LEN: HeaderValue = HeaderValue::from_static("15");
const HEALTHZ_DRAINING_BODY: &[u8] = br#"{"status":"draining"}"#;
const HEALTHZ_DRAINING_LEN: HeaderValue = HeaderValue::from_static("21");
const HEALTHZ_UNHEALTHY_BODY: &[u8] = br#"{"status":"unhealthy","reason":"no_active_workers"}"#;
const HEALTHZ_UNHEALTHY_LEN: HeaderValue = HeaderValue::from_static("51");

/// Aligns hot atomics onto dedicated 64-byte cache lines to eliminate multi-core false sharing.
#[repr(align(64))]
struct CachePadded<T>(T);

impl<T> CachePadded<T> {
    #[inline]
    const fn new(val: T) -> Self {
        Self(val)
    }
}

impl<T> Deref for CachePadded<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

thread_local! {
    static ZSTD_COMPRESSOR_FAST: RefCell<Option<zstd::bulk::Compressor<'static>>> = const { RefCell::new(None) };
    static ZSTD_COMPRESSOR_CACHED: RefCell<Option<zstd::bulk::Compressor<'static>>> = const { RefCell::new(None) };
    static DEFLATE_COMPRESSOR: RefCell<Option<Compress>> = const { RefCell::new(None) };
}

fn read_top_level_entries(dir: &Path) -> HashSet<String> {
    let mut set = HashSet::new();
    if let Ok(rd) = std::fs::read_dir(dir) {
        for entry in rd.flatten() {
            if let Ok(name) = entry.file_name().into_string() {
                if !name.starts_with('.') || name == ".well-known" {
                    set.insert(name);
                }
            }
        }
    }
    set
}

struct PublicDirIndex {
    canonical_dir: PathBuf,
    top_entries: ArcSwap<HashSet<String>>,
}

impl PublicDirIndex {
    fn new(canonical_dir: PathBuf) -> Arc<Self> {
        let entries = read_top_level_entries(&canonical_dir);
        Arc::new(Self {
            canonical_dir,
            top_entries: ArcSwap::from_pointee(entries),
        })
    }

    fn spawn_refresher(self: &Arc<Self>, mut shutdown_rx: watch::Receiver<bool>) {
        let idx = Arc::clone(self);
        tokio::spawn(async move {
            let mut last_mtime = std::fs::metadata(&idx.canonical_dir)
                .and_then(|m| m.modified())
                .ok();
            let mut interval = tokio::time::interval(Duration::from_millis(STATIC_DIR_REFRESH_MS));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    _ = interval.tick() => {
                        let dir = idx.canonical_dir.clone();
                        let prev = last_mtime;
                        if let Ok(Some((fresh, new_mtime))) = tokio::task::spawn_blocking(move || {
                            let mtime = std::fs::metadata(&dir).and_then(|m| m.modified()).ok();
                            if mtime.is_some() && mtime == prev {
                                return None;
                            }
                            Some((read_top_level_entries(&dir), mtime))
                        }).await {
                            last_mtime = new_mtime;
                            idx.top_entries.store(Arc::new(fresh));
                        }
                    }
                }
            }
        });
    }

    #[inline]
    fn might_contain(&self, req_path: &str) -> bool {
        let rel = req_path.trim_start_matches('/');
        let first_seg = rel.split('/').next().unwrap_or("");
        if first_seg.is_empty() || (first_seg.starts_with('.') && first_seg != ".well-known") {
            return false;
        }
        self.top_entries.load().contains(first_seg)
    }
}

const LATENCY_BUCKET_LABELS: [&str; 12] = [
    "0.001", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10",
];
const LATENCY_BUCKET_BOUNDS_NANOS: [u64; 12] = [
    1_000_000,
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
    2_500_000_000,
    5_000_000_000,
    10_000_000_000,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AccessLogMode {
    Off,
    #[default]
    Errors,
    All,
}

struct RequestLatencyHistogram {
    buckets: [AtomicU64; 12],
    count: CachePadded<AtomicU64>,
    sum_nanos: AtomicU64,
}

impl RequestLatencyHistogram {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: CachePadded::new(AtomicU64::new(0)),
            sum_nanos: AtomicU64::new(0),
        }
    }

    #[inline]
    fn observe(&self, duration: Duration) {
        let nanos = duration
            .as_secs()
            .saturating_mul(1_000_000_000)
            .saturating_add(duration.subsec_nanos() as u64);
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_nanos.fetch_add(nanos, Ordering::Relaxed);
        for (idx, &bound) in LATENCY_BUCKET_BOUNDS_NANOS.iter().enumerate() {
            if nanos <= bound {
                self.buckets[idx].fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
    }

    fn snapshot(&self) -> ([u64; 12], u64, f64) {
        let mut cumulative = [0u64; 12];
        let mut running = 0u64;
        for (i, bucket) in self.buckets.iter().enumerate() {
            running = running.saturating_add(bucket.load(Ordering::Relaxed));
            cumulative[i] = running;
        }
        let total = self.count.load(Ordering::Relaxed).max(running);
        let sum_secs = (self.sum_nanos.load(Ordering::Relaxed) as f64) / 1_000_000_000.0;
        (cumulative, total, sum_secs)
    }
}

#[inline]
fn is_valid_request_id(raw: &str) -> bool {
    !raw.is_empty() && raw.len() <= 128 && raw.bytes().all(|b| (0x21..=0x7E).contains(&b))
}

#[inline]
fn format_request_id(prefix: u32, seq: u64) -> HeaderValue {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut buf = [0u8; 21];
    for (i, slot) in buf[..8].iter_mut().enumerate() {
        let shift = (7 - i) * 4;
        *slot = HEX[((prefix >> shift) & 0xF) as usize];
    }
    buf[8] = b'-';
    for (i, slot) in buf[9..21].iter_mut().enumerate() {
        let shift = (11 - i) * 4;
        *slot = HEX[((seq >> shift) & 0xF) as usize];
    }
    HeaderValue::from_bytes(&buf).expect("ASCII hex request ID is valid HeaderValue")
}

#[inline]
fn starts_with_ignore_ascii_case(haystack: &str, prefix: &str) -> bool {
    haystack.len() >= prefix.len()
        && haystack.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
}

fn generate_boot_req_id_prefix() -> u32 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let pid = std::process::id();
    ((nanos ^ (nanos >> 32)) as u32) ^ pid.rotate_left(13)
}

/// Zero-boxing HTTP body supporting both buffered responses and live chunked/SSE streams.
pub enum RuntimeBody {
    Full(Full<Bytes>),
    Stream(mpsc::Receiver<Bytes>),
}

impl RuntimeBody {
    #[inline]
    fn full(bytes: Bytes) -> Self {
        Self::Full(Full::new(bytes))
    }

    #[inline]
    fn stream(rx: mpsc::Receiver<Bytes>) -> Self {
        Self::Stream(rx)
    }
}

impl Body for RuntimeBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.get_mut() {
            RuntimeBody::Full(inner) => Pin::new(inner).poll_frame(cx),
            RuntimeBody::Stream(rx) => match rx.poll_recv(cx) {
                Poll::Ready(Some(chunk)) => Poll::Ready(Some(Ok(Frame::data(chunk)))),
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            },
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            RuntimeBody::Full(inner) => inner.is_end_stream(),
            RuntimeBody::Stream(_) => false,
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            RuntimeBody::Full(inner) => inner.size_hint(),
            RuntimeBody::Stream(_) => SizeHint::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct HttpServerConfig {
    pub listen_addr: SocketAddr,
    pub admin_listen_addr: Option<SocketAddr>,
    pub expose_stats_on_main: bool,
    pub public_dir: Option<PathBuf>,
    pub cache_prefixes: Vec<String>,
    pub cache_ttl_secs: u64,
    pub cache_max_entries: u64,
    pub drain_timeout_secs: u64,
    pub max_body_bytes: usize,
    pub header_read_timeout_secs: u64,
    pub body_read_timeout_secs: u64,
    pub request_timeout_secs: u64,
    pub max_connections: usize,
    pub access_log: AccessLogMode,
    pub trusted_proxies: TrustedProxies,
    /// Opt-in `oxide-gateway` integration mode (default `false` so standalone OxidePHP never
    /// emits internal `X-Oxide-Load`/`X-Oxide-Draining` headers or trusts external `X-Oxide-Deadline-Ms`).
    pub gateway_mode: bool,
    /// Optional Unix Domain Socket listener path (e.g. `/run/oxide/app.sock`) for zero-TCP
    /// sidecar / local proxy deployments.
    pub unix_socket: Option<PathBuf>,
}

impl Default for HttpServerConfig {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:8080".parse().unwrap(),
            admin_listen_addr: Some("127.0.0.1:9090".parse().unwrap()),
            expose_stats_on_main: false,
            public_dir: None,
            cache_prefixes: Vec::new(),
            cache_ttl_secs: 10,
            cache_max_entries: 10_000,
            drain_timeout_secs: 25,
            max_body_bytes: 10 * 1024 * 1024,
            header_read_timeout_secs: 10,
            body_read_timeout_secs: 15,
            request_timeout_secs: 30,
            max_connections: 4096,
            access_log: AccessLogMode::Errors,
            trusted_proxies: TrustedProxies::default(),
            gateway_mode: false,
            unix_socket: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientEncoding {
    Identity,
    Gzip,
    Zstd,
}

#[inline]
fn content_length_header(len: usize) -> HeaderValue {
    let mut buf = [0u8; 20];
    let mut n = len;
    let mut pos = buf.len();
    loop {
        pos -= 1;
        buf[pos] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    HeaderValue::from_bytes(&buf[pos..]).expect("ASCII decimal length is valid HeaderValue")
}

struct StaticCachedFile {
    bytes: Bytes,
    content_len: HeaderValue,
    content_type: &'static str,
    etag: Option<HeaderValue>,
    compressible: bool,
    zstd_body: OnceLock<Option<(Bytes, HeaderValue)>>,
    gzip_body: OnceLock<Option<(Bytes, HeaderValue)>>,
}

impl StaticCachedFile {
    #[inline]
    fn zstd_body(&self) -> Option<&(Bytes, HeaderValue)> {
        if !self.compressible {
            return None;
        }
        self.zstd_body
            .get_or_init(|| {
                compress_zstd_cached(&self.bytes).map(|b| {
                    let len = content_length_header(b.len());
                    (b, len)
                })
            })
            .as_ref()
    }

    #[inline]
    fn gzip_body(&self) -> Option<&(Bytes, HeaderValue)> {
        if !self.compressible {
            return None;
        }
        self.gzip_body
            .get_or_init(|| {
                compress_gzip(&self.bytes).map(|b| {
                    let len = content_length_header(b.len());
                    (b, len)
                })
            })
            .as_ref()
    }
}

struct CachedEntry {
    status: StatusCode,
    identity_body: Bytes,
    identity_headers: HeaderMap,
    ttl: Duration,
    etag: Option<HeaderValue>,
    compressible: bool,
    zstd_variant: OnceLock<Option<(Bytes, HeaderMap)>>,
    gzip_variant: OnceLock<Option<(Bytes, HeaderMap)>>,
}

impl CachedEntry {
    #[inline]
    fn zstd_variant(&self) -> Option<&(Bytes, HeaderMap)> {
        if !self.compressible {
            return None;
        }
        self.zstd_variant
            .get_or_init(|| {
                compress_zstd_cached(&self.identity_body).map(|b| {
                    let mut hdrs = self.identity_headers.clone();
                    hdrs.insert(header::CONTENT_ENCODING, HeaderValue::from_static("zstd"));
                    if !hdrs.contains_key(header::VARY) {
                        hdrs.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
                    }
                    hdrs.insert(X_OXIDE_CACHE_NAME, HeaderValue::from_static("HIT"));
                    (b, hdrs)
                })
            })
            .as_ref()
    }

    #[inline]
    fn gzip_variant(&self) -> Option<&(Bytes, HeaderMap)> {
        if !self.compressible {
            return None;
        }
        self.gzip_variant
            .get_or_init(|| {
                compress_gzip(&self.identity_body).map(|b| {
                    let mut hdrs = self.identity_headers.clone();
                    hdrs.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
                    if !hdrs.contains_key(header::VARY) {
                        hdrs.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
                    }
                    hdrs.insert(X_OXIDE_CACHE_NAME, HeaderValue::from_static("HIT"));
                    (b, hdrs)
                })
            })
            .as_ref()
    }
}

struct CacheEntryExpiry;

impl Expiry<String, Arc<CachedEntry>> for CacheEntryExpiry {
    fn expire_after_create(
        &self,
        _key: &String,
        value: &Arc<CachedEntry>,
        _created_at: Instant,
    ) -> Option<Duration> {
        Some(value.ttl)
    }
}

enum SingleflightError {
    Uncacheable(PhpResponse),
    Streamed,
    TimedOut,
    WorkerFailed(String),
}

struct ServerState {
    pool: Arc<WorkerPool>,
    config: HttpServerConfig,
    public_dir_index: Option<Arc<PublicDirIndex>>,
    static_cache: Cache<String, Arc<StaticCachedFile>>,
    cache: Cache<String, Arc<CachedEntry>>,
    known_cacheable: Cache<String, ()>,
    has_cached_entries: AtomicBool,
    req_id_prefix: u32,
    draining: CachePadded<AtomicBool>,
    in_flight: CachePadded<AtomicUsize>,
    total_requests: CachePadded<AtomicU64>,
    req_id_seq: CachePadded<AtomicU64>,
    active_connections: AtomicUsize,
    edge_hits: AtomicU64,
    cache_hits: AtomicU64,
    coalesced_hits: AtomicU64,
    compressed_responses: AtomicU64,
    streamed_responses: AtomicU64,
    timed_out_requests: AtomicU64,
    rejected_body_too_large: AtomicU64,
    status_2xx: CachePadded<AtomicU64>,
    status_3xx: AtomicU64,
    status_4xx: AtomicU64,
    status_5xx: AtomicU64,
    latency: CachePadded<RequestLatencyHistogram>,
}

impl ServerState {
    #[inline]
    fn record_response(&self, status: u16, elapsed: Duration) {
        match status {
            200..=299 => {
                self.status_2xx.fetch_add(1, Ordering::Relaxed);
            }
            300..=399 => {
                self.status_3xx.fetch_add(1, Ordering::Relaxed);
            }
            400..=499 => {
                self.status_4xx.fetch_add(1, Ordering::Relaxed);
                if status == StatusCode::REQUEST_TIMEOUT.as_u16() {
                    self.timed_out_requests.fetch_add(1, Ordering::Relaxed);
                }
            }
            500..=599 => {
                self.status_5xx.fetch_add(1, Ordering::Relaxed);
                if status == StatusCode::GATEWAY_TIMEOUT.as_u16() {
                    self.timed_out_requests.fetch_add(1, Ordering::Relaxed);
                }
            }
            _ => {}
        }
        self.latency.observe(elapsed);
    }

    #[inline]
    fn resolve_request_id(&self, headers: &HeaderMap) -> (HeaderValue, bool) {
        if let Some(val) = headers.get(&X_REQUEST_ID_NAME) {
            if let Ok(s) = val.to_str() {
                let trimmed = s.trim();
                if is_valid_request_id(trimmed) {
                    if trimmed.len() == s.len() {
                        return (val.clone(), true);
                    }
                    if let Ok(hv) = HeaderValue::from_bytes(trimmed.as_bytes()) {
                        return (hv, false);
                    }
                }
            }
        }
        let seq = self.req_id_seq.fetch_add(1, Ordering::Relaxed);
        (format_request_id(self.req_id_prefix, seq), false)
    }
}

struct InFlightGuard<'a>(&'a AtomicUsize);

impl<'a> InFlightGuard<'a> {
    #[inline]
    fn enter(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}

impl Drop for InFlightGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct ActiveConnGuard(Arc<ServerState>);

impl ActiveConnGuard {
    #[inline]
    fn enter(state: Arc<ServerState>) -> Self {
        state.active_connections.fetch_add(1, Ordering::Relaxed);
        Self(state)
    }
}

impl Drop for ActiveConnGuard {
    #[inline]
    fn drop(&mut self) {
        self.0.active_connections.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Serialize)]
struct RuntimeStatsResponse {
    status: &'static str,
    php_version: &'static str,
    total_requests: u64,
    edge_hits: u64,
    cache_hits: u64,
    coalesced_hits: u64,
    compressed_responses: u64,
    streamed_responses: u64,
    timed_out_requests: u64,
    rejected_body_too_large: u64,
    cancelled_requests: u64,
    status_2xx: u64,
    status_3xx: u64,
    status_4xx: u64,
    status_5xx: u64,
    php_requests: u64,
    async_io_ops: u64,
    active_workers: usize,
    active_connections: usize,
    worker_recycles: u64,
    worker_restarts: u64,
    gc_runs: u64,
    current_php_memory_mb: f64,
    worker_max_php_memory_mb: f64,
    peak_php_memory_mb: f64,
    process_rss_mb: Option<f64>,
    in_flight: usize,
}

/// Read current process resident set size (RSS) in bytes from Linux `/proc/self/status`.
/// Only called on `/metrics` or `/_oxide/stats` scrapes (zero hot-path cost).
fn read_process_rss_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
            return Some(kb.saturating_mul(1024));
        }
    }
    None
}

/// Pre-installed OS signal listener for SIGINT and SIGTERM.
/// Must be created BEFORE `WorkerPool::start()` (`zend_signal_startup`) so PHP's
/// Zend signal subsystem snapshots Tokio's signal handlers rather than `SIG_DFL`.
pub struct ShutdownSignal {
    #[cfg(unix)]
    sigint: tokio::signal::unix::Signal,
    #[cfg(unix)]
    sigterm: tokio::signal::unix::Signal,
}

impl ShutdownSignal {
    pub fn install() -> Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let sigint =
                signal(SignalKind::interrupt()).context("Failed to install SIGINT handler")?;
            let sigterm =
                signal(SignalKind::terminate()).context("Failed to install SIGTERM handler")?;
            Ok(Self { sigint, sigterm })
        }
        #[cfg(not(unix))]
        {
            Ok(Self {})
        }
    }

    pub async fn wait(mut self) {
        #[cfg(unix)]
        {
            tokio::select! {
                _ = self.sigint.recv() => {},
                _ = self.sigterm.recv() => {},
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

fn bind_listener(addr: SocketAddr, backlog: u32) -> Result<TcpListener> {
    let socket = if addr.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.set_reuseaddr(true)?;
    socket.bind(addr)?;
    Ok(socket.listen(backlog)?)
}

pub async fn serve_with_shutdown(
    pool: WorkerPool,
    config: HttpServerConfig,
    shutdown: ShutdownSignal,
) -> Result<()> {
    let listener = bind_listener(config.listen_addr, 4096)
        .with_context(|| format!("Failed to bind HTTP listener on {}", config.listen_addr))?;
    let local_addr = listener.local_addr()?;

    let admin_listener = if let Some(admin_addr) = config.admin_listen_addr {
        let l = bind_listener(admin_addr, 128)
            .with_context(|| format!("Failed to bind admin listener on {admin_addr}"))?;
        Some((l, admin_addr))
    } else {
        None
    };

    let public_dir_index = match &config.public_dir {
        Some(dir) => match tokio::fs::canonicalize(dir).await {
            Ok(canon) if canon.is_dir() => Some(PublicDirIndex::new(canon)),
            Ok(canon) => {
                warn!(path = %canon.display(), "Configured public_dir is not a directory; disabling static serving");
                None
            }
            Err(e) => {
                warn!(path = %dir.display(), error = %e, "Failed to canonicalize public_dir; disabling static serving");
                None
            }
        },
        None => None,
    };

    let static_cache = Cache::builder()
        .max_capacity(STATIC_CACHE_MAX_ENTRIES)
        .time_to_live(Duration::from_secs(STATIC_CACHE_TTL_SECS))
        .build();

    let cache = Cache::builder()
        .max_capacity(config.cache_max_entries)
        .expire_after(CacheEntryExpiry)
        .build();

    let known_cacheable = Cache::builder()
        .max_capacity(config.cache_max_entries)
        .time_to_live(Duration::from_secs(300))
        .build();

    let pool = Arc::new(pool);
    let state = Arc::new(ServerState {
        pool: Arc::clone(&pool),
        config: config.clone(),
        public_dir_index,
        static_cache,
        cache,
        known_cacheable,
        has_cached_entries: AtomicBool::new(false),
        req_id_prefix: generate_boot_req_id_prefix(),
        draining: CachePadded::new(AtomicBool::new(false)),
        in_flight: CachePadded::new(AtomicUsize::new(0)),
        total_requests: CachePadded::new(AtomicU64::new(0)),
        req_id_seq: CachePadded::new(AtomicU64::new(1)),
        active_connections: AtomicUsize::new(0),
        edge_hits: AtomicU64::new(0),
        cache_hits: AtomicU64::new(0),
        coalesced_hits: AtomicU64::new(0),
        compressed_responses: AtomicU64::new(0),
        streamed_responses: AtomicU64::new(0),
        timed_out_requests: AtomicU64::new(0),
        rejected_body_too_large: AtomicU64::new(0),
        status_2xx: CachePadded::new(AtomicU64::new(0)),
        status_3xx: AtomicU64::new(0),
        status_4xx: AtomicU64::new(0),
        status_5xx: AtomicU64::new(0),
        latency: CachePadded::new(RequestLatencyHistogram::new()),
    });

    let (admin_shutdown_tx, admin_shutdown_rx) = watch::channel(false);
    if let Some(ref pub_idx) = state.public_dir_index {
        pub_idx.spawn_refresher(admin_shutdown_rx.clone());
    }
    let admin_handle = if let Some((al, _)) = admin_listener {
        let admin_local = al.local_addr()?;
        info!(admin_listen = %admin_local, "Admin listener ready (/_oxide/stats, /metrics, /healthz)");
        let admin_state = Arc::clone(&state);
        Some(tokio::spawn(async move {
            serve_admin_listener(al, admin_state, admin_shutdown_rx).await;
        }))
    } else {
        None
    };

    info!(
        listen = %local_addr,
        unix_socket = ?config.unix_socket,
        admin_listen = ?config.admin_listen_addr,
        expose_stats_on_main = config.expose_stats_on_main,
        gateway_mode = config.gateway_mode,
        max_connections = config.max_connections,
        max_body_bytes = config.max_body_bytes,
        header_read_timeout_secs = config.header_read_timeout_secs,
        body_read_timeout_secs = config.body_read_timeout_secs,
        request_timeout_secs = config.request_timeout_secs,
        cache_prefixes = ?config.cache_prefixes,
        cache_ttl_secs = config.cache_ttl_secs,
        access_log = ?config.access_log,
        "OxidePHP listening"
    );

    let shutdown_signal = shutdown.wait();
    tokio::pin!(shutdown_signal);

    let mut builder = AutoBuilder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(config.header_read_timeout_secs.max(1)))
        .max_buf_size(64 * 1024)
        .pipeline_flush(true)
        .keep_alive(true);
    builder
        .http2()
        .timer(TokioTimer::new())
        .adaptive_window(true)
        .max_frame_size(Some(64 * 1024))
        .max_concurrent_streams(Some(256))
        .max_header_list_size(64 * 1024)
        .keep_alive_interval(Some(Duration::from_secs(30)))
        .keep_alive_timeout(Duration::from_secs(10));
    let builder = Arc::new(builder);

    let graceful = GracefulShutdown::new();
    let conn_limiter = Arc::new(Semaphore::new(config.max_connections.max(1)));

    // Optional Unix Domain Socket listener (zero-TCP sidecar / local proxy transport)
    #[cfg(unix)]
    let uds_handle = if let Some(ref sock_path) = config.unix_socket {
        if let Some(parent) = sock_path.parent() {
            if !parent.as_os_str().is_empty() {
                let _ = std::fs::create_dir_all(parent);
            }
        }
        let _ = std::fs::remove_file(sock_path);
        let uds_listener = UnixListener::bind(sock_path).with_context(|| {
            format!(
                "Failed to bind Unix Domain Socket listener on {}",
                sock_path.display()
            )
        })?;
        info!(unix_socket = %sock_path.display(), "Unix Domain Socket listener ready");
        let uds_state = Arc::clone(&state);
        let uds_builder = Arc::clone(&builder);
        let uds_limiter = Arc::clone(&conn_limiter);
        let mut uds_shutdown = admin_shutdown_tx.subscribe();
        let uds_drain_secs = config.drain_timeout_secs;
        let sock_cleanup = sock_path.clone();
        Some(tokio::spawn(async move {
            let uds_graceful = GracefulShutdown::new();
            let peer_ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
            let peer_str: Arc<str> = Arc::from("127.0.0.1");
            loop {
                let permit = tokio::select! {
                    _ = uds_shutdown.changed() => break,
                    p = Arc::clone(&uds_limiter).acquire_owned() => match p {
                        Ok(p) => p,
                        Err(_) => break,
                    }
                };
                let accepted = tokio::select! {
                    _ = uds_shutdown.changed() => {
                        drop(permit);
                        break;
                    }
                    res = uds_listener.accept() => res,
                };
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        drop(permit);
                        warn!(error = %e, "Failed to accept Unix socket connection");
                        continue;
                    }
                };
                let io = TokioIo::new(stream);
                let st = Arc::clone(&uds_state);
                let conn_guard = ActiveConnGuard::enter(Arc::clone(&uds_state));
                let b = Arc::clone(&uds_builder);
                let w = uds_graceful.watcher();
                let ip_str = Arc::clone(&peer_str);
                tokio::spawn(async move {
                    let _p = permit;
                    let _g = conn_guard;
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let st_inner = Arc::clone(&st);
                        let ip_inner = Arc::clone(&ip_str);
                        async move { handle_request(st_inner, req, peer_ip, ip_inner).await }
                    });
                    let conn = b.serve_connection(io, svc);
                    if let Err(err) = w.watch(conn).await {
                        let msg = err.to_string();
                        if !msg.contains("connection closed") && !msg.contains("reset by peer") {
                            warn!(error = %err, "UDS HTTP connection error");
                        }
                    }
                });
            }
            let _ =
                tokio::time::timeout(Duration::from_secs(uds_drain_secs), uds_graceful.shutdown())
                    .await;
            let _ = std::fs::remove_file(&sock_cleanup);
        }))
    } else {
        None
    };

    loop {
        let permit = match Arc::clone(&conn_limiter).try_acquire_owned() {
            Ok(p) => p,
            Err(_) => tokio::select! {
                _ = &mut shutdown_signal => {
                    info!("Received shutdown signal; flipping /healthz to 503 and draining connections");
                    state.draining.store(true, Ordering::SeqCst);
                    break;
                }
                permit = Arc::clone(&conn_limiter).acquire_owned() => match permit {
                    Ok(p) => p,
                    Err(_) => break,
                }
            },
        };

        let accepted = tokio::select! {
            _ = &mut shutdown_signal => {
                drop(permit);
                info!("Received shutdown signal; flipping /healthz to 503 and draining connections");
                state.draining.store(true, Ordering::SeqCst);
                break;
            }
            res = listener.accept() => res,
        };

        let (stream, remote_addr) = match accepted {
            Ok(pair) => pair,
            Err(e) => {
                drop(permit);
                warn!(error = %e, "Failed to accept TCP connection");
                continue;
            }
        };

        let _ = stream.set_nodelay(true);
        let io = TokioIo::new(stream);
        let state_clone = Arc::clone(&state);
        let conn_guard = ActiveConnGuard::enter(Arc::clone(&state));
        let builder_clone = Arc::clone(&builder);
        let watcher = graceful.watcher();
        let peer_ip = remote_addr.ip();
        let remote_ip: Arc<str> = Arc::from(peer_ip.to_string());

        tokio::spawn(async move {
            let _conn_permit = permit;
            let _conn_guard = conn_guard;
            let svc = service_fn(move |req: Request<Incoming>| {
                let st = Arc::clone(&state_clone);
                let ip = Arc::clone(&remote_ip);
                async move { handle_request(st, req, peer_ip, ip).await }
            });

            let conn = builder_clone.serve_connection(io, svc);
            if let Err(err) = watcher.watch(conn).await {
                let msg = err.to_string();
                if !msg.contains("connection closed") && !msg.contains("reset by peer") {
                    warn!(error = %err, "HTTP connection error");
                }
            }
        });
    }

    let _ = admin_shutdown_tx.send(true);

    let drain_timeout = Duration::from_secs(config.drain_timeout_secs);
    if tokio::time::timeout(drain_timeout, graceful.shutdown())
        .await
        .is_err()
    {
        warn!(
            remaining_requests = state.in_flight.load(Ordering::SeqCst),
            remaining_connections = state.active_connections.load(Ordering::SeqCst),
            "Graceful drain timeout exceeded; forcing shutdown"
        );
    } else {
        info!("All HTTP connections drained cleanly");
    }

    if let Some(handle) = admin_handle {
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    }
    #[cfg(unix)]
    if let Some(handle) = uds_handle {
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    }

    state.pool.shutdown();
    Ok(())
}

async fn serve_admin_listener(
    listener: TcpListener,
    state: Arc<ServerState>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut builder = AutoBuilder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(5));
    let builder = Arc::new(builder);
    let graceful = GracefulShutdown::new();
    let limiter = Arc::new(Semaphore::new(64));

    loop {
        let permit = tokio::select! {
            _ = shutdown_rx.changed() => break,
            permit = Arc::clone(&limiter).acquire_owned() => match permit {
                Ok(p) => p,
                Err(_) => break,
            }
        };

        let accepted = tokio::select! {
            _ = shutdown_rx.changed() => {
                drop(permit);
                break;
            }
            res = listener.accept() => res,
        };

        let (stream, _) = match accepted {
            Ok(pair) => pair,
            Err(e) => {
                drop(permit);
                warn!(error = %e, "Failed to accept admin TCP connection");
                continue;
            }
        };

        let _ = stream.set_nodelay(true);
        let io = TokioIo::new(stream);
        let st = Arc::clone(&state);
        let builder_clone = Arc::clone(&builder);
        let watcher = graceful.watcher();

        tokio::spawn(async move {
            let _p = permit;
            let svc = service_fn(move |req: Request<Incoming>| {
                let st_inner = Arc::clone(&st);
                async move { handle_admin_request(&st_inner, req) }
            });
            let conn = builder_clone.serve_connection(io, svc);
            let _ = watcher.watch(conn).await;
        });
    }

    let _ = tokio::time::timeout(Duration::from_secs(2), graceful.shutdown()).await;
}

fn handle_admin_request(
    state: &ServerState,
    req: Request<Incoming>,
) -> Result<Response<RuntimeBody>, http::Error> {
    let method = req.method();
    let path = req.uri().path();
    if (method == Method::GET || method == Method::HEAD) && (path == "/healthz" || path == "/up") {
        return build_healthz_response(state, method == Method::HEAD);
    }
    if method == Method::GET && path == "/_oxide/stats" {
        return build_stats_response(state);
    }
    if method == Method::GET && path == "/metrics" {
        return build_prometheus_metrics_response(state);
    }
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .header(header::CONTENT_TYPE, "application/json")
        .body(RuntimeBody::full(Bytes::from_static(
            br#"{"error":"not_found"}"#,
        )))
}

fn build_healthz_response(
    state: &ServerState,
    head_only: bool,
) -> Result<Response<RuntimeBody>, http::Error> {
    let draining = state.draining.load(Ordering::Relaxed);
    let active_workers = state.pool.active_workers();
    let (status, body, content_len) = if draining {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            HEALTHZ_DRAINING_BODY,
            HEALTHZ_DRAINING_LEN,
        )
    } else if active_workers == 0 {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            HEALTHZ_UNHEALTHY_BODY,
            HEALTHZ_UNHEALTHY_LEN,
        )
    } else {
        (StatusCode::OK, HEALTHZ_OK_BODY, HEALTHZ_OK_LEN)
    };
    let resp_body = if head_only {
        Bytes::new()
    } else {
        Bytes::from_static(body)
    };
    let mut builder = Response::builder()
        .status(status)
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )
        .header(header::CONTENT_LENGTH, content_len)
        .header("x-powered-by", HeaderValue::from_static("oxidephp"));
    if draining && state.config.gateway_mode {
        builder = builder.header(&X_OXIDE_DRAINING_NAME, HeaderValue::from_static("1"));
    }
    builder.body(RuntimeBody::full(resp_body))
}

fn build_stats_response(state: &ServerState) -> Result<Response<RuntimeBody>, http::Error> {
    let pool_stats = state.pool.stats();
    let status = if state.draining.load(Ordering::Relaxed) {
        "draining"
    } else if pool_stats.active_workers == 0 {
        "unhealthy"
    } else {
        "ok"
    };
    let payload = RuntimeStatsResponse {
        status,
        php_version: oxide_php::php_version(),
        total_requests: state.total_requests.load(Ordering::Relaxed),
        edge_hits: state.edge_hits.load(Ordering::Relaxed),
        cache_hits: state.cache_hits.load(Ordering::Relaxed),
        coalesced_hits: state.coalesced_hits.load(Ordering::Relaxed),
        compressed_responses: state.compressed_responses.load(Ordering::Relaxed),
        streamed_responses: state.streamed_responses.load(Ordering::Relaxed),
        timed_out_requests: state.timed_out_requests.load(Ordering::Relaxed),
        rejected_body_too_large: state.rejected_body_too_large.load(Ordering::Relaxed),
        cancelled_requests: pool_stats.cancelled_requests,
        status_2xx: state.status_2xx.load(Ordering::Relaxed),
        status_3xx: state.status_3xx.load(Ordering::Relaxed),
        status_4xx: state.status_4xx.load(Ordering::Relaxed),
        status_5xx: state.status_5xx.load(Ordering::Relaxed),
        php_requests: pool_stats.php_requests,
        async_io_ops: pool_stats.async_io_ops,
        active_workers: pool_stats.active_workers,
        active_connections: state.active_connections.load(Ordering::Relaxed),
        worker_recycles: pool_stats.worker_recycles,
        worker_restarts: pool_stats.worker_restarts,
        gc_runs: pool_stats.gc_runs,
        current_php_memory_mb: (pool_stats.current_php_memory_bytes as f64) / (1024.0 * 1024.0),
        worker_max_php_memory_mb: (pool_stats.worker_max_php_memory_bytes as f64)
            / (1024.0 * 1024.0),
        peak_php_memory_mb: (pool_stats.peak_php_memory_bytes as f64) / (1024.0 * 1024.0),
        process_rss_mb: read_process_rss_bytes().map(|b| (b as f64) / (1024.0 * 1024.0)),
        in_flight: state.in_flight.load(Ordering::Relaxed),
    };
    let bytes = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(RuntimeBody::full(Bytes::from(bytes)))
}

fn render_prometheus_metrics(state: &ServerState) -> String {
    let pool = state.pool.stats();
    let up = if !state.draining.load(Ordering::Relaxed) && pool.active_workers > 0 {
        1
    } else {
        0
    };
    let (buckets, hist_count, hist_sum) = state.latency.snapshot();
    let mut out = String::with_capacity(4096);

    let _ = writeln!(
        out,
        "# HELP oxide_info OxidePHP runtime build and PHP version information.\n\
         # TYPE oxide_info gauge\n\
         oxide_info{{php_version=\"{}\"}} 1",
        oxide_php::php_version()
    );
    let _ = writeln!(
        out,
        "# HELP oxide_up Whether OxidePHP is healthy and accepting traffic (1 = up, 0 = draining/unhealthy).\n\
         # TYPE oxide_up gauge\n\
         oxide_up {up}"
    );
    let _ = writeln!(
        out,
        "# HELP oxide_requests_total Total HTTP requests received on the public listener.\n\
         # TYPE oxide_requests_total counter\n\
         oxide_requests_total {}",
        state.total_requests.load(Ordering::Relaxed)
    );
    let _ = writeln!(
        out,
        "# HELP oxide_http_responses_total Completed HTTP responses partitioned by status class.\n\
         # TYPE oxide_http_responses_total counter\n\
         oxide_http_responses_total{{status_class=\"2xx\"}} {}\n\
         oxide_http_responses_total{{status_class=\"3xx\"}} {}\n\
         oxide_http_responses_total{{status_class=\"4xx\"}} {}\n\
         oxide_http_responses_total{{status_class=\"5xx\"}} {}",
        state.status_2xx.load(Ordering::Relaxed),
        state.status_3xx.load(Ordering::Relaxed),
        state.status_4xx.load(Ordering::Relaxed),
        state.status_5xx.load(Ordering::Relaxed),
    );
    let _ = writeln!(
        out,
        "# HELP oxide_request_duration_seconds End-to-end HTTP request handling duration in seconds.\n\
         # TYPE oxide_request_duration_seconds histogram"
    );
    for (label, count) in LATENCY_BUCKET_LABELS.iter().zip(buckets.iter()) {
        let _ = writeln!(
            out,
            "oxide_request_duration_seconds_bucket{{le=\"{label}\"}} {count}"
        );
    }
    let _ = writeln!(
        out,
        "oxide_request_duration_seconds_bucket{{le=\"+Inf\"}} {hist_count}\n\
         oxide_request_duration_seconds_sum {hist_sum:.6}\n\
         oxide_request_duration_seconds_count {hist_count}"
    );
    let _ = writeln!(
        out,
        "# HELP oxide_in_flight_requests Currently executing HTTP requests.\n\
         # TYPE oxide_in_flight_requests gauge\n\
         oxide_in_flight_requests {}\n\
         # HELP oxide_active_connections Currently open public TCP connections.\n\
         # TYPE oxide_active_connections gauge\n\
         oxide_active_connections {}",
        state.in_flight.load(Ordering::Relaxed),
        state.active_connections.load(Ordering::Relaxed),
    );
    let _ = writeln!(
        out,
        "# HELP oxide_edge_hits_total Requests served directly by the Rust edge layer (healthz, static, stats).\n\
         # TYPE oxide_edge_hits_total counter\n\
         oxide_edge_hits_total {}\n\
         # HELP oxide_cache_hits_total Responses served from the Rust in-memory edge cache.\n\
         # TYPE oxide_cache_hits_total counter\n\
         oxide_cache_hits_total {}\n\
         # HELP oxide_coalesced_hits_total Requests coalesced via singleflight cache stampede protection.\n\
         # TYPE oxide_coalesced_hits_total counter\n\
         oxide_coalesced_hits_total {}\n\
         # HELP oxide_compressed_responses_total Responses compressed with zstd or gzip.\n\
         # TYPE oxide_compressed_responses_total counter\n\
         oxide_compressed_responses_total {}\n\
         # HELP oxide_streamed_responses_total Streaming/SSE/download responses sent via Hyper chunks.\n\
         # TYPE oxide_streamed_responses_total counter\n\
         oxide_streamed_responses_total {}",
        state.edge_hits.load(Ordering::Relaxed),
        state.cache_hits.load(Ordering::Relaxed),
        state.coalesced_hits.load(Ordering::Relaxed),
        state.compressed_responses.load(Ordering::Relaxed),
        state.streamed_responses.load(Ordering::Relaxed),
    );
    let _ = writeln!(
        out,
        "# HELP oxide_timed_out_requests_total Requests terminated with 408/504 timeout.\n\
         # TYPE oxide_timed_out_requests_total counter\n\
         oxide_timed_out_requests_total {}\n\
         # HELP oxide_rejected_body_too_large_total Requests rejected with 413 Payload Too Large.\n\
         # TYPE oxide_rejected_body_too_large_total counter\n\
         oxide_rejected_body_too_large_total {}\n\
         # HELP oxide_cancelled_requests_total Queued PHP jobs skipped because the client disconnected.\n\
         # TYPE oxide_cancelled_requests_total counter\n\
         oxide_cancelled_requests_total {}",
        state.timed_out_requests.load(Ordering::Relaxed),
        state.rejected_body_too_large.load(Ordering::Relaxed),
        pool.cancelled_requests,
    );
    let _ = writeln!(
        out,
        "# HELP oxide_php_workers_active Active embedded ZTS PHP worker OS threads.\n\
         # TYPE oxide_php_workers_active gauge\n\
         oxide_php_workers_active {}\n\
         # HELP oxide_php_requests_total Total requests executed by PHP workers.\n\
         # TYPE oxide_php_requests_total counter\n\
         oxide_php_requests_total {}\n\
         # HELP oxide_php_async_io_ops_total Total non-blocking Tokio async I/O operations submitted by PHP Fibers.\n\
         # TYPE oxide_php_async_io_ops_total counter\n\
         oxide_php_async_io_ops_total {}\n\
         # HELP oxide_php_worker_recycles_total PHP worker recycles triggered by memory or request limits.\n\
         # TYPE oxide_php_worker_recycles_total counter\n\
         oxide_php_worker_recycles_total {}\n\
         # HELP oxide_php_worker_restarts_total Unexpected PHP worker exits automatically recovered by the supervisor.\n\
         # TYPE oxide_php_worker_restarts_total counter\n\
         oxide_php_worker_restarts_total {}\n\
         # HELP oxide_php_gc_runs_total Out-of-band Zend cycle GC runs executed.\n\
         # TYPE oxide_php_gc_runs_total counter\n\
         oxide_php_gc_runs_total {}\n\
         # HELP oxide_php_memory_bytes Current total Zend heap memory across all active PHP workers in bytes.\n\
         # TYPE oxide_php_memory_bytes gauge\n\
         oxide_php_memory_bytes {}\n\
         # HELP oxide_php_worker_max_memory_bytes Current highest single-worker Zend heap memory among active PHP workers in bytes.\n\
         # TYPE oxide_php_worker_max_memory_bytes gauge\n\
         oxide_php_worker_max_memory_bytes {}\n\
         # HELP oxide_php_peak_memory_bytes Peak single-worker Zend heap memory observed across PHP workers in bytes.\n\
         # TYPE oxide_php_peak_memory_bytes gauge\n\
         oxide_php_peak_memory_bytes {}",
        pool.active_workers,
        pool.php_requests,
        pool.async_io_ops,
        pool.worker_recycles,
        pool.worker_restarts,
        pool.gc_runs,
        pool.current_php_memory_bytes,
        pool.worker_max_php_memory_bytes,
        pool.peak_php_memory_bytes,
    );

    if let Some(rss_bytes) = read_process_rss_bytes() {
        let _ = writeln!(
            out,
            "# HELP oxide_process_resident_memory_bytes Current OS resident set size (RSS) of the OxidePHP process in bytes.\n\
             # TYPE oxide_process_resident_memory_bytes gauge\n\
             oxide_process_resident_memory_bytes {rss_bytes}"
        );
    }

    out
}

fn build_prometheus_metrics_response(
    state: &ServerState,
) -> Result<Response<RuntimeBody>, http::Error> {
    let body = render_prometheus_metrics(state);
    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )
        .body(RuntimeBody::full(Bytes::from(body)))
}

async fn handle_request(
    state: Arc<ServerState>,
    req: Request<Incoming>,
    peer_ip: IpAddr,
    peer_ip_str: Arc<str>,
) -> Result<Response<RuntimeBody>, http::Error> {
    let start = Instant::now();
    state.total_requests.fetch_add(1, Ordering::Relaxed);
    let _in_flight_guard = InFlightGuard::enter(&state.in_flight);

    // 1. Zero-allocation Rust Edge Fast-Path: Health Check (GET and HEAD)
    if (req.method() == Method::GET || req.method() == Method::HEAD)
        && matches!(req.uri().path(), "/healthz" | "/up")
    {
        state.edge_hits.fetch_add(1, Ordering::Relaxed);
        let res = build_healthz_response(&state, req.method() == Method::HEAD);
        if let Ok(ref resp) = res {
            state.record_response(resp.status().as_u16(), start.elapsed());
        }
        return res;
    }

    let log_mode = state.config.access_log;
    let req_method = if log_mode != AccessLogMode::Off {
        Some(req.method().clone())
    } else {
        None
    };
    let req_uri = if log_mode != AccessLogMode::Off {
        Some(req.uri().clone())
    } else {
        None
    };
    let traceparent = if log_mode != AccessLogMode::Off {
        req.headers().get(&TRACEPARENT_NAME).cloned()
    } else {
        None
    };

    let client_ip =
        state
            .config
            .trusted_proxies
            .resolve_client_ip(peer_ip, &peer_ip_str, req.headers());
    let (request_id, req_id_in_headers) = state.resolve_request_id(req.headers());
    let mut res = dispatch_request(
        &state,
        req,
        Arc::clone(&client_ip),
        &request_id,
        req_id_in_headers,
    )
    .await;
    let elapsed = start.elapsed();

    if let Ok(ref mut resp) = res {
        let status = resp.status().as_u16();
        state.record_response(status, elapsed);

        let should_log = match log_mode {
            AccessLogMode::Off => false,
            AccessLogMode::Errors => status >= 500,
            AccessLogMode::All => true,
        };
        if should_log {
            let cache_hdr = resp
                .headers()
                .get(&X_OXIDE_CACHE_NAME)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("-");
            let duration_ms = elapsed.as_secs_f64() * 1000.0;
            let method_display = req_method.as_ref().map(|m| m.as_str()).unwrap_or("-");
            let path_display = req_uri.as_ref().map(|u| u.path()).unwrap_or("-");
            let req_id_display = request_id.to_str().unwrap_or("-");
            let trace_display = traceparent
                .as_ref()
                .and_then(|v| v.to_str().ok())
                .filter(|s| is_valid_request_id(s.trim()))
                .map(str::trim)
                .unwrap_or("-");
            if status >= 500 {
                warn!(
                    request_id = req_id_display,
                    traceparent = trace_display,
                    method = method_display,
                    path = path_display,
                    status,
                    duration_ms = format_args!("{duration_ms:.2}"),
                    remote_ip = %client_ip,
                    cache = cache_hdr,
                    "HTTP request completed"
                );
            } else {
                info!(
                    request_id = req_id_display,
                    traceparent = trace_display,
                    method = method_display,
                    path = path_display,
                    status,
                    duration_ms = format_args!("{duration_ms:.2}"),
                    remote_ip = %client_ip,
                    cache = cache_hdr,
                    "HTTP request completed"
                );
            }
        }

        if !resp.headers().contains_key(&X_REQUEST_ID_NAME) {
            resp.headers_mut().insert(X_REQUEST_ID_NAME, request_id);
        }

        apply_gateway_contract_headers(&state, resp.headers_mut());
    }

    res
}

/// Applies optional `oxide-gateway` integration headers on responses when `--gateway-mode`
/// is enabled, or strips internal surrogate-key tags when running standalone so PHP/Laravel
/// apps never leak internal headers directly to public clients.
#[inline]
fn apply_gateway_contract_headers(state: &ServerState, headers: &mut HeaderMap) {
    if state.config.gateway_mode {
        let in_flight = state.in_flight.load(Ordering::Relaxed);
        let workers = state.pool.active_workers();
        let mem_mb_x10 = (state.pool.peak_memory_bytes() as u64).saturating_mul(10) / (1024 * 1024);
        let draining = state.draining.load(Ordering::Relaxed);
        if let Some(load_hv) = format_oxide_load_header(in_flight, workers, mem_mb_x10, draining) {
            headers.insert(X_OXIDE_LOAD_NAME, load_hv);
        }
        if draining {
            headers.insert(X_OXIDE_DRAINING_NAME, HeaderValue::from_static("1"));
        }
    } else {
        // Standalone safety: strip any gateway-only surrogate tag headers emitted by PHP
        headers.remove(&X_OXIDE_CACHE_TAGS_NAME);
        headers.remove(&X_OXIDE_PURGE_TAGS_NAME);
    }
}

/// Formats `in_flight=<n>;workers=<w>;mem_mb=<m.d>;draining=<0|1>` on the stack (zero String alloc).
#[inline]
fn format_oxide_load_header(
    in_flight: usize,
    workers: usize,
    mem_mb_x10: u64,
    draining: bool,
) -> Option<HeaderValue> {
    let mut buf = [0u8; 96];
    let mut pos = 0usize;

    #[inline]
    fn push_bytes(buf: &mut [u8], pos: &mut usize, b: &[u8]) {
        let end = *pos + b.len();
        if end <= buf.len() {
            buf[*pos..end].copy_from_slice(b);
            *pos = end;
        }
    }

    #[inline]
    fn push_u64(buf: &mut [u8], pos: &mut usize, mut n: u64) {
        let mut digits = [0u8; 20];
        let mut idx = 20;
        loop {
            idx -= 1;
            digits[idx] = b'0' + (n % 10) as u8;
            n /= 10;
            if n == 0 {
                break;
            }
        }
        push_bytes(buf, pos, &digits[idx..]);
    }

    push_bytes(&mut buf, &mut pos, b"in_flight=");
    push_u64(&mut buf, &mut pos, in_flight as u64);
    push_bytes(&mut buf, &mut pos, b";workers=");
    push_u64(&mut buf, &mut pos, workers as u64);
    push_bytes(&mut buf, &mut pos, b";mem_mb=");
    push_u64(&mut buf, &mut pos, mem_mb_x10 / 10);
    push_bytes(&mut buf, &mut pos, b".");
    push_u64(&mut buf, &mut pos, mem_mb_x10 % 10);
    if draining {
        push_bytes(&mut buf, &mut pos, b";draining=1");
    }

    HeaderValue::from_bytes(&buf[..pos]).ok()
}

/// Resolves effective PHP execution timeout, clamping to `X-Oxide-Deadline-Ms` ONLY when
/// `gateway_mode` is enabled (never exceeding `config.request_timeout_secs`).
#[inline]
fn resolve_effective_timeout(config: &HttpServerConfig, headers: &HeaderMap) -> Option<Duration> {
    let base = if config.request_timeout_secs > 0 {
        Some(Duration::from_secs(config.request_timeout_secs))
    } else {
        None
    };
    if !config.gateway_mode {
        return base;
    }
    let Some(ms) = headers
        .get(&X_OXIDE_DEADLINE_MS_NAME)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&ms| ms > 0)
    else {
        return base;
    };
    let deadline = Duration::from_millis(ms.max(10));
    Some(match base {
        Some(max_dur) => deadline.min(max_dur),
        None => deadline,
    })
}

async fn dispatch_request(
    state: &Arc<ServerState>,
    req: Request<Incoming>,
    remote_ip: Arc<str>,
    request_id: &HeaderValue,
    req_id_in_headers: bool,
) -> Result<Response<RuntimeBody>, http::Error> {
    {
        let method = req.method();
        let path_str = req.uri().path();

        // 2. Rust Edge Fast-Path: Live Runtime Stats & Prometheus Metrics (opt-in on main listener)
        if state.config.expose_stats_on_main && method == Method::GET {
            if path_str == "/_oxide/stats" {
                state.edge_hits.fetch_add(1, Ordering::Relaxed);
                return build_stats_response(state);
            }
            if path_str == "/metrics" {
                state.edge_hits.fetch_add(1, Ordering::Relaxed);
                return build_prometheus_metrics_response(state);
            }
        }

        // 3. Rust Edge Fast-Path: Static File Serving (zero-syscall miss + RAM cache + Range)
        if (method == Method::GET || method == Method::HEAD) && path_str != "/" {
            if let Some(public_idx) = &state.public_dir_index {
                if public_idx.might_contain(path_str) {
                    let head_only = method == Method::HEAD;
                    let range_hdr = if head_only {
                        None
                    } else {
                        req.headers()
                            .get(header::RANGE)
                            .and_then(|v| v.to_str().ok())
                    };
                    let encoding = if head_only || range_hdr.is_some() {
                        ClientEncoding::Identity
                    } else {
                        negotiate_encoding(req.headers().get(header::ACCEPT_ENCODING))
                    };
                    let inm = req
                        .headers()
                        .get(header::IF_NONE_MATCH)
                        .and_then(|v| v.to_str().ok());
                    if let Some(cached) = state.static_cache.get(path_str).await {
                        if let Some(resp) = build_static_cached_response(
                            state, &cached, head_only, encoding, inm, range_hdr,
                        ) {
                            state.edge_hits.fetch_add(1, Ordering::Relaxed);
                            return Ok(resp);
                        }
                    } else if let Some(resp) = try_serve_static_cached(
                        Some(state),
                        &public_idx.canonical_dir,
                        path_str,
                        head_only,
                        encoding,
                        inm,
                        range_hdr,
                    )
                    .await
                    {
                        state.edge_hits.fetch_add(1, Ordering::Relaxed);
                        return Ok(resp);
                    }
                }
            }
        }
    }

    // Fast-reject oversized bodies advertised via Content-Length before reading
    if let Some(cl_val) = req.headers().get(header::CONTENT_LENGTH) {
        if let Ok(cl_str) = cl_val.to_str() {
            if let Ok(cl) = cl_str.trim().parse::<usize>() {
                if cl > state.config.max_body_bytes {
                    state
                        .rejected_body_too_large
                        .fetch_add(1, Ordering::Relaxed);
                    return Response::builder()
                        .status(StatusCode::PAYLOAD_TOO_LARGE)
                        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                        .body(RuntimeBody::full(Bytes::from_static(b"Payload Too Large")));
                }
            }
        }
    }

    let req_cacheable = is_request_cacheable(req.method(), req.headers());
    let cache_active =
        !state.config.cache_prefixes.is_empty() || state.has_cached_entries.load(Ordering::Relaxed);

    // 4. Rust Edge Fast-Path: Cache HIT (skips key alloc + Moka lookup when cache is unused)
    let cache_key = if req_cacheable && cache_active {
        let uri_str = req
            .uri()
            .path_and_query()
            .map(|pq| pq.as_str())
            .unwrap_or_else(|| req.uri().path());
        let key = build_cache_key(req.headers().get(header::HOST), uri_str);
        if let Some(entry) = state.cache.get(&key).await {
            state.cache_hits.fetch_add(1, Ordering::Relaxed);
            let encoding = negotiate_encoding(req.headers().get(header::ACCEPT_ENCODING));
            let inm = req
                .headers()
                .get(header::IF_NONE_MATCH)
                .and_then(|v| v.to_str().ok());
            return build_cached_response(state, &entry, encoding, inm, "HIT");
        }
        Some(key)
    } else {
        None
    };

    let (mut parts, req_body) = req.into_parts();
    let accept_encoding = parts.headers.get(header::ACCEPT_ENCODING).cloned();
    let is_prefix_cacheable = req_cacheable
        && state
            .config
            .cache_prefixes
            .iter()
            .any(|prefix| parts.uri.path().starts_with(prefix));

    let if_none_match = if req_cacheable {
        parts.headers.get(header::IF_NONE_MATCH).cloned()
    } else {
        None
    };
    let lazy_cache_meta = if req_cacheable && cache_key.is_none() {
        Some((parts.headers.get(header::HOST).cloned(), parts.uri.clone()))
    } else {
        None
    };

    if !req_id_in_headers {
        parts.headers.insert(X_REQUEST_ID_NAME, request_id.clone());
    }

    // Fast-path empty bodies (GET/HEAD/DELETE) without registering a Tokio timer wheel entry
    let body = if req_body.is_end_stream() {
        Bytes::new()
    } else {
        let limited_body = Limited::new(req_body, state.config.max_body_bytes);
        let body_timeout = Duration::from_secs(state.config.body_read_timeout_secs.max(1));
        match tokio::time::timeout(body_timeout, limited_body.collect()).await {
            Ok(Ok(collected)) => collected.to_bytes(),
            Ok(Err(err)) => {
                if err.downcast_ref::<LengthLimitError>().is_some() {
                    state
                        .rejected_body_too_large
                        .fetch_add(1, Ordering::Relaxed);
                    return Response::builder()
                        .status(StatusCode::PAYLOAD_TOO_LARGE)
                        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                        .body(RuntimeBody::full(Bytes::from_static(b"Payload Too Large")));
                }
                warn!(error = %err, "Failed to read request body");
                return Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                    .body(RuntimeBody::full(Bytes::from_static(
                        b"Failed to read request body",
                    )));
            }
            Err(_) => {
                return Response::builder()
                    .status(StatusCode::REQUEST_TIMEOUT)
                    .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                    .body(RuntimeBody::full(Bytes::from_static(b"Request Timeout")));
            }
        }
    };

    let php_req = PhpRequest {
        method: parts.method,
        uri: parts.uri,
        body,
        remote_addr: remote_ip,
        headers: Arc::new(parts.headers),
    };

    // 5. Singleflight Request Coalescing (Cache Stampede Protection)
    if let Some(cache_key) = cache_key {
        let should_coalesce = is_prefix_cacheable || state.known_cacheable.contains_key(&cache_key);
        if should_coalesce {
            let did_execute = Arc::new(AtomicBool::new(false));
            let did_execute_inner = Arc::clone(&did_execute);
            let state_inner = Arc::clone(state);
            let key_for_init = cache_key.clone();
            let php_req_for_init = php_req.clone();

            let res = state
                .cache
                .try_get_with(key_for_init, async move {
                    did_execute_inner.store(true, Ordering::Relaxed);
                    let output = execute_pool_with_timeout(&state_inner, php_req_for_init).await?;

                    match output {
                        PhpExecutionOutput::Full(php_resp) => {
                            if let Some(ttl) = determine_cache_ttl(
                                &php_resp,
                                is_prefix_cacheable,
                                state_inner.config.cache_ttl_secs,
                            ) {
                                state_inner
                                    .has_cached_entries
                                    .store(true, Ordering::Relaxed);
                                Ok(Arc::new(build_cache_entry(php_resp, ttl)))
                            } else {
                                Err(SingleflightError::Uncacheable(php_resp))
                            }
                        }
                        PhpExecutionOutput::Stream(_) => Err(SingleflightError::Streamed),
                    }
                })
                .await;

            return match res {
                Ok(entry) => {
                    let status_label = if did_execute.load(Ordering::Relaxed) {
                        "MISS"
                    } else {
                        state.coalesced_hits.fetch_add(1, Ordering::Relaxed);
                        "COALESCED"
                    };
                    let encoding = negotiate_encoding(accept_encoding.as_ref());
                    build_cached_response(
                        state,
                        &entry,
                        encoding,
                        if_none_match.as_ref().and_then(|v| v.to_str().ok()),
                        status_label,
                    )
                }
                Err(arc_err) => match arc_err.as_ref() {
                    SingleflightError::Uncacheable(php_resp) => {
                        state.known_cacheable.invalidate(&cache_key).await;
                        if did_execute.load(Ordering::Relaxed) {
                            build_dynamic_response(
                                state,
                                php_resp.clone(),
                                accept_encoding.as_ref(),
                                Some("BYPASS"),
                            )
                            .await
                        } else {
                            execute_direct(state, php_req, accept_encoding.as_ref(), Some("BYPASS"))
                                .await
                        }
                    }
                    SingleflightError::Streamed => {
                        state.known_cacheable.invalidate(&cache_key).await;
                        execute_direct(state, php_req, accept_encoding.as_ref(), None).await
                    }
                    SingleflightError::TimedOut => Response::builder()
                        .status(StatusCode::GATEWAY_TIMEOUT)
                        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                        .body(RuntimeBody::full(Bytes::from_static(b"Gateway Timeout"))),
                    SingleflightError::WorkerFailed(msg) => {
                        error!(error = %msg, "PHP worker execution failed");
                        Response::builder()
                            .status(StatusCode::BAD_GATEWAY)
                            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                            .body(RuntimeBody::full(Bytes::from_static(
                                b"PHP runtime worker error",
                            )))
                    }
                },
            };
        }

        // 6a. Cacheable GET request (auto-discovers Cache-Control on first response)
        return match execute_pool_with_timeout(state, php_req).await {
            Ok(PhpExecutionOutput::Full(php_resp)) => {
                if let Some(ttl) =
                    determine_cache_ttl(&php_resp, false, state.config.cache_ttl_secs)
                {
                    let entry = Arc::new(build_cache_entry(php_resp, ttl));
                    state.has_cached_entries.store(true, Ordering::Relaxed);
                    state.known_cacheable.insert(cache_key.clone(), ()).await;
                    state.cache.insert(cache_key, Arc::clone(&entry)).await;
                    let encoding = negotiate_encoding(accept_encoding.as_ref());
                    return build_cached_response(
                        state,
                        &entry,
                        encoding,
                        if_none_match.as_ref().and_then(|v| v.to_str().ok()),
                        "MISS",
                    );
                }
                build_dynamic_response(state, php_resp, accept_encoding.as_ref(), None).await
            }
            Ok(PhpExecutionOutput::Stream(stream_resp)) => {
                state.streamed_responses.fetch_add(1, Ordering::Relaxed);
                build_stream_response(stream_resp)
            }
            Err(SingleflightError::TimedOut) => Response::builder()
                .status(StatusCode::GATEWAY_TIMEOUT)
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(RuntimeBody::full(Bytes::from_static(b"Gateway Timeout"))),
            Err(SingleflightError::WorkerFailed(msg)) => {
                error!(error = %msg, "PHP worker execution failed");
                Response::builder()
                    .status(StatusCode::BAD_GATEWAY)
                    .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                    .body(RuntimeBody::full(Bytes::from_static(
                        b"PHP runtime worker error",
                    )))
            }
            Err(_) => Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(RuntimeBody::full(Bytes::from_static(
                    b"PHP runtime worker error",
                ))),
        };
    }

    // 6b. Cacheable GET when cache is empty (zero key alloc / zero Moka lookup unless response opts in)
    if let Some((host_hdr, req_uri)) = lazy_cache_meta {
        return match execute_pool_with_timeout(state, php_req).await {
            Ok(PhpExecutionOutput::Full(php_resp)) => {
                if let Some(ttl) =
                    determine_cache_ttl(&php_resp, false, state.config.cache_ttl_secs)
                {
                    let uri_str = req_uri
                        .path_and_query()
                        .map(|pq| pq.as_str())
                        .unwrap_or_else(|| req_uri.path());
                    let key = build_cache_key(host_hdr.as_ref(), uri_str);
                    let entry = Arc::new(build_cache_entry(php_resp, ttl));
                    state.has_cached_entries.store(true, Ordering::Relaxed);
                    state.known_cacheable.insert(key.clone(), ()).await;
                    state.cache.insert(key, Arc::clone(&entry)).await;
                    let encoding = negotiate_encoding(accept_encoding.as_ref());
                    return build_cached_response(
                        state,
                        &entry,
                        encoding,
                        if_none_match.as_ref().and_then(|v| v.to_str().ok()),
                        "MISS",
                    );
                }
                build_dynamic_response(state, php_resp, accept_encoding.as_ref(), None).await
            }
            Ok(PhpExecutionOutput::Stream(stream_resp)) => {
                state.streamed_responses.fetch_add(1, Ordering::Relaxed);
                build_stream_response(stream_resp)
            }
            Err(SingleflightError::TimedOut) => Response::builder()
                .status(StatusCode::GATEWAY_TIMEOUT)
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(RuntimeBody::full(Bytes::from_static(b"Gateway Timeout"))),
            Err(SingleflightError::WorkerFailed(msg)) => {
                error!(error = %msg, "PHP worker execution failed");
                Response::builder()
                    .status(StatusCode::BAD_GATEWAY)
                    .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                    .body(RuntimeBody::full(Bytes::from_static(
                        b"PHP runtime worker error",
                    )))
            }
            Err(_) => Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(RuntimeBody::full(Bytes::from_static(
                    b"PHP runtime worker error",
                ))),
        };
    }

    // 6c. Non-cacheable dynamic PHP execution (POST/PUT/DELETE or authenticated/cookie GET)
    execute_direct(state, php_req, accept_encoding.as_ref(), None).await
}

async fn execute_pool_with_timeout(
    state: &ServerState,
    php_req: PhpRequest,
) -> std::result::Result<PhpExecutionOutput, SingleflightError> {
    let effective_timeout = resolve_effective_timeout(&state.config, &php_req.headers);
    let Some(timeout) = effective_timeout else {
        return state
            .pool
            .execute(php_req)
            .await
            .map_err(|e| SingleflightError::WorkerFailed(e.to_string()));
    };
    match tokio::time::timeout(timeout, state.pool.execute(php_req)).await {
        Ok(Ok(output)) => Ok(output),
        Ok(Err(e)) => Err(SingleflightError::WorkerFailed(e.to_string())),
        Err(_) => Err(SingleflightError::TimedOut),
    }
}

async fn execute_direct(
    state: &Arc<ServerState>,
    php_req: PhpRequest,
    accept_encoding: Option<&HeaderValue>,
    cache_status: Option<&'static str>,
) -> Result<Response<RuntimeBody>, http::Error> {
    match execute_pool_with_timeout(state, php_req).await {
        Ok(PhpExecutionOutput::Full(own_resp)) => {
            build_dynamic_response(state, own_resp, accept_encoding, cache_status).await
        }
        Ok(PhpExecutionOutput::Stream(stream_resp)) => {
            state.streamed_responses.fetch_add(1, Ordering::Relaxed);
            build_stream_response(stream_resp)
        }
        Err(SingleflightError::TimedOut) => Response::builder()
            .status(StatusCode::GATEWAY_TIMEOUT)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(RuntimeBody::full(Bytes::from_static(b"Gateway Timeout"))),
        Err(SingleflightError::WorkerFailed(msg)) => {
            error!(error = %msg, "PHP worker execution failed");
            Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(RuntimeBody::full(Bytes::from_static(
                    b"PHP runtime worker error",
                )))
        }
        Err(_) => Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(RuntimeBody::full(Bytes::from_static(
                b"PHP runtime worker error",
            ))),
    }
}

/// Only unauthenticated GET requests without cookies or Authorization are eligible for shared edge caching.
fn is_request_cacheable(method: &Method, headers: &HeaderMap) -> bool {
    if method != Method::GET {
        return false;
    }
    if headers.contains_key(header::AUTHORIZATION) || headers.contains_key(header::COOKIE) {
        return false;
    }
    true
}

/// Partition cache entries by lowercased Host + request URI to prevent cross-tenant poisoning.
fn build_cache_key(host: Option<&HeaderValue>, uri: &str) -> String {
    let raw_host = host
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or("");
    let mut key = String::with_capacity(raw_host.len() + 1 + uri.len());
    if !raw_host.bytes().any(|b| b.is_ascii_uppercase()) {
        key.push_str(raw_host);
    } else {
        for b in raw_host.bytes() {
            key.push(b.to_ascii_lowercase() as char);
        }
    }
    key.push('\0');
    key.push_str(uri);
    key
}

fn determine_cache_ttl(
    resp: &PhpResponse,
    is_prefix_cacheable: bool,
    default_ttl_secs: u64,
) -> Option<Duration> {
    if resp.status != 200 {
        return None;
    }

    // Never cache responses that set cookies or vary on unsupported headers (or `*`)
    if resp.headers.contains_key(header::SET_COOKIE) {
        return None;
    }
    for v in resp.headers.get_all(header::VARY) {
        let Ok(vary_str) = v.to_str() else {
            return None;
        };
        for field in vary_str.split(',') {
            let f = field.trim();
            if f.is_empty() {
                continue;
            }
            if f == "*" || !f.eq_ignore_ascii_case("accept-encoding") {
                return None;
            }
        }
    }

    let mut has_cc = false;
    let mut is_public = false;
    let mut s_maxage: Option<u64> = None;
    let mut max_age: Option<u64> = None;

    for v in resp.headers.get_all(header::CACHE_CONTROL) {
        has_cc = true;
        let Ok(cc) = v.to_str() else {
            return None;
        };
        for token in cc.split(',') {
            let t = token.trim();
            if t.eq_ignore_ascii_case("no-store")
                || t.eq_ignore_ascii_case("private")
                || starts_with_ignore_ascii_case(t, "private=")
                || t.eq_ignore_ascii_case("no-cache")
                || starts_with_ignore_ascii_case(t, "no-cache=")
            {
                return None;
            }
            if t.eq_ignore_ascii_case("public") {
                is_public = true;
            } else if starts_with_ignore_ascii_case(t, "s-maxage=") {
                if let Ok(secs) = t[9..].trim().trim_matches('"').parse::<u64>() {
                    s_maxage = Some(secs);
                }
            } else if starts_with_ignore_ascii_case(t, "max-age=") {
                if let Ok(secs) = t[8..].trim().trim_matches('"').parse::<u64>() {
                    max_age = Some(secs);
                }
            }
        }
    }

    if has_cc {
        if let Some(secs) = s_maxage {
            return (secs > 0).then(|| Duration::from_secs(secs));
        }
        if let Some(secs) = max_age {
            if secs == 0 {
                return None;
            }
            if is_public || is_prefix_cacheable {
                return Some(Duration::from_secs(secs));
            }
        }
    }

    if is_prefix_cacheable && default_ttl_secs > 0 {
        return Some(Duration::from_secs(default_ttl_secs));
    }

    None
}

fn build_cache_entry(response: PhpResponse, ttl: Duration) -> CachedEntry {
    let etag = response.headers.get(header::ETAG).cloned();
    let compressible = is_compressible(&response);
    let status = StatusCode::from_u16(response.status).unwrap_or(StatusCode::OK);
    let mut identity_headers = response.headers;
    if !identity_headers.contains_key(header::CONTENT_TYPE) {
        identity_headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
    }
    identity_headers.insert(X_OXIDE_CACHE_NAME, HeaderValue::from_static("HIT"));

    CachedEntry {
        status,
        identity_body: response.body,
        identity_headers,
        ttl,
        etag,
        compressible,
        zstd_variant: OnceLock::new(),
        gzip_variant: OnceLock::new(),
    }
}

fn build_cached_response(
    state: &ServerState,
    entry: &CachedEntry,
    encoding: ClientEncoding,
    if_none_match: Option<&str>,
    cache_status: &'static str,
) -> Result<Response<RuntimeBody>, http::Error> {
    if let (Some(inm), Some(etag)) = (if_none_match, entry.etag.as_ref()) {
        if let Ok(etag_str) = etag.to_str() {
            if etag_matches(inm, etag_str) {
                return Response::builder()
                    .status(StatusCode::NOT_MODIFIED)
                    .header(header::ETAG, etag.clone())
                    .header(X_OXIDE_CACHE_NAME, HeaderValue::from_static(cache_status))
                    .body(RuntimeBody::full(Bytes::new()));
            }
        }
    }

    let (body, mut headers) = match encoding {
        ClientEncoding::Zstd => match entry.zstd_variant() {
            Some((zb, hdrs)) => {
                state.compressed_responses.fetch_add(1, Ordering::Relaxed);
                (zb.clone(), hdrs.clone())
            }
            None => (entry.identity_body.clone(), entry.identity_headers.clone()),
        },
        ClientEncoding::Gzip => match entry.gzip_variant() {
            Some((gb, hdrs)) => {
                state.compressed_responses.fetch_add(1, Ordering::Relaxed);
                (gb.clone(), hdrs.clone())
            }
            None => (entry.identity_body.clone(), entry.identity_headers.clone()),
        },
        ClientEncoding::Identity => (entry.identity_body.clone(), entry.identity_headers.clone()),
    };

    if cache_status != "HIT" {
        headers.insert(X_OXIDE_CACHE_NAME, HeaderValue::from_static(cache_status));
    }
    let mut resp = Response::new(RuntimeBody::full(body));
    *resp.status_mut() = entry.status;
    *resp.headers_mut() = headers;
    Ok(resp)
}

async fn build_dynamic_response(
    state: &ServerState,
    php_resp: PhpResponse,
    accept_encoding: Option<&HeaderValue>,
    cache_status: Option<&'static str>,
) -> Result<Response<RuntimeBody>, http::Error> {
    let encoding = if is_compressible(&php_resp) {
        negotiate_encoding(accept_encoding)
    } else {
        ClientEncoding::Identity
    };
    let PhpResponse {
        status,
        headers,
        body: raw,
    } = php_resp;

    let (body, enc_header) = if encoding != ClientEncoding::Identity {
        let compressed = if raw.len() >= ASYNC_COMPRESS_THRESHOLD {
            let raw_clone = raw.clone();
            tokio::task::spawn_blocking(move || match encoding {
                ClientEncoding::Zstd => compress_zstd(&raw_clone).map(|b| (b, "zstd")),
                ClientEncoding::Gzip => compress_gzip(&raw_clone).map(|b| (b, "gzip")),
                ClientEncoding::Identity => None,
            })
            .await
            .ok()
            .flatten()
        } else {
            match encoding {
                ClientEncoding::Zstd => compress_zstd(&raw).map(|b| (b, "zstd")),
                ClientEncoding::Gzip => compress_gzip(&raw).map(|b| (b, "gzip")),
                ClientEncoding::Identity => None,
            }
        };

        match compressed {
            Some((encoded, enc_name)) => {
                state.compressed_responses.fetch_add(1, Ordering::Relaxed);
                (encoded, Some(enc_name))
            }
            None => (raw, None),
        }
    } else {
        (raw, None)
    };

    assemble_http_response_owned(
        status,
        headers,
        RuntimeBody::full(body),
        cache_status,
        enc_header,
    )
}

fn build_stream_response(
    stream_resp: PhpStreamResponse,
) -> Result<Response<RuntimeBody>, http::Error> {
    assemble_http_response_owned(
        stream_resp.status,
        stream_resp.headers,
        RuntimeBody::stream(stream_resp.chunks),
        None,
        None,
    )
}

fn assemble_http_response_owned(
    status_code: u16,
    mut headers: HeaderMap,
    body: RuntimeBody,
    cache_status: Option<&'static str>,
    content_encoding: Option<&'static str>,
) -> Result<Response<RuntimeBody>, http::Error> {
    let status = StatusCode::from_u16(status_code).unwrap_or(StatusCode::OK);

    if !headers.contains_key(header::CONTENT_TYPE) {
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
    }
    if let Some(enc) = content_encoding {
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static(enc));
        if !headers.contains_key(header::VARY) {
            headers.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
        }
    }
    if let Some(cs) = cache_status {
        headers.insert(X_OXIDE_CACHE_NAME, HeaderValue::from_static(cs));
    }

    let mut resp = Response::new(body);
    *resp.status_mut() = status;
    *resp.headers_mut() = headers;
    Ok(resp)
}

/// RFC 9110 Accept-Encoding negotiation with q-value support (rejects `q=0`), zero heap allocs.
fn negotiate_encoding(header: Option<&HeaderValue>) -> ClientEncoding {
    let Some(raw) = header.and_then(|v| v.to_str().ok()) else {
        return ClientEncoding::Identity;
    };

    let mut zstd_q: Option<f32> = None;
    let mut gzip_q: Option<f32> = None;

    for part in raw.split(',') {
        let mut segments = part.split(';');
        let coding = match segments.next() {
            Some(c) => c.trim(),
            None => continue,
        };
        let is_zstd = coding.eq_ignore_ascii_case("zstd");
        let is_gzip = !is_zstd && coding.eq_ignore_ascii_case("gzip");
        if !is_zstd && !is_gzip {
            continue;
        }

        let mut q: f32 = 1.0;
        for param in segments {
            let p = param.trim();
            if starts_with_ignore_ascii_case(p, "q=") {
                if let Ok(parsed) = p[2..].trim().parse::<f32>() {
                    if parsed.is_finite() {
                        q = parsed.clamp(0.0, 1.0);
                    }
                }
            }
        }

        if is_zstd {
            zstd_q = Some(q);
        } else {
            gzip_q = Some(q);
        }
    }

    let zq = zstd_q.unwrap_or(0.0);
    let gq = gzip_q.unwrap_or(0.0);

    if zq > 0.0 && zq >= gq {
        ClientEncoding::Zstd
    } else if gq > 0.0 {
        ClientEncoding::Gzip
    } else {
        ClientEncoding::Identity
    }
}

fn etag_matches(if_none_match: &str, current_etag: &str) -> bool {
    let target = current_etag.trim();
    for candidate in if_none_match.split(',') {
        let c = candidate.trim();
        if c == "*" || c == target {
            return true;
        }
        // Weak comparison per RFC 9110 §8.8.3.2
        let c_opaque = c.strip_prefix("W/").unwrap_or(c);
        let t_opaque = target.strip_prefix("W/").unwrap_or(target);
        if c_opaque == t_opaque {
            return true;
        }
    }
    false
}

#[inline]
fn is_compressible_mime(ct: &str) -> bool {
    starts_with_ignore_ascii_case(ct, "application/json")
        || starts_with_ignore_ascii_case(ct, "text/")
        || starts_with_ignore_ascii_case(ct, "application/javascript")
        || starts_with_ignore_ascii_case(ct, "application/xml")
        || starts_with_ignore_ascii_case(ct, "image/svg+xml")
}

fn is_compressible(resp: &PhpResponse) -> bool {
    if resp.body.len() < COMPRESS_MIN_BYTES {
        return false;
    }
    if resp.headers.contains_key(header::CONTENT_ENCODING) {
        return false;
    }
    match resp
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    {
        Some(ct) => is_compressible_mime(ct),
        None => true,
    }
}

fn compress_zstd(data: &[u8]) -> Option<Bytes> {
    ZSTD_COMPRESSOR_FAST.with(|cell| {
        let mut opt = cell.borrow_mut();
        let compressor = match opt.as_mut() {
            Some(c) => c,
            None => {
                // Negative level -1 uses zstd's fast dynamic mode (~1.5-2x faster than level 1)
                let c = zstd::bulk::Compressor::new(-1).ok()?;
                opt.insert(c)
            }
        };
        let encoded = compressor.compress(data).ok()?;
        if encoded.len() < data.len() {
            Some(Bytes::from(encoded))
        } else {
            None
        }
    })
}

fn compress_zstd_cached(data: &[u8]) -> Option<Bytes> {
    ZSTD_COMPRESSOR_CACHED.with(|cell| {
        let mut opt = cell.borrow_mut();
        let compressor = match opt.as_mut() {
            Some(c) => c,
            None => {
                // Static/cached entries are compressed once and served many times: favor ratio
                let c = zstd::bulk::Compressor::new(1).ok()?;
                opt.insert(c)
            }
        };
        let encoded = compressor.compress(data).ok()?;
        if encoded.len() < data.len() {
            Some(Bytes::from(encoded))
        } else {
            None
        }
    })
}

fn compress_gzip(data: &[u8]) -> Option<Bytes> {
    DEFLATE_COMPRESSOR.with(|cell| {
        let mut opt = cell.borrow_mut();
        let comp = match opt.as_mut() {
            Some(c) => {
                c.reset();
                c
            }
            // Single-pass gzip via zlib-rs (SIMD deflate + fused hardware CRC32)
            None => opt.insert(Compress::new_gzip(Compression::fast(), 15)),
        };

        let mut out = Vec::with_capacity((data.len() / 2).max(64) + 24);
        let mut in_pos = 0usize;
        while in_pos < data.len() {
            if out.len() == out.capacity() {
                out.reserve(out.capacity().max(4096));
            }
            let before_in = comp.total_in();
            let status = comp
                .compress_vec(&data[in_pos..], &mut out, FlushCompress::None)
                .ok()?;
            in_pos += (comp.total_in() - before_in) as usize;
            if status == Status::StreamEnd {
                break;
            }
        }
        loop {
            if out.len() == out.capacity() {
                out.reserve(1024);
            }
            let status = comp
                .compress_vec(&[], &mut out, FlushCompress::Finish)
                .ok()?;
            if status == Status::StreamEnd {
                break;
            }
        }

        if out.len() < data.len() {
            Some(Bytes::from(out))
        } else {
            None
        }
    })
}

enum StaticLookup {
    NotModified {
        etag: String,
    },
    Head {
        content_type: &'static str,
        file_len: u64,
        etag: Option<String>,
    },
    Inline {
        bytes: Bytes,
        content_type: &'static str,
        etag: Option<String>,
    },
    Stream {
        canonical: PathBuf,
        content_type: &'static str,
        file_len: u64,
        etag: Option<String>,
    },
}

#[inline]
fn is_blocked_php_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| {
            ext.eq_ignore_ascii_case("php")
                || ext.eq_ignore_ascii_case("phtml")
                || ext.eq_ignore_ascii_case("phar")
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ByteRange {
    None,
    Satisfiable { start: u64, end: u64 },
    Unsatisfiable,
}

/// Parse a single RFC 9110 `Range: bytes=...` header. Multi-range headers fall back to full 200 OK.
fn parse_single_byte_range(raw: &str, total_len: u64) -> ByteRange {
    let trimmed = raw.trim();
    if !starts_with_ignore_ascii_case(trimmed, "bytes=") {
        return ByteRange::None;
    }
    let spec = trimmed[6..].trim();
    if spec.is_empty() || spec.contains(',') {
        return ByteRange::None;
    }
    let Some((start_s, end_s)) = spec.split_once('-') else {
        return ByteRange::None;
    };
    let start_s = start_s.trim();
    let end_s = end_s.trim();

    if total_len == 0 {
        return ByteRange::Unsatisfiable;
    }

    if start_s.is_empty() {
        // Suffix range: bytes=-N
        let Ok(suffix) = end_s.parse::<u64>() else {
            return ByteRange::None;
        };
        if suffix == 0 {
            return ByteRange::Unsatisfiable;
        }
        let start = total_len.saturating_sub(suffix);
        return ByteRange::Satisfiable {
            start,
            end: total_len - 1,
        };
    }

    let Ok(start) = start_s.parse::<u64>() else {
        return ByteRange::None;
    };
    if start >= total_len {
        return ByteRange::Unsatisfiable;
    }

    if end_s.is_empty() {
        return ByteRange::Satisfiable {
            start,
            end: total_len - 1,
        };
    }

    let Ok(end_raw) = end_s.parse::<u64>() else {
        return ByteRange::None;
    };
    if end_raw < start {
        return ByteRange::Unsatisfiable;
    }
    ByteRange::Satisfiable {
        start,
        end: end_raw.min(total_len - 1),
    }
}

fn build_range_unsatisfiable(total_len: u64) -> Option<Response<RuntimeBody>> {
    let mut resp = Response::new(RuntimeBody::full(Bytes::new()));
    *resp.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
    let h = resp.headers_mut();
    if let Ok(cr) = HeaderValue::from_str(&format!("bytes */{total_len}")) {
        h.insert(header::CONTENT_RANGE, cr);
    }
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    Some(resp)
}

fn build_static_cached_response(
    state: &ServerState,
    entry: &StaticCachedFile,
    head_only: bool,
    encoding: ClientEncoding,
    if_none_match: Option<&str>,
    range_hdr: Option<&str>,
) -> Option<Response<RuntimeBody>> {
    build_static_entry_response(
        Some(state),
        entry,
        head_only,
        encoding,
        if_none_match,
        range_hdr,
    )
}

fn build_static_entry_response(
    state: Option<&ServerState>,
    entry: &StaticCachedFile,
    head_only: bool,
    encoding: ClientEncoding,
    if_none_match: Option<&str>,
    range_hdr: Option<&str>,
) -> Option<Response<RuntimeBody>> {
    if let (Some(inm), Some(etag)) = (if_none_match, entry.etag.as_ref()) {
        if let Ok(etag_str) = etag.to_str() {
            if etag_matches(inm, etag_str) {
                let mut resp = Response::new(RuntimeBody::full(Bytes::new()));
                *resp.status_mut() = StatusCode::NOT_MODIFIED;
                let h = resp.headers_mut();
                h.insert(header::ETAG, etag.clone());
                h.insert(
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("public, max-age=3600"),
                );
                return Some(resp);
            }
        }
    }

    if !head_only {
        if let Some(raw_range) = range_hdr {
            let total_len = entry.bytes.len() as u64;
            match parse_single_byte_range(raw_range, total_len) {
                ByteRange::Unsatisfiable => return build_range_unsatisfiable(total_len),
                ByteRange::Satisfiable { start, end } => {
                    let s = start as usize;
                    let e = (end as usize) + 1;
                    let slice = entry.bytes.slice(s..e);
                    let mut resp = Response::new(RuntimeBody::full(slice));
                    *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
                    let h = resp.headers_mut();
                    h.reserve(6);
                    h.insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static(entry.content_type),
                    );
                    h.insert(header::CONTENT_LENGTH, content_length_header(e - s));
                    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
                    if let Ok(cr) =
                        HeaderValue::from_str(&format!("bytes {start}-{end}/{total_len}"))
                    {
                        h.insert(header::CONTENT_RANGE, cr);
                    }
                    h.insert(
                        header::CACHE_CONTROL,
                        HeaderValue::from_static("public, max-age=3600"),
                    );
                    if let Some(etag) = entry.etag.as_ref() {
                        h.insert(header::ETAG, etag.clone());
                    }
                    return Some(resp);
                }
                ByteRange::None => {}
            }
        }
    }

    let (body, enc_header, wire_len) = if head_only {
        (Bytes::new(), None, entry.content_len.clone())
    } else {
        match encoding {
            ClientEncoding::Zstd => match entry.zstd_body() {
                Some((zb, len)) => {
                    if let Some(st) = state {
                        st.compressed_responses.fetch_add(1, Ordering::Relaxed);
                    }
                    (zb.clone(), Some("zstd"), len.clone())
                }
                None => (entry.bytes.clone(), None, entry.content_len.clone()),
            },
            ClientEncoding::Gzip => match entry.gzip_body() {
                Some((gb, len)) => {
                    if let Some(st) = state {
                        st.compressed_responses.fetch_add(1, Ordering::Relaxed);
                    }
                    (gb.clone(), Some("gzip"), len.clone())
                }
                None => (entry.bytes.clone(), None, entry.content_len.clone()),
            },
            ClientEncoding::Identity => (entry.bytes.clone(), None, entry.content_len.clone()),
        }
    };

    let mut resp = Response::new(RuntimeBody::full(body));
    let h = resp.headers_mut();
    h.reserve(7);
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(entry.content_type),
    );
    h.insert(header::CONTENT_LENGTH, wire_len);
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    h.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=3600"),
    );

    if let Some(enc) = enc_header {
        h.insert(header::CONTENT_ENCODING, HeaderValue::from_static(enc));
        h.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    }
    if let Some(etag) = entry.etag.as_ref() {
        h.insert(header::ETAG, etag.clone());
    }

    Some(resp)
}

#[cfg(test)]
async fn try_serve_static(
    canonical_public_dir: &Path,
    req_path: &str,
    head_only: bool,
    if_none_match: Option<&str>,
) -> Option<Response<RuntimeBody>> {
    try_serve_static_cached(
        None,
        canonical_public_dir,
        req_path,
        head_only,
        ClientEncoding::Identity,
        if_none_match,
        None,
    )
    .await
}

async fn try_serve_static_cached(
    state: Option<&ServerState>,
    canonical_public_dir: &Path,
    req_path: &str,
    head_only: bool,
    encoding: ClientEncoding,
    if_none_match: Option<&str>,
    range_hdr: Option<&str>,
) -> Option<Response<RuntimeBody>> {
    let rel = req_path.trim_start_matches('/');
    if rel.is_empty() {
        return None;
    }

    let mut candidate = canonical_public_dir.to_path_buf();
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(part) => {
                let name = part.to_str()?;
                // Block dotfiles (.env, .git, .htaccess, etc.) except RFC 8615 .well-known
                if name.starts_with('.') && name != ".well-known" {
                    return None;
                }
                candidate.push(part);
            }
            _ => return None,
        }
    }

    if is_blocked_php_extension(&candidate) {
        return None;
    }

    // Batch canonicalize + metadata + small-file read into ONE blocking threadpool hop
    let pub_dir_owned = canonical_public_dir.to_path_buf();
    let inm_owned = if_none_match.map(str::to_owned);
    let lookup = tokio::task::spawn_blocking(move || -> Option<StaticLookup> {
        let canonical = std::fs::canonicalize(&candidate).ok()?;
        if !canonical.starts_with(&pub_dir_owned) || is_blocked_php_extension(&canonical) {
            return None;
        }
        let meta = std::fs::metadata(&canonical).ok()?;
        if !meta.is_file() {
            return None;
        }
        let file_len = meta.len();
        let etag = meta
            .modified()
            .ok()
            .and_then(|m| m.duration_since(UNIX_EPOCH).ok())
            .map(|d| format!("W/\"{file_len}-{}-{}\"", d.as_secs(), d.subsec_nanos()));

        if let (Some(inm), Some(etag_val)) = (inm_owned.as_deref(), etag.as_deref()) {
            if etag_matches(inm, etag_val) {
                return Some(StaticLookup::NotModified {
                    etag: etag_val.to_string(),
                });
            }
        }

        let content_type = guess_mime(&canonical);
        if head_only {
            return Some(StaticLookup::Head {
                content_type,
                file_len,
                etag,
            });
        }
        if file_len <= STATIC_INLINE_MAX_BYTES {
            let bytes = Bytes::from(std::fs::read(&canonical).ok()?);
            return Some(StaticLookup::Inline {
                bytes,
                content_type,
                etag,
            });
        }
        Some(StaticLookup::Stream {
            canonical,
            content_type,
            file_len,
            etag,
        })
    })
    .await
    .ok()??;

    let (body, content_type, file_len, etag_str) = match lookup {
        StaticLookup::NotModified { etag } => {
            return Response::builder()
                .status(StatusCode::NOT_MODIFIED)
                .header(header::ETAG, etag)
                .header(header::CACHE_CONTROL, "public, max-age=3600")
                .body(RuntimeBody::full(Bytes::new()))
                .ok();
        }
        StaticLookup::Head {
            content_type,
            file_len,
            etag,
        } => (
            RuntimeBody::full(Bytes::new()),
            content_type,
            file_len,
            etag,
        ),
        StaticLookup::Inline {
            bytes,
            content_type,
            etag,
        } => {
            let compressible =
                bytes.len() >= COMPRESS_MIN_BYTES && is_compressible_mime(content_type);
            let content_len = content_length_header(bytes.len());
            let etag_hv = etag.as_deref().and_then(|s| HeaderValue::from_str(s).ok());
            let entry = Arc::new(StaticCachedFile {
                bytes,
                content_len,
                content_type,
                etag: etag_hv,
                compressible,
                zstd_body: OnceLock::new(),
                gzip_body: OnceLock::new(),
            });
            if let Some(st) = state {
                st.static_cache
                    .insert(req_path.to_string(), Arc::clone(&entry))
                    .await;
            }
            return build_static_entry_response(state, &entry, false, encoding, None, range_hdr);
        }
        StaticLookup::Stream {
            canonical,
            content_type,
            file_len,
            etag,
        } => {
            let (status, start_offset, bytes_to_send, content_range) = match range_hdr
                .map(|r| parse_single_byte_range(r, file_len))
                .unwrap_or(ByteRange::None)
            {
                ByteRange::Unsatisfiable => return build_range_unsatisfiable(file_len),
                ByteRange::Satisfiable { start, end } => (
                    StatusCode::PARTIAL_CONTENT,
                    start,
                    end - start + 1,
                    Some(format!("bytes {start}-{end}/{file_len}")),
                ),
                ByteRange::None => (StatusCode::OK, 0, file_len, None),
            };

            let mut file = tokio::fs::File::open(&canonical).await.ok()?;
            if start_offset > 0 {
                file.seek(SeekFrom::Start(start_offset)).await.ok()?;
            }
            let (tx, rx) = mpsc::channel::<Bytes>(8);
            tokio::spawn(async move {
                let mut remaining = bytes_to_send;
                let mut buf = vec![0u8; STATIC_STREAM_CHUNK_BYTES];
                while remaining > 0 {
                    let max_read = (remaining as usize).min(buf.len());
                    match file.read(&mut buf[..max_read]).await {
                        Ok(0) => break,
                        Ok(n) => {
                            remaining = remaining.saturating_sub(n as u64);
                            if tx.send(Bytes::copy_from_slice(&buf[..n])).await.is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            warn!(error = %e, "Error streaming static file");
                            break;
                        }
                    }
                }
            });

            let mut builder = Response::builder()
                .status(status)
                .header(header::CONTENT_TYPE, content_type)
                .header(header::CONTENT_LENGTH, bytes_to_send.to_string())
                .header(header::ACCEPT_RANGES, "bytes")
                .header(header::CACHE_CONTROL, "public, max-age=3600");
            if let Some(cr) = content_range {
                builder = builder.header(header::CONTENT_RANGE, cr);
            }
            if let Some(et) = etag {
                builder = builder.header(header::ETAG, et);
            }
            return builder.body(RuntimeBody::stream(rx)).ok();
        }
    };

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CONTENT_LENGTH, file_len.to_string())
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CACHE_CONTROL, "public, max-age=3600");

    if let Some(etag) = etag_str {
        builder = builder.header(header::ETAG, etag);
    }

    builder.body(body).ok()
}

fn guess_mime(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()).unwrap_or("") {
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" => "application/javascript; charset=utf-8",
        "json" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "ico" => "image/x-icon",
        "txt" => "text/plain; charset=utf-8",
        "html" => "text/html; charset=utf-8",
        "woff2" => "font/woff2",
        _ => "application/octet-stream",
    }
}

/// Built-in high-concurrency mock upstream HTTP server for I/O latency benchmarking
/// (simulates a 20ms downstream microservice or RDS query with 50k+ concurrent capacity).
pub async fn serve_mock_upstream(listen_addr: SocketAddr, delay_ms: u64) -> Result<()> {
    let listener = TcpListener::bind(listen_addr).await?;
    let local_addr = listener.local_addr()?;
    info!(listen = %local_addr, delay_ms, "Mock upstream I/O server listening");

    let builder = Arc::new(AutoBuilder::new(TokioExecutor::new()));
    let shutdown_signal = ShutdownSignal::install()?.wait();
    tokio::pin!(shutdown_signal);

    static PAYLOAD: &[u8] =
        br#"{"user":{"id":42,"name":"Alice","plan":"enterprise","region":"us-east-1"}}"#;

    loop {
        tokio::select! {
            _ = &mut shutdown_signal => break,
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(_) => continue,
                };
                let _ = stream.set_nodelay(true);
                let io = TokioIo::new(stream);
                let builder_clone = Arc::clone(&builder);

                tokio::spawn(async move {
                    let svc = service_fn(move |_req: Request<Incoming>| async move {
                        if delay_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                        }
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(RuntimeBody::full(Bytes::from_static(PAYLOAD)))
                    });
                    let _ = builder_clone.serve_connection(io, svc).await;
                });
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn make_resp(status: u16, headers: Vec<(&'static str, &'static str)>) -> PhpResponse {
        let mut map = HeaderMap::new();
        for (k, v) in headers {
            map.append(HeaderName::from_static(k), HeaderValue::from_static(v));
        }
        PhpResponse {
            status,
            headers: map,
            body: Bytes::from_static(b"hello world"),
        }
    }

    #[test]
    fn test_request_cacheability_bypasses_auth_and_cookies() {
        let empty = HeaderMap::new();
        assert!(is_request_cacheable(&Method::GET, &empty));
        assert!(!is_request_cacheable(&Method::POST, &empty));

        let mut with_auth = HeaderMap::new();
        with_auth.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer abc"),
        );
        assert!(!is_request_cacheable(&Method::GET, &with_auth));

        let mut with_cookie = HeaderMap::new();
        with_cookie.insert(header::COOKIE, HeaderValue::from_static("session=123"));
        assert!(!is_request_cacheable(&Method::GET, &with_cookie));
    }

    #[test]
    fn test_cache_key_partitions_by_host() {
        let h1 = HeaderValue::from_static("TenantA.Example.COM");
        let h2 = HeaderValue::from_static("tenantb.example.com");
        assert_ne!(
            build_cache_key(Some(&h1), "/api/items"),
            build_cache_key(Some(&h2), "/api/items")
        );
        assert_eq!(
            build_cache_key(Some(&h1), "/api/items"),
            build_cache_key(
                Some(&HeaderValue::from_static("tenanta.example.com")),
                "/api/items"
            )
        );
    }

    #[test]
    fn test_determine_cache_ttl_safety_rules() {
        // Set-Cookie must NEVER be cached even with public + prefix
        let set_cookie = make_resp(
            200,
            vec![
                ("cache-control", "public, max-age=60"),
                ("set-cookie", "laravel_session=secret; HttpOnly"),
            ],
        );
        assert_eq!(determine_cache_ttl(&set_cookie, true, 30), None);

        // Vary: * or non-Accept-Encoding Vary must NEVER be cached
        let vary_star = make_resp(
            200,
            vec![("cache-control", "public, max-age=60"), ("vary", "*")],
        );
        assert_eq!(determine_cache_ttl(&vary_star, true, 30), None);

        let vary_origin = make_resp(
            200,
            vec![
                ("cache-control", "public, max-age=60"),
                ("vary", "Accept-Encoding, Origin"),
            ],
        );
        assert_eq!(determine_cache_ttl(&vary_origin, true, 30), None);

        // Vary: Accept-Encoding IS safe to cache
        let vary_ae = make_resp(
            200,
            vec![
                ("cache-control", "public, max-age=60"),
                ("vary", "Accept-Encoding"),
            ],
        );
        assert_eq!(
            determine_cache_ttl(&vary_ae, false, 30),
            Some(Duration::from_secs(60))
        );

        // private / no-store / no-cache / max-age=0 / s-maxage=0 must NOT be cached
        for cc in [
            "private, max-age=60",
            "no-store",
            "no-cache, public, max-age=60",
            "public, max-age=0",
            "public, s-maxage=0, max-age=60",
        ] {
            let r = make_resp(200, vec![("cache-control", cc)]);
            assert_eq!(determine_cache_ttl(&r, true, 30), None, "cc={cc}");
        }

        // s-maxage takes precedence over max-age
        let smax = make_resp(
            200,
            vec![("cache-control", "public, max-age=10, s-maxage=45")],
        );
        assert_eq!(
            determine_cache_ttl(&smax, false, 30),
            Some(Duration::from_secs(45))
        );
    }

    #[test]
    fn test_negotiate_encoding_respects_q_values() {
        assert_eq!(
            negotiate_encoding(Some(&HeaderValue::from_static("gzip, zstd"))),
            ClientEncoding::Zstd
        );
        assert_eq!(
            negotiate_encoding(Some(&HeaderValue::from_static("zstd;q=0, gzip;q=0.8"))),
            ClientEncoding::Gzip
        );
        assert_eq!(
            negotiate_encoding(Some(&HeaderValue::from_static("zstd;q=0.5, gzip;q=1.0"))),
            ClientEncoding::Gzip
        );
        assert_eq!(
            negotiate_encoding(Some(&HeaderValue::from_static("zstd;q=0, gzip;q=0.0"))),
            ClientEncoding::Identity
        );
    }

    #[tokio::test]
    async fn test_static_serving_blocks_dotfiles_php_and_symlink_escapes() {
        let base =
            std::env::temp_dir().join(format!("runtime_http_static_test_{}", std::process::id()));
        let public = base.join("public");
        let outside = base.join("secret.txt");
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(public.join(".well-known")).unwrap();
        fs::write(&outside, b"TOP_SECRET").unwrap();
        fs::write(public.join(".env"), b"APP_KEY=secret").unwrap();
        fs::write(public.join("index.php"), b"<?php echo 1;").unwrap();
        fs::write(public.join("hello.txt"), b"hello").unwrap();
        fs::write(public.join(".well-known/acme"), b"ok").unwrap();

        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside, public.join("escape.txt")).unwrap();

        let canon_pub = tokio::fs::canonicalize(&public).await.unwrap();

        // Blocked cases
        assert!(try_serve_static(&canon_pub, "/.env", false, None)
            .await
            .is_none());
        assert!(try_serve_static(&canon_pub, "/index.php", false, None)
            .await
            .is_none());
        assert!(try_serve_static(&canon_pub, "/../secret.txt", false, None)
            .await
            .is_none());
        #[cfg(unix)]
        assert!(try_serve_static(&canon_pub, "/escape.txt", false, None)
            .await
            .is_none());

        // Allowed cases + ETag 304
        let ok = try_serve_static(&canon_pub, "/hello.txt", false, None)
            .await
            .unwrap();
        assert_eq!(ok.status(), StatusCode::OK);
        let etag = ok
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let not_mod = try_serve_static(&canon_pub, "/hello.txt", false, Some(&etag))
            .await
            .unwrap();
        assert_eq!(not_mod.status(), StatusCode::NOT_MODIFIED);

        let well_known = try_serve_static(&canon_pub, "/.well-known/acme", false, None)
            .await
            .unwrap();
        assert_eq!(well_known.status(), StatusCode::OK);

        // Large file (> 256 KiB) streams cleanly
        let big_bytes = vec![b'A'; (STATIC_INLINE_MAX_BYTES as usize) + 4096];
        fs::write(public.join("big.txt"), &big_bytes).unwrap();
        let big_resp = try_serve_static(&canon_pub, "/big.txt", false, None)
            .await
            .unwrap();
        assert_eq!(big_resp.status(), StatusCode::OK);
        assert_eq!(
            big_resp.headers().get(header::CONTENT_LENGTH).unwrap(),
            &big_bytes.len().to_string()
        );
        let collected = big_resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(collected.len(), big_bytes.len());

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn test_in_flight_guard_decrements_on_drop() {
        let counter = AtomicUsize::new(0);
        {
            let _g1 = InFlightGuard::enter(&counter);
            let _g2 = InFlightGuard::enter(&counter);
            assert_eq!(counter.load(Ordering::Relaxed), 2);
            drop(_g1);
            assert_eq!(counter.load(Ordering::Relaxed), 1);
        }
        assert_eq!(counter.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_latency_histogram_buckets_are_cumulative() {
        let h = RequestLatencyHistogram::new();
        h.observe(Duration::from_micros(500)); // <= 0.001s (idx 0)
        h.observe(Duration::from_millis(8)); // <= 0.01s (idx 2)
        h.observe(Duration::from_millis(300)); // <= 0.5s (idx 7)
        h.observe(Duration::from_secs(15)); // > 10s (+Inf only)

        let (buckets, total, sum_secs) = h.snapshot();
        assert_eq!(total, 4);
        assert_eq!(buckets[0], 1);
        assert_eq!(buckets[1], 1);
        assert_eq!(buckets[2], 2);
        assert_eq!(buckets[7], 3);
        assert_eq!(buckets[11], 3);
        assert!(sum_secs > 15.3 && sum_secs < 15.4);
    }

    #[test]
    fn test_request_id_validation() {
        assert!(is_valid_request_id("req-abc-123_XYZ.9"));
        assert!(!is_valid_request_id(""));
        assert!(!is_valid_request_id("bad\r\nid"));
        assert!(!is_valid_request_id("has space"));
        assert!(!is_valid_request_id(&"a".repeat(129)));
    }

    #[test]
    fn test_format_request_id_and_healthz_lengths() {
        let id = format_request_id(0xdead_beef, 42);
        assert_eq!(id.to_str().unwrap(), "deadbeef-00000000002a");
        assert_eq!(
            HEALTHZ_OK_LEN.to_str().unwrap(),
            HEALTHZ_OK_BODY.len().to_string()
        );
        assert_eq!(
            HEALTHZ_DRAINING_LEN.to_str().unwrap(),
            HEALTHZ_DRAINING_BODY.len().to_string()
        );
        assert_eq!(
            HEALTHZ_UNHEALTHY_LEN.to_str().unwrap(),
            HEALTHZ_UNHEALTHY_BODY.len().to_string()
        );
    }

    #[tokio::test]
    async fn test_public_dir_index_fast_rejects_dynamic_routes() {
        let base = std::env::temp_dir().join(format!(
            "runtime_http_dir_index_test_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(base.join("assets")).unwrap();
        fs::create_dir_all(base.join(".well-known")).unwrap();
        fs::write(base.join("favicon.ico"), b"ico").unwrap();
        fs::write(base.join(".env"), b"SECRET=1").unwrap();

        let idx = PublicDirIndex::new(tokio::fs::canonicalize(&base).await.unwrap());
        assert!(idx.might_contain("/favicon.ico"));
        assert!(idx.might_contain("/assets/app.js"));
        assert!(idx.might_contain("/.well-known/acme-challenge/abc"));
        assert!(!idx.might_contain("/api/v1/users/123"));
        assert!(!idx.might_contain("/.env"));
        assert!(!idx.might_contain("/"));

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn test_static_serving_compresses_compressible_assets() {
        let base = std::env::temp_dir().join(format!(
            "runtime_http_static_compress_test_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let css = "body { color: #111; background: #fff; }\n".repeat(40);
        fs::write(base.join("app.css"), &css).unwrap();

        let canon = tokio::fs::canonicalize(&base).await.unwrap();
        let zstd_resp = try_serve_static_cached(
            None,
            &canon,
            "/app.css",
            false,
            ClientEncoding::Zstd,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(zstd_resp.status(), StatusCode::OK);
        assert_eq!(
            zstd_resp.headers().get(header::CONTENT_ENCODING).unwrap(),
            "zstd"
        );
        assert_eq!(
            zstd_resp.headers().get(header::VARY).unwrap(),
            "Accept-Encoding"
        );
        let zstd_bytes = zstd_resp.into_body().collect().await.unwrap().to_bytes();
        assert!(zstd_bytes.len() < css.len());

        let gzip_resp = try_serve_static_cached(
            None,
            &canon,
            "/app.css",
            false,
            ClientEncoding::Gzip,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            gzip_resp.headers().get(header::CONTENT_ENCODING).unwrap(),
            "gzip"
        );
        let gzip_bytes = gzip_resp.into_body().collect().await.unwrap().to_bytes();
        let mut decoded = String::new();
        std::io::Read::read_to_string(
            &mut flate2::read::GzDecoder::new(gzip_bytes.as_ref()),
            &mut decoded,
        )
        .unwrap();
        assert_eq!(decoded, css);

        // Verify thread-local deflate compressor resets cleanly across back-to-back calls
        let second_payload = "second payload repeated many times! ".repeat(50);
        let second_gz = compress_gzip(second_payload.as_bytes()).unwrap();
        let mut second_decoded = String::new();
        std::io::Read::read_to_string(
            &mut flate2::read::GzDecoder::new(second_gz.as_ref()),
            &mut second_decoded,
        )
        .unwrap();
        assert_eq!(second_decoded, second_payload);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn test_trusted_proxies_and_anti_spoofing() {
        let tp = TrustedProxies::parse(&["private".to_string()]).unwrap();
        let peer_proxy: IpAddr = "10.0.1.5".parse().unwrap();
        let peer_proxy_str: Arc<str> = Arc::from("10.0.1.5");
        let peer_public: IpAddr = "198.51.100.9".parse().unwrap();
        let peer_public_str: Arc<str> = Arc::from("198.51.100.9");

        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            X_FORWARDED_FOR_NAME,
            HeaderValue::from_static("1.2.3.4, 203.0.113.42, 10.0.0.99"),
        );

        // From trusted proxy: skips trusted 10.0.0.99, returns rightmost untrusted 203.0.113.42 (ignores spoofed 1.2.3.4)
        assert_eq!(
            &*tp.resolve_client_ip(peer_proxy, &peer_proxy_str, &hdrs),
            "203.0.113.42"
        );
        // From untrusted public peer: ignores X-Forwarded-For completely
        assert_eq!(
            &*tp.resolve_client_ip(peer_public, &peer_public_str, &hdrs),
            "198.51.100.9"
        );
    }

    #[tokio::test]
    async fn test_static_byte_ranges_inline_and_streamed() {
        assert_eq!(
            parse_single_byte_range("bytes=0-9", 100),
            ByteRange::Satisfiable { start: 0, end: 9 }
        );
        assert_eq!(
            parse_single_byte_range("bytes=90-", 100),
            ByteRange::Satisfiable { start: 90, end: 99 }
        );
        assert_eq!(
            parse_single_byte_range("bytes=-10", 100),
            ByteRange::Satisfiable { start: 90, end: 99 }
        );
        assert_eq!(
            parse_single_byte_range("bytes=200-300", 100),
            ByteRange::Unsatisfiable
        );

        let base =
            std::env::temp_dir().join(format!("runtime_http_range_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        fs::write(base.join("small.txt"), b"0123456789ABCDEF").unwrap();
        let big: Vec<u8> = (0..((STATIC_INLINE_MAX_BYTES as usize) + 2048))
            .map(|i| b'A' + (i % 26) as u8)
            .collect();
        fs::write(base.join("big.bin"), &big).unwrap();

        let canon = tokio::fs::canonicalize(&base).await.unwrap();

        // Inline 206 Partial Content
        let r1 = try_serve_static_cached(
            None,
            &canon,
            "/small.txt",
            false,
            ClientEncoding::Identity,
            None,
            Some("bytes=4-9"),
        )
        .await
        .unwrap();
        assert_eq!(r1.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            r1.headers().get(header::CONTENT_RANGE).unwrap(),
            "bytes 4-9/16"
        );
        let b1 = r1.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&b1[..], b"456789");

        // Inline 416 Range Not Satisfiable
        let r416 = try_serve_static_cached(
            None,
            &canon,
            "/small.txt",
            false,
            ClientEncoding::Identity,
            None,
            Some("bytes=99-120"),
        )
        .await
        .unwrap();
        assert_eq!(r416.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(
            r416.headers().get(header::CONTENT_RANGE).unwrap(),
            "bytes */16"
        );

        // Streamed (> 256 KiB) 206 Partial Content with seek + exact byte count
        let r_big = try_serve_static_cached(
            None,
            &canon,
            "/big.bin",
            false,
            ClientEncoding::Identity,
            None,
            Some("bytes=1000-1099"),
        )
        .await
        .unwrap();
        assert_eq!(r_big.status(), StatusCode::PARTIAL_CONTENT);
        let b_big = r_big.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&b_big[..], &big[1000..1100]);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn test_cached_entry_variants_and_fast_compression() {
        let payload = "{\"message\":\"hello oxidephp cache compression test\"}".repeat(20);
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        let entry = build_cache_entry(
            PhpResponse {
                status: 200,
                headers,
                body: Bytes::from(payload.clone()),
            },
            Duration::from_secs(30),
        );
        assert_eq!(
            entry.identity_headers.get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );

        let (zstd_bytes, zstd_hdrs) = entry.zstd_variant().expect("zstd variant");
        assert!(zstd_bytes.len() < payload.len());
        assert_eq!(zstd_hdrs.get(header::CONTENT_ENCODING).unwrap(), "zstd");
        assert_eq!(zstd_hdrs.get(header::VARY).unwrap(), "Accept-Encoding");

        let (gzip_bytes, gzip_hdrs) = entry.gzip_variant().expect("gzip variant");
        assert!(gzip_bytes.len() < payload.len());
        assert_eq!(gzip_hdrs.get(header::CONTENT_ENCODING).unwrap(), "gzip");
        assert_eq!(gzip_hdrs.get(header::VARY).unwrap(), "Accept-Encoding");

        let mut decoded = String::new();
        std::io::Read::read_to_string(
            &mut flate2::read::GzDecoder::new(gzip_bytes.as_ref()),
            &mut decoded,
        )
        .unwrap();
        assert_eq!(decoded, payload);

        // Dynamic fast zstd (-1) compresses cleanly too
        let fast_zstd = compress_zstd(payload.as_bytes()).expect("fast zstd");
        assert!(fast_zstd.len() < payload.len());
    }

    #[test]
    fn test_gateway_mode_is_strictly_opt_in_and_clamps_deadline() {
        let mut standalone = HttpServerConfig::default();
        assert!(
            !standalone.gateway_mode,
            "gateway_mode must default to false"
        );
        standalone.request_timeout_secs = 30;

        let mut hdrs = HeaderMap::new();
        hdrs.insert(X_OXIDE_DEADLINE_MS_NAME, HeaderValue::from_static("1500"));

        // Standalone mode ignores external X-Oxide-Deadline-Ms completely
        assert_eq!(
            resolve_effective_timeout(&standalone, &hdrs),
            Some(Duration::from_secs(30))
        );

        // Opt-in gateway mode clamps timeout down to incoming deadline, never extending past 30s
        let mut gw = standalone.clone();
        gw.gateway_mode = true;
        assert_eq!(
            resolve_effective_timeout(&gw, &hdrs),
            Some(Duration::from_millis(1500))
        );
        hdrs.insert(X_OXIDE_DEADLINE_MS_NAME, HeaderValue::from_static("999999"));
        assert_eq!(
            resolve_effective_timeout(&gw, &hdrs),
            Some(Duration::from_secs(30))
        );

        let load = format_oxide_load_header(12, 16, 1845, false).unwrap();
        assert_eq!(
            load.to_str().unwrap(),
            "in_flight=12;workers=16;mem_mb=184.5"
        );
        let load_drain = format_oxide_load_header(3, 8, 960, true).unwrap();
        assert_eq!(
            load_drain.to_str().unwrap(),
            "in_flight=3;workers=8;mem_mb=96.0;draining=1"
        );
    }
}
