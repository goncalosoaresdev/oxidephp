use anyhow::{anyhow, Result};
use clap::Parser;
use oxide_http::{AccessLogMode, HttpServerConfig, TrustedProxies};
use oxide_php::{detect_container_cpus, WorkerPool, WorkerPoolConfig};
use std::net::SocketAddr;
use std::path::PathBuf;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser, Debug)]
#[command(
    name = "oxidephp",
    version,
    about = "OxidePHP — High-performance Rust + Embedded ZTS libphp HTTP runtime for PHP & Laravel"
)]
struct Cli {
    /// Address to bind public HTTP server to
    #[arg(long, env = "OXIDE_LISTEN", default_value = "0.0.0.0:8080")]
    listen: SocketAddr,

    /// Internal admin address for /_oxide/stats and /healthz (set to "off" to disable)
    #[arg(long, env = "OXIDE_ADMIN_LISTEN", default_value = "127.0.0.1:9090")]
    admin_listen: String,

    /// Also expose /_oxide/stats on the main public HTTP listener (not recommended in production)
    #[arg(long, env = "OXIDE_EXPOSE_STATS", default_value_t = false)]
    expose_stats: bool,

    /// Path to persistent PHP worker script (e.g., php/laravel-worker.php)
    #[arg(long, env = "OXIDE_SCRIPT", default_value = "worker.php")]
    script: PathBuf,

    /// Number of dedicated ZTS PHP worker OS threads (defaults to cgroup vCPU count)
    #[arg(long, env = "OXIDE_WORKERS")]
    workers: Option<usize>,

    /// Number of Tokio async HTTP threads (defaults to min(cgroup vCPUs, 2) to avoid CFS contention)
    #[arg(long, env = "OXIDE_HTTP_THREADS")]
    http_threads: Option<usize>,

    /// Maximum concurrent PHP Fibers per worker (used to size bounded FIFO concurrency)
    #[arg(long, env = "OXIDE_MAX_FIBERS", default_value_t = 64)]
    max_fibers: usize,

    /// Maximum bounded in-flight PHP requests (FIFO semaphore; defaults to workers * max(max_fibers, 8))
    #[arg(long, env = "OXIDE_MAX_QUEUE")]
    max_queue: Option<usize>,

    /// Maximum concurrent TCP connections accepted by the HTTP server
    #[arg(long, env = "OXIDE_MAX_CONNECTIONS", default_value_t = 4096)]
    max_connections: usize,

    /// Maximum allowed HTTP request body size in bytes (returns 413 Payload Too Large if exceeded)
    #[arg(long, env = "OXIDE_MAX_BODY_BYTES", default_value_t = 10 * 1024 * 1024)]
    max_body_bytes: usize,

    /// HTTP/1.1 header read timeout in seconds
    #[arg(long, env = "OXIDE_HEADER_READ_TIMEOUT", default_value_t = 10)]
    header_read_timeout: u64,

    /// HTTP request body read timeout in seconds (returns 408 Request Timeout if exceeded)
    #[arg(long, env = "OXIDE_BODY_READ_TIMEOUT", default_value_t = 15)]
    body_read_timeout: u64,

    /// Per-request PHP execution timeout in seconds (0 = disabled; returns 504 Gateway Timeout)
    #[arg(long, env = "OXIDE_REQUEST_TIMEOUT", default_value_t = 30)]
    request_timeout: u64,

    /// Startup timeout in seconds waiting for all PHP workers to boot and signal ready
    #[arg(long, env = "OXIDE_STARTUP_TIMEOUT", default_value_t = 30)]
    startup_timeout: u64,

    /// Optional public directory to serve static files directly from Rust
    #[arg(long, env = "OXIDE_PUBLIC_DIR")]
    public_dir: Option<PathBuf>,

    /// Recycle a PHP worker after N requests (0 = unlimited)
    #[arg(long, env = "OXIDE_MAX_REQUESTS", default_value_t = 0)]
    max_requests: u64,

    /// Recycle a PHP worker when Zend memory usage exceeds this many MB (0 = unlimited)
    #[arg(long, env = "OXIDE_MAX_MEMORY_MB", default_value_t = 128)]
    max_memory_mb: usize,

    /// Run out-of-band Zend cycle GC + heap trim every N requests per worker (0 = disabled)
    #[arg(long, env = "OXIDE_GC_INTERVAL", default_value_t = 250)]
    gc_interval: u64,

    /// Include raw PHP exception messages in HTTP 500 responses (disabled by default for security)
    #[arg(long, env = "OXIDE_EXPOSE_ERRORS", default_value_t = false)]
    expose_errors: bool,

    /// Comma-separated path prefixes to cache GET 200 responses in Rust memory
    #[arg(long, env = "OXIDE_CACHE_PREFIXES", value_delimiter = ',')]
    cache_prefixes: Vec<String>,

    /// TTL in seconds for the Rust in-memory response cache
    #[arg(long, env = "OXIDE_CACHE_TTL", default_value_t = 10)]
    cache_ttl: u64,

    /// Graceful shutdown connection drain timeout in seconds
    #[arg(long, env = "OXIDE_DRAIN_TIMEOUT", default_value_t = 25)]
    drain_timeout: u64,

    /// Log format: pretty or json (recommended for structured log aggregation)
    #[arg(long, env = "OXIDE_LOG_FORMAT", default_value = "pretty")]
    log_format: String,

    /// Structured HTTP access logging: off, errors (5xx only), or all
    #[arg(long, env = "OXIDE_ACCESS_LOG", default_value = "errors")]
    access_log: String,

    /// Comma-separated trusted proxy IPs/CIDRs for X-Forwarded-For client IP resolution (supports "private" and "*")
    #[arg(long, env = "OXIDE_TRUSTED_PROXIES", value_delimiter = ',')]
    trusted_proxies: Vec<String>,

    /// Run as a pure-Tokio delayed mock upstream server (milliseconds) instead of PHP runtime
    #[arg(long, env = "OXIDE_MOCK_UPSTREAM_DELAY_MS")]
    mock_upstream_delay_ms: Option<u64>,
}

fn parse_admin_listen(raw: &str) -> Result<Option<SocketAddr>> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("off")
        || trimmed.eq_ignore_ascii_case("none")
        || trimmed.eq_ignore_ascii_case("disabled")
    {
        return Ok(None);
    }
    let addr = trimmed
        .parse::<SocketAddr>()
        .map_err(|e| anyhow!("Invalid --admin-listen address '{trimmed}': {e}"))?;
    Ok(Some(addr))
}

fn parse_access_log_mode(raw: &str) -> Result<AccessLogMode> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "off" | "none" | "false" | "0" => Ok(AccessLogMode::Off),
        "errors" | "error" | "5xx" => Ok(AccessLogMode::Errors),
        "all" | "true" | "1" => Ok(AccessLogMode::All),
        other => Err(anyhow!(
            "Invalid --access-log mode '{other}': expected off, errors, or all"
        )),
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    init_tracing(&cli.log_format);

    let container_cpus = detect_container_cpus();
    let http_threads = cli
        .http_threads
        .unwrap_or_else(|| container_cpus.clamp(1, 2))
        .max(1);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(http_threads)
        .thread_name("oxide-http")
        .enable_all()
        .build()?;

    if let Some(delay_ms) = cli.mock_upstream_delay_ms {
        return rt.block_on(oxide_http::serve_mock_upstream(cli.listen, delay_ms));
    }

    let admin_listen_addr = parse_admin_listen(&cli.admin_listen)?;
    let access_log = parse_access_log_mode(&cli.access_log)?;
    let trusted_proxies = TrustedProxies::parse(&cli.trusted_proxies)?;
    let workers = cli.workers.unwrap_or(container_cpus).max(1);
    let max_fibers = cli.max_fibers.max(1);
    let max_queue = cli
        .max_queue
        .unwrap_or(workers * max_fibers.max(8))
        .max(workers * 2);

    info!(
        container_cpus,
        http_threads,
        php_workers = workers,
        max_fibers,
        max_queue,
        max_connections = cli.max_connections,
        max_body_bytes = cli.max_body_bytes,
        request_timeout_secs = cli.request_timeout,
        gc_interval = cli.gc_interval,
        "Configured cgroup-aware thread topology"
    );

    rt.block_on(async move {
        // Install SIGINT/SIGTERM handlers BEFORE PHP's zend_signal_startup()
        let shutdown_signal = oxide_http::ShutdownSignal::install()?;

        let pool = WorkerPool::start(WorkerPoolConfig {
            script_path: cli.script,
            workers,
            queue_capacity: max_queue,
            max_requests: cli.max_requests,
            max_memory_mb: cli.max_memory_mb,
            gc_interval: cli.gc_interval,
            request_timeout_secs: cli.request_timeout,
            startup_timeout_secs: cli.startup_timeout,
            expose_errors: cli.expose_errors,
            php_ini: None,
        })?;

        let http_config = HttpServerConfig {
            listen_addr: cli.listen,
            admin_listen_addr,
            expose_stats_on_main: cli.expose_stats,
            public_dir: cli.public_dir,
            cache_prefixes: cli
                .cache_prefixes
                .into_iter()
                .filter(|s| !s.trim().is_empty())
                .collect(),
            cache_ttl_secs: cli.cache_ttl,
            cache_max_entries: 10_000,
            drain_timeout_secs: cli.drain_timeout,
            max_body_bytes: cli.max_body_bytes,
            header_read_timeout_secs: cli.header_read_timeout,
            body_read_timeout_secs: cli.body_read_timeout,
            request_timeout_secs: cli.request_timeout,
            max_connections: cli.max_connections,
            access_log,
            trusted_proxies,
        };

        oxide_http::serve_with_shutdown(pool, http_config, shutdown_signal).await
    })
}

fn init_tracing(format: &str) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,oxide_http=info,oxide_php=info"));

    if format.eq_ignore_ascii_case("json") {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .with_current_span(false)
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
}
