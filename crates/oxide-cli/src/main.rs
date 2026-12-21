use anyhow::{anyhow, Result};
use clap::Parser;
use oxide_amqp::{
    default_consumer_tag, validate_amqp_url, AmqpConsumerConfig, AmqpExchangeType,
    AmqpPublisherConfig, AmqpPublisherPool, FailurePolicy, QueueType,
};
use oxide_http::{AccessLogMode, HttpServerConfig, TrustedProxies};
use oxide_php::{detect_container_cpus, AmqpPublisher, WorkerPool, WorkerPoolConfig};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuntimeMode {
    Auto,
    Http,
    Amqp,
}

fn parse_runtime_mode(raw: &str) -> Result<RuntimeMode> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "auto" => Ok(RuntimeMode::Auto),
        "http" | "web" | "serve" => Ok(RuntimeMode::Http),
        "amqp" | "rabbitmq" | "consume" | "consumer" => Ok(RuntimeMode::Amqp),
        other => Err(anyhow!(
            "Invalid --mode '{other}': expected auto, http, or amqp"
        )),
    }
}

#[derive(Parser, Debug)]
#[command(
    name = "oxidephp",
    version,
    about = "OxidePHP — High-performance Rust + Embedded ZTS libphp HTTP & RabbitMQ/AMQP runtime for PHP & Laravel"
)]
struct Cli {
    /// Runtime mode: auto (amqp if --amqp-queue is set, else http), http, or amqp
    #[arg(long, env = "OXIDE_MODE", default_value = "auto")]
    mode: String,

    /// Address to bind public HTTP server to (HTTP mode)
    #[arg(long, env = "OXIDE_LISTEN", default_value = "0.0.0.0:8080")]
    listen: SocketAddr,

    /// Internal admin address for /_oxide/stats, /metrics, and /healthz (set to "off" to disable)
    #[arg(long, env = "OXIDE_ADMIN_LISTEN", default_value = "127.0.0.1:9090")]
    admin_listen: String,

    /// Also expose /_oxide/stats on the main public HTTP listener (not recommended in production)
    #[arg(long, env = "OXIDE_EXPOSE_STATS", default_value_t = false)]
    expose_stats: bool,

    /// Path to persistent PHP worker script (e.g., php/laravel-worker.php or php/laravel-amqp-worker.php)
    #[arg(long, env = "OXIDE_SCRIPT", default_value = "worker.php")]
    script: PathBuf,

    /// Number of dedicated ZTS PHP worker OS threads (defaults to cgroup vCPU count)
    #[arg(long, env = "OXIDE_WORKERS")]
    workers: Option<usize>,

    /// Number of Tokio async runtime threads (defaults to min(cgroup vCPUs, 2) to avoid CFS contention)
    #[arg(long, env = "OXIDE_HTTP_THREADS")]
    http_threads: Option<usize>,

    /// Maximum concurrent PHP Fibers per worker (used to size bounded FIFO concurrency)
    #[arg(long, env = "OXIDE_MAX_FIBERS", default_value_t = 64)]
    max_fibers: usize,

    /// Maximum bounded in-flight PHP requests/deliveries (FIFO semaphore; defaults to workers * max(max_fibers, 8))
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

    /// Per-request / per-message PHP execution timeout in seconds (0 = disabled)
    #[arg(long, env = "OXIDE_REQUEST_TIMEOUT", default_value_t = 30)]
    request_timeout: u64,

    /// Startup timeout in seconds waiting for all PHP workers to boot and signal ready
    #[arg(long, env = "OXIDE_STARTUP_TIMEOUT", default_value_t = 30)]
    startup_timeout: u64,

    /// Optional public directory to serve static files directly from Rust
    #[arg(long, env = "OXIDE_PUBLIC_DIR")]
    public_dir: Option<PathBuf>,

    /// Recycle a PHP worker after N requests/messages (0 = unlimited)
    #[arg(long, env = "OXIDE_MAX_REQUESTS", default_value_t = 0)]
    max_requests: u64,

    /// Recycle a PHP worker when Zend memory usage exceeds this many MB (0 = unlimited)
    #[arg(long, env = "OXIDE_MAX_MEMORY_MB", default_value_t = 128)]
    max_memory_mb: usize,

    /// Run out-of-band Zend cycle GC + heap trim every N requests/messages per worker (0 = disabled)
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

    /// Graceful shutdown connection/message drain timeout in seconds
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

    /// Opt-in oxide-gateway integration mode: emits in-band X-Oxide-Load / X-Oxide-Draining
    /// telemetry headers, passes through PHP X-Oxide-Cache/Purge-Tags, and clamps PHP timeouts
    /// to incoming X-Oxide-Deadline-Ms (disabled by default for standalone deployments).
    #[arg(long, env = "OXIDE_GATEWAY_MODE", default_value_t = false)]
    gateway_mode: bool,

    /// Optional Unix Domain Socket path to also serve HTTP/1.1 & h2c on (e.g. /run/oxide/app.sock)
    #[arg(long, env = "OXIDE_UNIX_SOCKET")]
    unix_socket: Option<PathBuf>,

    /// Run as a pure-Tokio delayed mock upstream server (milliseconds) instead of PHP runtime
    #[arg(long, env = "OXIDE_MOCK_UPSTREAM_DELAY_MS")]
    mock_upstream_delay_ms: Option<u64>,

    /* ---------------- RabbitMQ / AMQP 0-9-1 Options ---------------- */
    /// RabbitMQ/AMQP URI (amqp:// or amqps://). Enables oxide_amqp_publish() in HTTP mode and consuming in AMQP mode.
    #[arg(long, env = "OXIDE_AMQP_URL")]
    amqp_url: Option<String>,

    /// Comma-separated AMQP queue name(s) to consume from (activates AMQP consumer mode when --mode=auto)
    #[arg(long, env = "OXIDE_AMQP_QUEUE", value_delimiter = ',')]
    amqp_queue: Vec<String>,

    /// AMQP basic.qos prefetch count (defaults to workers * 2)
    #[arg(long, env = "OXIDE_AMQP_PREFETCH")]
    amqp_prefetch: Option<u16>,

    /// AMQP consumer tag prefix (defaults to oxidephp-<hostname>-<pid>)
    #[arg(long, env = "OXIDE_AMQP_CONSUMER_TAG")]
    amqp_consumer_tag: Option<String>,

    /// AMQP heartbeat interval in seconds (managed asynchronously by Rust/Tokio)
    #[arg(long, env = "OXIDE_AMQP_HEARTBEAT", default_value_t = 30)]
    amqp_heartbeat: u16,

    /// AMQP TCP/protocol connect timeout in seconds
    #[arg(long, env = "OXIDE_AMQP_CONNECTION_TIMEOUT", default_value_t = 10)]
    amqp_connection_timeout: u64,

    /// Timeout in seconds waiting for RabbitMQ publisher confirms in oxide_amqp_publish()
    #[arg(long, env = "OXIDE_AMQP_PUBLISH_TIMEOUT", default_value_t = 10)]
    amqp_publish_timeout: u64,

    /// Declare durable queue(s) (and optional exchange/bindings) before consuming
    #[arg(long, env = "OXIDE_AMQP_DECLARE_QUEUE", default_value_t = false)]
    amqp_declare_queue: bool,

    /// Queue type when --amqp-declare-queue is enabled: classic or quorum
    #[arg(long, env = "OXIDE_AMQP_QUEUE_TYPE", default_value = "classic")]
    amqp_queue_type: String,

    /// Optional exchange to declare and bind queue(s) to when --amqp-declare-queue is enabled
    #[arg(long, env = "OXIDE_AMQP_EXCHANGE")]
    amqp_exchange: Option<String>,

    /// Exchange type when --amqp-declare-queue and --amqp-exchange are set: topic, direct, fanout, headers
    #[arg(long, env = "OXIDE_AMQP_EXCHANGE_TYPE", default_value = "topic")]
    amqp_exchange_type: String,

    /// Comma-separated routing keys to bind queue(s) to --amqp-exchange (when --amqp-declare-queue is enabled)
    #[arg(long, env = "OXIDE_AMQP_ROUTING_KEYS", value_delimiter = ',')]
    amqp_routing_keys: Vec<String>,

    /// Optional x-dead-letter-exchange argument when --amqp-declare-queue is enabled
    #[arg(long, env = "OXIDE_AMQP_DLX")]
    amqp_dlx: Option<String>,

    /// Broker disposition on uncaught PHP exception/fatal error: nack (DLX), requeue, or reject
    #[arg(long, env = "OXIDE_AMQP_ON_ERROR", default_value = "nack")]
    amqp_on_error: String,

    /// Broker disposition on PHP execution timeout: nack (DLX), requeue, or reject
    #[arg(long, env = "OXIDE_AMQP_ON_TIMEOUT", default_value = "nack")]
    amqp_on_timeout: String,

    /// Poison-pill guard: force requeue=false once x-delivery-count / x-death reaches N (0 = disabled)
    #[arg(long, env = "OXIDE_AMQP_MAX_REDELIVERIES", default_value_t = 0)]
    amqp_max_redeliveries: u64,

    /// Initial AMQP reconnect backoff in milliseconds
    #[arg(long, env = "OXIDE_AMQP_RECONNECT_MIN_MS", default_value_t = 500)]
    amqp_reconnect_min_ms: u64,

    /// Maximum AMQP reconnect backoff in milliseconds
    #[arg(long, env = "OXIDE_AMQP_RECONNECT_MAX_MS", default_value_t = 30_000)]
    amqp_reconnect_max_ms: u64,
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
        .thread_name("oxide-io")
        .enable_all()
        .build()?;

    if let Some(delay_ms) = cli.mock_upstream_delay_ms {
        return rt.block_on(oxide_http::serve_mock_upstream(cli.listen, delay_ms));
    }

    let requested_mode = parse_runtime_mode(&cli.mode)?;
    let amqp_queues: Vec<String> = cli
        .amqp_queue
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let effective_mode = match requested_mode {
        RuntimeMode::Auto => {
            if !amqp_queues.is_empty() {
                RuntimeMode::Amqp
            } else {
                RuntimeMode::Http
            }
        }
        other => other,
    };

    let admin_listen_addr = parse_admin_listen(&cli.admin_listen)?;
    let workers = cli.workers.unwrap_or(container_cpus).max(1);
    let max_fibers = cli.max_fibers.max(1);
    let max_queue = cli
        .max_queue
        .unwrap_or(workers * max_fibers.max(8))
        .max(workers * 2);

    let amqp_url = cli
        .amqp_url
        .map(|u| u.trim().to_string())
        .filter(|u| !u.is_empty());

    // Fail-fast validation before booting embedded libphp workers
    let amqp_consumer_cfg = if effective_mode == RuntimeMode::Amqp {
        let url = amqp_url
            .clone()
            .ok_or_else(|| anyhow!("AMQP mode requires --amqp-url / OXIDE_AMQP_URL to be set"))?;
        validate_amqp_url(&url)?;
        if amqp_queues.is_empty() {
            return Err(anyhow!(
                "AMQP mode requires at least one queue via --amqp-queue / OXIDE_AMQP_QUEUE"
            ));
        }
        let prefetch = cli
            .amqp_prefetch
            .unwrap_or_else(|| (workers.saturating_mul(2)).clamp(1, u16::MAX as usize) as u16)
            .max(1);
        let consumer_tag = cli
            .amqp_consumer_tag
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| default_consumer_tag("oxidephp"));
        let queue_type = QueueType::parse(&cli.amqp_queue_type)?;
        let exchange_type = AmqpExchangeType::parse(&cli.amqp_exchange_type)?;
        let on_error = FailurePolicy::parse(&cli.amqp_on_error)?;
        let on_timeout = FailurePolicy::parse(&cli.amqp_on_timeout)?;
        let routing_keys: Vec<String> = cli
            .amqp_routing_keys
            .into_iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        Some(AmqpConsumerConfig {
            url,
            queues: amqp_queues,
            prefetch,
            consumer_tag,
            heartbeat_secs: cli.amqp_heartbeat,
            connection_timeout_secs: cli.amqp_connection_timeout,
            declare_queue: cli.amqp_declare_queue,
            queue_type,
            exchange: cli.amqp_exchange.filter(|s| !s.trim().is_empty()),
            exchange_type,
            routing_keys,
            dlx: cli.amqp_dlx.filter(|s| !s.trim().is_empty()),
            on_error,
            on_timeout,
            max_redeliveries: cli.amqp_max_redeliveries,
            reconnect_min_ms: cli.amqp_reconnect_min_ms,
            reconnect_max_ms: cli.amqp_reconnect_max_ms,
            drain_timeout_secs: cli.drain_timeout,
            admin_listen_addr,
        })
    } else {
        None
    };

    let amqp_publisher_pool = match amqp_url {
        Some(url) => {
            let pool = AmqpPublisherPool::new(AmqpPublisherConfig {
                url,
                connection_name: default_consumer_tag("oxidephp-pub"),
                heartbeat_secs: cli.amqp_heartbeat,
                connection_timeout_secs: cli.amqp_connection_timeout,
                publish_timeout_secs: cli.amqp_publish_timeout,
                max_channels: (workers * 2).clamp(4, 16),
            })?;
            Some(Arc::new(pool))
        }
        None => None,
    };

    let access_log = parse_access_log_mode(&cli.access_log)?;
    let trusted_proxies = TrustedProxies::parse(&cli.trusted_proxies)?;

    info!(
        mode = ?effective_mode,
        container_cpus,
        io_threads = http_threads,
        php_workers = workers,
        max_fibers,
        max_queue,
        amqp_publisher_enabled = amqp_publisher_pool.is_some(),
        request_timeout_secs = cli.request_timeout,
        gc_interval = cli.gc_interval,
        "Configured cgroup-aware thread topology"
    );

    rt.block_on(async move {
        // Install SIGINT/SIGTERM handlers BEFORE PHP's zend_signal_startup()
        let shutdown_signal = oxide_http::ShutdownSignal::install()?;

        let publisher_trait: Option<Arc<dyn AmqpPublisher>> = amqp_publisher_pool
            .as_ref()
            .map(|p| Arc::clone(p) as Arc<dyn AmqpPublisher>);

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
            amqp_publisher: publisher_trait,
        })?;

        if let Some(amqp_cfg) = amqp_consumer_cfg {
            return oxide_amqp::serve_with_shutdown(
                pool,
                amqp_publisher_pool,
                amqp_cfg,
                shutdown_signal.wait(),
            )
            .await;
        }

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
            gateway_mode: cli.gateway_mode,
            unix_socket: cli.unix_socket,
        };

        let res = oxide_http::serve_with_shutdown(pool, http_config, shutdown_signal).await;
        if let Some(pub_pool) = amqp_publisher_pool {
            pub_pool.shutdown().await;
        }
        res
    })
}

fn init_tracing(format: &str) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,oxide_http=info,oxide_amqp=info,oxide_php=info"));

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
