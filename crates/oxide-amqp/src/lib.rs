use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use futures_lite::stream::StreamExt;
use http::{header, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use hyper_util::server::graceful::GracefulShutdown;
use lapin::options::{
    BasicAckOptions, BasicCancelOptions, BasicConsumeOptions, BasicNackOptions,
    BasicPublishOptions, BasicQosOptions, BasicRejectOptions, ConfirmSelectOptions,
    ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable, LongString};
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties, ExchangeKind};
use oxide_php::{
    AmqpAction, AmqpDelivery, AmqpPublishRequest, AmqpPublisher, BoxFuture, WorkerPool,
};
use parking_lot::Mutex as SyncMutex;
use serde::Serialize;
use std::fmt::Write as _;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::{mpsc, watch, Mutex as AsyncMutex, Notify, Semaphore};
use tracing::{error, info, warn};

const ACK_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_PUBLISHER_CHANNELS: usize = 16;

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

/// Broker disposition policy when PHP throws an uncaught exception or hits execution timeout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FailurePolicy {
    /// `basic.nack(requeue=false)` — routes to DLX if configured, preventing poison-pill loops.
    #[default]
    Nack,
    /// `basic.nack(requeue=true)` — returns the message to the queue for retry.
    Requeue,
    /// `basic.reject(requeue=false)` — drops/dead-letters the message via reject.
    Reject,
}

impl FailurePolicy {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "nack" | "dlx" | "dead-letter" => Ok(Self::Nack),
            "requeue" | "retry" => Ok(Self::Requeue),
            "reject" => Ok(Self::Reject),
            other => Err(anyhow!(
                "Invalid AMQP failure policy '{other}': expected nack, requeue, or reject"
            )),
        }
    }
}

/// Queue type used when `--amqp-declare-queue` is enabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum QueueType {
    #[default]
    Classic,
    Quorum,
}

impl QueueType {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "classic" => Ok(Self::Classic),
            "quorum" => Ok(Self::Quorum),
            other => Err(anyhow!(
                "Invalid AMQP queue type '{other}': expected classic or quorum"
            )),
        }
    }
}

/// Exchange type used when `--amqp-declare-queue` and `--amqp-exchange` are enabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AmqpExchangeType {
    #[default]
    Topic,
    Direct,
    Fanout,
    Headers,
}

impl AmqpExchangeType {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "topic" => Ok(Self::Topic),
            "direct" => Ok(Self::Direct),
            "fanout" => Ok(Self::Fanout),
            "headers" => Ok(Self::Headers),
            other => Err(anyhow!(
                "Invalid AMQP exchange type '{other}': expected topic, direct, fanout, or headers"
            )),
        }
    }

    fn to_lapin(self) -> ExchangeKind {
        match self {
            Self::Topic => ExchangeKind::Topic,
            Self::Direct => ExchangeKind::Direct,
            Self::Fanout => ExchangeKind::Fanout,
            Self::Headers => ExchangeKind::Headers,
        }
    }
}

/// Configuration for the pooled AMQP publisher (`oxide_amqp_publish()`).
#[derive(Debug, Clone)]
pub struct AmqpPublisherConfig {
    pub url: String,
    pub connection_name: String,
    pub heartbeat_secs: u16,
    pub connection_timeout_secs: u64,
    pub publish_timeout_secs: u64,
    pub max_channels: usize,
}

impl Default for AmqpPublisherConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            connection_name: default_consumer_tag("oxidephp-pub"),
            heartbeat_secs: 30,
            connection_timeout_secs: 10,
            publish_timeout_secs: 10,
            max_channels: MAX_PUBLISHER_CHANNELS,
        }
    }
}

/// Configuration for the RabbitMQ/AMQP consumer runtime.
#[derive(Debug, Clone)]
pub struct AmqpConsumerConfig {
    pub url: String,
    pub queues: Vec<String>,
    pub prefetch: u16,
    pub consumer_tag: String,
    pub heartbeat_secs: u16,
    pub connection_timeout_secs: u64,
    pub declare_queue: bool,
    pub queue_type: QueueType,
    pub exchange: Option<String>,
    pub exchange_type: AmqpExchangeType,
    pub routing_keys: Vec<String>,
    pub dlx: Option<String>,
    pub on_error: FailurePolicy,
    pub on_timeout: FailurePolicy,
    pub max_redeliveries: u64,
    pub reconnect_min_ms: u64,
    pub reconnect_max_ms: u64,
    pub drain_timeout_secs: u64,
    pub admin_listen_addr: Option<SocketAddr>,
}

impl Default for AmqpConsumerConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            queues: Vec::new(),
            prefetch: 16,
            consumer_tag: default_consumer_tag("oxidephp"),
            heartbeat_secs: 30,
            connection_timeout_secs: 10,
            declare_queue: false,
            queue_type: QueueType::Classic,
            exchange: None,
            exchange_type: AmqpExchangeType::Topic,
            routing_keys: Vec::new(),
            dlx: None,
            on_error: FailurePolicy::Nack,
            on_timeout: FailurePolicy::Nack,
            max_redeliveries: 0,
            reconnect_min_ms: 500,
            reconnect_max_ms: 30_000,
            drain_timeout_secs: 25,
            admin_listen_addr: Some("127.0.0.1:9090".parse().unwrap()),
        }
    }
}

pub fn default_consumer_tag(prefix: &str) -> String {
    let host = std::env::var("HOSTNAME")
        .ok()
        .filter(|h| !h.trim().is_empty())
        .unwrap_or_else(|| "local".to_string());
    let pid = std::process::id();
    format!("{prefix}-{host}-{pid}")
}

/// Validate AMQP URI scheme before booting PHP workers.
pub fn validate_amqp_url(url: &str) -> Result<()> {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return Err(anyhow!("AMQP URL must not be empty (set --amqp-url / OXIDE_AMQP_URL)"));
    }
    if !trimmed.starts_with("amqp://") && !trimmed.starts_with("amqps://") {
        return Err(anyhow!(
            "Invalid AMQP URL scheme: expected amqp:// or amqps://"
        ));
    }
    Ok(())
}

/// Redact credentials from an AMQP URI so passwords are never written to logs or `/_oxide/stats`.
pub fn redact_amqp_url(url: &str) -> String {
    let Some(scheme_idx) = url.find("://") else {
        return "<invalid-amqp-url>".to_string();
    };
    let after_scheme = &url[scheme_idx + 3..];
    let authority_end = after_scheme
        .find(['/', '?'])
        .unwrap_or(after_scheme.len());
    let authority = &after_scheme[..authority_end];
    let rest = &after_scheme[authority_end..];

    let Some(at_idx) = authority.rfind('@') else {
        return url.to_string();
    };
    let userinfo = &authority[..at_idx];
    let host_port = &authority[at_idx + 1..];
    let masked_userinfo = match userinfo.split_once(':') {
        Some((user, _)) => format!("{user}:***"),
        None => "***".to_string(),
    };
    format!("{}://{}@{}{}", &url[..scheme_idx], masked_userinfo, host_port, rest)
}

/// Append `heartbeat` and `connection_timeout` query parameters if not already present in the URI.
pub fn apply_amqp_uri_defaults(
    url: &str,
    heartbeat_secs: u16,
    connection_timeout_secs: u64,
) -> String {
    let mut out = url.trim().to_string();
    let query_part = out.split_once('?').map(|(_, q)| q).unwrap_or("");
    let has_heartbeat = query_part
        .split('&')
        .any(|kv| kv.split('=').next().is_some_and(|k| k.eq_ignore_ascii_case("heartbeat")));
    let has_timeout = query_part.split('&').any(|kv| {
        kv.split('=')
            .next()
            .is_some_and(|k| k.eq_ignore_ascii_case("connection_timeout"))
    });

    let mut sep = if out.contains('?') { '&' } else { '?' };
    if !has_heartbeat && heartbeat_secs > 0 {
        let _ = write!(out, "{sep}heartbeat={heartbeat_secs}");
        sep = '&';
    }
    if !has_timeout && connection_timeout_secs > 0 {
        let timeout_ms = connection_timeout_secs.saturating_mul(1000);
        let _ = write!(out, "{sep}connection_timeout={timeout_ms}");
    }
    out
}

/* ---------------- Dedicated Pooled AMQP Publisher ---------------- */

#[derive(Debug, Default)]
pub struct PublisherStats {
    pub published: AtomicU64,
    pub publish_errors: AtomicU64,
    pub reconnects: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct PublisherStatsSnapshot {
    pub published: u64,
    pub publish_errors: u64,
    pub reconnects: u64,
}

impl PublisherStats {
    pub fn snapshot(&self) -> PublisherStatsSnapshot {
        PublisherStatsSnapshot {
            published: self.published.load(Ordering::Relaxed),
            publish_errors: self.publish_errors.load(Ordering::Relaxed),
            reconnects: self.reconnects.load(Ordering::Relaxed),
        }
    }
}

/// Thread-safe, auto-reconnecting pooled AMQP publisher using a dedicated RabbitMQ connection.
/// Keeping the publisher on its own AMQP connection isolates it from consumer flow-control deadlocks.
pub struct AmqpPublisherPool {
    effective_url: String,
    redacted_url: String,
    connection_name: String,
    connection_timeout: Duration,
    publish_timeout: Duration,
    max_channels: usize,
    connection: AsyncMutex<Option<Connection>>,
    channels: SyncMutex<Vec<Channel>>,
    stats: Arc<PublisherStats>,
}

impl AmqpPublisherPool {
    pub fn new(config: AmqpPublisherConfig) -> Result<Self> {
        validate_amqp_url(&config.url)?;
        let effective_url = apply_amqp_uri_defaults(
            &config.url,
            config.heartbeat_secs,
            config.connection_timeout_secs,
        );
        let redacted_url = redact_amqp_url(&config.url);
        Ok(Self {
            effective_url,
            redacted_url,
            connection_name: config.connection_name,
            connection_timeout: Duration::from_secs(config.connection_timeout_secs.max(1)),
            publish_timeout: Duration::from_secs(config.publish_timeout_secs.max(1)),
            max_channels: config.max_channels.clamp(1, 64),
            connection: AsyncMutex::new(None),
            channels: SyncMutex::new(Vec::with_capacity(config.max_channels.clamp(1, 64))),
            stats: Arc::new(PublisherStats::default()),
        })
    }

    pub fn stats(&self) -> PublisherStatsSnapshot {
        self.stats.snapshot()
    }

    pub async fn shutdown(&self) {
        self.channels.lock().clear();
        let mut conn_guard = self.connection.lock().await;
        if let Some(conn) = conn_guard.take() {
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                conn.close(200, "graceful shutdown".into()),
            )
            .await;
        }
    }

    async fn acquire_channel(&self, force_reconnect: bool) -> Result<Channel> {
        if !force_reconnect {
            let mut pool = self.channels.lock();
            while let Some(ch) = pool.pop() {
                if ch.status().connected() {
                    return Ok(ch);
                }
            }
        } else {
            self.channels.lock().clear();
        }

        let mut conn_guard = self.connection.lock().await;
        let needs_connect = force_reconnect
            || conn_guard
                .as_ref()
                .is_none_or(|c| !c.status().connected());

        if needs_connect {
            if let Some(old) = conn_guard.take() {
                let _ = tokio::time::timeout(
                    Duration::from_secs(1),
                    old.close(200, "reconnecting".into()),
                )
                .await;
            }
            let props = ConnectionProperties::default()
                .with_connection_name(self.connection_name.clone().into());
            let conn = tokio::time::timeout(
                self.connection_timeout,
                Connection::connect(&self.effective_url, props),
            )
            .await
            .map_err(|_| {
                anyhow!(
                    "Timed out after {}s connecting AMQP publisher to {}",
                    self.connection_timeout.as_secs(),
                    self.redacted_url
                )
            })?
            .with_context(|| {
                format!("Failed connecting AMQP publisher to {}", self.redacted_url)
            })?;

            self.stats.reconnects.fetch_add(1, Ordering::Relaxed);
            info!(url = %self.redacted_url, "AMQP publisher connection established");
            *conn_guard = Some(conn);
        }

        let conn = conn_guard
            .as_ref()
            .ok_or_else(|| anyhow!("AMQP publisher connection unavailable"))?;
        let channel = tokio::time::timeout(self.connection_timeout, conn.create_channel())
            .await
            .map_err(|_| anyhow!("Timed out creating AMQP publisher channel"))?
            .context("Failed creating AMQP publisher channel")?;

        tokio::time::timeout(
            self.connection_timeout,
            channel.confirm_select(ConfirmSelectOptions::default()),
        )
        .await
        .map_err(|_| anyhow!("Timed out enabling AMQP publisher confirms"))?
        .context("Failed enabling AMQP publisher confirms")?;

        Ok(channel)
    }

    fn release_channel(&self, ch: Channel) {
        if !ch.status().connected() {
            return;
        }
        let mut pool = self.channels.lock();
        if pool.len() < self.max_channels {
            pool.push(ch);
        }
    }

    async fn publish_once(&self, channel: &Channel, req: &AmqpPublishRequest) -> Result<()> {
        let mut props = BasicProperties::default().with_delivery_mode(req.delivery_mode);
        if let Some(ref v) = req.content_type {
            props = props.with_content_type(v.clone().into());
        }
        if let Some(ref v) = req.content_encoding {
            props = props.with_content_encoding(v.clone().into());
        }
        if let Some(ref v) = req.correlation_id {
            props = props.with_correlation_id(v.clone().into());
        }
        if let Some(ref v) = req.reply_to {
            props = props.with_reply_to(v.clone().into());
        }
        if let Some(ref v) = req.message_id {
            props = props.with_message_id(v.clone().into());
        }
        if let Some(ref v) = req.message_type {
            props = props.with_type(v.clone().into());
        }
        if let Some(ref v) = req.app_id {
            props = props.with_app_id(v.clone().into());
        }
        if let Some(ref v) = req.user_id {
            props = props.with_user_id(v.clone().into());
        }
        if let Some(ref v) = req.expiration {
            props = props.with_expiration(v.clone().into());
        }
        if let Some(ts) = req.timestamp {
            props = props.with_timestamp(ts);
        }
        if let Some(prio) = req.priority {
            props = props.with_priority(prio);
        }
        if !req.headers.is_empty() {
            let mut table = FieldTable::default();
            for (k, v) in &req.headers {
                table.insert(k.clone().into(), AMQPValue::LongString(LongString::from(v.as_str())));
            }
            props = props.with_headers(table);
        }

        let opts = BasicPublishOptions {
            mandatory: req.mandatory,
            immediate: false,
        };

        let confirm_fut = tokio::time::timeout(
            self.publish_timeout,
            channel.basic_publish(
                req.exchange.clone().into(),
                req.routing_key.clone().into(),
                opts,
                &req.body,
                props,
            ),
        )
        .await
        .map_err(|_| {
            anyhow!(
                "Timed out after {}s publishing to exchange='{}' routing_key='{}'",
                self.publish_timeout.as_secs(),
                req.exchange,
                req.routing_key
            )
        })?
        .context("AMQP basic_publish failed")?;

        if req.confirm {
            let confirmation = tokio::time::timeout(self.publish_timeout, confirm_fut)
                .await
                .map_err(|_| {
                    anyhow!(
                        "Timed out after {}s waiting for AMQP publisher confirm",
                        self.publish_timeout.as_secs()
                    )
                })?
                .context("AMQP publisher confirm failed")?;
            if confirmation.is_nack() {
                return Err(anyhow!(
                    "RabbitMQ broker NACKed published message (exchange='{}', routing_key='{}')",
                    req.exchange,
                    req.routing_key
                ));
            }
        }

        Ok(())
    }

    pub async fn publish_message(&self, req: AmqpPublishRequest) -> Result<()> {
        let ch = match self.acquire_channel(false).await {
            Ok(c) => c,
            Err(e) => {
                self.stats.publish_errors.fetch_add(1, Ordering::Relaxed);
                return Err(e);
            }
        };

        match self.publish_once(&ch, &req).await {
            Ok(()) => {
                self.release_channel(ch);
                self.stats.published.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(first_err) => {
                // If channel/connection went stale while idle, reconnect once and retry cleanly
                if !ch.status().connected() {
                    warn!(
                        error = %first_err,
                        "AMQP publisher channel disconnected; reconnecting and retrying publish once"
                    );
                    let retry_res = async {
                        let fresh = self.acquire_channel(true).await?;
                        self.publish_once(&fresh, &req).await?;
                        self.release_channel(fresh);
                        Ok::<(), anyhow::Error>(())
                    }
                    .await;
                    match retry_res {
                        Ok(()) => {
                            self.stats.published.fetch_add(1, Ordering::Relaxed);
                            return Ok(());
                        }
                        Err(e) => {
                            self.stats.publish_errors.fetch_add(1, Ordering::Relaxed);
                            return Err(e);
                        }
                    }
                }
                self.stats.publish_errors.fetch_add(1, Ordering::Relaxed);
                Err(first_err)
            }
        }
    }
}

impl AmqpPublisher for AmqpPublisherPool {
    fn publish(&self, request: AmqpPublishRequest) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move { self.publish_message(request).await })
    }
}

/* ---------------- AMQP Header & Delivery Conversion ---------------- */

fn amqp_value_to_json(val: &AMQPValue) -> serde_json::Value {
    match val {
        AMQPValue::Boolean(b) => serde_json::Value::Bool(*b),
        AMQPValue::ShortShortInt(v) => serde_json::Value::from(*v),
        AMQPValue::ShortShortUInt(v) => serde_json::Value::from(*v),
        AMQPValue::ShortInt(v) => serde_json::Value::from(*v),
        AMQPValue::ShortUInt(v) => serde_json::Value::from(*v),
        AMQPValue::LongInt(v) => serde_json::Value::from(*v),
        AMQPValue::LongUInt(v) => serde_json::Value::from(*v),
        AMQPValue::LongLongInt(v) => serde_json::Value::from(*v),
        AMQPValue::Float(v) => serde_json::Number::from_f64(f64::from(*v))
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        AMQPValue::Double(v) => serde_json::Number::from_f64(*v)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        AMQPValue::DecimalValue(d) => {
            let divisor = 10_f64.powi(i32::from(d.scale));
            let f = f64::from(d.value) / divisor;
            serde_json::Number::from_f64(f)
                .map(serde_json::Value::Number)
                .unwrap_or_else(|| serde_json::Value::String(format!("{}:{}", d.value, d.scale)))
        }
        AMQPValue::ShortString(s) => serde_json::Value::String(s.as_str().to_string()),
        AMQPValue::LongString(s) => {
            serde_json::Value::String(String::from_utf8_lossy(s.as_bytes()).into_owned())
        }
        AMQPValue::FieldArray(arr) => {
            serde_json::Value::Array(arr.as_slice().iter().map(amqp_value_to_json).collect())
        }
        AMQPValue::Timestamp(ts) => serde_json::Value::from(*ts),
        AMQPValue::FieldTable(tbl) => {
            let mut map = serde_json::Map::with_capacity(tbl.inner().len());
            for (k, v) in tbl.inner() {
                map.insert(k.as_str().to_string(), amqp_value_to_json(v));
            }
            serde_json::Value::Object(map)
        }
        AMQPValue::ByteArray(bytes) => {
            serde_json::Value::String(String::from_utf8_lossy(bytes.as_slice()).into_owned())
        }
        AMQPValue::Void => serde_json::Value::Null,
    }
}

fn amqp_value_to_header_string(val: &AMQPValue) -> String {
    match val {
        AMQPValue::Boolean(b) => b.to_string(),
        AMQPValue::ShortShortInt(v) => v.to_string(),
        AMQPValue::ShortShortUInt(v) => v.to_string(),
        AMQPValue::ShortInt(v) => v.to_string(),
        AMQPValue::ShortUInt(v) => v.to_string(),
        AMQPValue::LongInt(v) => v.to_string(),
        AMQPValue::LongUInt(v) => v.to_string(),
        AMQPValue::LongLongInt(v) => v.to_string(),
        AMQPValue::Float(v) => v.to_string(),
        AMQPValue::Double(v) => v.to_string(),
        AMQPValue::ShortString(s) => s.as_str().to_string(),
        AMQPValue::LongString(s) => String::from_utf8_lossy(s.as_bytes()).into_owned(),
        AMQPValue::Timestamp(ts) => ts.to_string(),
        AMQPValue::ByteArray(bytes) => String::from_utf8_lossy(bytes.as_slice()).into_owned(),
        AMQPValue::Void => String::new(),
        AMQPValue::FieldArray(_) | AMQPValue::FieldTable(_) | AMQPValue::DecimalValue(_) => {
            serde_json::to_string(&amqp_value_to_json(val)).unwrap_or_default()
        }
    }
}

fn amqp_value_as_u64(val: &AMQPValue) -> Option<u64> {
    match val {
        AMQPValue::ShortShortInt(v) if *v >= 0 => Some(*v as u64),
        AMQPValue::ShortShortUInt(v) => Some(u64::from(*v)),
        AMQPValue::ShortInt(v) if *v >= 0 => Some(*v as u64),
        AMQPValue::ShortUInt(v) => Some(u64::from(*v)),
        AMQPValue::LongInt(v) if *v >= 0 => Some(*v as u64),
        AMQPValue::LongUInt(v) => Some(u64::from(*v)),
        AMQPValue::LongLongInt(v) if *v >= 0 => Some(*v as u64),
        AMQPValue::ShortString(s) => s.as_str().parse::<u64>().ok(),
        AMQPValue::LongString(s) => std::str::from_utf8(s.as_bytes()).ok()?.parse::<u64>().ok(),
        _ => None,
    }
}

/// Extract redelivery/death count from RabbitMQ quorum (`x-delivery-count`) or DLX (`x-death`) headers.
pub fn extract_delivery_count(headers: Option<&FieldTable>, redelivered: bool) -> u64 {
    let mut count = 0u64;
    if let Some(table) = headers {
        if let Some(v) = table.inner().get("x-delivery-count").and_then(amqp_value_as_u64) {
            count = count.max(v);
        }
        if let Some(AMQPValue::FieldArray(deaths)) = table.inner().get("x-death") {
            let mut death_total = 0u64;
            for entry in deaths.as_slice() {
                if let AMQPValue::FieldTable(death_tbl) = entry {
                    if let Some(c) = death_tbl.inner().get("count").and_then(amqp_value_as_u64) {
                        death_total = death_total.saturating_add(c);
                    }
                }
            }
            count = count.max(death_total);
        }
    }
    if count == 0 && redelivered {
        count = 1;
    }
    count
}

fn convert_headers(table: Option<&FieldTable>) -> Vec<(String, String)> {
    let Some(t) = table else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(t.inner().len());
    for (k, v) in t.inner() {
        out.push((k.as_str().to_string(), amqp_value_to_header_string(v)));
    }
    out
}

/* ---------------- Final Broker Action Resolution ---------------- */

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BrokerDisposition {
    Ack,
    Nack { requeue: bool },
    Reject { requeue: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutcomeClass {
    Ack,
    Nack,
    Requeue,
    Reject,
    Error,
    Timeout,
}

fn resolve_broker_disposition(
    action: &AmqpAction,
    on_error: FailurePolicy,
    on_timeout: FailurePolicy,
    max_redeliveries: u64,
    delivery_count: u64,
) -> (BrokerDisposition, OutcomeClass) {
    let apply_policy = |policy: FailurePolicy| match policy {
        FailurePolicy::Nack => BrokerDisposition::Nack { requeue: false },
        FailurePolicy::Requeue => BrokerDisposition::Nack { requeue: true },
        FailurePolicy::Reject => BrokerDisposition::Reject { requeue: false },
    };

    let (mut disp, class) = match action {
        AmqpAction::Ack => (BrokerDisposition::Ack, OutcomeClass::Ack),
        AmqpAction::Nack { requeue: false } => {
            (BrokerDisposition::Nack { requeue: false }, OutcomeClass::Nack)
        }
        AmqpAction::Nack { requeue: true } => (
            BrokerDisposition::Nack { requeue: true },
            OutcomeClass::Requeue,
        ),
        AmqpAction::Reject { requeue } => (
            BrokerDisposition::Reject { requeue: *requeue },
            if *requeue {
                OutcomeClass::Requeue
            } else {
                OutcomeClass::Reject
            },
        ),
        AmqpAction::Error(_) => (apply_policy(on_error), OutcomeClass::Error),
        AmqpAction::Timeout => (apply_policy(on_timeout), OutcomeClass::Timeout),
    };

    // Poison-pill protection: if max_redeliveries is configured and reached, prevent infinite requeue loops
    if max_redeliveries > 0 && delivery_count >= max_redeliveries {
        match disp {
            BrokerDisposition::Nack { requeue: true } => {
                disp = BrokerDisposition::Nack { requeue: false };
            }
            BrokerDisposition::Reject { requeue: true } => {
                disp = BrokerDisposition::Reject { requeue: false };
            }
            _ => {}
        }
    }

    (disp, class)
}

/* ---------------- Metrics & Admin Server (:9090) ---------------- */

struct MessageLatencyHistogram {
    buckets: [AtomicU64; 12],
    count: AtomicU64,
    sum_nanos: AtomicU64,
}

impl MessageLatencyHistogram {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            sum_nanos: AtomicU64::new(0),
        }
    }

    fn observe(&self, duration: Duration) {
        let nanos = duration
            .as_secs()
            .saturating_mul(1_000_000_000)
            .saturating_add(u64::from(duration.subsec_nanos()));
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

struct ConsumerState {
    pool: Arc<WorkerPool>,
    publisher: Option<Arc<AmqpPublisherPool>>,
    redacted_url: String,
    queues: Vec<String>,
    prefetch: u16,
    connected: AtomicBool,
    draining: AtomicBool,
    in_flight: AtomicUsize,
    drain_notify: Notify,

    received: AtomicU64,
    acked: AtomicU64,
    nacked: AtomicU64,
    requeued: AtomicU64,
    rejected: AtomicU64,
    errors: AtomicU64,
    timeouts: AtomicU64,
    ack_errors: AtomicU64,
    reconnects: AtomicU64,
    latency: MessageLatencyHistogram,
}

impl ConsumerState {
    fn record_outcome(&self, class: OutcomeClass, elapsed: Duration) {
        self.latency.observe(elapsed);
        match class {
            OutcomeClass::Ack => self.acked.fetch_add(1, Ordering::Relaxed),
            OutcomeClass::Nack => self.nacked.fetch_add(1, Ordering::Relaxed),
            OutcomeClass::Requeue => self.requeued.fetch_add(1, Ordering::Relaxed),
            OutcomeClass::Reject => self.rejected.fetch_add(1, Ordering::Relaxed),
            OutcomeClass::Error => self.errors.fetch_add(1, Ordering::Relaxed),
            OutcomeClass::Timeout => self.timeouts.fetch_add(1, Ordering::Relaxed),
        };
    }

    fn health_status(&self) -> (StatusCode, &'static [u8]) {
        if self.draining.load(Ordering::Acquire) {
            return (StatusCode::SERVICE_UNAVAILABLE, br#"{"status":"draining"}"#);
        }
        if self.pool.active_workers() == 0 {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                br#"{"status":"unhealthy","reason":"no_active_workers"}"#,
            );
        }
        if !self.connected.load(Ordering::Acquire) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                br#"{"status":"unhealthy","reason":"amqp_disconnected"}"#,
            );
        }
        (StatusCode::OK, br#"{"status":"ok"}"#)
    }
}

struct InFlightGuard {
    state: Arc<ConsumerState>,
}

impl InFlightGuard {
    fn enter(state: Arc<ConsumerState>) -> Self {
        state.in_flight.fetch_add(1, Ordering::AcqRel);
        Self { state }
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if self.state.in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.state.drain_notify.notify_waiters();
        }
    }
}

#[derive(Serialize)]
struct AmqpStatsResponse<'a> {
    mode: &'static str,
    php_version: &'static str,
    amqp_url: &'a str,
    queues: &'a [String],
    prefetch: u16,
    connected: bool,
    draining: bool,
    in_flight: usize,
    received: u64,
    acked: u64,
    nacked: u64,
    requeued: u64,
    rejected: u64,
    errors: u64,
    timeouts: u64,
    ack_errors: u64,
    reconnects: u64,
    published: u64,
    publish_errors: u64,
    active_workers: usize,
    php_requests: u64,
    worker_recycles: u64,
    worker_restarts: u64,
    gc_runs: u64,
    current_php_memory_bytes: usize,
    worker_max_php_memory_bytes: usize,
    peak_php_memory_bytes: usize,
    process_rss_bytes: Option<u64>,
}

fn read_process_rss_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kb.saturating_mul(1024));
        }
    }
    None
}

fn render_prometheus_metrics(state: &ConsumerState) -> String {
    let pool = state.pool.stats();
    let pub_stats = state
        .publisher
        .as_ref()
        .map(|p| p.stats())
        .unwrap_or_default();
    let connected = if state.connected.load(Ordering::Relaxed) {
        1
    } else {
        0
    };
    let up = if !state.draining.load(Ordering::Relaxed)
        && connected == 1
        && pool.active_workers > 0
    {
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
         oxide_info{{php_version=\"{}\",mode=\"amqp\"}} 1",
        oxide_php::php_version()
    );
    let _ = writeln!(
        out,
        "# HELP oxide_up Whether OxidePHP AMQP consumer is healthy and consuming (1 = up, 0 = draining/unhealthy).\n\
         # TYPE oxide_up gauge\n\
         oxide_up {up}\n\
         # HELP oxide_amqp_connected Whether the AMQP consumer connection is currently active.\n\
         # TYPE oxide_amqp_connected gauge\n\
         oxide_amqp_connected {connected}\n\
         # HELP oxide_amqp_in_flight_messages Currently executing AMQP deliveries.\n\
         # TYPE oxide_amqp_in_flight_messages gauge\n\
         oxide_amqp_in_flight_messages {}",
        state.in_flight.load(Ordering::Relaxed)
    );
    let _ = writeln!(
        out,
        "# HELP oxide_amqp_messages_received_total Total AMQP deliveries received from RabbitMQ.\n\
         # TYPE oxide_amqp_messages_received_total counter\n\
         oxide_amqp_messages_received_total {}\n\
         # HELP oxide_amqp_messages_handled_total Completed AMQP deliveries partitioned by outcome.\n\
         # TYPE oxide_amqp_messages_handled_total counter\n\
         oxide_amqp_messages_handled_total{{outcome=\"ack\"}} {}\n\
         oxide_amqp_messages_handled_total{{outcome=\"nack\"}} {}\n\
         oxide_amqp_messages_handled_total{{outcome=\"requeue\"}} {}\n\
         oxide_amqp_messages_handled_total{{outcome=\"reject\"}} {}\n\
         oxide_amqp_messages_handled_total{{outcome=\"error\"}} {}\n\
         oxide_amqp_messages_handled_total{{outcome=\"timeout\"}} {}",
        state.received.load(Ordering::Relaxed),
        state.acked.load(Ordering::Relaxed),
        state.nacked.load(Ordering::Relaxed),
        state.requeued.load(Ordering::Relaxed),
        state.rejected.load(Ordering::Relaxed),
        state.errors.load(Ordering::Relaxed),
        state.timeouts.load(Ordering::Relaxed),
    );
    let _ = writeln!(
        out,
        "# HELP oxide_amqp_ack_errors_total Failed AMQP ack/nack/reject calls (e.g. channel closed before completion).\n\
         # TYPE oxide_amqp_ack_errors_total counter\n\
         oxide_amqp_ack_errors_total {}\n\
         # HELP oxide_amqp_reconnects_total Total AMQP consumer connection establishments/reconnects.\n\
         # TYPE oxide_amqp_reconnects_total counter\n\
         oxide_amqp_reconnects_total {}\n\
         # HELP oxide_amqp_published_total Total messages published via oxide_amqp_publish().\n\
         # TYPE oxide_amqp_published_total counter\n\
         oxide_amqp_published_total {}\n\
         # HELP oxide_amqp_publish_errors_total Total failed oxide_amqp_publish() calls.\n\
         # TYPE oxide_amqp_publish_errors_total counter\n\
         oxide_amqp_publish_errors_total {}",
        state.ack_errors.load(Ordering::Relaxed),
        state.reconnects.load(Ordering::Relaxed),
        pub_stats.published,
        pub_stats.publish_errors,
    );
    let _ = writeln!(
        out,
        "# HELP oxide_amqp_message_duration_seconds End-to-end AMQP delivery processing duration in seconds.\n\
         # TYPE oxide_amqp_message_duration_seconds histogram"
    );
    for (label, count) in LATENCY_BUCKET_LABELS.iter().zip(buckets.iter()) {
        let _ = writeln!(
            out,
            "oxide_amqp_message_duration_seconds_bucket{{le=\"{label}\"}} {count}"
        );
    }
    let _ = writeln!(
        out,
        "oxide_amqp_message_duration_seconds_bucket{{le=\"+Inf\"}} {hist_count}\n\
         oxide_amqp_message_duration_seconds_sum {hist_sum:.6}\n\
         oxide_amqp_message_duration_seconds_count {hist_count}"
    );
    let _ = writeln!(
        out,
        "# HELP oxide_php_workers_active Active embedded ZTS PHP worker OS threads.\n\
         # TYPE oxide_php_workers_active gauge\n\
         oxide_php_workers_active {}\n\
         # HELP oxide_php_requests_total Total deliveries/requests executed by PHP workers.\n\
         # TYPE oxide_php_requests_total counter\n\
         oxide_php_requests_total {}\n\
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

fn handle_admin_request(
    state: &ConsumerState,
    req: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, http::Error> {
    let method = req.method();
    let path = req.uri().path();

    if (method == Method::GET || method == Method::HEAD) && (path == "/healthz" || path == "/up") {
        let (status, body) = state.health_status();
        let len = body.len().to_string();
        let payload = if method == Method::HEAD {
            Bytes::new()
        } else {
            Bytes::from_static(body)
        };
        return Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, HeaderValue::from_static("application/json"))
            .header(header::CONTENT_LENGTH, len)
            .body(Full::new(payload));
    }

    if method == Method::GET && path == "/_oxide/stats" {
        let pool = state.pool.stats();
        let pub_stats = state
            .publisher
            .as_ref()
            .map(|p| p.stats())
            .unwrap_or_default();
        let payload = AmqpStatsResponse {
            mode: "amqp",
            php_version: oxide_php::php_version(),
            amqp_url: &state.redacted_url,
            queues: &state.queues,
            prefetch: state.prefetch,
            connected: state.connected.load(Ordering::Relaxed),
            draining: state.draining.load(Ordering::Relaxed),
            in_flight: state.in_flight.load(Ordering::Relaxed),
            received: state.received.load(Ordering::Relaxed),
            acked: state.acked.load(Ordering::Relaxed),
            nacked: state.nacked.load(Ordering::Relaxed),
            requeued: state.requeued.load(Ordering::Relaxed),
            rejected: state.rejected.load(Ordering::Relaxed),
            errors: state.errors.load(Ordering::Relaxed),
            timeouts: state.timeouts.load(Ordering::Relaxed),
            ack_errors: state.ack_errors.load(Ordering::Relaxed),
            reconnects: state.reconnects.load(Ordering::Relaxed),
            published: pub_stats.published,
            publish_errors: pub_stats.publish_errors,
            active_workers: pool.active_workers,
            php_requests: pool.php_requests,
            worker_recycles: pool.worker_recycles,
            worker_restarts: pool.worker_restarts,
            gc_runs: pool.gc_runs,
            current_php_memory_bytes: pool.current_php_memory_bytes,
            worker_max_php_memory_bytes: pool.worker_max_php_memory_bytes,
            peak_php_memory_bytes: pool.peak_php_memory_bytes,
            process_rss_bytes: read_process_rss_bytes(),
        };
        let body = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec());
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, HeaderValue::from_static("application/json"))
            .body(Full::new(Bytes::from(body)));
    }

    if method == Method::GET && path == "/metrics" {
        let body = render_prometheus_metrics(state);
        return Response::builder()
            .status(StatusCode::OK)
            .header(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
            )
            .body(Full::new(Bytes::from(body)));
    }

    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .header(header::CONTENT_TYPE, HeaderValue::from_static("application/json"))
        .body(Full::new(Bytes::from_static(br#"{"error":"not_found"}"#)))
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

async fn serve_admin_listener(
    listener: TcpListener,
    state: Arc<ConsumerState>,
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

/* ---------------- Consumer Loop & Graceful Drain ---------------- */

struct IncomingDelivery {
    queue: String,
    consumer_tag: String,
    delivery: lapin::message::Delivery,
}

async fn declare_topology(channel: &Channel, config: &AmqpConsumerConfig) -> Result<()> {
    if let Some(ref exchange) = config.exchange {
        if !exchange.is_empty() {
            channel
                .exchange_declare(
                    exchange.clone().into(),
                    config.exchange_type.to_lapin(),
                    ExchangeDeclareOptions {
                        durable: true,
                        ..Default::default()
                    },
                    FieldTable::default(),
                )
                .await
                .with_context(|| format!("Failed declaring AMQP exchange '{exchange}'"))?;
        }
    }

    let mut queue_args = FieldTable::default();
    if config.queue_type == QueueType::Quorum {
        queue_args.insert(
            "x-queue-type".into(),
            AMQPValue::LongString(LongString::from("quorum")),
        );
    }
    if let Some(ref dlx) = config.dlx {
        if !dlx.is_empty() {
            queue_args.insert(
                "x-dead-letter-exchange".into(),
                AMQPValue::LongString(LongString::from(dlx.as_str())),
            );
        }
    }

    for queue in &config.queues {
        channel
            .queue_declare(
                queue.clone().into(),
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                queue_args.clone(),
            )
            .await
            .with_context(|| format!("Failed declaring AMQP queue '{queue}'"))?;

        if let Some(ref exchange) = config.exchange {
            if !exchange.is_empty() {
                let keys: Vec<&str> = if config.routing_keys.is_empty() {
                    vec![queue.as_str()]
                } else {
                    config.routing_keys.iter().map(String::as_str).collect()
                };
                for rk in keys {
                    channel
                        .queue_bind(
                            queue.clone().into(),
                            exchange.clone().into(),
                            rk.into(),
                            QueueBindOptions::default(),
                            FieldTable::default(),
                        )
                        .await
                        .with_context(|| {
                            format!("Failed binding queue '{queue}' to exchange '{exchange}' with key '{rk}'")
                        })?;
                }
            }
        }
    }

    Ok(())
}

fn spawn_delivery_task(
    state: Arc<ConsumerState>,
    item: IncomingDelivery,
    on_error: FailurePolicy,
    on_timeout: FailurePolicy,
    max_redeliveries: u64,
) {
    let guard = InFlightGuard::enter(Arc::clone(&state));
    state.received.fetch_add(1, Ordering::Relaxed);

    tokio::spawn(async move {
        let _guard = guard;
        let started = Instant::now();
        let IncomingDelivery {
            queue,
            consumer_tag,
            delivery,
        } = item;

        let delivery_tag = delivery.delivery_tag;
        let redelivered = delivery.redelivered;
        let exchange = delivery.exchange.as_str().to_string();
        let routing_key = delivery.routing_key.as_str().to_string();
        let delivery_count =
            extract_delivery_count(delivery.properties.headers().as_ref(), redelivered);
        let headers = convert_headers(delivery.properties.headers().as_ref());

        let php_delivery = AmqpDelivery {
            queue: queue.clone(),
            consumer_tag,
            delivery_tag,
            redelivered,
            exchange: exchange.clone(),
            routing_key: routing_key.clone(),
            body: Bytes::from(delivery.data),
            headers,
            content_type: delivery
                .properties
                .content_type()
                .as_ref()
                .map(|s| s.as_str().to_string())
                .unwrap_or_default(),
            content_encoding: delivery
                .properties
                .content_encoding()
                .as_ref()
                .map(|s| s.as_str().to_string())
                .unwrap_or_default(),
            correlation_id: delivery
                .properties
                .correlation_id()
                .as_ref()
                .map(|s| s.as_str().to_string())
                .unwrap_or_default(),
            reply_to: delivery
                .properties
                .reply_to()
                .as_ref()
                .map(|s| s.as_str().to_string())
                .unwrap_or_default(),
            message_id: delivery
                .properties
                .message_id()
                .as_ref()
                .map(|s| s.as_str().to_string())
                .unwrap_or_default(),
            message_type: delivery
                .properties
                .kind()
                .as_ref()
                .map(|s| s.as_str().to_string())
                .unwrap_or_default(),
            app_id: delivery
                .properties
                .app_id()
                .as_ref()
                .map(|s| s.as_str().to_string())
                .unwrap_or_default(),
            user_id: delivery
                .properties
                .user_id()
                .as_ref()
                .map(|s| s.as_str().to_string())
                .unwrap_or_default(),
            expiration: delivery
                .properties
                .expiration()
                .as_ref()
                .map(|s| s.as_str().to_string())
                .unwrap_or_default(),
            timestamp: delivery.properties.timestamp().unwrap_or(0),
            priority: delivery.properties.priority().unwrap_or(0),
            delivery_mode: delivery.properties.delivery_mode().unwrap_or(0),
        };

        let acker = delivery.acker;
        let action = match state.pool.execute_amqp(php_delivery).await {
            Ok(act) => act,
            Err(e) => AmqpAction::Error(format!("WorkerPool execution failed: {e}")),
        };

        let (disp, class) = resolve_broker_disposition(
            &action,
            on_error,
            on_timeout,
            max_redeliveries,
            delivery_count,
        );

        let ack_res = match disp {
            BrokerDisposition::Ack => {
                tokio::time::timeout(ACK_TIMEOUT, acker.ack(BasicAckOptions::default())).await
            }
            BrokerDisposition::Nack { requeue } => {
                tokio::time::timeout(
                    ACK_TIMEOUT,
                    acker.nack(BasicNackOptions {
                        multiple: false,
                        requeue,
                    }),
                )
                .await
            }
            BrokerDisposition::Reject { requeue } => {
                tokio::time::timeout(ACK_TIMEOUT, acker.reject(BasicRejectOptions { requeue }))
                    .await
            }
        };

        let elapsed = started.elapsed();
        state.record_outcome(class, elapsed);

        match &action {
            AmqpAction::Error(err_msg) => {
                warn!(
                    queue = %queue,
                    exchange = %exchange,
                    routing_key = %routing_key,
                    delivery_tag,
                    delivery_count,
                    disposition = ?disp,
                    duration_ms = format_args!("{:.2}", elapsed.as_secs_f64() * 1000.0),
                    error = %err_msg,
                    "AMQP delivery handler error"
                );
            }
            AmqpAction::Timeout => {
                warn!(
                    queue = %queue,
                    exchange = %exchange,
                    routing_key = %routing_key,
                    delivery_tag,
                    delivery_count,
                    disposition = ?disp,
                    duration_ms = format_args!("{:.2}", elapsed.as_secs_f64() * 1000.0),
                    "AMQP delivery execution timed out"
                );
            }
            _ => {}
        }

        match ack_res {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                state.ack_errors.fetch_add(1, Ordering::Relaxed);
                warn!(
                    queue = %queue,
                    delivery_tag,
                    disposition = ?disp,
                    error = %e,
                    "Failed to send AMQP delivery disposition (channel likely closed)"
                );
            }
            Err(_) => {
                state.ack_errors.fetch_add(1, Ordering::Relaxed);
                warn!(
                    queue = %queue,
                    delivery_tag,
                    disposition = ?disp,
                    "Timed out sending AMQP delivery disposition"
                );
            }
        }
    });
}

async fn wait_for_in_flight_drain(state: &ConsumerState, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let notified = state.drain_notify.notified();
        if state.in_flight.load(Ordering::Acquire) == 0 {
            return true;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return false;
        }
        if tokio::time::timeout(deadline - now, notified).await.is_err() {
            return state.in_flight.load(Ordering::Acquire) == 0;
        }
    }
}

fn jittered_backoff_ms(base_ms: u64) -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    // Add 0..25% deterministic-free jitter to prevent thundering-herd reconnects across pods
    let jitter_span = (base_ms / 4).max(1);
    base_ms.saturating_add(nanos % jitter_span)
}

/// Run the production RabbitMQ/AMQP consumer runtime with graceful `SIGTERM`/`SIGINT` drain,
/// automatic reconnection, heartbeat handling, and an isolated `/healthz` + `/metrics` admin server.
pub async fn serve_with_shutdown<F>(
    pool: WorkerPool,
    publisher: Option<Arc<AmqpPublisherPool>>,
    config: AmqpConsumerConfig,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    validate_amqp_url(&config.url)?;
    if config.queues.is_empty() {
        return Err(anyhow!(
            "At least one AMQP queue is required (set --amqp-queue / OXIDE_AMQP_QUEUE)"
        ));
    }

    let admin_listener = if let Some(admin_addr) = config.admin_listen_addr {
        let l = bind_listener(admin_addr, 128)
            .with_context(|| format!("Failed to bind admin listener on {admin_addr}"))?;
        Some((l, admin_addr))
    } else {
        None
    };

    let effective_url = apply_amqp_uri_defaults(
        &config.url,
        config.heartbeat_secs,
        config.connection_timeout_secs,
    );
    let redacted_url = redact_amqp_url(&config.url);
    let prefetch = config.prefetch.max(1);
    let connect_timeout = Duration::from_secs(config.connection_timeout_secs.max(1));

    let pool = Arc::new(pool);
    let state = Arc::new(ConsumerState {
        pool: Arc::clone(&pool),
        publisher: publisher.clone(),
        redacted_url: redacted_url.clone(),
        queues: config.queues.clone(),
        prefetch,
        connected: AtomicBool::new(false),
        draining: AtomicBool::new(false),
        in_flight: AtomicUsize::new(0),
        drain_notify: Notify::new(),
        received: AtomicU64::new(0),
        acked: AtomicU64::new(0),
        nacked: AtomicU64::new(0),
        requeued: AtomicU64::new(0),
        rejected: AtomicU64::new(0),
        errors: AtomicU64::new(0),
        timeouts: AtomicU64::new(0),
        ack_errors: AtomicU64::new(0),
        reconnects: AtomicU64::new(0),
        latency: MessageLatencyHistogram::new(),
    });

    let (admin_shutdown_tx, admin_shutdown_rx) = watch::channel(false);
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
        amqp_url = %redacted_url,
        queues = ?config.queues,
        prefetch,
        heartbeat_secs = config.heartbeat_secs,
        declare_queue = config.declare_queue,
        on_error = ?config.on_error,
        on_timeout = ?config.on_timeout,
        max_redeliveries = config.max_redeliveries,
        admin_listen = ?config.admin_listen_addr,
        "Starting OxidePHP AMQP consumer"
    );

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let shutdown_forwarder = tokio::spawn(async move {
        shutdown.await;
        let _ = shutdown_tx.send(true);
    });

    let min_backoff = config.reconnect_min_ms.max(100);
    let max_backoff = config.reconnect_max_ms.max(min_backoff);
    let mut backoff_ms = min_backoff;

    'reconnect: loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let props = ConnectionProperties::default()
            .with_connection_name(config.consumer_tag.clone().into());

        let connect_res = tokio::select! {
            _ = shutdown_rx.changed() => break 'reconnect,
            res = tokio::time::timeout(
                connect_timeout,
                Connection::connect(&effective_url, props),
            ) => res,
        };

        let conn = match connect_res {
            Ok(Ok(c)) => c,
            Ok(Err(e)) => {
                state.connected.store(false, Ordering::Release);
                let sleep_ms = jittered_backoff_ms(backoff_ms);
                warn!(
                    amqp_url = %redacted_url,
                    error = %e,
                    retry_ms = sleep_ms,
                    "Failed to connect to RabbitMQ; retrying"
                );
                tokio::select! {
                    _ = shutdown_rx.changed() => break 'reconnect,
                    _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
                }
                backoff_ms = (backoff_ms.saturating_mul(2)).min(max_backoff);
                continue;
            }
            Err(_) => {
                state.connected.store(false, Ordering::Release);
                let sleep_ms = jittered_backoff_ms(backoff_ms);
                warn!(
                    amqp_url = %redacted_url,
                    timeout_secs = connect_timeout.as_secs(),
                    retry_ms = sleep_ms,
                    "Timed out connecting to RabbitMQ; retrying"
                );
                tokio::select! {
                    _ = shutdown_rx.changed() => break 'reconnect,
                    _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
                }
                backoff_ms = (backoff_ms.saturating_mul(2)).min(max_backoff);
                continue;
            }
        };

        let setup_res: Result<(Channel, Vec<(String, String, lapin::Consumer)>)> = async {
            let channel = tokio::time::timeout(connect_timeout, conn.create_channel())
                .await
                .map_err(|_| anyhow!("Timed out creating AMQP consumer channel"))?
                .context("Failed creating AMQP consumer channel")?;

            tokio::time::timeout(
                connect_timeout,
                channel.basic_qos(prefetch, BasicQosOptions::default()),
            )
            .await
            .map_err(|_| anyhow!("Timed out setting AMQP basic.qos"))?
            .context("Failed setting AMQP basic.qos")?;

            if config.declare_queue {
                declare_topology(&channel, &config).await?;
            }

            let mut consumers = Vec::with_capacity(config.queues.len());
            for (idx, queue) in config.queues.iter().enumerate() {
                let tag = if config.queues.len() == 1 {
                    config.consumer_tag.clone()
                } else {
                    format!("{}-{idx}", config.consumer_tag)
                };
                let consumer = tokio::time::timeout(
                    connect_timeout,
                    channel.basic_consume(
                        queue.clone().into(),
                        tag.clone().into(),
                        BasicConsumeOptions::default(),
                        FieldTable::default(),
                    ),
                )
                .await
                .map_err(|_| anyhow!("Timed out subscribing to AMQP queue '{queue}'"))?
                .with_context(|| format!("Failed subscribing to AMQP queue '{queue}'"))?;
                consumers.push((queue.clone(), tag, consumer));
            }
            Ok((channel, consumers))
        }
        .await;

        let (channel, consumers) = match setup_res {
            Ok(pair) => pair,
            Err(e) => {
                state.connected.store(false, Ordering::Release);
                let _ = tokio::time::timeout(
                    Duration::from_secs(1),
                    conn.close(200, "setup failed".into()),
                )
                .await;
                let sleep_ms = jittered_backoff_ms(backoff_ms);
                error!(
                    amqp_url = %redacted_url,
                    error = %e,
                    retry_ms = sleep_ms,
                    "AMQP consumer channel/subscription setup failed; retrying"
                );
                tokio::select! {
                    _ = shutdown_rx.changed() => break 'reconnect,
                    _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
                }
                backoff_ms = (backoff_ms.saturating_mul(2)).min(max_backoff);
                continue;
            }
        };

        state.connected.store(true, Ordering::Release);
        state.reconnects.fetch_add(1, Ordering::Relaxed);
        let session_started = Instant::now();
        info!(
            amqp_url = %redacted_url,
            queues = ?config.queues,
            prefetch,
            "Connected to RabbitMQ and consuming deliveries"
        );

        let (del_tx, mut del_rx) = mpsc::channel::<Result<IncomingDelivery, String>>(
            (usize::from(prefetch) * 2).max(32),
        );
        let mut consumer_tags = Vec::with_capacity(consumers.len());
        let mut forwarder_handles = Vec::with_capacity(consumers.len());

        for (queue, tag, mut consumer) in consumers {
            consumer_tags.push(tag.clone());
            let tx = del_tx.clone();
            let handle = tokio::spawn(async move {
                while let Some(res) = consumer.next().await {
                    match res {
                        Ok(delivery) => {
                            let item = IncomingDelivery {
                                queue: queue.clone(),
                                consumer_tag: tag.clone(),
                                delivery,
                            };
                            if tx.send(Ok(item)).await.is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = tx.send(Err(format!("Queue '{queue}' consumer error: {e}"))).await;
                            return;
                        }
                    }
                }
                let _ = tx
                    .send(Err(format!(
                        "Queue '{queue}' consumer stream ended unexpectedly"
                    )))
                    .await;
            });
            forwarder_handles.push(handle);
        }
        drop(del_tx);

        let mut shutting_down = false;
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    shutting_down = true;
                    break;
                }
                maybe_item = del_rx.recv() => {
                    match maybe_item {
                        Some(Ok(item)) => {
                            spawn_delivery_task(
                                Arc::clone(&state),
                                item,
                                config.on_error,
                                config.on_timeout,
                                config.max_redeliveries,
                            );
                        }
                        Some(Err(reason)) => {
                            warn!(reason = %reason, "AMQP consumer disconnected; preparing reconnect");
                            break;
                        }
                        None => {
                            warn!("All AMQP consumer streams ended; preparing reconnect");
                            break;
                        }
                    }
                }
            }
        }

        for h in forwarder_handles {
            h.abort();
        }

        if shutting_down {
            info!("Received shutdown signal; flipping /healthz to 503 and cancelling AMQP consumers");
            state.draining.store(true, Ordering::SeqCst);

            // Cancel all consumers first so RabbitMQ stops pushing new deliveries immediately
            for tag in &consumer_tags {
                let _ = tokio::time::timeout(
                    Duration::from_secs(3),
                    channel.basic_cancel(tag.clone().into(), BasicCancelOptions::default()),
                )
                .await;
            }
            drop(del_rx);

            // Drain all in-flight PHP jobs AND wait for their basic.ack/basic.nack to flush
            let drain_timeout = Duration::from_secs(config.drain_timeout_secs);
            if !wait_for_in_flight_drain(&state, drain_timeout).await {
                warn!(
                    remaining_in_flight = state.in_flight.load(Ordering::SeqCst),
                    timeout_secs = config.drain_timeout_secs,
                    "Graceful AMQP drain timeout exceeded; closing connection"
                );
            } else {
                info!("All in-flight AMQP deliveries drained and acknowledged cleanly");
            }

            state.connected.store(false, Ordering::Release);
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                conn.close(200, "graceful shutdown".into()),
            )
            .await;
            break 'reconnect;
        }

        // Unexpected disconnect: close old connection cleanly and reconnect with backoff
        state.connected.store(false, Ordering::Release);
        let _ = tokio::time::timeout(
            Duration::from_secs(1),
            conn.close(200, "reconnecting".into()),
        )
        .await;

        if session_started.elapsed() >= Duration::from_secs(10) {
            backoff_ms = min_backoff;
        }
        let sleep_ms = jittered_backoff_ms(backoff_ms);
        tokio::select! {
            _ = shutdown_rx.changed() => break 'reconnect,
            _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
        }
        backoff_ms = (backoff_ms.saturating_mul(2)).min(max_backoff);
    }

    shutdown_forwarder.abort();
    state.draining.store(true, Ordering::SeqCst);
    let _ = admin_shutdown_tx.send(true);

    if let Some(ref pub_pool) = publisher {
        pub_pool.shutdown().await;
    }

    if let Some(handle) = admin_handle {
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    }

    state.pool.shutdown();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use lapin::types::FieldArray;

    #[test]
    fn test_redact_amqp_url_masks_passwords_and_preserves_host() {
        assert_eq!(
            redact_amqp_url("amqp://admin:s3cr3t@rmq.internal:5672/%2f?heartbeat=30"),
            "amqp://admin:***@rmq.internal:5672/%2f?heartbeat=30"
        );
        assert_eq!(
            redact_amqp_url("amqps://user:p@ss:word@broker.prod:5671/vhost"),
            "amqps://user:***@broker.prod:5671/vhost"
        );
        assert_eq!(
            redact_amqp_url("amqp://localhost:5672/%2f"),
            "amqp://localhost:5672/%2f"
        );
        assert_eq!(
            redact_amqp_url("amqp://tokenonly@localhost:5672/"),
            "amqp://***@localhost:5672/"
        );
    }

    #[test]
    fn test_apply_amqp_uri_defaults_respects_existing_params() {
        assert_eq!(
            apply_amqp_uri_defaults("amqp://localhost:5672/%2f", 30, 10),
            "amqp://localhost:5672/%2f?heartbeat=30&connection_timeout=10000"
        );
        assert_eq!(
            apply_amqp_uri_defaults("amqp://localhost:5672/%2f?heartbeat=15", 30, 10),
            "amqp://localhost:5672/%2f?heartbeat=15&connection_timeout=10000"
        );
        assert_eq!(
            apply_amqp_uri_defaults(
                "amqp://localhost:5672/%2f?heartbeat=15&connection_timeout=5000",
                30,
                10
            ),
            "amqp://localhost:5672/%2f?heartbeat=15&connection_timeout=5000"
        );
    }

    #[test]
    fn test_validate_amqp_url() {
        assert!(validate_amqp_url("amqp://guest:guest@localhost:5672/%2f").is_ok());
        assert!(validate_amqp_url("amqps://broker:5671/prod").is_ok());
        assert!(validate_amqp_url("http://localhost:5672").is_err());
        assert!(validate_amqp_url("").is_err());
    }

    #[test]
    fn test_extract_delivery_count_quorum_and_x_death() {
        // Quorum queue x-delivery-count
        let mut tbl = FieldTable::default();
        tbl.insert("x-delivery-count".into(), AMQPValue::LongLongInt(4));
        assert_eq!(extract_delivery_count(Some(&tbl), true), 4);

        // Classic queue DLX x-death array
        let mut death_entry = FieldTable::default();
        death_entry.insert("count".into(), AMQPValue::LongLongInt(3));
        death_entry.insert(
            "queue".into(),
            AMQPValue::LongString(LongString::from("orders")),
        );
        let mut arr = FieldArray::default();
        arr.push(AMQPValue::FieldTable(death_entry));
        let mut tbl2 = FieldTable::default();
        tbl2.insert("x-death".into(), AMQPValue::FieldArray(arr));
        assert_eq!(extract_delivery_count(Some(&tbl2), false), 3);

        // Fallback to redelivered flag
        assert_eq!(extract_delivery_count(None, true), 1);
        assert_eq!(extract_delivery_count(None, false), 0);
    }

    #[test]
    fn test_resolve_broker_disposition_policies_and_poison_pill_cap() {
        // Explicit ACK
        assert_eq!(
            resolve_broker_disposition(
                &AmqpAction::Ack,
                FailurePolicy::Nack,
                FailurePolicy::Nack,
                3,
                5
            ),
            (BrokerDisposition::Ack, OutcomeClass::Ack)
        );

        // Error with Requeue policy below max_redeliveries -> requeue
        assert_eq!(
            resolve_broker_disposition(
                &AmqpAction::Error("boom".into()),
                FailurePolicy::Requeue,
                FailurePolicy::Nack,
                3,
                2
            ),
            (
                BrokerDisposition::Nack { requeue: true },
                OutcomeClass::Error
            )
        );

        // Error with Requeue policy AT max_redeliveries -> forced dead-letter (requeue=false)
        assert_eq!(
            resolve_broker_disposition(
                &AmqpAction::Error("boom".into()),
                FailurePolicy::Requeue,
                FailurePolicy::Nack,
                3,
                3
            ),
            (
                BrokerDisposition::Nack { requeue: false },
                OutcomeClass::Error
            )
        );

        // Explicit PHP 'requeue' capped by max_redeliveries -> forced requeue=false
        assert_eq!(
            resolve_broker_disposition(
                &AmqpAction::Nack { requeue: true },
                FailurePolicy::Nack,
                FailurePolicy::Nack,
                2,
                2
            ),
            (
                BrokerDisposition::Nack { requeue: false },
                OutcomeClass::Requeue
            )
        );

        // Timeout with Reject policy
        assert_eq!(
            resolve_broker_disposition(
                &AmqpAction::Timeout,
                FailurePolicy::Nack,
                FailurePolicy::Reject,
                0,
                0
            ),
            (
                BrokerDisposition::Reject { requeue: false },
                OutcomeClass::Timeout
            )
        );
    }

    #[test]
    fn test_convert_headers_serializes_nested_tables_to_json() {
        let mut nested = FieldTable::default();
        nested.insert("reason".into(), AMQPValue::LongString("rejected".into()));
        nested.insert("count".into(), AMQPValue::LongInt(2));
        let mut arr = FieldArray::default();
        arr.push(AMQPValue::FieldTable(nested));

        let mut tbl = FieldTable::default();
        tbl.insert("x-trace-id".into(), AMQPValue::LongString("tr-123".into()));
        tbl.insert("x-attempt".into(), AMQPValue::ShortUInt(2));
        tbl.insert("x-death".into(), AMQPValue::FieldArray(arr));

        let headers = convert_headers(Some(&tbl));
        let map: std::collections::HashMap<_, _> = headers.into_iter().collect();
        assert_eq!(map.get("x-trace-id").map(String::as_str), Some("tr-123"));
        assert_eq!(map.get("x-attempt").map(String::as_str), Some("2"));
        let x_death: serde_json::Value =
            serde_json::from_str(map.get("x-death").expect("x-death header")).unwrap();
        assert_eq!(x_death[0]["reason"], "rejected");
        assert_eq!(x_death[0]["count"], 2);
    }

    #[test]
    fn test_failure_queue_exchange_parsers() {
        assert_eq!(FailurePolicy::parse("nack").unwrap(), FailurePolicy::Nack);
        assert_eq!(FailurePolicy::parse("requeue").unwrap(), FailurePolicy::Requeue);
        assert_eq!(FailurePolicy::parse("reject").unwrap(), FailurePolicy::Reject);
        assert!(FailurePolicy::parse("invalid").is_err());

        assert_eq!(QueueType::parse("classic").unwrap(), QueueType::Classic);
        assert_eq!(QueueType::parse("quorum").unwrap(), QueueType::Quorum);
        assert!(QueueType::parse("stream").is_err());

        assert_eq!(AmqpExchangeType::parse("topic").unwrap(), AmqpExchangeType::Topic);
        assert_eq!(AmqpExchangeType::parse("direct").unwrap(), AmqpExchangeType::Direct);
        assert_eq!(AmqpExchangeType::parse("fanout").unwrap(), AmqpExchangeType::Fanout);
        assert_eq!(AmqpExchangeType::parse("headers").unwrap(), AmqpExchangeType::Headers);
        assert!(AmqpExchangeType::parse("bad").is_err());
    }
}
