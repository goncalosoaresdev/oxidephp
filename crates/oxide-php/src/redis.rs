use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;

const MAX_RESP_DEPTH: usize = 32;
const MAX_RESP_BYTES: usize = 8 * 1024 * 1024; // 8 MiB response safety cap
const MAX_CONNS_PER_URL: usize = 32;
const MAX_IDLE_CONNS_PER_URL: usize = 32;
const MAX_POOLED_URLS: usize = 32;
const IDLE_CONN_TTL: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RedisEndpoint {
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub db: u32,
}

impl RedisEndpoint {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("Empty Redis URL".to_string());
        }
        let rest = if let Some(r) = trimmed.strip_prefix("redis://") {
            r
        } else if trimmed.starts_with("rediss://") {
            return Err(
                "TLS Redis (rediss://) is not yet supported by oxide_submit_redis; use redis://"
                    .to_string(),
            );
        } else {
            return Err("Invalid Redis URL scheme (expected redis://)".to_string());
        };

        let (authority, path_part) = match rest.find(['/', '?']) {
            Some(idx) => (&rest[..idx], &rest[idx..]),
            None => (rest, ""),
        };

        let (userinfo, hostport) = match authority.rsplit_once('@') {
            Some((u, hp)) => (Some(u), hp),
            None => (None, authority),
        };

        let (username, password) = match userinfo {
            Some(u) => match u.split_once(':') {
                Some((user, pass)) => (
                    (!user.is_empty()).then(|| percent_decode_simple(user)),
                    (!pass.is_empty()).then(|| percent_decode_simple(pass)),
                ),
                None => (None, (!u.is_empty()).then(|| percent_decode_simple(u))),
            },
            None => (None, None),
        };

        let (host, port) = if let Some(after_open) = hostport.strip_prefix('[') {
            let close = after_open
                .find(']')
                .ok_or_else(|| "Invalid IPv6 host in Redis URL".to_string())?;
            let h = &after_open[..close];
            let tail = &after_open[close + 1..];
            let p = if let Some(port_str) = tail.strip_prefix(':') {
                port_str
                    .parse::<u16>()
                    .map_err(|_| "Invalid port in Redis URL".to_string())?
            } else if tail.is_empty() {
                6379
            } else {
                return Err("Invalid host/port in Redis URL".to_string());
            };
            (h.to_string(), p)
        } else if let Some((h, p_str)) = hostport.rsplit_once(':') {
            let p = p_str
                .parse::<u16>()
                .map_err(|_| "Invalid port in Redis URL".to_string())?;
            (h.to_string(), p)
        } else {
            (hostport.to_string(), 6379)
        };

        if host.is_empty() {
            return Err("Missing host in Redis URL".to_string());
        }

        let db_path = path_part
            .split('?')
            .next()
            .unwrap_or("")
            .trim_start_matches('/');
        let db = if db_path.is_empty() {
            0
        } else {
            db_path
                .parse::<u32>()
                .map_err(|_| "Invalid database index in Redis URL".to_string())?
        };

        Ok(Self {
            host,
            port,
            username,
            password,
            db,
        })
    }

    pub fn connect_addr(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

fn percent_decode_simple(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(h), Some(l)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2])) {
                out.push((h << 4) | l);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Encode a binary-safe RESP2 array command (`*N\r\n$len\r\nbytes\r\n...`).
pub(crate) fn encode_resp2_command(args: &[Bytes]) -> Vec<u8> {
    let estimated: usize = 16 + args.iter().map(|a| a.len() + 12).sum::<usize>();
    let mut buf = Vec::with_capacity(estimated);
    buf.push(b'*');
    push_usize(&mut buf, args.len());
    buf.extend_from_slice(b"\r\n");
    for arg in args {
        buf.push(b'$');
        push_usize(&mut buf, arg.len());
        buf.extend_from_slice(b"\r\n");
        buf.extend_from_slice(arg);
        buf.extend_from_slice(b"\r\n");
    }
    buf
}

#[inline]
fn push_usize(buf: &mut Vec<u8>, mut n: usize) {
    let mut tmp = [0u8; 20];
    let mut pos = tmp.len();
    if n == 0 {
        buf.push(b'0');
        return;
    }
    while n > 0 {
        pos -= 1;
        tmp[pos] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    buf.extend_from_slice(&tmp[pos..]);
}

#[derive(Debug)]
enum RespReadError {
    ServerError(String),
    Transport(String),
}

async fn read_crlf_line<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    out: &mut Vec<u8>,
) -> Result<(usize, usize), RespReadError> {
    let start = out.len();
    let n = reader
        .read_until(b'\n', out)
        .await
        .map_err(|e| RespReadError::Transport(format!("Redis read failed: {e}")))?;
    if n == 0 {
        return Err(RespReadError::Transport(
            "Redis connection closed unexpectedly".to_string(),
        ));
    }
    if out.len() > MAX_RESP_BYTES {
        return Err(RespReadError::Transport(format!(
            "Redis response exceeds max allowed size ({MAX_RESP_BYTES} bytes)"
        )));
    }
    if n < 2 || out[out.len() - 2] != b'\r' || out[out.len() - 1] != b'\n' {
        return Err(RespReadError::Transport(
            "Malformed RESP2 line ending".to_string(),
        ));
    }
    Ok((start, out.len() - 2))
}

fn read_resp2_frame_boxed<'a, R: AsyncBufReadExt + Unpin + Send>(
    reader: &'a mut R,
    out: &'a mut Vec<u8>,
    depth: usize,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), RespReadError>> + Send + 'a>> {
    Box::pin(read_resp2_frame(reader, out, depth))
}

async fn read_resp2_frame<R: AsyncBufReadExt + Unpin + Send>(
    reader: &mut R,
    out: &mut Vec<u8>,
    depth: usize,
) -> Result<(), RespReadError> {
    if depth > MAX_RESP_DEPTH {
        return Err(RespReadError::Transport(
            "RESP2 nesting depth limit exceeded".to_string(),
        ));
    }

    let (line_start, line_end) = read_crlf_line(reader, out).await?;
    if line_start >= line_end {
        return Err(RespReadError::Transport("Empty RESP2 frame".to_string()));
    }

    let prefix = out[line_start];
    let payload = &out[line_start + 1..line_end];

    match prefix {
        b'+' | b':' => Ok(()),
        b'-' => {
            if depth == 0 {
                let msg = String::from_utf8_lossy(payload).into_owned();
                Err(RespReadError::ServerError(msg))
            } else {
                Ok(())
            }
        }
        b'$' => {
            let len_str = std::str::from_utf8(payload)
                .map_err(|_| RespReadError::Transport("Invalid RESP2 bulk length".to_string()))?;
            let len: isize = len_str
                .parse()
                .map_err(|_| RespReadError::Transport("Invalid RESP2 bulk length".to_string()))?;
            if len < 0 {
                return Ok(());
            }
            let ulen = len as usize;
            let total_needed = ulen
                .checked_add(2)
                .and_then(|v| out.len().checked_add(v))
                .ok_or_else(|| RespReadError::Transport("RESP2 bulk length overflow".to_string()))?;
            if total_needed > MAX_RESP_BYTES {
                return Err(RespReadError::Transport(format!(
                    "Redis response exceeds max allowed size ({MAX_RESP_BYTES} bytes)"
                )));
            }
            let old_len = out.len();
            out.resize(old_len + ulen + 2, 0);
            reader
                .read_exact(&mut out[old_len..])
                .await
                .map_err(|e| RespReadError::Transport(format!("Redis bulk read failed: {e}")))?;
            if out[out.len() - 2] != b'\r' || out[out.len() - 1] != b'\n' {
                return Err(RespReadError::Transport(
                    "Malformed RESP2 bulk terminator".to_string(),
                ));
            }
            Ok(())
        }
        b'*' => {
            let count_str = std::str::from_utf8(payload)
                .map_err(|_| RespReadError::Transport("Invalid RESP2 array length".to_string()))?;
            let count: isize = count_str
                .parse()
                .map_err(|_| RespReadError::Transport("Invalid RESP2 array length".to_string()))?;
            if count <= 0 {
                return Ok(());
            }
            for _ in 0..(count as usize) {
                read_resp2_frame_boxed(reader, out, depth + 1).await?;
            }
            Ok(())
        }
        other => Err(RespReadError::Transport(format!(
            "Unsupported RESP2 prefix byte 0x{other:02x}"
        ))),
    }
}

struct PooledConn {
    stream: BufReader<TcpStream>,
    last_used: Instant,
}

impl PooledConn {
    async fn connect(endpoint: &RedisEndpoint, timeout: Duration) -> Result<Self, String> {
        let addr = endpoint.connect_addr();
        let tcp = tokio::time::timeout(timeout, TcpStream::connect(&addr))
            .await
            .map_err(|_| format!("Timed out connecting to Redis at {addr}"))?
            .map_err(|e| format!("Failed to connect to Redis at {addr}: {e}"))?;
        let _ = tcp.set_nodelay(true);

        let mut conn = Self {
            stream: BufReader::with_capacity(8 * 1024, tcp),
            last_used: Instant::now(),
        };

        if let Some(ref pass) = endpoint.password {
            let auth_args = match endpoint.username {
                Some(ref user) => vec![
                    Bytes::from_static(b"AUTH"),
                    Bytes::copy_from_slice(user.as_bytes()),
                    Bytes::copy_from_slice(pass.as_bytes()),
                ],
                None => vec![
                    Bytes::from_static(b"AUTH"),
                    Bytes::copy_from_slice(pass.as_bytes()),
                ],
            };
            let encoded = encode_resp2_command(&auth_args);
            conn.send_and_read(&encoded, timeout)
                .await
                .map_err(|e| match e {
                    RespReadError::ServerError(m) => format!("Redis AUTH rejected: {m}"),
                    RespReadError::Transport(m) => format!("Redis AUTH failed: {m}"),
                })?;
        }

        if endpoint.db != 0 {
            let db_str = endpoint.db.to_string();
            let select_args = vec![
                Bytes::from_static(b"SELECT"),
                Bytes::from(db_str.into_bytes()),
            ];
            let encoded = encode_resp2_command(&select_args);
            conn.send_and_read(&encoded, timeout)
                .await
                .map_err(|e| match e {
                    RespReadError::ServerError(m) => format!("Redis SELECT rejected: {m}"),
                    RespReadError::Transport(m) => format!("Redis SELECT failed: {m}"),
                })?;
        }

        Ok(conn)
    }

    async fn send_and_read(
        &mut self,
        encoded_cmd: &[u8],
        timeout: Duration,
    ) -> Result<Bytes, RespReadError> {
        let fut = async {
            self.stream
                .get_mut()
                .write_all(encoded_cmd)
                .await
                .map_err(|e| RespReadError::Transport(format!("Redis write failed: {e}")))?;
            let mut out = Vec::with_capacity(128);
            read_resp2_frame(&mut self.stream, &mut out, 0).await?;
            self.last_used = Instant::now();
            Ok(Bytes::from(out))
        };

        tokio::time::timeout(timeout, fut)
            .await
            .map_err(|_| RespReadError::Transport("Redis command timed out".to_string()))?
    }
}

struct UrlPool {
    endpoint: RedisEndpoint,
    semaphore: Semaphore,
    idle: Mutex<Vec<PooledConn>>,
}

impl UrlPool {
    fn new(endpoint: RedisEndpoint) -> Self {
        Self {
            endpoint,
            semaphore: Semaphore::new(MAX_CONNS_PER_URL),
            idle: Mutex::new(Vec::with_capacity(8)),
        }
    }

    fn pop_idle(&self) -> Option<PooledConn> {
        let now = Instant::now();
        let mut guard = self.idle.lock();
        while let Some(conn) = guard.pop() {
            if now.duration_since(conn.last_used) <= IDLE_CONN_TTL {
                return Some(conn);
            }
        }
        None
    }

    fn push_idle(&self, conn: PooledConn) {
        let mut guard = self.idle.lock();
        if guard.len() < MAX_IDLE_CONNS_PER_URL {
            guard.push(conn);
        }
    }
}

#[derive(Clone)]
pub(crate) struct AsyncRedisPool {
    pools: Arc<Mutex<HashMap<String, Arc<UrlPool>>>>,
    timeout: Duration,
}

impl AsyncRedisPool {
    pub fn new(timeout: Duration) -> Self {
        Self {
            pools: Arc::new(Mutex::new(HashMap::new())),
            timeout: timeout.max(Duration::from_secs(1)),
        }
    }

    fn get_or_create_pool(&self, url: &str) -> Result<Arc<UrlPool>, String> {
        {
            let guard = self.pools.lock();
            if let Some(p) = guard.get(url) {
                return Ok(Arc::clone(p));
            }
        }
        let endpoint = RedisEndpoint::parse(url)?;
        let mut guard = self.pools.lock();
        if let Some(p) = guard.get(url) {
            return Ok(Arc::clone(p));
        }
        if guard.len() >= MAX_POOLED_URLS {
            return Err(format!(
                "Too many distinct Redis URLs in async pool (max {MAX_POOLED_URLS})"
            ));
        }
        let pool = Arc::new(UrlPool::new(endpoint));
        guard.insert(url.to_string(), Arc::clone(&pool));
        Ok(pool)
    }

    pub async fn execute(&self, url: &str, args: &[Bytes]) -> Result<Bytes, String> {
        if args.is_empty() {
            return Err("Redis command must have at least one argument".to_string());
        }
        let pool = self.get_or_create_pool(url)?;
        let _permit = tokio::time::timeout(self.timeout, pool.semaphore.acquire())
            .await
            .map_err(|_| "Timed out waiting for async Redis pool connection".to_string())?
            .map_err(|_| "Async Redis pool closed".to_string())?;

        let encoded = encode_resp2_command(args);

        // Try a pooled connection first; if stale/reset by server, retry once on a fresh TCP conn.
        if let Some(mut conn) = pool.pop_idle() {
            match conn.send_and_read(&encoded, self.timeout).await {
                Ok(resp) => {
                    pool.push_idle(conn);
                    return Ok(resp);
                }
                Err(RespReadError::ServerError(msg)) => {
                    // Server-level error (e.g. WRONGTYPE): connection is healthy, return to pool
                    pool.push_idle(conn);
                    return Err(msg);
                }
                Err(RespReadError::Transport(_)) => {
                    // Drop dead connection and fall through to fresh connect
                }
            }
        }

        let mut fresh = PooledConn::connect(&pool.endpoint, self.timeout).await?;
        match fresh.send_and_read(&encoded, self.timeout).await {
            Ok(resp) => {
                pool.push_idle(fresh);
                Ok(resp)
            }
            Err(RespReadError::ServerError(msg)) => {
                pool.push_idle(fresh);
                Err(msg)
            }
            Err(RespReadError::Transport(msg)) => Err(msg),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn test_redis_endpoint_parse() {
        let ep = RedisEndpoint::parse("redis://:s3cr%23t@10.0.0.5:6380/2").unwrap();
        assert_eq!(ep.host, "10.0.0.5");
        assert_eq!(ep.port, 6380);
        assert_eq!(ep.username, None);
        assert_eq!(ep.password.as_deref(), Some("s3cr#t"));
        assert_eq!(ep.db, 2);

        let acl = RedisEndpoint::parse("redis://alice:pw@localhost").unwrap();
        assert_eq!(acl.host, "localhost");
        assert_eq!(acl.port, 6379);
        assert_eq!(acl.username.as_deref(), Some("alice"));
        assert_eq!(acl.password.as_deref(), Some("pw"));
        assert_eq!(acl.db, 0);

        let v6 = RedisEndpoint::parse("redis://[::1]:6399/1").unwrap();
        assert_eq!(v6.connect_addr(), "[::1]:6399");
        assert_eq!(v6.db, 1);

        assert!(RedisEndpoint::parse("rediss://localhost:6379").is_err());
        assert!(RedisEndpoint::parse("http://localhost:6379").is_err());
    }

    #[test]
    fn test_encode_resp2_command_binary_safe() {
        let cmd = encode_resp2_command(&[
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"k"),
            Bytes::from_static(b"a\0b\r\nc"),
        ]);
        assert_eq!(cmd, b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$6\r\na\0b\r\nc\r\n");
    }

    #[tokio::test]
    async fn test_async_redis_pool_roundtrip_and_reuse() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(&mut sock);
            // Serve 3 commands over the SAME pooled TCP connection
            for expected in [
                b"+PONG\r\n".as_slice(),
                b"*3\r\n$5\r\nhe\0lo\r\n$-1\r\n:42\r\n".as_slice(),
                b"-ERR test error\r\n".as_slice(),
            ] {
                let mut req = Vec::new();
                read_resp2_frame(&mut reader, &mut req, 0).await.unwrap();
                reader.get_mut().write_all(expected).await.unwrap();
            }
        });

        let pool = AsyncRedisPool::new(Duration::from_secs(5));
        let url = format!("redis://127.0.0.1:{port}/0");

        let r1 = pool.execute(&url, &[Bytes::from_static(b"PING")]).await.unwrap();
        assert_eq!(&r1[..], b"+PONG\r\n");

        let r2 = pool
            .execute(&url, &[Bytes::from_static(b"MGET"), Bytes::from_static(b"a")])
            .await
            .unwrap();
        assert_eq!(&r2[..], b"*3\r\n$5\r\nhe\0lo\r\n$-1\r\n:42\r\n");

        let r3 = pool
            .execute(&url, &[Bytes::from_static(b"BAD")])
            .await
            .unwrap_err();
        assert_eq!(r3, "ERR test error");

        server.await.unwrap();
    }
}
