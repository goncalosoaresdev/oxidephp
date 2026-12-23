#ifndef BLOOD_PHP_HOST_H
#define BLOOD_PHP_HOST_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define OXIDE_ENC_NONE 0
#define OXIDE_ENC_GZIP 1
#define OXIDE_ENC_ZSTD 2

/* Bitflags for oxide_blood_php_submit_async `req_flags` */
#define OXIDE_REQ_FLAG_ACCEPT_ENC 1
#define OXIDE_REQ_FLAG_HEAD       2
#define OXIDE_REQ_FLAG_KEEP_ALIVE 4
#define OXIDE_REQ_FLAG_CACHE_FILL 8
#define OXIDE_REQ_FLAG_HTTP10     16 /* client cannot parse chunked framing */
#define OXIDE_REQ_FLAG_TRUST_FORWARDED 32 /* peer is a configured trusted proxy */

/* Return values of oxide_blood_php_stream_pump (OXIDE_STREAM_PROGRESS is OR-ed in) */
#define OXIDE_STREAM_IDLE       0 /* everything sent; more events will follow */
#define OXIDE_STREAM_BLOCKED    1 /* socket full: call again when writable */
#define OXIDE_STREAM_DONE_KEEP  2 /* finished, job recycled, connection reusable */
#define OXIDE_STREAM_DONE_CLOSE 3 /* finished, job recycled, close the connection */
#define OXIDE_STREAM_FAILED     4 /* socket error: close the connection and call stream_close */
#define OXIDE_STREAM_PROGRESS   8

typedef void (*oxide_blood_wake_fn)(void *ctx, uint32_t shard_idx);

/* Copy embedded libphp version string into out_buf (up to out_cap). Returns length written. */
uint64_t oxide_blood_php_version(uint8_t *out_buf, size_t out_cap);

/* Initialize embedded ZTS libphp runtime and per-shard lock-free Vyukov ring pools. */
uint64_t oxide_blood_php_pool_create(
    const uint8_t *script_path,
    size_t script_path_len,
    const uint8_t *ini_entries,
    size_t ini_entries_len,
    uint32_t workers,
    uint32_t num_shards,
    uint64_t max_queue,
    uint64_t max_requests,
    uint64_t max_memory_mb,
    uint64_t gc_interval,
    uint64_t request_timeout_secs,
    int32_t expose_errors
);

/* Toggle gateway mode (emits X-Oxide-Load/Draining, preserves X-Oxide-Cache/Purge-Tags). */
void oxide_blood_php_set_gateway_mode(uint64_t pool_handle, int32_t enabled);

/* Spawn all `workers` ZTS libphp worker pthreads and block until shutdown + join. */
int32_t oxide_blood_php_run_pool(
    uint64_t pool_handle,
    oxide_blood_wake_fn wake_cb,
    void *wake_ctx
);

/* Block until all `workers` have booted worker.php and signaled ready (or timeout_secs elapses). */
int32_t oxide_blood_php_wait_ready(uint64_t pool_handle, uint64_t timeout_secs);

/* Non-blocking lock-free submit directly into shard_idx's Vyukov MPMC ring.
 * `req_flags`: bitmask of OXIDE_REQ_FLAG_*.
 * `remote_addr` may be empty (falls back to 127.0.0.1).
 * `x_request_id` may be empty (if non-empty, echoed as `X-Request-Id` on response).
 * Returns 0 on success, -2 if overloaded/full, -1 if closing/invalid.
 */
int32_t oxide_blood_php_submit_async(
    uint64_t pool_handle,
    uint32_t shard_idx,
    uint32_t conn_slot,
    uint32_t conn_gen,
    uint64_t req_id,
    const uint8_t *method,
    size_t method_len,
    const uint8_t *uri,
    size_t uri_len,
    size_t path_len,
    const uint8_t *remote_addr,
    size_t remote_addr_len,
    const uint8_t *x_request_id,
    size_t x_request_id_len,
    const uint8_t *raw_headers,
    size_t raw_headers_len,
    const uint8_t *body,
    size_t body_len,
    int32_t req_flags
);

/* 1 while at least one PHP worker is serving (or the pool lost its last one only moments ago). */
int32_t oxide_blood_php_healthy(uint64_t pool_handle);

/* Streaming responses. poll_wire_batch reports a stream job (bit 48, handle in word 3) every time it
 * has something new; the reactor then pumps it to the socket. Both functions must be called from the
 * thread that owns the job's shard. */
int32_t oxide_blood_php_stream_pump(
    uint64_t pool_handle,
    uint64_t job_handle,
    int32_t fd,
    const uint8_t *date_hdr,
    size_t date_hdr_len,
    int32_t force_close
);
void oxide_blood_php_stream_close(uint64_t pool_handle, uint64_t job_handle);

/* Fast lock-free check whether shard_idx has completed responses waiting. */
int32_t oxide_blood_php_has_done(uint64_t pool_handle, uint32_t shard_idx);

/* Dekker-safe sleep arm: returns 1 if truly empty & armed, 0 if completions arrived. */
int32_t oxide_blood_php_arm_if_empty(uint64_t pool_handle, uint32_t shard_idx);

/* Disarm reactor_armed immediately on wakeup. */
void oxide_blood_php_disarm(uint64_t pool_handle, uint32_t shard_idx);

/* Mark shard_idx as closed. */
void oxide_blood_php_close_shard(uint64_t pool_handle, uint32_t shard_idx);

/* Lock-free batch pop + ZERO-COPY HTTP/1.1 wire response formatter!
 * Writes 4 u64 words per popped item into `out_meta[i*4 .. i*4+3]`:
 *   [0] = (uint64_t)conn_slot | ((uint64_t)conn_gen << 32)
 *   [1] = (wire_off & 0xFFFFFFFF) | ((uint64_t)resp_status << 32)
 *       | ((uint64_t)(is_stream ? 1 : 0) << 48)
 *       | ((uint64_t)(did_compress ? 1 : 0) << 49)
 *       | ((uint64_t)(is_cacheable ? 1 : 0) << 50)
 *       | ((uint64_t)(enc_flag & 3) << 51)
 *       | ((uint64_t)(is_head ? 1 : 0) << 53)
 *       | ((uint64_t)(close_after ? 1 : 0) << 63)
 *   [2] = wire_len (actual wire bytes in out_wire, or exact needed bytes if overflow)
 *   [3] = deferred_job_handle (0 if formatted inline into out_wire and recycled!);
 *         for a stream: the handle to pass to oxide_blood_php_stream_pump / _stream_close
 */
uint64_t oxide_blood_php_poll_wire_batch(
    uint64_t pool_handle,
    uint32_t shard_idx,
    uint64_t max_items,
    const uint8_t *date_hdr,
    size_t date_hdr_len,
    int32_t force_close,
    uint64_t *out_meta,
    size_t out_meta_len,
    uint8_t *out_wire,
    size_t out_wire_cap
);

/* Format an overflow async job into an exact-sized wire buffer and recycle the job slot. */
uint64_t oxide_blood_php_format_overflow_wire(
    uint64_t pool_handle,
    uint64_t job_handle,
    const uint8_t *date_hdr,
    size_t date_hdr_len,
    int32_t force_close,
    uint8_t *out_wire,
    size_t out_wire_cap
);

/* Inspect exact sizes [ct_len, cache_hdr_len, raw_body_len] of a deferred cacheable job. */
void oxide_blood_php_cache_job_sizes(
    uint64_t job_handle,
    uint64_t *out_sizes,
    size_t out_sizes_len
);

/* Copy ct, headers, and raw body from a deferred cacheable job and recycle the job slot. */
void oxide_blood_php_take_cache_job(
    uint64_t pool_handle,
    uint64_t job_handle,
    uint8_t *out_ct,
    size_t out_ct_cap,
    uint8_t *out_headers,
    size_t out_headers_cap,
    uint8_t *out_body,
    size_t out_body_cap
);

/* Current number of in-flight async PHP requests across all shards. */
uint64_t oxide_blood_php_in_flight(uint64_t pool_handle);

/* Read aggregated pool stats into out_stats (len >= 10):
 * [0]=php_reqs, [1]=active_workers, [2]=recycles, [3]=gc_runs,
 * [4]=cur_mem, [5]=peak_mem, [6]=compressed, [7]=async_io_ops,
 * [8]=worker_restarts, [9]=worker_max_mem
 */
void oxide_blood_php_stats(uint64_t pool_handle, uint64_t *out_stats, size_t out_stats_len);

/* ---------------- AMQP Consumer & Publisher Pool FFI ---------------- */

int32_t oxide_blood_php_init_amqp_publisher(
    uint64_t pool_handle,
    const uint8_t *url,
    size_t url_len,
    uint16_t heartbeat_secs,
    uint64_t conn_timeout_secs,
    uint64_t pub_timeout_secs,
    int32_t queue_type
);

int32_t oxide_blood_php_init_amqp_consumer(
    uint64_t pool_handle,
    const uint8_t *url,
    size_t url_len,
    const uint8_t *queues_csv,
    size_t queues_csv_len,
    const uint8_t *consumer_tag,
    size_t consumer_tag_len,
    const uint8_t *exchange,
    size_t exchange_len,
    const uint8_t *routing_keys_csv,
    size_t routing_keys_csv_len,
    const uint8_t *dlx,
    size_t dlx_len,
    uint16_t prefetch,
    uint16_t heartbeat_secs,
    uint64_t conn_timeout_secs,
    int32_t declare_queue,
    int32_t queue_type,
    int32_t exchange_type,
    int32_t on_error,
    int32_t on_timeout,
    uint64_t max_redeliveries,
    uint64_t reconnect_min_ms,
    uint64_t reconnect_max_ms,
    uint64_t drain_timeout_secs
);

int32_t oxide_blood_php_start_amqp_consumer(uint64_t pool_handle);
void oxide_blood_php_stop_amqp_consumer(uint64_t pool_handle);
void oxide_blood_php_amqp_stats(uint64_t pool_handle, uint64_t *out_stats, size_t out_stats_len);
uint64_t oxide_blood_php_amqp_redacted_url(uint64_t pool_handle, uint8_t *out_buf, size_t out_cap);

/* ---------------- OS Helpers (UDS, peer IP, safe static realpath, compression) ---------------- */

int32_t oxide_blood_unix_listen(const uint8_t *path, size_t path_len, int32_t backlog);
void oxide_blood_unix_unlink(const uint8_t *path, size_t path_len);
int32_t oxide_blood_accept_fd(
    int32_t listen_fd,
    int32_t is_unix,
    uint8_t *out_ip,
    size_t out_ip_cap,
    uint64_t *out_meta,
    size_t out_meta_len
);
/* Returns 1 if safe regular file inside root (writes out_meta[0]=resolved_len, [1]=size, [2]=mtime_sec), 0 otherwise. */
int32_t oxide_blood_static_resolve(
    const uint8_t *root,
    size_t root_len,
    const uint8_t *req_path,
    size_t req_path_len,
    uint8_t *out_resolved,
    size_t out_resolved_cap,
    uint64_t *out_meta,
    size_t out_meta_len
);
/* Read exact byte range [offset, offset + dst_cap) from a resolved static file via pread(). */
int64_t oxide_blood_static_pread(
    const uint8_t *path,
    size_t path_len,
    uint64_t offset,
    uint8_t *dst,
    size_t dst_cap
);
/* Open a file previously approved by oxide_blood_static_resolve. Returns an fd or -1. */
int32_t oxide_blood_static_open(const uint8_t *path, size_t path_len);
/* sendfile() up to 1 MiB of [offset, offset + len). Returns bytes sent, 0 if the socket is full, -1 on error. */
int64_t oxide_blood_send_file(int32_t sock_fd, int32_t file_fd, uint64_t offset, uint64_t len);
uint64_t oxide_blood_compress_buf(
    int32_t enc_flag,
    const uint8_t *src,
    size_t src_len,
    uint8_t *dst,
    size_t dst_cap
);

/* Read current process RSS in bytes from /proc/self/statm */
uint64_t oxide_blood_process_rss_bytes(void);

/* Signal all PHP workers to exit cleanly (call before joining worker tasks). */
void oxide_blood_php_begin_shutdown(uint64_t pool_handle);

/* Tear down libphp and free all pool resources (call after all worker tasks have exited). */
void oxide_blood_php_destroy(uint64_t pool_handle);

#ifdef __cplusplus
}
#endif

#endif /* BLOOD_PHP_HOST_H */
