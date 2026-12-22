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

/* Copy embedded libphp version string into out_buf (up to out_cap). Returns length written. */
uint64_t oxide_blood_php_version(uint8_t *out_buf, size_t out_cap);

/* Start a ZTS libphp worker pool with dedicated OS threads and per-shard async completion rings.
 * Returns opaque pool handle (>0) on success, or 0 on failure.
 */
uint64_t oxide_blood_php_start(
    const uint8_t *script_path,
    size_t script_path_len,
    const uint8_t *ini_entries,
    size_t ini_entries_len,
    uint32_t workers,
    uint32_t queue_cap,
    uint64_t max_requests,
    uint64_t max_memory_mb,
    uint64_t gc_interval,
    uint64_t request_timeout_secs,
    int32_t expose_errors
);

/* ---------------- Direct 1-Hop Async WorkerLane API ---------------- */

/* Non-blocking submit from HTTP reactor thread directly into ZTS PHP worker queue.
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
    const uint8_t *path,
    size_t path_len,
    const uint8_t *query,
    size_t query_len,
    const uint8_t *remote_addr,
    size_t remote_addr_len,
    const uint8_t *raw_headers,
    size_t raw_headers_len,
    const uint8_t *body,
    size_t body_len,
    int32_t enc_flag
);

/* Block until shard_idx has a coalesced completion wake event.
 * Returns 1 when reactor should be woken, 0 when shard is closed.
 */
int32_t oxide_blood_php_wait_shard(uint64_t pool_handle, uint32_t shard_idx);

/* Close a shard's wake relay so oxide_blood_php_wait_shard exits cleanly. */
void oxide_blood_php_close_shard(uint64_t pool_handle, uint32_t shard_idx);

/* Non-blocking poll of one completed async PHP response on shard_idx.
 * Returns:
 *   0 = queue empty (and re-arms edge-triggered wake)
 *   1 = popped into fast buffers (job slot already recycled!)
 *   2 = popped, but body/headers exceeded fast buffers; out_meta[7] holds job handle for
 *       oxide_blood_php_take_async_job(pool, handle, ...)
 *
 * out_meta (len >= 8):
 *   [0] = conn_slot
 *   [1] = conn_gen
 *   [2] = HTTP status
 *   [3] = content_type_len
 *   [4] = headers_len
 *   [5] = body_len
 *   [6] = flags (bit 0 = is_stream, bit 1 = did_compress)
 *   [7] = overflow job handle (0 when return == 1)
 */
int32_t oxide_blood_php_poll_done(
    uint64_t pool_handle,
    uint32_t shard_idx,
    uint64_t *out_meta,
    size_t out_meta_len,
    uint8_t *out_ct,
    size_t out_ct_cap,
    uint8_t *out_headers,
    size_t out_headers_cap,
    uint8_t *out_body,
    size_t out_body_cap
);

/* Copy an overflow async job into exact-sized buffers and recycle the job slot. */
int32_t oxide_blood_php_take_async_job(
    uint64_t pool_handle,
    uint64_t job_handle,
    uint8_t *out_ct,
    size_t out_ct_cap,
    uint8_t *out_headers,
    size_t out_headers_cap,
    uint8_t *out_body,
    size_t out_body_cap
);

/* Current number of in-flight async PHP requests. */
uint64_t oxide_blood_php_in_flight(uint64_t pool_handle);

/* ---------------- Synchronous Execute API (used for inline cache-miss fills) ---------------- */

int32_t oxide_blood_php_execute(
    uint64_t pool_handle,
    const uint8_t *method,
    size_t method_len,
    const uint8_t *uri,
    size_t uri_len,
    const uint8_t *path,
    size_t path_len,
    const uint8_t *query,
    size_t query_len,
    const uint8_t *remote_addr,
    size_t remote_addr_len,
    const uint8_t *raw_headers,
    size_t raw_headers_len,
    const uint8_t *body,
    size_t body_len,
    uint64_t *out_meta,
    size_t out_meta_len,
    uint8_t *out_ct,
    size_t out_ct_cap,
    uint8_t *out_headers,
    size_t out_headers_cap,
    uint8_t *out_body,
    size_t out_body_cap
);

int32_t oxide_blood_php_take_result(
    uint64_t result_handle,
    uint8_t *out_ct,
    size_t out_ct_cap,
    uint8_t *out_headers,
    size_t out_headers_cap,
    uint8_t *out_body,
    size_t out_body_cap
);

/* Read pool stats into out_stats (len >= 7):
 *   [0] = php_requests
 *   [1] = active_workers
 *   [2] = worker_recycles
 *   [3] = gc_runs
 *   [4] = current_php_memory_bytes
 *   [5] = peak_php_memory_bytes
 *   [6] = compressed_responses
 */
void oxide_blood_php_stats(uint64_t pool_handle, uint64_t *out_stats, size_t out_stats_len);

/* Read current process RSS in bytes from /proc/self/statm (0 if unavailable). */
uint64_t oxide_blood_process_rss_bytes(void);

/* Gracefully stop all worker threads and shut down libphp. */
void oxide_blood_php_shutdown(uint64_t pool_handle);

#ifdef __cplusplus
}
#endif

#endif /* BLOOD_PHP_HOST_H */
