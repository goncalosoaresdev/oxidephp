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

/* Start a ZTS libphp worker pool with per-shard partitioned queues, work-stealing,
 * hybrid spin-before-sleep, and thread-local libzstd/zlib compression.
 */
uint64_t oxide_blood_php_start(
    const uint8_t *script_path,
    size_t script_path_len,
    const uint8_t *ini_entries,
    size_t ini_entries_len,
    uint32_t workers,
    uint32_t num_shards,
    uint64_t max_requests,
    uint64_t max_memory_mb,
    uint64_t gc_interval,
    uint64_t request_timeout_secs,
    int32_t expose_errors
);

/* Non-blocking submit directly into shard_idx's local submission ring.
 * `has_accept_enc`: 1 if `Accept-Encoding` header is present (from `RequestHead.header_mask`),
 *                   0 to skip Accept-Encoding parsing completely.
 * `path_len`: byte length of path prefix inside `uri` (query starts at path_len + 1 if present).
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
    const uint8_t *raw_headers,
    size_t raw_headers_len,
    const uint8_t *body,
    size_t body_len,
    int32_t has_accept_enc
);

/* Fast lock-free check whether shard_idx has completed responses waiting (or needs re-arming).
 * Returns 1 if drain_into should poll, 0 if definitely empty and already armed (zero-alloc fast skip!).
 */
int32_t oxide_blood_php_has_done(uint64_t pool_handle, uint32_t shard_idx);

/* Block (with short hybrid spin) until shard_idx has a coalesced completion wake event.
 * Returns 1 when reactor should be woken, 0 when shard is closed.
 */
int32_t oxide_blood_php_wait_shard(uint64_t pool_handle, uint32_t shard_idx);

/* Close a shard's wake relay so oxide_blood_php_wait_shard exits cleanly. */
void oxide_blood_php_close_shard(uint64_t pool_handle, uint32_t shard_idx);

/* Pop up to `max_items` completed jobs from shard_idx in ONE single mutex lock!
 *
 * For each popped item i (0..count-1), writes 8 u64 words into `out_meta[i*8 .. i*8+7]`:
 *   [0] = conn_slot
 *   [1] = conn_gen
 *   [2] = HTTP status
 *   [3] = ct_off   (offset inside out_blob, or 0 if overflow)
 *   [4] = ct_len
 *   [5] = hdr_off  (offset inside out_blob) | (hdr_len << 32)
 *   [6] = body_off (offset inside out_blob) | (body_len << 32)
 *   [7] = overflow job handle (0 if packed inline into out_blob and already recycled!)
 *
 * When the queue becomes empty, atomically re-arms `reactor_armed = 1` before returning.
 * Returns number of items popped (0..max_items).
 */
uint64_t oxide_blood_php_poll_batch(
    uint64_t pool_handle,
    uint32_t shard_idx,
    uint64_t max_items,
    uint64_t *out_meta,
    size_t out_meta_len,
    uint8_t *out_blob,
    size_t out_blob_cap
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

/* Synchronous Execute API (used for inline cache-miss fills) */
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

/* Read pool stats into out_stats (len >= 7) */
void oxide_blood_php_stats(uint64_t pool_handle, uint64_t *out_stats, size_t out_stats_len);

/* Read current process RSS in bytes from /proc/self/statm */
uint64_t oxide_blood_process_rss_bytes(void);

/* Gracefully stop all worker threads and shut down libphp. */
void oxide_blood_php_shutdown(uint64_t pool_handle);

#ifdef __cplusplus
}
#endif

#endif /* BLOOD_PHP_HOST_H */
