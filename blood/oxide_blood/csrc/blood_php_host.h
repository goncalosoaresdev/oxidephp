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

typedef void (*oxide_blood_wake_fn)(void *ctx, uint32_t shard_idx);

/* Copy embedded libphp version string into out_buf (up to out_cap). Returns length written. */
uint64_t oxide_blood_php_version(uint8_t *out_buf, size_t out_cap);

/* Initialize embedded ZTS libphp runtime and per-shard pools (does NOT spawn pthreads;
 * workers are run directly on Blood OS threads via oxide_blood_php_run_worker).
 */
uint64_t oxide_blood_php_pool_create(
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

/* Spawn all `workers` ZTS libphp worker pthreads and block until shutdown + join.
 * When a shard transitions from armed->signaled, workers invoke `wake_cb(wake_ctx, shard_idx)`
 * directly (after releasing all C locks), eliminating wake-relay threads completely!
 */
int32_t oxide_blood_php_run_pool(
    uint64_t pool_handle,
    oxide_blood_wake_fn wake_cb,
    void *wake_ctx
);

/* Block until all `workers` have booted worker.php and signaled ready (or timeout_secs elapses).
 * Returns 0 if all workers are ready, -1 on failure or timeout.
 */
int32_t oxide_blood_php_wait_ready(uint64_t pool_handle, uint64_t timeout_secs);

/* Non-blocking submit directly into shard_idx's local submission ring.
 * Parses wire headers in-place on the HTTP reactor thread so PHP workers skip header parsing.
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
 * Returns 1 if drain_into should poll, 0 if definitely empty and already armed.
 */
int32_t oxide_blood_php_has_done(uint64_t pool_handle, uint32_t shard_idx);

/* Mark shard_idx as closed so late completions drop cleanly without waking a dead reactor. */
void oxide_blood_php_close_shard(uint64_t pool_handle, uint32_t shard_idx);

/* Pop up to `max_items` completed jobs from shard_idx in ONE single mutex lock. */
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

/* Current number of in-flight async PHP requests across all shards. */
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

/* Read aggregated pool stats into out_stats (len >= 7) */
void oxide_blood_php_stats(uint64_t pool_handle, uint64_t *out_stats, size_t out_stats_len);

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
