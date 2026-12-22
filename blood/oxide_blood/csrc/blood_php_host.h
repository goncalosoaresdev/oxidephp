#ifndef BLOOD_PHP_HOST_H
#define BLOOD_PHP_HOST_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Copy embedded libphp version string into out_buf (up to out_cap). Returns length written. */
uint64_t oxide_blood_php_version(uint8_t *out_buf, size_t out_cap);

/* Start a ZTS libphp worker pool with dedicated OS threads.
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

/* Execute one HTTP request on the PHP worker pool.
 *
 * Fast path: if response headers/body fit into out_ct/out_headers/out_body, copies directly,
 * frees internal result, and returns 0.
 * Overflow path: if any output buffer is too small, stores a non-zero result handle in
 * out_meta[5] and returns 1; caller must allocate exact sizes from out_meta[1..3] and call
 * oxide_blood_php_take_result(handle, ...).
 * Error path: returns <0 (e.g. -1 pool closed, -2 queue full, -3 worker failed).
 *
 * out_meta (len >= 6):
 *   [0] = HTTP status code
 *   [1] = content_type_len
 *   [2] = headers_len ("Name: Value\r\n" lines excluding Content-Type/Content-Length/Transfer-Encoding)
 *   [3] = body_len
 *   [4] = flags (bit 0 = is_stream)
 *   [5] = overflow result handle (0 if already copied on fast path)
 */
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

/* Drain and free an overflow result handle returned via out_meta[5]. Returns 0 on success. */
int32_t oxide_blood_php_take_result(
    uint64_t result_handle,
    uint8_t *out_ct,
    size_t out_ct_cap,
    uint8_t *out_headers,
    size_t out_headers_cap,
    uint8_t *out_body,
    size_t out_body_cap
);

/* Read pool stats into out_stats (len >= 6):
 *   [0] = php_requests
 *   [1] = active_workers
 *   [2] = worker_recycles
 *   [3] = gc_runs
 *   [4] = current_php_memory_bytes
 *   [5] = peak_php_memory_bytes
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
