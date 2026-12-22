#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "blood_php_host.h"
#include "sapi_bridge.h"

#include <ctype.h>
#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

typedef struct {
    uint16_t status;
    uint8_t is_stream;
    char *ct;
    size_t ct_len;
    char *headers;
    size_t headers_len;
    size_t headers_cap;
    uint8_t *body;
    size_t body_len;
    size_t body_cap;
} PhpResultBuf;

typedef struct {
    /* Request fields (borrowed from caller's stack/slices until job completes) */
    const uint8_t *method;
    size_t method_len;
    const uint8_t *uri;
    size_t uri_len;
    const uint8_t *path;
    size_t path_len;
    const uint8_t *query;
    size_t query_len;
    const uint8_t *remote_addr;
    size_t remote_addr_len;
    const uint8_t *raw_headers;
    size_t raw_headers_len;
    const uint8_t *body;
    size_t body_len;

    /* Synchronization for synchronous caller wakeup */
    pthread_mutex_t done_mu;
    pthread_cond_t done_cv;
    int done;    /* 0 = pending, 1 = ok, -1 = error */

    /* Result ownership: transferred to caller on completion */
    PhpResultBuf *result;
} PhpJob;

typedef struct BloodPhpPool BloodPhpPool;

typedef struct {
    BloodPhpPool *pool;
    uint32_t worker_id;
    uint64_t requests_on_worker;
    int ready_signaled;

    PhpJob *current_job;
    PhpResultBuf *active_result;
    int response_sent;
    int request_counted;

    /* Reusable parsed-header staging for zero-alloc per-request C handoff */
    RuntimeHeader hdr_buf[64];
    char hdr_name_arena[4096];
    RuntimeHeader srv_buf[80];
    char srv_name_arena[4096];
} BloodWorkerCtx;

struct BloodPhpPool {
    char *script_path;
    uint32_t num_workers;
    uint64_t max_requests;
    uint64_t max_memory_bytes;
    uint64_t gc_interval;
    RuntimeWorkerOptions worker_opts;

    /* Bounded FIFO ring buffer of PhpJob* */
    pthread_mutex_t q_mu;
    pthread_cond_t q_not_empty;
    PhpJob **q_items;
    uint32_t q_cap;
    uint32_t q_head;
    uint32_t q_tail;
    uint32_t q_len;
    int closing;

    /* Startup readiness barrier */
    pthread_mutex_t ready_mu;
    pthread_cond_t ready_cv;
    uint32_t ready_count;
    uint32_t failed_count;

    /* Atomic telemetry */
    _Atomic uint64_t php_requests;
    _Atomic uint64_t active_workers;
    _Atomic uint64_t worker_recycles;
    _Atomic uint64_t gc_runs;
    _Atomic uint64_t peak_php_memory_bytes;
    _Atomic uint64_t *worker_memory_bytes;

    pthread_t *threads;
    BloodWorkerCtx *ctxs;
};

static void result_buf_free(PhpResultBuf *r) {
    if (!r) return;
    free(r->ct);
    free(r->headers);
    free(r->body);
    free(r);
}

static bool ascii_ieq(const char *a, size_t a_len, const char *b) {
    size_t b_len = strlen(b);
    if (a_len != b_len) return false;
    for (size_t i = 0; i < a_len; i++) {
        if (tolower((unsigned char)a[i]) != tolower((unsigned char)b[i])) {
            return false;
        }
    }
    return true;
}

static void result_buf_append_bytes(uint8_t **buf, size_t *len, size_t *cap, const uint8_t *src, size_t n) {
    if (n == 0) return;
    if (*len + n > *cap) {
        size_t new_cap = (*cap == 0) ? 4096 : (*cap * 2);
        while (new_cap < *len + n) {
            new_cap *= 2;
        }
        uint8_t *grown = (uint8_t *)realloc(*buf, new_cap);
        if (!grown) return;
        *buf = grown;
        *cap = new_cap;
    }
    memcpy(*buf + *len, src, n);
    *len += n;
}

static void result_buf_set_headers(PhpResultBuf *r, const RuntimeHeader *headers, size_t headers_len) {
    if (!headers || headers_len == 0) return;

    /* Pre-size headers buffer generously in one allocation */
    size_t est = 0;
    for (size_t i = 0; i < headers_len; i++) {
        if (!headers[i].name || !headers[i].value) continue;
        est += headers[i].name_len + headers[i].value_len + 4;
    }
    if (est > 0) {
        r->headers = (char *)malloc(est + 1);
        r->headers_cap = r->headers ? (est + 1) : 0;
        r->headers_len = 0;
    }

    for (size_t i = 0; i < headers_len; i++) {
        const char *name = headers[i].name;
        size_t nlen = headers[i].name_len;
        const char *val = headers[i].value;
        size_t vlen = headers[i].value_len;
        if (!name || !val || nlen == 0) continue;

        /* Skip framing headers that pkg/http manages itself */
        if (ascii_ieq(name, nlen, "content-length") ||
            ascii_ieq(name, nlen, "transfer-encoding") ||
            ascii_ieq(name, nlen, "connection")) {
            continue;
        }

        if (ascii_ieq(name, nlen, "content-type")) {
            free(r->ct);
            r->ct = (char *)malloc(vlen + 1);
            if (r->ct) {
                memcpy(r->ct, val, vlen);
                r->ct[vlen] = '\0';
                r->ct_len = vlen;
            }
            continue;
        }

        /* Reject CR/LF in header names or values */
        bool bad = false;
        for (size_t j = 0; j < nlen; j++) {
            if (name[j] == '\r' || name[j] == '\n' || name[j] == '\0') { bad = true; break; }
        }
        for (size_t j = 0; !bad && j < vlen; j++) {
            if (val[j] == '\r' || val[j] == '\n' || val[j] == '\0') { bad = true; break; }
        }
        if (bad || !r->headers) continue;

        size_t need = nlen + 2 + vlen + 2;
        if (r->headers_len + need > r->headers_cap) {
            size_t new_cap = (r->headers_cap + need) * 2;
            char *grown = (char *)realloc(r->headers, new_cap);
            if (!grown) continue;
            r->headers = grown;
            r->headers_cap = new_cap;
        }
        memcpy(r->headers + r->headers_len, name, nlen);
        r->headers_len += nlen;
        r->headers[r->headers_len++] = ':';
        r->headers[r->headers_len++] = ' ';
        memcpy(r->headers + r->headers_len, val, vlen);
        r->headers_len += vlen;
        r->headers[r->headers_len++] = '\r';
        r->headers[r->headers_len++] = '\n';
    }
}

/* Parse raw HTTP/1.1 wire headers ("Name: Value\r\n...") into lowercase RuntimeHeader slots. */
static size_t parse_raw_wire_headers(
    const uint8_t *raw,
    size_t raw_len,
    RuntimeHeader *dst,
    size_t dst_cap,
    char *name_arena,
    size_t name_arena_cap
) {
    size_t count = 0;
    size_t arena_used = 0;
    size_t pos = 0;

    while (pos < raw_len && count < dst_cap) {
        size_t line_start = pos;
        while (pos < raw_len && raw[pos] != '\n') {
            pos++;
        }
        size_t line_end = pos;
        if (pos < raw_len && raw[pos] == '\n') {
            pos++;
        }
        if (line_end > line_start && raw[line_end - 1] == '\r') {
            line_end--;
        }
        if (line_end == line_start) {
            continue;
        }

        size_t colon = line_start;
        while (colon < line_end && raw[colon] != ':') {
            colon++;
        }
        if (colon == line_start || colon >= line_end) {
            continue;
        }

        size_t nlen = colon - line_start;
        if (arena_used + nlen > name_arena_cap) {
            break;
        }
        char *lower_name = name_arena + arena_used;
        for (size_t i = 0; i < nlen; i++) {
            unsigned char c = raw[line_start + i];
            lower_name[i] = (c >= 'A' && c <= 'Z') ? (char)(c + 32) : (char)c;
        }
        arena_used += nlen;

        size_t vstart = colon + 1;
        while (vstart < line_end && (raw[vstart] == ' ' || raw[vstart] == '\t')) {
            vstart++;
        }
        size_t vend = line_end;
        while (vend > vstart && (raw[vend - 1] == ' ' || raw[vend - 1] == '\t')) {
            vend--;
        }

        dst[count].name = lower_name;
        dst[count].name_len = nlen;
        dst[count].value = (const char *)(raw + vstart);
        dst[count].value_len = vend - vstart;
        count++;
    }

    return count;
}

static void signal_worker_ready(BloodWorkerCtx *w) {
    if (w->ready_signaled) return;
    w->ready_signaled = 1;
    BloodPhpPool *p = w->pool;
    pthread_mutex_lock(&p->ready_mu);
    p->ready_count++;
    pthread_cond_broadcast(&p->ready_cv);
    pthread_mutex_unlock(&p->ready_mu);
}

static void finish_current_job(BloodWorkerCtx *w, int status_code) {
    PhpJob *job = w->current_job;
    if (!job) return;
    w->current_job = NULL;
    PhpResultBuf *res = w->active_result;
    w->active_result = NULL;

    pthread_mutex_lock(&job->done_mu);
    job->result = res;
    job->done = status_code;
    pthread_cond_signal(&job->done_cv);
    pthread_mutex_unlock(&job->done_mu);
}

/* ---------------- SAPI Bridge Callbacks (called on ZTS PHP worker thread) ---------------- */

static int cb_next_request(void *ctx, int needs_laravel_hydration, RuntimeCRequest *out_req) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    BloodPhpPool *p = w->pool;

    signal_worker_ready(w);

    /* Ensure any previous job without response is finalized */
    if (w->current_job) {
        finish_current_job(w, -1);
    }

    pthread_mutex_lock(&p->q_mu);
    while (p->q_len == 0 && !p->closing) {
        pthread_cond_wait(&p->q_not_empty, &p->q_mu);
    }
    if (p->q_len == 0 && p->closing) {
        pthread_mutex_unlock(&p->q_mu);
        return 0; /* Graceful shutdown */
    }
    PhpJob *job = p->q_items[p->q_head];
    p->q_head = (p->q_head + 1) % p->q_cap;
    p->q_len--;
    pthread_mutex_unlock(&p->q_mu);

    w->current_job = job;
    w->active_result = NULL;
    w->response_sent = 0;
    w->request_counted = 0;

    memset(out_req, 0, sizeof(*out_req));
    out_req->method = (const char *)job->method;
    out_req->method_len = job->method_len;
    out_req->uri = (const char *)job->uri;
    out_req->uri_len = job->uri_len;
    out_req->path = (const char *)job->path;
    out_req->path_len = job->path_len;
    out_req->query = (const char *)job->query;
    out_req->query_len = job->query_len;
    out_req->body = (const char *)job->body;
    out_req->body_len = job->body_len;
    out_req->remote_addr = (const char *)job->remote_addr;
    out_req->remote_addr_len = job->remote_addr_len;

    size_t hdr_count = parse_raw_wire_headers(
        job->raw_headers,
        job->raw_headers_len,
        w->hdr_buf,
        64,
        w->hdr_name_arena,
        sizeof(w->hdr_name_arena)
    );

    if (!needs_laravel_hydration) {
        out_req->headers = w->hdr_buf;
        out_req->headers_len = hdr_count;
    } else {
        /* Basic CGI SERVER vars hydration for Laravel compatibility */
        size_t s = 0;
        size_t arena_used = 0;
        #define PUSH_SRV(k, v, vl) do { \
            if (s < 80) { \
                w->srv_buf[s].name = (k); \
                w->srv_buf[s].name_len = sizeof(k) - 1; \
                w->srv_buf[s].value = (const char *)(v); \
                w->srv_buf[s].value_len = (vl); \
                s++; \
            } \
        } while (0)
        PUSH_SRV("REQUEST_METHOD", job->method, job->method_len);
        PUSH_SRV("REQUEST_URI", job->uri, job->uri_len);
        PUSH_SRV("PATH_INFO", job->path, job->path_len);
        PUSH_SRV("QUERY_STRING", job->query, job->query_len);
        PUSH_SRV("REMOTE_ADDR", job->remote_addr, job->remote_addr_len);
        PUSH_SRV("SERVER_PROTOCOL", "HTTP/1.1", 8);
        PUSH_SRV("SERVER_NAME", "localhost", 9);
        PUSH_SRV("SERVER_PORT", "8080", 4);
        PUSH_SRV("SCRIPT_NAME", "/index.php", 10);
        PUSH_SRV("PHP_SELF", "/index.php", 10);
        #undef PUSH_SRV

        for (size_t i = 0; i < hdr_count && s < 80; i++) {
            size_t nlen = w->hdr_buf[i].name_len;
            if (arena_used + 5 + nlen > sizeof(w->srv_name_arena)) break;
            char *dst_name = w->srv_name_arena + arena_used;
            memcpy(dst_name, "HTTP_", 5);
            for (size_t j = 0; j < nlen; j++) {
                char c = w->hdr_buf[i].name[j];
                dst_name[5 + j] = (c == '-') ? '_' : (char)toupper((unsigned char)c);
            }
            arena_used += 5 + nlen;
            w->srv_buf[s].name = dst_name;
            w->srv_buf[s].name_len = 5 + nlen;
            w->srv_buf[s].value = w->hdr_buf[i].value;
            w->srv_buf[s].value_len = w->hdr_buf[i].value_len;
            s++;
        }
        out_req->server_vars = w->srv_buf;
        out_req->server_vars_len = s;
    }

    return 1;
}

static void cb_send_response(
    void *ctx,
    uint16_t status,
    const RuntimeHeader *headers,
    size_t headers_len,
    const uint8_t *body,
    size_t body_len
) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (!w->current_job) return;

    PhpResultBuf *r = (PhpResultBuf *)calloc(1, sizeof(PhpResultBuf));
    if (r) {
        r->status = status;
        r->is_stream = 0;
        result_buf_set_headers(r, headers, headers_len);
        if (body && body_len > 0) {
            r->body = (uint8_t *)malloc(body_len);
            if (r->body) {
                memcpy(r->body, body, body_len);
                r->body_len = body_len;
                r->body_cap = body_len;
            }
        }
    }
    w->active_result = r;
    w->response_sent = 1;
    w->request_counted = 1;
    atomic_fetch_add_explicit(&w->pool->php_requests, 1, memory_order_relaxed);

    /* Early response flush: unblock the HTTP worker thread BEFORE PHP after_request/GC runs */
    finish_current_job(w, r ? 1 : -1);
}

static int cb_start_stream(
    void *ctx,
    uint16_t status,
    const RuntimeHeader *headers,
    size_t headers_len
) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (!w->current_job) return 0;

    PhpResultBuf *r = (PhpResultBuf *)calloc(1, sizeof(PhpResultBuf));
    if (!r) return 0;
    r->status = status;
    r->is_stream = 1;
    result_buf_set_headers(r, headers, headers_len);
    w->active_result = r;
    w->response_sent = 1;
    return 1;
}

static int cb_send_chunk(void *ctx, const uint8_t *chunk, size_t chunk_len) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (!w->active_result) return 0;
    if (chunk && chunk_len > 0) {
        result_buf_append_bytes(
            &w->active_result->body,
            &w->active_result->body_len,
            &w->active_result->body_cap,
            chunk,
            chunk_len
        );
    }
    return 1;
}

static void cb_finish_stream(void *ctx) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (!w->request_counted) {
        w->request_counted = 1;
        atomic_fetch_add_explicit(&w->pool->php_requests, 1, memory_order_relaxed);
    }
    finish_current_job(w, w->active_result ? 1 : -1);
}

static int cb_after_request(void *ctx, size_t memory_bytes) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    BloodPhpPool *p = w->pool;

    if (!w->response_sent && w->current_job) {
        PhpResultBuf *r = (PhpResultBuf *)calloc(1, sizeof(PhpResultBuf));
        if (r) {
            r->status = 500;
            const char *msg = "PHP worker returned no response";
            r->body_len = strlen(msg);
            r->body = (uint8_t *)malloc(r->body_len);
            if (r->body) memcpy(r->body, msg, r->body_len);
        }
        w->active_result = r;
        finish_current_job(w, r ? 1 : -1);
    }

    if (!w->request_counted) {
        w->request_counted = 1;
        atomic_fetch_add_explicit(&p->php_requests, 1, memory_order_relaxed);
    }

    atomic_store_explicit(&p->worker_memory_bytes[w->worker_id], (uint64_t)memory_bytes, memory_order_relaxed);
    uint64_t prev_peak = atomic_load_explicit(&p->peak_php_memory_bytes, memory_order_relaxed);
    while ((uint64_t)memory_bytes > prev_peak) {
        if (atomic_compare_exchange_weak_explicit(
                &p->peak_php_memory_bytes,
                &prev_peak,
                (uint64_t)memory_bytes,
                memory_order_relaxed,
                memory_order_relaxed)) {
            break;
        }
    }

    w->requests_on_worker++;
    int flags = RUNTIME_AFTER_CONTINUE;

    if ((p->max_requests > 0 && w->requests_on_worker >= p->max_requests) ||
        (p->max_memory_bytes > 0 && (uint64_t)memory_bytes >= p->max_memory_bytes)) {
        w->requests_on_worker = 0;
        atomic_fetch_add_explicit(&p->worker_recycles, 1, memory_order_relaxed);
        flags |= RUNTIME_AFTER_RECYCLE;
    } else if (p->gc_interval > 0 && (w->requests_on_worker % p->gc_interval) == 0) {
        atomic_fetch_add_explicit(&p->gc_runs, 1, memory_order_relaxed);
        flags |= RUNTIME_AFTER_GC;
    }

    return flags;
}

static void cb_log_message(void *ctx, const char *message, size_t len) {
    (void)ctx;
    if (message && len > 0) {
        fprintf(stderr, "[php] %.*s\n", (int)len, message);
    }
}

static void *php_worker_thread_main(void *arg) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)arg;
    BloodPhpPool *p = w->pool;

    atomic_fetch_add_explicit(&p->active_workers, 1, memory_order_relaxed);

    RuntimeRustCallbacks cbs;
    memset(&cbs, 0, sizeof(cbs));
    cbs.next_request = cb_next_request;
    cbs.send_response = cb_send_response;
    cbs.start_stream = cb_start_stream;
    cbs.send_chunk = cb_send_chunk;
    cbs.finish_stream = cb_finish_stream;
    cbs.after_request = cb_after_request;
    cbs.log_message = cb_log_message;

    int rapid_crashes = 0;
    for (;;) {
        struct timespec t0;
        clock_gettime(CLOCK_MONOTONIC, &t0);

        int rc = runtime_php_run_worker(p->script_path, w, &cbs, &p->worker_opts);

        if (!w->ready_signaled) {
            pthread_mutex_lock(&p->ready_mu);
            p->failed_count++;
            pthread_cond_broadcast(&p->ready_cv);
            pthread_mutex_unlock(&p->ready_mu);
            break;
        }

        if (w->current_job) {
            finish_current_job(w, -1);
        }
        w->requests_on_worker = 0;
        atomic_store_explicit(&p->worker_memory_bytes[w->worker_id], 0, memory_order_relaxed);

        pthread_mutex_lock(&p->q_mu);
        int closing = p->closing;
        pthread_mutex_unlock(&p->q_mu);
        if (closing || rc == 0) {
            break;
        }

        struct timespec t1;
        clock_gettime(CLOCK_MONOTONIC, &t1);
        if ((t1.tv_sec - t0.tv_sec) >= 10) {
            rapid_crashes = 0;
        } else {
            rapid_crashes++;
        }
        if (rapid_crashes > 5) {
            break;
        }
        usleep(100000);
    }

    atomic_store_explicit(&p->worker_memory_bytes[w->worker_id], 0, memory_order_relaxed);
    atomic_fetch_sub_explicit(&p->active_workers, 1, memory_order_release);
    return NULL;
}

/* ---------------- Public C ABI for Blood `extern service` ---------------- */

uint64_t oxide_blood_php_version(uint8_t *out_buf, size_t out_cap) {
    const char *ver = runtime_php_version();
    if (!ver) ver = "unknown";
    size_t n = strlen(ver);
    if (out_buf && out_cap > 0) {
        size_t cp = n < out_cap ? n : out_cap;
        memcpy(out_buf, ver, cp);
        return (uint64_t)cp;
    }
    return (uint64_t)n;
}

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
) {
    if (!script_path || script_path_len == 0) return 0;
    if (workers == 0) workers = 1;
    if (queue_cap < workers * 2) queue_cap = workers * 64;

    char *script_c = (char *)malloc(script_path_len + 1);
    if (!script_c) return 0;
    memcpy(script_c, script_path, script_path_len);
    script_c[script_path_len] = '\0';

    const char *default_ini =
        "html_errors=0\n"
        "implicit_flush=0\n"
        "max_execution_time=0\n"
        "display_errors=0\n"
        "log_errors=1\n";
    char *ini_c = NULL;
    if (ini_entries && ini_entries_len > 0) {
        ini_c = (char *)malloc(ini_entries_len + 1);
        if (!ini_c) { free(script_c); return 0; }
        memcpy(ini_c, ini_entries, ini_entries_len);
        ini_c[ini_entries_len] = '\0';
    }

    int init_rc = runtime_php_init((int)workers, ini_c ? ini_c : default_ini);
    free(ini_c);
    if (init_rc != 0) {
        free(script_c);
        return 0;
    }

    BloodPhpPool *p = (BloodPhpPool *)calloc(1, sizeof(BloodPhpPool));
    if (!p) {
        free(script_c);
        runtime_php_shutdown();
        return 0;
    }

    p->script_path = script_c;
    p->num_workers = workers;
    p->max_requests = max_requests;
    p->max_memory_bytes = max_memory_mb * 1024ULL * 1024ULL;
    p->gc_interval = gc_interval;
    p->worker_opts.request_timeout_secs = request_timeout_secs;
    p->worker_opts.expose_errors = expose_errors ? 1 : 0;

    p->q_cap = queue_cap;
    p->q_items = (PhpJob **)calloc(queue_cap, sizeof(PhpJob *));
    p->worker_memory_bytes = (_Atomic uint64_t *)calloc(workers, sizeof(_Atomic uint64_t));
    p->threads = (pthread_t *)calloc(workers, sizeof(pthread_t));
    p->ctxs = (BloodWorkerCtx *)calloc(workers, sizeof(BloodWorkerCtx));

    if (!p->q_items || !p->worker_memory_bytes || !p->threads || !p->ctxs) {
        free(p->q_items);
        free(p->worker_memory_bytes);
        free(p->threads);
        free(p->ctxs);
        free(p->script_path);
        free(p);
        runtime_php_shutdown();
        return 0;
    }

    pthread_mutex_init(&p->q_mu, NULL);
    pthread_cond_init(&p->q_not_empty, NULL);
    pthread_mutex_init(&p->ready_mu, NULL);
    pthread_cond_init(&p->ready_cv, NULL);

    for (uint32_t i = 0; i < workers; i++) {
        p->ctxs[i].pool = p;
        p->ctxs[i].worker_id = i;
        if (pthread_create(&p->threads[i], NULL, php_worker_thread_main, &p->ctxs[i]) != 0) {
            pthread_mutex_lock(&p->ready_mu);
            p->failed_count++;
            pthread_mutex_unlock(&p->ready_mu);
        }
    }

    /* Wait for all workers to finish booting (up to 30s) */
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += 30;

    pthread_mutex_lock(&p->ready_mu);
    while ((p->ready_count + p->failed_count) < workers) {
        if (pthread_cond_timedwait(&p->ready_cv, &p->ready_mu, &deadline) == ETIMEDOUT) {
            break;
        }
    }
    uint32_t ok_count = p->ready_count;
    uint32_t fail_count = p->failed_count;
    pthread_mutex_unlock(&p->ready_mu);

    if (ok_count != workers || fail_count > 0) {
        oxide_blood_php_shutdown((uint64_t)(uintptr_t)p);
        return 0;
    }

    return (uint64_t)(uintptr_t)p;
}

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
) {
    if (!pool_handle || !out_meta || out_meta_len < 6) return -1;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    PhpJob job;
    memset(&job, 0, sizeof(job));
    job.method = method;
    job.method_len = method_len;
    job.uri = uri;
    job.uri_len = uri_len;
    job.path = path;
    job.path_len = path_len;
    job.query = query;
    job.query_len = query_len;
    job.remote_addr = remote_addr;
    job.remote_addr_len = remote_addr_len;
    job.raw_headers = raw_headers;
    job.raw_headers_len = raw_headers_len;
    job.body = body;
    job.body_len = body_len;

    pthread_mutex_init(&job.done_mu, NULL);
    pthread_cond_init(&job.done_cv, NULL);

    pthread_mutex_lock(&p->q_mu);
    if (p->closing) {
        pthread_mutex_unlock(&p->q_mu);
        pthread_cond_destroy(&job.done_cv);
        pthread_mutex_destroy(&job.done_mu);
        return -1;
    }
    if (p->q_len >= p->q_cap) {
        pthread_mutex_unlock(&p->q_mu);
        pthread_cond_destroy(&job.done_cv);
        pthread_mutex_destroy(&job.done_mu);
        return -2;
    }
    p->q_items[p->q_tail] = &job;
    p->q_tail = (p->q_tail + 1) % p->q_cap;
    p->q_len++;
    pthread_cond_signal(&p->q_not_empty);
    pthread_mutex_unlock(&p->q_mu);

    pthread_mutex_lock(&job.done_mu);
    while (job.done == 0) {
        pthread_cond_wait(&job.done_cv, &job.done_mu);
    }
    int done_rc = job.done;
    PhpResultBuf *res = job.result;
    pthread_mutex_unlock(&job.done_mu);

    pthread_cond_destroy(&job.done_cv);
    pthread_mutex_destroy(&job.done_mu);

    if (done_rc != 1 || !res) {
        result_buf_free(res);
        return -3;
    }

    out_meta[0] = (uint64_t)res->status;
    out_meta[1] = (uint64_t)res->ct_len;
    out_meta[2] = (uint64_t)res->headers_len;
    out_meta[3] = (uint64_t)res->body_len;
    out_meta[4] = (uint64_t)(res->is_stream ? 1ULL : 0ULL);
    out_meta[5] = 0ULL;

    if (res->ct_len <= out_ct_cap && res->headers_len <= out_headers_cap && res->body_len <= out_body_cap) {
        if (res->ct_len > 0 && out_ct) memcpy(out_ct, res->ct, res->ct_len);
        if (res->headers_len > 0 && out_headers) memcpy(out_headers, res->headers, res->headers_len);
        if (res->body_len > 0 && out_body) memcpy(out_body, res->body, res->body_len);
        result_buf_free(res);
        return 0;
    }

    out_meta[5] = (uint64_t)(uintptr_t)res;
    return 1;
}

int32_t oxide_blood_php_take_result(
    uint64_t result_handle,
    uint8_t *out_ct,
    size_t out_ct_cap,
    uint8_t *out_headers,
    size_t out_headers_cap,
    uint8_t *out_body,
    size_t out_body_cap
) {
    if (!result_handle) return -1;
    PhpResultBuf *res = (PhpResultBuf *)(uintptr_t)result_handle;
    if (res->ct_len > 0 && out_ct && out_ct_cap >= res->ct_len) {
        memcpy(out_ct, res->ct, res->ct_len);
    }
    if (res->headers_len > 0 && out_headers && out_headers_cap >= res->headers_len) {
        memcpy(out_headers, res->headers, res->headers_len);
    }
    if (res->body_len > 0 && out_body && out_body_cap >= res->body_len) {
        memcpy(out_body, res->body, res->body_len);
    }
    result_buf_free(res);
    return 0;
}

void oxide_blood_php_stats(uint64_t pool_handle, uint64_t *out_stats, size_t out_stats_len) {
    if (!pool_handle || !out_stats || out_stats_len < 6) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    uint64_t cur_mem = 0;
    for (uint32_t i = 0; i < p->num_workers; i++) {
        cur_mem += atomic_load_explicit(&p->worker_memory_bytes[i], memory_order_relaxed);
    }

    out_stats[0] = atomic_load_explicit(&p->php_requests, memory_order_relaxed);
    out_stats[1] = atomic_load_explicit(&p->active_workers, memory_order_relaxed);
    out_stats[2] = atomic_load_explicit(&p->worker_recycles, memory_order_relaxed);
    out_stats[3] = atomic_load_explicit(&p->gc_runs, memory_order_relaxed);
    out_stats[4] = cur_mem;
    out_stats[5] = atomic_load_explicit(&p->peak_php_memory_bytes, memory_order_relaxed);
}

uint64_t oxide_blood_process_rss_bytes(void) {
    FILE *f = fopen("/proc/self/statm", "r");
    if (!f) return 0;
    unsigned long long size_pages = 0, rss_pages = 0;
    int matched = fscanf(f, "%llu %llu", &size_pages, &rss_pages);
    fclose(f);
    if (matched < 2) return 0;
    long page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0) page_size = 4096;
    return (uint64_t)rss_pages * (uint64_t)page_size;
}

void oxide_blood_php_shutdown(uint64_t pool_handle) {
    if (!pool_handle) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    pthread_mutex_lock(&p->q_mu);
    p->closing = 1;
    pthread_cond_broadcast(&p->q_not_empty);
    pthread_mutex_unlock(&p->q_mu);

    for (uint32_t i = 0; i < p->num_workers; i++) {
        if (p->threads[i]) {
            pthread_join(p->threads[i], NULL);
        }
    }

    runtime_php_shutdown();

    pthread_cond_destroy(&p->ready_cv);
    pthread_mutex_destroy(&p->ready_mu);
    pthread_cond_destroy(&p->q_not_empty);
    pthread_mutex_destroy(&p->q_mu);
    free(p->q_items);
    free(p->worker_memory_bytes);
    free(p->threads);
    free(p->ctxs);
    free(p->script_path);
    free(p);
}
