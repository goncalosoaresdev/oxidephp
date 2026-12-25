#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "blood_php_host.h"
#include "amqp_host.h"
#include "async_io.h"
#include "oxide_log.h"
#include "php_hydration.h"
#include "sapi_bridge.h"

#include <ctype.h>
#include <errno.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
#include <zlib.h>
#include <zstd.h>

#define MAX_WORKER_FIBERS 256

#define MAX_SHARDS 16
#define SHARD_SLAB_JOBS 1024
#define SHARD_RING_MASK (SHARD_SLAB_JOBS - 1)
#define REQ_INLINE_CAP 1536
#define JOB_MAX_HEADERS 32
#define RESP_CT_INLINE_CAP 96
#define RESP_HDR_INLINE_CAP 512
#define RESP_BODY_INLINE_CAP 2048
#define COMPRESS_MIN_BYTES 256

/* Streaming: the PHP worker blocks once this much framed output is waiting on a slow client,
 * so one stream holds at most ~2 * (high water + one chunk) bytes no matter how long it runs. */
#define STREAM_HIGH_WATER (256u * 1024u)
#define STREAM_CHUNK_MAX  (64u * 1024u)
#define STREAM_PUMP_BUDGET (1024u * 1024u)

/* Fallback parser capacity (requests with more than JOB_MAX_HEADERS headers). Must be able to hold
 * everything the HTTP front end accepts (MAX_HEADERS_COUNT / MAX_HEAD_BYTES in fast_http.blood). */
#define WORKER_HDR_CAP 128
#define WORKER_HDR_ARENA_CAP 32768

#define MAX_AMQP_PUBLISHERS 8

/* A pool with zero live workers for longer than this reports unhealthy. */
#define POOL_UNHEALTHY_GRACE_MS 3000u
#define WORKER_BACKOFF_MIN_MS 100u
#define WORKER_BACKOFF_MAX_MS 10000u

#if defined(__aarch64__)
#define CPU_RELAX() __asm__ __volatile__("yield" ::: "memory")
#elif defined(__x86_64__)
#define CPU_RELAX() __asm__ __volatile__("pause" ::: "memory")
#else
#define CPU_RELAX() ((void)0)
#endif

static const uint8_t REMOTE_LOOPBACK[9] = "127.0.0.1";

typedef struct PhpJob PhpJob;

struct PhpJob {
    PhpJob *next_free;

    /* Async routing metadata */
    uint32_t shard_idx;
    uint32_t conn_slot;
    uint32_t conn_gen;
    uint64_t req_id;
    uint64_t queued_ns;        /* when the HTTP thread queued it */
    uint64_t started_ns;       /* when a PHP worker took it */
    int32_t has_accept_enc;
    int32_t enc_flag;
    uint8_t headers_parsed;
    uint8_t is_head_req;
    uint8_t keep_alive;
    uint8_t cache_fill;
    uint8_t is_http10;
    uint8_t trust_forwarded;
    uint8_t x_req_id_len;
    uint8_t x_req_id[128];

    /* Request storage (inline fast buffer or heap for large requests) */
    uint8_t req_inline[REQ_INLINE_CAP];
    uint8_t *req_heap;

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

    /* Pre-parsed headers (populated in-place on HTTP reactor thread; zero header work on PHP worker!) */
    RuntimeHeader parsed_hdrs[JOB_MAX_HEADERS + 1]; /* + 1 for our own x-request-id */
    size_t parsed_hdr_count;

    /* Async inline response storage (zero malloc on responses <= 2KB) */
    uint16_t resp_status;
    uint8_t resp_is_stream;
    uint8_t resp_did_compress;
    uint8_t resp_cacheable;
    char resp_ct_inline[RESP_CT_INLINE_CAP];
    char *resp_ct_heap;
    size_t resp_ct_len;
    char resp_hdr_inline[RESP_HDR_INLINE_CAP];
    char *resp_hdr_heap;
    size_t resp_hdr_len;
    size_t resp_hdr_cap;
    size_t resp_cache_hdr_len;
    uint8_t resp_body_inline[RESP_BODY_INLINE_CAP];
    uint8_t *resp_body_heap;
    size_t resp_body_len;
    size_t resp_body_cap;
    int64_t resp_head_cl;      /* Content-Length PHP reported on a HEAD response (-1 = none) */
    uint8_t resp_timed_out;    /* OXIDE_REQUEST_TIMEOUT ended it (not a 504 the app sent itself) */
    uint8_t resp_oom;          /* A response buffer could not grow: never send the truncated body */

    /* Streaming state. The worker appends framed bytes to `st_pend`; the reactor swaps it with
     * `st_out` and sends that without holding the lock. Everything except st_out* and st_head_sent
     * (reactor-only) is guarded by st_mu. `st_queued` keeps a job in the completion ring at most
     * once, which is what bounds the ring at SHARD_SLAB_JOBS entries. */
    pthread_mutex_t st_mu;
    pthread_cond_t st_cv;
    uint8_t *st_pend;
    size_t st_pend_len;
    size_t st_pend_cap;
    uint8_t st_queued;
    uint8_t st_finished;
    uint8_t st_error;
    uint8_t st_aborted;
    uint8_t st_chunked;
    uint8_t st_no_body;
    uint8_t *st_out;
    size_t st_out_len;
    size_t st_out_off;
    size_t st_out_cap;
    uint8_t st_head_sent;
    uint8_t st_close;
};

/* Lock-free Vyukov bounded ring slot */
typedef struct {
    _Atomic uint32_t seq;
    PhpJob *job;
} RingSlot;

/* Duration histogram. Only its own thread writes to it, so plain load + store is enough. */
typedef struct {
    _Atomic uint64_t buckets[OXIDE_TIME_BUCKETS + 1];
    _Atomic uint64_t sum_ns;
} TimeHist;

/* Per-shard 128-byte aligned state:
 * 100% LOCK-FREE submission ring (Vyukov MPMC), completion ring (Vyukov MPSC),
 * and single-threaded shard reactor freelist! Zero mutex locks on the entire hot path!
 */
typedef struct __attribute__((aligned(128))) {
    _Atomic uint32_t sub_tail __attribute__((aligned(128)));
    _Atomic uint32_t sub_head __attribute__((aligned(128)));
    /* Workers asleep on sub_cv that nobody has signalled yet. A signaller moves one count from
     * sub_waiters to sub_tokens, so a worker that was already woken is never counted as idle. */
    _Atomic uint32_t sub_waiters __attribute__((aligned(128)));
    uint32_t sub_tokens;      /* guarded by sub_mu */
    uint32_t sub_io_sleepers; /* guarded by sub_mu: Fiber workers asleep that cannot take a job */
    pthread_mutex_t sub_mu;
    pthread_cond_t sub_cv;
    RingSlot sub_slots[SHARD_SLAB_JOBS] __attribute__((aligned(128)));

    /* Single-threaded shard reactor freelist & completion consumer cursor (ZERO lock!) */
    PhpJob *free_head __attribute__((aligned(128)));
    PhpJob *slab;
    uint32_t done_head;
    uint64_t in_flight_local;
    _Atomic uint64_t in_flight;

    /* Lock-free completion ring (PHP workers -> HTTP reactor, exact sleep-boundary wake!) */
    _Atomic uint32_t done_tail __attribute__((aligned(128)));
    _Atomic int reactor_armed __attribute__((aligned(128)));
    _Atomic int closed;
    RingSlot done_slots[SHARD_SLAB_JOBS] __attribute__((aligned(128)));

    TimeHist http_time[OXIDE_SRC_COUNT] __attribute__((aligned(128))); /* written by the HTTP thread */
} ShardState;

typedef struct BloodPhpPool BloodPhpPool;

/* Per-worker 128-byte aligned context: ZERO cross-core false sharing or shared atomic RMWs! */
typedef struct __attribute__((aligned(128))) {
    BloodPhpPool *pool;
    uint32_t worker_id;
    uint32_t home_shard;
    uint64_t requests_on_worker;
    int ready_signaled;

    oxide_blood_wake_fn wake_cb;
    void *wake_ctx;

    PhpJob *current_job;
    int response_sent;
    int request_counted;
    uint32_t active_fiber_jobs;

    uint64_t php_requests_local;
    uint64_t compressed_local;
    uint64_t recycles_local;
    uint64_t gc_runs_local;
    uint64_t peak_mem_local;

    _Atomic uint64_t php_requests;
    _Atomic uint64_t compressed_responses;
    _Atomic uint64_t worker_recycles;
    _Atomic uint64_t worker_restarts;
    _Atomic uint64_t gc_runs;
    _Atomic uint64_t php_errors;
    _Atomic int busy;          /* has a request or message to work on */
    TimeHist queue_wait;
    TimeHist execution;
    TimeHist amqp_time;
    _Atomic uint64_t current_memory_bytes;
    _Atomic uint64_t peak_memory_bytes;
    _Atomic uint64_t async_io_ops;

    ZSTD_CCtx *zstd_cctx;
    z_stream gz_stream;
    int gz_inited;
    uint8_t *comp_scratch;
    size_t comp_scratch_cap;

    RuntimeHeader hdr_buf[WORKER_HDR_CAP + 1];
    char hdr_name_arena[WORKER_HDR_ARENA_CAP];

    /* Per-incarnation supervision state (one incarnation = one runtime_php_run_worker call) */
    int run_active;
    uint64_t run_events;
    uint64_t backoff_ms;       /* Next delay before retrying a script that dies while booting */

    /* Lazy full Laravel/multipart hydration state */
    OxideHydrationState hydration;
    int hydration_inited;

    /* Per-worker Fiber event loop state (used only by async Fiber workers) */
    pthread_mutex_t io_mu;
    OxideIoCompletion *io_head;
    OxideIoCompletion *io_tail;
    OxideIoCompletion *last_io_comp;
    uint64_t next_op_id;
    uint32_t pending_io_ops;
    PhpJob *fiber_jobs[MAX_WORKER_FIBERS];
    uint64_t fiber_req_ids[MAX_WORKER_FIBERS];
    /* Uploaded temp files belong to the request, not the worker: other Fibers run meanwhile. */
    OxideStagedFile *fiber_files[MAX_WORKER_FIBERS];
    size_t fiber_files_len[MAX_WORKER_FIBERS];
    /* Files of finished requests, removed on the next poll so terminate() callbacks still see them */
    struct { OxideStagedFile *files; size_t len; } done_files[MAX_WORKER_FIBERS];
    size_t done_files_len;
    uint64_t next_fiber_req_id;
    OxideLogContext fiber_logs[MAX_WORKER_FIBERS]; /* kept after the response, until the slot is reused */
    uint16_t fiber_log_gens[MAX_WORKER_FIBERS];

    /* Per-worker AMQP consumer job state */
    OxideAmqpJob *current_amqp_job;
    int amqp_outcome_sent;
    uint64_t amqp_started_ns;

    /* The request or message PHP is working on, for its log lines. NULL: none. It outlives the
     * response, so what the application logs after sending it is still attributed. */
    const OxideLogContext *log_ctx;
    OxideLogContext sync_log;
} BloodWorkerCtx;

struct BloodPhpPool {
    char *script_path;
    uint32_t num_workers;
    uint32_t num_shards;
    uint64_t max_queue;
    uint64_t max_requests;
    uint64_t max_memory_bytes;
    uint64_t gc_interval;
    RuntimeWorkerOptions worker_opts;
    _Atomic int closing;
    _Atomic int gateway_mode;

    ShardState *shards;
    BloodWorkerCtx *ctxs;
    pthread_t *threads;

    pthread_mutex_t ready_mu;
    pthread_cond_t ready_cv;
    uint32_t ready_count;
    uint32_t failed_count;

    pthread_mutex_t async_io_mu;
    _Atomic(OxideAsyncIoEngine *) async_io;

    OxideAmqpPublisher *amqp_pubs[MAX_AMQP_PUBLISHERS];
    uint32_t amqp_pub_count;
    OxideAmqpConsumer *amqp_cons;

    _Atomic uint64_t active_workers __attribute__((aligned(128)));
    _Atomic uint64_t no_workers_since_ms;
};

static inline uint64_t host_monotonic_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)(ts.tv_nsec / 1000000L);
}

static inline uint64_t host_monotonic_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static inline void time_hist_add(_Atomic uint64_t *a, uint64_t n) {
    atomic_store_explicit(a, atomic_load_explicit(a, memory_order_relaxed) + n, memory_order_relaxed);
}

static inline void time_hist_observe(TimeHist *h, uint64_t from_ns, uint64_t to_ns) {
    static const uint32_t bounds_us[OXIDE_TIME_BUCKETS] = OXIDE_TIME_BOUNDS_US;
    uint64_t ns = to_ns > from_ns ? to_ns - from_ns : 0;
    int b = 0;
    while (b < OXIDE_TIME_BUCKETS && ns > (uint64_t)bounds_us[b] * 1000ULL) b++;
    time_hist_add(&h->buckets[b], 1);
    time_hist_add(&h->sum_ns, ns);
}

static inline void worker_set_busy(BloodWorkerCtx *w, int busy) {
    atomic_store_explicit(&w->busy, busy, memory_order_relaxed);
}

/* A worker took the job off the queue. */
static inline void job_started(BloodWorkerCtx *w, PhpJob *job) {
    job->started_ns = host_monotonic_ns();
    time_hist_observe(&w->queue_wait, job->queued_ns, job->started_ns);
    worker_set_busy(w, 1);
}

/* The response is complete. Call before the job is handed back to the HTTP thread. */
static inline void job_finished(BloodWorkerCtx *w, PhpJob *job) {
    time_hist_observe(&w->execution, job->started_ns, host_monotonic_ns());
}

static inline void async_job_clear_response(PhpJob *j) {
    if (__builtin_expect(j->resp_ct_heap != NULL, 0)) { free(j->resp_ct_heap); j->resp_ct_heap = NULL; }
    if (__builtin_expect(j->resp_hdr_heap != NULL, 0)) { free(j->resp_hdr_heap); j->resp_hdr_heap = NULL; }
    if (__builtin_expect(j->resp_body_heap != NULL, 0)) { free(j->resp_body_heap); j->resp_body_heap = NULL; }
    j->resp_ct_len = 0;
    j->resp_hdr_len = 0;
    j->resp_hdr_cap = 0;
    j->resp_cache_hdr_len = 0;
    j->resp_body_len = 0;
    j->resp_body_cap = 0;
    j->resp_status = 0;
    j->resp_head_cl = -1;
    j->resp_oom = 0;
    j->resp_timed_out = 0;
    if (__builtin_expect(j->resp_is_stream != 0, 0)) {
        free(j->st_pend);
        free(j->st_out);
        j->st_pend = NULL;
        j->st_out = NULL;
        j->st_pend_len = j->st_pend_cap = 0;
        j->st_out_len = j->st_out_off = j->st_out_cap = 0;
        j->st_queued = j->st_finished = j->st_error = j->st_aborted = 0;
        j->st_chunked = j->st_no_body = j->st_head_sent = j->st_close = 0;
    }
    j->resp_is_stream = 0;
    j->resp_did_compress = 0;
    j->resp_cacheable = 0;
}

static inline void async_job_clear(PhpJob *j) {
    if (__builtin_expect(j->req_heap != NULL, 0)) { free(j->req_heap); j->req_heap = NULL; }
    async_job_clear_response(j);
    j->cache_fill = 0;
    j->headers_parsed = 0;
    j->parsed_hdr_count = 0;
}

static inline void shard_recycle_one_local(ShardState *st, PhpJob *j) {
    async_job_clear(j);
    j->next_free = st->free_head;
    st->free_head = j;
}

static inline void shard_recycle_batch_local(ShardState *st, PhpJob **jobs, uint32_t count) {
    PhpJob *head = st->free_head;
    for (uint32_t i = 0; i < count; i++) {
        PhpJob *j = jobs[i];
        async_job_clear(j);
        j->next_free = head;
        head = j;
    }
    st->free_head = head;
}

static inline bool sub_try_push(ShardState *st, PhpJob *job) {
    uint32_t pos = atomic_load_explicit(&st->sub_tail, memory_order_relaxed);
    for (;;) {
        RingSlot *slot = &st->sub_slots[pos & SHARD_RING_MASK];
        uint32_t seq = atomic_load_explicit(&slot->seq, memory_order_acquire);
        int32_t diff = (int32_t)(seq - pos);
        if (diff == 0) {
            if (atomic_compare_exchange_weak_explicit(
                    &st->sub_tail, &pos, pos + 1,
                    memory_order_relaxed, memory_order_relaxed)) {
                slot->job = job;
                atomic_store_explicit(&slot->seq, pos + 1, memory_order_seq_cst);
                return true;
            }
        } else if (diff < 0) {
            return false;
        } else {
            pos = atomic_load_explicit(&st->sub_tail, memory_order_relaxed);
        }
    }
}

static inline PhpJob *try_pop_shard(ShardState *st) {
    uint32_t pos = atomic_load_explicit(&st->sub_head, memory_order_relaxed);
    for (;;) {
        RingSlot *slot = &st->sub_slots[pos & SHARD_RING_MASK];
        uint32_t seq = atomic_load_explicit(&slot->seq, memory_order_acquire);
        int32_t diff = (int32_t)(seq - (pos + 1));
        if (diff == 0) {
            if (atomic_compare_exchange_weak_explicit(
                    &st->sub_head, &pos, pos + 1,
                    memory_order_relaxed, memory_order_relaxed)) {
                PhpJob *job = slot->job;
                atomic_store_explicit(&slot->seq, pos + SHARD_SLAB_JOBS, memory_order_release);
                return job;
            }
        } else if (diff < 0) {
            return NULL;
        } else {
            pos = atomic_load_explicit(&st->sub_head, memory_order_relaxed);
        }
    }
}

static inline bool ascii_ieq_n(const char *a, size_t a_len, const char *b, size_t b_len) {
    if (a_len != b_len) return false;
    for (size_t i = 0; i < b_len; i++) {
        unsigned char ca = (unsigned char)a[i];
        unsigned char cb = (unsigned char)b[i];
        if (ca >= 'A' && ca <= 'Z') ca += 32;
        if (ca != cb) return false;
    }
    return true;
}

static inline bool ascii_istarts_with_n(const char *a, size_t a_len, const char *prefix, size_t plen) {
    if (a_len < plen) return false;
    for (size_t i = 0; i < plen; i++) {
        unsigned char ca = (unsigned char)a[i];
        unsigned char cb = (unsigned char)prefix[i];
        if (ca >= 'A' && ca <= 'Z') ca += 32;
        if (ca != cb) return false;
    }
    return true;
}

/* RFC 9110 tchar validation: blocks CRLF / NUL / control chars / whitespace in header names! */
static inline bool is_valid_hdr_name(const char *s, size_t n) {
    if (!s || n == 0 || n > 256) return false;
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
            continue;
        }
        /* Remaining RFC 9110 tchar punctuation */
        if (c == '!' || c == '#' || c == '$' || c == '%' || c == '&' || c == '\'' ||
            c == '*' || c == '+' || c == '.' || c == '^' || c == '`' || c == '|' || c == '~') {
            continue;
        }
        return false;
    }
    return true;
}

/* RFC 9110 field-value validation: blocks CR, LF, NUL, and CTLs (prevents HTTP response splitting!). */
static inline bool is_safe_hdr_val(const char *s, size_t n) {
    if (!s) return false;
    if (n > 32768) return false;
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        if (__builtin_expect((c < 0x20 && c != '\t') || c == 0x7F, 0)) {
            return false;
        }
    }
    return true;
}

static inline bool is_compressible_ct(const char *ct, size_t ct_len) {
    if (!ct || ct_len == 0) return false;
    if (ct_len >= 16 && (ct[0] == 'a' || ct[0] == 'A') && ascii_istarts_with_n(ct, ct_len, "application/json", 16)) {
        return true;
    }
    if (ascii_istarts_with_n(ct, ct_len, "text/event-stream", 17)) return false;
    if (ascii_istarts_with_n(ct, ct_len, "text/", 5)) return true;
    if (ascii_istarts_with_n(ct, ct_len, "application/javascript", 22)) return true;
    if (ascii_istarts_with_n(ct, ct_len, "application/xml", 15)) return true;
    if (ascii_istarts_with_n(ct, ct_len, "image/svg+xml", 13)) return true;
    return false;
}

static int32_t negotiate_accept_encoding_c(const char *val, size_t len) {
    int32_t best = OXIDE_ENC_NONE;
    size_t i = 0;
    while (i < len) {
        size_t start = i;
        while (i < len && val[i] != ',') i++;
        size_t end = i;
        if (i < len && val[i] == ',') i++;

        while (start < end && (val[start] == ' ' || val[start] == '\t')) start++;
        size_t tok_end = start;
        while (tok_end < end && val[tok_end] != ';') tok_end++;
        size_t t_end = tok_end;
        while (t_end > start && (val[t_end - 1] == ' ' || val[t_end - 1] == '\t')) t_end--;

        size_t tlen = t_end - start;
        if (tlen == 4) {
            bool is_zstd = ascii_ieq_n(val + start, 4, "zstd", 4);
            bool is_gzip = !is_zstd && ascii_ieq_n(val + start, 4, "gzip", 4);
            if (is_zstd || is_gzip) {
                bool q_zero = false;
                for (size_t k = tok_end; k + 2 < end; k++) {
                    if ((val[k] == 'q' || val[k] == 'Q') && val[k + 1] == '=') {
                        bool saw_d = false, all_z = true;
                        for (size_t m = k + 2; m < end && val[m] != ';' && val[m] != ' '; m++) {
                            if (val[m] >= '0' && val[m] <= '9') {
                                saw_d = true;
                                if (val[m] != '0') all_z = false;
                            }
                        }
                        if (saw_d && all_z) { q_zero = true; break; }
                    }
                }
                if (!q_zero) {
                    if (is_zstd) return OXIDE_ENC_ZSTD;
                    best = OXIDE_ENC_GZIP;
                }
            }
        }
    }
    return best;
}

static uint8_t *worker_ensure_comp_scratch(BloodWorkerCtx *w, size_t need) {
    if (need <= w->comp_scratch_cap && w->comp_scratch) return w->comp_scratch;
    size_t next = w->comp_scratch_cap ? w->comp_scratch_cap * 2 : 16384;
    while (next < need) next *= 2;
    uint8_t *p = (uint8_t *)realloc(w->comp_scratch, next);
    if (!p) return NULL;
    w->comp_scratch = p;
    w->comp_scratch_cap = next;
    return p;
}

static size_t worker_try_compress(
    BloodWorkerCtx *w,
    int32_t enc_flag,
    const uint8_t *body,
    size_t body_len
) {
    if (enc_flag == OXIDE_ENC_ZSTD) {
        if (!w->zstd_cctx) {
            w->zstd_cctx = ZSTD_createCCtx();
            if (!w->zstd_cctx) return 0;
        }
        size_t bound = ZSTD_compressBound(body_len);
        uint8_t *dst = worker_ensure_comp_scratch(w, bound);
        if (!dst) return 0;
        size_t csz = ZSTD_compressCCtx(w->zstd_cctx, dst, bound, body, body_len, 1);
        if (!ZSTD_isError(csz) && csz > 0 && csz < body_len) return csz;
        return 0;
    }
    if (enc_flag == OXIDE_ENC_GZIP) {
        if (!w->gz_inited) {
            memset(&w->gz_stream, 0, sizeof(w->gz_stream));
            if (deflateInit2(&w->gz_stream, 1, Z_DEFLATED, 15 + 16, 8, Z_DEFAULT_STRATEGY) != Z_OK) {
                return 0;
            }
            w->gz_inited = 1;
        } else {
            if (deflateReset(&w->gz_stream) != Z_OK) return 0;
        }
        uLong bound = deflateBound(&w->gz_stream, (uLong)body_len) + 32;
        uint8_t *dst = worker_ensure_comp_scratch(w, (size_t)bound);
        if (!dst) return 0;
        w->gz_stream.next_in = (Bytef *)body;
        w->gz_stream.avail_in = (uInt)body_len;
        w->gz_stream.next_out = (Bytef *)dst;
        w->gz_stream.avail_out = (uInt)bound;
        int rc = deflate(&w->gz_stream, Z_FINISH);
        if (rc == Z_STREAM_END) {
            size_t csz = (size_t)w->gz_stream.total_out;
            if (csz > 0 && csz < body_len) return csz;
        }
        return 0;
    }
    return 0;
}

static inline void job_append_hdr_raw(PhpJob *j, const char *data, size_t n) {
    if (n == 0) return;
    if (!j->resp_hdr_heap && j->resp_hdr_len + n <= RESP_HDR_INLINE_CAP) {
        memcpy(j->resp_hdr_inline + j->resp_hdr_len, data, n);
        j->resp_hdr_len += n;
        return;
    }
    if (!j->resp_hdr_heap) {
        size_t cap = RESP_HDR_INLINE_CAP * 2;
        while (cap < j->resp_hdr_len + n) cap *= 2;
        j->resp_hdr_heap = (char *)malloc(cap);
        if (!j->resp_hdr_heap) { j->resp_oom = 1; return; }
        memcpy(j->resp_hdr_heap, j->resp_hdr_inline, j->resp_hdr_len);
        j->resp_hdr_cap = cap;
    } else if (j->resp_hdr_len + n > j->resp_hdr_cap) {
        size_t cap = j->resp_hdr_cap * 2;
        while (cap < j->resp_hdr_len + n) cap *= 2;
        char *g = (char *)realloc(j->resp_hdr_heap, cap);
        if (!g) { j->resp_oom = 1; return; }
        j->resp_hdr_heap = g;
        j->resp_hdr_cap = cap;
    }
    memcpy(j->resp_hdr_heap + j->resp_hdr_len, data, n);
    j->resp_hdr_len += n;
}

static inline void job_append_body_raw(PhpJob *j, const uint8_t *src, size_t n) {
    if (n == 0) return;
    if (!j->resp_body_heap && j->resp_body_len + n <= RESP_BODY_INLINE_CAP) {
        memcpy(j->resp_body_inline + j->resp_body_len, src, n);
        j->resp_body_len += n;
        return;
    }
    if (!j->resp_body_heap) {
        size_t cap = RESP_BODY_INLINE_CAP * 2;
        while (cap < j->resp_body_len + n) cap *= 2;
        j->resp_body_heap = (uint8_t *)malloc(cap);
        if (!j->resp_body_heap) { j->resp_oom = 1; return; }
        if (j->resp_body_len > 0) memcpy(j->resp_body_heap, j->resp_body_inline, j->resp_body_len);
        j->resp_body_cap = cap;
    } else if (j->resp_body_len + n > j->resp_body_cap) {
        size_t cap = j->resp_body_cap * 2;
        while (cap < j->resp_body_len + n) cap *= 2;
        uint8_t *g = (uint8_t *)realloc(j->resp_body_heap, cap);
        if (!g) { j->resp_oom = 1; return; }
        j->resp_body_heap = g;
        j->resp_body_cap = cap;
    }
    memcpy(j->resp_body_heap + j->resp_body_len, src, n);
    j->resp_body_len += n;
}

typedef struct {
    bool has_content_encoding;
    bool forbids_edge_cache;
} JobHeaderFlags;

static bool header_csv_contains_token_ci(const char *s, size_t n, const char *tok, size_t tlen) {
    size_t i = 0;
    while (i < n) {
        size_t start = i;
        while (i < n && s[i] != ',') i++;
        size_t end = i;
        if (i < n) i++;
        while (start < end && (s[start] == ' ' || s[start] == '\t')) start++;
        while (end > start && (s[end - 1] == ' ' || s[end - 1] == '\t')) end--;
        if (end - start == tlen && ascii_ieq_n(s + start, tlen, tok, tlen)) return true;
    }
    return false;
}

/* Whether a response is stale for a shared cache as soon as it arrives: `s-maxage=0`, or `max-age=0`
 * without an `s-maxage`. A lifetime that is not a number counts as 0 (RFC 9111, section 4.2.1). */
static bool cache_control_is_stale(const char *s, size_t n) {
    bool stale = false;
    size_t i = 0;
    while (i < n) {
        while (i < n && (s[i] == ' ' || s[i] == '\t' || s[i] == ',')) i++;
        size_t start = i;
        while (i < n && s[i] != ',') i++;
        size_t len = i - start;
        bool shared = len >= 9 && ascii_ieq_n(s + start, 9, "s-maxage=", 9);
        if (!shared && !(len >= 8 && ascii_ieq_n(s + start, 8, "max-age=", 8))) continue;
        size_t k = start + (shared ? 9 : 8);
        while (k < i && s[k] == '0') k++;
        stale = k == i || s[k] < '1' || s[k] > '9';
        if (shared) break;
    }
    return stale;
}

static bool vary_value_uncacheable(const char *s, size_t n) {
    size_t i = 0;
    while (i < n) {
        size_t start = i;
        while (i < n && s[i] != ',') i++;
        size_t end = i;
        if (i < n) i++;
        while (start < end && (s[start] == ' ' || s[start] == '\t')) start++;
        while (end > start && (s[end - 1] == ' ' || s[end - 1] == '\t')) end--;
        if (end > start && !ascii_ieq_n(s + start, end - start, "accept-encoding", 15)) {
            return true;
        }
    }
    return false;
}

static inline JobHeaderFlags job_set_headers(PhpJob *j, const RuntimeHeader *headers, size_t headers_len, int gateway_mode) {
    JobHeaderFlags fl = { false, false };
    bool has_request_id = false;
    if (headers && headers_len > 0) {
        for (size_t i = 0; i < headers_len; i++) {
            const char *name = headers[i].name;
            size_t nlen = headers[i].name_len;
            const char *val = headers[i].value;
            size_t vlen = headers[i].value_len;
            if (!name || !val || nlen == 0) continue;

            /* Security: reject CRLF / control-char injection in header name or value! */
            if (__builtin_expect(!is_valid_hdr_name(name, nlen) || !is_safe_hdr_val(val, vlen), 0)) {
                continue;
            }

            if (nlen == 12 && ascii_ieq_n(name, 12, "content-type", 12)) {
                if (__builtin_expect(j->resp_ct_heap != NULL, 0)) { free(j->resp_ct_heap); j->resp_ct_heap = NULL; }
                if (__builtin_expect(vlen <= RESP_CT_INLINE_CAP, 1)) {
                    memcpy(j->resp_ct_inline, val, vlen);
                    j->resp_ct_len = vlen;
                } else {
                    j->resp_ct_heap = (char *)malloc(vlen);
                    if (j->resp_ct_heap) {
                        memcpy(j->resp_ct_heap, val, vlen);
                        j->resp_ct_len = vlen;
                    }
                }
                continue;
            }
            if (__builtin_expect(j->is_head_req && nlen == 14 && ascii_ieq_n(name, 14, "content-length", 14), 0)) {
                int64_t cl = 0;
                bool ok = vlen > 0 && vlen <= 18;
                for (size_t k = 0; ok && k < vlen; k++) {
                    if (val[k] < '0' || val[k] > '9') ok = false;
                    else cl = cl * 10 + (val[k] - '0');
                }
                if (ok) j->resp_head_cl = cl;
                continue;
            }
            /* Strip framing & hop-by-hop headers (we own HTTP/1.1 framing and the Date header!) */
            if ((nlen == 14 && ascii_ieq_n(name, 14, "content-length", 14)) ||
                (nlen == 17 && ascii_ieq_n(name, 17, "transfer-encoding", 17)) ||
                (nlen == 10 && ascii_ieq_n(name, 10, "connection", 10)) ||
                (nlen == 10 && ascii_ieq_n(name, 10, "keep-alive", 10)) ||
                (nlen == 4 && ascii_ieq_n(name, 4, "date", 4)) ||
                (nlen == 7 && ascii_ieq_n(name, 7, "upgrade", 7))) {
                continue;
            }
            /* Standalone safety: strip gateway-only surrogate tag headers when not in gateway_mode */
            if (!gateway_mode &&
                ((nlen == 18 && ascii_ieq_n(name, 18, "x-oxide-cache-tags", 18)) ||
                 (nlen == 18 && ascii_ieq_n(name, 18, "x-oxide-purge-tags", 18)))) {
                continue;
            }
            if (nlen == 16 && ascii_ieq_n(name, 16, "content-encoding", 16)) {
                fl.has_content_encoding = true;
            } else if (nlen == 12 && ascii_ieq_n(name, 12, "x-request-id", 12)) {
                has_request_id = true;
            } else if (__builtin_expect(j->cache_fill != 0, 0)) {
                if (nlen == 10 && ascii_ieq_n(name, 10, "set-cookie", 10)) {
                    fl.forbids_edge_cache = true;
                } else if (nlen == 4 && ascii_ieq_n(name, 4, "vary", 4)) {
                    if (vary_value_uncacheable(val, vlen)) fl.forbids_edge_cache = true;
                } else if (nlen == 13 && ascii_ieq_n(name, 13, "cache-control", 13)) {
                    if (header_csv_contains_token_ci(val, vlen, "no-store", 8) ||
                        header_csv_contains_token_ci(val, vlen, "private", 7) ||
                        header_csv_contains_token_ci(val, vlen, "no-cache", 8) ||
                        cache_control_is_stale(val, vlen)) {
                        fl.forbids_edge_cache = true;
                    }
                }
            }
            job_append_hdr_raw(j, name, nlen);
            job_append_hdr_raw(j, ": ", 2);
            job_append_hdr_raw(j, val, vlen);
            job_append_hdr_raw(j, "\r\n", 2);
        }
    }
    j->resp_cache_hdr_len = j->resp_hdr_len;
    if (__builtin_expect(!has_request_id && j->x_req_id_len > 0, 0)) {
        job_append_hdr_raw(j, "x-request-id: ", 14);
        job_append_hdr_raw(j, (const char *)j->x_req_id, j->x_req_id_len);
        job_append_hdr_raw(j, "\r\n", 2);
    }
    return fl;
}

/* Single-pass IN-PLACE wire header parser (runs on HTTP reactor thread!). */
static inline int parse_wire_headers_inplace(
    uint8_t *raw,
    size_t raw_len,
    RuntimeHeader *dst,
    size_t dst_cap,
    int32_t has_accept_enc,
    int32_t *out_enc_flag,
    size_t *out_count
) {
    size_t count = 0;
    size_t pos = 0;
    int32_t enc = OXIDE_ENC_NONE;

    while (pos < raw_len) {
        size_t line_start = pos;
        while (pos < raw_len && raw[pos] != '\n') pos++;
        size_t line_end = pos;
        if (pos < raw_len && raw[pos] == '\n') pos++;
        if (line_end > line_start && raw[line_end - 1] == '\r') line_end--;
        if (line_end == line_start) continue;

        size_t colon = line_start;
        while (colon < line_end && raw[colon] != ':') colon++;
        if (colon == line_start || colon >= line_end) continue;

        if (__builtin_expect(count >= dst_cap, 0)) {
            return 0;
        }

        size_t nlen = colon - line_start;
        char *lower_name = (char *)(raw + line_start);
        for (size_t i = 0; i < nlen; i++) {
            unsigned char c = raw[line_start + i];
            if (c >= 'A' && c <= 'Z') raw[line_start + i] = (uint8_t)(c + 32);
        }

        size_t vstart = colon + 1;
        while (vstart < line_end && (raw[vstart] == ' ' || raw[vstart] == '\t')) vstart++;
        size_t vend = line_end;
        while (vend > vstart && (raw[vend - 1] == ' ' || raw[vend - 1] == '\t')) vend--;

        size_t vlen = vend - vstart;
        const char *vptr = (const char *)(raw + vstart);

        if (__builtin_expect(has_accept_enc && nlen == 15 && memcmp(lower_name, "accept-encoding", 15) == 0, 0)) {
            enc = negotiate_accept_encoding_c(vptr, vlen);
        }

        dst[count].name = lower_name;
        dst[count].name_len = nlen;
        dst[count].value = vptr;
        dst[count].value_len = vlen;
        count++;
    }

    *out_enc_flag = enc;
    *out_count = count;
    return 1;
}

static size_t parse_raw_wire_headers(
    const uint8_t *raw,
    size_t raw_len,
    RuntimeHeader *dst,
    size_t dst_cap,
    char *name_arena,
    size_t name_arena_cap,
    int32_t has_accept_enc,
    int32_t *out_enc_flag
) {
    size_t count = 0;
    size_t arena_used = 0;
    size_t pos = 0;
    int32_t enc = OXIDE_ENC_NONE;

    while (pos < raw_len && count < dst_cap) {
        size_t line_start = pos;
        while (pos < raw_len && raw[pos] != '\n') pos++;
        size_t line_end = pos;
        if (pos < raw_len && raw[pos] == '\n') pos++;
        if (line_end > line_start && raw[line_end - 1] == '\r') line_end--;
        if (line_end == line_start) continue;

        size_t colon = line_start;
        while (colon < line_end && raw[colon] != ':') colon++;
        if (colon == line_start || colon >= line_end) continue;

        size_t nlen = colon - line_start;
        if (arena_used + nlen > name_arena_cap) break;
        char *lower_name = name_arena + arena_used;
        for (size_t i = 0; i < nlen; i++) {
            unsigned char c = raw[line_start + i];
            lower_name[i] = (c >= 'A' && c <= 'Z') ? (char)(c + 32) : (char)c;
        }
        arena_used += nlen;

        size_t vstart = colon + 1;
        while (vstart < line_end && (raw[vstart] == ' ' || raw[vstart] == '\t')) vstart++;
        size_t vend = line_end;
        while (vend > vstart && (raw[vend - 1] == ' ' || raw[vend - 1] == '\t')) vend--;

        size_t vlen = vend - vstart;
        const char *vptr = (const char *)(raw + vstart);

        if (has_accept_enc && nlen == 15 && memcmp(lower_name, "accept-encoding", 15) == 0) {
            enc = negotiate_accept_encoding_c(vptr, vlen);
        }

        dst[count].name = lower_name;
        dst[count].name_len = nlen;
        dst[count].value = vptr;
        dst[count].value_len = vlen;
        count++;
    }

    if (out_enc_flag) *out_enc_flag = enc;
    return count;
}

/* Fast HTTP/1.1 wire response size computation & serialization directly from a PhpJob! */
static inline const char *http_status_line(uint16_t code, size_t *out_len) {
    switch (code) {
        case 200: *out_len = 17; return "HTTP/1.1 200 OK\r\n";
        case 201: *out_len = 22; return "HTTP/1.1 201 Created\r\n";
        case 202: *out_len = 23; return "HTTP/1.1 202 Accepted\r\n";
        case 204: *out_len = 25; return "HTTP/1.1 204 No Content\r\n";
        case 301: *out_len = 32; return "HTTP/1.1 301 Moved Permanently\r\n";
        case 302: *out_len = 20; return "HTTP/1.1 302 Found\r\n";
        case 304: *out_len = 27; return "HTTP/1.1 304 Not Modified\r\n";
        case 400: *out_len = 26; return "HTTP/1.1 400 Bad Request\r\n";
        case 401: *out_len = 27; return "HTTP/1.1 401 Unauthorized\r\n";
        case 403: *out_len = 24; return "HTTP/1.1 403 Forbidden\r\n";
        case 404: *out_len = 24; return "HTTP/1.1 404 Not Found\r\n";
        case 405: *out_len = 33; return "HTTP/1.1 405 Method Not Allowed\r\n";
        case 413: *out_len = 32; return "HTTP/1.1 413 Content Too Large\r\n";
        case 422: *out_len = 36; return "HTTP/1.1 422 Unprocessable Content\r\n";
        case 429: *out_len = 32; return "HTTP/1.1 429 Too Many Requests\r\n";
        case 500: *out_len = 36; return "HTTP/1.1 500 Internal Server Error\r\n";
        case 502: *out_len = 26; return "HTTP/1.1 502 Bad Gateway\r\n";
        case 503: *out_len = 34; return "HTTP/1.1 503 Service Unavailable\r\n";
        case 504: *out_len = 30; return "HTTP/1.1 504 Gateway Timeout\r\n";
        default:  *out_len = 0;  return NULL;
    }
}

static inline size_t fmt_u64_dec(char *dst, uint64_t v) {
    char tmp[24];
    size_t n = 0;
    do {
        tmp[n++] = (char)('0' + (v % 10));
        v /= 10;
    } while (v > 0);
    for (size_t i = 0; i < n; i++) {
        dst[i] = tmp[n - 1 - i];
    }
    return n;
}

/* Content-Length to advertise. A HEAD response usually carries no body (Laravel strips it), so
 * report the length PHP declared, or nothing at all: a made-up 0 would be wrong. */
static inline bool job_content_length(const PhpJob *job, uint64_t *out) {
    if (__builtin_expect(job->is_head_req && job->resp_body_len == 0, 0)) {
        if (job->resp_head_cl < 0) return false;
        *out = (uint64_t)job->resp_head_cl;
        return true;
    }
    *out = (uint64_t)job->resp_body_len;
    return true;
}

static inline size_t job_wire_size(const PhpJob *job, size_t date_hdr_len, int close_after) {
    uint16_t st = (job->resp_status >= 100 && job->resp_status <= 599) ? job->resp_status : 500;
    size_t slen = 0;
    (void)http_status_line(st, &slen);
    if (slen == 0) slen = 15; /* "HTTP/1.1 NNN \r\n" */

    bool no_body_status = (st == 204 || st == 304 || (st >= 100 && st < 200));
    bool send_body = !no_body_status && !job->is_head_req;
    size_t ct_len = job->resp_ct_len > 0 ? job->resp_ct_len : 25; /* "text/plain; charset=utf-8" */

    char cl_tmp[24];
    uint64_t cl_val = 0;
    bool has_cl = !no_body_status && job_content_length(job, &cl_val);
    size_t cl_digits = has_cl ? fmt_u64_dec(cl_tmp, cl_val) : 0;
    size_t cl_line_len = has_cl ? (16 + cl_digits + 2) : 0; /* "Content-Length: " + digits + "\r\n" */
    size_t conn_line_len = close_after ? 19 : 0; /* "Connection: close\r\n" */

    return slen
        + date_hdr_len
        + (14 + ct_len + 2) /* "Content-Type: " + ct + "\r\n" */
        + cl_line_len
        + conn_line_len
        + job->resp_hdr_len
        + 2 /* "\r\n" */
        + (send_body ? job->resp_body_len : 0);
}

/* Framing of the header block: fixed Content-Length, chunked, or neither (HTTP/1.0 stream, which
 * the connection close delimits). */
enum { JOB_FRAME_LENGTH = 0, JOB_FRAME_CHUNKED = 1, JOB_FRAME_NONE = 2 };

static inline uint8_t *job_write_head(
    const PhpJob *job,
    const uint8_t *date_hdr,
    size_t date_hdr_len,
    int close_after,
    int framing,
    uint8_t *dst
) {
    uint8_t *p = dst;
    uint16_t st = (job->resp_status >= 100 && job->resp_status <= 599) ? job->resp_status : 500;
    size_t slen = 0;
    const char *sline = http_status_line(st, &slen);
    if (__builtin_expect(sline != NULL, 1)) {
        memcpy(p, sline, slen);
        p += slen;
    } else {
        memcpy(p, "HTTP/1.1 ", 9); p += 9;
        p[0] = (uint8_t)('0' + (st / 100));
        p[1] = (uint8_t)('0' + ((st / 10) % 10));
        p[2] = (uint8_t)('0' + (st % 10));
        p[3] = ' '; p[4] = '\r'; p[5] = '\n';
        p += 6;
    }

    if (date_hdr && date_hdr_len > 0) {
        memcpy(p, date_hdr, date_hdr_len);
        p += date_hdr_len;
    }

    memcpy(p, "content-type: ", 14); p += 14;
    if (job->resp_ct_len > 0) {
        const char *ct_src = job->resp_ct_heap ? job->resp_ct_heap : job->resp_ct_inline;
        memcpy(p, ct_src, job->resp_ct_len);
        p += job->resp_ct_len;
    } else {
        memcpy(p, "text/plain; charset=utf-8", 25);
        p += 25;
    }
    p[0] = '\r'; p[1] = '\n'; p += 2;

    bool no_body_status = (st == 204 || st == 304 || (st >= 100 && st < 200));
    uint64_t cl_val = 0;
    if (framing == JOB_FRAME_CHUNKED) {
        memcpy(p, "transfer-encoding: chunked\r\n", 28);
        p += 28;
    } else if (framing == JOB_FRAME_LENGTH && !no_body_status && job_content_length(job, &cl_val)) {
        memcpy(p, "content-length: ", 16); p += 16;
        p += fmt_u64_dec((char *)p, cl_val);
        p[0] = '\r'; p[1] = '\n'; p += 2;
    }

    if (__builtin_expect(close_after != 0, 0)) {
        memcpy(p, "connection: close\r\n", 19);
        p += 19;
    }

    if (job->resp_hdr_len > 0) {
        const char *hdr_src = job->resp_hdr_heap ? job->resp_hdr_heap : job->resp_hdr_inline;
        memcpy(p, hdr_src, job->resp_hdr_len);
        p += job->resp_hdr_len;
    }

    p[0] = '\r'; p[1] = '\n'; p += 2;
    return p;
}

static inline size_t job_write_wire(
    const PhpJob *job,
    const uint8_t *date_hdr,
    size_t date_hdr_len,
    int close_after,
    uint8_t *dst
) {
    uint8_t *p = job_write_head(job, date_hdr, date_hdr_len, close_after, JOB_FRAME_LENGTH, dst);
    uint16_t st = (job->resp_status >= 100 && job->resp_status <= 599) ? job->resp_status : 500;
    bool no_body_status = (st == 204 || st == 304 || (st >= 100 && st < 200));
    if (!no_body_status && !job->is_head_req && job->resp_body_len > 0) {
        const uint8_t *body_src = job->resp_body_heap ? job->resp_body_heap : job->resp_body_inline;
        memcpy(p, body_src, job->resp_body_len);
        p += job->resp_body_len;
    }

    return (size_t)(p - dst);
}

static void signal_worker_ready(BloodWorkerCtx *w) {
    if (!w->run_active) {
        w->run_active = 1;
        atomic_fetch_add_explicit(&w->pool->active_workers, 1, memory_order_release);
    }
    if (w->ready_signaled) return;
    w->ready_signaled = 1;
    BloodPhpPool *p = w->pool;
    pthread_mutex_lock(&p->ready_mu);
    p->ready_count++;
    pthread_cond_broadcast(&p->ready_cv);
    pthread_mutex_unlock(&p->ready_mu);
}

/* 100% LOCK-FREE Vyukov MPSC completion publish + exact sleep-boundary direct wake! */
static inline void publish_async_completion(BloodWorkerCtx *w, PhpJob *job) {
    BloodPhpPool *p = w->pool;
    uint32_t sidx = job->shard_idx;
    if (__builtin_expect(sidx >= p->num_shards, 0)) {
        async_job_clear(job);
        return;
    }
    ShardState *st = &p->shards[sidx];
    /* A stream job is still in use by its worker here; oxide_blood_php_destroy() frees it. */
    int is_stream = job->resp_is_stream;
    if (__builtin_expect(atomic_load_explicit(&st->closed, memory_order_acquire) != 0, 0)) {
        if (!is_stream) async_job_clear(job);
        return;
    }

    uint32_t pos = atomic_fetch_add_explicit(&st->done_tail, 1, memory_order_relaxed);
    RingSlot *slot = &st->done_slots[pos & SHARD_RING_MASK];
    while (__builtin_expect(atomic_load_explicit(&slot->seq, memory_order_acquire) != pos, 0)) {
        if (atomic_load_explicit(&st->closed, memory_order_acquire)) {
            if (!is_stream) async_job_clear(job);
            return;
        }
        CPU_RELAX();
    }
    slot->job = job;
    /* STLR paired with LDAR in arm_if_empty -> zero DMB ISH! */
    atomic_store_explicit(&slot->seq, pos + 1, memory_order_seq_cst);

    if (__builtin_expect(atomic_load_explicit(&st->reactor_armed, memory_order_seq_cst) != 0, 0)) {
        if (atomic_exchange_explicit(&st->reactor_armed, 0, memory_order_acq_rel) == 1) {
            if (w->wake_cb) {
                w->wake_cb(w->wake_ctx, sidx);
            }
        }
    }
}

/* ---------------- Streaming (PHP worker side) ---------------- */

static bool stream_reserve(PhpJob *job, size_t extra) {
    size_t need = job->st_pend_len + extra;
    if (need <= job->st_pend_cap) return true;
    size_t cap = job->st_pend_cap ? job->st_pend_cap * 2 : 4096;
    while (cap < need) cap *= 2;
    uint8_t *g = (uint8_t *)realloc(job->st_pend, cap);
    if (!g) return false;
    job->st_pend = g;
    job->st_pend_cap = cap;
    return true;
}

static void stream_begin(BloodWorkerCtx *w, PhpJob *job) {
    uint16_t sc = job->resp_status;
    pthread_mutex_lock(&job->st_mu);
    job->st_no_body = (job->is_head_req || sc == 204 || sc == 304 || (sc >= 100 && sc < 200)) ? 1 : 0;
    job->st_chunked = (!job->st_no_body && !job->is_http10) ? 1 : 0;
    job->st_queued = 1;
    pthread_mutex_unlock(&job->st_mu);
    /* Publish the headers right away: SSE clients must see the response open before the first event. */
    publish_async_completion(w, job);
}

/* Append one chunk, blocking while the client is too slow. Returns 0 once the client is gone. */
static int stream_write(BloodWorkerCtx *w, PhpJob *job, const uint8_t *data, size_t n) {
    ShardState *st = &w->pool->shards[job->shard_idx];
    while (n > 0) {
        size_t take = n > STREAM_CHUNK_MAX ? STREAM_CHUNK_MAX : n;
        pthread_mutex_lock(&job->st_mu);
        while (!job->st_aborted && job->st_pend_len >= STREAM_HIGH_WATER &&
               !atomic_load_explicit(&st->closed, memory_order_acquire)) {
            struct timespec ts;
            clock_gettime(CLOCK_MONOTONIC, &ts);
            ts.tv_nsec += 250000000L;
            if (ts.tv_nsec >= 1000000000L) { ts.tv_nsec -= 1000000000L; ts.tv_sec += 1; }
            pthread_cond_timedwait(&job->st_cv, &job->st_mu, &ts);
        }
        if (job->st_aborted || atomic_load_explicit(&st->closed, memory_order_acquire)) {
            pthread_mutex_unlock(&job->st_mu);
            return 0;
        }
        if (job->st_no_body) {
            pthread_mutex_unlock(&job->st_mu);
            return 1;
        }
        if (!stream_reserve(job, take + 32)) {
            job->st_error = 1;
            job->st_aborted = 1;
            pthread_mutex_unlock(&job->st_mu);
            return 0;
        }
        uint8_t *p = job->st_pend + job->st_pend_len;
        if (job->st_chunked) p += snprintf((char *)p, 24, "%zx\r\n", take);
        memcpy(p, data, take);
        p += take;
        if (job->st_chunked) { p[0] = '\r'; p[1] = '\n'; p += 2; }
        job->st_pend_len = (size_t)(p - job->st_pend);
        int need_publish = !job->st_queued;
        job->st_queued = 1;
        pthread_mutex_unlock(&job->st_mu);
        if (need_publish) publish_async_completion(w, job);
        data += take;
        n -= take;
    }
    return 1;
}

/* Hand the stream over to the reactor for good. With `failed` the terminating chunk is withheld so
 * the client can tell that the body was cut short. The job must not be touched afterwards. */
static void stream_finish(BloodWorkerCtx *w, PhpJob *job, int failed) {
    ShardState *st = &w->pool->shards[job->shard_idx];
    pthread_mutex_lock(&job->st_mu);
    if (failed) job->st_error = 1;
    if (job->st_chunked && !job->st_error && !job->st_aborted) {
        if (stream_reserve(job, 5)) {
            memcpy(job->st_pend + job->st_pend_len, "0\r\n\r\n", 5);
            job->st_pend_len += 5;
        } else {
            job->st_error = 1;
        }
    }
    job->st_finished = 1;
    int need_publish = !job->st_queued;
    job->st_queued = 1;
    int closed = atomic_load_explicit(&st->closed, memory_order_acquire);
    pthread_mutex_unlock(&job->st_mu);
    if (closed) return; /* reactor is gone; oxide_blood_php_destroy() frees the buffers */
    if (need_publish) publish_async_completion(w, job);
}

static void finish_current_job(BloodWorkerCtx *w, int status_code) {
    PhpJob *job = w->current_job;
    if (!job) return;
    w->current_job = NULL;
    job_finished(w, job);

    if (__builtin_expect(job->resp_is_stream != 0, 0)) {
        stream_finish(w, job, status_code != 1);
        return;
    }

    if (__builtin_expect(status_code != 1 && job->resp_status == 0, 0)) {
        job->resp_status = 500;
        const char *msg = "PHP worker failed";
        job_append_body_raw(job, (const uint8_t *)msg, strlen(msg));
    }
    publish_async_completion(w, job);
}

static inline PhpJob *try_pop_any(BloodPhpPool *p, uint32_t home) {
    PhpJob *job = try_pop_shard(&p->shards[home]);
    if (__builtin_expect(job != NULL, 1)) return job;
    for (uint32_t off = 1; off < p->num_shards; off++) {
        job = try_pop_shard(&p->shards[(home + off) % p->num_shards]);
        if (job) return job;
    }
    return NULL;
}

/* Sleeping-worker registration (call with sub_mu held). Invariant: sub_waiters + sub_tokens equals
 * the number of registered workers. Entering must be followed by a queue re-check before sleeping
 * (Dekker pairing with the submitter's push-then-read of sub_waiters). */
static inline void sub_waiter_enter(ShardState *st) {
    atomic_fetch_add_explicit(&st->sub_waiters, 1, memory_order_seq_cst);
    atomic_thread_fence(memory_order_seq_cst);
}

static inline void sub_waiter_leave(ShardState *st) {
    if (st->sub_tokens > 0) st->sub_tokens--;
    else atomic_fetch_sub_explicit(&st->sub_waiters, 1, memory_order_relaxed);
}

/* Wake one idle worker homed on `st`. Returns false when every worker there is busy or already woken. */
static inline bool sub_wake_one(ShardState *st) {
    if (atomic_load_explicit(&st->sub_waiters, memory_order_seq_cst) == 0) return false;
    bool woke = false;
    pthread_mutex_lock(&st->sub_mu);
    if (atomic_load_explicit(&st->sub_waiters, memory_order_relaxed) > 0) {
        atomic_fetch_sub_explicit(&st->sub_waiters, 1, memory_order_relaxed);
        st->sub_tokens++;
        /* A single signal could land on a Fiber worker that is at capacity and lose the wake. */
        if (st->sub_io_sleepers > 0) pthread_cond_broadcast(&st->sub_cv);
        else pthread_cond_signal(&st->sub_cv);
        woke = true;
    }
    pthread_mutex_unlock(&st->sub_mu);
    return woke;
}

static PhpJob *worker_dequeue_job(BloodWorkerCtx *w) {
    BloodPhpPool *p = w->pool;
    uint32_t home = w->home_shard;
    ShardState *home_st = &p->shards[home];

    PhpJob *job = try_pop_any(p, home);
    if (__builtin_expect(job != NULL, 1)) return job;

    if (__builtin_expect(atomic_load_explicit(&p->closing, memory_order_acquire) != 0, 0)) {
        return NULL;
    }

    /* Let the HTTP threads run once before sleeping: under load they queue the next request meanwhile,
     * which saves a futex sleep/wake pair. Do not spin here: workers and HTTP threads share cores. */
    sched_yield();
    if ((job = try_pop_any(p, home)) != NULL) return job;

    pthread_mutex_lock(&home_st->sub_mu);
    sub_waiter_enter(home_st);
    for (;;) {
        job = try_pop_any(p, home);
        if (job || atomic_load_explicit(&p->closing, memory_order_acquire)) {
            sub_waiter_leave(home_st);
            pthread_mutex_unlock(&home_st->sub_mu);
            return job;
        }
        if (home_st->sub_tokens > 0) {
            /* Woken, but another worker got there first: advertise again, then re-check. */
            home_st->sub_tokens--;
            sub_waiter_enter(home_st);
            continue;
        }
        pthread_cond_wait(&home_st->sub_cv, &home_st->sub_mu);
    }
}

/* ---------------- SAPI Bridge Callbacks (ZTS PHP worker OS thread) ---------------- */

/* Give PHP the request ID that the access log and the response use, in place of what the client sent
 * (which may be missing or invalid), and note the IDs for the log. `hdrs` has room for one more. */
static size_t job_apply_request_ids(PhpJob *job, RuntimeHeader *hdrs, size_t count, OxideLogContext *log) {
    log->trace_id[0] = '\0';
    size_t kept = 0;
    for (size_t i = 0; i < count; i++) {
        const RuntimeHeader *h = &hdrs[i];
        if (h->name_len == 11 && memcmp(h->name, "traceparent", 11) == 0) {
            oxide_trace_id_parse(h->value, h->value_len, log->trace_id);
        } else if (job->x_req_id_len > 0 && h->name_len == 12 && memcmp(h->name, "x-request-id", 12) == 0) {
            continue;
        }
        if (kept != i) hdrs[kept] = *h;
        kept++;
    }
    if (job->x_req_id_len > 0) {
        hdrs[kept++] = (RuntimeHeader){
            .name = "x-request-id", .name_len = 12, .value = (const char *)job->x_req_id, .value_len = job->x_req_id_len};
    }
    oxide_log_set_request_id(log, (const char *)job->x_req_id, job->x_req_id_len);
    return kept;
}

static void populate_job_to_creq(
    BloodWorkerCtx *w,
    PhpJob *job,
    int needs_laravel_hydration,
    OxideLogContext *log,
    RuntimeCRequest *out_req
) {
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
    out_req->headers = NULL;
    out_req->headers_len = 0;
    out_req->server_vars = NULL;
    out_req->server_vars_len = 0;
    out_req->query_params = NULL;
    out_req->query_params_len = 0;
    out_req->cookies = NULL;
    out_req->cookies_len = 0;
    out_req->post_params = NULL;
    out_req->post_params_len = 0;
    out_req->uploaded_files = NULL;
    out_req->uploaded_files_len = 0;

    RuntimeHeader *hdrs_ptr;
    size_t hdr_count;

    if (__builtin_expect(job->headers_parsed != 0, 1)) {
        hdrs_ptr = job->parsed_hdrs;
        hdr_count = job->parsed_hdr_count;
    } else {
        int32_t negotiated_enc = OXIDE_ENC_NONE;
        hdr_count = parse_raw_wire_headers(
            job->raw_headers,
            job->raw_headers_len,
            w->hdr_buf,
            WORKER_HDR_CAP,
            w->hdr_name_arena,
            sizeof(w->hdr_name_arena),
            job->has_accept_enc,
            &negotiated_enc
        );
        job->enc_flag = negotiated_enc;
        hdrs_ptr = w->hdr_buf;
    }
    hdr_count = job_apply_request_ids(job, hdrs_ptr, hdr_count, log);
    w->log_ctx = log;

    if (__builtin_expect(!needs_laravel_hydration, 1)) {
        out_req->headers = hdrs_ptr;
        out_req->headers_len = hdr_count;
    } else {
        if (!w->hydration_inited) {
            oxide_hydration_init(&w->hydration);
            w->hydration_inited = 1;
        }
        oxide_hydrate_laravel_request(
            &w->hydration,
            hdrs_ptr,
            hdr_count,
            (const char *)job->method,
            job->method_len,
            (const char *)job->uri,
            job->uri_len,
            (const char *)job->path,
            job->path_len,
            (const char *)job->query,
            job->query_len,
            (const char *)job->body,
            job->body_len,
            (const char *)job->remote_addr,
            job->remote_addr_len,
            job->trust_forwarded,
            runtime_php_max_input_vars(),
            out_req
        );
        if (__builtin_expect(w->hydration.vars_truncated, 0)) {
            static const char msg[] = "input variables exceeded max_input_vars; the rest were dropped";
            oxide_log_message(OXIDE_LOG_WARN, "runtime", msg, sizeof(msg) - 1, w->worker_id, log);
        }
    }
}

static inline void job_append_gateway_headers(BloodWorkerCtx *w, PhpJob *job) {
    BloodPhpPool *p = w->pool;
    if (__builtin_expect(atomic_load_explicit(&p->gateway_mode, memory_order_relaxed) == 0, 1)) return;
    uint64_t infl = oxide_blood_php_in_flight((uint64_t)(uintptr_t)p);
    uint64_t workers = atomic_load_explicit(&p->active_workers, memory_order_relaxed);
    uint64_t peak = 0;
    for (uint32_t i = 0; i < p->num_workers; i++) {
        uint64_t pm = atomic_load_explicit(&p->ctxs[i].peak_memory_bytes, memory_order_relaxed);
        if (pm > peak) peak = pm;
    }
    uint64_t mb_x10 = (peak * 10ULL) / (1024ULL * 1024ULL);
    int draining = atomic_load_explicit(&p->closing, memory_order_relaxed) ? 1 : 0;
    char lbuf[160];
    int ln;
    if (draining) {
        ln = snprintf(lbuf, sizeof(lbuf),
                      "X-Oxide-Load: in_flight=%llu;workers=%llu;mem_mb=%llu.%llu;draining=1\r\nX-Oxide-Draining: 1\r\n",
                      (unsigned long long)infl, (unsigned long long)workers,
                      (unsigned long long)(mb_x10 / 10ULL), (unsigned long long)(mb_x10 % 10ULL));
    } else {
        ln = snprintf(lbuf, sizeof(lbuf),
                      "X-Oxide-Load: in_flight=%llu;workers=%llu;mem_mb=%llu.%llu\r\n",
                      (unsigned long long)infl, (unsigned long long)workers,
                      (unsigned long long)(mb_x10 / 10ULL), (unsigned long long)(mb_x10 % 10ULL));
    }
    if (ln > 0) job_append_hdr_raw(job, lbuf, (size_t)ln);
}

/* Out of memory while building the response: a clean 500 beats a silently truncated 200. */
static inline void job_guard_oom(PhpJob *job) {
    if (__builtin_expect(job->resp_oom == 0, 1)) return;
    async_job_clear_response(job);
    job->resp_status = 500;
    static const char msg[] = "Response too large for available memory";
    job_append_body_raw(job, (const uint8_t *)msg, sizeof(msg) - 1);
}

static inline void job_finalize_response(
    BloodWorkerCtx *w,
    PhpJob *job,
    uint16_t status,
    const RuntimeHeader *headers,
    size_t headers_len,
    const uint8_t *body,
    size_t body_len
) {
    int gw = atomic_load_explicit(&w->pool->gateway_mode, memory_order_relaxed);
    job->resp_status = status;
    job->resp_is_stream = 0;
    job->resp_did_compress = 0;
    job->resp_cacheable = 0;
    JobHeaderFlags hfl = job_set_headers(job, headers, headers_len, gw);
    job_append_gateway_headers(w, job);

    if (__builtin_expect(job->cache_fill && status == 200 && !hfl.forbids_edge_cache, 0)) {
        job->resp_cacheable = 1;
        if (body && body_len > 0) {
            job_append_body_raw(job, body, body_len);
        }
        job_guard_oom(job);
        return;
    }

    bool compressed = false;
    if (__builtin_expect(job->enc_flag != OXIDE_ENC_NONE && !hfl.has_content_encoding && body && body_len >= COMPRESS_MIN_BYTES, 0)) {
        const char *ct_ptr = job->resp_ct_heap ? job->resp_ct_heap : job->resp_ct_inline;
        if (is_compressible_ct(ct_ptr, job->resp_ct_len)) {
            size_t csz = worker_try_compress(w, job->enc_flag, body, body_len);
            if (csz > 0) {
                job_append_body_raw(job, w->comp_scratch, csz);
                if (job->enc_flag == OXIDE_ENC_ZSTD) {
                    static const char h[] = "content-encoding: zstd\r\nvary: Accept-Encoding\r\n";
                    job_append_hdr_raw(job, h, sizeof(h) - 1);
                } else {
                    static const char h[] = "content-encoding: gzip\r\nvary: Accept-Encoding\r\n";
                    job_append_hdr_raw(job, h, sizeof(h) - 1);
                }
                job->resp_did_compress = (uint8_t)job->enc_flag;
                w->compressed_local++;
                atomic_store_explicit(&w->compressed_responses, w->compressed_local, memory_order_relaxed);
                compressed = true;
            }
        }
    }
    if (!compressed && body && body_len > 0) {
        job_append_body_raw(job, body, body_len);
    }
    job_guard_oom(job);
}

static int cb_next_request(void *ctx, int needs_laravel_hydration, RuntimeCRequest *out_req) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;

    if (__builtin_expect(!w->run_active, 0)) {
        signal_worker_ready(w);
    }

    if (__builtin_expect(w->current_job != NULL, 0)) {
        finish_current_job(w, -1);
    }

    worker_set_busy(w, 0);
    w->log_ctx = NULL;
    PhpJob *job = worker_dequeue_job(w);
    if (__builtin_expect(!job, 0)) {
        return 0;
    }
    job_started(w, job);

    w->current_job = job;
    w->run_events++;
    w->response_sent = 0;
    w->request_counted = 0;

    populate_job_to_creq(w, job, needs_laravel_hydration, &w->sync_log, out_req);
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
    PhpJob *job = w->current_job;
    if (!job) return;

    w->response_sent = 1;
    w->request_counted = 1;
    w->php_requests_local++;
    atomic_store_explicit(&w->php_requests, w->php_requests_local, memory_order_relaxed);

    if (__builtin_expect(job->resp_is_stream != 0, 0)) {
        /* Headers are already on the wire (e.g. the handler threw mid-stream): cut the stream. */
        finish_current_job(w, -1);
        return;
    }
    job_finalize_response(w, job, status, headers, headers_len, body, body_len);
    finish_current_job(w, 1);
}

static int cb_start_stream(
    void *ctx,
    uint16_t status,
    const RuntimeHeader *headers,
    size_t headers_len
) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    PhpJob *job = w->current_job;
    if (!job) return 0;

    w->response_sent = 1;
    int gw = atomic_load_explicit(&w->pool->gateway_mode, memory_order_relaxed);
    job->resp_status = status;
    job->resp_is_stream = 1;
    job->resp_did_compress = 0;
    job->resp_cacheable = 0;
    (void)job_set_headers(job, headers, headers_len, gw);
    job_append_gateway_headers(w, job);
    stream_begin(w, job);
    return 1;
}

static int cb_send_chunk(void *ctx, const uint8_t *chunk, size_t chunk_len) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    PhpJob *job = w->current_job;
    if (!job || !job->resp_is_stream) return 0;
    return stream_write(w, job, chunk, chunk ? chunk_len : 0);
}

static void cb_finish_stream(void *ctx, int ok) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (!w->request_counted) {
        w->request_counted = 1;
        w->php_requests_local++;
        atomic_store_explicit(&w->php_requests, w->php_requests_local, memory_order_relaxed);
    }
    finish_current_job(w, ok ? 1 : -1);
}

static int cb_after_request(void *ctx, size_t memory_bytes) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    BloodPhpPool *p = w->pool;

    if (__builtin_expect(!w->response_sent && w->current_job != NULL, 0)) {
        w->current_job->resp_status = 500;
        const char *msg = "PHP worker returned no response";
        job_append_body_raw(w->current_job, (const uint8_t *)msg, strlen(msg));
        finish_current_job(w, 1);
    }

    if (__builtin_expect(!w->request_counted, 0)) {
        w->request_counted = 1;
        w->php_requests_local++;
        atomic_store_explicit(&w->php_requests, w->php_requests_local, memory_order_relaxed);
    }

    if (__builtin_expect(w->hydration_inited && w->hydration.staged_len > 0 && w->active_fiber_jobs == 0, 0)) {
        oxide_hydration_cleanup_files(&w->hydration);
    }

    uint64_t mem64 = (uint64_t)memory_bytes;
    atomic_store_explicit(&w->current_memory_bytes, mem64, memory_order_relaxed);
    if (__builtin_expect(mem64 > w->peak_mem_local, 0)) {
        w->peak_mem_local = mem64;
        atomic_store_explicit(&w->peak_memory_bytes, mem64, memory_order_relaxed);
    }

    w->requests_on_worker++;
    int flags = RUNTIME_AFTER_CONTINUE;

    if (__builtin_expect(
            (p->max_requests > 0 && w->requests_on_worker >= p->max_requests) ||
            (p->max_memory_bytes > 0 && mem64 >= p->max_memory_bytes),
            0)) {
        w->requests_on_worker = 0;
        w->recycles_local++;
        atomic_store_explicit(&w->worker_recycles, w->recycles_local, memory_order_relaxed);
        flags |= RUNTIME_AFTER_RECYCLE;
    } else if (__builtin_expect(p->gc_interval > 0 && (w->requests_on_worker % p->gc_interval) == 0, 0)) {
        w->gc_runs_local++;
        atomic_store_explicit(&w->gc_runs, w->gc_runs_local, memory_order_relaxed);
        flags |= RUNTIME_AFTER_GC;
    }

    return flags;
}

static void cb_log_message(void *ctx, int level, const char *message, size_t len) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    oxide_log_message(level, "php", message, len, w->worker_id, w->log_ctx);
}

static void cb_request_event(void *ctx, int kind) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (kind == RUNTIME_REQ_TIMED_OUT) {
        if (w->current_job) w->current_job->resp_timed_out = 1;
    } else if (kind == RUNTIME_REQ_PHP_ERROR) {
        atomic_fetch_add_explicit(&w->php_errors, 1, memory_order_relaxed);
    }
}

/* ---------------- Fiber Async Event Loop + Async I/O Callbacks ---------------- */

static OxideAsyncIoEngine *pool_ensure_async_io(BloodPhpPool *p) {
    OxideAsyncIoEngine *eng = atomic_load_explicit(&p->async_io, memory_order_acquire);
    if (__builtin_expect(eng != NULL, 1)) return eng;
    pthread_mutex_lock(&p->async_io_mu);
    eng = atomic_load_explicit(&p->async_io, memory_order_relaxed);
    if (!eng) {
        eng = oxide_async_io_create();
        atomic_store_explicit(&p->async_io, eng, memory_order_release);
    }
    pthread_mutex_unlock(&p->async_io_mu);
    return eng;
}

static void worker_deliver_io_completion(void *worker_ctx, OxideIoCompletion *comp) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)worker_ctx;
    if (!w || !comp) { oxide_io_completion_free(comp); return; }
    comp->next = NULL;
    pthread_mutex_lock(&w->io_mu);
    if (w->io_tail) w->io_tail->next = comp;
    else w->io_head = comp;
    w->io_tail = comp;
    pthread_mutex_unlock(&w->io_mu);

    ShardState *home_st = &w->pool->shards[w->home_shard];
    pthread_mutex_lock(&home_st->sub_mu);
    pthread_cond_broadcast(&home_st->sub_cv);
    pthread_mutex_unlock(&home_st->sub_mu);
}

/* Operation IDs carry the Fiber slot that started them (bits 0-7) and the slot's generation (8-23), so
 * that log lines written after the Fiber resumes are attributed to its own request. */
static uint64_t worker_next_op_id(BloodWorkerCtx *w) {
    uint64_t owner = 0;
    if (w->log_ctx >= w->fiber_logs && w->log_ctx < w->fiber_logs + MAX_WORKER_FIBERS) {
        uint64_t slot = (uint64_t)(w->log_ctx - w->fiber_logs);
        owner = ((uint64_t)w->fiber_log_gens[slot] << 8) | slot;
    }
    return (++w->next_op_id << 24) | owner;
}

static const OxideLogContext *worker_op_log_ctx(BloodWorkerCtx *w, uint64_t op_id) {
    uint16_t gen = (uint16_t)(op_id >> 8);
    size_t slot = op_id & 0xFF;
    return gen != 0 && w->fiber_log_gens[slot] == gen ? &w->fiber_logs[slot] : NULL;
}

static int emit_io_comp_to_event(BloodWorkerCtx *w, OxideIoCompletion *comp, RuntimeEvent *out_ev) {
    oxide_io_completion_free(w->last_io_comp);
    w->last_io_comp = comp;
    if (w->pending_io_ops > 0) w->pending_io_ops--;
    w->log_ctx = worker_op_log_ctx(w, comp->op_id);

    memset(out_ev, 0, sizeof(*out_ev));
    out_ev->event_type = RUNTIME_EVENT_IO_DONE;
    out_ev->id = comp->op_id;
    out_ev->io_kind = comp->io_kind;
    out_ev->io_ok = comp->io_ok;
    out_ev->http_status = comp->http_status;
    out_ev->http_headers = comp->http_headers;
    out_ev->http_headers_len = comp->http_headers_len;
    out_ev->io_body = comp->body;
    out_ev->io_body_len = comp->body_len;
    out_ev->io_error = comp->error;
    out_ev->io_error_len = comp->error_len;
    return RUNTIME_EVENT_IO_DONE;
}

static OxideIoCompletion *worker_try_pop_io(BloodWorkerCtx *w) {
    pthread_mutex_lock(&w->io_mu);
    OxideIoCompletion *c = w->io_head;
    if (c) {
        w->io_head = c->next;
        if (!w->io_head) w->io_tail = NULL;
        c->next = NULL;
    }
    pthread_mutex_unlock(&w->io_mu);
    return c;
}

static void worker_purge_done_files(BloodWorkerCtx *w) {
    for (size_t i = 0; i < w->done_files_len; i++) {
        oxide_staged_files_free(w->done_files[i].files, w->done_files[i].len);
    }
    w->done_files_len = 0;
}

static void worker_retire_fiber_files(BloodWorkerCtx *w, int slot) {
    if (!w->fiber_files[slot]) return;
    if (w->done_files_len == MAX_WORKER_FIBERS) worker_purge_done_files(w);
    w->done_files[w->done_files_len].files = w->fiber_files[slot];
    w->done_files[w->done_files_len].len = w->fiber_files_len[slot];
    w->done_files_len++;
    w->fiber_files[slot] = NULL;
    w->fiber_files_len[slot] = 0;
}

static int emit_fiber_request(
    BloodWorkerCtx *w,
    PhpJob *job,
    int needs_laravel_hydration,
    RuntimeEvent *out_ev,
    RuntimeCRequest *out_req
) {
    uint64_t req_id = ++w->next_fiber_req_id;
    int slot = -1;
    job_started(w, job);
    for (int i = 0; i < MAX_WORKER_FIBERS; i++) {
        if (!w->fiber_jobs[i]) { slot = i; break; }
    }
    w->run_events++;
    if (slot < 0) {
        job->resp_status = 503;
        const char *msg = "Worker fiber table full";
        job_append_body_raw(job, (const uint8_t *)msg, strlen(msg));
        job_finished(w, job);
        publish_async_completion(w, job);
        return -1;
    }
    w->fiber_jobs[slot] = job;
    w->fiber_req_ids[slot] = req_id;
    w->active_fiber_jobs++;
    if (++w->fiber_log_gens[slot] == 0) w->fiber_log_gens[slot] = 1; /* 0 means no owner */
    populate_job_to_creq(w, job, needs_laravel_hydration, &w->fiber_logs[slot], out_req);
    w->fiber_files[slot] = NULL;
    w->fiber_files_len[slot] = 0;
    if (w->hydration_inited && w->hydration.staged_len > 0) {
        w->fiber_files[slot] = oxide_hydration_detach_files(&w->hydration, &w->fiber_files_len[slot]);
    }
    memset(out_ev, 0, sizeof(*out_ev));
    out_ev->event_type = RUNTIME_EVENT_REQUEST;
    out_ev->id = req_id;
    return RUNTIME_EVENT_REQUEST;
}

static int cb_poll_event(
    void *ctx,
    uint32_t active_fibers,
    uint32_t max_fibers,
    int needs_laravel_hydration,
    RuntimeEvent *out_event,
    RuntimeCRequest *out_req
) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (__builtin_expect(!w->run_active, 0)) {
        signal_worker_ready(w);
    }

    worker_purge_done_files(w);
    w->log_ctx = NULL;

    BloodPhpPool *p = w->pool;
    uint32_t home = w->home_shard;
    ShardState *home_st = &p->shards[home];

    for (;;) {
        /* 1. Always prioritize ready async I/O completions */
        OxideIoCompletion *comp = worker_try_pop_io(w);
        if (comp) {
            return emit_io_comp_to_event(w, comp, out_event);
        }

        int closing = atomic_load_explicit(&p->closing, memory_order_acquire);

        /* 2. If room for new Fibers and not closing, try lock-free request pop */
        if (!closing && active_fibers < max_fibers) {
            PhpJob *job = try_pop_any(p, home);
            if (job) {
                int rc = emit_fiber_request(w, job, needs_laravel_hydration, out_event, out_req);
                if (rc >= 0) return rc;
                continue;
            }
        }

        /* 3. Shutdown check once active fibers or pending IO drain */
        if (closing && (active_fibers == 0 || w->pending_io_ops == 0)) {
            out_event->event_type = RUNTIME_EVENT_SHUTDOWN;
            return RUNTIME_EVENT_SHUTDOWN;
        }
        if (active_fibers >= max_fibers && w->pending_io_ops == 0) {
            /* Every Fiber slot is taken yet nothing can ever resume one: end this incarnation so
             * the supervisor restarts the worker. */
            return RUNTIME_EVENT_NONE;
        }

        /* 4. Sleep on home_st->sub_cv until either a new HTTP job OR an I/O completion arrives.
         * Only advertise in sub_waiters when this worker actually has capacity for new HTTP jobs. */
        int can_accept = (!closing && active_fibers < max_fibers) ? 1 : 0;
        PhpJob *job = NULL;
        pthread_mutex_lock(&home_st->sub_mu);
        if (can_accept) sub_waiter_enter(home_st);
        else home_st->sub_io_sleepers++;
        for (;;) {
            comp = worker_try_pop_io(w);
            if (comp) break;
            closing = atomic_load_explicit(&p->closing, memory_order_acquire);
            if (can_accept && !closing) {
                job = try_pop_any(p, home);
                if (job) break;
            }
            /* The outer loop decides what shutdown means for the Fibers still running. */
            if (closing && (can_accept || active_fibers == 0 || w->pending_io_ops == 0)) break;
            if (can_accept && home_st->sub_tokens > 0) {
                home_st->sub_tokens--;
                sub_waiter_enter(home_st);
                continue;
            }
            pthread_cond_wait(&home_st->sub_cv, &home_st->sub_mu);
        }
        bool pass_on = false;
        if (can_accept) {
            /* Leaving for an I/O completion with a token in hand would swallow a job's wake-up. */
            pass_on = comp != NULL && home_st->sub_tokens > 0;
            sub_waiter_leave(home_st);
        } else {
            home_st->sub_io_sleepers--;
        }
        pthread_mutex_unlock(&home_st->sub_mu);
        if (pass_on) {
            for (uint32_t k = 0; k < p->num_shards; k++) {
                if (sub_wake_one(&p->shards[(home + k) % p->num_shards])) break;
            }
        }
        if (comp) return emit_io_comp_to_event(w, comp, out_event);
        if (job) {
            int rc = emit_fiber_request(w, job, needs_laravel_hydration, out_event, out_req);
            if (rc >= 0) return rc;
        }
    }
}

static int cb_finish_request(
    void *ctx,
    uint64_t req_id,
    uint16_t status,
    const RuntimeHeader *headers,
    size_t headers_len,
    const uint8_t *body,
    size_t body_len,
    size_t memory_bytes
) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    PhpJob *job = NULL;
    for (int i = 0; i < MAX_WORKER_FIBERS; i++) {
        if (w->fiber_jobs[i] && w->fiber_req_ids[i] == req_id) {
            job = w->fiber_jobs[i];
            w->fiber_jobs[i] = NULL;
            w->fiber_req_ids[i] = 0;
            worker_retire_fiber_files(w, i);
            if (w->active_fiber_jobs > 0) w->active_fiber_jobs--;
            break;
        }
    }

    if (job) {
        w->php_requests_local++;
        atomic_store_explicit(&w->php_requests, w->php_requests_local, memory_order_relaxed);
        job_finalize_response(w, job, status, headers, headers_len, body, body_len);
        job_finished(w, job);
        if (w->active_fiber_jobs == 0) worker_set_busy(w, 0);
        publish_async_completion(w, job);
    }

    w->request_counted = 1;
    w->response_sent = 1;
    return cb_after_request(ctx, memory_bytes);
}

static uint64_t cb_submit_sleep(void *ctx, uint64_t delay_ms) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (w->pending_io_ops >= OXIDE_MAX_PENDING_IO_OPS) return 0;
    OxideAsyncIoEngine *eng = pool_ensure_async_io(w->pool);
    if (!eng) return 0;
    uint64_t op_id = worker_next_op_id(w);
    w->pending_io_ops++;
    atomic_fetch_add_explicit(&w->async_io_ops, 1, memory_order_relaxed);
    if (!oxide_async_io_submit_sleep(eng, w, worker_deliver_io_completion, op_id, delay_ms)) {
        w->pending_io_ops--;
        return 0;
    }
    return op_id;
}

static uint64_t cb_submit_http(
    void *ctx,
    const char *method,
    size_t method_len,
    const char *url,
    size_t url_len,
    const RuntimeHeader *headers,
    size_t headers_len,
    const uint8_t *body,
    size_t body_len
) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (w->pending_io_ops >= OXIDE_MAX_PENDING_IO_OPS) return 0;
    OxideAsyncIoEngine *eng = pool_ensure_async_io(w->pool);
    if (!eng) return 0;
    uint64_t op_id = worker_next_op_id(w);
    w->pending_io_ops++;
    atomic_fetch_add_explicit(&w->async_io_ops, 1, memory_order_relaxed);
    if (!oxide_async_io_submit_http(eng, w, worker_deliver_io_completion, op_id,
                                    method, method_len, url, url_len, headers, headers_len, body, body_len)) {
        w->pending_io_ops--;
        return 0;
    }
    return op_id;
}

static uint64_t cb_submit_redis(
    void *ctx,
    const char *url,
    size_t url_len,
    const RuntimeHeader *args,
    size_t args_len
) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (!args || args_len == 0 || w->pending_io_ops >= OXIDE_MAX_PENDING_IO_OPS) return 0;
    OxideAsyncIoEngine *eng = pool_ensure_async_io(w->pool);
    if (!eng) return 0;
    uint64_t op_id = worker_next_op_id(w);
    w->pending_io_ops++;
    atomic_fetch_add_explicit(&w->async_io_ops, 1, memory_order_relaxed);
    if (!oxide_async_io_submit_redis(eng, w, worker_deliver_io_completion, op_id, url, url_len, args, args_len)) {
        w->pending_io_ops--;
        return 0;
    }
    return op_id;
}

/* ---------------- AMQP Consumer & Publisher SAPI Callbacks ---------------- */

static void finish_current_amqp_job(BloodWorkerCtx *w, int outcome, const char *error_msg, size_t error_len) {
    OxideAmqpJob *job = w->current_amqp_job;
    if (!job) return;
    w->current_amqp_job = NULL;
    time_hist_observe(&w->amqp_time, w->amqp_started_ns, host_monotonic_ns());
    oxide_amqp_consumer_finish_job(w->pool->amqp_cons, job, outcome, error_msg, error_len);
}

static int cb_next_amqp_delivery(void *ctx, RuntimeCAmqpDelivery *out_delivery) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (__builtin_expect(!w->run_active, 0)) {
        signal_worker_ready(w);
    }
    finish_current_amqp_job(w, RUNTIME_AMQP_ERROR, NULL, 0);
    if (!w->pool->amqp_cons) return 0;
    worker_set_busy(w, 0);
    w->log_ctx = NULL;
    OxideAmqpJob *job = oxide_amqp_consumer_pop_job(w->pool->amqp_cons, out_delivery);
    if (!job) return 0;
    worker_set_busy(w, 1);
    w->current_amqp_job = job;
    w->amqp_started_ns = host_monotonic_ns();
    oxide_log_set_request_id(&w->sync_log, out_delivery->correlation_id, out_delivery->correlation_id_len);
    w->sync_log.trace_id[0] = '\0';
    for (size_t i = 0; i < out_delivery->headers_len; i++) {
        const RuntimeHeader *h = &out_delivery->headers[i];
        if (ascii_ieq_n(h->name, h->name_len, "traceparent", 11)) {
            oxide_trace_id_parse(h->value, h->value_len, w->sync_log.trace_id);
        }
    }
    w->log_ctx = &w->sync_log;
    w->run_events++;
    w->amqp_outcome_sent = 0;
    w->request_counted = 0;
    return 1;
}

static void cb_finish_amqp_delivery(
    void *ctx,
    int outcome,
    const char *error_msg,
    size_t error_len
) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (w->amqp_outcome_sent) return;
    w->amqp_outcome_sent = 1;
    w->request_counted = 1;
    w->php_requests_local++;
    atomic_store_explicit(&w->php_requests, w->php_requests_local, memory_order_relaxed);
    finish_current_amqp_job(w, outcome, error_msg, error_len);
}

static int cb_publish_amqp(
    void *ctx,
    const RuntimeCAmqpPublish *req,
    char *err_buf,
    size_t err_buf_cap,
    size_t *out_err_len
) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    if (!w || !w->pool || w->pool->amqp_pub_count == 0) {
        const char *msg = "AMQP publisher is not configured (set OXIDE_AMQP_URL)";
        size_t n = strlen(msg);
        if (err_buf && err_buf_cap > 0) {
            size_t cp = n < err_buf_cap - 1 ? n : err_buf_cap - 1;
            memcpy(err_buf, msg, cp);
            err_buf[cp] = '\0';
            if (out_err_len) *out_err_len = cp;
        } else if (out_err_len) {
            *out_err_len = 0;
        }
        return 0;
    }
    return oxide_amqp_publisher_publish(
        w->pool->amqp_pubs[w->worker_id % w->pool->amqp_pub_count], req, err_buf, err_buf_cap, out_err_len);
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
) {
    if (!script_path || script_path_len == 0) return 0;
    if (workers == 0) workers = 1;
    if (num_shards == 0) num_shards = 1;
    if (num_shards > MAX_SHARDS) num_shards = MAX_SHARDS;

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

    BloodPhpPool *p = NULL;
    if (posix_memalign((void **)&p, 128, sizeof(BloodPhpPool)) != 0 || !p) {
        free(script_c);
        runtime_php_shutdown();
        return 0;
    }
    memset(p, 0, sizeof(*p));

    p->script_path = script_c;
    p->num_workers = workers;
    p->num_shards = num_shards;
    p->max_queue = max_queue;
    p->max_requests = max_requests;
    p->max_memory_bytes = max_memory_mb * 1024ULL * 1024ULL;
    p->gc_interval = gc_interval;
    p->worker_opts.request_timeout_secs = request_timeout_secs;
    p->worker_opts.expose_errors = expose_errors ? 1 : 0;

    if (posix_memalign((void **)&p->shards, 128, sizeof(ShardState) * num_shards) != 0 || !p->shards) {
        free(p->script_path);
        free(p);
        runtime_php_shutdown();
        return 0;
    }
    memset(p->shards, 0, sizeof(ShardState) * num_shards);

    if (posix_memalign((void **)&p->ctxs, 128, sizeof(BloodWorkerCtx) * workers) != 0 || !p->ctxs) {
        free(p->shards);
        free(p->script_path);
        free(p);
        runtime_php_shutdown();
        return 0;
    }
    memset(p->ctxs, 0, sizeof(BloodWorkerCtx) * workers);
    p->threads = (pthread_t *)calloc(workers, sizeof(pthread_t));

    for (uint32_t s = 0; s < num_shards; s++) {
        ShardState *st = &p->shards[s];
        pthread_mutex_init(&st->sub_mu, NULL);
        pthread_cond_init(&st->sub_cv, NULL);
        atomic_store_explicit(&st->reactor_armed, 0, memory_order_relaxed);
        for (uint32_t i = 0; i < SHARD_SLAB_JOBS; i++) {
            atomic_store_explicit(&st->sub_slots[i].seq, i, memory_order_relaxed);
            atomic_store_explicit(&st->done_slots[i].seq, i, memory_order_relaxed);
        }
        st->slab = (PhpJob *)calloc(SHARD_SLAB_JOBS, sizeof(PhpJob));
        if (st->slab) {
            pthread_condattr_t ca;
            pthread_condattr_init(&ca);
            pthread_condattr_setclock(&ca, CLOCK_MONOTONIC);
            for (uint32_t i = 0; i < SHARD_SLAB_JOBS; i++) {
                pthread_mutex_init(&st->slab[i].st_mu, NULL);
                pthread_cond_init(&st->slab[i].st_cv, &ca);
                st->slab[i].resp_head_cl = -1;
                st->slab[i].shard_idx = s;
                st->slab[i].next_free = (i + 1 < SHARD_SLAB_JOBS) ? &st->slab[i + 1] : NULL;
            }
            pthread_condattr_destroy(&ca);
            st->free_head = &st->slab[0];
        }
    }

    for (uint32_t i = 0; i < workers; i++) {
        p->ctxs[i].pool = p;
        p->ctxs[i].worker_id = i;
        p->ctxs[i].home_shard = i % num_shards;
        pthread_mutex_init(&p->ctxs[i].io_mu, NULL);
    }

    pthread_mutex_init(&p->ready_mu, NULL);
    pthread_cond_init(&p->ready_cv, NULL);
    pthread_mutex_init(&p->async_io_mu, NULL);
    atomic_store_explicit(&p->no_workers_since_ms, host_monotonic_ms(), memory_order_relaxed);

    return (uint64_t)(uintptr_t)p;
}

void oxide_blood_php_set_gateway_mode(uint64_t pool_handle, int32_t enabled) {
    if (!pool_handle) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    atomic_store_explicit(&p->gateway_mode, enabled ? 1 : 0, memory_order_release);
}

/* Supervisor, called whenever the worker script has ended: fails what it left unanswered and decides
 * whether to run it again. It never gives up before shutdown, because a pool that silently loses its
 * workers cannot recover on its own. */
static int cb_worker_stopped(void *ctx, int rc) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    BloodPhpPool *p = w->pool;
    w->log_ctx = NULL;

    if (w->run_active) {
        w->run_active = 0;
        atomic_store_explicit(&p->no_workers_since_ms, host_monotonic_ms(), memory_order_relaxed);
        atomic_fetch_sub_explicit(&p->active_workers, 1, memory_order_release);
    }

    if (!w->ready_signaled) {
        pthread_mutex_lock(&p->ready_mu);
        p->failed_count++;
        pthread_cond_broadcast(&p->ready_cv);
        pthread_mutex_unlock(&p->ready_mu);
        return 0;
    }

    if (w->current_job) finish_current_job(w, -1);
    finish_current_amqp_job(w, RUNTIME_AMQP_ERROR, NULL, 0);
    int failed_fibers = 0;
    for (int fi = 0; fi < MAX_WORKER_FIBERS; fi++) {
        if (w->fiber_jobs[fi]) {
            failed_fibers++;
            PhpJob *fj = w->fiber_jobs[fi];
            w->fiber_jobs[fi] = NULL;
            w->fiber_req_ids[fi] = 0;
            worker_retire_fiber_files(w, fi);
            fj->resp_status = (rc == RUNTIME_WORKER_TIMED_OUT) ? 504 : 500;
            fj->resp_timed_out = (rc == RUNTIME_WORKER_TIMED_OUT) ? 1 : 0;
            const char *msg = (rc == RUNTIME_WORKER_TIMED_OUT) ? "Gateway Timeout" : "Internal Server Error";
            job_append_body_raw(fj, (const uint8_t *)msg, strlen(msg));
            job_finished(w, fj);
            publish_async_completion(w, fj);
        }
    }
    /* One fatal error takes every Fiber of the worker down with it: count it once. */
    if (failed_fibers > 0 && rc == RUNTIME_WORKER_EXITED) cb_request_event(w, RUNTIME_REQ_PHP_ERROR);
    w->active_fiber_jobs = 0;
    worker_set_busy(w, 0);
    worker_purge_done_files(w);
    if (w->hydration_inited) {
        oxide_hydration_cleanup_files(&w->hydration);
    }
    w->requests_on_worker = 0;
    atomic_store_explicit(&w->current_memory_bytes, 0, memory_order_relaxed);

    if (atomic_load_explicit(&p->closing, memory_order_acquire) || rc == RUNTIME_WORKER_SHUTDOWN) {
        return 0;
    }

    atomic_fetch_add_explicit(&w->worker_restarts, 1, memory_order_relaxed);
    if (w->run_events > 0) {
        /* It was serving traffic: one bad request must not cost capacity, so restart at once. */
        w->backoff_ms = WORKER_BACKOFF_MIN_MS;
        w->run_events = 0;
        return 1;
    }
    uint64_t backoff_ms = w->backoff_ms ? w->backoff_ms : WORKER_BACKOFF_MIN_MS;
    oxide_log_printf(OXIDE_LOG_ERROR, "runtime", "worker %u stopped before serving a request; retrying in %llu ms",
                     w->worker_id, (unsigned long long)backoff_ms);
    uint64_t until = host_monotonic_ms() + backoff_ms;
    while (!atomic_load_explicit(&p->closing, memory_order_acquire) && host_monotonic_ms() < until) {
        usleep(20000);
    }
    backoff_ms *= 2;
    w->backoff_ms = backoff_ms > WORKER_BACKOFF_MAX_MS ? WORKER_BACKOFF_MAX_MS : backoff_ms;
    return !atomic_load_explicit(&p->closing, memory_order_acquire);
}

static void *php_worker_thread_main(void *arg) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)arg;
    BloodPhpPool *p = w->pool;

    RuntimeHostCallbacks cbs;
    memset(&cbs, 0, sizeof(cbs));
    cbs.next_request = cb_next_request;
    cbs.send_response = cb_send_response;
    cbs.start_stream = cb_start_stream;
    cbs.send_chunk = cb_send_chunk;
    cbs.finish_stream = cb_finish_stream;
    cbs.after_request = cb_after_request;
    cbs.log_message = cb_log_message;
    cbs.request_event = cb_request_event;
    cbs.worker_stopped = cb_worker_stopped;
    cbs.poll_event = cb_poll_event;
    cbs.finish_request = cb_finish_request;
    cbs.submit_sleep = cb_submit_sleep;
    cbs.submit_http = cb_submit_http;
    cbs.submit_redis = cb_submit_redis;
    cbs.next_amqp_delivery = cb_next_amqp_delivery;
    cbs.finish_amqp_delivery = cb_finish_amqp_delivery;
    cbs.publish_amqp = cb_publish_amqp;

    (void)runtime_php_run_worker(p->script_path, w, &cbs, &p->worker_opts);

    if (w->hydration_inited) {
        oxide_hydration_destroy(&w->hydration);
        w->hydration_inited = 0;
    }
    oxide_io_completion_free(w->last_io_comp);
    w->last_io_comp = NULL;
    pthread_mutex_lock(&w->io_mu);
    while (w->io_head) {
        OxideIoCompletion *c = w->io_head;
        w->io_head = c->next;
        oxide_io_completion_free(c);
    }
    w->io_tail = NULL;
    pthread_mutex_unlock(&w->io_mu);

    if (w->zstd_cctx) { ZSTD_freeCCtx(w->zstd_cctx); w->zstd_cctx = NULL; }
    if (w->gz_inited) { deflateEnd(&w->gz_stream); w->gz_inited = 0; }
    free(w->comp_scratch);
    w->comp_scratch = NULL;
    w->comp_scratch_cap = 0;
    w->wake_cb = NULL;
    w->wake_ctx = NULL;

    atomic_store_explicit(&w->current_memory_bytes, 0, memory_order_relaxed);
    return NULL;
}

int32_t oxide_blood_php_healthy(uint64_t pool_handle) {
    if (!pool_handle) return 0;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    if (atomic_load_explicit(&p->active_workers, memory_order_acquire) > 0) return 1;
    uint64_t since = atomic_load_explicit(&p->no_workers_since_ms, memory_order_relaxed);
    return (host_monotonic_ms() - since < POOL_UNHEALTHY_GRACE_MS) ? 1 : 0;
}

int32_t oxide_blood_php_run_pool(
    uint64_t pool_handle,
    oxide_blood_wake_fn wake_cb,
    void *wake_ctx
) {
    if (!pool_handle) return -1;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    for (uint32_t i = 0; i < p->num_workers; i++) {
        p->ctxs[i].wake_cb = wake_cb;
        p->ctxs[i].wake_ctx = wake_ctx;
        if (pthread_create(&p->threads[i], NULL, php_worker_thread_main, &p->ctxs[i]) != 0) {
            pthread_mutex_lock(&p->ready_mu);
            p->failed_count++;
            pthread_cond_broadcast(&p->ready_cv);
            pthread_mutex_unlock(&p->ready_mu);
        }
    }

    for (uint32_t i = 0; i < p->num_workers; i++) {
        if (p->threads[i]) {
            pthread_join(p->threads[i], NULL);
            p->threads[i] = 0;
        }
    }
    return 0;
}

int32_t oxide_blood_php_wait_ready(uint64_t pool_handle, uint64_t timeout_secs) {
    if (!pool_handle) return -1;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += (time_t)(timeout_secs > 0 ? timeout_secs : 30);

    pthread_mutex_lock(&p->ready_mu);
    while ((p->ready_count + p->failed_count) < p->num_workers &&
           !atomic_load_explicit(&p->closing, memory_order_acquire)) {
        if (pthread_cond_timedwait(&p->ready_cv, &p->ready_mu, &deadline) == ETIMEDOUT) break;
    }
    uint32_t ok_count = p->ready_count;
    uint32_t fail_count = p->failed_count;
    pthread_mutex_unlock(&p->ready_mu);

    return (ok_count == p->num_workers && fail_count == 0) ? 0 : -1;
}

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
) {
    if (__builtin_expect(!pool_handle, 0)) return -1;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    if (__builtin_expect(shard_idx >= p->num_shards || atomic_load_explicit(&p->closing, memory_order_relaxed), 0)) {
        return -1;
    }

    ShardState *st = &p->shards[shard_idx];

    /* Enforce bounded global in-flight queue limit when configured */
    if (__builtin_expect(p->max_queue > 0 && st->in_flight_local >= p->max_queue, 0)) {
        return -2;
    }
    if (__builtin_expect(p->max_queue > 0 && p->num_shards > 1, 0)) {
        uint64_t tot_infl = st->in_flight_local;
        for (uint32_t s = 0; s < p->num_shards; s++) {
            if (s != shard_idx) tot_infl += atomic_load_explicit(&p->shards[s].in_flight, memory_order_relaxed);
        }
        if (tot_infl >= p->max_queue) return -2;
    }

    /* Single-threaded shard reactor freelist pop: ZERO mutex lock! */
    PhpJob *job = st->free_head;
    if (__builtin_expect(!job, 0)) return -2;
    st->free_head = job->next_free;
    job->next_free = NULL;

    size_t eff_rem_len = (remote_addr && remote_addr_len > 0) ? remote_addr_len : 0;
    size_t total = method_len + uri_len + eff_rem_len + raw_headers_len + body_len;
    uint8_t *dst = job->req_inline;
    if (__builtin_expect(total > REQ_INLINE_CAP, 0)) {
        job->req_heap = (uint8_t *)malloc(total);
        if (!job->req_heap) {
            shard_recycle_one_local(st, job);
            return -2;
        }
        dst = job->req_heap;
    }

    size_t off = 0;
    job->method = dst + off;
    job->method_len = method_len;
    if (method_len > 0 && method) { memcpy(dst + off, method, method_len); off += method_len; }

    job->uri = dst + off;
    job->uri_len = uri_len;
    if (uri_len > 0 && uri) { memcpy(dst + off, uri, uri_len); off += uri_len; }

    size_t plen = (path_len <= uri_len) ? path_len : uri_len;
    job->path = job->uri;
    job->path_len = plen;
    if (plen < uri_len && job->uri[plen] == '?') {
        job->query = job->uri + plen + 1;
        job->query_len = uri_len - plen - 1;
    } else {
        job->query = job->uri + plen;
        job->query_len = 0;
    }

    if (__builtin_expect(eff_rem_len > 0, 0)) {
        job->remote_addr = dst + off;
        job->remote_addr_len = eff_rem_len;
        memcpy(dst + off, remote_addr, eff_rem_len);
        off += eff_rem_len;
    } else {
        job->remote_addr = REMOTE_LOOPBACK;
        job->remote_addr_len = 9;
    }

    if (__builtin_expect(x_request_id != NULL && x_request_id_len > 0, 0)) {
        size_t xlen = x_request_id_len <= sizeof(job->x_req_id) ? x_request_id_len : sizeof(job->x_req_id);
        memcpy(job->x_req_id, x_request_id, xlen);
        job->x_req_id_len = (uint8_t)xlen;
    } else {
        job->x_req_id_len = 0;
    }

    uint8_t *hdr_mut = dst + off;
    job->raw_headers = hdr_mut;
    job->raw_headers_len = raw_headers_len;
    if (raw_headers_len > 0 && raw_headers) { memcpy(hdr_mut, raw_headers, raw_headers_len); off += raw_headers_len; }

    job->body = dst + off;
    job->body_len = body_len;
    if (body_len > 0 && body) { memcpy(dst + off, body, body_len); off += body_len; }

    int32_t has_accept_enc = (req_flags & OXIDE_REQ_FLAG_ACCEPT_ENC) ? 1 : 0;
    job->shard_idx = shard_idx;
    job->conn_slot = conn_slot;
    job->conn_gen = conn_gen;
    job->req_id = req_id;
    job->has_accept_enc = has_accept_enc;
    job->is_head_req = (req_flags & OXIDE_REQ_FLAG_HEAD) ? 1 : 0;
    job->keep_alive = (req_flags & OXIDE_REQ_FLAG_KEEP_ALIVE) ? 1 : 0;
    job->cache_fill = (req_flags & OXIDE_REQ_FLAG_CACHE_FILL) ? 1 : 0;
    job->is_http10 = (req_flags & OXIDE_REQ_FLAG_HTTP10) ? 1 : 0;
    job->trust_forwarded = (req_flags & OXIDE_REQ_FLAG_TRUST_FORWARDED) ? 1 : 0;
    job->enc_flag = OXIDE_ENC_NONE;

    int32_t enc_out = OXIDE_ENC_NONE;
    size_t parsed_n = 0;
    if (parse_wire_headers_inplace(
            hdr_mut,
            raw_headers_len,
            job->parsed_hdrs,
            JOB_MAX_HEADERS,
            has_accept_enc,
            &enc_out,
            &parsed_n)) {
        job->headers_parsed = 1;
        job->parsed_hdr_count = parsed_n;
        job->enc_flag = enc_out;
    } else {
        job->headers_parsed = 0;
        job->parsed_hdr_count = 0;
    }

    job->resp_status = 0;
    job->resp_is_stream = 0;
    job->resp_did_compress = 0;
    job->resp_cacheable = 0;
    job->resp_ct_len = 0;
    job->resp_hdr_len = 0;
    job->resp_cache_hdr_len = 0;
    job->resp_body_len = 0;

    job->queued_ns = host_monotonic_ns();
    if (__builtin_expect(!sub_try_push(st, job), 0)) {
        shard_recycle_one_local(st, job);
        return -2;
    }
    st->in_flight_local++;
    atomic_store_explicit(&st->in_flight, st->in_flight_local, memory_order_relaxed);

    /* Wake one idle worker, preferring the home shard. If all of its workers are busy or already
     * claimed by an earlier request, fall through to the peers instead of leaving them asleep. */
    for (uint32_t k = 0; k < p->num_shards; k++) {
        if (sub_wake_one(&p->shards[(shard_idx + k) % p->num_shards])) break;
    }

    return 0;
}

int32_t oxide_blood_php_has_done(uint64_t pool_handle, uint32_t shard_idx) {
    if (__builtin_expect(!pool_handle, 0)) return 0;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    if (__builtin_expect(shard_idx >= p->num_shards, 0)) return 0;
    ShardState *st = &p->shards[shard_idx];
    uint32_t head = st->done_head;
    return (atomic_load_explicit(&st->done_slots[head & SHARD_RING_MASK].seq, memory_order_acquire) == head + 1) ? 1 : 0;
}

/* Exact sleep-boundary Dekker arm: called ONLY right before Poll.wait / Uring.submit_and_wait! */
int32_t oxide_blood_php_arm_if_empty(uint64_t pool_handle, uint32_t shard_idx) {
    if (__builtin_expect(!pool_handle, 0)) return 1;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    if (__builtin_expect(shard_idx >= p->num_shards, 0)) return 1;
    ShardState *st = &p->shards[shard_idx];
    uint32_t head = st->done_head;
    if (atomic_load_explicit(&st->done_slots[head & SHARD_RING_MASK].seq, memory_order_acquire) == head + 1) {
        return 0;
    }
    atomic_store_explicit(&st->reactor_armed, 1, memory_order_seq_cst);
    if (atomic_load_explicit(&st->done_slots[head & SHARD_RING_MASK].seq, memory_order_seq_cst) == head + 1) {
        atomic_store_explicit(&st->reactor_armed, 0, memory_order_relaxed);
        return 0;
    }
    return 1;
}

void oxide_blood_php_disarm(uint64_t pool_handle, uint32_t shard_idx) {
    if (__builtin_expect(!pool_handle, 0)) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    if (__builtin_expect(shard_idx >= p->num_shards, 0)) return;
    ShardState *st = &p->shards[shard_idx];
    if (atomic_load_explicit(&st->reactor_armed, memory_order_relaxed) != 0) {
        atomic_store_explicit(&st->reactor_armed, 0, memory_order_relaxed);
    }
}

void oxide_blood_php_close_shard(uint64_t pool_handle, uint32_t shard_idx) {
    if (!pool_handle) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    if (shard_idx >= p->num_shards) return;
    ShardState *st = &p->shards[shard_idx];
    atomic_store_explicit(&st->closed, 1, memory_order_release);
}

static inline void shard_in_flight_sub(ShardState *st, uint64_t n) {
    st->in_flight_local = (st->in_flight_local >= n) ? (st->in_flight_local - n) : 0;
    atomic_store_explicit(&st->in_flight, st->in_flight_local, memory_order_relaxed);
}

/* ---------------- Streaming (reactor side; only ever called from the owning shard thread) ---------------- */

static void stream_recycle(BloodPhpPool *p, PhpJob *job) {
    ShardState *st = &p->shards[job->shard_idx];
    shard_in_flight_sub(st, 1);
    shard_recycle_one_local(st, job);
}

/* Send as much pending stream output as the socket takes. Returns an OXIDE_STREAM_* state, OR-ed
 * with OXIDE_STREAM_PROGRESS when bytes moved. On DONE_* the job has been recycled. */
int32_t oxide_blood_php_stream_pump(
    uint64_t pool_handle,
    uint64_t job_handle,
    int32_t fd,
    const uint8_t *date_hdr,
    size_t date_hdr_len,
    int32_t force_close
) {
    if (!pool_handle || !job_handle || fd < 0) return OXIDE_STREAM_FAILED;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    PhpJob *job = (PhpJob *)(uintptr_t)job_handle;
    int32_t progress = 0;
    size_t sent_total = 0;

    if (!job->st_head_sent) {
        job->st_head_sent = 1;
        int framing = job->st_chunked ? JOB_FRAME_CHUNKED : (job->st_no_body ? JOB_FRAME_LENGTH : JOB_FRAME_NONE);
        /* Without chunked framing only the connection close can mark the end of the body. */
        job->st_close = (force_close || !job->keep_alive || framing == JOB_FRAME_NONE) ? 1 : 0;
        size_t cap = job_wire_size(job, date_hdr_len, job->st_close) + 64;
        job->st_out = (uint8_t *)malloc(cap);
        if (!job->st_out) return OXIDE_STREAM_FAILED;
        job->st_out_cap = cap;
        job->st_out_off = 0;
        job->st_out_len = (size_t)(job_write_head(job, date_hdr, date_hdr_len, job->st_close, framing, job->st_out) - job->st_out);
    }

    for (;;) {
        while (job->st_out_off < job->st_out_len) {
            if (sent_total >= STREAM_PUMP_BUDGET) return OXIDE_STREAM_BLOCKED | progress; /* fairness */
            ssize_t n = send(fd, job->st_out + job->st_out_off, job->st_out_len - job->st_out_off,
                             MSG_NOSIGNAL | MSG_DONTWAIT);
            if (n < 0) {
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK) return OXIDE_STREAM_BLOCKED | progress;
                return OXIDE_STREAM_FAILED;
            }
            job->st_out_off += (size_t)n;
            sent_total += (size_t)n;
            progress = OXIDE_STREAM_PROGRESS;
        }
        job->st_out_off = 0;
        job->st_out_len = 0;

        pthread_mutex_lock(&job->st_mu);
        if (job->st_pend_len > 0) {
            uint8_t *tb = job->st_out;
            size_t tc = job->st_out_cap;
            job->st_out = job->st_pend;
            job->st_out_cap = job->st_pend_cap;
            job->st_out_len = job->st_pend_len;
            job->st_pend = tb;
            job->st_pend_cap = tc;
            job->st_pend_len = 0;
            pthread_cond_signal(&job->st_cv);
            pthread_mutex_unlock(&job->st_mu);
            continue;
        }
        /* While st_queued is set the ring still points at this job, so it cannot be recycled yet. */
        int done = job->st_finished && !job->st_queued;
        int close_conn = job->st_close || job->st_error || job->st_aborted;
        pthread_mutex_unlock(&job->st_mu);
        if (!done) return OXIDE_STREAM_IDLE | progress;
        stream_recycle(p, job);
        return (close_conn ? OXIDE_STREAM_DONE_CLOSE : OXIDE_STREAM_DONE_KEEP) | progress;
    }
}

/* The connection is gone (or never saw this stream): tell the worker to stop and recycle the job as
 * soon as the worker has let go of it. Called again from the ring event if it had not yet. */
void oxide_blood_php_stream_close(uint64_t pool_handle, uint64_t job_handle) {
    if (!pool_handle || !job_handle) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    PhpJob *job = (PhpJob *)(uintptr_t)job_handle;
    pthread_mutex_lock(&job->st_mu);
    job->st_aborted = 1;
    int done = job->st_finished && !job->st_queued;
    pthread_cond_signal(&job->st_cv);
    pthread_mutex_unlock(&job->st_mu);
    if (done) stream_recycle(p, job);
}

/* 100% LOCK-FREE batch pop + ZERO-COPY direct HTTP/1.1 wire response formatting! */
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
) {
    if (__builtin_expect(!pool_handle || !out_meta || max_items == 0, 0)) return 0;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    if (__builtin_expect(shard_idx >= p->num_shards, 0)) return 0;
    ShardState *st = &p->shards[shard_idx];

    if (max_items > 64) max_items = 64;
    if (out_meta_len < max_items * 4) max_items = out_meta_len / 4;

    PhpJob *popped[64];
    uint32_t count = 0;
    uint32_t head = st->done_head;

    while (count < max_items) {
        RingSlot *slot = &st->done_slots[head & SHARD_RING_MASK];
        if (atomic_load_explicit(&slot->seq, memory_order_acquire) != head + 1) break;
        popped[count++] = slot->job;
        atomic_store_explicit(&slot->seq, head + SHARD_SLAB_JOBS, memory_order_release);
        head++;
    }
    st->done_head = head;

    if (count == 0) return 0;

    /* A stream stays in flight until its last byte is handed over (see stream_recycle). */
    uint64_t finished_n = 0;
    for (uint32_t i = 0; i < count; i++) {
        if (__builtin_expect(!popped[i]->resp_is_stream, 1)) finished_n++;
    }
    shard_in_flight_sub(st, finished_n);

    PhpJob *to_recycle[64];
    uint32_t recycle_n = 0;
    size_t wire_off = 0;

    for (uint32_t i = 0; i < count; i++) {
        PhpJob *job = popped[i];
        uint64_t *m = out_meta + (i * 4);
        int close_after = (force_close || !job->keep_alive) ? 1 : 0;

        m[0] = (uint64_t)job->conn_slot | ((uint64_t)job->conn_gen << 32);
        uint64_t flags_hi = ((uint64_t)(job->resp_status ? job->resp_status : 200u) << 32)
            | ((uint64_t)(job->resp_is_stream ? 1ULL : 0ULL) << 48)
            | ((uint64_t)(job->resp_did_compress ? 1ULL : 0ULL) << 49)
            | ((uint64_t)(job->resp_cacheable ? 1ULL : 0ULL) << 50)
            | ((uint64_t)((uint32_t)job->enc_flag & 3u) << 51)
            | ((uint64_t)(job->is_head_req ? 1ULL : 0ULL) << 53)
            | ((uint64_t)(close_after ? 1ULL : 0ULL) << 63);

        if (__builtin_expect(job->resp_is_stream != 0, 0)) {
            pthread_mutex_lock(&job->st_mu);
            job->st_queued = 0;
            /* The event that carries st_finished is the last one, so a timeout is reported once. */
            uint64_t timed_out = (job->st_finished && job->resp_timed_out) ? 1ULL : 0ULL;
            pthread_mutex_unlock(&job->st_mu);
            m[1] = flags_hi | (timed_out << 54);
            m[2] = 0ULL;
            m[3] = (uint64_t)(uintptr_t)job;
            continue;
        }

        flags_hi |= (uint64_t)(job->resp_timed_out ? 1ULL : 0ULL) << 54;

        if (__builtin_expect(job->resp_cacheable != 0, 0)) {
            m[1] = flags_hi;
            m[2] = (uint64_t)job->resp_body_len;
            m[3] = (uint64_t)(uintptr_t)job;
            continue;
        }

        size_t need = job_wire_size(job, date_hdr_len, close_after);
        if (__builtin_expect(wire_off + need <= out_wire_cap && out_wire != NULL, 1)) {
            size_t written = job_write_wire(job, date_hdr, date_hdr_len, close_after, out_wire + wire_off);
            m[1] = (uint64_t)(wire_off & 0xFFFFFFFFULL) | flags_hi;
            m[2] = (uint64_t)written;
            m[3] = 0ULL;
            wire_off += written;
            to_recycle[recycle_n++] = job;
        } else {
            m[1] = flags_hi;
            m[2] = (uint64_t)need;
            m[3] = (uint64_t)(uintptr_t)job;
        }
    }

    shard_recycle_batch_local(st, to_recycle, recycle_n);
    return (uint64_t)count;
}

uint64_t oxide_blood_php_format_overflow_wire(
    uint64_t pool_handle,
    uint64_t job_handle,
    const uint8_t *date_hdr,
    size_t date_hdr_len,
    int32_t force_close,
    uint8_t *out_wire,
    size_t out_wire_cap
) {
    if (!pool_handle || !job_handle || !out_wire) return 0;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    PhpJob *job = (PhpJob *)(uintptr_t)job_handle;
    int close_after = (force_close || !job->keep_alive) ? 1 : 0;
    size_t need = job_wire_size(job, date_hdr_len, close_after);
    size_t written = 0;
    if (need <= out_wire_cap) {
        written = job_write_wire(job, date_hdr, date_hdr_len, close_after, out_wire);
    }
    uint32_t sidx = job->shard_idx;
    if (sidx < p->num_shards) {
        shard_recycle_one_local(&p->shards[sidx], job);
    } else {
        async_job_clear(job);
    }
    return (uint64_t)written;
}

void oxide_blood_php_cache_job_sizes(
    uint64_t job_handle,
    uint64_t *out_sizes,
    size_t out_sizes_len
) {
    if (!out_sizes || out_sizes_len < 3) return;
    out_sizes[0] = 0; out_sizes[1] = 0; out_sizes[2] = 0;
    if (!job_handle) return;
    PhpJob *job = (PhpJob *)(uintptr_t)job_handle;
    out_sizes[0] = (uint64_t)job->resp_ct_len;
    out_sizes[1] = (uint64_t)job->resp_cache_hdr_len;
    out_sizes[2] = (uint64_t)job->resp_body_len;
}

void oxide_blood_php_take_cache_job(
    uint64_t pool_handle,
    uint64_t job_handle,
    uint8_t *out_ct,
    size_t out_ct_cap,
    uint8_t *out_headers,
    size_t out_headers_cap,
    uint8_t *out_body,
    size_t out_body_cap
) {
    if (!pool_handle || !job_handle) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    PhpJob *job = (PhpJob *)(uintptr_t)job_handle;
    if (out_ct && job->resp_ct_len > 0 && out_ct_cap >= job->resp_ct_len) {
        const char *ct_src = job->resp_ct_heap ? job->resp_ct_heap : job->resp_ct_inline;
        memcpy(out_ct, ct_src, job->resp_ct_len);
    }
    if (out_headers && job->resp_cache_hdr_len > 0 && out_headers_cap >= job->resp_cache_hdr_len) {
        const char *hdr_src = job->resp_hdr_heap ? job->resp_hdr_heap : job->resp_hdr_inline;
        memcpy(out_headers, hdr_src, job->resp_cache_hdr_len);
    }
    if (out_body && job->resp_body_len > 0 && out_body_cap >= job->resp_body_len) {
        const uint8_t *body_src = job->resp_body_heap ? job->resp_body_heap : job->resp_body_inline;
        memcpy(out_body, body_src, job->resp_body_len);
    }
    uint32_t sidx = job->shard_idx;
    if (sidx < p->num_shards) {
        shard_recycle_one_local(&p->shards[sidx], job);
    } else {
        async_job_clear(job);
    }
}

uint64_t oxide_blood_php_in_flight(uint64_t pool_handle) {
    if (!pool_handle) return 0;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    uint64_t total = 0;
    for (uint32_t s = 0; s < p->num_shards; s++) {
        total += atomic_load_explicit(&p->shards[s].in_flight, memory_order_relaxed);
    }
    return total;
}

void oxide_blood_php_stats(uint64_t pool_handle, uint64_t *out_stats, size_t out_stats_len) {
    if (!pool_handle || !out_stats || out_stats_len < 6) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    uint64_t php_reqs = 0;
    uint64_t recycles = 0;
    uint64_t restarts = 0;
    uint64_t gc_runs = 0;
    uint64_t cur_mem = 0;
    uint64_t max_cur_mem = 0;
    uint64_t peak_mem = 0;
    uint64_t comp = 0;
    uint64_t async_ops = 0;
    uint64_t php_errors = 0;
    uint64_t busy = 0;

    for (uint32_t i = 0; i < p->num_workers; i++) {
        BloodWorkerCtx *w = &p->ctxs[i];
        php_reqs += atomic_load_explicit(&w->php_requests, memory_order_relaxed);
        recycles += atomic_load_explicit(&w->worker_recycles, memory_order_relaxed);
        restarts += atomic_load_explicit(&w->worker_restarts, memory_order_relaxed);
        gc_runs += atomic_load_explicit(&w->gc_runs, memory_order_relaxed);
        uint64_t wm = atomic_load_explicit(&w->current_memory_bytes, memory_order_relaxed);
        cur_mem += wm;
        if (wm > max_cur_mem) max_cur_mem = wm;
        uint64_t wp = atomic_load_explicit(&w->peak_memory_bytes, memory_order_relaxed);
        if (wp > peak_mem) peak_mem = wp;
        comp += atomic_load_explicit(&w->compressed_responses, memory_order_relaxed);
        async_ops += atomic_load_explicit(&w->async_io_ops, memory_order_relaxed);
        php_errors += atomic_load_explicit(&w->php_errors, memory_order_relaxed);
        busy += atomic_load_explicit(&w->busy, memory_order_relaxed) ? 1 : 0;
    }

    out_stats[0] = php_reqs;
    out_stats[1] = atomic_load_explicit(&p->active_workers, memory_order_relaxed);
    out_stats[2] = recycles;
    out_stats[3] = gc_runs;
    out_stats[4] = cur_mem;
    out_stats[5] = peak_mem;
    if (out_stats_len >= 7) out_stats[6] = comp;
    if (out_stats_len >= 8) out_stats[7] = async_ops;
    if (out_stats_len >= 9) out_stats[8] = restarts;
    if (out_stats_len >= 10) out_stats[9] = max_cur_mem;
    if (out_stats_len >= 11) out_stats[10] = php_errors;
    if (out_stats_len >= 13) {
        uint64_t depth = 0;
        for (uint32_t s = 0; s < p->num_shards; s++) {
            /* Head first: the tail can only be ahead of it. */
            uint32_t head = atomic_load_explicit(&p->shards[s].sub_head, memory_order_acquire);
            depth += (uint32_t)(atomic_load_explicit(&p->shards[s].sub_tail, memory_order_acquire) - head);
        }
        out_stats[11] = depth;
        out_stats[12] = busy;
    }
}

static void time_hist_sum(const TimeHist *h, uint64_t *out) {
    for (int b = 0; b <= OXIDE_TIME_BUCKETS; b++) out[b] += atomic_load_explicit(&h->buckets[b], memory_order_relaxed);
    out[OXIDE_TIME_BUCKETS + 1] += atomic_load_explicit(&h->sum_ns, memory_order_relaxed);
}

void oxide_blood_php_observe_http(uint64_t pool_handle, uint32_t shard_idx, uint32_t source, uint64_t from_ns, uint64_t to_ns) {
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    if (!p || shard_idx >= p->num_shards || source >= OXIDE_SRC_COUNT) return;
    time_hist_observe(&p->shards[shard_idx].http_time[source], from_ns, to_ns);
}

void oxide_blood_php_time_stats(uint64_t pool_handle, uint64_t *out_stats, size_t out_stats_len) {
    enum { N = OXIDE_TIME_BUCKETS + 2 };
    if (!pool_handle || !out_stats || out_stats_len < OXIDE_TIME_HISTS * N) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    memset(out_stats, 0, OXIDE_TIME_HISTS * N * sizeof(uint64_t));
    for (uint32_t i = 0; i < p->num_workers; i++) {
        time_hist_sum(&p->ctxs[i].queue_wait, out_stats);
        time_hist_sum(&p->ctxs[i].execution, out_stats + N);
        time_hist_sum(&p->ctxs[i].amqp_time, out_stats + 2 * N);
    }
    for (uint32_t s = 0; s < p->num_shards; s++) {
        for (int k = 0; k < OXIDE_SRC_COUNT; k++) time_hist_sum(&p->shards[s].http_time[k], out_stats + (3 + k) * N);
    }
    for (int h = 0; h < OXIDE_TIME_HISTS; h++) out_stats[(h + 1) * N - 1] /= 1000ULL; /* ns -> us */
}

/* ---------------- AMQP FFI Bridges ---------------- */

static char *copy_slice_cstr(const uint8_t *s, size_t n) {
    char *p = (char *)malloc(n + 1);
    if (!p) return NULL;
    if (s && n > 0) memcpy(p, s, n);
    p[n] = '\0';
    return p;
}

static void pool_destroy_amqp_publishers(BloodPhpPool *p) {
    for (uint32_t i = 0; i < p->amqp_pub_count; i++) {
        oxide_amqp_publisher_destroy(p->amqp_pubs[i]);
        p->amqp_pubs[i] = NULL;
    }
    p->amqp_pub_count = 0;
}

int32_t oxide_blood_php_init_amqp_publisher(
    uint64_t pool_handle,
    const uint8_t *url,
    size_t url_len,
    uint16_t heartbeat_secs,
    uint64_t conn_timeout_secs,
    uint64_t pub_timeout_secs,
    int32_t queue_type
) {
    if (!pool_handle || !url || url_len == 0) return -1;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    char *u = copy_slice_cstr(url, url_len);
    if (!u) return -1;
    pool_destroy_amqp_publishers(p);
    /* A publisher holds its connection for the whole broker round trip, so spread the workers over
     * several. Each one connects lazily on its first publish. */
    uint32_t want = p->num_workers < MAX_AMQP_PUBLISHERS ? p->num_workers : MAX_AMQP_PUBLISHERS;
    while (p->amqp_pub_count < want) {
        OxideAmqpPublisher *pub = oxide_amqp_publisher_create(u, heartbeat_secs, conn_timeout_secs, pub_timeout_secs, queue_type);
        if (!pub) break;
        p->amqp_pubs[p->amqp_pub_count++] = pub;
    }
    free(u);
    return p->amqp_pub_count > 0 ? 0 : -1;
}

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
) {
    if (!pool_handle || !url || url_len == 0) return -1;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    char *u = copy_slice_cstr(url, url_len);
    char *q = copy_slice_cstr(queues_csv, queues_csv_len);
    char *ct = copy_slice_cstr(consumer_tag, consumer_tag_len);
    char *ex = copy_slice_cstr(exchange, exchange_len);
    char *rk = copy_slice_cstr(routing_keys_csv, routing_keys_csv_len);
    char *dx = copy_slice_cstr(dlx, dlx_len);
    OxideAmqpConfig cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.url = u;
    cfg.queues_csv = q;
    cfg.consumer_tag = ct;
    cfg.exchange = ex;
    cfg.routing_keys_csv = rk;
    cfg.dlx = dx;
    cfg.prefetch = prefetch;
    cfg.heartbeat_secs = heartbeat_secs;
    cfg.connection_timeout_secs = conn_timeout_secs;
    cfg.declare_queue = declare_queue;
    cfg.queue_type = queue_type;
    cfg.exchange_type = exchange_type;
    cfg.on_error = on_error;
    cfg.on_timeout = on_timeout;
    cfg.max_redeliveries = max_redeliveries;
    cfg.reconnect_min_ms = reconnect_min_ms;
    cfg.reconnect_max_ms = reconnect_max_ms;
    cfg.drain_timeout_secs = drain_timeout_secs;
    if (p->amqp_cons) oxide_amqp_consumer_destroy(p->amqp_cons);
    p->amqp_cons = oxide_amqp_consumer_create(&cfg);
    free(u); free(q); free(ct); free(ex); free(rk); free(dx);
    return p->amqp_cons ? 0 : -1;
}

int32_t oxide_blood_php_start_amqp_consumer(uint64_t pool_handle) {
    if (!pool_handle) return -1;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    if (!p->amqp_cons) return -1;
    return oxide_amqp_consumer_start(p->amqp_cons);
}

void oxide_blood_php_stop_amqp_consumer(uint64_t pool_handle) {
    if (!pool_handle) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    if (p->amqp_cons) oxide_amqp_consumer_stop(p->amqp_cons);
}

void oxide_blood_php_amqp_stats(uint64_t pool_handle, uint64_t *out_stats, size_t out_stats_len) {
    if (!out_stats || out_stats_len < 14) return;
    memset(out_stats, 0, out_stats_len * sizeof(uint64_t));
    if (!pool_handle) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    OxideAmqpStats st;
    oxide_amqp_consumer_stats(p->amqp_cons, &st);
    uint64_t pub_ok = 0, pub_err = 0;
    for (uint32_t i = 0; i < p->amqp_pub_count; i++) {
        uint64_t ok = 0, er = 0;
        oxide_amqp_publisher_stats(p->amqp_pubs[i], &ok, &er, NULL);
        pub_ok += ok;
        pub_err += er;
    }
    out_stats[0] = (uint64_t)st.connected;
    out_stats[1] = st.received;
    out_stats[2] = st.acked;
    out_stats[3] = st.nacked;
    out_stats[4] = st.requeued;
    out_stats[5] = st.rejected;
    out_stats[6] = st.errors;
    out_stats[7] = st.timeouts;
    out_stats[8] = st.poison_pills;
    out_stats[9] = st.reconnects;
    out_stats[10] = st.in_flight;
    out_stats[11] = pub_ok;
    out_stats[12] = pub_err;
    out_stats[13] = st.ack_errors;
}

uint64_t oxide_blood_php_amqp_redacted_url(uint64_t pool_handle, uint8_t *out_buf, size_t out_cap) {
    if (!pool_handle) return 0;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    const char *u = oxide_amqp_consumer_redacted_url(p->amqp_cons);
    if (!u || !u[0]) return 0;
    size_t n = strlen(u);
    if (out_buf && out_cap > 0) {
        size_t cp = n < out_cap ? n : out_cap;
        memcpy(out_buf, u, cp);
        return (uint64_t)cp;
    }
    return (uint64_t)n;
}

uint64_t oxide_blood_zstd_compress(const uint8_t *src, size_t src_len, uint8_t *dst, size_t dst_cap) {
    if (!src || src_len == 0 || !dst || dst_cap == 0) return 0;
    size_t csz = ZSTD_compress(dst, dst_cap, src, src_len, 1);
    return (!ZSTD_isError(csz) && csz > 0 && csz < src_len) ? (uint64_t)csz : 0;
}

void oxide_blood_php_begin_shutdown(uint64_t pool_handle) {
    if (!pool_handle) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    atomic_store_explicit(&p->closing, 1, memory_order_release);
    if (p->amqp_cons) {
        oxide_amqp_consumer_stop(p->amqp_cons);
    }
    for (uint32_t s = 0; s < p->num_shards; s++) {
        oxide_blood_php_close_shard(pool_handle, s);
        pthread_mutex_lock(&p->shards[s].sub_mu);
        pthread_cond_broadcast(&p->shards[s].sub_cv);
        pthread_mutex_unlock(&p->shards[s].sub_mu);
    }
    pthread_mutex_lock(&p->ready_mu);
    pthread_cond_broadcast(&p->ready_cv);
    pthread_mutex_unlock(&p->ready_mu);
}

void oxide_blood_php_destroy(uint64_t pool_handle) {
    if (!pool_handle) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    oxide_blood_php_begin_shutdown(pool_handle);
    if (p->amqp_cons) { oxide_amqp_consumer_destroy(p->amqp_cons); p->amqp_cons = NULL; }
    pool_destroy_amqp_publishers(p);
    OxideAsyncIoEngine *aio = atomic_exchange_explicit(&p->async_io, NULL, memory_order_acq_rel);
    if (aio) { oxide_async_io_destroy(aio); }
    runtime_php_shutdown();

    for (uint32_t i = 0; i < p->num_workers; i++) {
        pthread_mutex_destroy(&p->ctxs[i].io_mu);
    }
    for (uint32_t s = 0; s < p->num_shards; s++) {
        ShardState *st = &p->shards[s];
        if (st->slab) {
            for (uint32_t i = 0; i < SHARD_SLAB_JOBS; i++) {
                free(st->slab[i].req_heap);
                free(st->slab[i].resp_ct_heap);
                free(st->slab[i].resp_hdr_heap);
                free(st->slab[i].resp_body_heap);
                free(st->slab[i].st_pend);
                free(st->slab[i].st_out);
                pthread_cond_destroy(&st->slab[i].st_cv);
                pthread_mutex_destroy(&st->slab[i].st_mu);
            }
            free(st->slab);
        }
        pthread_cond_destroy(&st->sub_cv);
        pthread_mutex_destroy(&st->sub_mu);
    }

    pthread_mutex_destroy(&p->async_io_mu);
    pthread_cond_destroy(&p->ready_cv);
    pthread_mutex_destroy(&p->ready_mu);
    free(p->shards);
    free(p->ctxs);
    free(p->threads);
    free(p->script_path);
    free(p);
}
