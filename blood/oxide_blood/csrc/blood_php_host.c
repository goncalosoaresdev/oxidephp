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
#include <zlib.h>
#include <zstd.h>

#define MAX_SHARDS 16
#define SHARD_SLAB_JOBS 1024
#define SHARD_RING_MASK (SHARD_SLAB_JOBS - 1)
#define REQ_INLINE_CAP 1536
#define JOB_MAX_HEADERS 32
#define RESP_CT_INLINE_CAP 96
#define RESP_HDR_INLINE_CAP 512
#define RESP_BODY_INLINE_CAP 2048
#define COMPRESS_MIN_BYTES 256

#if defined(__aarch64__)
#define CPU_RELAX() __asm__ __volatile__("yield" ::: "memory")
#elif defined(__x86_64__)
#define CPU_RELAX() __asm__ __volatile__("pause" ::: "memory")
#else
#define CPU_RELAX() ((void)0)
#endif

static const uint8_t REMOTE_LOOPBACK[9] = "127.0.0.1";

typedef struct PhpJob PhpJob;

typedef struct {
    uint16_t status;
    uint8_t is_stream;
    uint8_t did_compress;
    char *ct;
    size_t ct_len;
    char *headers;
    size_t headers_len;
    size_t headers_cap;
    uint8_t *body;
    size_t body_len;
    size_t body_cap;
} PhpResultBuf;

struct PhpJob {
    int is_async;
    PhpJob *next_free;

    /* Async routing metadata */
    uint32_t shard_idx;
    uint32_t conn_slot;
    uint32_t conn_gen;
    uint64_t req_id;
    int32_t has_accept_enc;
    int32_t enc_flag;
    uint8_t headers_parsed;
    uint8_t is_head_req;
    uint8_t keep_alive;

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
    RuntimeHeader parsed_hdrs[JOB_MAX_HEADERS];
    size_t parsed_hdr_count;

    /* Async inline response storage (zero malloc on responses <= 2KB) */
    uint16_t resp_status;
    uint8_t resp_is_stream;
    uint8_t resp_did_compress;
    char resp_ct_inline[RESP_CT_INLINE_CAP];
    char *resp_ct_heap;
    size_t resp_ct_len;
    char resp_hdr_inline[RESP_HDR_INLINE_CAP];
    char *resp_hdr_heap;
    size_t resp_hdr_len;
    size_t resp_hdr_cap;
    uint8_t resp_body_inline[RESP_BODY_INLINE_CAP];
    uint8_t *resp_body_heap;
    size_t resp_body_len;
    size_t resp_body_cap;

    /* Sync-only fields */
    pthread_mutex_t done_mu;
    pthread_cond_t done_cv;
    int done;
    PhpResultBuf *sync_result;
};

/* Lock-free Vyukov bounded ring slot */
typedef struct {
    _Atomic uint32_t seq;
    PhpJob *job;
} RingSlot;

/* Per-shard 128-byte aligned state:
 * 100% LOCK-FREE submission ring (Vyukov MPMC), completion ring (Vyukov MPSC),
 * and single-threaded shard reactor freelist! Zero mutex locks on the entire hot path!
 */
typedef struct __attribute__((aligned(128))) {
    _Atomic uint32_t sub_tail __attribute__((aligned(128)));
    _Atomic uint32_t sub_head __attribute__((aligned(128)));
    _Atomic uint32_t sub_waiters __attribute__((aligned(128)));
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
    PhpResultBuf *active_sync_result;
    int response_sent;
    int request_counted;

    uint64_t php_requests_local;
    uint64_t compressed_local;
    uint64_t recycles_local;
    uint64_t gc_runs_local;
    uint64_t peak_mem_local;

    _Atomic uint64_t php_requests;
    _Atomic uint64_t compressed_responses;
    _Atomic uint64_t worker_recycles;
    _Atomic uint64_t gc_runs;
    _Atomic uint64_t current_memory_bytes;
    _Atomic uint64_t peak_memory_bytes;

    ZSTD_CCtx *zstd_cctx;
    z_stream gz_stream;
    int gz_inited;
    uint8_t *comp_scratch;
    size_t comp_scratch_cap;

    RuntimeHeader hdr_buf[64];
    char hdr_name_arena[4096];
    RuntimeHeader srv_buf[80];
    char srv_name_arena[4096];
} BloodWorkerCtx;

struct BloodPhpPool {
    char *script_path;
    uint32_t num_workers;
    uint32_t num_shards;
    uint64_t max_requests;
    uint64_t max_memory_bytes;
    uint64_t gc_interval;
    RuntimeWorkerOptions worker_opts;
    _Atomic int closing;

    ShardState *shards;
    BloodWorkerCtx *ctxs;
    pthread_t *threads;

    pthread_mutex_t ready_mu;
    pthread_cond_t ready_cv;
    uint32_t ready_count;
    uint32_t failed_count;

    _Atomic uint64_t active_workers __attribute__((aligned(128)));
};

static void result_buf_free(PhpResultBuf *r) {
    if (!r) return;
    free(r->ct);
    free(r->headers);
    free(r->body);
    free(r);
}

static inline void async_job_clear(PhpJob *j) {
    if (__builtin_expect(j->req_heap != NULL, 0)) { free(j->req_heap); j->req_heap = NULL; }
    if (__builtin_expect(j->resp_ct_heap != NULL, 0)) { free(j->resp_ct_heap); j->resp_ct_heap = NULL; }
    if (__builtin_expect(j->resp_hdr_heap != NULL, 0)) { free(j->resp_hdr_heap); j->resp_hdr_heap = NULL; }
    if (__builtin_expect(j->resp_body_heap != NULL, 0)) { free(j->resp_body_heap); j->resp_body_heap = NULL; }
    j->resp_ct_len = 0;
    j->resp_hdr_len = 0;
    j->resp_hdr_cap = 0;
    j->resp_body_len = 0;
    j->resp_body_cap = 0;
    j->resp_status = 0;
    j->resp_is_stream = 0;
    j->resp_did_compress = 0;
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
    if (n > 8192) return false;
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
        if (!j->resp_hdr_heap) return;
        memcpy(j->resp_hdr_heap, j->resp_hdr_inline, j->resp_hdr_len);
        j->resp_hdr_cap = cap;
    } else if (j->resp_hdr_len + n > j->resp_hdr_cap) {
        size_t cap = j->resp_hdr_cap * 2;
        while (cap < j->resp_hdr_len + n) cap *= 2;
        char *g = (char *)realloc(j->resp_hdr_heap, cap);
        if (!g) return;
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
        if (!j->resp_body_heap) return;
        if (j->resp_body_len > 0) memcpy(j->resp_body_heap, j->resp_body_inline, j->resp_body_len);
        j->resp_body_cap = cap;
    } else if (j->resp_body_len + n > j->resp_body_cap) {
        size_t cap = j->resp_body_cap * 2;
        while (cap < j->resp_body_len + n) cap *= 2;
        uint8_t *g = (uint8_t *)realloc(j->resp_body_heap, cap);
        if (!g) return;
        j->resp_body_heap = g;
        j->resp_body_cap = cap;
    }
    memcpy(j->resp_body_heap + j->resp_body_len, src, n);
    j->resp_body_len += n;
}

static inline bool job_set_headers(PhpJob *j, const RuntimeHeader *headers, size_t headers_len) {
    bool has_content_encoding = false;
    if (!headers || headers_len == 0) return false;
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
        /* Strip framing & hop-by-hop headers (we own HTTP/1.1 framing!) */
        if ((nlen == 14 && ascii_ieq_n(name, 14, "content-length", 14)) ||
            (nlen == 17 && ascii_ieq_n(name, 17, "transfer-encoding", 17)) ||
            (nlen == 10 && ascii_ieq_n(name, 10, "connection", 10)) ||
            (nlen == 10 && ascii_ieq_n(name, 10, "keep-alive", 10)) ||
            (nlen == 7 && ascii_ieq_n(name, 7, "upgrade", 7))) {
            continue;
        }
        if (nlen == 16 && ascii_ieq_n(name, 16, "content-encoding", 16)) {
            has_content_encoding = true;
        }
        job_append_hdr_raw(j, name, nlen);
        job_append_hdr_raw(j, ": ", 2);
        job_append_hdr_raw(j, val, vlen);
        job_append_hdr_raw(j, "\r\n", 2);
    }
    return has_content_encoding;
}

static void sync_buf_append_bytes(uint8_t **buf, size_t *len, size_t *cap, const uint8_t *src, size_t n) {
    if (n == 0) return;
    if (*len + n > *cap) {
        size_t new_cap = (*cap == 0) ? 4096 : (*cap * 2);
        while (new_cap < *len + n) new_cap *= 2;
        uint8_t *grown = (uint8_t *)realloc(*buf, new_cap);
        if (!grown) return;
        *buf = grown;
        *cap = new_cap;
    }
    memcpy(*buf + *len, src, n);
    *len += n;
}

static void sync_buf_set_headers(PhpResultBuf *r, const RuntimeHeader *headers, size_t headers_len) {
    if (!headers || headers_len == 0) return;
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
        if (__builtin_expect(!is_valid_hdr_name(name, nlen) || !is_safe_hdr_val(val, vlen), 0)) {
            continue;
        }
        if ((nlen == 14 && ascii_ieq_n(name, 14, "content-length", 14)) ||
            (nlen == 17 && ascii_ieq_n(name, 17, "transfer-encoding", 17)) ||
            (nlen == 10 && ascii_ieq_n(name, 10, "connection", 10)) ||
            (nlen == 10 && ascii_ieq_n(name, 10, "keep-alive", 10)) ||
            (nlen == 7 && ascii_ieq_n(name, 7, "upgrade", 7))) {
            continue;
        }
        if (nlen == 12 && ascii_ieq_n(name, 12, "content-type", 12)) {
            free(r->ct);
            r->ct = (char *)malloc(vlen + 1);
            if (r->ct) {
                memcpy(r->ct, val, vlen);
                r->ct[vlen] = '\0';
                r->ct_len = vlen;
            }
            continue;
        }
        if (!r->headers) continue;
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

static inline size_t job_wire_size(const PhpJob *job, size_t date_hdr_len, int close_after) {
    uint16_t st = (job->resp_status >= 100 && job->resp_status <= 599) ? job->resp_status : 500;
    size_t slen = 0;
    (void)http_status_line(st, &slen);
    if (slen == 0) slen = 15; /* "HTTP/1.1 NNN \r\n" */

    bool no_body_status = (st == 204 || st == 304 || (st >= 100 && st < 200));
    bool send_body = !no_body_status && !job->is_head_req;
    size_t ct_len = job->resp_ct_len > 0 ? job->resp_ct_len : 25; /* "text/plain; charset=utf-8" */

    char cl_tmp[24];
    size_t cl_digits = no_body_status ? 0 : fmt_u64_dec(cl_tmp, (uint64_t)job->resp_body_len);
    size_t cl_line_len = no_body_status ? 0 : (16 + cl_digits + 2); /* "Content-Length: " + digits + "\r\n" */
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

static inline size_t job_write_wire(
    const PhpJob *job,
    const uint8_t *date_hdr,
    size_t date_hdr_len,
    int close_after,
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

    memcpy(p, "Content-Type: ", 14); p += 14;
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
    if (!no_body_status) {
        memcpy(p, "Content-Length: ", 16); p += 16;
        p += fmt_u64_dec((char *)p, (uint64_t)job->resp_body_len);
        p[0] = '\r'; p[1] = '\n'; p += 2;
    }

    if (__builtin_expect(close_after != 0, 0)) {
        memcpy(p, "Connection: close\r\n", 19);
        p += 19;
    }

    if (job->resp_hdr_len > 0) {
        const char *hdr_src = job->resp_hdr_heap ? job->resp_hdr_heap : job->resp_hdr_inline;
        memcpy(p, hdr_src, job->resp_hdr_len);
        p += job->resp_hdr_len;
    }

    p[0] = '\r'; p[1] = '\n'; p += 2;

    if (!no_body_status && !job->is_head_req && job->resp_body_len > 0) {
        const uint8_t *body_src = job->resp_body_heap ? job->resp_body_heap : job->resp_body_inline;
        memcpy(p, body_src, job->resp_body_len);
        p += job->resp_body_len;
    }

    return (size_t)(p - dst);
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

/* 100% LOCK-FREE Vyukov MPSC completion publish + exact sleep-boundary direct wake! */
static inline void publish_async_completion(BloodWorkerCtx *w, PhpJob *job) {
    BloodPhpPool *p = w->pool;
    uint32_t sidx = job->shard_idx;
    if (__builtin_expect(sidx >= p->num_shards, 0)) {
        async_job_clear(job);
        return;
    }
    ShardState *st = &p->shards[sidx];
    if (__builtin_expect(atomic_load_explicit(&st->closed, memory_order_acquire) != 0, 0)) {
        async_job_clear(job);
        return;
    }

    uint32_t pos = atomic_fetch_add_explicit(&st->done_tail, 1, memory_order_relaxed);
    RingSlot *slot = &st->done_slots[pos & SHARD_RING_MASK];
    while (__builtin_expect(atomic_load_explicit(&slot->seq, memory_order_acquire) != pos, 0)) {
        if (atomic_load_explicit(&st->closed, memory_order_acquire)) {
            async_job_clear(job);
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

static void finish_current_job(BloodWorkerCtx *w, int status_code) {
    PhpJob *job = w->current_job;
    if (!job) return;
    w->current_job = NULL;

    if (job->is_async) {
        if (__builtin_expect(status_code != 1 && job->resp_status == 0, 0)) {
            job->resp_status = 500;
            const char *msg = "PHP worker failed";
            job_append_body_raw(job, (const uint8_t *)msg, strlen(msg));
        }
        publish_async_completion(w, job);
        return;
    }

    PhpResultBuf *res = w->active_sync_result;
    w->active_sync_result = NULL;
    pthread_mutex_lock(&job->done_mu);
    job->sync_result = res;
    job->done = status_code;
    pthread_cond_signal(&job->done_cv);
    pthread_mutex_unlock(&job->done_mu);
}

static PhpJob *worker_dequeue_job(BloodWorkerCtx *w) {
    BloodPhpPool *p = w->pool;
    uint32_t home = w->home_shard;
    uint32_t nshards = p->num_shards;
    ShardState *home_st = &p->shards[home];

    PhpJob *job = try_pop_shard(home_st);
    if (__builtin_expect(job != NULL, 1)) return job;

    for (uint32_t off = 1; off < nshards; off++) {
        uint32_t peer = (home + off) % nshards;
        job = try_pop_shard(&p->shards[peer]);
        if (job) return job;
    }

    if (__builtin_expect(atomic_load_explicit(&p->closing, memory_order_acquire) != 0, 0)) {
        return NULL;
    }

    pthread_mutex_lock(&home_st->sub_mu);
    atomic_fetch_add_explicit(&home_st->sub_waiters, 1, memory_order_seq_cst);
    for (;;) {
        job = try_pop_shard(home_st);
        if (job) {
            atomic_fetch_sub_explicit(&home_st->sub_waiters, 1, memory_order_relaxed);
            pthread_mutex_unlock(&home_st->sub_mu);
            return job;
        }
        for (uint32_t off = 1; off < nshards; off++) {
            uint32_t peer = (home + off) % nshards;
            job = try_pop_shard(&p->shards[peer]);
            if (job) {
                atomic_fetch_sub_explicit(&home_st->sub_waiters, 1, memory_order_relaxed);
                pthread_mutex_unlock(&home_st->sub_mu);
                return job;
            }
        }
        if (atomic_load_explicit(&p->closing, memory_order_acquire)) {
            atomic_fetch_sub_explicit(&home_st->sub_waiters, 1, memory_order_relaxed);
            pthread_mutex_unlock(&home_st->sub_mu);
            return NULL;
        }
        pthread_cond_wait(&home_st->sub_cv, &home_st->sub_mu);
    }
}

/* ---------------- SAPI Bridge Callbacks (ZTS PHP worker OS thread) ---------------- */

static int cb_next_request(void *ctx, int needs_laravel_hydration, RuntimeCRequest *out_req) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;

    if (__builtin_expect(!w->ready_signaled, 0)) {
        signal_worker_ready(w);
    }

    if (__builtin_expect(w->current_job != NULL, 0)) {
        finish_current_job(w, -1);
    }

    PhpJob *job = worker_dequeue_job(w);
    if (__builtin_expect(!job, 0)) {
        return 0;
    }

    w->current_job = job;
    w->active_sync_result = NULL;
    w->response_sent = 0;
    w->request_counted = 0;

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

    const RuntimeHeader *hdrs_ptr;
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
            64,
            w->hdr_name_arena,
            sizeof(w->hdr_name_arena),
            job->has_accept_enc,
            &negotiated_enc
        );
        job->enc_flag = negotiated_enc;
        hdrs_ptr = w->hdr_buf;
    }

    if (__builtin_expect(!needs_laravel_hydration, 1)) {
        out_req->headers = hdrs_ptr;
        out_req->headers_len = hdr_count;
    } else {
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
            size_t nlen = hdrs_ptr[i].name_len;
            if (arena_used + 5 + nlen > sizeof(w->srv_name_arena)) break;
            char *dst_name = w->srv_name_arena + arena_used;
            memcpy(dst_name, "HTTP_", 5);
            for (size_t j = 0; j < nlen; j++) {
                char c = hdrs_ptr[i].name[j];
                dst_name[5 + j] = (c == '-') ? '_' : (char)toupper((unsigned char)c);
            }
            arena_used += 5 + nlen;
            w->srv_buf[s].name = dst_name;
            w->srv_buf[s].name_len = 5 + nlen;
            w->srv_buf[s].value = hdrs_ptr[i].value;
            w->srv_buf[s].value_len = hdrs_ptr[i].value_len;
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
    PhpJob *job = w->current_job;
    if (!job) return;

    w->response_sent = 1;
    w->request_counted = 1;
    w->php_requests_local++;
    atomic_store_explicit(&w->php_requests, w->php_requests_local, memory_order_relaxed);

    if (__builtin_expect(job->is_async != 0, 1)) {
        job->resp_status = status;
        job->resp_is_stream = 0;
        job->resp_did_compress = 0;
        bool has_ce = job_set_headers(job, headers, headers_len);

        bool compressed = false;
        if (__builtin_expect(job->enc_flag != OXIDE_ENC_NONE && !has_ce && body && body_len >= COMPRESS_MIN_BYTES, 0)) {
            const char *ct_ptr = job->resp_ct_heap ? job->resp_ct_heap : job->resp_ct_inline;
            if (is_compressible_ct(ct_ptr, job->resp_ct_len)) {
                size_t csz = worker_try_compress(w, job->enc_flag, body, body_len);
                if (csz > 0) {
                    job_append_body_raw(job, w->comp_scratch, csz);
                    if (job->enc_flag == OXIDE_ENC_ZSTD) {
                        static const char h[] = "Content-Encoding: zstd\r\nVary: Accept-Encoding\r\n";
                        job_append_hdr_raw(job, h, sizeof(h) - 1);
                    } else {
                        static const char h[] = "Content-Encoding: gzip\r\nVary: Accept-Encoding\r\n";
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
        finish_current_job(w, 1);
        return;
    }

    PhpResultBuf *r = (PhpResultBuf *)calloc(1, sizeof(PhpResultBuf));
    if (r) {
        r->status = status;
        r->is_stream = 0;
        sync_buf_set_headers(r, headers, headers_len);
        if (body && body_len > 0) {
            r->body = (uint8_t *)malloc(body_len);
            if (r->body) {
                memcpy(r->body, body, body_len);
                r->body_len = body_len;
                r->body_cap = body_len;
            }
        }
    }
    w->active_sync_result = r;
    finish_current_job(w, r ? 1 : -1);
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
    if (job->is_async) {
        job->resp_status = status;
        job->resp_is_stream = 1;
        job->resp_did_compress = 0;
        (void)job_set_headers(job, headers, headers_len);
        return 1;
    }

    PhpResultBuf *r = (PhpResultBuf *)calloc(1, sizeof(PhpResultBuf));
    if (!r) return 0;
    r->status = status;
    r->is_stream = 1;
    sync_buf_set_headers(r, headers, headers_len);
    w->active_sync_result = r;
    return 1;
}

static int cb_send_chunk(void *ctx, const uint8_t *chunk, size_t chunk_len) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    PhpJob *job = w->current_job;
    if (!job) return 0;

    if (job->is_async) {
        if (chunk && chunk_len > 0) job_append_body_raw(job, chunk, chunk_len);
        return 1;
    }
    if (!w->active_sync_result) return 0;
    if (chunk && chunk_len > 0) {
        sync_buf_append_bytes(
            &w->active_sync_result->body,
            &w->active_sync_result->body_len,
            &w->active_sync_result->body_cap,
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
        w->php_requests_local++;
        atomic_store_explicit(&w->php_requests, w->php_requests_local, memory_order_relaxed);
    }
    if (w->current_job && w->current_job->is_async) {
        finish_current_job(w, 1);
    } else {
        finish_current_job(w, w->active_sync_result ? 1 : -1);
    }
}

static int cb_after_request(void *ctx, size_t memory_bytes) {
    BloodWorkerCtx *w = (BloodWorkerCtx *)ctx;
    BloodPhpPool *p = w->pool;

    if (__builtin_expect(!w->response_sent && w->current_job != NULL, 0)) {
        if (w->current_job->is_async) {
            w->current_job->resp_status = 500;
            const char *msg = "PHP worker returned no response";
            job_append_body_raw(w->current_job, (const uint8_t *)msg, strlen(msg));
            finish_current_job(w, 1);
        } else {
            PhpResultBuf *r = (PhpResultBuf *)calloc(1, sizeof(PhpResultBuf));
            if (r) {
                r->status = 500;
                const char *msg = "PHP worker returned no response";
                r->body_len = strlen(msg);
                r->body = (uint8_t *)malloc(r->body_len);
                if (r->body) memcpy(r->body, msg, r->body_len);
            }
            w->active_sync_result = r;
            finish_current_job(w, r ? 1 : -1);
        }
    }

    if (__builtin_expect(!w->request_counted, 0)) {
        w->request_counted = 1;
        w->php_requests_local++;
        atomic_store_explicit(&w->php_requests, w->php_requests_local, memory_order_relaxed);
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

static void cb_log_message(void *ctx, const char *message, size_t len) {
    (void)ctx;
    if (message && len > 0) {
        fprintf(stderr, "[php] %.*s\n", (int)len, message);
    }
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
            for (uint32_t i = 0; i < SHARD_SLAB_JOBS; i++) {
                st->slab[i].is_async = 1;
                st->slab[i].shard_idx = s;
                st->slab[i].next_free = (i + 1 < SHARD_SLAB_JOBS) ? &st->slab[i + 1] : NULL;
            }
            st->free_head = &st->slab[0];
        }
    }

    for (uint32_t i = 0; i < workers; i++) {
        p->ctxs[i].pool = p;
        p->ctxs[i].worker_id = i;
        p->ctxs[i].home_shard = i % num_shards;
    }

    pthread_mutex_init(&p->ready_mu, NULL);
    pthread_cond_init(&p->ready_cv, NULL);

    return (uint64_t)(uintptr_t)p;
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

        if (w->current_job) finish_current_job(w, -1);
        w->requests_on_worker = 0;
        atomic_store_explicit(&w->current_memory_bytes, 0, memory_order_relaxed);

        if (atomic_load_explicit(&p->closing, memory_order_acquire) || rc == 0) {
            break;
        }

        struct timespec t1;
        clock_gettime(CLOCK_MONOTONIC, &t1);
        if ((t1.tv_sec - t0.tv_sec) >= 10) rapid_crashes = 0;
        else rapid_crashes++;
        if (rapid_crashes > 5) break;
        usleep(100000);
    }

    if (w->zstd_cctx) { ZSTD_freeCCtx(w->zstd_cctx); w->zstd_cctx = NULL; }
    if (w->gz_inited) { deflateEnd(&w->gz_stream); w->gz_inited = 0; }
    free(w->comp_scratch);
    w->comp_scratch = NULL;
    w->comp_scratch_cap = 0;
    w->wake_cb = NULL;
    w->wake_ctx = NULL;

    atomic_store_explicit(&w->current_memory_bytes, 0, memory_order_relaxed);
    atomic_fetch_sub_explicit(&p->active_workers, 1, memory_order_release);
    return NULL;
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

    /* Single-threaded shard reactor freelist pop: ZERO mutex lock! */
    PhpJob *job = st->free_head;
    if (__builtin_expect(!job, 0)) return -2;
    st->free_head = job->next_free;
    job->next_free = NULL;

    size_t total = method_len + uri_len + raw_headers_len + body_len;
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

    job->remote_addr = REMOTE_LOOPBACK;
    job->remote_addr_len = 9;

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
    job->resp_ct_len = 0;
    job->resp_hdr_len = 0;
    job->resp_body_len = 0;

    if (__builtin_expect(!sub_try_push(st, job), 0)) {
        shard_recycle_one_local(st, job);
        return -2;
    }
    st->in_flight_local++;
    atomic_store_explicit(&st->in_flight, st->in_flight_local, memory_order_relaxed);

    if (__builtin_expect(atomic_load_explicit(&st->sub_waiters, memory_order_seq_cst) > 0, 0)) {
        pthread_mutex_lock(&st->sub_mu);
        if (atomic_load_explicit(&st->sub_waiters, memory_order_relaxed) > 0) {
            pthread_cond_signal(&st->sub_cv);
        }
        pthread_mutex_unlock(&st->sub_mu);
    } else if (__builtin_expect(p->num_shards > 1, 1)) {
        uint32_t peer = (shard_idx + 1) % p->num_shards;
        ShardState *pst = &p->shards[peer];
        if (__builtin_expect(atomic_load_explicit(&pst->sub_waiters, memory_order_relaxed) > 0, 0)) {
            pthread_mutex_lock(&pst->sub_mu);
            if (atomic_load_explicit(&pst->sub_waiters, memory_order_relaxed) > 0) {
                pthread_cond_signal(&pst->sub_cv);
            }
            pthread_mutex_unlock(&pst->sub_mu);
        }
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

    st->in_flight_local = (st->in_flight_local >= (uint64_t)count) ? (st->in_flight_local - (uint64_t)count) : 0;
    atomic_store_explicit(&st->in_flight, st->in_flight_local, memory_order_relaxed);

    PhpJob *to_recycle[64];
    uint32_t recycle_n = 0;
    size_t wire_off = 0;

    for (uint32_t i = 0; i < count; i++) {
        PhpJob *job = popped[i];
        uint64_t *m = out_meta + (i * 4);
        int close_after = (force_close || !job->keep_alive) ? 1 : 0;
        size_t need = job_wire_size(job, date_hdr_len, close_after);

        m[0] = (uint64_t)job->conn_slot | ((uint64_t)job->conn_gen << 32);

        if (__builtin_expect(wire_off + need <= out_wire_cap && out_wire != NULL, 1)) {
            size_t written = job_write_wire(job, date_hdr, date_hdr_len, close_after, out_wire + wire_off);
            m[1] = (uint64_t)wire_off | ((uint64_t)(close_after ? 1ULL : 0ULL) << 63);
            m[2] = (uint64_t)written;
            m[3] = 0ULL;
            wire_off += written;
            to_recycle[recycle_n++] = job;
        } else {
            m[1] = ((uint64_t)(close_after ? 1ULL : 0ULL) << 63);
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

uint64_t oxide_blood_php_in_flight(uint64_t pool_handle) {
    if (!pool_handle) return 0;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;
    uint64_t total = 0;
    for (uint32_t s = 0; s < p->num_shards; s++) {
        total += atomic_load_explicit(&p->shards[s].in_flight, memory_order_relaxed);
    }
    return total;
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
    if (atomic_load_explicit(&p->closing, memory_order_acquire)) return -1;

    PhpJob job;
    memset(&job, 0, sizeof(job));
    job.is_async = 0;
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

    ShardState *st = &p->shards[0];
    if (!sub_try_push(st, &job)) {
        pthread_cond_destroy(&job.done_cv);
        pthread_mutex_destroy(&job.done_mu);
        return -2;
    }
    if (atomic_load_explicit(&st->sub_waiters, memory_order_seq_cst) > 0) {
        pthread_mutex_lock(&st->sub_mu);
        pthread_cond_signal(&st->sub_cv);
        pthread_mutex_unlock(&st->sub_mu);
    }

    pthread_mutex_lock(&job.done_mu);
    while (job.done == 0) {
        pthread_cond_wait(&job.done_cv, &job.done_mu);
    }
    int done_rc = job.done;
    PhpResultBuf *res = job.sync_result;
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
    if (res->ct_len > 0 && out_ct && out_ct_cap >= res->ct_len) memcpy(out_ct, res->ct, res->ct_len);
    if (res->headers_len > 0 && out_headers && out_headers_cap >= res->headers_len) memcpy(out_headers, res->headers, res->headers_len);
    if (res->body_len > 0 && out_body && out_body_cap >= res->body_len) memcpy(out_body, res->body, res->body_len);
    result_buf_free(res);
    return 0;
}

void oxide_blood_php_stats(uint64_t pool_handle, uint64_t *out_stats, size_t out_stats_len) {
    if (!pool_handle || !out_stats || out_stats_len < 6) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    uint64_t php_reqs = 0;
    uint64_t recycles = 0;
    uint64_t gc_runs = 0;
    uint64_t cur_mem = 0;
    uint64_t peak_mem = 0;
    uint64_t comp = 0;

    for (uint32_t i = 0; i < p->num_workers; i++) {
        BloodWorkerCtx *w = &p->ctxs[i];
        php_reqs += atomic_load_explicit(&w->php_requests, memory_order_relaxed);
        recycles += atomic_load_explicit(&w->worker_recycles, memory_order_relaxed);
        gc_runs += atomic_load_explicit(&w->gc_runs, memory_order_relaxed);
        cur_mem += atomic_load_explicit(&w->current_memory_bytes, memory_order_relaxed);
        uint64_t wp = atomic_load_explicit(&w->peak_memory_bytes, memory_order_relaxed);
        if (wp > peak_mem) peak_mem = wp;
        comp += atomic_load_explicit(&w->compressed_responses, memory_order_relaxed);
    }

    out_stats[0] = php_reqs;
    out_stats[1] = atomic_load_explicit(&p->active_workers, memory_order_relaxed);
    out_stats[2] = recycles;
    out_stats[3] = gc_runs;
    out_stats[4] = cur_mem;
    out_stats[5] = peak_mem;
    if (out_stats_len >= 7) {
        out_stats[6] = comp;
    }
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

void oxide_blood_php_begin_shutdown(uint64_t pool_handle) {
    if (!pool_handle) return;
    BloodPhpPool *p = (BloodPhpPool *)(uintptr_t)pool_handle;

    atomic_store_explicit(&p->closing, 1, memory_order_release);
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
    runtime_php_shutdown();

    for (uint32_t s = 0; s < p->num_shards; s++) {
        ShardState *st = &p->shards[s];
        if (st->slab) {
            for (uint32_t i = 0; i < SHARD_SLAB_JOBS; i++) {
                free(st->slab[i].req_heap);
                free(st->slab[i].resp_ct_heap);
                free(st->slab[i].resp_hdr_heap);
                free(st->slab[i].resp_body_heap);
            }
            free(st->slab);
        }
        pthread_cond_destroy(&st->sub_cv);
        pthread_mutex_destroy(&st->sub_mu);
    }

    pthread_cond_destroy(&p->ready_cv);
    pthread_mutex_destroy(&p->ready_mu);
    free(p->shards);
    free(p->ctxs);
    free(p->threads);
    free(p->script_path);
    free(p);
}
