#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "oxide_log.h"

#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

/* Two buffers of this size: one is filled while the other is written. */
#define LOG_BUF_CAP (1024u * 1024u)
/* Access lines stop here, so that errors still fit when the reader cannot keep up. */
#define LOG_ACCESS_CAP (LOG_BUF_CAP / 8u * 7u)
/* Pause between two writes: collects lines under load, and saves waking the thread for each one. */
#define LOG_BATCH_US 1000
/* A pipe takes writes of up to PIPE_BUF bytes in one piece. PHP code that writes to php://stderr shares
 * the pipe with us, so larger writes could be torn apart by its lines. */
#define LOG_WRITE_MAX 4096u
/* Docker splits lines at 16 KiB, which would break the JSON. */
#define LOG_JSON_MESSAGE_MAX 15000u
#define LOG_TEXT_MESSAGE_MAX (256u * 1024u)
#define LOG_STOP_TIMEOUT_MS 1000

enum { LOG_DIRECT, LOG_THREADED, LOG_ABANDONED };

static pthread_mutex_t g_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_wake = PTHREAD_COND_INITIALIZER;
static pthread_cond_t g_done;
static pthread_t g_thread;
/* All guarded by g_mu, except g_json, which is set once before other threads exist. */
static int g_mode = LOG_DIRECT;
static int g_json;
static int g_waiting;
static int g_stopping;
static int g_finished;
static char *g_buf;
static char *g_spare;
static size_t g_len;

static _Atomic uint64_t g_dropped;

static const char *level_name(int level) {
    return level >= OXIDE_LOG_ERROR ? "ERROR" : level == OXIDE_LOG_WARN ? "WARN" : "INFO";
}

/* ---------------- Output ---------------- */

/* Returns 0 if stderr is gone. */
static int write_all(const char *p, size_t n) {
    while (n > 0) {
        ssize_t w = write(STDERR_FILENO, p, n);
        if (w > 0) {
            p += w;
            n -= (size_t)w;
        } else if (w < 0 && errno == EINTR) {
            continue;
        } else if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            struct pollfd pfd = {STDERR_FILENO, POLLOUT, 0};
            (void)poll(&pfd, 1, 1000);
        } else {
            return 0;
        }
    }
    return 1;
}

static uint64_t count_lines(const char *p, size_t n) {
    uint64_t lines = 0;
    for (const char *e = p + n; p < e && (p = memchr(p, '\n', (size_t)(e - p))) != NULL; p++) lines++;
    return lines;
}

/* Write a buffer of complete lines, each write ending at the end of a line. */
static void write_lines(const char *p, size_t n) {
    while (n > 0) {
        size_t take = n;
        if (n > LOG_WRITE_MAX) {
            const char *nl = memrchr(p, '\n', LOG_WRITE_MAX);
            if (!nl) nl = memchr(p + LOG_WRITE_MAX, '\n', n - LOG_WRITE_MAX);
            if (nl) take = (size_t)(nl - p) + 1;
        }
        if (!write_all(p, take)) {
            atomic_fetch_add_explicit(&g_dropped, count_lines(p, n), memory_order_relaxed);
            return;
        }
        p += take;
        n -= take;
    }
}

/* Queue one line made of several pieces, the last one ending in a newline. */
static void put_line(const struct iovec *iov, int n, int is_access) {
    size_t len = 0;
    for (int i = 0; i < n; i++) len += iov[i].iov_len;

    pthread_mutex_lock(&g_mu);
    if (g_mode == LOG_THREADED) {
        if (g_len + len > (is_access ? LOG_ACCESS_CAP : LOG_BUF_CAP)) {
            atomic_fetch_add_explicit(&g_dropped, 1, memory_order_relaxed);
        } else {
            for (int i = 0; i < n; i++) {
                memcpy(g_buf + g_len, iov[i].iov_base, iov[i].iov_len);
                g_len += iov[i].iov_len;
            }
        }
        int wake = g_waiting;
        g_waiting = 0;
        pthread_mutex_unlock(&g_mu);
        if (wake) pthread_cond_signal(&g_wake);
        return;
    }
    int mode = g_mode;
    pthread_mutex_unlock(&g_mu);

    if (mode == LOG_ABANDONED) { /* the reader is stuck: writing would hang the shutdown */
        atomic_fetch_add_explicit(&g_dropped, 1, memory_order_relaxed);
        return;
    }
    ssize_t w;
    do {
        w = writev(STDERR_FILENO, iov, n);
    } while (w < 0 && errno == EINTR);
}

/* ---------------- Formatting ---------------- */

/* `{"timestamp":"2026-01-31T12:00:00.123Z","level":"INFO",` */
static size_t json_prefix(char *out, size_t cap, int level) {
    static _Thread_local time_t cached_sec = -1;
    static _Thread_local char cached[32];
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    if (ts.tv_sec != cached_sec) {
        struct tm tm;
        gmtime_r(&ts.tv_sec, &tm);
        strftime(cached, sizeof(cached), "%Y-%m-%dT%H:%M:%S", &tm);
        cached_sec = ts.tv_sec;
    }
    int n = snprintf(out, cap, "{\"timestamp\":\"%s.%03dZ\",\"level\":\"%s\",",
                     cached, (int)(ts.tv_nsec / 1000000), level_name(level));
    return n > 0 ? (size_t)n : 0;
}

/* Length of the valid UTF-8 sequence at p, or 0. */
static size_t utf8_len(const unsigned char *p, size_t left) {
    unsigned char c = p[0];
    size_t n;
    if (c < 0x80) return 1;
    if (c >= 0xC2 && c <= 0xDF) n = 2;
    else if ((c & 0xF0) == 0xE0) n = 3;
    else if (c >= 0xF0 && c <= 0xF4) n = 4;
    else return 0;
    if (left < n) return 0;
    for (size_t i = 1; i < n; i++) {
        if ((p[i] & 0xC0) != 0x80) return 0;
    }
    if ((c == 0xE0 && p[1] < 0xA0) || (c == 0xED && p[1] > 0x9F) ||
        (c == 0xF0 && p[1] < 0x90) || (c == 0xF4 && p[1] > 0x8F)) return 0;
    return n;
}

/* Escape for a JSON string. Stops before `cap` is exceeded and reports it in *truncated. */
static size_t json_escape(char *out, size_t cap, const char *msg, size_t len, int *truncated) {
    const unsigned char *p = (const unsigned char *)msg;
    size_t o = 0, i = 0;
    *truncated = 0;
    while (i < len) {
        char esc[8];
        const char *src = esc;
        size_t n, used = 1;
        unsigned char c = p[i];
        if (c == '"' || c == '\\') { esc[0] = '\\'; esc[1] = (char)c; n = 2; }
        else if (c == '\n') { memcpy(esc, "\\n", 2); n = 2; }
        else if (c == '\r') { memcpy(esc, "\\r", 2); n = 2; }
        else if (c == '\t') { memcpy(esc, "\\t", 2); n = 2; }
        else if (c < 0x20) { n = (size_t)snprintf(esc, sizeof(esc), "\\u%04x", c); }
        else if ((used = utf8_len(p + i, len - i)) > 0) { src = msg + i; n = used; }
        else { memcpy(esc, "\\ufffd", 6); n = 6; used = 1; }
        if (o + n > cap) { *truncated = 1; break; }
        memcpy(out + o, src, n);
        o += n;
        i += used;
    }
    return o;
}

void oxide_log_message(
    int level, const char *source, const char *msg, size_t len, int64_t worker, const OxideLogContext *ctx) {
    if (!msg) return;
    while (len > 0 && (msg[len - 1] == '\n' || msg[len - 1] == '\r')) len--;
    if (len == 0) return;

    if (!g_json) {
        char tag[32];
        int tn = snprintf(tag, sizeof(tag), "[%s] ",
                          strcmp(source, "runtime") == 0 ? "oxide" : strcmp(source, "amqp") == 0 ? "oxide-amqp" : source);
        struct iovec iov[3] = {
            {tag, tn > 0 ? (size_t)tn : 0},
            {(void *)msg, len < LOG_TEXT_MESSAGE_MAX ? len : LOG_TEXT_MESSAGE_MAX},
            {"\n", 1},
        };
        put_line(iov, 3, 0);
        return;
    }

    char head[128], text[LOG_JSON_MESSAGE_MAX], tail[320];
    size_t hn = json_prefix(head, sizeof(head), level);
    hn += (size_t)snprintf(head + hn, sizeof(head) - hn, "\"event\":\"%s\",\"message\":\"", source);
    int truncated;
    size_t mn = json_escape(text, sizeof(text), msg, len, &truncated);
    size_t t = (size_t)snprintf(tail, sizeof(tail), "\"%s", truncated ? ",\"truncated\":true" : "");
    if (worker >= 0) t += (size_t)snprintf(tail + t, sizeof(tail) - t, ",\"worker\":%lld", (long long)worker);
    if (ctx && ctx->request_id[0]) t += (size_t)snprintf(tail + t, sizeof(tail) - t, ",\"request_id\":\"%s\"", ctx->request_id);
    if (ctx && ctx->trace_id[0]) t += (size_t)snprintf(tail + t, sizeof(tail) - t, ",\"trace_id\":\"%s\"", ctx->trace_id);
    t += (size_t)snprintf(tail + t, sizeof(tail) - t, "}\n");
    struct iovec iov[3] = {{head, hn}, {text, mn}, {tail, t}};
    put_line(iov, 3, 0);
}

void oxide_log_printf(int level, const char *source, const char *fmt, ...) {
    char buf[1024];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    if (n > 0) oxide_log_message(level, source, buf, (size_t)n < sizeof(buf) ? (size_t)n : sizeof(buf) - 1, -1, NULL);
}

void oxide_log_set_request_id(OxideLogContext *ctx, const char *id, size_t len) {
    ctx->request_id[0] = '\0';
    if (!id || len == 0 || len > OXIDE_LOG_REQUEST_ID_MAX) return;
    for (size_t i = 0; i < len; i++) {
        char c = id[i];
        if (!((c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
              c == '-' || c == '_' || c == '.')) return;
    }
    memcpy(ctx->request_id, id, len);
    ctx->request_id[len] = '\0';
}

/* `len` lowercase hex digits that are not all zero */
static int is_hex_id(const char *s, size_t len) {
    int nonzero = 0;
    for (size_t i = 0; i < len; i++) {
        if (!((s[i] >= '0' && s[i] <= '9') || (s[i] >= 'a' && s[i] <= 'f'))) return 0;
        if (s[i] != '0') nonzero = 1;
    }
    return nonzero;
}

int oxide_trace_id_parse(const char *tp, size_t len, char out[OXIDE_TRACE_ID_LEN + 1]) {
    /* version(2) - trace-id(32) - parent-id(16) - flags(2); later versions may append more fields */
    out[0] = '\0';
    if (!tp || len < 55 || tp[2] != '-' || tp[35] != '-' || tp[52] != '-') return 0;
    int v00 = tp[0] == '0' && tp[1] == '0';
    if (!v00 && (!is_hex_id(tp, 2) || memcmp(tp, "ff", 2) == 0)) return 0;
    if (len > 55 && (v00 || tp[55] != '-')) return 0;
    if (!is_hex_id(tp + 3, OXIDE_TRACE_ID_LEN) || !is_hex_id(tp + 36, 16)) return 0;
    memcpy(out, tp + 3, OXIDE_TRACE_ID_LEN);
    out[OXIDE_TRACE_ID_LEN] = '\0';
    return 1;
}

/* ---------------- Writer thread ---------------- */

static uint64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}

static void report_dropped(uint64_t count) {
    char line[256];
    size_t n = g_json ? json_prefix(line, sizeof(line), OXIDE_LOG_WARN) : 0;
    n += (size_t)snprintf(line + n, sizeof(line) - n,
                          g_json ? "\"event\":\"log_dropped\",\"dropped\":%llu}\n"
                                 : "[oxide] dropped %llu log line(s) because stderr is read too slowly\n",
                          (unsigned long long)count);
    write_lines(line, n);
}

static void *writer_main(void *arg) {
    (void)arg;
    uint64_t reported = atomic_load_explicit(&g_dropped, memory_order_relaxed), reported_ms = 0;
    for (;;) {
        pthread_mutex_lock(&g_mu);
        uint64_t dropped = atomic_load_explicit(&g_dropped, memory_order_relaxed);
        while (g_len == 0 && !g_stopping && dropped == reported) {
            g_waiting = 1;
            pthread_cond_wait(&g_wake, &g_mu);
            dropped = atomic_load_explicit(&g_dropped, memory_order_relaxed);
        }
        g_waiting = 0;
        char *out = g_buf;
        size_t n = g_len;
        g_buf = g_spare;
        g_spare = out;
        g_len = 0;
        int last = g_stopping;
        pthread_mutex_unlock(&g_mu);

        write_lines(out, n);

        dropped = atomic_load_explicit(&g_dropped, memory_order_relaxed);
        if (dropped > reported && (last || now_ms() - reported_ms >= 1000)) {
            report_dropped(dropped - reported);
            /* also what the report itself lost if stderr is gone, or this would never settle */
            reported = atomic_load_explicit(&g_dropped, memory_order_relaxed);
            reported_ms = now_ms();
        }
        if (last) break;
        usleep(LOG_BATCH_US);
    }
    pthread_mutex_lock(&g_mu);
    g_finished = 1;
    pthread_cond_signal(&g_done);
    pthread_mutex_unlock(&g_mu);
    return NULL;
}

/* A child forked by PHP has no writer thread: it writes directly, and leaves the parent's lines alone. */
static void fork_prepare(void) { pthread_mutex_lock(&g_mu); }
static void fork_parent(void) { pthread_mutex_unlock(&g_mu); }
static void fork_child(void) {
    if (g_mode == LOG_THREADED) g_mode = LOG_DIRECT;
    g_len = 0;
    pthread_mutex_unlock(&g_mu);
}

void oxide_blood_log_start(int32_t json) {
    g_json = json != 0;
    g_buf = malloc(LOG_BUF_CAP);
    g_spare = malloc(LOG_BUF_CAP);
    if (!g_buf || !g_spare) return; /* keep writing directly */

    pthread_condattr_t ca;
    pthread_condattr_init(&ca);
    pthread_condattr_setclock(&ca, CLOCK_MONOTONIC);
    pthread_cond_init(&g_done, &ca);
    pthread_condattr_destroy(&ca);
    pthread_atfork(fork_prepare, fork_parent, fork_child);

    /* Signals belong to the main thread and to PHP's timers. SIGPIPE turns into EPIPE. */
    sigset_t all, old;
    sigfillset(&all);
    pthread_sigmask(SIG_SETMASK, &all, &old);
    int rc = pthread_create(&g_thread, NULL, writer_main, NULL);
    pthread_sigmask(SIG_SETMASK, &old, NULL);

    pthread_mutex_lock(&g_mu);
    if (rc == 0) g_mode = LOG_THREADED;
    pthread_mutex_unlock(&g_mu);
}

void oxide_blood_log_stop(void) {
    struct timespec until;
    clock_gettime(CLOCK_MONOTONIC, &until);
    until.tv_sec += LOG_STOP_TIMEOUT_MS / 1000;

    pthread_mutex_lock(&g_mu);
    if (g_mode != LOG_THREADED) {
        pthread_mutex_unlock(&g_mu);
        return;
    }
    g_stopping = 1;
    pthread_cond_signal(&g_wake);
    int rc = 0;
    while (!g_finished && rc != ETIMEDOUT) rc = pthread_cond_timedwait(&g_done, &g_mu, &until);
    int finished = g_finished;
    g_mode = finished ? LOG_DIRECT : LOG_ABANDONED;
    pthread_mutex_unlock(&g_mu);
    if (finished) pthread_join(g_thread, NULL);
    else pthread_detach(g_thread);
}

/* ---------------- Other entry points for Blood ---------------- */

void oxide_blood_log_line(int32_t level, const uint8_t *line, size_t len) {
    if (!line || len < 2) return;
    if (!g_json) {
        struct iovec iov[2] = {{(void *)line, len}, {"\n", 1}};
        put_line(iov, 2, 1);
        return;
    }
    char head[96];
    size_t hn = json_prefix(head, sizeof(head), level);
    struct iovec iov[3] = {{head, hn}, {(void *)(line + 1), len - 1}, {"\n", 1}};
    put_line(iov, 3, 1);
}

void oxide_blood_log_message(int32_t level, const uint8_t *msg, size_t len) {
    oxide_log_message(level, "runtime", (const char *)msg, len, -1, NULL);
}

uint64_t oxide_blood_log_dropped(void) {
    return atomic_load_explicit(&g_dropped, memory_order_relaxed);
}

uint64_t oxide_blood_trace_id(const uint8_t *traceparent, size_t len, uint8_t *out, size_t out_cap) {
    char id[OXIDE_TRACE_ID_LEN + 1];
    if (!out || out_cap < OXIDE_TRACE_ID_LEN || !oxide_trace_id_parse((const char *)traceparent, len, id)) return 0;
    memcpy(out, id, OXIDE_TRACE_ID_LEN);
    return OXIDE_TRACE_ID_LEN;
}
