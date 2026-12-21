#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "sapi_bridge.h"

#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <signal.h>
#include <time.h>
#include <stdatomic.h>
#include <pthread.h>
#include <unistd.h>

#include <main/php.h>
#include <main/SAPI.h>
#include <main/php_main.h>
#include <main/php_variables.h>
#include <main/php_ini.h>
#include <Zend/zend_exceptions.h>
#include <Zend/zend_compile.h>
#include <Zend/zend_alloc.h>
#include <Zend/zend_gc.h>
#include <Zend/zend_signal.h>
#include <Zend/zend_string.h>

#ifdef ZTS
#include <TSRM/TSRM.h>
#endif

/* ---------------- Permanent Pre-Interned Zend Strings (MINIT) ---------------- */

static zend_string *g_k_method = NULL;
static zend_string *g_k_uri = NULL;
static zend_string *g_k_path = NULL;
static zend_string *g_k_query = NULL;
static zend_string *g_k_body = NULL;
static zend_string *g_k_remote_addr = NULL;
static zend_string *g_k_headers = NULL;
static zend_string *g_k_status = NULL;

/* Fiber event keys & values */
static zend_string *g_k_type = NULL;
static zend_string *g_k_request = NULL;
static zend_string *g_k_req_id = NULL;
static zend_string *g_k_io = NULL;
static zend_string *g_k_op_id = NULL;
static zend_string *g_k_ok = NULL;
static zend_string *g_k_error = NULL;

/* Common lowercase HTTP request header keys */
static zend_string *g_hdr_host = NULL;
static zend_string *g_hdr_accept = NULL;
static zend_string *g_hdr_user_agent = NULL;
static zend_string *g_hdr_accept_encoding = NULL;
static zend_string *g_hdr_connection = NULL;
static zend_string *g_hdr_content_type = NULL;
static zend_string *g_hdr_content_length = NULL;
static zend_string *g_hdr_cookie = NULL;
static zend_string *g_hdr_authorization = NULL;
static zend_string *g_hdr_cache_control = NULL;
static zend_string *g_hdr_if_none_match = NULL;

/* Common CGI SERVER keys */
static zend_string *g_srv_request_method = NULL;
static zend_string *g_srv_request_uri = NULL;
static zend_string *g_srv_path_info = NULL;
static zend_string *g_srv_query_string = NULL;
static zend_string *g_srv_remote_addr = NULL;
static zend_string *g_srv_server_protocol = NULL;
static zend_string *g_srv_server_name = NULL;
static zend_string *g_srv_server_port = NULL;
static zend_string *g_srv_script_name = NULL;
static zend_string *g_srv_php_self = NULL;
static zend_string *g_srv_http_host = NULL;
static zend_string *g_srv_http_accept = NULL;
static zend_string *g_srv_http_user_agent = NULL;
static zend_string *g_srv_http_connection = NULL;
static zend_string *g_srv_http_accept_encoding = NULL;
static zend_string *g_srv_http_cookie = NULL;
static zend_string *g_srv_content_type = NULL;
static zend_string *g_srv_content_length = NULL;

/* Common immutable values */
static zend_string *g_v_get = NULL;
static zend_string *g_v_post = NULL;
static zend_string *g_v_put = NULL;
static zend_string *g_v_delete = NULL;
static zend_string *g_v_http11 = NULL;
static zend_string *g_v_localhost = NULL;
static zend_string *g_v_8080 = NULL;
static zend_string *g_v_index_php = NULL;
static zend_string *g_v_app_json = NULL;
static zend_string *g_v_star_star = NULL;
static zend_string *g_v_keep_alive = NULL;
static zend_string *g_v_close = NULL;
static zend_string *g_v_loopback = NULL;
static zend_string *g_v_zstd = NULL;
static zend_string *g_v_gzip = NULL;

#define INIT_INTERNED(var, lit) \
    do { var = zend_string_init_interned(lit, sizeof(lit) - 1, 1); } while (0)

static PHP_MINIT_FUNCTION(runtime) {
    INIT_INTERNED(g_k_method, "method");
    INIT_INTERNED(g_k_uri, "uri");
    INIT_INTERNED(g_k_path, "path");
    INIT_INTERNED(g_k_query, "query");
    INIT_INTERNED(g_k_body, "body");
    INIT_INTERNED(g_k_remote_addr, "remote_addr");
    INIT_INTERNED(g_k_headers, "headers");
    INIT_INTERNED(g_k_status, "status");

    INIT_INTERNED(g_k_type, "type");
    INIT_INTERNED(g_k_request, "request");
    INIT_INTERNED(g_k_req_id, "req_id");
    INIT_INTERNED(g_k_io, "io");
    INIT_INTERNED(g_k_op_id, "op_id");
    INIT_INTERNED(g_k_ok, "ok");
    INIT_INTERNED(g_k_error, "error");

    INIT_INTERNED(g_hdr_host, "host");
    INIT_INTERNED(g_hdr_accept, "accept");
    INIT_INTERNED(g_hdr_user_agent, "user-agent");
    INIT_INTERNED(g_hdr_accept_encoding, "accept-encoding");
    INIT_INTERNED(g_hdr_connection, "connection");
    INIT_INTERNED(g_hdr_content_type, "content-type");
    INIT_INTERNED(g_hdr_content_length, "content-length");
    INIT_INTERNED(g_hdr_cookie, "cookie");
    INIT_INTERNED(g_hdr_authorization, "authorization");
    INIT_INTERNED(g_hdr_cache_control, "cache-control");
    INIT_INTERNED(g_hdr_if_none_match, "if-none-match");

    INIT_INTERNED(g_srv_request_method, "REQUEST_METHOD");
    INIT_INTERNED(g_srv_request_uri, "REQUEST_URI");
    INIT_INTERNED(g_srv_path_info, "PATH_INFO");
    INIT_INTERNED(g_srv_query_string, "QUERY_STRING");
    INIT_INTERNED(g_srv_remote_addr, "REMOTE_ADDR");
    INIT_INTERNED(g_srv_server_protocol, "SERVER_PROTOCOL");
    INIT_INTERNED(g_srv_server_name, "SERVER_NAME");
    INIT_INTERNED(g_srv_server_port, "SERVER_PORT");
    INIT_INTERNED(g_srv_script_name, "SCRIPT_NAME");
    INIT_INTERNED(g_srv_php_self, "PHP_SELF");
    INIT_INTERNED(g_srv_http_host, "HTTP_HOST");
    INIT_INTERNED(g_srv_http_accept, "HTTP_ACCEPT");
    INIT_INTERNED(g_srv_http_user_agent, "HTTP_USER_AGENT");
    INIT_INTERNED(g_srv_http_connection, "HTTP_CONNECTION");
    INIT_INTERNED(g_srv_http_accept_encoding, "HTTP_ACCEPT_ENCODING");
    INIT_INTERNED(g_srv_http_cookie, "HTTP_COOKIE");
    INIT_INTERNED(g_srv_content_type, "CONTENT_TYPE");
    INIT_INTERNED(g_srv_content_length, "CONTENT_LENGTH");

    INIT_INTERNED(g_v_get, "GET");
    INIT_INTERNED(g_v_post, "POST");
    INIT_INTERNED(g_v_put, "PUT");
    INIT_INTERNED(g_v_delete, "DELETE");
    INIT_INTERNED(g_v_http11, "HTTP/1.1");
    INIT_INTERNED(g_v_localhost, "localhost");
    INIT_INTERNED(g_v_8080, "8080");
    INIT_INTERNED(g_v_index_php, "/index.php");
    INIT_INTERNED(g_v_app_json, "application/json");
    INIT_INTERNED(g_v_star_star, "*/*");
    INIT_INTERNED(g_v_keep_alive, "keep-alive");
    INIT_INTERNED(g_v_close, "close");
    INIT_INTERNED(g_v_loopback, "127.0.0.1");
    INIT_INTERNED(g_v_zstd, "zstd");
    INIT_INTERNED(g_v_gzip, "gzip");

    return SUCCESS;
}

static inline zend_string *lookup_interned_header_key(const char *name, size_t len) {
    switch (len) {
        case 4:
            if (memcmp(name, "host", 4) == 0) return g_hdr_host;
            break;
        case 6:
            if (name[0] == 'a' && memcmp(name, "accept", 6) == 0) return g_hdr_accept;
            if (name[0] == 'c' && memcmp(name, "cookie", 6) == 0) return g_hdr_cookie;
            break;
        case 10:
            if (name[0] == 'u' && memcmp(name, "user-agent", 10) == 0) return g_hdr_user_agent;
            if (name[0] == 'c' && memcmp(name, "connection", 10) == 0) return g_hdr_connection;
            break;
        case 12:
            if (memcmp(name, "content-type", 12) == 0) return g_hdr_content_type;
            break;
        case 13:
            if (name[0] == 'a' && memcmp(name, "authorization", 13) == 0) return g_hdr_authorization;
            if (name[0] == 'c' && memcmp(name, "cache-control", 13) == 0) return g_hdr_cache_control;
            if (name[0] == 'i' && memcmp(name, "if-none-match", 13) == 0) return g_hdr_if_none_match;
            break;
        case 14:
            if (memcmp(name, "content-length", 14) == 0) return g_hdr_content_length;
            break;
        case 15:
            if (memcmp(name, "accept-encoding", 15) == 0) return g_hdr_accept_encoding;
            break;
        default:
            break;
    }
    return NULL;
}

static inline zend_string *lookup_interned_server_key(const char *name, size_t len) {
    switch (len) {
        case 8:
            if (memcmp(name, "PHP_SELF", 8) == 0) return g_srv_php_self;
            break;
        case 9:
            if (name[0] == 'H' && memcmp(name, "HTTP_HOST", 9) == 0) return g_srv_http_host;
            if (name[0] == 'P' && memcmp(name, "PATH_INFO", 9) == 0) return g_srv_path_info;
            break;
        case 11:
            if (name[0] == 'R') {
                if (memcmp(name, "REQUEST_URI", 11) == 0) return g_srv_request_uri;
                if (memcmp(name, "REMOTE_ADDR", 11) == 0) return g_srv_remote_addr;
            } else if (name[0] == 'S') {
                if (memcmp(name, "SERVER_NAME", 11) == 0) return g_srv_server_name;
                if (memcmp(name, "SERVER_PORT", 11) == 0) return g_srv_server_port;
                if (memcmp(name, "SCRIPT_NAME", 11) == 0) return g_srv_script_name;
            } else if (name[0] == 'H') {
                if (memcmp(name, "HTTP_ACCEPT", 11) == 0) return g_srv_http_accept;
                if (memcmp(name, "HTTP_COOKIE", 11) == 0) return g_srv_http_cookie;
            }
            break;
        case 12:
            if (name[0] == 'Q' && memcmp(name, "QUERY_STRING", 12) == 0) return g_srv_query_string;
            if (name[0] == 'C' && memcmp(name, "CONTENT_TYPE", 12) == 0) return g_srv_content_type;
            break;
        case 14:
            if (name[0] == 'R' && memcmp(name, "REQUEST_METHOD", 14) == 0) return g_srv_request_method;
            if (name[0] == 'C' && memcmp(name, "CONTENT_LENGTH", 14) == 0) return g_srv_content_length;
            break;
        case 15:
            if (name[0] == 'S' && memcmp(name, "SERVER_PROTOCOL", 15) == 0) return g_srv_server_protocol;
            if (name[0] == 'H') {
                if (memcmp(name, "HTTP_USER_AGENT", 15) == 0) return g_srv_http_user_agent;
                if (memcmp(name, "HTTP_CONNECTION", 15) == 0) return g_srv_http_connection;
            }
            break;
        case 20:
            if (name[0] == 'H' && memcmp(name, "HTTP_ACCEPT_ENCODING", 20) == 0) return g_srv_http_accept_encoding;
            break;
        default:
            break;
    }
    return NULL;
}

static inline void zval_set_str_fast(zval *zv, const char *val, size_t len) {
    if (len == 0) {
        ZVAL_EMPTY_STRING(zv);
        return;
    }
    switch (len) {
        case 3:
            if (memcmp(val, "GET", 3) == 0) { ZVAL_INTERNED_STR(zv, g_v_get); return; }
            if (memcmp(val, "PUT", 3) == 0) { ZVAL_INTERNED_STR(zv, g_v_put); return; }
            if (memcmp(val, "*/*", 3) == 0) { ZVAL_INTERNED_STR(zv, g_v_star_star); return; }
            break;
        case 4:
            if (memcmp(val, "POST", 4) == 0) { ZVAL_INTERNED_STR(zv, g_v_post); return; }
            if (memcmp(val, "8080", 4) == 0) { ZVAL_INTERNED_STR(zv, g_v_8080); return; }
            if (memcmp(val, "zstd", 4) == 0) { ZVAL_INTERNED_STR(zv, g_v_zstd); return; }
            if (memcmp(val, "gzip", 4) == 0) { ZVAL_INTERNED_STR(zv, g_v_gzip); return; }
            break;
        case 5:
            if (memcmp(val, "close", 5) == 0) { ZVAL_INTERNED_STR(zv, g_v_close); return; }
            break;
        case 6:
            if (memcmp(val, "DELETE", 6) == 0) { ZVAL_INTERNED_STR(zv, g_v_delete); return; }
            break;
        case 8:
            if (memcmp(val, "HTTP/1.1", 8) == 0) { ZVAL_INTERNED_STR(zv, g_v_http11); return; }
            break;
        case 9:
            if (memcmp(val, "localhost", 9) == 0) { ZVAL_INTERNED_STR(zv, g_v_localhost); return; }
            if (memcmp(val, "127.0.0.1", 9) == 0) { ZVAL_INTERNED_STR(zv, g_v_loopback); return; }
            break;
        case 10:
            if (memcmp(val, "/index.php", 10) == 0) { ZVAL_INTERNED_STR(zv, g_v_index_php); return; }
            if (memcmp(val, "keep-alive", 10) == 0) { ZVAL_INTERNED_STR(zv, g_v_keep_alive); return; }
            break;
        case 16:
            if (memcmp(val, "application/json", 16) == 0) { ZVAL_INTERNED_STR(zv, g_v_app_json); return; }
            break;
        default:
            break;
    }
    ZVAL_STRINGL(zv, val, len);
}

static inline void ht_set_interned_str(HashTable *ht, zend_string *key, const char *val, size_t len) {
    zval zv;
    zval_set_str_fast(&zv, val, len);
    zend_hash_add_new(ht, key, &zv);
}

/* ---------------- Zero-Syscall Per-Request Timeout Watchdog ---------------- */

#define MAX_WATCHDOG_SLOTS 256

typedef struct {
    int occupied;
    _Atomic uint64_t deadline_ms;
    pthread_t tid;
    zend_atomic_bool *eg_timed_out;
    zend_atomic_bool *eg_vm_interrupt;
    volatile int *tls_timed_out;
} WatchdogSlot;

static pthread_mutex_t g_watchdog_mu = PTHREAD_MUTEX_INITIALIZER;
static WatchdogSlot g_watchdog_slots[MAX_WATCHDOG_SLOTS];
static _Atomic uint64_t g_watchdog_now_ms = 0;
static _Atomic int g_watchdog_stop = 0;
static int g_watchdog_started = 0;
static pthread_t g_watchdog_tid;

static inline uint64_t monotonic_ms(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) == 0) {
        return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)(ts.tv_nsec / 1000000L);
    }
    return 0;
}

#ifndef _WIN32
static void watchdog_sigusr2_handler(int signo) {
    (void)signo;
}
#endif

static void *watchdog_thread_main(void *arg) {
    (void)arg;
#ifndef _WIN32
    {
        sigset_t mask;
        sigemptyset(&mask);
        sigaddset(&mask, SIGTERM);
        sigaddset(&mask, SIGINT);
        pthread_sigmask(SIG_BLOCK, &mask, NULL);
    }
#endif
    while (!atomic_load_explicit(&g_watchdog_stop, memory_order_acquire)) {
        uint64_t now = monotonic_ms();
        atomic_store_explicit(&g_watchdog_now_ms, now, memory_order_relaxed);

        pthread_mutex_lock(&g_watchdog_mu);
        for (int i = 0; i < MAX_WATCHDOG_SLOTS; i++) {
            WatchdogSlot *s = &g_watchdog_slots[i];
            if (!s->occupied) {
                continue;
            }
            uint64_t dl = atomic_load_explicit(&s->deadline_ms, memory_order_acquire);
            if (dl > 0 && now >= dl) {
                if (atomic_compare_exchange_strong_explicit(
                        &s->deadline_ms, &dl, 0, memory_order_acq_rel, memory_order_relaxed)) {
                    if (s->tls_timed_out) {
                        *s->tls_timed_out = 1;
                    }
                    if (s->eg_timed_out) {
                        zend_atomic_bool_store(s->eg_timed_out, true);
                    }
                    if (s->eg_vm_interrupt) {
                        zend_atomic_bool_store(s->eg_vm_interrupt, true);
                    }
#ifndef _WIN32
                    pthread_kill(s->tid, SIGUSR2);
#endif
                }
            }
        }
        pthread_mutex_unlock(&g_watchdog_mu);

        struct timespec req = { .tv_sec = 0, .tv_nsec = 50L * 1000000L };
        nanosleep(&req, NULL);
    }
    return NULL;
}

static WatchdogSlot *watchdog_register_worker(volatile int *tls_timed_out) {
    WatchdogSlot *assigned = NULL;
    pthread_mutex_lock(&g_watchdog_mu);
    for (int i = 0; i < MAX_WATCHDOG_SLOTS; i++) {
        if (!g_watchdog_slots[i].occupied) {
            WatchdogSlot *s = &g_watchdog_slots[i];
            s->occupied = 1;
            atomic_store_explicit(&s->deadline_ms, 0, memory_order_release);
            s->tid = pthread_self();
            s->eg_timed_out = &EG(timed_out);
            s->eg_vm_interrupt = &EG(vm_interrupt);
            s->tls_timed_out = tls_timed_out;
            assigned = s;
            break;
        }
    }
    pthread_mutex_unlock(&g_watchdog_mu);
    return assigned;
}

static void watchdog_unregister_worker(WatchdogSlot *slot) {
    if (!slot) {
        return;
    }
    pthread_mutex_lock(&g_watchdog_mu);
    atomic_store_explicit(&slot->deadline_ms, 0, memory_order_release);
    slot->eg_timed_out = NULL;
    slot->eg_vm_interrupt = NULL;
    slot->tls_timed_out = NULL;
    slot->occupied = 0;
    pthread_mutex_unlock(&g_watchdog_mu);
}

/* ---------------- Worker Thread-Local State ---------------- */

#define RUNTIME_OUT_BUF_MAX (16UL * 1024UL * 1024UL)
#define RUNTIME_OUT_BUF_SHRINK_THRESHOLD (64UL * 1024UL)

typedef struct {
    void *rust_ctx;
    const RuntimeRustCallbacks *callbacks;
    WatchdogSlot *watchdog_slot;
    int should_recycle;
    int shutting_down;
    int stream_active;
    int in_request;
    volatile int timed_out;
    uint64_t request_timeout_secs;
    int expose_errors;

    /* Cached Illuminate\Http\Request class entry for this worker */
    zend_class_entry *laravel_req_ce;

    /* Fallback output buffer if PHP handler echoes instead of returning array */
    char *out_buf;
    size_t out_len;
    size_t out_cap;
    int capture_output;
} WorkerTls;

static _Thread_local WorkerTls *t_worker = NULL;

static void worker_out_reset(WorkerTls *w) {
    w->out_len = 0;
    if (w->out_buf && w->out_cap > RUNTIME_OUT_BUF_SHRINK_THRESHOLD) {
        free(w->out_buf);
        w->out_buf = NULL;
        w->out_cap = 0;
    }
}

static void worker_out_append(WorkerTls *w, const char *str, size_t len) {
    if (!w || !w->capture_output || len == 0) {
        return;
    }
    if (w->out_len >= RUNTIME_OUT_BUF_MAX) {
        return;
    }
    size_t remaining = RUNTIME_OUT_BUF_MAX - w->out_len;
    if (len > remaining) {
        len = remaining;
    }
    size_t needed = w->out_len + len;
    if (needed > w->out_cap) {
        size_t new_cap = w->out_cap ? w->out_cap : 4096;
        while (new_cap < needed) {
            if (new_cap >= RUNTIME_OUT_BUF_MAX / 2) {
                new_cap = RUNTIME_OUT_BUF_MAX;
                break;
            }
            new_cap *= 2;
        }
        char *next = (char *)realloc(w->out_buf, new_cap);
        if (!next) {
            return;
        }
        w->out_buf = next;
        w->out_cap = new_cap;
    }
    memcpy(w->out_buf + w->out_len, str, len);
    w->out_len += len;
}

/* intern_mode: 0 = none, 1 = CGI SERVER keys, 2 = lowercase HTTP header keys */
static void kv_to_zval_array(zval *dest, const RuntimeHeader *items, size_t len, int intern_mode) {
    if (!items || len == 0) {
        ZVAL_EMPTY_ARRAY(dest);
        return;
    }
    array_init_size(dest, (uint32_t)len);
    HashTable *ht = Z_ARRVAL_P(dest);
    for (size_t i = 0; i < len; i++) {
        zval zv;
        zval_set_str_fast(&zv, items[i].value, items[i].value_len);
        if (intern_mode == 1) {
            zend_string *ikey = lookup_interned_server_key(items[i].name, items[i].name_len);
            if (ikey) {
                zend_hash_update(ht, ikey, &zv);
                continue;
            }
        } else if (intern_mode == 2) {
            zend_string *ikey = lookup_interned_header_key(items[i].name, items[i].name_len);
            if (ikey) {
                zend_hash_update(ht, ikey, &zv);
                continue;
            }
        }
        zend_hash_str_update(ht, items[i].name, items[i].name_len, &zv);
    }
}

static void send_error_response(WorkerTls *w, uint16_t status, const char *msg, size_t len) {
    RuntimeHeader hdr = {
        .name = "content-type",
        .name_len = 12,
        .value = "text/plain; charset=utf-8",
        .value_len = 25,
    };
    w->callbacks->send_response(
        w->rust_ctx,
        status,
        &hdr,
        1,
        (const uint8_t *)msg,
        len
    );
}

static void handle_php_exception(WorkerTls *w, const char *context) {
    zend_object *ex = EG(exception);
    if (!ex) {
        send_error_response(w, 500, "Internal Server Error", 21);
        return;
    }

    zval rv_msg, rv_file, rv_line;
    ZVAL_UNDEF(&rv_msg);
    ZVAL_UNDEF(&rv_file);
    ZVAL_UNDEF(&rv_line);
    zval *msg = zend_read_property(ex->ce, ex, "message", sizeof("message") - 1, 1, &rv_msg);
    zval *file = zend_read_property(ex->ce, ex, "file", sizeof("file") - 1, 1, &rv_file);
    zval *line = zend_read_property(ex->ce, ex, "line", sizeof("line") - 1, 1, &rv_line);

    const char *cls_name = ex->ce ? ZSTR_VAL(ex->ce->name) : "Throwable";
    const char *msg_str = (msg && Z_TYPE_P(msg) == IS_STRING) ? Z_STRVAL_P(msg) : "";
    size_t msg_len = (msg && Z_TYPE_P(msg) == IS_STRING) ? Z_STRLEN_P(msg) : 0;
    const char *file_str = (file && Z_TYPE_P(file) == IS_STRING) ? Z_STRVAL_P(file) : "unknown";
    zend_long line_no = (line && Z_TYPE_P(line) == IS_LONG) ? Z_LVAL_P(line) : 0;

    if (w->callbacks && w->callbacks->log_message) {
        char log_buf[1024];
        int n = snprintf(
            log_buf,
            sizeof(log_buf),
            "%s: Uncaught %s: %.*s in %s:" ZEND_LONG_FMT,
            context,
            cls_name,
            (int)(msg_len > 512 ? 512 : msg_len),
            msg_str,
            file_str,
            line_no
        );
        if (n > 0) {
            size_t out_n = (size_t)n >= sizeof(log_buf) ? sizeof(log_buf) - 1 : (size_t)n;
            w->callbacks->log_message(w->rust_ctx, log_buf, out_n);
        }
    }

    if (w->expose_errors && msg_len > 0) {
        send_error_response(w, 500, msg_str, msg_len);
    } else {
        send_error_response(w, 500, "Internal Server Error", 21);
    }

    if (msg == &rv_msg) {
        zval_ptr_dtor(&rv_msg);
    }
    if (file == &rv_file) {
        zval_ptr_dtor(&rv_file);
    }
    if (line == &rv_line) {
        zval_ptr_dtor(&rv_line);
    }

    zend_clear_exception();
}

static inline bool worker_timed_out(const WorkerTls *w, uint64_t start_ms) {
    if (w && w->timed_out) {
        return true;
    }
#if PHP_VERSION_ID >= 80200
    if (zend_atomic_bool_load(&EG(timed_out))) {
        return true;
    }
#else
    if (EG(timed_out) != 0) {
        return true;
    }
#endif
    if (w && w->request_timeout_secs > 0 && start_ms > 0) {
        uint64_t now = atomic_load_explicit(&g_watchdog_now_ms, memory_order_relaxed);
        if (now >= start_ms && (now - start_ms) + 150 >= w->request_timeout_secs * 1000ULL) {
            return true;
        }
    }
    return false;
}

static inline uint64_t arm_request_timeout(const WorkerTls *w) {
    if (!w || w->request_timeout_secs == 0) {
        return 0;
    }
    uint64_t now = atomic_load_explicit(&g_watchdog_now_ms, memory_order_relaxed);
    if (w->watchdog_slot) {
        atomic_store_explicit(
            &w->watchdog_slot->deadline_ms,
            now + w->request_timeout_secs * 1000ULL,
            memory_order_release
        );
    }
    return now;
}

static inline void disarm_request_timeout(const WorkerTls *w) {
    if (w && w->watchdog_slot) {
        atomic_store_explicit(&w->watchdog_slot->deadline_ms, 0, memory_order_release);
    }
}

static void dispatch_retval_response(WorkerTls *w, zval *retval) {
    if (w->stream_active) {
        if (w->callbacks->finish_stream) {
            w->callbacks->finish_stream(w->rust_ctx);
        }
        w->stream_active = 0;
        return;
    }

    if (Z_TYPE_P(retval) == IS_ARRAY) {
        HashTable *ht = Z_ARRVAL_P(retval);
        uint16_t status = 200;
        const uint8_t *body = (const uint8_t *)"";
        size_t body_len = 0;
        zend_string *tmp_body = NULL;

        zval *z_status = zend_hash_find(ht, g_k_status);
        if (z_status && Z_TYPE_P(z_status) == IS_LONG) {
            zend_long s = Z_LVAL_P(z_status);
            if (s >= 100 && s <= 599) {
                status = (uint16_t)s;
            }
        }

        zval *z_body = zend_hash_find(ht, g_k_body);
        if (z_body) {
            if (Z_TYPE_P(z_body) == IS_STRING) {
                body = (const uint8_t *)Z_STRVAL_P(z_body);
                body_len = Z_STRLEN_P(z_body);
            } else if (Z_TYPE_P(z_body) != IS_NULL) {
                tmp_body = zval_get_string(z_body);
                body = (const uint8_t *)ZSTR_VAL(tmp_body);
                body_len = ZSTR_LEN(tmp_body);
            }
        }

        RuntimeHeader stack_headers[32];
        RuntimeHeader *headers = stack_headers;
        size_t headers_cap = 32;
        size_t headers_len = 0;

        zend_string *tmp_vals[64];
        size_t tmp_vals_len = 0;

        zval *z_headers = zend_hash_find(ht, g_k_headers);
        if (z_headers && Z_TYPE_P(z_headers) == IS_ARRAY) {
            zend_string *key;
            zval *val;
            ZEND_HASH_FOREACH_STR_KEY_VAL(Z_ARRVAL_P(z_headers), key, val) {
                if (!key) {
                    continue;
                }
                if (Z_TYPE_P(val) == IS_ARRAY) {
                    zval *item;
                    ZEND_HASH_FOREACH_VAL(Z_ARRVAL_P(val), item) {
                        if (headers_len >= headers_cap) {
                            size_t next_cap = headers_cap * 2;
                            RuntimeHeader *grown = (RuntimeHeader *)malloc(next_cap * sizeof(RuntimeHeader));
                            if (!grown) break;
                            memcpy(grown, headers, headers_len * sizeof(RuntimeHeader));
                            if (headers != stack_headers) free(headers);
                            headers = grown;
                            headers_cap = next_cap;
                        }
                        if (Z_TYPE_P(item) == IS_STRING) {
                            headers[headers_len].name = ZSTR_VAL(key);
                            headers[headers_len].name_len = ZSTR_LEN(key);
                            headers[headers_len].value = Z_STRVAL_P(item);
                            headers[headers_len].value_len = Z_STRLEN_P(item);
                            headers_len++;
                        } else if (tmp_vals_len < 64) {
                            zend_string *s = zval_get_string(item);
                            tmp_vals[tmp_vals_len++] = s;
                            headers[headers_len].name = ZSTR_VAL(key);
                            headers[headers_len].name_len = ZSTR_LEN(key);
                            headers[headers_len].value = ZSTR_VAL(s);
                            headers[headers_len].value_len = ZSTR_LEN(s);
                            headers_len++;
                        }
                    } ZEND_HASH_FOREACH_END();
                } else {
                    if (headers_len >= headers_cap) {
                        size_t next_cap = headers_cap * 2;
                        RuntimeHeader *grown = (RuntimeHeader *)malloc(next_cap * sizeof(RuntimeHeader));
                        if (!grown) break;
                        memcpy(grown, headers, headers_len * sizeof(RuntimeHeader));
                        if (headers != stack_headers) free(headers);
                        headers = grown;
                        headers_cap = next_cap;
                    }
                    if (Z_TYPE_P(val) == IS_STRING) {
                        headers[headers_len].name = ZSTR_VAL(key);
                        headers[headers_len].name_len = ZSTR_LEN(key);
                        headers[headers_len].value = Z_STRVAL_P(val);
                        headers[headers_len].value_len = Z_STRLEN_P(val);
                        headers_len++;
                    } else if (tmp_vals_len < 64) {
                        zend_string *s = zval_get_string(val);
                        tmp_vals[tmp_vals_len++] = s;
                        headers[headers_len].name = ZSTR_VAL(key);
                        headers[headers_len].name_len = ZSTR_LEN(key);
                        headers[headers_len].value = ZSTR_VAL(s);
                        headers[headers_len].value_len = ZSTR_LEN(s);
                        headers_len++;
                    }
                }
            } ZEND_HASH_FOREACH_END();
        }

        w->callbacks->send_response(
            w->rust_ctx,
            status,
            headers,
            headers_len,
            body,
            body_len
        );

        for (size_t i = 0; i < tmp_vals_len; i++) {
            zend_string_release(tmp_vals[i]);
        }
        if (headers != stack_headers) {
            free(headers);
        }
        if (tmp_body) {
            zend_string_release(tmp_body);
        }
        return;
    }

    if (Z_TYPE_P(retval) == IS_STRING) {
        RuntimeHeader hdr = {
            .name = "content-type",
            .name_len = 12,
            .value = "text/html; charset=utf-8",
            .value_len = 24,
        };
        w->callbacks->send_response(
            w->rust_ctx,
            200,
            &hdr,
            1,
            (const uint8_t *)Z_STRVAL_P(retval),
            Z_STRLEN_P(retval)
        );
        return;
    }

    /* Fallback: captured echo/ub_write output */
    uint16_t status = (uint16_t)(SG(sapi_headers).http_response_code ? SG(sapi_headers).http_response_code : 200);
    RuntimeHeader hdr = {
        .name = "content-type",
        .name_len = 12,
        .value = "text/html; charset=utf-8",
        .value_len = 24,
    };
    w->callbacks->send_response(
        w->rust_ctx,
        status,
        &hdr,
        1,
        (const uint8_t *)(w->out_buf ? w->out_buf : ""),
        w->out_len
    );
}

static int run_post_request_housekeeping(WorkerTls *w, int bailed_out) {
    if (w->stream_active) {
        if (w->callbacks->finish_stream) {
            w->callbacks->finish_stream(w->rust_ctx);
        }
        w->stream_active = 0;
    }

    if (SG(rfc1867_uploaded_files)) {
        zend_hash_destroy(SG(rfc1867_uploaded_files));
        FREE_HASHTABLE(SG(rfc1867_uploaded_files));
        SG(rfc1867_uploaded_files) = NULL;
    }

    size_t mem_bytes = zend_memory_usage(false);
    int flags = w->callbacks->after_request(w->rust_ctx, mem_bytes);

    if (bailed_out || (flags & RUNTIME_AFTER_RECYCLE)) {
        w->should_recycle = 1;
        return 0;
    }

    /* Run periodic cycle GC + Zend heap trim AFTER response has already been sent */
    if (flags & RUNTIME_AFTER_GC) {
        zend_gc_collect_cycles();
        zend_mm_gc(zend_mm_get_heap());
    }

    return 1;
}

/* ---------------- PHP Extension: runtime_handle_request ---------------- */

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_handle_request, 0, 1, _IS_BOOL, 0)
    ZEND_ARG_TYPE_INFO(0, handler, IS_CALLABLE, 0)
ZEND_END_ARG_INFO()

static PHP_FUNCTION(runtime_handle_request) {
    zend_fcall_info fci;
    zend_fcall_info_cache fcc;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_FUNC(fci, fcc)
    ZEND_PARSE_PARAMETERS_END();

    WorkerTls *w = t_worker;
    if (!w || !w->callbacks) {
        RETURN_FALSE;
    }

    RuntimeCRequest creq;
    memset(&creq, 0, sizeof(creq));

    int has_req = w->callbacks->next_request(w->rust_ctx, 0, &creq);
    if (!has_req) {
        w->shutting_down = 1;
        RETURN_FALSE;
    }

    zval req_arr;
    array_init_size(&req_arr, 7);
    HashTable *req_ht = Z_ARRVAL(req_arr);

    ht_set_interned_str(req_ht, g_k_method, creq.method, creq.method_len);
    ht_set_interned_str(req_ht, g_k_uri, creq.uri, creq.uri_len);
    ht_set_interned_str(req_ht, g_k_path, creq.path, creq.path_len);
    ht_set_interned_str(req_ht, g_k_query, creq.query, creq.query_len);
    ht_set_interned_str(req_ht, g_k_body, creq.body, creq.body_len);
    ht_set_interned_str(req_ht, g_k_remote_addr, creq.remote_addr, creq.remote_addr_len);

    zval hdr_arr;
    kv_to_zval_array(&hdr_arr, creq.headers, creq.headers_len, 2);
    zend_hash_add_new(req_ht, g_k_headers, &hdr_arr);

    worker_out_reset(w);
    w->stream_active = 0;
    w->capture_output = 1;
    SG(sapi_headers).http_response_code = 200;

    zval retval;
    ZVAL_UNDEF(&retval);

    fci.retval = &retval;
    fci.param_count = 1;
    fci.params = &req_arr;

    int bailed_out = 0;
    w->timed_out = 0;
    w->in_request = 1;
    uint64_t req_start_ms = arm_request_timeout(w);
    zend_try {
        if (zend_call_function(&fci, &fcc) == FAILURE) {
            send_error_response(w, 500, "Internal Server Error", 21);
        } else if (EG(exception)) {
            handle_php_exception(w, "PHP request handler");
        } else {
            dispatch_retval_response(w, &retval);
        }
    } zend_catch {
        bailed_out = 1;
        if (worker_timed_out(w, req_start_ms)) {
            if (w->callbacks && w->callbacks->log_message) {
                w->callbacks->log_message(w->rust_ctx, "PHP request execution timed out", 31);
            }
            send_error_response(w, 504, "Gateway Timeout", 15);
        } else {
            if (w->callbacks && w->callbacks->log_message) {
                w->callbacks->log_message(w->rust_ctx, "PHP worker fatal bailout", 24);
            }
            send_error_response(w, 500, "Internal Server Error", 21);
        }
    } zend_end_try();
    disarm_request_timeout(w);
    w->in_request = 0;

    w->capture_output = 0;
    zval_ptr_dtor(&retval);
    zval_ptr_dtor(&req_arr);

    RETURN_BOOL(run_post_request_housekeeping(w, bailed_out));
}

/* -------- PHP Extension: runtime_handle_laravel_request (C Hydration) -------- */

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_handle_laravel_request, 0, 1, _IS_BOOL, 0)
    ZEND_ARG_TYPE_INFO(0, handler, IS_CALLABLE, 0)
ZEND_END_ARG_INFO()

static int hydrate_laravel_request_obj(WorkerTls *w, const RuntimeCRequest *creq, zval *req_obj);

static PHP_FUNCTION(runtime_handle_laravel_request) {
    zend_fcall_info fci;
    zend_fcall_info_cache fcc;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_FUNC(fci, fcc)
    ZEND_PARSE_PARAMETERS_END();

    WorkerTls *w = t_worker;
    if (!w || !w->callbacks) {
        RETURN_FALSE;
    }

    RuntimeCRequest creq;
    memset(&creq, 0, sizeof(creq));

    int has_req = w->callbacks->next_request(w->rust_ctx, 1, &creq);
    if (!has_req) {
        w->shutting_down = 1;
        RETURN_FALSE;
    }

    zval req_obj;
    ZVAL_UNDEF(&req_obj);

    worker_out_reset(w);
    w->stream_active = 0;
    w->capture_output = 1;
    SG(sapi_headers).http_response_code = 200;

    zval retval;
    ZVAL_UNDEF(&retval);

    int bailed_out = 0;
    w->timed_out = 0;
    w->in_request = 1;
    uint64_t req_start_ms = arm_request_timeout(w);
    zend_try {
        if (!hydrate_laravel_request_obj(w, &creq, &req_obj)) {
            handle_php_exception(w, "Laravel request hydration");
        } else {
            fci.retval = &retval;
            fci.param_count = 1;
            fci.params = &req_obj;

            if (zend_call_function(&fci, &fcc) == FAILURE) {
                send_error_response(w, 500, "Internal Server Error", 21);
            } else if (EG(exception)) {
                handle_php_exception(w, "Laravel request handler");
            } else {
                dispatch_retval_response(w, &retval);
            }
        }
    } zend_catch {
        bailed_out = 1;
        if (worker_timed_out(w, req_start_ms)) {
            if (w->callbacks && w->callbacks->log_message) {
                w->callbacks->log_message(w->rust_ctx, "Laravel request execution timed out", 35);
            }
            send_error_response(w, 504, "Gateway Timeout", 15);
        } else {
            if (w->callbacks && w->callbacks->log_message) {
                w->callbacks->log_message(w->rust_ctx, "PHP worker fatal bailout", 24);
            }
            send_error_response(w, 500, "Internal Server Error", 21);
        }
    } zend_end_try();
    disarm_request_timeout(w);
    w->in_request = 0;

    w->capture_output = 0;
    zval_ptr_dtor(&retval);
    zval_ptr_dtor(&req_obj);

    RETURN_BOOL(run_post_request_housekeeping(w, bailed_out));
}

/* -------- PHP Extension: runtime_stream_start / runtime_stream_chunk -------- */

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_stream_start, 0, 0, _IS_BOOL, 0)
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, status, IS_LONG, 0, "200")
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, headers, IS_ARRAY, 0, "[]")
ZEND_END_ARG_INFO()

static PHP_FUNCTION(runtime_stream_start) {
    zend_long status = 200;
    HashTable *hdr_ht = NULL;

    ZEND_PARSE_PARAMETERS_START(0, 2)
        Z_PARAM_OPTIONAL
        Z_PARAM_LONG(status)
        Z_PARAM_ARRAY_HT(hdr_ht)
    ZEND_PARSE_PARAMETERS_END();

    WorkerTls *w = t_worker;
    if (!w || !w->callbacks || !w->callbacks->start_stream || w->stream_active) {
        RETURN_FALSE;
    }

    if (status < 100 || status > 599) {
        status = 200;
    }

    RuntimeHeader stack_headers[32];
    RuntimeHeader *headers = stack_headers;
    size_t headers_cap = 32;
    size_t headers_len = 0;
    zend_string *tmp_vals[64];
    size_t tmp_vals_len = 0;

    if (hdr_ht) {
        zend_string *key;
        zval *val;
        ZEND_HASH_FOREACH_STR_KEY_VAL(hdr_ht, key, val) {
            if (!key) continue;
            if (Z_TYPE_P(val) == IS_ARRAY) {
                zval *item;
                ZEND_HASH_FOREACH_VAL(Z_ARRVAL_P(val), item) {
                    if (headers_len >= headers_cap) {
                        size_t next_cap = headers_cap * 2;
                        RuntimeHeader *grown = (RuntimeHeader *)malloc(next_cap * sizeof(RuntimeHeader));
                        if (!grown) break;
                        memcpy(grown, headers, headers_len * sizeof(RuntimeHeader));
                        if (headers != stack_headers) free(headers);
                        headers = grown;
                        headers_cap = next_cap;
                    }
                    if (Z_TYPE_P(item) == IS_STRING) {
                        headers[headers_len].name = ZSTR_VAL(key);
                        headers[headers_len].name_len = ZSTR_LEN(key);
                        headers[headers_len].value = Z_STRVAL_P(item);
                        headers[headers_len].value_len = Z_STRLEN_P(item);
                        headers_len++;
                    } else if (tmp_vals_len < 64) {
                        zend_string *s = zval_get_string(item);
                        tmp_vals[tmp_vals_len++] = s;
                        headers[headers_len].name = ZSTR_VAL(key);
                        headers[headers_len].name_len = ZSTR_LEN(key);
                        headers[headers_len].value = ZSTR_VAL(s);
                        headers[headers_len].value_len = ZSTR_LEN(s);
                        headers_len++;
                    }
                } ZEND_HASH_FOREACH_END();
            } else {
                if (headers_len >= headers_cap) {
                    size_t next_cap = headers_cap * 2;
                    RuntimeHeader *grown = (RuntimeHeader *)malloc(next_cap * sizeof(RuntimeHeader));
                    if (!grown) break;
                    memcpy(grown, headers, headers_len * sizeof(RuntimeHeader));
                    if (headers != stack_headers) free(headers);
                    headers = grown;
                    headers_cap = next_cap;
                }
                if (Z_TYPE_P(val) == IS_STRING) {
                    headers[headers_len].name = ZSTR_VAL(key);
                    headers[headers_len].name_len = ZSTR_LEN(key);
                    headers[headers_len].value = Z_STRVAL_P(val);
                    headers[headers_len].value_len = Z_STRLEN_P(val);
                    headers_len++;
                } else if (tmp_vals_len < 64) {
                    zend_string *s = zval_get_string(val);
                    tmp_vals[tmp_vals_len++] = s;
                    headers[headers_len].name = ZSTR_VAL(key);
                    headers[headers_len].name_len = ZSTR_LEN(key);
                    headers[headers_len].value = ZSTR_VAL(s);
                    headers[headers_len].value_len = ZSTR_LEN(s);
                    headers_len++;
                }
            }
        } ZEND_HASH_FOREACH_END();
    }

    int ok = w->callbacks->start_stream(w->rust_ctx, (uint16_t)status, headers, headers_len);

    for (size_t i = 0; i < tmp_vals_len; i++) {
        zend_string_release(tmp_vals[i]);
    }
    if (headers != stack_headers) {
        free(headers);
    }

    if (ok) {
        w->stream_active = 1;
        RETURN_TRUE;
    }
    RETURN_FALSE;
}

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_stream_chunk, 0, 1, _IS_BOOL, 0)
    ZEND_ARG_TYPE_INFO(0, chunk, IS_STRING, 0)
ZEND_END_ARG_INFO()

static PHP_FUNCTION(runtime_stream_chunk) {
    char *chunk = NULL;
    size_t chunk_len = 0;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_STRING(chunk, chunk_len)
    ZEND_PARSE_PARAMETERS_END();

    WorkerTls *w = t_worker;
    if (!w || !w->callbacks || !w->callbacks->send_chunk || !w->stream_active) {
        RETURN_FALSE;
    }
    if (chunk_len == 0) {
        RETURN_TRUE;
    }

    int ok = w->callbacks->send_chunk(w->rust_ctx, (const uint8_t *)chunk, chunk_len);
    RETURN_BOOL(ok != 0);
}

/* -------- PHP Extension: Fiber Event Loop & Tokio Async I/O -------- */

static void build_c_request_array(zval *req_arr, const RuntimeCRequest *creq) {
    array_init_size(req_arr, 7);
    HashTable *req_ht = Z_ARRVAL_P(req_arr);

    ht_set_interned_str(req_ht, g_k_method, creq->method, creq->method_len);
    ht_set_interned_str(req_ht, g_k_uri, creq->uri, creq->uri_len);
    ht_set_interned_str(req_ht, g_k_path, creq->path, creq->path_len);
    ht_set_interned_str(req_ht, g_k_query, creq->query, creq->query_len);
    ht_set_interned_str(req_ht, g_k_body, creq->body, creq->body_len);
    ht_set_interned_str(req_ht, g_k_remote_addr, creq->remote_addr, creq->remote_addr_len);

    zval hdr_arr;
    kv_to_zval_array(&hdr_arr, creq->headers, creq->headers_len, 2);
    zend_hash_add_new(req_ht, g_k_headers, &hdr_arr);
}

/* Insert a zval into a PHP array supporting flat ("avatar") and bracket notation
 * ("photos[]", "items[0][name]", "user[avatar]"). Consumes ownership of leaf_val. */
static void insert_nested_zval(HashTable *root, const char *name, size_t name_len, zval *leaf_val) {
    if (!root || !name || name_len == 0) {
        zval_ptr_dtor(leaf_val);
        return;
    }

    const char *first_bracket = (const char *)memchr(name, '[', name_len);
    if (!first_bracket) {
        zend_symtable_str_update(root, name, name_len, leaf_val);
        return;
    }

    size_t top_len = (size_t)(first_bracket - name);
    if (top_len == 0) {
        zend_symtable_str_update(root, name, name_len, leaf_val);
        return;
    }

    zval *cur_zv = zend_symtable_str_find(root, name, top_len);
    if (!cur_zv || Z_TYPE_P(cur_zv) != IS_ARRAY) {
        zval new_arr;
        array_init(&new_arr);
        cur_zv = zend_symtable_str_update(root, name, top_len, &new_arr);
    }
    HashTable *cur = Z_ARRVAL_P(cur_zv);

    const char *p = first_bracket;
    const char *end = name + name_len;
    int depth = 0;

    while (p < end && *p == '[' && depth < 16) {
        depth++;
        const char *seg_start = p + 1;
        const char *seg_end = (const char *)memchr(seg_start, ']', (size_t)(end - seg_start));
        if (!seg_end) {
            break;
        }
        size_t seg_len = (size_t)(seg_end - seg_start);
        const char *next = seg_end + 1;
        bool is_last = (next >= end || *next != '[' || depth >= 16);

        if (is_last) {
            if (seg_len == 0) {
                zend_hash_next_index_insert(cur, leaf_val);
            } else {
                zend_symtable_str_update(cur, seg_start, seg_len, leaf_val);
            }
            return;
        }

        if (seg_len == 0) {
            zval sub;
            array_init(&sub);
            cur_zv = zend_hash_next_index_insert(cur, &sub);
        } else {
            cur_zv = zend_symtable_str_find(cur, seg_start, seg_len);
            if (!cur_zv || Z_TYPE_P(cur_zv) != IS_ARRAY) {
                zval sub;
                array_init(&sub);
                cur_zv = zend_symtable_str_update(cur, seg_start, seg_len, &sub);
            }
        }
        if (!cur_zv || Z_TYPE_P(cur_zv) != IS_ARRAY) {
            zval_ptr_dtor(leaf_val);
            return;
        }
        cur = Z_ARRVAL_P(cur_zv);
        p = next;
    }

    zval_ptr_dtor(leaf_val);
}

static void kv_to_nested_zval_array(zval *dest, const RuntimeHeader *items, size_t len) {
    if (!items || len == 0) {
        ZVAL_EMPTY_ARRAY(dest);
        return;
    }
    bool any_bracket = false;
    for (size_t i = 0; i < len; i++) {
        if (items[i].name && memchr(items[i].name, '[', items[i].name_len) != NULL) {
            any_bracket = true;
            break;
        }
    }
    if (!any_bracket) {
        kv_to_zval_array(dest, items, len, 0);
        return;
    }
    array_init_size(dest, (uint32_t)len);
    HashTable *ht = Z_ARRVAL_P(dest);
    for (size_t i = 0; i < len; i++) {
        zval zv;
        zval_set_str_fast(&zv, items[i].value, items[i].value_len);
        insert_nested_zval(ht, items[i].name, items[i].name_len, &zv);
    }
}

static int hydrate_laravel_request_obj(WorkerTls *w, const RuntimeCRequest *creq, zval *req_obj) {
    if (!w->laravel_req_ce) {
        zend_string *class_name = zend_string_init(
            "Illuminate\\Http\\Request",
            sizeof("Illuminate\\Http\\Request") - 1,
            0
        );
        w->laravel_req_ce = zend_lookup_class(class_name);
        zend_string_release(class_name);
        if (!w->laravel_req_ce || !w->laravel_req_ce->constructor) {
            zend_throw_error(NULL, "Illuminate\\Http\\Request class is not loaded");
            return 0;
        }
    }

    zval ctor_args[7];

    /* 0: Query parameters (fast flat path, or nested bracket expansion) */
    kv_to_nested_zval_array(&ctor_args[0], creq->query_params, creq->query_params_len);

    /* 1: POST / request parameters (urlencoded or multipart, with nested bracket expansion) */
    kv_to_nested_zval_array(&ctor_args[1], creq->post_params, creq->post_params_len);

    /* 2: Attributes */
    ZVAL_EMPTY_ARRAY(&ctor_args[2]);

    /* 3: Cookies */
    kv_to_zval_array(&ctor_args[3], creq->cookies, creq->cookies_len, 0);

    /* 4: Uploaded files ($_FILES shape -> Symfony FileBag converts to UploadedFile) */
    if (creq->uploaded_files && creq->uploaded_files_len > 0) {
        if (!SG(rfc1867_uploaded_files)) {
            ALLOC_HASHTABLE(SG(rfc1867_uploaded_files));
            zend_hash_init(SG(rfc1867_uploaded_files), 8, NULL, NULL, 0);
        }
        array_init_size(&ctor_args[4], (uint32_t)creq->uploaded_files_len);
        HashTable *files_ht = Z_ARRVAL(ctor_args[4]);
        for (size_t i = 0; i < creq->uploaded_files_len; i++) {
            const RuntimeUploadedFile *f = &creq->uploaded_files[i];
            if (f->tmp_path && f->tmp_path_len > 0) {
                zend_hash_str_add_empty_element(
                    SG(rfc1867_uploaded_files),
                    f->tmp_path,
                    f->tmp_path_len
                );
            }
            zval entry;
            array_init_size(&entry, 5);
            add_assoc_stringl_ex(&entry, "name", 4, (char *)(f->filename ? f->filename : ""), f->filename_len);
            add_assoc_stringl_ex(&entry, "type", 4, (char *)(f->mime_type ? f->mime_type : ""), f->mime_type_len);
            add_assoc_stringl_ex(&entry, "tmp_name", 8, (char *)(f->tmp_path ? f->tmp_path : ""), f->tmp_path_len);
            add_assoc_long_ex(&entry, "error", 5, (zend_long)f->error);
            add_assoc_long_ex(&entry, "size", 4, (zend_long)f->size);
            insert_nested_zval(files_ht, f->field_name, f->field_name_len, &entry);
        }
    } else {
        ZVAL_EMPTY_ARRAY(&ctor_args[4]);
    }

    /* 5: Server vars */
    kv_to_zval_array(&ctor_args[5], creq->server_vars, creq->server_vars_len, 1);

    /* 6: Raw content (JSON / XML / webhook payloads; omit for multipart to save copy) */
    if (creq->uploaded_files_len == 0 && creq->body && creq->body_len > 0) {
        ZVAL_STRINGL(&ctor_args[6], creq->body, creq->body_len);
    } else {
        ZVAL_NULL(&ctor_args[6]);
    }

    object_init_ex(req_obj, w->laravel_req_ce);
    zend_call_known_instance_method(
        w->laravel_req_ce->constructor,
        Z_OBJ_P(req_obj),
        NULL,
        7,
        ctor_args
    );

    for (int i = 0; i < 7; i++) {
        zval_ptr_dtor(&ctor_args[i]);
    }
    return EG(exception) == NULL;
}

static void poll_event_impl(INTERNAL_FUNCTION_PARAMETERS, int hydrate_laravel) {
    zend_long active_fibers = 0;
    zend_long max_fibers = 64;

    ZEND_PARSE_PARAMETERS_START(0, 2)
        Z_PARAM_OPTIONAL
        Z_PARAM_LONG(active_fibers)
        Z_PARAM_LONG(max_fibers)
    ZEND_PARSE_PARAMETERS_END();

    WorkerTls *w = t_worker;
    if (!w || !w->callbacks || !w->callbacks->poll_event) {
        RETURN_NULL();
    }
    if (active_fibers < 0) active_fibers = 0;
    if (max_fibers < 1) max_fibers = 1;

    for (;;) {
        RuntimeEvent ev;
        RuntimeCRequest creq;
        memset(&ev, 0, sizeof(ev));
        memset(&creq, 0, sizeof(creq));

        int kind = w->callbacks->poll_event(
            w->rust_ctx,
            (uint32_t)active_fibers,
            (uint32_t)max_fibers,
            hydrate_laravel,
            &ev,
            &creq
        );

        if (kind == RUNTIME_EVENT_SHUTDOWN) {
            w->shutting_down = 1;
            RETURN_NULL();
        }

        if (kind == RUNTIME_EVENT_REQUEST) {
            zval req_val;
            ZVAL_UNDEF(&req_val);
            if (hydrate_laravel) {
                if (!hydrate_laravel_request_obj(w, &creq, &req_val)) {
                    zval_ptr_dtor(&req_val);
                    if (w->callbacks->log_message) {
                        w->callbacks->log_message(
                            w->rust_ctx,
                            "Laravel async request hydration failed; returning 500",
                            53
                        );
                    }
                    if (EG(exception)) {
                        zend_clear_exception();
                    }
                    if (w->callbacks->finish_request) {
                        RuntimeHeader hdr = {
                            .name = "content-type",
                            .name_len = 12,
                            .value = "text/plain; charset=utf-8",
                            .value_len = 25,
                        };
                        w->callbacks->finish_request(
                            w->rust_ctx,
                            ev.id,
                            500,
                            &hdr,
                            1,
                            (const uint8_t *)"Internal Server Error",
                            21,
                            zend_memory_usage(false)
                        );
                    }
                    continue;
                }
            } else {
                build_c_request_array(&req_val, &creq);
            }

            array_init_size(return_value, 3);
            HashTable *ret_ht = Z_ARRVAL_P(return_value);
            zval z_type, z_req_id;
            ZVAL_INTERNED_STR(&z_type, g_k_request);
            ZVAL_LONG(&z_req_id, (zend_long)ev.id);
            zend_hash_add_new(ret_ht, g_k_type, &z_type);
            zend_hash_add_new(ret_ht, g_k_req_id, &z_req_id);
            zend_hash_add_new(ret_ht, g_k_request, &req_val);
            return;
        }

        if (kind == RUNTIME_EVENT_IO_DONE) {
            array_init_size(return_value, 7);
            HashTable *ret_ht = Z_ARRVAL_P(return_value);
            zval z_type, z_op_id, z_ok;
            ZVAL_INTERNED_STR(&z_type, g_k_io);
            ZVAL_LONG(&z_op_id, (zend_long)ev.id);
            ZVAL_BOOL(&z_ok, ev.io_ok != 0);
            zend_hash_add_new(ret_ht, g_k_type, &z_type);
            zend_hash_add_new(ret_ht, g_k_op_id, &z_op_id);
            zend_hash_add_new(ret_ht, g_k_ok, &z_ok);
            if (ev.io_ok) {
                if (ev.io_kind == RUNTIME_IO_KIND_HTTP) {
                    zval z_status, hdr_arr, z_body;
                    ZVAL_LONG(&z_status, (zend_long)ev.http_status);
                    zend_hash_add_new(ret_ht, g_k_status, &z_status);
                    kv_to_zval_array(&hdr_arr, ev.http_headers, ev.http_headers_len, 2);
                    zend_hash_add_new(ret_ht, g_k_headers, &hdr_arr);
                    if (ev.io_body && ev.io_body_len > 0) {
                        ZVAL_STRINGL(&z_body, (const char *)ev.io_body, ev.io_body_len);
                    } else {
                        ZVAL_EMPTY_STRING(&z_body);
                    }
                    zend_hash_add_new(ret_ht, g_k_body, &z_body);
                }
            } else {
                zval z_err;
                ZVAL_STRINGL(
                    &z_err,
                    ev.io_error ? ev.io_error : "Async I/O error",
                    ev.io_error ? ev.io_error_len : 15
                );
                zend_hash_add_new(ret_ht, g_k_error, &z_err);
            }
            return;
        }

        RETURN_NULL();
    }
}

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_poll_event, 0, 0, IS_ARRAY, 1)
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, active_fibers, IS_LONG, 0, "0")
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, max_fibers, IS_LONG, 0, "64")
ZEND_END_ARG_INFO()

static PHP_FUNCTION(runtime_poll_event) {
    poll_event_impl(INTERNAL_FUNCTION_PARAM_PASSTHRU, 0);
}

static PHP_FUNCTION(runtime_poll_laravel_event) {
    poll_event_impl(INTERNAL_FUNCTION_PARAM_PASSTHRU, 1);
}

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_finish_request, 0, 1, _IS_BOOL, 0)
    ZEND_ARG_TYPE_INFO(0, req_id, IS_LONG, 0)
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, status, IS_LONG, 0, "200")
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, headers, IS_ARRAY, 0, "[]")
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, body, IS_STRING, 0, "\"\"")
ZEND_END_ARG_INFO()

static PHP_FUNCTION(runtime_finish_request) {
    zend_long req_id = 0;
    zend_long status = 200;
    HashTable *hdr_ht = NULL;
    char *body = "";
    size_t body_len = 0;

    ZEND_PARSE_PARAMETERS_START(1, 4)
        Z_PARAM_LONG(req_id)
        Z_PARAM_OPTIONAL
        Z_PARAM_LONG(status)
        Z_PARAM_ARRAY_HT(hdr_ht)
        Z_PARAM_STRING(body, body_len)
    ZEND_PARSE_PARAMETERS_END();

    WorkerTls *w = t_worker;
    if (!w || !w->callbacks || !w->callbacks->finish_request) {
        RETURN_FALSE;
    }
    if (status < 100 || status > 599) status = 200;

    RuntimeHeader stack_headers[32];
    RuntimeHeader *headers = stack_headers;
    size_t headers_cap = 32;
    size_t headers_len = 0;
    zend_string *tmp_vals[64];
    size_t tmp_vals_len = 0;

    if (hdr_ht) {
        zend_string *key;
        zval *val;
        ZEND_HASH_FOREACH_STR_KEY_VAL(hdr_ht, key, val) {
            if (!key) continue;
            if (Z_TYPE_P(val) == IS_ARRAY) {
                zval *item;
                ZEND_HASH_FOREACH_VAL(Z_ARRVAL_P(val), item) {
                    if (headers_len >= headers_cap) {
                        size_t next_cap = headers_cap * 2;
                        RuntimeHeader *grown = (RuntimeHeader *)malloc(next_cap * sizeof(RuntimeHeader));
                        if (!grown) break;
                        memcpy(grown, headers, headers_len * sizeof(RuntimeHeader));
                        if (headers != stack_headers) free(headers);
                        headers = grown;
                        headers_cap = next_cap;
                    }
                    if (Z_TYPE_P(item) == IS_STRING) {
                        headers[headers_len].name = ZSTR_VAL(key);
                        headers[headers_len].name_len = ZSTR_LEN(key);
                        headers[headers_len].value = Z_STRVAL_P(item);
                        headers[headers_len].value_len = Z_STRLEN_P(item);
                        headers_len++;
                    } else if (tmp_vals_len < 64) {
                        zend_string *s = zval_get_string(item);
                        tmp_vals[tmp_vals_len++] = s;
                        headers[headers_len].name = ZSTR_VAL(key);
                        headers[headers_len].name_len = ZSTR_LEN(key);
                        headers[headers_len].value = ZSTR_VAL(s);
                        headers[headers_len].value_len = ZSTR_LEN(s);
                        headers_len++;
                    }
                } ZEND_HASH_FOREACH_END();
            } else {
                if (headers_len >= headers_cap) {
                    size_t next_cap = headers_cap * 2;
                    RuntimeHeader *grown = (RuntimeHeader *)malloc(next_cap * sizeof(RuntimeHeader));
                    if (!grown) break;
                    memcpy(grown, headers, headers_len * sizeof(RuntimeHeader));
                    if (headers != stack_headers) free(headers);
                    headers = grown;
                    headers_cap = next_cap;
                }
                if (Z_TYPE_P(val) == IS_STRING) {
                    headers[headers_len].name = ZSTR_VAL(key);
                    headers[headers_len].name_len = ZSTR_LEN(key);
                    headers[headers_len].value = Z_STRVAL_P(val);
                    headers[headers_len].value_len = Z_STRLEN_P(val);
                    headers_len++;
                } else if (tmp_vals_len < 64) {
                    zend_string *s = zval_get_string(val);
                    tmp_vals[tmp_vals_len++] = s;
                    headers[headers_len].name = ZSTR_VAL(key);
                    headers[headers_len].name_len = ZSTR_LEN(key);
                    headers[headers_len].value = ZSTR_VAL(s);
                    headers[headers_len].value_len = ZSTR_LEN(s);
                    headers_len++;
                }
            }
        } ZEND_HASH_FOREACH_END();
    }

    size_t mem_bytes = zend_memory_usage(false);
    int flags = w->callbacks->finish_request(
        w->rust_ctx,
        (uint64_t)req_id,
        (uint16_t)status,
        headers,
        headers_len,
        (const uint8_t *)body,
        body_len,
        mem_bytes
    );

    for (size_t i = 0; i < tmp_vals_len; i++) {
        zend_string_release(tmp_vals[i]);
    }
    if (headers != stack_headers) {
        free(headers);
    }

    if (flags & RUNTIME_AFTER_GC) {
        zend_gc_collect_cycles();
        zend_mm_gc(zend_mm_get_heap());
    }
    if (flags & RUNTIME_AFTER_RECYCLE) {
        w->should_recycle = 1;
        RETURN_FALSE;
    }
    RETURN_TRUE;
}

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_submit_sleep, 0, 1, IS_LONG, 0)
    ZEND_ARG_TYPE_INFO(0, delay_ms, IS_LONG, 0)
ZEND_END_ARG_INFO()

static PHP_FUNCTION(runtime_submit_sleep) {
    zend_long delay_ms = 0;
    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_LONG(delay_ms)
    ZEND_PARSE_PARAMETERS_END();

    WorkerTls *w = t_worker;
    if (!w || !w->callbacks || !w->callbacks->submit_sleep) {
        RETURN_LONG(0);
    }
    if (delay_ms < 0) delay_ms = 0;
    uint64_t op_id = w->callbacks->submit_sleep(w->rust_ctx, (uint64_t)delay_ms);
    RETURN_LONG((zend_long)op_id);
}

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_submit_http, 0, 2, IS_LONG, 0)
    ZEND_ARG_TYPE_INFO(0, method, IS_STRING, 0)
    ZEND_ARG_TYPE_INFO(0, url, IS_STRING, 0)
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, headers, IS_ARRAY, 0, "[]")
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, body, IS_STRING, 0, "\"\"")
ZEND_END_ARG_INFO()

static PHP_FUNCTION(runtime_submit_http) {
    char *method = NULL;
    size_t method_len = 0;
    char *url = NULL;
    size_t url_len = 0;
    HashTable *hdr_ht = NULL;
    char *body = "";
    size_t body_len = 0;

    ZEND_PARSE_PARAMETERS_START(2, 4)
        Z_PARAM_STRING(method, method_len)
        Z_PARAM_STRING(url, url_len)
        Z_PARAM_OPTIONAL
        Z_PARAM_ARRAY_HT(hdr_ht)
        Z_PARAM_STRING(body, body_len)
    ZEND_PARSE_PARAMETERS_END();

    WorkerTls *w = t_worker;
    if (!w || !w->callbacks || !w->callbacks->submit_http) {
        RETURN_LONG(0);
    }

    RuntimeHeader stack_headers[32];
    RuntimeHeader *headers = stack_headers;
    size_t headers_cap = 32;
    size_t headers_len = 0;
    zend_string *tmp_vals[64];
    size_t tmp_vals_len = 0;

    if (hdr_ht) {
        zend_string *key;
        zval *val;
        ZEND_HASH_FOREACH_STR_KEY_VAL(hdr_ht, key, val) {
            if (!key) continue;
            if (Z_TYPE_P(val) == IS_ARRAY) {
                zval *item;
                ZEND_HASH_FOREACH_VAL(Z_ARRVAL_P(val), item) {
                    if (headers_len >= headers_cap) {
                        size_t next_cap = headers_cap * 2;
                        RuntimeHeader *grown = (RuntimeHeader *)malloc(next_cap * sizeof(RuntimeHeader));
                        if (!grown) break;
                        memcpy(grown, headers, headers_len * sizeof(RuntimeHeader));
                        if (headers != stack_headers) free(headers);
                        headers = grown;
                        headers_cap = next_cap;
                    }
                    if (Z_TYPE_P(item) == IS_STRING) {
                        headers[headers_len].name = ZSTR_VAL(key);
                        headers[headers_len].name_len = ZSTR_LEN(key);
                        headers[headers_len].value = Z_STRVAL_P(item);
                        headers[headers_len].value_len = Z_STRLEN_P(item);
                        headers_len++;
                    } else if (tmp_vals_len < 64) {
                        zend_string *s = zval_get_string(item);
                        tmp_vals[tmp_vals_len++] = s;
                        headers[headers_len].name = ZSTR_VAL(key);
                        headers[headers_len].name_len = ZSTR_LEN(key);
                        headers[headers_len].value = ZSTR_VAL(s);
                        headers[headers_len].value_len = ZSTR_LEN(s);
                        headers_len++;
                    }
                } ZEND_HASH_FOREACH_END();
            } else {
                if (headers_len >= headers_cap) {
                    size_t next_cap = headers_cap * 2;
                    RuntimeHeader *grown = (RuntimeHeader *)malloc(next_cap * sizeof(RuntimeHeader));
                    if (!grown) break;
                    memcpy(grown, headers, headers_len * sizeof(RuntimeHeader));
                    if (headers != stack_headers) free(headers);
                    headers = grown;
                    headers_cap = next_cap;
                }
                if (Z_TYPE_P(val) == IS_STRING) {
                    headers[headers_len].name = ZSTR_VAL(key);
                    headers[headers_len].name_len = ZSTR_LEN(key);
                    headers[headers_len].value = Z_STRVAL_P(val);
                    headers[headers_len].value_len = Z_STRLEN_P(val);
                    headers_len++;
                } else if (tmp_vals_len < 64) {
                    zend_string *s = zval_get_string(val);
                    tmp_vals[tmp_vals_len++] = s;
                    headers[headers_len].name = ZSTR_VAL(key);
                    headers[headers_len].name_len = ZSTR_LEN(key);
                    headers[headers_len].value = ZSTR_VAL(s);
                    headers[headers_len].value_len = ZSTR_LEN(s);
                    headers_len++;
                }
            }
        } ZEND_HASH_FOREACH_END();
    }

    uint64_t op_id = w->callbacks->submit_http(
        w->rust_ctx,
        method,
        method_len,
        url,
        url_len,
        headers,
        headers_len,
        (const uint8_t *)body,
        body_len
    );

    for (size_t i = 0; i < tmp_vals_len; i++) {
        zend_string_release(tmp_vals[i]);
    }
    if (headers != stack_headers) {
        free(headers);
    }

    RETURN_LONG((zend_long)op_id);
}

static const zend_function_entry runtime_functions[] = {
    PHP_NAMED_FE(oxide_handle_request, PHP_FN(runtime_handle_request), arginfo_runtime_handle_request)
    PHP_NAMED_FE(oxide_handle_laravel_request, PHP_FN(runtime_handle_laravel_request), arginfo_runtime_handle_laravel_request)
    PHP_NAMED_FE(oxide_stream_start, PHP_FN(runtime_stream_start), arginfo_runtime_stream_start)
    PHP_NAMED_FE(oxide_stream_chunk, PHP_FN(runtime_stream_chunk), arginfo_runtime_stream_chunk)
    PHP_NAMED_FE(oxide_poll_event, PHP_FN(runtime_poll_event), arginfo_runtime_poll_event)
    PHP_NAMED_FE(oxide_poll_laravel_event, PHP_FN(runtime_poll_laravel_event), arginfo_runtime_poll_event)
    PHP_NAMED_FE(oxide_finish_request, PHP_FN(runtime_finish_request), arginfo_runtime_finish_request)
    PHP_NAMED_FE(oxide_submit_sleep, PHP_FN(runtime_submit_sleep), arginfo_runtime_submit_sleep)
    PHP_NAMED_FE(oxide_submit_http, PHP_FN(runtime_submit_http), arginfo_runtime_submit_http)
    PHP_FE_END
};

static zend_module_entry runtime_ext_module_entry = {
    STANDARD_MODULE_HEADER,
    "oxide",
    runtime_functions,
    PHP_MINIT(runtime),
    NULL,
    NULL,
    NULL,
    NULL,
    "0.1.0",
    STANDARD_MODULE_PROPERTIES
};

/* ---------------- SAPI Callbacks ---------------- */

static int runtime_sapi_startup(sapi_module_struct *sapi_module) {
#if PHP_VERSION_ID >= 80200
    return php_module_startup(sapi_module, &runtime_ext_module_entry);
#else
    return php_module_startup(sapi_module, &runtime_ext_module_entry, 1);
#endif
}

static int runtime_sapi_activate(void) {
    return SUCCESS;
}

static int runtime_sapi_deactivate(void) {
    return SUCCESS;
}

static size_t runtime_sapi_ub_write(const char *str, size_t str_length) {
    WorkerTls *w = t_worker;
    if (w && w->stream_active && w->callbacks && w->callbacks->send_chunk) {
        if (str_length > 0) {
            if (!w->callbacks->send_chunk(w->rust_ctx, (const uint8_t *)str, str_length)) {
                return 0;
            }
        }
        return str_length;
    }
    if (w && w->capture_output) {
        worker_out_append(w, str, str_length);
    }
    return str_length;
}

static void runtime_sapi_flush(void *server_context) {
}

static int runtime_sapi_send_headers(sapi_headers_struct *sapi_headers) {
    return SAPI_HEADER_SENT_SUCCESSFULLY;
}

static void runtime_sapi_send_header(sapi_header_struct *sapi_header, void *server_context) {
}

static size_t runtime_sapi_read_post(char *buffer, size_t count_bytes) {
    return 0;
}

static char *runtime_sapi_read_cookies(void) {
    return NULL;
}

static void runtime_sapi_register_server_variables(zval *track_vars_array) {
    php_import_environment_variables(track_vars_array);
    php_register_variable("SERVER_SOFTWARE", "oxidephp/0.1", track_vars_array);
    php_register_variable("GATEWAY_INTERFACE", "CGI/1.1", track_vars_array);
}

static void runtime_sapi_log_message(const char *message, int syslog_type_int) {
    WorkerTls *w = t_worker;
    if (w && w->in_request && message && strstr(message, "Maximum execution time of ") != NULL) {
        w->timed_out = 1;
    }
    if (w && w->callbacks && w->callbacks->log_message && message) {
        w->callbacks->log_message(w->rust_ctx, message, strlen(message));
    } else if (message) {
        fprintf(stderr, "[php] %s\n", message);
    }
}

static sapi_module_struct runtime_sapi_module = {
    .name = "oxide",
    .pretty_name = "OxidePHP",
    .startup = runtime_sapi_startup,
    .shutdown = php_module_shutdown_wrapper,
    .activate = runtime_sapi_activate,
    .deactivate = runtime_sapi_deactivate,
    .ub_write = runtime_sapi_ub_write,
    .flush = runtime_sapi_flush,
    .sapi_error = php_error,
    .send_headers = runtime_sapi_send_headers,
    .send_header = runtime_sapi_send_header,
    .read_post = runtime_sapi_read_post,
    .read_cookies = runtime_sapi_read_cookies,
    .register_server_variables = runtime_sapi_register_server_variables,
    .log_message = runtime_sapi_log_message,
    .treat_data = php_default_treat_data,
    .input_filter = php_default_input_filter,
};

/* ---------------- Public C API ---------------- */

static char *g_ini_entries = NULL;

const char *runtime_php_version(void) {
    return PHP_VERSION;
}

int runtime_php_init(int expected_threads, const char *ini_entries) {
#if defined(SIGPIPE) && defined(SIG_IGN)
    signal(SIGPIPE, SIG_IGN);
#endif

#ifdef ZTS
    if (expected_threads < 1) {
        expected_threads = 1;
    }
#if PHP_VERSION_ID >= 80300
    php_tsrm_startup_ex(expected_threads + 2);
#else
    php_tsrm_startup();
#endif
#endif

    zend_signal_startup();

    sapi_startup(&runtime_sapi_module);

    if (ini_entries && ini_entries[0] != '\0') {
        size_t len = strlen(ini_entries);
        g_ini_entries = (char *)calloc(1, len + 2);
        if (g_ini_entries) {
            memcpy(g_ini_entries, ini_entries, len);
            runtime_sapi_module.ini_entries = g_ini_entries;
        }
    } else {
        runtime_sapi_module.ini_entries =
            "html_errors=0\n"
            "implicit_flush=0\n"
            "max_execution_time=0\n"
            "display_errors=0\n"
            "log_errors=1\n\0";
    }

    if (runtime_sapi_module.startup(&runtime_sapi_module) == FAILURE) {
        return -1;
    }

#ifndef _WIN32
    /* Install no-op SIGUSR2 handler without SA_RESTART so watchdog interrupts sleep/usleep */
    {
        struct sigaction sa;
        memset(&sa, 0, sizeof(sa));
        sa.sa_handler = watchdog_sigusr2_handler;
        sigemptyset(&sa.sa_mask);
        sa.sa_flags = 0;
        sigaction(SIGUSR2, &sa, NULL);
    }
#endif

    pthread_mutex_lock(&g_watchdog_mu);
    memset(g_watchdog_slots, 0, sizeof(g_watchdog_slots));
    atomic_store_explicit(&g_watchdog_now_ms, monotonic_ms(), memory_order_release);
    atomic_store_explicit(&g_watchdog_stop, 0, memory_order_release);
    if (!g_watchdog_started && pthread_create(&g_watchdog_tid, NULL, watchdog_thread_main, NULL) == 0) {
        g_watchdog_started = 1;
    }
    pthread_mutex_unlock(&g_watchdog_mu);

    return 0;
}

void runtime_php_shutdown(void) {
    if (g_watchdog_started) {
        atomic_store_explicit(&g_watchdog_stop, 1, memory_order_release);
        pthread_join(g_watchdog_tid, NULL);
        g_watchdog_started = 0;
    }
    php_module_shutdown();
    sapi_shutdown();
#ifdef ZTS
    tsrm_shutdown();
#endif
    if (g_ini_entries) {
        free(g_ini_entries);
        g_ini_entries = NULL;
    }
}

int runtime_php_run_worker(
    const char *script_path,
    void *rust_ctx,
    const RuntimeRustCallbacks *callbacks,
    const RuntimeWorkerOptions *options
) {
#ifndef _WIN32
    /* Route SIGTERM/SIGINT to Tokio threads; keep POSIX timer signals unblocked */
    {
        sigset_t mask;
        sigemptyset(&mask);
        sigaddset(&mask, SIGTERM);
        sigaddset(&mask, SIGINT);
        pthread_sigmask(SIG_BLOCK, &mask, NULL);
    }
#endif

#ifdef ZTS
    (void)ts_resource(0);
#endif

#ifdef ZEND_SIGNALS
    /* Prevent php_request_startup() / zend_signal_activate() from installing
     * zend_signal_handler_defer over Tokio's SIGTERM/SIGINT handlers. */
    SIGG(reset) = false;
    SIGG(check) = false;
#endif

    WorkerTls tls;
    memset(&tls, 0, sizeof(tls));
    tls.rust_ctx = rust_ctx;
    tls.callbacks = callbacks;
    if (options) {
        tls.request_timeout_secs = options->request_timeout_secs;
        tls.expose_errors = options->expose_errors;
    }
    tls.watchdog_slot = watchdog_register_worker(&tls.timed_out);
    t_worker = &tls;

    int exit_code = 0;

    while (!tls.shutting_down) {
        tls.should_recycle = 0;
        tls.laravel_req_ce = NULL;

        SG(request_info).request_method = "GET";
        SG(request_info).request_uri = "/";
        SG(request_info).query_string = "";
        SG(request_info).path_translated = (char *)script_path;
        SG(options) |= SAPI_OPTION_NO_CHDIR;

        if (php_request_startup() == FAILURE) {
            SG(request_info).path_translated = NULL;
            exit_code = -1;
            break;
        }

        if (tls.request_timeout_secs > 0) {
            EG(timeout_seconds) = (zend_long)tls.request_timeout_secs;
        }

        zend_file_handle file_handle;
        zend_stream_init_filename(&file_handle, script_path);
        file_handle.primary_script = 1;

        zend_first_try {
            php_execute_script(&file_handle);
        } zend_catch {
            /* Worker script bailed out; recycle cleanly if not shutting down */
        } zend_end_try();

        zend_destroy_file_handle(&file_handle);
        SG(request_info).path_translated = NULL;
        php_request_shutdown(NULL);

        if (!tls.should_recycle) {
            break;
        }
    }

    watchdog_unregister_worker(tls.watchdog_slot);
    if (tls.out_buf) {
        free(tls.out_buf);
    }
    t_worker = NULL;

#ifdef ZTS
    ts_free_thread();
#endif

    return exit_code;
}
