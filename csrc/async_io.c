#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "async_io.h"

#include <arpa/inet.h>
#include <curl/curl.h>
#include <ctype.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#define MAX_RESP_DEPTH         32
#define MAX_CONNS_PER_URL      32
#define MAX_POOLED_URLS        32
#define REDIS_IDLE_TTL_MS      60000ULL
#define REDIS_IO_TIMEOUT_SECS  10
#define REDIS_WORKERS          8

static uint64_t monotonic_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)(ts.tv_nsec / 1000000ULL);
}

void oxide_io_completion_free(OxideIoCompletion *c) {
    if (!c) return;
    free(c->http_headers);
    free(c->hdr_arena);
    free(c->body);
    free(c->error);
    free(c);
}

static OxideIoCompletion *comp_new(uint64_t op_id, int kind) {
    OxideIoCompletion *c = (OxideIoCompletion *)calloc(1, sizeof(OxideIoCompletion));
    if (!c) return NULL;
    c->op_id = op_id;
    c->io_kind = kind;
    return c;
}

static void comp_set_error(OxideIoCompletion *c, const char *msg) {
    if (!c) return;
    free(c->error);
    size_t n = msg ? strlen(msg) : 0;
    c->error = (char *)malloc(n + 1);
    if (c->error) {
        if (n) memcpy(c->error, msg, n);
        c->error[n] = '\0';
        c->error_len = n;
    } else {
        c->error_len = 0;
    }
    c->io_ok = 0;
}

/* ==================== Min-Heap Sleep Timers ==================== */

typedef struct {
    uint64_t deadline_ms;
    uint64_t op_id;
    void *worker_ctx;
    oxide_io_deliver_fn deliver;
} SleepTask;

/* ==================== Async HTTP Task (curl_multi) ==================== */

typedef struct HttpTask {
    struct HttpTask *next;
    uint64_t op_id;
    void *worker_ctx;
    oxide_io_deliver_fn deliver;

    char *method;
    char *url;
    struct curl_slist *req_headers;
    uint8_t *req_body;
    size_t req_body_len;

    CURL *easy;
    OxideIoCompletion *comp;
    int body_overflow;
} HttpTask;

typedef struct {
    int fd;
    int events;
} CurlSockEntry;

/* ==================== Async Redis Task & Pooled RESP2 Client ==================== */

typedef struct RedisTask {
    struct RedisTask *next;
    uint64_t op_id;
    void *worker_ctx;
    oxide_io_deliver_fn deliver;
    char *url;
    uint8_t *encoded_cmd;
    size_t encoded_len;
} RedisTask;

typedef struct {
    char host[256];
    uint16_t port;
    char username[128];
    int has_username;
    char password[256];
    int has_password;
    uint32_t db;
} RedisEndpoint;

typedef struct {
    int fd;
    uint64_t last_used_ms;
} RedisPooledConn;

typedef struct {
    char url[512];
    RedisEndpoint ep;
    pthread_mutex_t mu;
    RedisPooledConn idle[MAX_CONNS_PER_URL];
    int idle_count;
} RedisUrlPool;

/* ==================== Engine Struct ==================== */

struct OxideAsyncIoEngine {
    _Atomic int stopping;

    /* Epoll thread for sleep timers + libcurl multi */
    int epfd;
    int wake_efd;
    pthread_t io_thread;
    int io_thread_started;
    CURLM *curlm;
    uint64_t curl_deadline_ms;
    HttpTask *active_http_head;

    pthread_mutex_t inbox_mu;
    SleepTask *sleep_inbox;
    size_t sleep_inbox_len;
    size_t sleep_inbox_cap;

    HttpTask *http_inbox_head;
    HttpTask *http_inbox_tail;

    /* Timer min-heap owned solely by io_thread */
    SleepTask *timers;
    size_t timers_len;
    size_t timers_cap;

    /* Redis worker pool & URL connection pools */
    pthread_mutex_t redis_q_mu;
    pthread_cond_t redis_q_cv;
    RedisTask *redis_head;
    RedisTask *redis_tail;
    pthread_t redis_threads[REDIS_WORKERS];
    int redis_threads_started;

    pthread_mutex_t redis_pools_mu;
    RedisUrlPool *redis_pools[MAX_POOLED_URLS];
    int redis_pool_count;
};

/* ==================== Sleep Heap Helpers ==================== */

static void http_task_free(HttpTask *t) {
    if (!t) return;
    free(t->method);
    free(t->url);
    if (t->req_headers) curl_slist_free_all(t->req_headers);
    free(t->req_body);
    free(t);
}

static void heap_push(OxideAsyncIoEngine *eng, SleepTask t) {
    if (eng->timers_len == eng->timers_cap) {
        size_t ncap = eng->timers_cap ? eng->timers_cap * 2 : 64;
        SleepTask *nt = (SleepTask *)realloc(eng->timers, ncap * sizeof(SleepTask));
        if (!nt) {
            /* Never silently drop a timer — deliver an immediate error so the Fiber never hangs */
            OxideIoCompletion *c = comp_new(t.op_id, RUNTIME_IO_KIND_SLEEP);
            if (c) {
                comp_set_error(c, "Out of memory scheduling sleep timer");
                t.deliver(t.worker_ctx, c);
            }
            return;
        }
        eng->timers = nt;
        eng->timers_cap = ncap;
    }
    size_t i = eng->timers_len++;
    eng->timers[i] = t;
    while (i > 0) {
        size_t p = (i - 1) / 2;
        if (eng->timers[p].deadline_ms <= eng->timers[i].deadline_ms) break;
        SleepTask tmp = eng->timers[p];
        eng->timers[p] = eng->timers[i];
        eng->timers[i] = tmp;
        i = p;
    }
}

static SleepTask heap_pop(OxideAsyncIoEngine *eng) {
    SleepTask top = eng->timers[0];
    eng->timers_len--;
    if (eng->timers_len > 0) {
        eng->timers[0] = eng->timers[eng->timers_len];
        size_t i = 0;
        for (;;) {
            size_t l = 2 * i + 1;
            size_t r = 2 * i + 2;
            size_t s = i;
            if (l < eng->timers_len && eng->timers[l].deadline_ms < eng->timers[s].deadline_ms) s = l;
            if (r < eng->timers_len && eng->timers[r].deadline_ms < eng->timers[s].deadline_ms) s = r;
            if (s == i) break;
            SleepTask tmp = eng->timers[i];
            eng->timers[i] = eng->timers[s];
            eng->timers[s] = tmp;
            i = s;
        }
    }
    return top;
}

/* ==================== libcurl Multi Integration ==================== */

static size_t curl_write_cb(char *ptr, size_t size, size_t nmemb, void *userdata) {
    HttpTask *t = (HttpTask *)userdata;
    size_t n = size * nmemb;
    if (n == 0) return 0;
    OxideIoCompletion *c = t->comp;
    if (n > OXIDE_MAX_ASYNC_HTTP_BYTES - c->body_len) {
        t->body_overflow = 1;
        return 0;
    }
    if (c->body_len + n > c->body_cap) {
        size_t ncap = c->body_cap ? c->body_cap * 2 : 4096;
        while (ncap < c->body_len + n) ncap *= 2;
        if (ncap > OXIDE_MAX_ASYNC_HTTP_BYTES) ncap = OXIDE_MAX_ASYNC_HTTP_BYTES;
        uint8_t *nb = (uint8_t *)realloc(c->body, ncap);
        if (!nb) return 0;
        c->body = nb;
        c->body_cap = ncap;
    }
    memcpy(c->body + c->body_len, ptr, n);
    c->body_len += n;
    return n;
}

static size_t curl_header_cb(char *buf, size_t size, size_t nitems, void *userdata) {
    HttpTask *t = (HttpTask *)userdata;
    size_t n = size * nitems;
    size_t len = n;
    while (len > 0 && (buf[len - 1] == '\r' || buf[len - 1] == '\n')) len--;
    if (len == 0) return n;

    OxideIoCompletion *c = t->comp;
    if (len >= 6 && strncasecmp(buf, "HTTP/", 5) == 0 && buf[5] >= '0' && buf[5] <= '9') {
        /* New status line (e.g. final response after interim 1xx): discard prior header block */
        c->http_headers_len = 0;
        c->hdr_arena_len = 0;
        return n;
    }

    const char *colon = (const char *)memchr(buf, ':', len);
    if (!colon) return n;

    size_t nlen = (size_t)(colon - buf);
    while (nlen > 0 && (buf[nlen - 1] == ' ' || buf[nlen - 1] == '\t')) nlen--;
    const char *val = colon + 1;
    size_t vlen = len - (size_t)(val - buf);
    while (vlen > 0 && (val[0] == ' ' || val[0] == '\t')) { val++; vlen--; }
    if (nlen == 0) return n;

    if (c->http_headers_len >= OXIDE_MAX_ASYNC_HTTP_HEADERS) return n;
    if (nlen > OXIDE_MAX_ASYNC_HTTP_HEADER_BYTES || vlen > OXIDE_MAX_ASYNC_HTTP_HEADER_BYTES) return n;
    size_t need = nlen + 1 + vlen + 1;
    if (need > OXIDE_MAX_ASYNC_HTTP_HEADER_BYTES ||
        c->hdr_arena_len > OXIDE_MAX_ASYNC_HTTP_HEADER_BYTES - need) {
        return n;
    }

    if (c->hdr_arena_len + need > c->hdr_arena_cap) {
        size_t ncap = c->hdr_arena_cap ? c->hdr_arena_cap * 2 : 2048;
        while (ncap < c->hdr_arena_len + need) ncap *= 2;
        if (ncap > OXIDE_MAX_ASYNC_HTTP_HEADER_BYTES) ncap = OXIDE_MAX_ASYNC_HTTP_HEADER_BYTES;
        char *old_base = c->hdr_arena;
        char *na = (char *)realloc(c->hdr_arena, ncap);
        if (!na) return n;
        if (old_base && na != old_base) {
            ptrdiff_t delta = na - old_base;
            for (size_t i = 0; i < c->http_headers_len; i++) {
                c->http_headers[i].name += delta;
                c->http_headers[i].value += delta;
            }
        }
        c->hdr_arena = na;
        c->hdr_arena_cap = ncap;
    }
    if (c->http_headers_len == c->http_headers_cap) {
        size_t ncap = c->http_headers_cap ? c->http_headers_cap * 2 : 16;
        if (ncap > OXIDE_MAX_ASYNC_HTTP_HEADERS) ncap = OXIDE_MAX_ASYNC_HTTP_HEADERS;
        RuntimeHeader *nh = (RuntimeHeader *)realloc(c->http_headers, ncap * sizeof(RuntimeHeader));
        if (!nh) return n;
        c->http_headers = nh;
        c->http_headers_cap = ncap;
    }

    char *dst_n = c->hdr_arena + c->hdr_arena_len;
    for (size_t i = 0; i < nlen; i++) {
        unsigned char ch = (unsigned char)buf[i];
        dst_n[i] = (ch >= 'A' && ch <= 'Z') ? (char)(ch + 32) : (char)ch;
    }
    dst_n[nlen] = '\0';
    c->hdr_arena_len += nlen + 1;

    char *dst_v = c->hdr_arena + c->hdr_arena_len;
    memcpy(dst_v, val, vlen);
    dst_v[vlen] = '\0';
    c->hdr_arena_len += vlen + 1;

    c->http_headers[c->http_headers_len].name = dst_n;
    c->http_headers[c->http_headers_len].name_len = nlen;
    c->http_headers[c->http_headers_len].value = dst_v;
    c->http_headers[c->http_headers_len].value_len = vlen;
    c->http_headers_len++;
    return n;
}

static int curl_sock_cb(CURL *easy, curl_socket_t s, int what, void *userp, void *socketp) {
    (void)easy;
    OxideAsyncIoEngine *eng = (OxideAsyncIoEngine *)userp;
    if (what == CURL_POLL_REMOVE) {
        epoll_ctl(eng->epfd, EPOLL_CTL_DEL, s, NULL);
        curl_multi_assign(eng->curlm, s, NULL);
        return 0;
    }
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.data.fd = s;
    if (what == CURL_POLL_IN) ev.events = EPOLLIN;
    else if (what == CURL_POLL_OUT) ev.events = EPOLLOUT;
    else if (what == CURL_POLL_INOUT) ev.events = EPOLLIN | EPOLLOUT;

    if (!socketp) {
        if (epoll_ctl(eng->epfd, EPOLL_CTL_ADD, s, &ev) != 0 && errno == EEXIST) {
            epoll_ctl(eng->epfd, EPOLL_CTL_MOD, s, &ev);
        }
        curl_multi_assign(eng->curlm, s, (void *)(uintptr_t)1);
    } else {
        epoll_ctl(eng->epfd, EPOLL_CTL_MOD, s, &ev);
    }
    return 0;
}

static int curl_timer_cb(CURLM *multi, long timeout_ms, void *userp) {
    (void)multi;
    OxideAsyncIoEngine *eng = (OxideAsyncIoEngine *)userp;
    if (timeout_ms < 0) {
        eng->curl_deadline_ms = 0;
    } else {
        eng->curl_deadline_ms = monotonic_ms() + (uint64_t)timeout_ms;
    }
    return 0;
}

/* From SSL_CERT_FILE. libcurl itself only looks where the system it was built on keeps its certificates. */
static char *g_ca_file = NULL;

static void start_http_task(OxideAsyncIoEngine *eng, HttpTask *t) {
    CURL *easy = curl_easy_init();
    if (!easy) {
        comp_set_error(t->comp, "curl_easy_init failed");
        t->deliver(t->worker_ctx, t->comp);
        http_task_free(t);
        return;
    }
    t->easy = easy;
    t->next = eng->active_http_head;
    eng->active_http_head = t;
    curl_easy_setopt(easy, CURLOPT_URL, t->url);
    curl_easy_setopt(easy, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(easy, CURLOPT_FOLLOWLOCATION, 0L);
    if (g_ca_file) curl_easy_setopt(easy, CURLOPT_CAINFO, g_ca_file);
#if LIBCURL_VERSION_NUM >= 0x075500
    curl_easy_setopt(easy, CURLOPT_PROTOCOLS_STR, "http,https");
    curl_easy_setopt(easy, CURLOPT_REDIR_PROTOCOLS_STR, "http,https");
#else
    curl_easy_setopt(easy, CURLOPT_PROTOCOLS, (long)(CURLPROTO_HTTP | CURLPROTO_HTTPS));
    curl_easy_setopt(easy, CURLOPT_REDIR_PROTOCOLS, (long)(CURLPROTO_HTTP | CURLPROTO_HTTPS));
#endif
    curl_easy_setopt(easy, CURLOPT_CONNECTTIMEOUT, 10L);
    curl_easy_setopt(easy, CURLOPT_TIMEOUT, 30L);
    curl_easy_setopt(easy, CURLOPT_TCP_NODELAY, 1L);
    curl_easy_setopt(easy, CURLOPT_PRIVATE, t);
    curl_easy_setopt(easy, CURLOPT_WRITEFUNCTION, curl_write_cb);
    curl_easy_setopt(easy, CURLOPT_WRITEDATA, t);
    curl_easy_setopt(easy, CURLOPT_HEADERFUNCTION, curl_header_cb);
    curl_easy_setopt(easy, CURLOPT_HEADERDATA, t);

    if (t->method && strcasecmp(t->method, "GET") != 0) {
        if (strcasecmp(t->method, "HEAD") == 0) {
            curl_easy_setopt(easy, CURLOPT_NOBODY, 1L);
        } else {
            curl_easy_setopt(easy, CURLOPT_CUSTOMREQUEST, t->method);
        }
    }
    if (t->req_body && t->req_body_len > 0) {
        curl_easy_setopt(easy, CURLOPT_POSTFIELDS, t->req_body);
        curl_easy_setopt(easy, CURLOPT_POSTFIELDSIZE_LARGE, (curl_off_t)t->req_body_len);
    }
    if (t->req_headers) {
        curl_easy_setopt(easy, CURLOPT_HTTPHEADER, t->req_headers);
    }
    curl_multi_add_handle(eng->curlm, easy);
}

static void drain_curl_done(OxideAsyncIoEngine *eng) {
    int msgs_left = 0;
    CURLMsg *msg;
    while ((msg = curl_multi_info_read(eng->curlm, &msgs_left)) != NULL) {
        if (msg->msg != CURLMSG_DONE) continue;
        CURL *easy = msg->easy_handle;
        HttpTask *t = NULL;
        curl_easy_getinfo(easy, CURLINFO_PRIVATE, &t);
        CURLcode res = msg->data.result;
        long code = 0;
        curl_easy_getinfo(easy, CURLINFO_RESPONSE_CODE, &code);
        curl_multi_remove_handle(eng->curlm, easy);
        curl_easy_cleanup(easy);

        if (t) {
            /* Unlink from active_http_head */
            HttpTask **pp = &eng->active_http_head;
            while (*pp) {
                if (*pp == t) { *pp = t->next; break; }
                pp = &(*pp)->next;
            }
            t->easy = NULL;
            if (t->body_overflow) {
                comp_set_error(t->comp, "Async HTTP response exceeds max allowed size (16777216 bytes)");
            } else if (res != CURLE_OK) {
                char errbuf[256];
                snprintf(errbuf, sizeof(errbuf), "Async HTTP request failed: %s", curl_easy_strerror(res));
                comp_set_error(t->comp, errbuf);
            } else {
                t->comp->io_ok = 1;
                t->comp->http_status = (uint16_t)code;
            }
            t->deliver(t->worker_ctx, t->comp);
            http_task_free(t);
        }
    }
}

static void *io_thread_main(void *arg) {
    OxideAsyncIoEngine *eng = (OxideAsyncIoEngine *)arg;
    struct epoll_event evs[128];
    int running = 0;

    while (!atomic_load_explicit(&eng->stopping, memory_order_acquire)) {
        /* 1. Drain newly submitted sleep & HTTP tasks */
        SleepTask *new_sleeps = NULL;
        size_t new_sleeps_n = 0;
        HttpTask *new_http = NULL;

        pthread_mutex_lock(&eng->inbox_mu);
        if (eng->sleep_inbox_len > 0) {
            new_sleeps = eng->sleep_inbox;
            new_sleeps_n = eng->sleep_inbox_len;
            eng->sleep_inbox = NULL;
            eng->sleep_inbox_len = 0;
            eng->sleep_inbox_cap = 0;
        }
        new_http = eng->http_inbox_head;
        eng->http_inbox_head = NULL;
        eng->http_inbox_tail = NULL;
        pthread_mutex_unlock(&eng->inbox_mu);

        for (size_t i = 0; i < new_sleeps_n; i++) {
            heap_push(eng, new_sleeps[i]);
        }
        free(new_sleeps);

        while (new_http) {
            HttpTask *nxt = new_http->next;
            new_http->next = NULL;
            start_http_task(eng, new_http);
            new_http = nxt;
        }

        /* 2. Fire expired sleep timers */
        uint64_t now = monotonic_ms();
        while (eng->timers_len > 0 && eng->timers[0].deadline_ms <= now) {
            SleepTask st = heap_pop(eng);
            OxideIoCompletion *c = comp_new(st.op_id, RUNTIME_IO_KIND_SLEEP);
            if (c) {
                c->io_ok = 1;
                st.deliver(st.worker_ctx, c);
            }
        }

        /* 3. Kick curl_multi timers whenever deadline has arrived */
        if (eng->curl_deadline_ms > 0 && now >= eng->curl_deadline_ms) {
            eng->curl_deadline_ms = 0;
            curl_multi_socket_action(eng->curlm, CURL_SOCKET_TIMEOUT, 0, &running);
            drain_curl_done(eng);
        }

        /* 4. Compute epoll timeout */
        int wait_ms = 200;
        uint64_t now2 = monotonic_ms();
        if (eng->timers_len > 0) {
            uint64_t rem = (eng->timers[0].deadline_ms > now2) ? (eng->timers[0].deadline_ms - now2) : 0;
            if (rem < (uint64_t)wait_ms) wait_ms = (int)rem;
        }
        if (eng->curl_deadline_ms > 0) {
            uint64_t rem = (eng->curl_deadline_ms > now2) ? (eng->curl_deadline_ms - now2) : 0;
            if (rem < (uint64_t)wait_ms) wait_ms = (int)rem;
        }

        int n = epoll_wait(eng->epfd, evs, 128, wait_ms);
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (n == 0) {
            if (eng->curl_deadline_ms > 0 && monotonic_ms() >= eng->curl_deadline_ms) {
                eng->curl_deadline_ms = 0;
                curl_multi_socket_action(eng->curlm, CURL_SOCKET_TIMEOUT, 0, &running);
                drain_curl_done(eng);
            }
            continue;
        }

        for (int i = 0; i < n; i++) {
            int fd = evs[i].data.fd;
            if (fd == eng->wake_efd) {
                uint64_t v;
                while (read(eng->wake_efd, &v, sizeof(v)) > 0) {}
                continue;
            }
            int mask = 0;
            if (evs[i].events & EPOLLIN) mask |= CURL_CSELECT_IN;
            if (evs[i].events & EPOLLOUT) mask |= CURL_CSELECT_OUT;
            if (evs[i].events & (EPOLLERR | EPOLLHUP)) mask |= CURL_CSELECT_ERR;
            curl_multi_socket_action(eng->curlm, fd, mask, &running);
        }
        drain_curl_done(eng);
    }
    return NULL;
}

/* ==================== Pooled RESP2 Redis Client ==================== */

static int parse_redis_url(const char *raw, RedisEndpoint *ep, char *err, size_t err_cap) {
    memset(ep, 0, sizeof(*ep));
    if (!raw || !raw[0]) { snprintf(err, err_cap, "Empty Redis URL"); return -1; }
    if (strncmp(raw, "rediss://", 9) == 0) {
        snprintf(err, err_cap, "TLS Redis (rediss://) is not yet supported by oxide_submit_redis; use redis://");
        return -1;
    }
    if (strncmp(raw, "redis://", 8) != 0) {
        snprintf(err, err_cap, "Invalid Redis URL scheme (expected redis://)");
        return -1;
    }
    const char *rest = raw + 8;
    const char *slash = strpbrk(rest, "/?");
    size_t auth_len = slash ? (size_t)(slash - rest) : strlen(rest);

    const char *at = NULL;
    for (size_t i = auth_len; i > 0; i--) {
        if (rest[i - 1] == '@') { at = rest + i - 1; break; }
    }
    const char *hp = rest;
    size_t hp_len = auth_len;
    if (at) {
        size_t ui_len = (size_t)(at - rest);
        const char *colon = (const char *)memchr(rest, ':', ui_len);
        if (colon) {
            size_t ul = (size_t)(colon - rest);
            size_t pl = ui_len - ul - 1;
            if (ul > 0 && ul < sizeof(ep->username)) {
                memcpy(ep->username, rest, ul); ep->username[ul] = '\0'; ep->has_username = 1;
            }
            if (pl > 0 && pl < sizeof(ep->password)) {
                memcpy(ep->password, colon + 1, pl); ep->password[pl] = '\0'; ep->has_password = 1;
            }
        } else if (ui_len > 0 && ui_len < sizeof(ep->password)) {
            memcpy(ep->password, rest, ui_len); ep->password[ui_len] = '\0'; ep->has_password = 1;
        }
        hp = at + 1;
        hp_len = auth_len - (size_t)(hp - rest);
    }

    ep->port = 6379;
    if (hp_len > 0 && hp[0] == '[') {
        const char *rb = (const char *)memchr(hp, ']', hp_len);
        if (!rb) { snprintf(err, err_cap, "Invalid IPv6 host in Redis URL"); return -1; }
        size_t hl = (size_t)(rb - (hp + 1));
        if (hl == 0 || hl >= sizeof(ep->host)) { snprintf(err, err_cap, "Invalid Redis host"); return -1; }
        memcpy(ep->host, hp + 1, hl); ep->host[hl] = '\0';
        size_t tail_off = (size_t)((rb + 1) - hp);
        if (tail_off < hp_len && hp[tail_off] == ':') {
            ep->port = (uint16_t)atoi(hp + tail_off + 1);
        }
    } else {
        const char *colon = NULL;
        for (size_t i = hp_len; i > 0; i--) {
            if (hp[i - 1] == ':') { colon = hp + i - 1; break; }
        }
        if (colon) {
            size_t hl = (size_t)(colon - hp);
            if (hl == 0 || hl >= sizeof(ep->host)) { snprintf(err, err_cap, "Invalid Redis host"); return -1; }
            memcpy(ep->host, hp, hl); ep->host[hl] = '\0';
            ep->port = (uint16_t)atoi(colon + 1);
        } else {
            if (hp_len == 0 || hp_len >= sizeof(ep->host)) { snprintf(err, err_cap, "Missing host in Redis URL"); return -1; }
            memcpy(ep->host, hp, hp_len); ep->host[hp_len] = '\0';
        }
    }
    if (ep->port == 0) ep->port = 6379;

    if (slash && *slash == '/') {
        const char *dbp = slash + 1;
        if (*dbp >= '0' && *dbp <= '9') ep->db = (uint32_t)strtoul(dbp, NULL, 10);
    }
    return 0;
}

static int sock_write_all(int fd, const uint8_t *buf, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t w = send(fd, buf + sent, len - sent, MSG_NOSIGNAL);
        if (w <= 0) {
            if (w < 0 && errno == EINTR) continue;
            return -1;
        }
        sent += (size_t)w;
    }
    return 0;
}

typedef struct {
    int fd;
    uint8_t rbuf[8192];
    size_t rpos;
    size_t rlen;
} RespReader;

static int rr_byte(RespReader *r, uint8_t *out) {
    if (r->rpos >= r->rlen) {
        for (;;) {
            ssize_t n = recv(r->fd, r->rbuf, sizeof(r->rbuf), 0);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) return -1;
            r->rpos = 0;
            r->rlen = (size_t)n;
            break;
        }
    }
    *out = r->rbuf[r->rpos++];
    return 0;
}

static int buf_append(uint8_t **buf, size_t *len, size_t *cap, const uint8_t *src, size_t n) {
    if (*len + n > OXIDE_MAX_ASYNC_REDIS_BYTES) return -2;
    if (*len + n > *cap) {
        size_t ncap = *cap ? *cap * 2 : 256;
        while (ncap < *len + n) ncap *= 2;
        if (ncap > OXIDE_MAX_ASYNC_REDIS_BYTES) ncap = OXIDE_MAX_ASYNC_REDIS_BYTES;
        uint8_t *nb = (uint8_t *)realloc(*buf, ncap);
        if (!nb) return -1;
        *buf = nb;
        *cap = ncap;
    }
    if (n > 0) memcpy(*buf + *len, src, n);
    *len += n;
    return 0;
}

static int rr_read_exact(RespReader *r, uint8_t **out, size_t *len, size_t *cap, size_t need) {
    if (*len + need > OXIDE_MAX_ASYNC_REDIS_BYTES) return -2;
    if (*len + need > *cap) {
        size_t ncap = *cap ? *cap * 2 : 256;
        while (ncap < *len + need) ncap *= 2;
        if (ncap > OXIDE_MAX_ASYNC_REDIS_BYTES) ncap = OXIDE_MAX_ASYNC_REDIS_BYTES;
        uint8_t *nb = (uint8_t *)realloc(*out, ncap);
        if (!nb) return -1;
        *out = nb;
        *cap = ncap;
    }
    size_t got = 0;
    while (got < need) {
        size_t avail = r->rlen - r->rpos;
        if (avail > 0) {
            size_t take = avail < (need - got) ? avail : (need - got);
            memcpy(*out + *len + got, r->rbuf + r->rpos, take);
            r->rpos += take;
            got += take;
        } else {
            ssize_t n = recv(r->fd, r->rbuf, sizeof(r->rbuf), 0);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) return -1;
            r->rpos = 0;
            r->rlen = (size_t)n;
        }
    }
    *len += need;
    return 0;
}

/* Returns: 0 = ok, 1 = server error (stored in srv_err), -1 = transport/protocol error */
static int read_resp2_frame(
    RespReader *r,
    uint8_t **out,
    size_t *len,
    size_t *cap,
    int depth,
    char *srv_err,
    size_t srv_err_cap
) {
    if (depth > MAX_RESP_DEPTH) {
        snprintf(srv_err, srv_err_cap, "RESP2 nesting depth limit exceeded");
        return -1;
    }
    size_t line_start = *len;
    for (;;) {
        uint8_t ch;
        if (rr_byte(r, &ch) != 0) {
            snprintf(srv_err, srv_err_cap, "Redis connection closed unexpectedly");
            return -1;
        }
        int rc = buf_append(out, len, cap, &ch, 1);
        if (rc != 0) {
            snprintf(srv_err, srv_err_cap, "Redis response exceeds max allowed size");
            return -1;
        }
        if (ch == '\n') break;
    }
    size_t line_len = *len - line_start;
    if (line_len < 3 || (*out)[*len - 2] != '\r') {
        snprintf(srv_err, srv_err_cap, "Malformed RESP2 line ending");
        return -1;
    }
    uint8_t prefix = (*out)[line_start];
    const char *payload = (const char *)(*out + line_start + 1);
    size_t plen = line_len - 3;

    if (prefix == '+' || prefix == ':') return 0;
    if (prefix == '-') {
        if (depth == 0) {
            size_t cpy = plen < srv_err_cap - 1 ? plen : srv_err_cap - 1;
            memcpy(srv_err, payload, cpy);
            srv_err[cpy] = '\0';
            return 1;
        }
        return 0;
    }
    if (prefix == '$') {
        char tmp[32];
        if (plen == 0 || plen >= sizeof(tmp)) { snprintf(srv_err, srv_err_cap, "Invalid RESP2 bulk length"); return -1; }
        memcpy(tmp, payload, plen); tmp[plen] = '\0';
        long blen = strtol(tmp, NULL, 10);
        if (blen < 0) return 0;
        if (rr_read_exact(r, out, len, cap, (size_t)blen + 2) != 0) {
            snprintf(srv_err, srv_err_cap, "Redis bulk read failed");
            return -1;
        }
        if ((*out)[*len - 2] != '\r' || (*out)[*len - 1] != '\n') {
            snprintf(srv_err, srv_err_cap, "Malformed RESP2 bulk terminator");
            return -1;
        }
        return 0;
    }
    if (prefix == '*') {
        char tmp[32];
        if (plen == 0 || plen >= sizeof(tmp)) { snprintf(srv_err, srv_err_cap, "Invalid RESP2 array length"); return -1; }
        memcpy(tmp, payload, plen); tmp[plen] = '\0';
        long count = strtol(tmp, NULL, 10);
        if (count <= 0) return 0;
        for (long i = 0; i < count; i++) {
            int rc = read_resp2_frame(r, out, len, cap, depth + 1, srv_err, srv_err_cap);
            if (rc != 0) return rc;
        }
        return 0;
    }
    snprintf(srv_err, srv_err_cap, "Unsupported RESP2 prefix byte 0x%02x", prefix);
    return -1;
}

static int redis_send_recv(int fd, const uint8_t *cmd, size_t cmd_len, uint8_t **out, size_t *out_len, char *err, size_t err_cap) {
    if (sock_write_all(fd, cmd, cmd_len) != 0) {
        snprintf(err, err_cap, "Redis write failed");
        return -1;
    }
    RespReader rr;
    rr.fd = fd; rr.rpos = 0; rr.rlen = 0;
    size_t cap = 0;
    *out = NULL;
    *out_len = 0;
    int rc = read_resp2_frame(&rr, out, out_len, &cap, 0, err, err_cap);
    if (rc != 0) {
        free(*out);
        *out = NULL;
        *out_len = 0;
    }
    return rc;
}

static int redis_connect_endpoint(const RedisEndpoint *ep, char *err, size_t err_cap) {
    struct addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    char port_s[16];
    snprintf(port_s, sizeof(port_s), "%u", ep->port);
    if (getaddrinfo(ep->host, port_s, &hints, &res) != 0 || !res) {
        snprintf(err, err_cap, "Failed to resolve Redis host %s:%u", ep->host, ep->port);
        return -1;
    }
    int fd = -1;
    for (struct addrinfo *p = res; p; p = p->ai_next) {
        fd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (fd < 0) continue;
        struct timeval tv = {REDIS_IO_TIMEOUT_SECS, 0};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        if (connect(fd, p->ai_addr, p->ai_addrlen) == 0) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd < 0) {
        snprintf(err, err_cap, "Failed to connect to Redis at %s:%u", ep->host, ep->port);
        return -1;
    }

    if (ep->has_password) {
        char auth_buf[1024];
        int alen;
        if (ep->has_username) {
            alen = snprintf(auth_buf, sizeof(auth_buf), "*3\r\n$4\r\nAUTH\r\n$%zu\r\n%s\r\n$%zu\r\n%s\r\n",
                            strlen(ep->username), ep->username, strlen(ep->password), ep->password);
        } else {
            alen = snprintf(auth_buf, sizeof(auth_buf), "*2\r\n$4\r\nAUTH\r\n$%zu\r\n%s\r\n",
                            strlen(ep->password), ep->password);
        }
        uint8_t *resp = NULL; size_t rlen = 0;
        if (redis_send_recv(fd, (const uint8_t *)auth_buf, (size_t)alen, &resp, &rlen, err, err_cap) != 0) {
            close(fd);
            return -1;
        }
        free(resp);
    }

    if (ep->db != 0) {
        char db_s[16];
        int dlen = snprintf(db_s, sizeof(db_s), "%u", ep->db);
        char sel_buf[128];
        int slen = snprintf(sel_buf, sizeof(sel_buf), "*2\r\n$6\r\nSELECT\r\n$%d\r\n%s\r\n", dlen, db_s);
        uint8_t *resp = NULL; size_t rlen = 0;
        if (redis_send_recv(fd, (const uint8_t *)sel_buf, (size_t)slen, &resp, &rlen, err, err_cap) != 0) {
            close(fd);
            return -1;
        }
        free(resp);
    }
    return fd;
}

static RedisUrlPool *get_redis_pool(OxideAsyncIoEngine *eng, const char *url, char *err, size_t err_cap) {
    if (!url || strlen(url) >= 512) {
        snprintf(err, err_cap, "Redis URL is empty or too long");
        return NULL;
    }
    pthread_mutex_lock(&eng->redis_pools_mu);
    for (int i = 0; i < eng->redis_pool_count; i++) {
        if (strcmp(eng->redis_pools[i]->url, url) == 0) {
            RedisUrlPool *p = eng->redis_pools[i];
            pthread_mutex_unlock(&eng->redis_pools_mu);
            return p;
        }
    }
    if (eng->redis_pool_count >= MAX_POOLED_URLS) {
        pthread_mutex_unlock(&eng->redis_pools_mu);
        snprintf(err, err_cap, "Max pooled Redis URLs (%d) exceeded", MAX_POOLED_URLS);
        return NULL;
    }
    RedisEndpoint ep;
    if (parse_redis_url(url, &ep, err, err_cap) != 0) {
        pthread_mutex_unlock(&eng->redis_pools_mu);
        return NULL;
    }
    RedisUrlPool *p = (RedisUrlPool *)calloc(1, sizeof(RedisUrlPool));
    if (!p) {
        pthread_mutex_unlock(&eng->redis_pools_mu);
        snprintf(err, err_cap, "Out of memory");
        return NULL;
    }
    snprintf(p->url, sizeof(p->url), "%s", url);
    p->ep = ep;
    pthread_mutex_init(&p->mu, NULL);
    eng->redis_pools[eng->redis_pool_count++] = p;
    pthread_mutex_unlock(&eng->redis_pools_mu);
    return p;
}

static void *redis_worker_main(void *arg) {
    OxideAsyncIoEngine *eng = (OxideAsyncIoEngine *)arg;
    for (;;) {
        pthread_mutex_lock(&eng->redis_q_mu);
        while (!eng->redis_head && !atomic_load_explicit(&eng->stopping, memory_order_acquire)) {
            pthread_cond_wait(&eng->redis_q_cv, &eng->redis_q_mu);
        }
        if (!eng->redis_head && atomic_load_explicit(&eng->stopping, memory_order_acquire)) {
            pthread_mutex_unlock(&eng->redis_q_mu);
            break;
        }
        RedisTask *t = eng->redis_head;
        eng->redis_head = t->next;
        if (!eng->redis_head) eng->redis_tail = NULL;
        pthread_mutex_unlock(&eng->redis_q_mu);

        OxideIoCompletion *c = comp_new(t->op_id, RUNTIME_IO_KIND_REDIS);
        if (!c) {
            free(t->url);
            free(t->encoded_cmd);
            free(t);
            continue;
        }
        char err[256] = {0};
        RedisUrlPool *pool = get_redis_pool(eng, t->url, err, sizeof(err));
        if (!pool) {
            comp_set_error(c, err);
        } else {
            int fd = -1;
            int from_pool = 0;
            uint64_t now = monotonic_ms();
            pthread_mutex_lock(&pool->mu);
            while (pool->idle_count > 0) {
                RedisPooledConn pc = pool->idle[--pool->idle_count];
                if (now - pc.last_used_ms <= REDIS_IDLE_TTL_MS) {
                    fd = pc.fd;
                    from_pool = 1;
                    break;
                }
                close(pc.fd);
            }
            pthread_mutex_unlock(&pool->mu);

            if (fd < 0) {
                fd = redis_connect_endpoint(&pool->ep, err, sizeof(err));
            }
            if (fd < 0) {
                comp_set_error(c, err);
            } else {
                uint8_t *resp = NULL; size_t rlen = 0;
                int rc = redis_send_recv(fd, t->encoded_cmd, t->encoded_len, &resp, &rlen, err, sizeof(err));
                if (rc == -1 && from_pool) {
                    /* Retry once on fresh connection if pooled socket went stale */
                    close(fd);
                    fd = redis_connect_endpoint(&pool->ep, err, sizeof(err));
                    if (fd >= 0) {
                        rc = redis_send_recv(fd, t->encoded_cmd, t->encoded_len, &resp, &rlen, err, sizeof(err));
                    }
                }
                if (rc == 0) {
                    c->io_ok = 1;
                    c->body = resp;
                    c->body_len = rlen;
                    c->body_cap = rlen;
                    pthread_mutex_lock(&pool->mu);
                    if (pool->idle_count < MAX_CONNS_PER_URL) {
                        pool->idle[pool->idle_count].fd = fd;
                        pool->idle[pool->idle_count].last_used_ms = monotonic_ms();
                        pool->idle_count++;
                        fd = -1;
                    }
                    pthread_mutex_unlock(&pool->mu);
                } else {
                    comp_set_error(c, err);
                    if (rc == 1 && fd >= 0) {
                        /* Server error (e.g. WRONGTYPE): connection is still healthy */
                        pthread_mutex_lock(&pool->mu);
                        if (pool->idle_count < MAX_CONNS_PER_URL) {
                            pool->idle[pool->idle_count].fd = fd;
                            pool->idle[pool->idle_count].last_used_ms = monotonic_ms();
                            pool->idle_count++;
                            fd = -1;
                        }
                        pthread_mutex_unlock(&pool->mu);
                    }
                }
                if (fd >= 0) close(fd);
            }
        }
        t->deliver(t->worker_ctx, c);
        free(t->url);
        free(t->encoded_cmd);
        free(t);
    }
    return NULL;
}

/* ==================== Public Engine API ==================== */

static pthread_once_t g_curl_once = PTHREAD_ONCE_INIT;
static void init_curl_global(void) {
    curl_global_init(CURL_GLOBAL_DEFAULT);
    const char *file = getenv("SSL_CERT_FILE");
    if (file && *file) g_ca_file = strdup(file);
}

OxideAsyncIoEngine *oxide_async_io_create(void) {
    pthread_once(&g_curl_once, init_curl_global);
    OxideAsyncIoEngine *eng = (OxideAsyncIoEngine *)calloc(1, sizeof(OxideAsyncIoEngine));
    if (!eng) return NULL;
    eng->epfd = epoll_create1(EPOLL_CLOEXEC);
    eng->wake_efd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    eng->curlm = curl_multi_init();
    eng->curl_deadline_ms = 0;
    if (eng->epfd < 0 || eng->wake_efd < 0 || !eng->curlm) {
        if (eng->epfd >= 0) close(eng->epfd);
        if (eng->wake_efd >= 0) close(eng->wake_efd);
        if (eng->curlm) curl_multi_cleanup(eng->curlm);
        free(eng);
        return NULL;
    }

    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN;
    ev.data.fd = eng->wake_efd;
    epoll_ctl(eng->epfd, EPOLL_CTL_ADD, eng->wake_efd, &ev);

    curl_multi_setopt(eng->curlm, CURLMOPT_SOCKETFUNCTION, curl_sock_cb);
    curl_multi_setopt(eng->curlm, CURLMOPT_SOCKETDATA, eng);
    curl_multi_setopt(eng->curlm, CURLMOPT_TIMERFUNCTION, curl_timer_cb);
    curl_multi_setopt(eng->curlm, CURLMOPT_TIMERDATA, eng);
    curl_multi_setopt(eng->curlm, CURLMOPT_MAXCONNECTS, 256L);

    pthread_mutex_init(&eng->inbox_mu, NULL);
    pthread_mutex_init(&eng->redis_q_mu, NULL);
    pthread_cond_init(&eng->redis_q_cv, NULL);
    pthread_mutex_init(&eng->redis_pools_mu, NULL);

    if (pthread_create(&eng->io_thread, NULL, io_thread_main, eng) == 0) {
        eng->io_thread_started = 1;
    } else {
        oxide_async_io_destroy(eng);
        return NULL;
    }
    for (int i = 0; i < REDIS_WORKERS; i++) {
        if (pthread_create(&eng->redis_threads[i], NULL, redis_worker_main, eng) == 0) {
            eng->redis_threads_started++;
        } else {
            break;
        }
    }
    if (eng->redis_threads_started == 0) {
        oxide_async_io_destroy(eng);
        return NULL;
    }
    return eng;
}

static void wake_io_thread(OxideAsyncIoEngine *eng) {
    uint64_t one = 1;
    ssize_t _ = write(eng->wake_efd, &one, sizeof(one));
    (void)_;
}

void oxide_async_io_destroy(OxideAsyncIoEngine *eng) {
    if (!eng) return;
    atomic_store_explicit(&eng->stopping, 1, memory_order_release);
    if (eng->io_thread_started) {
        wake_io_thread(eng);
        pthread_join(eng->io_thread, NULL);
        eng->io_thread_started = 0;
    }

    pthread_mutex_lock(&eng->redis_q_mu);
    pthread_cond_broadcast(&eng->redis_q_cv);
    pthread_mutex_unlock(&eng->redis_q_mu);
    for (int i = 0; i < eng->redis_threads_started; i++) {
        pthread_join(eng->redis_threads[i], NULL);
    }
    eng->redis_threads_started = 0;

    /* Clean up any in-flight or queued HTTP & Redis tasks without leaking handles or buffers */
    while (eng->active_http_head) {
        HttpTask *t = eng->active_http_head;
        eng->active_http_head = t->next;
        if (t->easy) {
            curl_multi_remove_handle(eng->curlm, t->easy);
            curl_easy_cleanup(t->easy);
        }
        oxide_io_completion_free(t->comp);
        http_task_free(t);
    }
    while (eng->http_inbox_head) {
        HttpTask *t = eng->http_inbox_head;
        eng->http_inbox_head = t->next;
        oxide_io_completion_free(t->comp);
        http_task_free(t);
    }
    eng->http_inbox_tail = NULL;
    while (eng->redis_head) {
        RedisTask *rt = eng->redis_head;
        eng->redis_head = rt->next;
        free(rt->url);
        free(rt->encoded_cmd);
        free(rt);
    }
    eng->redis_tail = NULL;

    curl_multi_cleanup(eng->curlm);
    close(eng->wake_efd);
    close(eng->epfd);
    free(eng->timers);
    free(eng->sleep_inbox);

    for (int i = 0; i < eng->redis_pool_count; i++) {
        RedisUrlPool *p = eng->redis_pools[i];
        for (int j = 0; j < p->idle_count; j++) close(p->idle[j].fd);
        pthread_mutex_destroy(&p->mu);
        free(p);
    }
    pthread_mutex_destroy(&eng->inbox_mu);
    pthread_mutex_destroy(&eng->redis_q_mu);
    pthread_cond_destroy(&eng->redis_q_cv);
    pthread_mutex_destroy(&eng->redis_pools_mu);
    free(eng);
}

int oxide_async_io_submit_sleep(
    OxideAsyncIoEngine *eng,
    void *worker_ctx,
    oxide_io_deliver_fn deliver,
    uint64_t op_id,
    uint64_t delay_ms
) {
    if (!eng) return 0;
    SleepTask st;
    st.deadline_ms = monotonic_ms() + delay_ms;
    st.op_id = op_id;
    st.worker_ctx = worker_ctx;
    st.deliver = deliver;

    pthread_mutex_lock(&eng->inbox_mu);
    if (eng->sleep_inbox_len == eng->sleep_inbox_cap) {
        size_t ncap = eng->sleep_inbox_cap ? eng->sleep_inbox_cap * 2 : 32;
        SleepTask *ns = (SleepTask *)realloc(eng->sleep_inbox, ncap * sizeof(SleepTask));
        if (!ns) { pthread_mutex_unlock(&eng->inbox_mu); return 0; }
        eng->sleep_inbox = ns;
        eng->sleep_inbox_cap = ncap;
    }
    eng->sleep_inbox[eng->sleep_inbox_len++] = st;
    pthread_mutex_unlock(&eng->inbox_mu);
    wake_io_thread(eng);
    return 1;
}

static int has_crlf_or_nul(const char *s, size_t len) {
    for (size_t i = 0; i < len; i++) {
        if (s[i] == '\r' || s[i] == '\n' || s[i] == '\0') return 1;
    }
    return 0;
}

int oxide_async_io_submit_http(
    OxideAsyncIoEngine *eng,
    void *worker_ctx,
    oxide_io_deliver_fn deliver,
    uint64_t op_id,
    const char *method,
    size_t method_len,
    const char *url,
    size_t url_len,
    const RuntimeHeader *headers,
    size_t headers_len,
    const uint8_t *body,
    size_t body_len
) {
    if (!eng || !url || url_len == 0) return 0;
    HttpTask *t = (HttpTask *)calloc(1, sizeof(HttpTask));
    if (!t) return 0;
    t->op_id = op_id;
    t->worker_ctx = worker_ctx;
    t->deliver = deliver;
    t->comp = comp_new(op_id, RUNTIME_IO_KIND_HTTP);
    t->method = (char *)malloc(method_len + 1);
    t->url = (char *)malloc(url_len + 1);
    if (!t->comp || !t->method || !t->url) {
        oxide_io_completion_free(t->comp);
        http_task_free(t);
        return 0;
    }
    if (method && method_len) memcpy(t->method, method, method_len);
    t->method[method_len] = '\0';
    memcpy(t->url, url, url_len);
    t->url[url_len] = '\0';

    for (size_t i = 0; i < headers_len; i++) {
        if (!headers[i].name || headers[i].name_len == 0) continue;
        if (headers[i].value_len > 0 && !headers[i].value) continue;
        if (has_crlf_or_nul(headers[i].name, headers[i].name_len)) continue;
        if (headers[i].value_len > 0 && has_crlf_or_nul(headers[i].value, headers[i].value_len)) continue;
        if (headers[i].name_len == 4 && strncasecmp(headers[i].name, "host", 4) == 0) continue;
        if (headers[i].name_len == 14 && strncasecmp(headers[i].name, "content-length", 14) == 0) continue;
        if (headers[i].name_len > SIZE_MAX - 3 || headers[i].value_len > SIZE_MAX - 3 - headers[i].name_len) {
            oxide_io_completion_free(t->comp);
            http_task_free(t);
            return 0;
        }
        size_t line_len = headers[i].name_len + 2 + headers[i].value_len;
        char *line = (char *)malloc(line_len + 1);
        if (!line) {
            oxide_io_completion_free(t->comp);
            http_task_free(t);
            return 0;
        }
        memcpy(line, headers[i].name, headers[i].name_len);
        line[headers[i].name_len] = ':';
        line[headers[i].name_len + 1] = ' ';
        if (headers[i].value && headers[i].value_len) {
            memcpy(line + headers[i].name_len + 2, headers[i].value, headers[i].value_len);
        }
        line[line_len] = '\0';
        struct curl_slist *next_hdrs = curl_slist_append(t->req_headers, line);
        free(line);
        if (!next_hdrs) {
            oxide_io_completion_free(t->comp);
            http_task_free(t);
            return 0;
        }
        t->req_headers = next_hdrs;
    }

    if (body && body_len > 0) {
        t->req_body = (uint8_t *)malloc(body_len);
        if (!t->req_body) {
            oxide_io_completion_free(t->comp);
            http_task_free(t);
            return 0;
        }
        memcpy(t->req_body, body, body_len);
        t->req_body_len = body_len;
    }

    pthread_mutex_lock(&eng->inbox_mu);
    if (eng->http_inbox_tail) eng->http_inbox_tail->next = t;
    else eng->http_inbox_head = t;
    eng->http_inbox_tail = t;
    pthread_mutex_unlock(&eng->inbox_mu);
    wake_io_thread(eng);
    return 1;
}

int oxide_async_io_submit_redis(
    OxideAsyncIoEngine *eng,
    void *worker_ctx,
    oxide_io_deliver_fn deliver,
    uint64_t op_id,
    const char *url,
    size_t url_len,
    const RuntimeHeader *args,
    size_t args_len
) {
    if (!eng || !args || args_len == 0) return 0;
    const char *eff_url = url;
    size_t eff_url_len = url_len;
    if (!eff_url || eff_url_len == 0) {
        eff_url = getenv("OXIDE_REDIS_URL");
        eff_url_len = eff_url ? strlen(eff_url) : 0;
    }
    if (!eff_url || eff_url_len == 0) return 0;

    /* Binary-safe RESP2 array encoding with overflow guard (+32B/arg covers max 20-digit len + $\r\n\r\n) */
    size_t est = 32;
    for (size_t i = 0; i < args_len; i++) {
        if (args[i].value_len > (SIZE_MAX - est - 32)) return 0;
        est += args[i].value_len + 32;
    }
    uint8_t *enc = (uint8_t *)malloc(est);
    if (!enc) return 0;
    size_t pos = (size_t)snprintf((char *)enc, est, "*%zu\r\n", args_len);
    for (size_t i = 0; i < args_len; i++) {
        pos += (size_t)snprintf((char *)enc + pos, est - pos, "$%zu\r\n", args[i].value_len);
        if (args[i].value && args[i].value_len > 0) {
            memcpy(enc + pos, args[i].value, args[i].value_len);
            pos += args[i].value_len;
        }
        enc[pos++] = '\r';
        enc[pos++] = '\n';
    }

    RedisTask *t = (RedisTask *)calloc(1, sizeof(RedisTask));
    if (!t) { free(enc); return 0; }
    t->op_id = op_id;
    t->worker_ctx = worker_ctx;
    t->deliver = deliver;
    t->url = (char *)malloc(eff_url_len + 1);
    if (!t->url) { free(enc); free(t); return 0; }
    memcpy(t->url, eff_url, eff_url_len);
    t->url[eff_url_len] = '\0';
    t->encoded_cmd = enc;
    t->encoded_len = pos;

    pthread_mutex_lock(&eng->redis_q_mu);
    if (eng->redis_tail) eng->redis_tail->next = t;
    else eng->redis_head = t;
    eng->redis_tail = t;
    pthread_cond_signal(&eng->redis_q_cv);
    pthread_mutex_unlock(&eng->redis_q_mu);
    return 1;
}
