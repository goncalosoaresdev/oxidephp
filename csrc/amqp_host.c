#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "amqp_host.h"

#include <amqp.h>
#include <amqp_framing.h>
#include <amqp_ssl_socket.h>
#include <amqp_tcp_socket.h>
#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

static void write_err_msg(const char *msg, char *buf, size_t cap, size_t *out_len) {
    if (!buf || cap == 0) { if (out_len) *out_len = 0; return; }
    size_t n = msg ? strlen(msg) : 0;
    if (n >= cap) n = cap - 1;
    if (n > 0) memcpy(buf, msg, n);
    buf[n] = '\0';
    if (out_len) *out_len = n;
}

static char *dup_str_or_empty(const char *s) {
    if (!s) s = "";
    size_t n = strlen(s);
    char *p = (char *)malloc(n + 1);
    if (p) { memcpy(p, s, n); p[n] = '\0'; }
    return p;
}

static char *dup_amqp_bytes(amqp_bytes_t b, size_t *out_len) {
    if (!b.bytes || b.len == 0) {
        if (out_len) *out_len = 0;
        return NULL;
    }
    char *p = (char *)malloc(b.len + 1);
    if (!p) { if (out_len) *out_len = 0; return NULL; }
    memcpy(p, b.bytes, b.len);
    p[b.len] = '\0';
    if (out_len) *out_len = b.len;
    return p;
}

static void redact_url(const char *url, char *out, size_t cap) {
    const char *sep = strstr(url, "://");
    if (!sep) { snprintf(out, cap, "<invalid-amqp-url>"); return; }
    const char *rest = sep + 3;
    const char *slash = strpbrk(rest, "/?");
    size_t auth_len = slash ? (size_t)(slash - rest) : strlen(rest);
    const char *at = NULL;
    for (size_t i = auth_len; i > 0; i--) {
        if (rest[i - 1] == '@') { at = rest + i - 1; break; }
    }
    if (!at) { snprintf(out, cap, "%s", url); return; }
    size_t scheme_len = (size_t)(sep - url);
    const char *colon = (const char *)memchr(rest, ':', (size_t)(at - rest));
    if (colon) {
        snprintf(out, cap, "%.*s://%.*s:***@%s",
                 (int)scheme_len, url,
                 (int)(colon - rest), rest,
                 at + 1);
    } else {
        snprintf(out, cap, "%.*s://***@%s", (int)scheme_len, url, at + 1);
    }
}

static amqp_connection_state_t connect_amqp_url(
    const char *url_orig,
    uint16_t heartbeat_secs,
    uint64_t conn_timeout_secs,
    char *err,
    size_t err_cap
) {
    char *url_copy = dup_str_or_empty(url_orig);
    if (!url_copy) { snprintf(err, err_cap, "OOM"); return NULL; }

    struct amqp_connection_info ci;
    amqp_default_connection_info(&ci);
    int parse_rc = amqp_parse_url(url_copy, &ci);
    if (parse_rc != AMQP_STATUS_OK) {
        snprintf(err, err_cap, "Invalid AMQP URL (%s)", amqp_error_string2(parse_rc));
        free(url_copy);
        return NULL;
    }

    amqp_connection_state_t conn = amqp_new_connection();
    if (!conn) {
        snprintf(err, err_cap, "amqp_new_connection failed");
        free(url_copy);
        return NULL;
    }

    amqp_socket_t *sock = NULL;
    if (ci.ssl) {
        sock = amqp_ssl_socket_new(conn);
        if (!sock) {
            snprintf(err, err_cap, "amqp_ssl_socket_new failed");
            amqp_destroy_connection(conn);
            free(url_copy);
            return NULL;
        }
        amqp_ssl_socket_set_verify_peer(sock, 1);
        amqp_ssl_socket_set_verify_hostname(sock, 1);
    } else {
        sock = amqp_tcp_socket_new(conn);
        if (!sock) {
            snprintf(err, err_cap, "amqp_tcp_socket_new failed");
            amqp_destroy_connection(conn);
            free(url_copy);
            return NULL;
        }
    }

    struct timeval tv;
    tv.tv_sec = (time_t)(conn_timeout_secs > 0 ? conn_timeout_secs : 10);
    tv.tv_usec = 0;

    int s_rc = amqp_socket_open_noblock(sock, ci.host, ci.port, &tv);
    if (s_rc != AMQP_STATUS_OK) {
        snprintf(err, err_cap, "AMQP socket open failed: %s", amqp_error_string2(s_rc));
        amqp_destroy_connection(conn);
        free(url_copy);
        return NULL;
    }

    amqp_rpc_reply_t login_r = amqp_login(
        conn,
        ci.vhost ? ci.vhost : "/",
        0,
        131072,
        heartbeat_secs,
        AMQP_SASL_METHOD_PLAIN,
        ci.user ? ci.user : "guest",
        ci.password ? ci.password : "guest"
    );
    free(url_copy);

    if (login_r.reply_type != AMQP_RESPONSE_NORMAL) {
        snprintf(err, err_cap, "AMQP login failed (reply_type=%d)", (int)login_r.reply_type);
        amqp_connection_close(conn, AMQP_REPLY_SUCCESS);
        amqp_destroy_connection(conn);
        return NULL;
    }
    return conn;
}

/* ==================== Dedicated Pooled AMQP Publisher ==================== */

static uint64_t amqp_monotonic_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)(ts.tv_nsec / 1000000ULL);
}

struct OxideAmqpPublisher {
    char *url;
    uint16_t heartbeat_secs;
    uint64_t conn_timeout_secs;
    uint64_t pub_timeout_secs;
    int queue_type;

    pthread_mutex_t mu;
    amqp_connection_state_t conn;
    int connected;
    int confirm_enabled;
    int unconfirmed_chan_open;
    uint64_t last_used_ms;

    _Atomic uint64_t published;
    _Atomic uint64_t publish_errors;
    _Atomic uint64_t reconnects;
};

static void pub_disconnect_locked(OxideAmqpPublisher *pub) {
    if (pub->conn) {
        amqp_connection_close(pub->conn, AMQP_REPLY_SUCCESS);
        amqp_destroy_connection(pub->conn);
        pub->conn = NULL;
    }
    pub->connected = 0;
    pub->confirm_enabled = 0;
    pub->unconfirmed_chan_open = 0;
}

static int pub_ensure_connected_locked(OxideAmqpPublisher *pub, int force_reconnect, char *err, size_t err_cap) {
    if (!force_reconnect && pub->connected && pub->conn) {
        /* Nothing services heartbeats between publishes, so the broker drops a connection that sat
         * idle. A write to it can still "succeed" locally and lose an unconfirmed message. */
        uint64_t idle_ms = amqp_monotonic_ms() - pub->last_used_ms;
        if (pub->heartbeat_secs == 0 || idle_ms < (uint64_t)pub->heartbeat_secs * 1000ULL) return 0;
    }
    if (pub->conn) {
        pub_disconnect_locked(pub);
        atomic_fetch_add_explicit(&pub->reconnects, 1, memory_order_relaxed);
    }
    amqp_connection_state_t c = connect_amqp_url(pub->url, pub->heartbeat_secs, pub->conn_timeout_secs, err, err_cap);
    if (!c) return -1;

    /* Without this a broker that stops answering would block the worker forever. */
    struct timeval rpc_tv = { (time_t)pub->pub_timeout_secs, 0 };
    amqp_set_rpc_timeout(c, &rpc_tv);

    amqp_channel_open(c, 1);
    amqp_rpc_reply_t r = amqp_get_rpc_reply(c);
    if (r.reply_type != AMQP_RESPONSE_NORMAL) {
        snprintf(err, err_cap, "AMQP publisher channel.open failed");
        amqp_connection_close(c, AMQP_REPLY_SUCCESS);
        amqp_destroy_connection(c);
        return -1;
    }
    amqp_confirm_select(c, 1);
    r = amqp_get_rpc_reply(c);
    if (r.reply_type != AMQP_RESPONSE_NORMAL) {
        snprintf(err, err_cap, "AMQP publisher confirm.select failed");
        amqp_connection_close(c, AMQP_REPLY_SUCCESS);
        amqp_destroy_connection(c);
        return -1;
    }
    pub->conn = c;
    pub->last_used_ms = amqp_monotonic_ms();
    pub->connected = 1;
    pub->confirm_enabled = 1;
    return 0;
}

OxideAmqpPublisher *oxide_amqp_publisher_create(
    const char *url,
    uint16_t heartbeat_secs,
    uint64_t conn_timeout_secs,
    uint64_t pub_timeout_secs,
    int queue_type
) {
    if (!url || !url[0]) return NULL;
    OxideAmqpPublisher *pub = (OxideAmqpPublisher *)calloc(1, sizeof(OxideAmqpPublisher));
    if (!pub) return NULL;
    pub->url = dup_str_or_empty(url);
    pub->heartbeat_secs = heartbeat_secs;
    pub->conn_timeout_secs = conn_timeout_secs ? conn_timeout_secs : 10;
    pub->pub_timeout_secs = pub_timeout_secs ? pub_timeout_secs : 10;
    pub->queue_type = queue_type;
    pthread_mutex_init(&pub->mu, NULL);
    return pub;
}

void oxide_amqp_publisher_destroy(OxideAmqpPublisher *pub) {
    if (!pub) return;
    pthread_mutex_lock(&pub->mu);
    pub_disconnect_locked(pub);
    pthread_mutex_unlock(&pub->mu);
    pthread_mutex_destroy(&pub->mu);
    free(pub->url);
    free(pub);
}

void oxide_amqp_publisher_stats(OxideAmqpPublisher *pub, uint64_t *published, uint64_t *errors, uint64_t *reconnects) {
    if (!pub) {
        if (published) *published = 0;
        if (errors) *errors = 0;
        if (reconnects) *reconnects = 0;
        return;
    }
    if (published) *published = atomic_load_explicit(&pub->published, memory_order_relaxed);
    if (errors) *errors = atomic_load_explicit(&pub->publish_errors, memory_order_relaxed);
    if (reconnects) *reconnects = atomic_load_explicit(&pub->reconnects, memory_order_relaxed);
}

/* An unused delay queue is deleted this long after its last message was due. */
#define DELAY_QUEUE_GRACE_MS 3600000ULL
/* RabbitMQ limits TTL and expiry arguments to 32 bits. */
#define DELAY_MAX_MS (4294967295ULL - DELAY_QUEUE_GRACE_MS)

/* A quorum delay queue that was just declared refuses messages until it has elected a leader. A nack
 * means the broker did not keep the message, so sending it again is safe. Waits 1.55 s in total. */
#define DELAY_NACK_RETRIES 5

/* One queue per target and delay length: RabbitMQ only expires messages at the head of a queue, so
 * mixing delays would let a long one hold back shorter ones. The type is part of the name because
 * redeclaring a queue with another type is an error. */
static int delay_queue_name(const OxideAmqpPublisher *pub, const RuntimeCAmqpPublish *req, char *out, size_t cap) {
    int n = snprintf(out, cap, "%.*s%s%.*s.delayed.%llu%s",
                     (int)req->exchange_len, req->exchange ? req->exchange : "",
                     req->exchange_len ? "/" : "",
                     (int)req->routing_key_len, req->routing_key ? req->routing_key : "",
                     (unsigned long long)req->delay_ms,
                     pub->queue_type == OXIDE_AMQP_QUEUE_QUORUM ? ".quorum" : "");
    return (n > 0 && (size_t)n < cap) ? 0 : -1;
}

static void set_str_arg(amqp_table_entry_t *e, const char *key, amqp_bytes_t v) {
    e->key = amqp_cstring_bytes(key);
    e->value.kind = AMQP_FIELD_KIND_UTF8;
    e->value.value.bytes = v;
}

static void set_i64_arg(amqp_table_entry_t *e, const char *key, uint64_t v) {
    e->key = amqp_cstring_bytes(key);
    e->value.kind = AMQP_FIELD_KIND_I64;
    e->value.value.i64 = (int64_t)v;
}

/* Runs before every delayed publish: publishing does not count as use, but declaring restarts the
 * x-expires timer, so the queue always outlives the message. Returns 0 on success, 1 when the
 * broker refused, -1 when the connection failed. */
static int pub_declare_delay_queue_locked(
    OxideAmqpPublisher *pub, const RuntimeCAmqpPublish *req, const char *name, char *err, size_t err_cap
) {
    amqp_bytes_t exch = { req->exchange_len, (void *)(req->exchange ? req->exchange : "") };
    amqp_bytes_t rkey = { req->routing_key_len, (void *)(req->routing_key ? req->routing_key : "") };
    amqp_table_entry_t args[7];
    int n = 0;
    set_i64_arg(&args[n++], "x-message-ttl", req->delay_ms);
    set_i64_arg(&args[n++], "x-expires", req->delay_ms + DELAY_QUEUE_GRACE_MS);
    set_str_arg(&args[n++], "x-dead-letter-exchange", exch);
    set_str_arg(&args[n++], "x-dead-letter-routing-key", rkey);
    if (pub->queue_type == OXIDE_AMQP_QUEUE_QUORUM) {
        set_str_arg(&args[n++], "x-queue-type", amqp_cstring_bytes("quorum"));
        set_str_arg(&args[n++], "x-dead-letter-strategy", amqp_cstring_bytes("at-least-once"));
        set_str_arg(&args[n++], "x-overflow", amqp_cstring_bytes("reject-publish"));
    }
    amqp_table_t tbl = { n, args };
    amqp_queue_declare(pub->conn, 1, amqp_cstring_bytes(name), 0, 1, 0, 0, tbl);
    amqp_rpc_reply_t r = amqp_get_rpc_reply(pub->conn);
    if (r.reply_type == AMQP_RESPONSE_NORMAL) return 0;
    if (r.reply_type == AMQP_RESPONSE_SERVER_EXCEPTION && r.reply.id == AMQP_CHANNEL_CLOSE_METHOD && r.reply.decoded) {
        const amqp_channel_close_t *cl = (const amqp_channel_close_t *)r.reply.decoded;
        snprintf(err, err_cap, "AMQP delay queue declare refused: %.*s",
                 (int)(cl->reply_text.len > 180 ? 180 : cl->reply_text.len), (const char *)cl->reply_text.bytes);
        return 1;
    }
    snprintf(err, err_cap, "AMQP delay queue declare failed: %s",
             r.reply_type == AMQP_RESPONSE_LIBRARY_EXCEPTION ? amqp_error_string2(r.library_error) : "connection closed");
    return -1;
}

int oxide_amqp_publisher_publish(
    OxideAmqpPublisher *pub,
    const RuntimeCAmqpPublish *req,
    char *err_buf,
    size_t err_buf_cap,
    size_t *out_err_len
) {
    if (!pub || !req) {
        write_err_msg("AMQP publisher is not configured (set OXIDE_AMQP_URL)", err_buf, err_buf_cap, out_err_len);
        return 0;
    }

    char err[256] = {0};
    char delay_queue[256]; /* AMQP names are at most 255 bytes */
    if (req->delay_ms > 0) {
        const char *bad = NULL;
        if (req->delay_ms > DELAY_MAX_MS) bad = "AMQP delay is too long (maximum is about 49 days)";
        else if (delay_queue_name(pub, req, delay_queue, sizeof(delay_queue)) != 0) bad = "AMQP delay queue name is too long";
        if (bad) {
            atomic_fetch_add_explicit(&pub->publish_errors, 1, memory_order_relaxed);
            write_err_msg(bad, err_buf, err_buf_cap, out_err_len);
            return 0;
        }
    }
    pthread_mutex_lock(&pub->mu);

    int nacks = 0;
    for (int attempt = 0; attempt < 2; attempt++) {
        if (pub_ensure_connected_locked(pub, attempt > 0, err, sizeof(err)) != 0) {
            if (attempt == 1) {
                pthread_mutex_unlock(&pub->mu);
                atomic_fetch_add_explicit(&pub->publish_errors, 1, memory_order_relaxed);
                write_err_msg(err, err_buf, err_buf_cap, out_err_len);
                return 0;
            }
            continue;
        }

        if (req->delay_ms > 0) {
            int drc = pub_declare_delay_queue_locked(pub, req, delay_queue, err, sizeof(err));
            if (drc != 0) {
                pub_disconnect_locked(pub);
                if (drc < 0 && attempt == 0) continue;
                pthread_mutex_unlock(&pub->mu);
                atomic_fetch_add_explicit(&pub->publish_errors, 1, memory_order_relaxed);
                write_err_msg(err, err_buf, err_buf_cap, out_err_len);
                return 0;
            }
        }

        amqp_basic_properties_t props;
        memset(&props, 0, sizeof(props));
        props._flags = AMQP_BASIC_DELIVERY_MODE_FLAG;
        props.delivery_mode = (req->delivery_mode == 0) ? 2 : req->delivery_mode;

        if (req->content_type && req->content_type_len) {
            props._flags |= AMQP_BASIC_CONTENT_TYPE_FLAG;
            props.content_type.bytes = (void *)req->content_type;
            props.content_type.len = req->content_type_len;
        }
        if (req->content_encoding && req->content_encoding_len) {
            props._flags |= AMQP_BASIC_CONTENT_ENCODING_FLAG;
            props.content_encoding.bytes = (void *)req->content_encoding;
            props.content_encoding.len = req->content_encoding_len;
        }
        if (req->correlation_id && req->correlation_id_len) {
            props._flags |= AMQP_BASIC_CORRELATION_ID_FLAG;
            props.correlation_id.bytes = (void *)req->correlation_id;
            props.correlation_id.len = req->correlation_id_len;
        }
        if (req->reply_to && req->reply_to_len) {
            props._flags |= AMQP_BASIC_REPLY_TO_FLAG;
            props.reply_to.bytes = (void *)req->reply_to;
            props.reply_to.len = req->reply_to_len;
        }
        if (req->message_id && req->message_id_len) {
            props._flags |= AMQP_BASIC_MESSAGE_ID_FLAG;
            props.message_id.bytes = (void *)req->message_id;
            props.message_id.len = req->message_id_len;
        }
        if (req->message_type && req->message_type_len) {
            props._flags |= AMQP_BASIC_TYPE_FLAG;
            props.type.bytes = (void *)req->message_type;
            props.type.len = req->message_type_len;
        }
        if (req->app_id && req->app_id_len) {
            props._flags |= AMQP_BASIC_APP_ID_FLAG;
            props.app_id.bytes = (void *)req->app_id;
            props.app_id.len = req->app_id_len;
        }
        if (req->user_id && req->user_id_len) {
            props._flags |= AMQP_BASIC_USER_ID_FLAG;
            props.user_id.bytes = (void *)req->user_id;
            props.user_id.len = req->user_id_len;
        }
        if (req->expiration && req->expiration_len && req->delay_ms == 0) {
            props._flags |= AMQP_BASIC_EXPIRATION_FLAG;
            props.expiration.bytes = (void *)req->expiration;
            props.expiration.len = req->expiration_len;
        }
        if (req->timestamp > 0) {
            props._flags |= AMQP_BASIC_TIMESTAMP_FLAG;
            props.timestamp = req->timestamp;
        }
        if (req->priority > 0) {
            props._flags |= AMQP_BASIC_PRIORITY_FLAG;
            props.priority = req->priority;
        }

        amqp_table_entry_t *entries = NULL;
        if (req->headers && req->headers_len > 0) {
            entries = (amqp_table_entry_t *)calloc(req->headers_len, sizeof(amqp_table_entry_t));
            if (entries) {
                for (size_t i = 0; i < req->headers_len; i++) {
                    entries[i].key.bytes = (void *)req->headers[i].name;
                    entries[i].key.len = req->headers[i].name_len;
                    entries[i].value.kind = AMQP_FIELD_KIND_UTF8;
                    entries[i].value.value.bytes.bytes = (void *)req->headers[i].value;
                    entries[i].value.value.bytes.len = req->headers[i].value_len;
                }
                props._flags |= AMQP_BASIC_HEADERS_FLAG;
                props.headers.num_entries = (int)req->headers_len;
                props.headers.entries = entries;
            }
        }

        amqp_channel_t pub_chan = 1;
        if (!req->confirm) {
            if (!pub->unconfirmed_chan_open) {
                amqp_channel_open(pub->conn, 2);
                amqp_rpc_reply_t cr = amqp_get_rpc_reply(pub->conn);
                if (cr.reply_type != AMQP_RESPONSE_NORMAL) {
                    snprintf(err, sizeof(err), "AMQP publisher channel 2 open failed");
                    pub_disconnect_locked(pub);
                    if (attempt == 0) continue;
                    free(entries);
                    pthread_mutex_unlock(&pub->mu);
                    atomic_fetch_add_explicit(&pub->publish_errors, 1, memory_order_relaxed);
                    write_err_msg(err, err_buf, err_buf_cap, out_err_len);
                    return 0;
                }
                pub->unconfirmed_chan_open = 1;
            }
            pub_chan = 2;
        }

        amqp_bytes_t exch = { req->exchange_len, (void *)(req->exchange ? req->exchange : "") };
        amqp_bytes_t rkey = { req->routing_key_len, (void *)(req->routing_key ? req->routing_key : "") };
        amqp_bytes_t body = { req->body_len, (void *)(req->body ? (const void *)req->body : (const void *)"") };
        int mandatory = req->mandatory ? 1 : 0;
        if (req->delay_ms > 0) {
            exch = amqp_empty_bytes;
            rkey = amqp_cstring_bytes(delay_queue);
            mandatory = 1;
        }

        int rc = amqp_basic_publish(pub->conn, pub_chan, exch, rkey, mandatory, 0, &props, body);
        free(entries);

        if (rc != AMQP_STATUS_OK) {
            snprintf(err, sizeof(err), "AMQP basic.publish failed: %s", amqp_error_string2(rc));
            pub_disconnect_locked(pub);
            if (attempt == 0) continue;
            pthread_mutex_unlock(&pub->mu);
            atomic_fetch_add_explicit(&pub->publish_errors, 1, memory_order_relaxed);
            write_err_msg(err, err_buf, err_buf_cap, out_err_len);
            return 0;
        }

        if (req->confirm) {
            uint64_t deadline_ms = amqp_monotonic_ms() + pub->pub_timeout_secs * 1000ULL;
            amqp_frame_t frame;
            int confirmed = 0;
            int returned = 0;
            int nacked = 0;
            for (;;) {
                uint64_t now_ms = amqp_monotonic_ms();
                if (now_ms >= deadline_ms) {
                    snprintf(err, sizeof(err), "AMQP publisher confirm timed out");
                    pub_disconnect_locked(pub);
                    break;
                }
                uint64_t rem_ms = deadline_ms - now_ms;
                struct timeval tv;
                tv.tv_sec = (time_t)(rem_ms / 1000ULL);
                tv.tv_usec = (suseconds_t)((rem_ms % 1000ULL) * 1000ULL);
                int wrc = amqp_simple_wait_frame_noblock(pub->conn, &frame, &tv);
                if (wrc != AMQP_STATUS_OK) {
                    snprintf(err, sizeof(err), "AMQP publisher confirm wait failed: %s", amqp_error_string2(wrc));
                    pub_disconnect_locked(pub);
                    break;
                }
                if (frame.frame_type == AMQP_FRAME_METHOD) {
                    if (frame.payload.method.id == AMQP_BASIC_RETURN_METHOD && frame.channel == 1) {
                        /* Mandatory message matched no queue. The broker still acks it right after. */
                        const amqp_basic_return_t *ret = (const amqp_basic_return_t *)frame.payload.method.decoded;
                        returned = 1;
                        snprintf(err, sizeof(err), "AMQP message returned as unroutable (%u %.*s)",
                                 ret ? (unsigned)ret->reply_code : 0u,
                                 ret ? (int)(ret->reply_text.len > 128 ? 128 : ret->reply_text.len) : 0,
                                 ret ? (const char *)ret->reply_text.bytes : "");
                    } else if (frame.payload.method.id == AMQP_BASIC_ACK_METHOD) {
                        confirmed = !returned;
                        break;
                    } else if (frame.payload.method.id == AMQP_BASIC_NACK_METHOD) {
                        snprintf(err, sizeof(err), "AMQP broker NACKed published message");
                        nacked = 1;
                        break;
                    } else if (frame.payload.method.id == AMQP_CHANNEL_CLOSE_METHOD ||
                               frame.payload.method.id == AMQP_CONNECTION_CLOSE_METHOD) {
                        snprintf(err, sizeof(err), "AMQP broker closed channel/connection during publish");
                        pub_disconnect_locked(pub);
                        break;
                    }
                }
            }
            if (!confirmed) {
                if (attempt == 0 && !pub->connected) continue;
                if (nacked && req->delay_ms > 0 && nacks < DELAY_NACK_RETRIES) {
                    usleep(50000u << nacks++);
                    attempt--;
                    continue;
                }
                pthread_mutex_unlock(&pub->mu);
                atomic_fetch_add_explicit(&pub->publish_errors, 1, memory_order_relaxed);
                write_err_msg(err, err_buf, err_buf_cap, out_err_len);
                return 0;
            }
        }

        amqp_maybe_release_buffers(pub->conn);
        pub->last_used_ms = amqp_monotonic_ms();
        pthread_mutex_unlock(&pub->mu);
        atomic_fetch_add_explicit(&pub->published, 1, memory_order_relaxed);
        if (out_err_len) *out_err_len = 0;
        return 1;
    }

    pthread_mutex_unlock(&pub->mu);
    atomic_fetch_add_explicit(&pub->publish_errors, 1, memory_order_relaxed);
    write_err_msg(err[0] ? err : "AMQP publish failed", err_buf, err_buf_cap, out_err_len);
    return 0;
}

/* ==================== AMQP Consumer Supervisor ==================== */

struct OxideAmqpJob {
    struct OxideAmqpJob *next;
    uint64_t conn_epoch;
    uint64_t delivery_tag;
    int redelivered;
    uint64_t redelivery_count;

    char *queue; size_t queue_len;
    char *consumer_tag; size_t consumer_tag_len;
    char *exchange; size_t exchange_len;
    char *routing_key; size_t routing_key_len;
    uint8_t *body; size_t body_len;

    char *content_type; size_t content_type_len;
    char *content_encoding; size_t content_encoding_len;
    char *correlation_id; size_t correlation_id_len;
    char *reply_to; size_t reply_to_len;
    char *message_id; size_t message_id_len;
    char *message_type; size_t message_type_len;
    char *app_id; size_t app_id_len;
    char *user_id; size_t user_id_len;
    char *expiration; size_t expiration_len;
    uint64_t timestamp;
    uint8_t priority;
    uint8_t delivery_mode;

    RuntimeHeader *headers;
    size_t headers_len;
    char **hdr_owned_ptrs;
    size_t hdr_owned_count;

    /* Outcome filled by PHP worker on finish */
    int outcome;
};

static void amqp_job_free(OxideAmqpJob *j) {
    if (!j) return;
    free(j->queue);
    free(j->consumer_tag);
    free(j->exchange);
    free(j->routing_key);
    free(j->body);
    free(j->content_type);
    free(j->content_encoding);
    free(j->correlation_id);
    free(j->reply_to);
    free(j->message_id);
    free(j->message_type);
    free(j->app_id);
    free(j->user_id);
    free(j->expiration);
    for (size_t i = 0; i < j->hdr_owned_count; i++) free(j->hdr_owned_ptrs[i]);
    free(j->hdr_owned_ptrs);
    free(j->headers);
    free(j);
}

static char *field_value_to_str(const amqp_field_value_t *v, size_t *out_len) {
    char numbuf[64];
    switch (v->kind) {
        case AMQP_FIELD_KIND_UTF8:
        case AMQP_FIELD_KIND_BYTES:
            return dup_amqp_bytes(v->value.bytes, out_len);
        case AMQP_FIELD_KIND_BOOLEAN:
            snprintf(numbuf, sizeof(numbuf), "%s", v->value.boolean ? "true" : "false");
            break;
        case AMQP_FIELD_KIND_I8:  snprintf(numbuf, sizeof(numbuf), "%d", (int)v->value.i8); break;
        case AMQP_FIELD_KIND_U8:  snprintf(numbuf, sizeof(numbuf), "%u", (unsigned)v->value.u8); break;
        case AMQP_FIELD_KIND_I16: snprintf(numbuf, sizeof(numbuf), "%d", (int)v->value.i16); break;
        case AMQP_FIELD_KIND_U16: snprintf(numbuf, sizeof(numbuf), "%u", (unsigned)v->value.u16); break;
        case AMQP_FIELD_KIND_I32: snprintf(numbuf, sizeof(numbuf), "%d", (int)v->value.i32); break;
        case AMQP_FIELD_KIND_U32: snprintf(numbuf, sizeof(numbuf), "%u", (unsigned)v->value.u32); break;
        case AMQP_FIELD_KIND_I64: snprintf(numbuf, sizeof(numbuf), "%lld", (long long)v->value.i64); break;
        case AMQP_FIELD_KIND_U64:
        case AMQP_FIELD_KIND_TIMESTAMP:
            snprintf(numbuf, sizeof(numbuf), "%llu", (unsigned long long)v->value.u64); break;
        case AMQP_FIELD_KIND_F32: snprintf(numbuf, sizeof(numbuf), "%g", (double)v->value.f32); break;
        case AMQP_FIELD_KIND_F64: snprintf(numbuf, sizeof(numbuf), "%g", v->value.f64); break;
        default:
            *out_len = 0;
            return dup_str_or_empty("");
    }
    *out_len = strlen(numbuf);
    return dup_str_or_empty(numbuf);
}

static uint64_t extract_redelivery_count(const amqp_table_t *tbl, int redelivered) {
    uint64_t count = redelivered ? 1 : 0;
    for (int i = 0; i < tbl->num_entries; i++) {
        amqp_bytes_t k = tbl->entries[i].key;
        const amqp_field_value_t *v = &tbl->entries[i].value;
        if (k.len == 16 && strncasecmp((const char *)k.bytes, "x-delivery-count", 16) == 0) {
            uint64_t dc = 0;
            if (v->kind == AMQP_FIELD_KIND_I64 && v->value.i64 > 0) dc = (uint64_t)v->value.i64;
            else if (v->kind == AMQP_FIELD_KIND_U64) dc = v->value.u64;
            else if (v->kind == AMQP_FIELD_KIND_I32 && v->value.i32 > 0) dc = (uint64_t)v->value.i32;
            else if (v->kind == AMQP_FIELD_KIND_U32) dc = (uint64_t)v->value.u32;
            if (dc > count) count = dc;
        } else if (k.len == 7 && strncasecmp((const char *)k.bytes, "x-death", 7) == 0 && v->kind == AMQP_FIELD_KIND_ARRAY) {
            const amqp_array_t *arr = &v->value.array;
            for (int j = 0; j < arr->num_entries; j++) {
                if (arr->entries[j].kind == AMQP_FIELD_KIND_TABLE) {
                    const amqp_table_t *dt = &arr->entries[j].value.table;
                    for (int m = 0; m < dt->num_entries; m++) {
                        if (dt->entries[m].key.len == 5 && strncasecmp((const char *)dt->entries[m].key.bytes, "count", 5) == 0) {
                            const amqp_field_value_t *cv = &dt->entries[m].value;
                            uint64_t dc = 0;
                            if (cv->kind == AMQP_FIELD_KIND_I64 && cv->value.i64 > 0) dc = (uint64_t)cv->value.i64;
                            else if (cv->kind == AMQP_FIELD_KIND_U64) dc = cv->value.u64;
                            if (dc > count) count = dc;
                        }
                    }
                }
            }
        }
    }
    return count;
}

typedef struct {
    char **items;
    size_t count;
} StrList;

static StrList split_csv_c(const char *csv) {
    StrList out = {NULL, 0};
    if (!csv || !csv[0]) return out;
    const char *p = csv;
    while (*p) {
        const char *comma = strchr(p, ',');
        const char *end = comma ? comma : p + strlen(p);
        while (p < end && (*p == ' ' || *p == '\t')) p++;
        const char *e = end;
        while (e > p && (e[-1] == ' ' || e[-1] == '\t')) e--;
        if (e > p) {
            char **ni = (char **)realloc(out.items, (out.count + 1) * sizeof(char *));
            if (ni) {
                out.items = ni;
                size_t len = (size_t)(e - p);
                char *s = (char *)malloc(len + 1);
                if (s) { memcpy(s, p, len); s[len] = '\0'; }
                out.items[out.count++] = s;
            }
        }
        if (!comma) break;
        p = comma + 1;
    }
    return out;
}

static void str_list_free(StrList *l) {
    for (size_t i = 0; i < l->count; i++) free(l->items[i]);
    free(l->items);
    l->items = NULL;
    l->count = 0;
}

struct OxideAmqpConsumer {
    char *url;
    char redacted_url[512];
    StrList queues;
    char *consumer_tag;
    char *exchange;
    StrList routing_keys;
    char *dlx;
    uint16_t prefetch;
    uint16_t heartbeat_secs;
    uint64_t conn_timeout_secs;
    int declare_queue;
    int queue_type;
    int exchange_type;
    int on_error;
    int on_timeout;
    uint64_t max_redeliveries;
    uint64_t reconnect_min_ms;
    uint64_t reconnect_max_ms;
    uint64_t drain_timeout_secs;

    _Atomic int stopping;
    _Atomic int connected;
    uint64_t conn_epoch;
    pthread_t thread;
    int thread_started;
    int wake_fd; /* signalled when a delivery is finished or the consumer must stop */

    /* Pending deliveries -> PHP workers */
    pthread_mutex_t work_mu;
    pthread_cond_t work_cv;
    OxideAmqpJob *work_head;
    OxideAmqpJob *work_tail;

    /* Completed deliveries -> consumer thread for ack/nack/reject */
    pthread_mutex_t done_mu;
    OxideAmqpJob *done_head;
    OxideAmqpJob *done_tail;

    _Atomic uint64_t received;
    _Atomic uint64_t acked;
    _Atomic uint64_t nacked;
    _Atomic uint64_t requeued;
    _Atomic uint64_t rejected;
    _Atomic uint64_t errors;
    _Atomic uint64_t timeouts;
    _Atomic uint64_t poison_pills;
    _Atomic uint64_t reconnects;
    _Atomic uint64_t in_flight;
    _Atomic uint64_t ack_errors;
};

static void consumer_wake(OxideAmqpConsumer *c) {
    uint64_t one = 1;
    ssize_t rc = write(c->wake_fd, &one, sizeof(one));
    (void)rc; /* EAGAIN means a wakeup is already pending */
}

/* Sleep until the broker sends something or a worker finishes a delivery. With the prefetch window
 * full the broker is silent, so waiting on the socket alone would hold back finished acks. */
static void consumer_wait(OxideAmqpConsumer *c, amqp_connection_state_t conn) {
    struct pollfd fds[2] = {
        { .fd = amqp_get_sockfd(conn), .events = POLLIN },
        { .fd = c->wake_fd, .events = POLLIN },
    };
    if (poll(fds, 2, 100) > 0 && fds[1].revents) {
        uint64_t n;
        ssize_t rc = read(c->wake_fd, &n, sizeof(n));
        (void)rc;
    }
}

static void flush_completed_acks(OxideAmqpConsumer *c, amqp_connection_state_t conn) {
    pthread_mutex_lock(&c->done_mu);
    OxideAmqpJob *list = c->done_head;
    c->done_head = NULL;
    c->done_tail = NULL;
    pthread_mutex_unlock(&c->done_mu);

    while (list) {
        OxideAmqpJob *j = list;
        list = j->next;
        atomic_fetch_sub_explicit(&c->in_flight, 1, memory_order_relaxed);

        if (conn && j->conn_epoch == c->conn_epoch) {
            int act = j->outcome;
            int explicit_disp = 1;
            if (act == RUNTIME_AMQP_ERROR) {
                explicit_disp = 0;
                atomic_fetch_add_explicit(&c->errors, 1, memory_order_relaxed);
                act = (c->on_error == OXIDE_AMQP_POLICY_REQUEUE) ? RUNTIME_AMQP_REQUEUE :
                      (c->on_error == OXIDE_AMQP_POLICY_REJECT) ? RUNTIME_AMQP_REJECT : RUNTIME_AMQP_NACK;
            } else if (act == RUNTIME_AMQP_TIMEOUT) {
                explicit_disp = 0;
                atomic_fetch_add_explicit(&c->timeouts, 1, memory_order_relaxed);
                act = (c->on_timeout == OXIDE_AMQP_POLICY_REQUEUE) ? RUNTIME_AMQP_REQUEUE :
                      (c->on_timeout == OXIDE_AMQP_POLICY_REJECT) ? RUNTIME_AMQP_REJECT : RUNTIME_AMQP_NACK;
            }

            /* Poison-pill guard */
            if (c->max_redeliveries > 0 && j->redelivery_count >= c->max_redeliveries &&
                (act == RUNTIME_AMQP_REQUEUE || act == RUNTIME_AMQP_REJECT_REQUEUE)) {
                explicit_disp = 0;
                atomic_fetch_add_explicit(&c->poison_pills, 1, memory_order_relaxed);
                act = RUNTIME_AMQP_NACK;
            }

            int rc = 0;
            if (act == RUNTIME_AMQP_ACK) {
                rc = amqp_basic_ack(conn, 1, j->delivery_tag, 0);
                if (rc == 0) atomic_fetch_add_explicit(&c->acked, 1, memory_order_relaxed);
            } else if (act == RUNTIME_AMQP_REQUEUE) {
                rc = amqp_basic_nack(conn, 1, j->delivery_tag, 0, 1);
                if (rc == 0 && explicit_disp) atomic_fetch_add_explicit(&c->requeued, 1, memory_order_relaxed);
            } else if (act == RUNTIME_AMQP_REJECT) {
                rc = amqp_basic_reject(conn, 1, j->delivery_tag, 0);
                if (rc == 0 && explicit_disp) atomic_fetch_add_explicit(&c->rejected, 1, memory_order_relaxed);
            } else if (act == RUNTIME_AMQP_REJECT_REQUEUE) {
                rc = amqp_basic_reject(conn, 1, j->delivery_tag, 1);
                if (rc == 0 && explicit_disp) atomic_fetch_add_explicit(&c->requeued, 1, memory_order_relaxed);
            } else {
                rc = amqp_basic_nack(conn, 1, j->delivery_tag, 0, 0);
                if (rc == 0 && explicit_disp) atomic_fetch_add_explicit(&c->nacked, 1, memory_order_relaxed);
            }
            if (rc != 0) {
                atomic_fetch_add_explicit(&c->ack_errors, 1, memory_order_relaxed);
            }
        }
        amqp_job_free(j);
    }
}

static const char *exch_type_str(int t) {
    switch (t) {
        case OXIDE_AMQP_EXCH_DIRECT: return "direct";
        case OXIDE_AMQP_EXCH_FANOUT: return "fanout";
        case OXIDE_AMQP_EXCH_HEADERS: return "headers";
        default: return "topic";
    }
}

static void consumer_sleep_backoff(OxideAmqpConsumer *c, uint64_t *backoff_ms) {
    uint64_t slept = 0;
    while (slept < *backoff_ms && !atomic_load_explicit(&c->stopping, memory_order_acquire)) {
        usleep(50000);
        slept += 50;
    }
    *backoff_ms *= 2;
    if (*backoff_ms > c->reconnect_max_ms) *backoff_ms = c->reconnect_max_ms;
}

static void consumer_discard_stale_work(OxideAmqpConsumer *c, uint64_t dead_epoch) {
    pthread_mutex_lock(&c->work_mu);
    OxideAmqpJob *kept_head = NULL;
    OxideAmqpJob *kept_tail = NULL;
    OxideAmqpJob *cur = c->work_head;
    c->work_head = NULL;
    c->work_tail = NULL;
    while (cur) {
        OxideAmqpJob *nxt = cur->next;
        cur->next = NULL;
        if (cur->conn_epoch == dead_epoch) {
            atomic_fetch_sub_explicit(&c->in_flight, 1, memory_order_relaxed);
            amqp_job_free(cur);
        } else {
            if (kept_tail) kept_tail->next = cur;
            else kept_head = cur;
            kept_tail = cur;
        }
        cur = nxt;
    }
    c->work_head = kept_head;
    c->work_tail = kept_tail;
    pthread_mutex_unlock(&c->work_mu);
}

static void *consumer_thread_main(void *arg) {
    OxideAmqpConsumer *c = (OxideAmqpConsumer *)arg;
    uint64_t backoff_ms = c->reconnect_min_ms;

    while (!atomic_load_explicit(&c->stopping, memory_order_acquire)) {
        char err[256] = {0};
        amqp_connection_state_t conn = connect_amqp_url(c->url, c->heartbeat_secs, c->conn_timeout_secs, err, sizeof(err));
        if (!conn) {
            fprintf(stderr, "[oxide-amqp] connect to %s failed: %s (retrying in %llums)\n",
                    c->redacted_url, err, (unsigned long long)backoff_ms);
            consumer_sleep_backoff(c, &backoff_ms);
            continue;
        }

        amqp_channel_open(conn, 1);
        if (amqp_get_rpc_reply(conn).reply_type != AMQP_RESPONSE_NORMAL) {
            amqp_connection_close(conn, AMQP_REPLY_SUCCESS);
            amqp_destroy_connection(conn);
            consumer_sleep_backoff(c, &backoff_ms);
            continue;
        }

        amqp_basic_qos(conn, 1, 0, c->prefetch, 0);
        if (amqp_get_rpc_reply(conn).reply_type != AMQP_RESPONSE_NORMAL) {
            amqp_connection_close(conn, AMQP_REPLY_SUCCESS);
            amqp_destroy_connection(conn);
            consumer_sleep_backoff(c, &backoff_ms);
            continue;
        }

        if (c->declare_queue) {
            if (c->exchange && c->exchange[0]) {
                amqp_exchange_declare(conn, 1, amqp_cstring_bytes(c->exchange),
                                      amqp_cstring_bytes(exch_type_str(c->exchange_type)),
                                      0, 1, 0, 0, amqp_empty_table);
                amqp_get_rpc_reply(conn);
            }
            amqp_table_entry_t qargs[2];
            int qarg_n = 0;
            if (c->queue_type == OXIDE_AMQP_QUEUE_QUORUM) {
                qargs[qarg_n].key = amqp_cstring_bytes("x-queue-type");
                qargs[qarg_n].value.kind = AMQP_FIELD_KIND_UTF8;
                qargs[qarg_n].value.value.bytes = amqp_cstring_bytes("quorum");
                qarg_n++;
            }
            if (c->dlx && c->dlx[0]) {
                qargs[qarg_n].key = amqp_cstring_bytes("x-dead-letter-exchange");
                qargs[qarg_n].value.kind = AMQP_FIELD_KIND_UTF8;
                qargs[qarg_n].value.value.bytes = amqp_cstring_bytes(c->dlx);
                qarg_n++;
            }
            amqp_table_t qtbl = { qarg_n, qarg_n ? qargs : NULL };
            for (size_t i = 0; i < c->queues.count; i++) {
                amqp_queue_declare(conn, 1, amqp_cstring_bytes(c->queues.items[i]), 0, 1, 0, 0, qtbl);
                amqp_get_rpc_reply(conn);
                if (c->exchange && c->exchange[0]) {
                    if (c->routing_keys.count > 0) {
                        for (size_t k = 0; k < c->routing_keys.count; k++) {
                            amqp_queue_bind(conn, 1, amqp_cstring_bytes(c->queues.items[i]),
                                            amqp_cstring_bytes(c->exchange),
                                            amqp_cstring_bytes(c->routing_keys.items[k]),
                                            amqp_empty_table);
                            amqp_get_rpc_reply(conn);
                        }
                    } else {
                        amqp_queue_bind(conn, 1, amqp_cstring_bytes(c->queues.items[i]),
                                        amqp_cstring_bytes(c->exchange),
                                        amqp_cstring_bytes(c->queues.items[i]),
                                        amqp_empty_table);
                        amqp_get_rpc_reply(conn);
                    }
                }
            }
        }

        char **ctags = (char **)calloc(c->queues.count ? c->queues.count : 1, sizeof(char *));
        int ok_sub = 1;
        for (size_t i = 0; i < c->queues.count; i++) {
            char tagbuf[256];
            snprintf(tagbuf, sizeof(tagbuf), "%s-%zu", c->consumer_tag, i);
            ctags[i] = dup_str_or_empty(tagbuf);
            amqp_basic_consume(conn, 1, amqp_cstring_bytes(c->queues.items[i]),
                               amqp_cstring_bytes(tagbuf), 0, 0, 0, amqp_empty_table);
            if (amqp_get_rpc_reply(conn).reply_type != AMQP_RESPONSE_NORMAL) {
                ok_sub = 0;
                break;
            }
        }
        if (!ok_sub) {
            for (size_t i = 0; i < c->queues.count; i++) free(ctags[i]);
            free(ctags);
            amqp_connection_close(conn, AMQP_REPLY_SUCCESS);
            amqp_destroy_connection(conn);
            consumer_sleep_backoff(c, &backoff_ms);
            continue;
        }

        c->conn_epoch++;
        atomic_fetch_add_explicit(&c->reconnects, 1, memory_order_relaxed);
        backoff_ms = c->reconnect_min_ms;
        atomic_store_explicit(&c->connected, 1, memory_order_release);
        fprintf(stderr, "[oxide-amqp] connected to %s | queues=%zu | prefetch=%u\n",
                c->redacted_url, c->queues.count, (unsigned)c->prefetch);

        while (!atomic_load_explicit(&c->stopping, memory_order_acquire)) {
            flush_completed_acks(c, conn);

            amqp_envelope_t env;
            memset(&env, 0, sizeof(env));
            amqp_maybe_release_buffers(conn);
            struct timeval tv = {0, 0}; /* consumer_wait() does the waiting */
            amqp_rpc_reply_t res = amqp_consume_message(conn, &env, &tv, 0);
            if (res.reply_type == AMQP_RESPONSE_LIBRARY_EXCEPTION &&
                res.library_error == AMQP_STATUS_TIMEOUT) {
                consumer_wait(c, conn);
                continue;
            }
            if (res.reply_type != AMQP_RESPONSE_NORMAL) {
                fprintf(stderr, "[oxide-amqp] connection lost (reply_type=%d err=%d), reconnecting...\n",
                        (int)res.reply_type, (int)res.library_error);
                break;
            }

            OxideAmqpJob *job = (OxideAmqpJob *)calloc(1, sizeof(OxideAmqpJob));
            if (job) {
                job->conn_epoch = c->conn_epoch;
                job->delivery_tag = env.delivery_tag;
                job->redelivered = env.redelivered ? 1 : 0;

                /* Find queue name matching consumer_tag suffix */
                const char *qname = (c->queues.count > 0) ? c->queues.items[0] : "";
                for (size_t qi = 0; qi < c->queues.count; qi++) {
                    if (ctags[qi] && strlen(ctags[qi]) == env.consumer_tag.len &&
                        memcmp(ctags[qi], env.consumer_tag.bytes, env.consumer_tag.len) == 0) {
                        qname = c->queues.items[qi];
                        break;
                    }
                }
                job->queue = dup_str_or_empty(qname);
                job->queue_len = strlen(job->queue);
                job->consumer_tag = dup_amqp_bytes(env.consumer_tag, &job->consumer_tag_len);
                job->exchange = dup_amqp_bytes(env.exchange, &job->exchange_len);
                job->routing_key = dup_amqp_bytes(env.routing_key, &job->routing_key_len);
                if (env.message.body.len > 0) {
                    job->body = (uint8_t *)malloc(env.message.body.len);
                    if (job->body) {
                        memcpy(job->body, env.message.body.bytes, env.message.body.len);
                        job->body_len = env.message.body.len;
                    }
                }

                const amqp_basic_properties_t *p = &env.message.properties;
                if (p->_flags & AMQP_BASIC_CONTENT_TYPE_FLAG) job->content_type = dup_amqp_bytes(p->content_type, &job->content_type_len);
                if (p->_flags & AMQP_BASIC_CONTENT_ENCODING_FLAG) job->content_encoding = dup_amqp_bytes(p->content_encoding, &job->content_encoding_len);
                if (p->_flags & AMQP_BASIC_CORRELATION_ID_FLAG) job->correlation_id = dup_amqp_bytes(p->correlation_id, &job->correlation_id_len);
                if (p->_flags & AMQP_BASIC_REPLY_TO_FLAG) job->reply_to = dup_amqp_bytes(p->reply_to, &job->reply_to_len);
                if (p->_flags & AMQP_BASIC_MESSAGE_ID_FLAG) job->message_id = dup_amqp_bytes(p->message_id, &job->message_id_len);
                if (p->_flags & AMQP_BASIC_TYPE_FLAG) job->message_type = dup_amqp_bytes(p->type, &job->message_type_len);
                if (p->_flags & AMQP_BASIC_APP_ID_FLAG) job->app_id = dup_amqp_bytes(p->app_id, &job->app_id_len);
                if (p->_flags & AMQP_BASIC_USER_ID_FLAG) job->user_id = dup_amqp_bytes(p->user_id, &job->user_id_len);
                if (p->_flags & AMQP_BASIC_EXPIRATION_FLAG) job->expiration = dup_amqp_bytes(p->expiration, &job->expiration_len);
                if (p->_flags & AMQP_BASIC_TIMESTAMP_FLAG) job->timestamp = p->timestamp;
                if (p->_flags & AMQP_BASIC_PRIORITY_FLAG) job->priority = p->priority;
                if (p->_flags & AMQP_BASIC_DELIVERY_MODE_FLAG) job->delivery_mode = p->delivery_mode;

                if ((p->_flags & AMQP_BASIC_HEADERS_FLAG) && p->headers.num_entries > 0) {
                    job->redelivery_count = extract_redelivery_count(&p->headers, job->redelivered);
                    int ne = p->headers.num_entries;
                    job->headers = (RuntimeHeader *)calloc((size_t)ne, sizeof(RuntimeHeader));
                    job->hdr_owned_ptrs = (char **)calloc((size_t)ne * 2, sizeof(char *));
                    if (job->headers && job->hdr_owned_ptrs) {
                        for (int i = 0; i < ne; i++) {
                            size_t kl = 0, vl = 0;
                            char *ks = dup_amqp_bytes(p->headers.entries[i].key, &kl);
                            char *vs = field_value_to_str(&p->headers.entries[i].value, &vl);
                            job->hdr_owned_ptrs[job->hdr_owned_count++] = ks;
                            job->hdr_owned_ptrs[job->hdr_owned_count++] = vs;
                            job->headers[i].name = ks ? ks : "";
                            job->headers[i].name_len = kl;
                            job->headers[i].value = vs ? vs : "";
                            job->headers[i].value_len = vl;
                        }
                        job->headers_len = (size_t)ne;
                    }
                } else {
                    job->redelivery_count = job->redelivered ? 1 : 0;
                }

                atomic_fetch_add_explicit(&c->received, 1, memory_order_relaxed);
                atomic_fetch_add_explicit(&c->in_flight, 1, memory_order_relaxed);

                pthread_mutex_lock(&c->work_mu);
                if (c->work_tail) c->work_tail->next = job;
                else c->work_head = job;
                c->work_tail = job;
                pthread_cond_signal(&c->work_cv);
                pthread_mutex_unlock(&c->work_mu);
            }
            amqp_destroy_envelope(&env);
        }

        /* Graceful drain on stop: cancel consumers & flush in-flight acks up to drain_timeout */
        if (atomic_load_explicit(&c->stopping, memory_order_acquire)) {
            for (size_t i = 0; i < c->queues.count; i++) {
                if (ctags[i]) amqp_basic_cancel(conn, 1, amqp_cstring_bytes(ctags[i]));
            }
            uint64_t deadline_ms = c->drain_timeout_secs * 1000ULL;
            uint64_t waited = 0;
            while (atomic_load_explicit(&c->in_flight, memory_order_relaxed) > 0 && waited < deadline_ms) {
                flush_completed_acks(c, conn);
                if (atomic_load_explicit(&c->in_flight, memory_order_relaxed) == 0) break;
                usleep(25000);
                waited += 25;
            }
            flush_completed_acks(c, conn);
        }

        atomic_store_explicit(&c->connected, 0, memory_order_release);
        /* Discard unpopped deliveries from the dead channel epoch (broker already requeued them). */
        consumer_discard_stale_work(c, c->conn_epoch);
        for (size_t i = 0; i < c->queues.count; i++) free(ctags[i]);
        free(ctags);
        amqp_connection_close(conn, AMQP_REPLY_SUCCESS);
        amqp_destroy_connection(conn);
    }

    flush_completed_acks(c, NULL);
    return NULL;
}

OxideAmqpConsumer *oxide_amqp_consumer_create(const OxideAmqpConfig *cfg) {
    if (!cfg || !cfg->url || !cfg->url[0]) return NULL;
    OxideAmqpConsumer *c = (OxideAmqpConsumer *)calloc(1, sizeof(OxideAmqpConsumer));
    if (!c) return NULL;
    c->url = dup_str_or_empty(cfg->url);
    redact_url(cfg->url, c->redacted_url, sizeof(c->redacted_url));
    c->queues = split_csv_c(cfg->queues_csv);
    c->consumer_tag = dup_str_or_empty(cfg->consumer_tag && cfg->consumer_tag[0] ? cfg->consumer_tag : "oxidephp");
    c->exchange = dup_str_or_empty(cfg->exchange);
    c->routing_keys = split_csv_c(cfg->routing_keys_csv);
    c->dlx = dup_str_or_empty(cfg->dlx);
    c->prefetch = cfg->prefetch ? cfg->prefetch : 16;
    c->heartbeat_secs = cfg->heartbeat_secs;
    c->conn_timeout_secs = cfg->connection_timeout_secs ? cfg->connection_timeout_secs : 10;
    c->declare_queue = cfg->declare_queue;
    c->queue_type = cfg->queue_type;
    c->exchange_type = cfg->exchange_type;
    c->on_error = cfg->on_error;
    c->on_timeout = cfg->on_timeout;
    c->max_redeliveries = cfg->max_redeliveries;
    c->reconnect_min_ms = cfg->reconnect_min_ms ? cfg->reconnect_min_ms : 500;
    c->reconnect_max_ms = cfg->reconnect_max_ms ? cfg->reconnect_max_ms : 30000;
    c->drain_timeout_secs = cfg->drain_timeout_secs ? cfg->drain_timeout_secs : 25;

    pthread_mutex_init(&c->work_mu, NULL);
    pthread_cond_init(&c->work_cv, NULL);
    pthread_mutex_init(&c->done_mu, NULL);
    c->wake_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC); /* on failure acks wait for the 100 ms poll */
    return c;
}

int oxide_amqp_consumer_start(OxideAmqpConsumer *c) {
    if (!c) return -1;
    if (pthread_create(&c->thread, NULL, consumer_thread_main, c) != 0) return -1;
    c->thread_started = 1;
    return 0;
}

void oxide_amqp_consumer_stop(OxideAmqpConsumer *c) {
    if (!c) return;
    atomic_store_explicit(&c->stopping, 1, memory_order_release);
    pthread_mutex_lock(&c->work_mu);
    pthread_cond_broadcast(&c->work_cv);
    pthread_mutex_unlock(&c->work_mu);
    consumer_wake(c);
}

void oxide_amqp_consumer_destroy(OxideAmqpConsumer *c) {
    if (!c) return;
    oxide_amqp_consumer_stop(c);
    if (c->thread_started) {
        pthread_join(c->thread, NULL);
        c->thread_started = 0;
    }
    while (c->work_head) {
        OxideAmqpJob *j = c->work_head;
        c->work_head = j->next;
        amqp_job_free(j);
    }
    while (c->done_head) {
        OxideAmqpJob *j = c->done_head;
        c->done_head = j->next;
        amqp_job_free(j);
    }
    pthread_mutex_destroy(&c->work_mu);
    pthread_cond_destroy(&c->work_cv);
    pthread_mutex_destroy(&c->done_mu);
    if (c->wake_fd >= 0) close(c->wake_fd);
    str_list_free(&c->queues);
    str_list_free(&c->routing_keys);
    free(c->url);
    free(c->consumer_tag);
    free(c->exchange);
    free(c->dlx);
    free(c);
}

void oxide_amqp_consumer_stats(OxideAmqpConsumer *c, OxideAmqpStats *out) {
    memset(out, 0, sizeof(*out));
    if (!c) return;
    out->connected = atomic_load_explicit(&c->connected, memory_order_acquire);
    out->received = atomic_load_explicit(&c->received, memory_order_relaxed);
    out->acked = atomic_load_explicit(&c->acked, memory_order_relaxed);
    out->nacked = atomic_load_explicit(&c->nacked, memory_order_relaxed);
    out->requeued = atomic_load_explicit(&c->requeued, memory_order_relaxed);
    out->rejected = atomic_load_explicit(&c->rejected, memory_order_relaxed);
    out->errors = atomic_load_explicit(&c->errors, memory_order_relaxed);
    out->timeouts = atomic_load_explicit(&c->timeouts, memory_order_relaxed);
    out->poison_pills = atomic_load_explicit(&c->poison_pills, memory_order_relaxed);
    out->reconnects = atomic_load_explicit(&c->reconnects, memory_order_relaxed);
    out->in_flight = atomic_load_explicit(&c->in_flight, memory_order_relaxed);
    out->ack_errors = atomic_load_explicit(&c->ack_errors, memory_order_relaxed);
}

const char *oxide_amqp_consumer_redacted_url(OxideAmqpConsumer *c) {
    if (!c) return "";
    return c->redacted_url;
}

OxideAmqpJob *oxide_amqp_consumer_pop_job(OxideAmqpConsumer *c, RuntimeCAmqpDelivery *out) {
    if (!c || !out) return NULL;
    pthread_mutex_lock(&c->work_mu);
    while (!c->work_head && !atomic_load_explicit(&c->stopping, memory_order_acquire)) {
        pthread_cond_wait(&c->work_cv, &c->work_mu);
    }
    OxideAmqpJob *j = c->work_head;
    if (j) {
        c->work_head = j->next;
        if (!c->work_head) c->work_tail = NULL;
        j->next = NULL;
    }
    pthread_mutex_unlock(&c->work_mu);
    if (!j) return NULL;

    memset(out, 0, sizeof(*out));
    out->queue = j->queue ? j->queue : "";
    out->queue_len = j->queue_len;
    out->consumer_tag = j->consumer_tag ? j->consumer_tag : "";
    out->consumer_tag_len = j->consumer_tag_len;
    out->delivery_tag = j->delivery_tag;
    out->redelivered = j->redelivered;
    out->exchange = j->exchange ? j->exchange : "";
    out->exchange_len = j->exchange_len;
    out->routing_key = j->routing_key ? j->routing_key : "";
    out->routing_key_len = j->routing_key_len;
    out->body = j->body;
    out->body_len = j->body_len;
    out->headers = j->headers;
    out->headers_len = j->headers_len;
    out->content_type = j->content_type; out->content_type_len = j->content_type_len;
    out->content_encoding = j->content_encoding; out->content_encoding_len = j->content_encoding_len;
    out->correlation_id = j->correlation_id; out->correlation_id_len = j->correlation_id_len;
    out->reply_to = j->reply_to; out->reply_to_len = j->reply_to_len;
    out->message_id = j->message_id; out->message_id_len = j->message_id_len;
    out->message_type = j->message_type; out->message_type_len = j->message_type_len;
    out->app_id = j->app_id; out->app_id_len = j->app_id_len;
    out->user_id = j->user_id; out->user_id_len = j->user_id_len;
    out->expiration = j->expiration; out->expiration_len = j->expiration_len;
    out->timestamp = j->timestamp;
    out->priority = j->priority;
    out->delivery_mode = j->delivery_mode;
    return j;
}

void oxide_amqp_consumer_finish_job(
    OxideAmqpConsumer *c,
    OxideAmqpJob *job,
    int outcome,
    const char *err_msg,
    size_t err_len
) {
    (void)err_msg; (void)err_len;
    if (!job) return;
    if (!c) { amqp_job_free(job); return; }
    job->outcome = outcome;
    job->next = NULL;
    pthread_mutex_lock(&c->done_mu);
    if (c->done_tail) c->done_tail->next = job;
    else c->done_head = job;
    c->done_tail = job;
    pthread_mutex_unlock(&c->done_mu);
    consumer_wake(c);
}
