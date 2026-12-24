#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "sapi_bridge.h"
#include "oxide_log.h"

#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <signal.h>
#include <syslog.h>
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

/* Fiber event keys & values + $_FILES entry keys */
static zend_string *g_k_type = NULL;
static zend_string *g_k_request = NULL;
static zend_string *g_k_req_id = NULL;
static zend_string *g_k_io = NULL;
static zend_string *g_k_op_id = NULL;
static zend_string *g_k_ok = NULL;
static zend_string *g_k_result = NULL;
static zend_string *g_k_error = NULL;
static zend_string *g_k_name = NULL;
static zend_string *g_k_tmp_name = NULL;
static zend_string *g_k_size = NULL;

/* AMQP delivery & publish option keys */
static zend_string *g_k_queue = NULL;
static zend_string *g_k_consumer_tag = NULL;
static zend_string *g_k_delivery_tag = NULL;
static zend_string *g_k_redelivered = NULL;
static zend_string *g_k_exchange = NULL;
static zend_string *g_k_routing_key = NULL;
static zend_string *g_k_content_type = NULL;
static zend_string *g_k_content_encoding = NULL;
static zend_string *g_k_correlation_id = NULL;
static zend_string *g_k_reply_to = NULL;
static zend_string *g_k_message_id = NULL;
static zend_string *g_k_app_id = NULL;
static zend_string *g_k_user_id = NULL;
static zend_string *g_k_expiration = NULL;
static zend_string *g_k_timestamp = NULL;
static zend_string *g_k_priority = NULL;
static zend_string *g_k_delivery_mode = NULL;
static zend_string *g_k_action = NULL;
static zend_string *g_k_requeue = NULL;
static zend_string *g_k_mandatory = NULL;
static zend_string *g_k_confirm = NULL;

/* Common lowercase HTTP request header keys */
static zend_string *g_hdr_host = NULL;
static zend_string *g_hdr_accept = NULL;
static zend_string *g_hdr_user_agent = NULL;
static zend_string *g_hdr_accept_encoding = NULL;
static zend_string *g_hdr_accept_language = NULL;
static zend_string *g_hdr_connection = NULL;
static zend_string *g_hdr_content_type = NULL;
static zend_string *g_hdr_content_length = NULL;
static zend_string *g_hdr_cookie = NULL;
static zend_string *g_hdr_origin = NULL;
static zend_string *g_hdr_referer = NULL;
static zend_string *g_hdr_authorization = NULL;
static zend_string *g_hdr_cache_control = NULL;
static zend_string *g_hdr_if_none_match = NULL;
static zend_string *g_hdr_x_request_id = NULL;
static zend_string *g_hdr_traceparent = NULL;
static zend_string *g_hdr_tracestate = NULL;
static zend_string *g_hdr_x_forwarded_for = NULL;
static zend_string *g_hdr_x_forwarded_host = NULL;
static zend_string *g_hdr_x_forwarded_proto = NULL;
static zend_string *g_hdr_x_requested_with = NULL;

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
static zend_string *g_srv_http_accept_language = NULL;
static zend_string *g_srv_http_cookie = NULL;
static zend_string *g_srv_http_origin = NULL;
static zend_string *g_srv_http_referer = NULL;
static zend_string *g_srv_http_authorization = NULL;
static zend_string *g_srv_http_cache_control = NULL;
static zend_string *g_srv_http_if_none_match = NULL;
static zend_string *g_srv_http_x_request_id = NULL;
static zend_string *g_srv_http_traceparent = NULL;
static zend_string *g_srv_http_tracestate = NULL;
static zend_string *g_srv_http_x_forwarded_for = NULL;
static zend_string *g_srv_http_x_forwarded_host = NULL;
static zend_string *g_srv_http_x_forwarded_proto = NULL;
static zend_string *g_srv_http_x_requested_with = NULL;
static zend_string *g_srv_content_type = NULL;
static zend_string *g_srv_content_length = NULL;
static zend_string *g_srv_http_content_type = NULL;
static zend_string *g_srv_http_content_length = NULL;

/* Common immutable values */
static zend_string *g_v_get = NULL;
static zend_string *g_v_post = NULL;
static zend_string *g_v_put = NULL;
static zend_string *g_v_patch = NULL;
static zend_string *g_v_delete = NULL;
static zend_string *g_v_head = NULL;
static zend_string *g_v_options = NULL;
static zend_string *g_v_http11 = NULL;
static zend_string *g_v_localhost = NULL;
static zend_string *g_v_80 = NULL;
static zend_string *g_v_443 = NULL;
static zend_string *g_v_8080 = NULL;
static zend_string *g_v_http = NULL;
static zend_string *g_v_https = NULL;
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
    INIT_INTERNED(g_k_result, "result");
    INIT_INTERNED(g_k_error, "error");
    INIT_INTERNED(g_k_name, "name");
    INIT_INTERNED(g_k_tmp_name, "tmp_name");
    INIT_INTERNED(g_k_size, "size");

    INIT_INTERNED(g_k_queue, "queue");
    INIT_INTERNED(g_k_consumer_tag, "consumer_tag");
    INIT_INTERNED(g_k_delivery_tag, "delivery_tag");
    INIT_INTERNED(g_k_redelivered, "redelivered");
    INIT_INTERNED(g_k_exchange, "exchange");
    INIT_INTERNED(g_k_routing_key, "routing_key");
    INIT_INTERNED(g_k_content_type, "content_type");
    INIT_INTERNED(g_k_content_encoding, "content_encoding");
    INIT_INTERNED(g_k_correlation_id, "correlation_id");
    INIT_INTERNED(g_k_reply_to, "reply_to");
    INIT_INTERNED(g_k_message_id, "message_id");
    INIT_INTERNED(g_k_app_id, "app_id");
    INIT_INTERNED(g_k_user_id, "user_id");
    INIT_INTERNED(g_k_expiration, "expiration");
    INIT_INTERNED(g_k_timestamp, "timestamp");
    INIT_INTERNED(g_k_priority, "priority");
    INIT_INTERNED(g_k_delivery_mode, "delivery_mode");
    INIT_INTERNED(g_k_action, "action");
    INIT_INTERNED(g_k_requeue, "requeue");
    INIT_INTERNED(g_k_mandatory, "mandatory");
    INIT_INTERNED(g_k_confirm, "confirm");

    INIT_INTERNED(g_hdr_host, "host");
    INIT_INTERNED(g_hdr_accept, "accept");
    INIT_INTERNED(g_hdr_user_agent, "user-agent");
    INIT_INTERNED(g_hdr_accept_encoding, "accept-encoding");
    INIT_INTERNED(g_hdr_accept_language, "accept-language");
    INIT_INTERNED(g_hdr_connection, "connection");
    INIT_INTERNED(g_hdr_content_type, "content-type");
    INIT_INTERNED(g_hdr_content_length, "content-length");
    INIT_INTERNED(g_hdr_cookie, "cookie");
    INIT_INTERNED(g_hdr_origin, "origin");
    INIT_INTERNED(g_hdr_referer, "referer");
    INIT_INTERNED(g_hdr_authorization, "authorization");
    INIT_INTERNED(g_hdr_cache_control, "cache-control");
    INIT_INTERNED(g_hdr_if_none_match, "if-none-match");
    INIT_INTERNED(g_hdr_x_request_id, "x-request-id");
    INIT_INTERNED(g_hdr_traceparent, "traceparent");
    INIT_INTERNED(g_hdr_tracestate, "tracestate");
    INIT_INTERNED(g_hdr_x_forwarded_for, "x-forwarded-for");
    INIT_INTERNED(g_hdr_x_forwarded_host, "x-forwarded-host");
    INIT_INTERNED(g_hdr_x_forwarded_proto, "x-forwarded-proto");
    INIT_INTERNED(g_hdr_x_requested_with, "x-requested-with");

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
    INIT_INTERNED(g_srv_http_accept_language, "HTTP_ACCEPT_LANGUAGE");
    INIT_INTERNED(g_srv_http_cookie, "HTTP_COOKIE");
    INIT_INTERNED(g_srv_http_origin, "HTTP_ORIGIN");
    INIT_INTERNED(g_srv_http_referer, "HTTP_REFERER");
    INIT_INTERNED(g_srv_http_authorization, "HTTP_AUTHORIZATION");
    INIT_INTERNED(g_srv_http_cache_control, "HTTP_CACHE_CONTROL");
    INIT_INTERNED(g_srv_http_if_none_match, "HTTP_IF_NONE_MATCH");
    INIT_INTERNED(g_srv_http_x_request_id, "HTTP_X_REQUEST_ID");
    INIT_INTERNED(g_srv_http_traceparent, "HTTP_TRACEPARENT");
    INIT_INTERNED(g_srv_http_tracestate, "HTTP_TRACESTATE");
    INIT_INTERNED(g_srv_http_x_forwarded_for, "HTTP_X_FORWARDED_FOR");
    INIT_INTERNED(g_srv_http_x_forwarded_host, "HTTP_X_FORWARDED_HOST");
    INIT_INTERNED(g_srv_http_x_forwarded_proto, "HTTP_X_FORWARDED_PROTO");
    INIT_INTERNED(g_srv_http_x_requested_with, "HTTP_X_REQUESTED_WITH");
    INIT_INTERNED(g_srv_content_type, "CONTENT_TYPE");
    INIT_INTERNED(g_srv_content_length, "CONTENT_LENGTH");
    INIT_INTERNED(g_srv_http_content_type, "HTTP_CONTENT_TYPE");
    INIT_INTERNED(g_srv_http_content_length, "HTTP_CONTENT_LENGTH");

    INIT_INTERNED(g_v_get, "GET");
    INIT_INTERNED(g_v_post, "POST");
    INIT_INTERNED(g_v_put, "PUT");
    INIT_INTERNED(g_v_patch, "PATCH");
    INIT_INTERNED(g_v_delete, "DELETE");
    INIT_INTERNED(g_v_head, "HEAD");
    INIT_INTERNED(g_v_options, "OPTIONS");
    INIT_INTERNED(g_v_http11, "HTTP/1.1");
    INIT_INTERNED(g_v_localhost, "localhost");
    INIT_INTERNED(g_v_80, "80");
    INIT_INTERNED(g_v_443, "443");
    INIT_INTERNED(g_v_8080, "8080");
    INIT_INTERNED(g_v_http, "http");
    INIT_INTERNED(g_v_https, "https");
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
            if (name[0] == 'o' && memcmp(name, "origin", 6) == 0) return g_hdr_origin;
            break;
        case 7:
            if (memcmp(name, "referer", 7) == 0) return g_hdr_referer;
            break;
        case 10:
            if (name[0] == 'u' && memcmp(name, "user-agent", 10) == 0) return g_hdr_user_agent;
            if (name[0] == 'c' && memcmp(name, "connection", 10) == 0) return g_hdr_connection;
            if (name[0] == 't' && memcmp(name, "tracestate", 10) == 0) return g_hdr_tracestate;
            break;
        case 11:
            if (memcmp(name, "traceparent", 11) == 0) return g_hdr_traceparent;
            break;
        case 12:
            if (name[0] == 'c' && memcmp(name, "content-type", 12) == 0) return g_hdr_content_type;
            if (name[0] == 'x' && memcmp(name, "x-request-id", 12) == 0) return g_hdr_x_request_id;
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
            if (name[0] == 'a') {
                if (memcmp(name, "accept-encoding", 15) == 0) return g_hdr_accept_encoding;
                if (memcmp(name, "accept-language", 15) == 0) return g_hdr_accept_language;
            } else if (name[0] == 'x' && memcmp(name, "x-forwarded-for", 15) == 0) {
                return g_hdr_x_forwarded_for;
            }
            break;
        case 16:
            if (name[0] == 'x') {
                if (memcmp(name, "x-forwarded-host", 16) == 0) return g_hdr_x_forwarded_host;
                if (memcmp(name, "x-requested-with", 16) == 0) return g_hdr_x_requested_with;
            }
            break;
        case 17:
            if (memcmp(name, "x-forwarded-proto", 17) == 0) return g_hdr_x_forwarded_proto;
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
                if (memcmp(name, "HTTP_ORIGIN", 11) == 0) return g_srv_http_origin;
            }
            break;
        case 12:
            if (name[0] == 'Q' && memcmp(name, "QUERY_STRING", 12) == 0) return g_srv_query_string;
            if (name[0] == 'C' && memcmp(name, "CONTENT_TYPE", 12) == 0) return g_srv_content_type;
            if (name[0] == 'H' && memcmp(name, "HTTP_REFERER", 12) == 0) return g_srv_http_referer;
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
                if (memcmp(name, "HTTP_TRACESTATE", 15) == 0) return g_srv_http_tracestate;
            }
            break;
        case 16:
            if (memcmp(name, "HTTP_TRACEPARENT", 16) == 0) return g_srv_http_traceparent;
            break;
        case 17:
            if (name[0] == 'H') {
                if (memcmp(name, "HTTP_X_REQUEST_ID", 17) == 0) return g_srv_http_x_request_id;
                if (memcmp(name, "HTTP_CONTENT_TYPE", 17) == 0) return g_srv_http_content_type;
            }
            break;
        case 18:
            if (name[0] == 'H') {
                if (memcmp(name, "HTTP_AUTHORIZATION", 18) == 0) return g_srv_http_authorization;
                if (memcmp(name, "HTTP_CACHE_CONTROL", 18) == 0) return g_srv_http_cache_control;
                if (memcmp(name, "HTTP_IF_NONE_MATCH", 18) == 0) return g_srv_http_if_none_match;
            }
            break;
        case 19:
            if (memcmp(name, "HTTP_CONTENT_LENGTH", 19) == 0) return g_srv_http_content_length;
            break;
        case 20:
            if (name[0] == 'H') {
                if (memcmp(name, "HTTP_ACCEPT_ENCODING", 20) == 0) return g_srv_http_accept_encoding;
                if (memcmp(name, "HTTP_ACCEPT_LANGUAGE", 20) == 0) return g_srv_http_accept_language;
                if (memcmp(name, "HTTP_X_FORWARDED_FOR", 20) == 0) return g_srv_http_x_forwarded_for;
            }
            break;
        case 21:
            if (name[0] == 'H') {
                if (memcmp(name, "HTTP_X_FORWARDED_HOST", 21) == 0) return g_srv_http_x_forwarded_host;
                if (memcmp(name, "HTTP_X_REQUESTED_WITH", 21) == 0) return g_srv_http_x_requested_with;
            }
            break;
        case 22:
            if (memcmp(name, "HTTP_X_FORWARDED_PROTO", 22) == 0) return g_srv_http_x_forwarded_proto;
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
        case 2:
            if (memcmp(val, "80", 2) == 0) { ZVAL_INTERNED_STR(zv, g_v_80); return; }
            break;
        case 3:
            if (memcmp(val, "GET", 3) == 0) { ZVAL_INTERNED_STR(zv, g_v_get); return; }
            if (memcmp(val, "PUT", 3) == 0) { ZVAL_INTERNED_STR(zv, g_v_put); return; }
            if (memcmp(val, "443", 3) == 0) { ZVAL_INTERNED_STR(zv, g_v_443); return; }
            if (memcmp(val, "*/*", 3) == 0) { ZVAL_INTERNED_STR(zv, g_v_star_star); return; }
            break;
        case 4:
            if (memcmp(val, "POST", 4) == 0) { ZVAL_INTERNED_STR(zv, g_v_post); return; }
            if (memcmp(val, "HEAD", 4) == 0) { ZVAL_INTERNED_STR(zv, g_v_head); return; }
            if (memcmp(val, "8080", 4) == 0) { ZVAL_INTERNED_STR(zv, g_v_8080); return; }
            if (memcmp(val, "http", 4) == 0) { ZVAL_INTERNED_STR(zv, g_v_http); return; }
            if (memcmp(val, "zstd", 4) == 0) { ZVAL_INTERNED_STR(zv, g_v_zstd); return; }
            if (memcmp(val, "gzip", 4) == 0) { ZVAL_INTERNED_STR(zv, g_v_gzip); return; }
            break;
        case 5:
            if (memcmp(val, "PATCH", 5) == 0) { ZVAL_INTERNED_STR(zv, g_v_patch); return; }
            if (memcmp(val, "https", 5) == 0) { ZVAL_INTERNED_STR(zv, g_v_https); return; }
            if (memcmp(val, "close", 5) == 0) { ZVAL_INTERNED_STR(zv, g_v_close); return; }
            break;
        case 6:
            if (memcmp(val, "DELETE", 6) == 0) { ZVAL_INTERNED_STR(zv, g_v_delete); return; }
            break;
        case 7:
            if (memcmp(val, "OPTIONS", 7) == 0) { ZVAL_INTERNED_STR(zv, g_v_options); return; }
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

#define MAX_WATCHDOG_SLOTS 1024

typedef struct {
    int occupied;
    _Atomic uint64_t deadline_ms;
    pthread_t tid;
    zend_atomic_bool *eg_timed_out;
    zend_atomic_bool *eg_vm_interrupt;
    atomic_int *tls_timed_out;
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
                        atomic_store_explicit(s->tls_timed_out, 1, memory_order_release);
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

static WatchdogSlot *watchdog_register_worker(atomic_int *tls_timed_out) {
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
    void *host_ctx;
    const RuntimeHostCallbacks *callbacks;
    WatchdogSlot *watchdog_slot;
    int should_recycle;
    int shutting_down;
    int stream_active;
    int stream_failed_writes; /* output attempts since the client disconnected */
    int response_sent;
    int in_request;
    atomic_int timed_out;
    uint64_t armed_ms;          /* When the current timeout window started (0 = not armed) */
    uint64_t request_timeout_secs;
    int expose_errors;
    zend_ini_entry *ini_max_exec;  /* max_execution_time of this thread */
    int php_timer_checked;         /* reset_php_timer() ran since the script started */

    /* Cached Illuminate\Http\Request class entry for this worker */
    zend_class_entry *laravel_req_ce;

    /* Fallback output buffer if PHP handler echoes instead of returning array */
    char *out_buf;
    size_t out_len;
    size_t out_cap;
    int capture_output;

    /* Last AMQP publish error message for oxide_amqp_last_error() */
    char amqp_last_error[512];
    size_t amqp_last_error_len;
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
                /* First 10 CGI SERVER keys pushed by the host are guaranteed unique */
                if (i < 10) {
                    zend_hash_add_new(ht, ikey, &zv);
                } else {
                    zend_hash_update(ht, ikey, &zv);
                }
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
        w->host_ctx,
        status,
        &hdr,
        1,
        (const uint8_t *)msg,
        len
    );
}

static inline void report_request_event(WorkerTls *w, int kind) {
    if (w->callbacks && w->callbacks->request_event) w->callbacks->request_event(w->host_ctx, kind);
}

static void dispatch_retval_response(WorkerTls *w, zval *retval);

static void handle_php_exception(WorkerTls *w, const char *context) {
    zend_object *ex = EG(exception);
    if (ex && zend_is_unwind_exit(ex)) {
        /* exit() / die() / dd(): not an error. End the request with whatever was echoed so far. */
        zend_clear_exception();
        zval none;
        ZVAL_NULL(&none);
        dispatch_retval_response(w, &none);
        return;
    }
    report_request_event(w, RUNTIME_REQ_PHP_ERROR);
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
            w->callbacks->log_message(w->host_ctx, OXIDE_LOG_ERROR, log_buf, out_n);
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

/* After an out-of-memory error, recent PHP versions unwind with an exception instead of a bailout and
 * then refuse every further call until php_request_shutdown(). Such a worker must be recycled. */
static inline bool executor_is_dead(void) {
#ifdef ZEND_HAS_OOM
    if (ZEND_HAS_OOM()) return true;
#endif
    return !EG(active);
}

/* Call inside zend_try, right after running a handler: takes the same path as a classic fatal error. */
static inline void bailout_if_executor_is_dead(void) {
    if (UNEXPECTED(executor_is_dead())) {
        if (EG(exception)) zend_clear_exception();
        zend_bailout();
    }
}

/* PHP's own execution timer must not outlive a request on a persistent worker: set_time_limit() (or a
 * max_execution_time ini value) would otherwise kill whatever runs when it expires. Request timeouts
 * are the watchdog's job. */
static void reset_php_timer(WorkerTls *w, bool force) {
    if (EXPECTED(!force && !(w->ini_max_exec && w->ini_max_exec->modified))) return;
    if (w->ini_max_exec && w->ini_max_exec->modified) {
        zend_restore_ini_entry(w->ini_max_exec->name, ZEND_INI_STAGE_RUNTIME);
    }
    zend_unset_timeout();
    zend_atomic_bool_store(&EG(timed_out), false);
    EG(timeout_seconds) = (zend_long)w->request_timeout_secs; /* only used in the error message */
}

static inline bool worker_timed_out(const WorkerTls *w) {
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
    if (w && w->request_timeout_secs > 0 && w->armed_ms > 0) {
        uint64_t now = atomic_load_explicit(&g_watchdog_now_ms, memory_order_relaxed);
        if (now >= w->armed_ms && (now - w->armed_ms) + 150 >= w->request_timeout_secs * 1000ULL) {
            return true;
        }
    }
    return false;
}

static inline void arm_request_timeout(WorkerTls *w) {
    if (!w || w->request_timeout_secs == 0) {
        return;
    }
    uint64_t now = atomic_load_explicit(&g_watchdog_now_ms, memory_order_relaxed);
    if (w->watchdog_slot) {
        atomic_store_explicit(
            &w->watchdog_slot->deadline_ms,
            now + w->request_timeout_secs * 1000ULL,
            memory_order_release
        );
    }
    w->armed_ms = now;
}

static inline void disarm_request_timeout(WorkerTls *w) {
    if (!w) return;
    if (w->watchdog_slot) {
        uint64_t prev = atomic_exchange_explicit(&w->watchdog_slot->deadline_ms, 0, memory_order_acq_rel);
        if (UNEXPECTED(prev == 0 && w->armed_ms > 0)) {
            /* The watchdog fired just as the work finished. Wait until it is done raising flags, then
             * drop them so that they cannot abort the next request instead. */
            pthread_mutex_lock(&g_watchdog_mu);
            pthread_mutex_unlock(&g_watchdog_mu);
            zend_atomic_bool_store(&EG(timed_out), false);
        }
    }
    w->armed_ms = 0;
}

typedef struct {
    RuntimeHeader stack[32];
    RuntimeHeader *items;
    size_t len;
    size_t cap;
    zend_string *tmp_vals[64];
    size_t tmp_vals_len;
} ExtractedHeaders;

static void extracted_headers_push(ExtractedHeaders *out, zend_string *key, zval *val) {
    if (out->len >= out->cap) {
        size_t next_cap = out->cap * 2;
        RuntimeHeader *grown = (RuntimeHeader *)malloc(next_cap * sizeof(RuntimeHeader));
        if (!grown) {
            return;
        }
        memcpy(grown, out->items, out->len * sizeof(RuntimeHeader));
        if (out->items != out->stack) {
            free(out->items);
        }
        out->items = grown;
        out->cap = next_cap;
    }
    if (Z_TYPE_P(val) == IS_STRING) {
        out->items[out->len].name = ZSTR_VAL(key);
        out->items[out->len].name_len = ZSTR_LEN(key);
        out->items[out->len].value = Z_STRVAL_P(val);
        out->items[out->len].value_len = Z_STRLEN_P(val);
        out->len++;
    } else if (out->tmp_vals_len < 64) {
        zend_string *s = zval_get_string(val);
        out->tmp_vals[out->tmp_vals_len++] = s;
        out->items[out->len].name = ZSTR_VAL(key);
        out->items[out->len].name_len = ZSTR_LEN(key);
        out->items[out->len].value = ZSTR_VAL(s);
        out->items[out->len].value_len = ZSTR_LEN(s);
        out->len++;
    }
}

static void extract_php_headers(HashTable *hdr_ht, ExtractedHeaders *out) {
    out->items = out->stack;
    out->len = 0;
    out->cap = 32;
    out->tmp_vals_len = 0;

    if (!hdr_ht) {
        return;
    }
    zend_string *key;
    zval *val;
    ZEND_HASH_FOREACH_STR_KEY_VAL(hdr_ht, key, val) {
        if (!key) {
            continue;
        }
        if (Z_TYPE_P(val) == IS_ARRAY) {
            zval *item;
            ZEND_HASH_FOREACH_VAL(Z_ARRVAL_P(val), item) {
                extracted_headers_push(out, key, item);
            } ZEND_HASH_FOREACH_END();
        } else {
            extracted_headers_push(out, key, val);
        }
    } ZEND_HASH_FOREACH_END();
}

static void free_extracted_headers(ExtractedHeaders *out) {
    for (size_t i = 0; i < out->tmp_vals_len; i++) {
        zend_string_release(out->tmp_vals[i]);
    }
    if (out->items != out->stack) {
        free(out->items);
    }
}

static void dispatch_retval_response(WorkerTls *w, zval *retval) {
    if (w->stream_active) {
        if (w->callbacks->finish_stream) {
            w->callbacks->finish_stream(w->host_ctx, 1);
        }
        w->stream_active = 0;
        return;
    }

    if (w->response_sent) {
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

        ExtractedHeaders eh;
        zval *z_headers = zend_hash_find(ht, g_k_headers);
        extract_php_headers((z_headers && Z_TYPE_P(z_headers) == IS_ARRAY) ? Z_ARRVAL_P(z_headers) : NULL, &eh);

        w->callbacks->send_response(
            w->host_ctx,
            status,
            eh.items,
            eh.len,
            body,
            body_len
        );

        free_extracted_headers(&eh);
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
            w->host_ctx,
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
        w->host_ctx,
        status,
        &hdr,
        1,
        (const uint8_t *)(w->out_buf ? w->out_buf : ""),
        w->out_len
    );
}

/* Our entries carry no value (the C host owns and unlinks the temp files), so PHP must never get to
 * walk this table itself during request shutdown. */
static void release_uploaded_files_hash(void) {
    if (SG(rfc1867_uploaded_files)) {
        zend_hash_destroy(SG(rfc1867_uploaded_files));
        FREE_HASHTABLE(SG(rfc1867_uploaded_files));
        SG(rfc1867_uploaded_files) = NULL;
    }
}

static int run_post_request_housekeeping(WorkerTls *w, int bailed_out) {
    if (w->stream_active) {
        if (w->callbacks->finish_stream) {
            w->callbacks->finish_stream(w->host_ctx, 0);
        }
        w->stream_active = 0;
    }
    /* The next request on this worker starts with a connected client again */
    PG(connection_status) = PHP_CONNECTION_NORMAL;

    release_uploaded_files_hash();

    size_t mem_bytes = zend_memory_usage(false);
    int flags = w->callbacks->after_request(w->host_ctx, mem_bytes);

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

static void build_c_request_array(zval *req_arr, const RuntimeCRequest *creq);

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
    reset_php_timer(w, !w->php_timer_checked);
    w->php_timer_checked = 1;
    int has_req = w->callbacks->next_request(w->host_ctx, 0, &creq);
    if (!has_req) {
        w->shutting_down = 1;
        RETURN_FALSE;
    }

    zval req_arr;
    build_c_request_array(&req_arr, &creq);

    worker_out_reset(w);
    w->stream_active = 0;
    w->response_sent = 0;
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
    arm_request_timeout(w);
    zend_try {
        int call_rc = zend_call_function(&fci, &fcc);
        bailout_if_executor_is_dead();
        if (call_rc == FAILURE) {
            send_error_response(w, 500, "Internal Server Error", 21);
        } else if (EG(exception)) {
            handle_php_exception(w, "PHP request handler");
        } else {
            dispatch_retval_response(w, &retval);
        }
    } zend_catch {
        bailed_out = 1;
        report_request_event(w, worker_timed_out(w) ? RUNTIME_REQ_TIMED_OUT : RUNTIME_REQ_PHP_ERROR);
        if (worker_timed_out(w)) {
            if (w->callbacks && w->callbacks->log_message) {
                w->callbacks->log_message(w->host_ctx, OXIDE_LOG_ERROR, "PHP request execution timed out", 31);
            }
            if (!w->response_sent && !w->stream_active) {
                send_error_response(w, 504, "Gateway Timeout", 15);
            }
        } else {
            if (w->callbacks && w->callbacks->log_message) {
                w->callbacks->log_message(w->host_ctx, OXIDE_LOG_ERROR, "PHP worker fatal bailout", 24);
            }
            if (!w->response_sent && !w->stream_active) {
                send_error_response(w, 500, "Internal Server Error", 21);
            }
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
    reset_php_timer(w, !w->php_timer_checked);
    w->php_timer_checked = 1;
    int has_req = w->callbacks->next_request(w->host_ctx, 1, &creq);
    if (!has_req) {
        w->shutting_down = 1;
        RETURN_FALSE;
    }

    zval req_obj;
    ZVAL_UNDEF(&req_obj);

    worker_out_reset(w);
    w->stream_active = 0;
    w->response_sent = 0;
    w->capture_output = 1;
    SG(sapi_headers).http_response_code = 200;

    zval retval;
    ZVAL_UNDEF(&retval);

    int bailed_out = 0;
    w->timed_out = 0;
    w->in_request = 1;
    arm_request_timeout(w);
    zend_try {
        if (!hydrate_laravel_request_obj(w, &creq, &req_obj)) {
            handle_php_exception(w, "Laravel request hydration");
        } else {
            fci.retval = &retval;
            fci.param_count = 1;
            fci.params = &req_obj;

            int call_rc = zend_call_function(&fci, &fcc);
            bailout_if_executor_is_dead();
            if (call_rc == FAILURE) {
                send_error_response(w, 500, "Internal Server Error", 21);
            } else if (EG(exception)) {
                handle_php_exception(w, "Laravel request handler");
            } else {
                dispatch_retval_response(w, &retval);
            }
        }
    } zend_catch {
        bailed_out = 1;
        report_request_event(w, worker_timed_out(w) ? RUNTIME_REQ_TIMED_OUT : RUNTIME_REQ_PHP_ERROR);
        if (worker_timed_out(w)) {
            if (w->callbacks && w->callbacks->log_message) {
                w->callbacks->log_message(w->host_ctx, OXIDE_LOG_ERROR, "Laravel request execution timed out", 35);
            }
            if (!w->response_sent && !w->stream_active) {
                send_error_response(w, 504, "Gateway Timeout", 15);
            }
        } else {
            if (w->callbacks && w->callbacks->log_message) {
                w->callbacks->log_message(w->host_ctx, OXIDE_LOG_ERROR, "PHP worker fatal bailout", 24);
            }
            if (!w->response_sent && !w->stream_active) {
                send_error_response(w, 500, "Internal Server Error", 21);
            }
        }
    } zend_end_try();
    disarm_request_timeout(w);
    w->in_request = 0;

    w->capture_output = 0;
    zval_ptr_dtor(&retval);
    zval_ptr_dtor(&req_obj);

    RETURN_BOOL(run_post_request_housekeeping(w, bailed_out));
}

/* -------- PHP Extension: runtime_send_response (Early Flush before cleanup) -------- */

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_send_response, 0, 0, _IS_BOOL, 0)
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, status, IS_LONG, 0, "200")
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, headers, IS_ARRAY, 0, "[]")
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, body, IS_STRING, 0, "\"\"")
ZEND_END_ARG_INFO()

static PHP_FUNCTION(runtime_send_response) {
    zend_long status = 200;
    HashTable *hdr_ht = NULL;
    char *body = "";
    size_t body_len = 0;

    ZEND_PARSE_PARAMETERS_START(0, 3)
        Z_PARAM_OPTIONAL
        Z_PARAM_LONG(status)
        Z_PARAM_ARRAY_HT(hdr_ht)
        Z_PARAM_STRING(body, body_len)
    ZEND_PARSE_PARAMETERS_END();

    WorkerTls *w = t_worker;
    if (!w || !w->callbacks || !w->callbacks->send_response || w->stream_active || w->response_sent) {
        RETURN_FALSE;
    }

    if (status < 100 || status > 599) {
        status = 200;
    }

    ExtractedHeaders eh;
    extract_php_headers(hdr_ht, &eh);

    w->callbacks->send_response(
        w->host_ctx,
        (uint16_t)status,
        eh.items,
        eh.len,
        (const uint8_t *)body,
        body_len
    );
    free_extracted_headers(&eh);

    w->response_sent = 1;
    RETURN_TRUE;
}

/* Scripts that echo in an endless loop and never look at connection_aborted() are stopped after this
 * many writes to a client that is gone (unless ignore_user_abort is on, as with other SAPIs). */
#define STREAM_ABORT_GRACE_WRITES 16

/* Send stream output. Each chunk restarts the request timeout: a stream may run for as long as it
 * keeps producing, but not hang. Returns false once the client has disconnected. */
static bool stream_send(WorkerTls *w, const char *data, size_t len) {
    if (PG(connection_status) & PHP_CONNECTION_ABORTED) {
        w->stream_failed_writes++;
        return false;
    }
    if (!w->callbacks->send_chunk(w->host_ctx, (const uint8_t *)data, len)) {
        PG(connection_status) = PHP_CONNECTION_ABORTED; /* connection_aborted() now returns 1 */
        w->stream_failed_writes++;
        return false;
    }
    if (w->in_request && !w->timed_out) {
        arm_request_timeout(w);
    }
    return true;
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
    if (!w || !w->callbacks || !w->callbacks->start_stream || w->stream_active || w->response_sent) {
        RETURN_FALSE;
    }

    if (status < 100 || status > 599) {
        status = 200;
    }

    ExtractedHeaders eh;
    extract_php_headers(hdr_ht, &eh);

    int ok = w->callbacks->start_stream(w->host_ctx, (uint16_t)status, eh.items, eh.len);
    free_extracted_headers(&eh);

    if (ok) {
        w->stream_active = 1;
        w->stream_failed_writes = 0;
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

    RETURN_BOOL(stream_send(w, chunk, chunk_len));
}

/* -------- PHP Extension: Fiber Event Loop & Async I/O -------- */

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
                if (!zend_hash_next_index_insert(cur, leaf_val)) zval_ptr_dtor(leaf_val);
            } else {
                zend_symtable_str_update(cur, seg_start, seg_len, leaf_val);
            }
            return;
        }

        if (seg_len == 0) {
            zval sub;
            array_init(&sub);
            cur_zv = zend_hash_next_index_insert(cur, &sub);
            if (!cur_zv) zval_ptr_dtor(&sub);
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
            zval entry, z_err, z_sz;
            array_init_size(&entry, 5);
            HashTable *entry_ht = Z_ARRVAL(entry);
            ht_set_interned_str(entry_ht, g_k_name, f->filename ? f->filename : "", f->filename_len);
            ht_set_interned_str(entry_ht, g_k_type, f->mime_type ? f->mime_type : "", f->mime_type_len);
            ht_set_interned_str(entry_ht, g_k_tmp_name, f->tmp_path ? f->tmp_path : "", f->tmp_path_len);
            ZVAL_LONG(&z_err, (zend_long)f->error);
            ZVAL_LONG(&z_sz, (zend_long)f->size);
            zend_hash_add_new(entry_ht, g_k_error, &z_err);
            zend_hash_add_new(entry_ht, g_k_size, &z_sz);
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

static size_t resp2_find_crlf(const uint8_t *buf, size_t len, size_t start) {
    for (size_t i = start; i + 1 < len; i++) {
        if (buf[i] == '\r' && buf[i + 1] == '\n') {
            return i;
        }
    }
    return (size_t)-1;
}

static int resp2_parse_i64(const uint8_t *buf, size_t start, size_t end, int64_t *out) {
    if (start >= end) {
        return 0;
    }
    int neg = 0;
    size_t i = start;
    if (buf[i] == '-') {
        neg = 1;
        i++;
    } else if (buf[i] == '+') {
        i++;
    }
    if (i >= end) {
        return 0;
    }
    uint64_t acc = 0;
    for (; i < end; i++) {
        if (buf[i] < '0' || buf[i] > '9') {
            return 0;
        }
        uint64_t digit = (uint64_t)(buf[i] - '0');
        if (acc > (UINT64_MAX - digit) / 10) {
            return 0;
        }
        acc = acc * 10 + digit;
    }
    if (neg) {
        if (acc > ((uint64_t)INT64_MAX) + 1ULL) {
            return 0;
        }
        *out = (acc == ((uint64_t)INT64_MAX) + 1ULL) ? INT64_MIN : -(int64_t)acc;
    } else {
        if (acc > (uint64_t)INT64_MAX) {
            return 0;
        }
        *out = (int64_t)acc;
    }
    return 1;
}

static int decode_resp2_to_zval(const uint8_t *buf, size_t len, size_t *pos, zval *out, int depth) {
    if (!buf || depth > 32 || *pos >= len) {
        ZVAL_NULL(out);
        return 0;
    }

    uint8_t prefix = buf[(*pos)++];
    size_t crlf = resp2_find_crlf(buf, len, *pos);
    if (crlf == (size_t)-1) {
        ZVAL_NULL(out);
        return 0;
    }

    if (prefix == '+' || prefix == '-') {
        ZVAL_STRINGL(out, (const char *)(buf + *pos), crlf - *pos);
        *pos = crlf + 2;
        return 1;
    }

    if (prefix == ':') {
        int64_t val = 0;
        if (!resp2_parse_i64(buf, *pos, crlf, &val)) {
            ZVAL_NULL(out);
            return 0;
        }
        ZVAL_LONG(out, (zend_long)val);
        *pos = crlf + 2;
        return 1;
    }

    if (prefix == '$') {
        int64_t blen = 0;
        if (!resp2_parse_i64(buf, *pos, crlf, &blen)) {
            ZVAL_NULL(out);
            return 0;
        }
        *pos = crlf + 2;
        if (blen < 0) {
            ZVAL_NULL(out);
            return 1;
        }
        size_t ulen = (size_t)blen;
        if (ulen > len - *pos || (len - *pos - ulen) < 2) {
            ZVAL_NULL(out);
            return 0;
        }
        ZVAL_STRINGL(out, (const char *)(buf + *pos), ulen);
        *pos += ulen + 2;
        return 1;
    }

    if (prefix == '*') {
        int64_t count = 0;
        if (!resp2_parse_i64(buf, *pos, crlf, &count)) {
            ZVAL_NULL(out);
            return 0;
        }
        *pos = crlf + 2;
        if (count < 0) {
            ZVAL_NULL(out);
            return 1;
        }
        array_init_size(out, (uint32_t)count);
        HashTable *arr = Z_ARRVAL_P(out);
        for (int64_t i = 0; i < count; i++) {
            zval elem;
            ZVAL_UNDEF(&elem);
            if (!decode_resp2_to_zval(buf, len, pos, &elem, depth + 1)) {
                zval_ptr_dtor(&elem);
                zval_ptr_dtor(out);
                ZVAL_NULL(out);
                return 0;
            }
            zend_hash_next_index_insert_new(arr, &elem);
        }
        return 1;
    }

    ZVAL_NULL(out);
    return 0;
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

    /* The slice of PHP that ran since the last poll is over */
    disarm_request_timeout(w);
    w->in_request = 0;
    reset_php_timer(w, !w->php_timer_checked);
    w->php_timer_checked = 1;

    if (active_fibers == 0) {
        release_uploaded_files_hash();
    }
    if (w->should_recycle) {
        if (active_fibers == 0) {
            RETURN_NULL(); /* drained: runtime_php_run_worker() re-runs the script */
        }
        max_fibers = active_fibers; /* finish what is running, accept nothing new */
    }

    for (;;) {
        RuntimeEvent ev;
        RuntimeCRequest creq;
        memset(&ev, 0, sizeof(ev));
        memset(&creq, 0, sizeof(creq));

        int kind = w->callbacks->poll_event(
            w->host_ctx,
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

        if (kind == RUNTIME_EVENT_REQUEST || kind == RUNTIME_EVENT_IO_DONE) {
            /* Time each uninterrupted run of a Fiber: a CPU loop here blocks every other Fiber */
            w->timed_out = 0;
            w->in_request = 1;
            arm_request_timeout(w);
        }

        if (kind == RUNTIME_EVENT_REQUEST) {
            zval req_val;
            ZVAL_UNDEF(&req_val);
            if (hydrate_laravel) {
                if (!hydrate_laravel_request_obj(w, &creq, &req_val)) {
                    zval_ptr_dtor(&req_val);
                    if (w->callbacks->log_message) {
                        w->callbacks->log_message(
                            w->host_ctx,
                            OXIDE_LOG_ERROR,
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
                            w->host_ctx,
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
                } else if (ev.io_kind == RUNTIME_IO_KIND_REDIS) {
                    zval z_res;
                    ZVAL_UNDEF(&z_res);
                    size_t pos = 0;
                    if (!ev.io_body || ev.io_body_len == 0
                        || !decode_resp2_to_zval(ev.io_body, ev.io_body_len, &pos, &z_res, 0)) {
                        ZVAL_NULL(&z_res);
                    }
                    zend_hash_add_new(ret_ht, g_k_result, &z_res);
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

    ExtractedHeaders eh;
    extract_php_headers(hdr_ht, &eh);

    size_t mem_bytes = zend_memory_usage(false);
    int flags = w->callbacks->finish_request(
        w->host_ctx,
        (uint64_t)req_id,
        (uint16_t)status,
        eh.items,
        eh.len,
        (const uint8_t *)body,
        body_len,
        mem_bytes
    );

    free_extracted_headers(&eh);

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
    uint64_t op_id = w->callbacks->submit_sleep(w->host_ctx, (uint64_t)delay_ms);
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

    ExtractedHeaders eh;
    extract_php_headers(hdr_ht, &eh);

    uint64_t op_id = w->callbacks->submit_http(
        w->host_ctx,
        method,
        method_len,
        url,
        url_len,
        eh.items,
        eh.len,
        (const uint8_t *)body,
        body_len
    );

    free_extracted_headers(&eh);

    RETURN_LONG((zend_long)op_id);
}

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_submit_redis, 0, 2, IS_LONG, 0)
    ZEND_ARG_TYPE_INFO(0, url, IS_STRING, 0)
    ZEND_ARG_TYPE_INFO(0, command, IS_ARRAY, 0)
ZEND_END_ARG_INFO()

static PHP_FUNCTION(runtime_submit_redis) {
    char *url = NULL;
    size_t url_len = 0;
    HashTable *cmd_ht = NULL;

    ZEND_PARSE_PARAMETERS_START(2, 2)
        Z_PARAM_STRING(url, url_len)
        Z_PARAM_ARRAY_HT(cmd_ht)
    ZEND_PARSE_PARAMETERS_END();

    WorkerTls *w = t_worker;
    if (!w || !w->callbacks || !w->callbacks->submit_redis || !cmd_ht) {
        RETURN_LONG(0);
    }

    uint32_t count = zend_hash_num_elements(cmd_ht);
    if (count == 0) {
        RETURN_LONG(0);
    }

    RuntimeHeader stack_args[32];
    zend_string *stack_tmps[32];
    RuntimeHeader *args = stack_args;
    zend_string **tmps = stack_tmps;
    size_t args_len = 0;
    size_t tmps_len = 0;

    if (count > 32) {
        args = (RuntimeHeader *)malloc((size_t)count * sizeof(RuntimeHeader));
        tmps = (zend_string **)malloc((size_t)count * sizeof(zend_string *));
        if (!args || !tmps) {
            if (args && args != stack_args) free(args);
            if (tmps && tmps != stack_tmps) free(tmps);
            RETURN_LONG(0);
        }
    }

    zval *item;
    ZEND_HASH_FOREACH_VAL(cmd_ht, item) {
        if (Z_TYPE_P(item) == IS_STRING) {
            args[args_len].name = NULL;
            args[args_len].name_len = 0;
            args[args_len].value = Z_STRVAL_P(item);
            args[args_len].value_len = Z_STRLEN_P(item);
            args_len++;
        } else {
            zend_string *s = zval_get_string(item);
            tmps[tmps_len++] = s;
            args[args_len].name = NULL;
            args[args_len].name_len = 0;
            args[args_len].value = ZSTR_VAL(s);
            args[args_len].value_len = ZSTR_LEN(s);
            args_len++;
        }
    } ZEND_HASH_FOREACH_END();

    uint64_t op_id = w->callbacks->submit_redis(
        w->host_ctx,
        url,
        url_len,
        args,
        args_len
    );

    for (size_t i = 0; i < tmps_len; i++) {
        zend_string_release(tmps[i]);
    }
    if (args != stack_args) free(args);
    if (tmps != stack_tmps) free(tmps);

    RETURN_LONG((zend_long)op_id);
}

/* ---------------- PHP Extension: AMQP Consumer & Publisher ---------------- */

static void build_amqp_delivery_array(zval *dest, const RuntimeCAmqpDelivery *d) {
    array_init_size(dest, 20);
    HashTable *ht = Z_ARRVAL_P(dest);

    ht_set_interned_str(ht, g_k_queue, d->queue ? d->queue : "", d->queue_len);
    ht_set_interned_str(ht, g_k_consumer_tag, d->consumer_tag ? d->consumer_tag : "", d->consumer_tag_len);

    zval z_dtag, z_redel;
    ZVAL_LONG(&z_dtag, (zend_long)d->delivery_tag);
    ZVAL_BOOL(&z_redel, d->redelivered != 0);
    zend_hash_add_new(ht, g_k_delivery_tag, &z_dtag);
    zend_hash_add_new(ht, g_k_redelivered, &z_redel);

    ht_set_interned_str(ht, g_k_exchange, d->exchange ? d->exchange : "", d->exchange_len);
    ht_set_interned_str(ht, g_k_routing_key, d->routing_key ? d->routing_key : "", d->routing_key_len);

    zval z_body;
    if (d->body && d->body_len > 0) {
        ZVAL_STRINGL(&z_body, (const char *)d->body, d->body_len);
    } else {
        ZVAL_EMPTY_STRING(&z_body);
    }
    zend_hash_add_new(ht, g_k_body, &z_body);

    zval z_headers;
    kv_to_zval_array(&z_headers, d->headers, d->headers_len, 0);
    zend_hash_add_new(ht, g_k_headers, &z_headers);

    ht_set_interned_str(ht, g_k_content_type, d->content_type ? d->content_type : "", d->content_type_len);
    ht_set_interned_str(ht, g_k_content_encoding, d->content_encoding ? d->content_encoding : "", d->content_encoding_len);
    ht_set_interned_str(ht, g_k_correlation_id, d->correlation_id ? d->correlation_id : "", d->correlation_id_len);
    ht_set_interned_str(ht, g_k_reply_to, d->reply_to ? d->reply_to : "", d->reply_to_len);
    ht_set_interned_str(ht, g_k_message_id, d->message_id ? d->message_id : "", d->message_id_len);
    ht_set_interned_str(ht, g_k_type, d->message_type ? d->message_type : "", d->message_type_len);
    ht_set_interned_str(ht, g_k_app_id, d->app_id ? d->app_id : "", d->app_id_len);
    ht_set_interned_str(ht, g_k_user_id, d->user_id ? d->user_id : "", d->user_id_len);
    ht_set_interned_str(ht, g_k_expiration, d->expiration ? d->expiration : "", d->expiration_len);

    zval z_ts, z_prio, z_dmode;
    ZVAL_LONG(&z_ts, (zend_long)d->timestamp);
    ZVAL_LONG(&z_prio, (zend_long)d->priority);
    ZVAL_LONG(&z_dmode, (zend_long)d->delivery_mode);
    zend_hash_add_new(ht, g_k_timestamp, &z_ts);
    zend_hash_add_new(ht, g_k_priority, &z_prio);
    zend_hash_add_new(ht, g_k_delivery_mode, &z_dmode);
}

static int parse_amqp_action_str(const char *s, size_t len, int requeue_flag) {
    if (len == 3 && strncasecmp(s, "ack", 3) == 0) {
        return RUNTIME_AMQP_ACK;
    }
    if (len == 4 && strncasecmp(s, "nack", 4) == 0) {
        return requeue_flag ? RUNTIME_AMQP_REQUEUE : RUNTIME_AMQP_NACK;
    }
    if (len == 7 && strncasecmp(s, "requeue", 7) == 0) {
        return RUNTIME_AMQP_REQUEUE;
    }
    if (len == 6 && strncasecmp(s, "reject", 6) == 0) {
        return requeue_flag ? RUNTIME_AMQP_REJECT_REQUEUE : RUNTIME_AMQP_REJECT;
    }
    if (len == 14 && strncasecmp(s, "reject_requeue", 14) == 0) {
        return RUNTIME_AMQP_REJECT_REQUEUE;
    }
    return -1;
}

static void dispatch_amqp_retval(WorkerTls *w, zval *retval) {
    if (!w->callbacks || !w->callbacks->finish_amqp_delivery) {
        return;
    }

    if (Z_TYPE_P(retval) == IS_NULL || Z_TYPE_P(retval) == IS_TRUE) {
        w->callbacks->finish_amqp_delivery(w->host_ctx, RUNTIME_AMQP_ACK, NULL, 0);
        return;
    }

    if (Z_TYPE_P(retval) == IS_FALSE) {
        w->callbacks->finish_amqp_delivery(w->host_ctx, RUNTIME_AMQP_NACK, NULL, 0);
        return;
    }

    if (Z_TYPE_P(retval) == IS_STRING) {
        int outcome = parse_amqp_action_str(Z_STRVAL_P(retval), Z_STRLEN_P(retval), 0);
        if (outcome >= 0) {
            w->callbacks->finish_amqp_delivery(w->host_ctx, outcome, NULL, 0);
            return;
        }
        char err_buf[160];
        int n = snprintf(
            err_buf,
            sizeof(err_buf),
            "Invalid AMQP handler action '%.*s'",
            (int)(Z_STRLEN_P(retval) > 64 ? 64 : Z_STRLEN_P(retval)),
            Z_STRVAL_P(retval)
        );
        w->callbacks->finish_amqp_delivery(
            w->host_ctx,
            RUNTIME_AMQP_ERROR,
            err_buf,
            n > 0 ? (size_t)n : 0
        );
        return;
    }

    if (Z_TYPE_P(retval) == IS_ARRAY) {
        HashTable *ht = Z_ARRVAL_P(retval);
        int requeue = 0;
        zval *z_req = zend_hash_find(ht, g_k_requeue);
        if (z_req) {
            requeue = zend_is_true(z_req) ? 1 : 0;
        }

        zval *z_act = zend_hash_find(ht, g_k_action);
        if (!z_act || Z_TYPE_P(z_act) == IS_NULL) {
            w->callbacks->finish_amqp_delivery(
                w->host_ctx,
                requeue ? RUNTIME_AMQP_REQUEUE : RUNTIME_AMQP_ACK,
                NULL,
                0
            );
            return;
        }

        if (Z_TYPE_P(z_act) == IS_STRING) {
            int outcome = parse_amqp_action_str(Z_STRVAL_P(z_act), Z_STRLEN_P(z_act), requeue);
            if (outcome >= 0) {
                w->callbacks->finish_amqp_delivery(w->host_ctx, outcome, NULL, 0);
                return;
            }
        }

        const char *msg = "Invalid AMQP handler array action";
        w->callbacks->finish_amqp_delivery(w->host_ctx, RUNTIME_AMQP_ERROR, msg, strlen(msg));
        return;
    }

    const char *msg = "Unsupported AMQP handler return type";
    w->callbacks->finish_amqp_delivery(w->host_ctx, RUNTIME_AMQP_ERROR, msg, strlen(msg));
}

static void handle_amqp_php_exception(WorkerTls *w) {
    zend_object *ex = EG(exception);
    report_request_event(w, RUNTIME_REQ_PHP_ERROR);
    if (!ex) {
        const char *msg = "Unknown PHP exception in AMQP handler";
        if (w->callbacks && w->callbacks->finish_amqp_delivery) {
            w->callbacks->finish_amqp_delivery(w->host_ctx, RUNTIME_AMQP_ERROR, msg, strlen(msg));
        }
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

    char log_buf[1024];
    int n = snprintf(
        log_buf,
        sizeof(log_buf),
        "AMQP delivery handler: Uncaught %s: %.*s in %s:" ZEND_LONG_FMT,
        cls_name,
        (int)(msg_len > 512 ? 512 : msg_len),
        msg_str,
        file_str,
        line_no
    );
    size_t out_n = (n > 0) ? ((size_t)n >= sizeof(log_buf) ? sizeof(log_buf) - 1 : (size_t)n) : 0;

    if (w->callbacks && w->callbacks->log_message && out_n > 0) {
        w->callbacks->log_message(w->host_ctx, OXIDE_LOG_ERROR, log_buf, out_n);
    }
    if (w->callbacks && w->callbacks->finish_amqp_delivery) {
        w->callbacks->finish_amqp_delivery(w->host_ctx, RUNTIME_AMQP_ERROR, log_buf, out_n);
    }

    if (msg == &rv_msg) zval_ptr_dtor(&rv_msg);
    if (file == &rv_file) zval_ptr_dtor(&rv_file);
    if (line == &rv_line) zval_ptr_dtor(&rv_line);
    zend_clear_exception();
}

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_handle_amqp_delivery, 0, 1, _IS_BOOL, 0)
    ZEND_ARG_TYPE_INFO(0, handler, IS_CALLABLE, 0)
ZEND_END_ARG_INFO()

static PHP_FUNCTION(runtime_handle_amqp_delivery) {
    zend_fcall_info fci;
    zend_fcall_info_cache fcc;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_FUNC(fci, fcc)
    ZEND_PARSE_PARAMETERS_END();

    WorkerTls *w = t_worker;
    if (!w || !w->callbacks || !w->callbacks->next_amqp_delivery || !w->callbacks->finish_amqp_delivery) {
        RETURN_FALSE;
    }

    RuntimeCAmqpDelivery cdel;
    memset(&cdel, 0, sizeof(cdel));
    reset_php_timer(w, !w->php_timer_checked);
    w->php_timer_checked = 1;
    int has_delivery = w->callbacks->next_amqp_delivery(w->host_ctx, &cdel);
    if (!has_delivery) {
        w->shutting_down = 1;
        RETURN_FALSE;
    }

    zval del_arr;
    build_amqp_delivery_array(&del_arr, &cdel);

    worker_out_reset(w);
    w->stream_active = 0;
    w->capture_output = 0;

    zval retval;
    ZVAL_UNDEF(&retval);

    fci.retval = &retval;
    fci.param_count = 1;
    fci.params = &del_arr;

    int bailed_out = 0;
    w->timed_out = 0;
    w->in_request = 1;
    arm_request_timeout(w);
    zend_try {
        int call_rc = zend_call_function(&fci, &fcc);
        bailout_if_executor_is_dead();
        if (call_rc == FAILURE) {
            const char *msg = "Failed to invoke AMQP delivery handler";
            w->callbacks->finish_amqp_delivery(w->host_ctx, RUNTIME_AMQP_ERROR, msg, strlen(msg));
        } else if (EG(exception)) {
            handle_amqp_php_exception(w);
        } else {
            dispatch_amqp_retval(w, &retval);
        }
    } zend_catch {
        bailed_out = 1;
        report_request_event(w, worker_timed_out(w) ? RUNTIME_REQ_TIMED_OUT : RUNTIME_REQ_PHP_ERROR);
        if (worker_timed_out(w)) {
            const char *msg = "AMQP delivery execution timed out";
            if (w->callbacks && w->callbacks->log_message) {
                w->callbacks->log_message(w->host_ctx, OXIDE_LOG_ERROR, msg, strlen(msg));
            }
            w->callbacks->finish_amqp_delivery(w->host_ctx, RUNTIME_AMQP_TIMEOUT, msg, strlen(msg));
        } else {
            const char *msg = "PHP worker fatal bailout during AMQP delivery";
            if (w->callbacks && w->callbacks->log_message) {
                w->callbacks->log_message(w->host_ctx, OXIDE_LOG_ERROR, msg, strlen(msg));
            }
            w->callbacks->finish_amqp_delivery(w->host_ctx, RUNTIME_AMQP_ERROR, msg, strlen(msg));
        }
    } zend_end_try();
    disarm_request_timeout(w);
    w->in_request = 0;

    zval_ptr_dtor(&retval);
    zval_ptr_dtor(&del_arr);

    RETURN_BOOL(run_post_request_housekeeping(w, bailed_out));
}

typedef struct {
    zend_string *tmp[12];
    size_t len;
} PublishTmpStrings;

static void extract_opt_str(
    HashTable *ht,
    zend_string *key,
    const char **out_ptr,
    size_t *out_len,
    PublishTmpStrings *tmps
) {
    if (!ht) {
        return;
    }
    zval *zv = zend_hash_find(ht, key);
    if (!zv || Z_TYPE_P(zv) == IS_NULL) {
        return;
    }
    if (Z_TYPE_P(zv) == IS_STRING) {
        *out_ptr = Z_STRVAL_P(zv);
        *out_len = Z_STRLEN_P(zv);
    } else if (tmps->len < 12) {
        zend_string *s = zval_get_string(zv);
        tmps->tmp[tmps->len++] = s;
        *out_ptr = ZSTR_VAL(s);
        *out_len = ZSTR_LEN(s);
    }
}

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_amqp_publish, 0, 3, _IS_BOOL, 0)
    ZEND_ARG_TYPE_INFO(0, exchange, IS_STRING, 0)
    ZEND_ARG_TYPE_INFO(0, routing_key, IS_STRING, 0)
    ZEND_ARG_TYPE_INFO(0, body, IS_STRING, 0)
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, options, IS_ARRAY, 0, "[]")
ZEND_END_ARG_INFO()

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_amqp_publish_delayed, 0, 4, _IS_BOOL, 0)
    ZEND_ARG_TYPE_INFO(0, exchange, IS_STRING, 0)
    ZEND_ARG_TYPE_INFO(0, routing_key, IS_STRING, 0)
    ZEND_ARG_TYPE_INFO(0, body, IS_STRING, 0)
    ZEND_ARG_TYPE_INFO(0, delay_ms, IS_LONG, 0)
    ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, options, IS_ARRAY, 0, "[]")
ZEND_END_ARG_INFO()

static void amqp_publish_impl(INTERNAL_FUNCTION_PARAMETERS, int delayed) {
    char *exchange = "";
    size_t exchange_len = 0;
    char *routing_key = "";
    size_t routing_key_len = 0;
    char *body = "";
    size_t body_len = 0;
    zend_long delay_ms = 0;
    HashTable *opt_ht = NULL;

    ZEND_PARSE_PARAMETERS_START(delayed ? 4 : 3, delayed ? 5 : 4)
        Z_PARAM_STRING(exchange, exchange_len)
        Z_PARAM_STRING(routing_key, routing_key_len)
        Z_PARAM_STRING(body, body_len)
        if (delayed) {
            Z_PARAM_LONG(delay_ms)
        }
        Z_PARAM_OPTIONAL
        Z_PARAM_ARRAY_HT(opt_ht)
    ZEND_PARSE_PARAMETERS_END();

    WorkerTls *w = t_worker;
    if (!w || !w->callbacks || !w->callbacks->publish_amqp) {
        if (w) {
            const char *msg = "AMQP publisher is not configured";
            size_t n = strlen(msg);
            memcpy(w->amqp_last_error, msg, n);
            w->amqp_last_error[n] = '\0';
            w->amqp_last_error_len = n;
        }
        RETURN_FALSE;
    }

    RuntimeCAmqpPublish req;
    memset(&req, 0, sizeof(req));
    req.exchange = exchange;
    req.exchange_len = exchange_len;
    req.routing_key = routing_key;
    req.routing_key_len = routing_key_len;
    req.body = (const uint8_t *)body;
    req.body_len = body_len;
    req.delivery_mode = 2; /* Persistent by default */
    req.confirm = 1;       /* Wait for broker publisher confirm by default */
    req.mandatory = 0;
    req.delay_ms = delay_ms > 0 ? (uint64_t)delay_ms : 0;

    PublishTmpStrings tmps;
    tmps.len = 0;

    ExtractedHeaders eh;
    HashTable *hdr_ht = NULL;
    if (opt_ht) {
        zval *z_hdr = zend_hash_find(opt_ht, g_k_headers);
        if (z_hdr && Z_TYPE_P(z_hdr) == IS_ARRAY) {
            hdr_ht = Z_ARRVAL_P(z_hdr);
        }

        extract_opt_str(opt_ht, g_k_content_type, &req.content_type, &req.content_type_len, &tmps);
        extract_opt_str(opt_ht, g_k_content_encoding, &req.content_encoding, &req.content_encoding_len, &tmps);
        extract_opt_str(opt_ht, g_k_correlation_id, &req.correlation_id, &req.correlation_id_len, &tmps);
        extract_opt_str(opt_ht, g_k_reply_to, &req.reply_to, &req.reply_to_len, &tmps);
        extract_opt_str(opt_ht, g_k_message_id, &req.message_id, &req.message_id_len, &tmps);
        extract_opt_str(opt_ht, g_k_type, &req.message_type, &req.message_type_len, &tmps);
        extract_opt_str(opt_ht, g_k_app_id, &req.app_id, &req.app_id_len, &tmps);
        extract_opt_str(opt_ht, g_k_user_id, &req.user_id, &req.user_id_len, &tmps);
        extract_opt_str(opt_ht, g_k_expiration, &req.expiration, &req.expiration_len, &tmps);

        zval *z_ts = zend_hash_find(opt_ht, g_k_timestamp);
        if (z_ts && Z_TYPE_P(z_ts) != IS_NULL) {
            zend_long v = zval_get_long(z_ts);
            if (v > 0) req.timestamp = (uint64_t)v;
        }
        zval *z_prio = zend_hash_find(opt_ht, g_k_priority);
        if (z_prio && Z_TYPE_P(z_prio) != IS_NULL) {
            zend_long v = zval_get_long(z_prio);
            if (v >= 0 && v <= 255) req.priority = (uint8_t)v;
        }
        zval *z_dmode = zend_hash_find(opt_ht, g_k_delivery_mode);
        if (z_dmode && Z_TYPE_P(z_dmode) != IS_NULL) {
            zend_long v = zval_get_long(z_dmode);
            if (v >= 0 && v <= 255) req.delivery_mode = (uint8_t)v;
        }
        zval *z_mand = zend_hash_find(opt_ht, g_k_mandatory);
        if (z_mand) {
            req.mandatory = zend_is_true(z_mand) ? 1 : 0;
        }
        zval *z_conf = zend_hash_find(opt_ht, g_k_confirm);
        if (z_conf) {
            req.confirm = zend_is_true(z_conf) ? 1 : 0;
        }
    }

    extract_php_headers(hdr_ht, &eh);
    req.headers = eh.items;
    req.headers_len = eh.len;

    w->amqp_last_error_len = 0;
    w->amqp_last_error[0] = '\0';

    size_t err_len = 0;
    int ok = w->callbacks->publish_amqp(
        w->host_ctx,
        &req,
        w->amqp_last_error,
        sizeof(w->amqp_last_error) - 1,
        &err_len
    );
    if (ok) {
        w->amqp_last_error_len = 0;
        w->amqp_last_error[0] = '\0';
    } else {
        if (err_len >= sizeof(w->amqp_last_error)) {
            err_len = sizeof(w->amqp_last_error) - 1;
        }
        w->amqp_last_error[err_len] = '\0';
        w->amqp_last_error_len = err_len;
    }

    free_extracted_headers(&eh);
    for (size_t i = 0; i < tmps.len; i++) {
        zend_string_release(tmps.tmp[i]);
    }

    RETURN_BOOL(ok != 0);
}

static PHP_FUNCTION(runtime_amqp_publish) {
    amqp_publish_impl(INTERNAL_FUNCTION_PARAM_PASSTHRU, 0);
}

static PHP_FUNCTION(runtime_amqp_publish_delayed) {
    amqp_publish_impl(INTERNAL_FUNCTION_PARAM_PASSTHRU, 1);
}

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_runtime_amqp_last_error, 0, 0, IS_STRING, 0)
ZEND_END_ARG_INFO()

static PHP_FUNCTION(runtime_amqp_last_error) {
    ZEND_PARSE_PARAMETERS_NONE();
    WorkerTls *w = t_worker;
    if (!w || w->amqp_last_error_len == 0) {
        RETURN_EMPTY_STRING();
    }
    RETURN_STRINGL(w->amqp_last_error, w->amqp_last_error_len);
}

static const zend_function_entry runtime_functions[] = {
    PHP_NAMED_FE(oxide_handle_request, PHP_FN(runtime_handle_request), arginfo_runtime_handle_request)
    PHP_NAMED_FE(oxide_handle_laravel_request, PHP_FN(runtime_handle_laravel_request), arginfo_runtime_handle_laravel_request)
    PHP_NAMED_FE(oxide_send_response, PHP_FN(runtime_send_response), arginfo_runtime_send_response)
    PHP_NAMED_FE(oxide_stream_start, PHP_FN(runtime_stream_start), arginfo_runtime_stream_start)
    PHP_NAMED_FE(oxide_stream_chunk, PHP_FN(runtime_stream_chunk), arginfo_runtime_stream_chunk)
    PHP_NAMED_FE(oxide_poll_event, PHP_FN(runtime_poll_event), arginfo_runtime_poll_event)
    PHP_NAMED_FE(oxide_poll_laravel_event, PHP_FN(runtime_poll_laravel_event), arginfo_runtime_poll_event)
    PHP_NAMED_FE(oxide_finish_request, PHP_FN(runtime_finish_request), arginfo_runtime_finish_request)
    PHP_NAMED_FE(oxide_submit_sleep, PHP_FN(runtime_submit_sleep), arginfo_runtime_submit_sleep)
    PHP_NAMED_FE(oxide_submit_http, PHP_FN(runtime_submit_http), arginfo_runtime_submit_http)
    PHP_NAMED_FE(oxide_submit_redis, PHP_FN(runtime_submit_redis), arginfo_runtime_submit_redis)
    PHP_NAMED_FE(oxide_handle_amqp_delivery, PHP_FN(runtime_handle_amqp_delivery), arginfo_runtime_handle_amqp_delivery)
    PHP_NAMED_FE(oxide_amqp_publish, PHP_FN(runtime_amqp_publish), arginfo_runtime_amqp_publish)
    PHP_NAMED_FE(oxide_amqp_publish_delayed, PHP_FN(runtime_amqp_publish_delayed), arginfo_runtime_amqp_publish_delayed)
    PHP_NAMED_FE(oxide_amqp_last_error, PHP_FN(runtime_amqp_last_error), arginfo_runtime_amqp_last_error)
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
    "0.0.9",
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
        if (str_length > 0 && !stream_send(w, str, str_length)) {
            if (w->stream_failed_writes > STREAM_ABORT_GRACE_WRITES) {
                php_handle_aborted_connection();
            }
            return 0;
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
    int level = syslog_type_int <= LOG_ERR ? OXIDE_LOG_ERROR
              : syslog_type_int == LOG_WARNING ? OXIDE_LOG_WARN : OXIDE_LOG_INFO;
    WorkerTls *w = t_worker;
    if (w && w->in_request && message && strstr(message, "Maximum execution time of ") != NULL) {
        w->timed_out = 1;
    }
    if (w && w->callbacks && w->callbacks->log_message && message) {
        w->callbacks->log_message(w->host_ctx, level, message, strlen(message));
    } else if (message) {
        oxide_log_message(level, "php", message, strlen(message), -1, NULL);
    }
}

static sapi_module_struct runtime_sapi_module = {
    /* Use "fpm-fcgi" SAPI name so PHP 8.3's Zend OPcache + Tracing JIT allowlist
     * enables bytecode caching and JIT compilation (while keeping pretty_name "OxidePHP"). */
    .name = "fpm-fcgi",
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

size_t runtime_php_max_input_vars(void) {
    zend_long v = PG(max_input_vars);
    return v > 0 ? (size_t)v : 0;
}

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
        sapi_shutdown();
#ifdef ZTS
        tsrm_shutdown();
#endif
        if (g_ini_entries) {
            free(g_ini_entries);
            g_ini_entries = NULL;
        }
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
    void *host_ctx,
    const RuntimeHostCallbacks *callbacks,
    const RuntimeWorkerOptions *options
) {
#ifndef _WIN32
    /* Leave SIGTERM/SIGINT to the host threads; keep POSIX timer signals unblocked */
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
     * zend_signal_handler_defer over the host's SIGTERM/SIGINT handlers. */
    SIGG(reset) = false;
    SIGG(check) = false;
#endif

    WorkerTls tls;
    memset(&tls, 0, sizeof(tls));
    tls.host_ctx = host_ctx;
    tls.callbacks = callbacks;
    if (options) {
        tls.request_timeout_secs = options->request_timeout_secs;
        tls.expose_errors = options->expose_errors;
    }
    tls.watchdog_slot = watchdog_register_worker(&tls.timed_out);
    t_worker = &tls;

    int exit_code;

    /* The script is always restarted in place. Calling ts_free_thread() and ts_resource() again on a
     * live thread breaks code that the PHP 8.2 JIT has already compiled. */
    for (;;) {
        exit_code = RUNTIME_WORKER_EXITED;
        tls.should_recycle = 0;
        tls.timed_out = 0;
        tls.laravel_req_ce = NULL;

        SG(request_info).request_method = "GET";
        SG(request_info).request_uri = "/";
        SG(request_info).query_string = "";
        SG(request_info).path_translated = (char *)script_path;
        SG(options) |= SAPI_OPTION_NO_CHDIR;

        if (php_request_startup() == FAILURE) {
            SG(request_info).path_translated = NULL;
            exit_code = -1;
            if (callbacks->worker_stopped && callbacks->worker_stopped(host_ctx, exit_code)) continue;
            break;
        }

        tls.ini_max_exec = zend_hash_str_find_ptr(EG(ini_directives), "max_execution_time", sizeof("max_execution_time") - 1);
        tls.php_timer_checked = 0;
        reset_php_timer(&tls, true);

        zend_file_handle file_handle;
        zend_stream_init_filename(&file_handle, script_path);
        file_handle.primary_script = 1;

        zend_first_try {
            php_execute_script(&file_handle);
        } zend_end_try();
        /* The script died outside a request handler (typically a fatal error inside a Fiber).
         * php_execute_script() swallows the bailout itself, so look at the state, not at a zend_catch. */
        if (!tls.should_recycle && !tls.shutting_down && tls.in_request && worker_timed_out(&tls)) {
            exit_code = RUNTIME_WORKER_TIMED_OUT;
        }
        disarm_request_timeout(&tls);
        tls.in_request = 0;
        release_uploaded_files_hash();

        zend_destroy_file_handle(&file_handle);
        SG(request_info).path_translated = NULL;
        php_request_shutdown(NULL);

        if (tls.should_recycle && !tls.shutting_down) continue;
        if (tls.shutting_down) exit_code = RUNTIME_WORKER_SHUTDOWN;
        if (!callbacks->worker_stopped || !callbacks->worker_stopped(host_ctx, exit_code)) break;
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
