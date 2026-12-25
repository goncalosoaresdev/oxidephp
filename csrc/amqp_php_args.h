/* Arguments of oxide_amqp_publish() and oxide_amqp_publish_delayed(), shared by the server
 * (sapi_bridge.c) and the extension for the php CLI (cli/oxide_cli.c). */
#ifndef OXIDE_AMQP_PHP_ARGS_H
#define OXIDE_AMQP_PHP_ARGS_H

#include "sapi_bridge.h"

#include <main/php.h>
#include <stdlib.h>
#include <string.h>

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
    ZVAL_DEREF(val);
    if (Z_TYPE_P(val) == IS_STRING) {
        out->items[out->len].name = ZSTR_VAL(key);
        out->items[out->len].name_len = ZSTR_LEN(key);
        out->items[out->len].value = Z_STRVAL_P(val);
        out->items[out->len].value_len = Z_STRLEN_P(val);
        out->len++;
    } else if (out->tmp_vals_len < 64) {
        zend_string *s = zval_get_string(val);
        if (EG(exception)) {
            zend_string_release(s);
            return;
        }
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

    if (!hdr_ht || EG(exception)) {
        return;
    }
    zend_string *key;
    zval *val;
    ZEND_HASH_FOREACH_STR_KEY_VAL(hdr_ht, key, val) {
        if (!key) {
            continue;
        }
        ZVAL_DEREF(val);
        if (Z_TYPE_P(val) == IS_ARRAY) {
            zval *item;
            ZEND_HASH_FOREACH_VAL(Z_ARRVAL_P(val), item) {
                extracted_headers_push(out, key, item);
                if (EG(exception)) return;
            } ZEND_HASH_FOREACH_END();
        } else {
            extracted_headers_push(out, key, val);
            if (EG(exception)) return;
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

typedef struct {
    zend_string *tmp[12];
    size_t len;
} PublishTmpStrings;

static void extract_opt_str(
    HashTable *ht,
    const char *key,
    const char **out_ptr,
    size_t *out_len,
    PublishTmpStrings *tmps
) {
    if (!ht || EG(exception)) {
        return;
    }
    zval *zv = zend_hash_str_find(ht, key, strlen(key));
    if (!zv) {
        return;
    }
    ZVAL_DEREF(zv);
    if (Z_TYPE_P(zv) == IS_NULL) {
        return;
    }
    if (Z_TYPE_P(zv) == IS_STRING) {
        *out_ptr = Z_STRVAL_P(zv);
        *out_len = Z_STRLEN_P(zv);
    } else if (tmps->len < 12) {
        zend_string *s = zval_get_string(zv);
        if (EG(exception)) {
            zend_string_release(s);
            return;
        }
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

typedef struct {
    RuntimeCAmqpPublish req;
    ExtractedHeaders headers;
    PublishTmpStrings tmps;
} AmqpPublishArgs;

static void amqp_free_publish_args(AmqpPublishArgs *args) {
    free_extracted_headers(&args->headers);
    for (size_t i = 0; i < args->tmps.len; i++) {
        zend_string_release(args->tmps.tmp[i]);
    }
}

/* Returns 0 when PHP has thrown. Otherwise `out` borrows from the PHP arguments until the call
 * returns; release it with amqp_free_publish_args(). Do not copy it: it points into itself. */
static int amqp_parse_publish_args(INTERNAL_FUNCTION_PARAMETERS, int delayed, AmqpPublishArgs *out) {
    (void)return_value;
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
    ZEND_PARSE_PARAMETERS_END_EX(return 0);

    memset(&out->req, 0, sizeof(out->req));
    out->req.exchange = exchange;
    out->req.exchange_len = exchange_len;
    out->req.routing_key = routing_key;
    out->req.routing_key_len = routing_key_len;
    out->req.body = (const uint8_t *)body;
    out->req.body_len = body_len;
    out->req.delivery_mode = 2; /* Persistent by default */
    out->req.confirm = 1;       /* Wait for broker publisher confirm by default */
    out->req.mandatory = 0;
    out->req.delay_ms = delay_ms > 0 ? (uint64_t)delay_ms : 0;

    out->tmps.len = 0;

    HashTable *hdr_ht = NULL;
    if (opt_ht) {
        zval *z_hdr = zend_hash_str_find(opt_ht, ZEND_STRL("headers"));
        if (z_hdr) {
            ZVAL_DEREF(z_hdr);
            if (Z_TYPE_P(z_hdr) == IS_ARRAY) {
                hdr_ht = Z_ARRVAL_P(z_hdr);
            }
        }

        extract_opt_str(opt_ht, "content_type", &out->req.content_type, &out->req.content_type_len, &out->tmps);
        extract_opt_str(opt_ht, "content_encoding", &out->req.content_encoding, &out->req.content_encoding_len, &out->tmps);
        extract_opt_str(opt_ht, "correlation_id", &out->req.correlation_id, &out->req.correlation_id_len, &out->tmps);
        extract_opt_str(opt_ht, "reply_to", &out->req.reply_to, &out->req.reply_to_len, &out->tmps);
        extract_opt_str(opt_ht, "message_id", &out->req.message_id, &out->req.message_id_len, &out->tmps);
        extract_opt_str(opt_ht, "type", &out->req.message_type, &out->req.message_type_len, &out->tmps);
        extract_opt_str(opt_ht, "app_id", &out->req.app_id, &out->req.app_id_len, &out->tmps);
        extract_opt_str(opt_ht, "user_id", &out->req.user_id, &out->req.user_id_len, &out->tmps);
        extract_opt_str(opt_ht, "expiration", &out->req.expiration, &out->req.expiration_len, &out->tmps);

        zval *z_ts = zend_hash_str_find(opt_ht, ZEND_STRL("timestamp"));
        if (z_ts) {
            ZVAL_DEREF(z_ts);
            if (Z_TYPE_P(z_ts) != IS_NULL) {
                zend_long v = zval_get_long(z_ts);
                if (v > 0) out->req.timestamp = (uint64_t)v;
            }
        }
        zval *z_prio = zend_hash_str_find(opt_ht, ZEND_STRL("priority"));
        if (z_prio) {
            ZVAL_DEREF(z_prio);
            if (Z_TYPE_P(z_prio) != IS_NULL) {
                zend_long v = zval_get_long(z_prio);
                if (v >= 0 && v <= 255) out->req.priority = (uint8_t)v;
            }
        }
        zval *z_dmode = zend_hash_str_find(opt_ht, ZEND_STRL("delivery_mode"));
        if (z_dmode) {
            ZVAL_DEREF(z_dmode);
            if (Z_TYPE_P(z_dmode) != IS_NULL) {
                zend_long v = zval_get_long(z_dmode);
                if (v >= 0 && v <= 255) out->req.delivery_mode = (uint8_t)v;
            }
        }
        zval *z_mand = zend_hash_str_find(opt_ht, ZEND_STRL("mandatory"));
        if (z_mand) {
            out->req.mandatory = zend_is_true(z_mand) ? 1 : 0;
        }
        zval *z_conf = zend_hash_str_find(opt_ht, ZEND_STRL("confirm"));
        if (z_conf) {
            out->req.confirm = zend_is_true(z_conf) ? 1 : 0;
        }
    }

    extract_php_headers(hdr_ht, &out->headers);
    if (EG(exception)) {
        amqp_free_publish_args(out);
        return 0;
    }
    out->req.headers = out->headers.items;
    out->req.headers_len = out->headers.len;
    return 1;
}

#endif /* OXIDE_AMQP_PHP_ARGS_H */
