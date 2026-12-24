#ifndef RUNTIME_SAPI_BRIDGE_H
#define RUNTIME_SAPI_BRIDGE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define RUNTIME_AFTER_CONTINUE 0
#define RUNTIME_AFTER_GC       1
#define RUNTIME_AFTER_RECYCLE  2

#define RUNTIME_EVENT_SHUTDOWN 0
#define RUNTIME_EVENT_REQUEST  1
#define RUNTIME_EVENT_IO_DONE  2
#define RUNTIME_EVENT_NONE     3 /* nothing can make progress: end this worker incarnation */

/* runtime_php_run_worker() results */
#define RUNTIME_WORKER_SHUTDOWN   0 /* the pool is shutting down */
#define RUNTIME_WORKER_EXITED     1 /* script ended or died: restart it */
#define RUNTIME_WORKER_TIMED_OUT  2 /* killed by the request timeout: restart it */

#define RUNTIME_IO_KIND_SLEEP  1
#define RUNTIME_IO_KIND_HTTP   2
#define RUNTIME_IO_KIND_REDIS  3

#define RUNTIME_AMQP_ACK            0
#define RUNTIME_AMQP_NACK           1
#define RUNTIME_AMQP_REQUEUE        2
#define RUNTIME_AMQP_REJECT         3
#define RUNTIME_AMQP_REJECT_REQUEUE 4
#define RUNTIME_AMQP_ERROR          5
#define RUNTIME_AMQP_TIMEOUT        6

typedef struct {
    const char *name;
    size_t name_len;
    const char *value;
    size_t value_len;
} RuntimeHeader;

typedef struct {
    const char *queue;
    size_t queue_len;
    const char *consumer_tag;
    size_t consumer_tag_len;
    uint64_t delivery_tag;
    int redelivered;
    const char *exchange;
    size_t exchange_len;
    const char *routing_key;
    size_t routing_key_len;
    const uint8_t *body;
    size_t body_len;
    const RuntimeHeader *headers;
    size_t headers_len;

    const char *content_type;
    size_t content_type_len;
    const char *content_encoding;
    size_t content_encoding_len;
    const char *correlation_id;
    size_t correlation_id_len;
    const char *reply_to;
    size_t reply_to_len;
    const char *message_id;
    size_t message_id_len;
    const char *message_type;
    size_t message_type_len;
    const char *app_id;
    size_t app_id_len;
    const char *user_id;
    size_t user_id_len;
    const char *expiration;
    size_t expiration_len;
    uint64_t timestamp;
    uint8_t priority;
    uint8_t delivery_mode;
} RuntimeCAmqpDelivery;

typedef struct {
    const char *exchange;
    size_t exchange_len;
    const char *routing_key;
    size_t routing_key_len;
    const uint8_t *body;
    size_t body_len;
    const RuntimeHeader *headers;
    size_t headers_len;

    const char *content_type;
    size_t content_type_len;
    const char *content_encoding;
    size_t content_encoding_len;
    const char *correlation_id;
    size_t correlation_id_len;
    const char *reply_to;
    size_t reply_to_len;
    const char *message_id;
    size_t message_id_len;
    const char *message_type;
    size_t message_type_len;
    const char *app_id;
    size_t app_id_len;
    const char *user_id;
    size_t user_id_len;
    const char *expiration;
    size_t expiration_len;
    uint64_t timestamp;
    uint8_t priority;
    uint8_t delivery_mode;
    int mandatory;
    int confirm;
    uint64_t delay_ms;             /* > 0: hold in a TTL queue, then route to exchange/routing_key */
} RuntimeCAmqpPublish;

typedef struct {
    const char *field_name;
    size_t field_name_len;
    const char *filename;
    size_t filename_len;
    const char *mime_type;
    size_t mime_type_len;
    const char *tmp_path;
    size_t tmp_path_len;
    size_t size;
    int error; /* PHP UPLOAD_ERR_* (0 = UPLOAD_ERR_OK) */
} RuntimeUploadedFile;

typedef struct {
    int event_type; /* RUNTIME_EVENT_* */
    uint64_t id;    /* req_id (for REQUEST) or op_id (for IO_DONE) */

    /* Populated when event_type == RUNTIME_EVENT_IO_DONE */
    int io_kind;    /* RUNTIME_IO_KIND_* */
    int io_ok;      /* 1 = ok, 0 = error */
    uint16_t http_status;
    const RuntimeHeader *http_headers;
    size_t http_headers_len;
    const uint8_t *io_body;
    size_t io_body_len;
    const char *io_error;
    size_t io_error_len;
} RuntimeEvent;

typedef struct {
    const char *method;
    size_t method_len;
    const char *uri;
    size_t uri_len;
    const char *path;
    size_t path_len;
    const char *query;
    size_t query_len;
    const char *body;
    size_t body_len;
    const char *remote_addr;
    size_t remote_addr_len;
    const RuntimeHeader *headers;
    size_t headers_len;

    /* Pre-parsed by the host for zero-overhead C Illuminate\Http\Request hydration */
    const RuntimeHeader *server_vars;
    size_t server_vars_len;
    const RuntimeHeader *query_params;
    size_t query_params_len;
    const RuntimeHeader *cookies;
    size_t cookies_len;
    const RuntimeHeader *post_params;
    size_t post_params_len;
    const RuntimeUploadedFile *uploaded_files;
    size_t uploaded_files_len;
} RuntimeCRequest;

/* request_event() kinds */
#define RUNTIME_REQ_TIMED_OUT 1 /* the request timeout aborted the current request */
#define RUNTIME_REQ_PHP_ERROR 2 /* an exception nobody caught, or a fatal error */

typedef struct {
    int (*next_request)(void *host_ctx, int needs_laravel_hydration, RuntimeCRequest *out_req);
    void (*send_response)(
        void *host_ctx,
        uint16_t status,
        const RuntimeHeader *headers,
        size_t headers_len,
        const uint8_t *body,
        size_t body_len
    );
    /* Start a chunked/SSE streaming response immediately (returns 1 on success) */
    int (*start_stream)(
        void *host_ctx,
        uint16_t status,
        const RuntimeHeader *headers,
        size_t headers_len
    );
    /* Push a raw chunk to the active stream (returns 0 if client disconnected) */
    int (*send_chunk)(
        void *host_ctx,
        const uint8_t *chunk,
        size_t chunk_len
    );
    /* Close the active streaming response (ok = 0: it was cut short, let the client notice) */
    void (*finish_stream)(void *host_ctx, int ok);
    /* Returns bitmask of RUNTIME_AFTER_* flags */
    int (*after_request)(void *host_ctx, size_t memory_bytes);
    /* The worker script ended without asking for a recycle (RUNTIME_WORKER_*, or -1 if PHP could not
     * start a request). Return 1 to run it again on this thread, 0 to stop the worker. */
    int (*worker_stopped)(void *host_ctx, int reason);
    /* level: OXIDE_LOG_* */
    void (*log_message)(void *host_ctx, int level, const char *message, size_t len);
    /* Something went wrong in the current request (RUNTIME_REQ_*). Called before its error response. */
    void (*request_event)(void *host_ctx, int kind);

    /* Fiber Event Loop & Async I/O callbacks */
    int (*poll_event)(
        void *host_ctx,
        uint32_t active_fibers,
        uint32_t max_fibers,
        int needs_laravel_hydration,
        RuntimeEvent *out_event,
        RuntimeCRequest *out_req
    );
    int (*finish_request)(
        void *host_ctx,
        uint64_t req_id,
        uint16_t status,
        const RuntimeHeader *headers,
        size_t headers_len,
        const uint8_t *body,
        size_t body_len,
        size_t memory_bytes
    );
    uint64_t (*submit_sleep)(void *host_ctx, uint64_t delay_ms);
    uint64_t (*submit_http)(
        void *host_ctx,
        const char *method,
        size_t method_len,
        const char *url,
        size_t url_len,
        const RuntimeHeader *headers,
        size_t headers_len,
        const uint8_t *body,
        size_t body_len
    );
    uint64_t (*submit_redis)(
        void *host_ctx,
        const char *url,
        size_t url_len,
        const RuntimeHeader *args,
        size_t args_len
    );

    /* AMQP consumer & publisher callbacks */
    int (*next_amqp_delivery)(void *host_ctx, RuntimeCAmqpDelivery *out_delivery);
    void (*finish_amqp_delivery)(
        void *host_ctx,
        int outcome,
        const char *error_msg,
        size_t error_len
    );
    int (*publish_amqp)(
        void *host_ctx,
        const RuntimeCAmqpPublish *req,
        char *err_buf,
        size_t err_buf_cap,
        size_t *out_err_len
    );
} RuntimeHostCallbacks;

typedef struct {
    uint64_t request_timeout_secs; /* Per-request PHP timeout (0 = disabled; requires ZEND_MAX_EXECUTION_TIMERS) */
    int expose_errors;             /* 0 = generic 500 body, 1 = include exception message */
} RuntimeWorkerOptions;

/* Return the compiled embedded libphp version string (e.g. "8.4.5"). */
const char *runtime_php_version(void);

/* Initialize PHP engine (TSRM + SAPI + extensions). Call once on main thread. */
int runtime_php_init(int expected_threads, const char *ini_entries);

/* Shutdown PHP engine. Call once after all worker threads have exited. */
void runtime_php_shutdown(void);

/* PHP's max_input_vars limit (call on a PHP worker thread). */
size_t runtime_php_max_input_vars(void);

/* Run a dedicated ZTS PHP worker loop on the current OS thread.
 * Loops until `next_request` signals shutdown; automatically recycles
 * PHP request/app state whenever `after_request` returns RUNTIME_AFTER_RECYCLE.
 * Returns RUNTIME_WORKER_*, or a negative value if PHP could not start a request.
 */
int runtime_php_run_worker(
    const char *script_path,
    void *host_ctx,
    const RuntimeHostCallbacks *callbacks,
    const RuntimeWorkerOptions *options
);

#ifdef __cplusplus
}
#endif

#endif /* RUNTIME_SAPI_BRIDGE_H */
