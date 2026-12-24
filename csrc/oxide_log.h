#ifndef OXIDE_LOG_H
#define OXIDE_LOG_H

#include <stddef.h>
#include <stdint.h>

/* Process log on stderr. Callers only copy their line into a buffer; a background thread writes it, so
 * a slow log reader never blocks an HTTP or PHP thread. When the buffer is full, lines are dropped and
 * counted. Before oxide_blood_log_start() and after a clean stop, lines are written directly. */

#define OXIDE_LOG_INFO  0
#define OXIDE_LOG_WARN  1
#define OXIDE_LOG_ERROR 2

#define OXIDE_LOG_REQUEST_ID_MAX 128
#define OXIDE_TRACE_ID_LEN 32

/* The request a message belongs to. Empty strings are left out of the log line. */
typedef struct {
    char request_id[OXIDE_LOG_REQUEST_ID_MAX + 1];
    char trace_id[OXIDE_TRACE_ID_LEN + 1];
} OxideLogContext;

/* Log free text from `source` ("php", "runtime" or "amqp"). worker < 0 and ctx == NULL: not known. */
void oxide_log_message(
    int level, const char *source, const char *msg, size_t len, int64_t worker, const OxideLogContext *ctx);

/* The same with printf formatting, without a worker or request. */
void oxide_log_printf(int level, const char *source, const char *fmt, ...) __attribute__((format(printf, 3, 4)));

/* Store the ID if it only has characters that are allowed in X-Request-Id, else "". */
void oxide_log_set_request_id(OxideLogContext *ctx, const char *id, size_t len);

/* Copy the trace ID out of a W3C traceparent header. Returns 0 (and "") if the header is invalid. */
int oxide_trace_id_parse(const char *traceparent, size_t len, char out[OXIDE_TRACE_ID_LEN + 1]);

/* ---------------- C ABI for Blood ---------------- */

void oxide_blood_log_start(int32_t json);
/* Write what is buffered, for at most a second, and stop the thread. */
void oxide_blood_log_stop(void);
/* One access log or summary line without its newline. With JSON it must be an object with at least one
 * member; timestamp and level are added in front. Dropped before other lines when space runs out. */
void oxide_blood_log_line(int32_t level, const uint8_t *line, size_t len);
/* A message from the runtime itself. */
void oxide_blood_log_message(int32_t level, const uint8_t *msg, size_t len);
uint64_t oxide_blood_log_dropped(void);
/* Returns the length written: 32, or 0 if traceparent is invalid. */
uint64_t oxide_blood_trace_id(const uint8_t *traceparent, size_t len, uint8_t *out, size_t out_cap);

#endif
