/* Metrics that PHP code reports with oxide_metric_inc() and oxide_metric_set(), shown on /metrics.
 * Shared by all workers and kept until the process exits. Thread-safe. */
#ifndef OXIDE_USER_METRICS_H
#define OXIDE_USER_METRICS_H

#include <stddef.h>
#include <stdint.h>

#define USER_METRIC_COUNTER 0
#define USER_METRIC_GAUGE   1

typedef struct {
    const char *name;
    size_t name_len;
    const char *value;
    size_t value_len;
} UserMetricLabel;

/* Adds to a counter or sets a gauge. Returns NULL, or a static message saying why it was refused. */
const char *user_metric_record(
    int type,
    const char *name,
    size_t name_len,
    const UserMetricLabel *labels,
    size_t labels_len,
    double value
);

/* Prometheus text. Returns its size, and writes it only when it fits in `cap`. */
uint64_t oxide_blood_user_metrics(uint8_t *out, size_t cap);

#endif /* OXIDE_USER_METRICS_H */
