#include "user_metrics.h"

#include <math.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* A label with unbounded values, such as a user ID, must not eat all memory. */
#define MAX_SERIES 2000
#define MAX_SERIES_BYTES 1024
#define BUCKETS 1024

typedef struct Series {
    struct Series *next_in_bucket;
    struct Series *next_in_family;
    double value;
    size_t len;
    char text[]; /* name{label="value"}, exactly as printed */
} Series;

typedef struct Family {
    struct Family *next;
    Series *first;
    Series *last;
    int type;
    size_t name_len;
    char name[];
} Family;

static pthread_mutex_t g_mu = PTHREAD_MUTEX_INITIALIZER;
static Family *g_families;
static Series *g_buckets[BUCKETS];
static size_t g_series_count;

static int valid_name(const char *s, size_t n, int allow_colon) {
    if (n == 0 || (s[0] >= '0' && s[0] <= '9')) return 0;
    for (size_t i = 0; i < n; i++) {
        char c = s[i];
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' ||
              (allow_colon && c == ':'))) return 0;
    }
    return 1;
}

/* The runtime's own metrics start with oxide_, and a name may appear only once on the page. */
static int reserved_name(const char *s, size_t n) {
    static const char own[] = "oxide_", package[] = "oxide_events_";
    if (n < sizeof(own) - 1 || memcmp(s, own, sizeof(own) - 1) != 0) return 0;
    return n < sizeof(package) - 1 || memcmp(s, package, sizeof(package) - 1) != 0;
}

/* Returns the length, or 0 when it does not fit. */
static size_t series_text(char *out, size_t cap, const char *name, size_t name_len, const UserMetricLabel *l, size_t n) {
    size_t p = 0;
#define PUT(c) do { if (p >= cap) return 0; out[p++] = (c); } while (0)
    for (size_t i = 0; i < name_len; i++) PUT(name[i]);
    for (size_t k = 0; k < n; k++) {
        PUT(k == 0 ? '{' : ',');
        for (size_t i = 0; i < l[k].name_len; i++) PUT(l[k].name[i]);
        PUT('=');
        PUT('"');
        for (size_t i = 0; i < l[k].value_len; i++) {
            char c = l[k].value[i];
            if (c == '\n') { PUT('\\'); PUT('n'); continue; }
            if (c == '\\' || c == '"') PUT('\\');
            PUT(((unsigned char)c < 0x20 || c == 0x7f) ? ' ' : c);
        }
        PUT('"');
    }
    if (n > 0) PUT('}');
#undef PUT
    return p;
}

const char *user_metric_record(
    int type, const char *name, size_t name_len, const UserMetricLabel *labels, size_t labels_len, double value
) {
    if (!valid_name(name, name_len, 1)) return "invalid metric name";
    if (reserved_name(name, name_len)) return "metric names starting with oxide_ are reserved";
    for (size_t i = 0; i < labels_len; i++) {
        if (!valid_name(labels[i].name, labels[i].name_len, 0)) return "invalid label name";
    }
    if (!isfinite(value) || (type == USER_METRIC_COUNTER && value < 0)) return "invalid value";

    char text[MAX_SERIES_BYTES];
    size_t len = series_text(text, sizeof(text), name, name_len, labels, labels_len);
    if (len == 0) return "labels are too long";

    uint32_t h = 2166136261u; /* FNV-1a */
    for (size_t i = 0; i < len; i++) h = (h ^ (unsigned char)text[i]) * 16777619u;
    Series **bucket = &g_buckets[h % BUCKETS];

    const char *err = NULL;
    pthread_mutex_lock(&g_mu);
    Family *f = g_families;
    while (f && !(f->name_len == name_len && memcmp(f->name, name, name_len) == 0)) f = f->next;
    if (f && f->type != type) {
        err = "metric already exists with another type";
        goto done;
    }
    Series *s = *bucket;
    while (s && !(s->len == len && memcmp(s->text, text, len) == 0)) s = s->next_in_bucket;
    if (!s) {
        if (g_series_count >= MAX_SERIES) {
            err = "too many metric series";
            goto done;
        }
        if (!f) {
            f = (Family *)calloc(1, sizeof(Family) + name_len);
            if (!f) { err = "out of memory"; goto done; }
            f->type = type;
            f->name_len = name_len;
            memcpy(f->name, name, name_len);
            f->next = g_families;
            g_families = f;
        }
        s = (Series *)calloc(1, sizeof(Series) + len);
        if (!s) { err = "out of memory"; goto done; }
        s->len = len;
        memcpy(s->text, text, len);
        s->next_in_bucket = *bucket;
        *bucket = s;
        if (f->last) f->last->next_in_family = s; else f->first = s;
        f->last = s;
        g_series_count++;
    }
    s->value = type == USER_METRIC_COUNTER ? s->value + value : value;
done:
    pthread_mutex_unlock(&g_mu);
    return err;
}

uint64_t oxide_blood_user_metrics(uint8_t *out, size_t cap) {
    size_t p = 0;
    char num[40];
#define COPY(src, n) do { size_t n_ = (n); if (out && p + n_ <= cap) memcpy(out + p, (src), n_); p += n_; } while (0)
    pthread_mutex_lock(&g_mu);
    for (Family *f = g_families; f; f = f->next) {
        if (!f->first) continue;
        COPY("# TYPE ", 7);
        COPY(f->name, f->name_len);
        if (f->type == USER_METRIC_COUNTER) COPY(" counter\n", 9); else COPY(" gauge\n", 7);
        for (Series *s = f->first; s; s = s->next_in_family) {
            COPY(s->text, s->len);
            int n = snprintf(num, sizeof(num), " %.15g\n", s->value);
            COPY(num, (size_t)n);
        }
    }
    pthread_mutex_unlock(&g_mu);
#undef COPY
    return (uint64_t)p;
}
