#ifndef OXIDE_AMQP_HOST_H
#define OXIDE_AMQP_HOST_H

#include "sapi_bridge.h"
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define OXIDE_AMQP_POLICY_NACK    0
#define OXIDE_AMQP_POLICY_REQUEUE 1
#define OXIDE_AMQP_POLICY_REJECT  2

#define OXIDE_AMQP_QUEUE_CLASSIC  0
#define OXIDE_AMQP_QUEUE_QUORUM   1

#define OXIDE_AMQP_EXCH_TOPIC     0
#define OXIDE_AMQP_EXCH_DIRECT    1
#define OXIDE_AMQP_EXCH_FANOUT    2
#define OXIDE_AMQP_EXCH_HEADERS   3

typedef struct {
    const char *url;
    const char *queues_csv;
    const char *consumer_tag;
    const char *exchange;
    const char *routing_keys_csv;
    const char *dlx;
    uint16_t prefetch;
    uint16_t heartbeat_secs;
    uint64_t connection_timeout_secs;
    uint64_t publish_timeout_secs;
    int declare_queue;
    int queue_type;
    int exchange_type;
    int on_error;
    int on_timeout;
    uint64_t max_redeliveries;
    uint64_t reconnect_min_ms;
    uint64_t reconnect_max_ms;
    uint64_t drain_timeout_secs;
} OxideAmqpConfig;

typedef struct {
    int connected;
    uint64_t received;
    uint64_t acked;
    uint64_t nacked;
    uint64_t requeued;
    uint64_t rejected;
    uint64_t errors;
    uint64_t timeouts;
    uint64_t poison_pills;
    uint64_t reconnects;
    uint64_t in_flight;
    uint64_t published;
    uint64_t publish_errors;
    uint64_t ack_errors;
} OxideAmqpStats;

typedef struct OxideAmqpJob OxideAmqpJob;
typedef struct OxideAmqpPublisher OxideAmqpPublisher;
typedef struct OxideAmqpConsumer OxideAmqpConsumer;

/* Dedicated pooled publisher (thread-safe, works in HTTP & AMQP modes) */
OxideAmqpPublisher *oxide_amqp_publisher_create(
    const char *url,
    uint16_t heartbeat_secs,
    uint64_t conn_timeout_secs,
    uint64_t pub_timeout_secs,
    int queue_type                 /* OXIDE_AMQP_QUEUE_*, used for delay queues */
);
void oxide_amqp_publisher_destroy(OxideAmqpPublisher *pub);
int oxide_amqp_publisher_publish(
    OxideAmqpPublisher *pub,
    const RuntimeCAmqpPublish *req,
    char *err_buf,
    size_t err_buf_cap,
    size_t *out_err_len
);
void oxide_amqp_publisher_stats(OxideAmqpPublisher *pub, uint64_t *published, uint64_t *errors, uint64_t *reconnects);

/* AMQP consumer supervisor + worker delivery queue */
OxideAmqpConsumer *oxide_amqp_consumer_create(const OxideAmqpConfig *cfg);
int oxide_amqp_consumer_start(OxideAmqpConsumer *cons);
void oxide_amqp_consumer_stop(OxideAmqpConsumer *cons);
void oxide_amqp_consumer_destroy(OxideAmqpConsumer *cons);
void oxide_amqp_consumer_stats(OxideAmqpConsumer *cons, OxideAmqpStats *out);
const char *oxide_amqp_consumer_redacted_url(OxideAmqpConsumer *cons);

/* Called by ZTS PHP worker threads via cb_next_amqp_delivery / cb_finish_amqp_delivery */
OxideAmqpJob *oxide_amqp_consumer_pop_job(OxideAmqpConsumer *cons, RuntimeCAmqpDelivery *out_delivery);
void oxide_amqp_consumer_finish_job(
    OxideAmqpConsumer *cons,
    OxideAmqpJob *job,
    int outcome,
    const char *err_msg,
    size_t err_len
);

#ifdef __cplusplus
}
#endif

#endif /* OXIDE_AMQP_HOST_H */
