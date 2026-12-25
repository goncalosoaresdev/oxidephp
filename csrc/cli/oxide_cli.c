/* PHP extension that gives the plain `php` CLI oxide_amqp_publish(), oxide_amqp_publish_delayed()
 * and oxide_amqp_last_error(). It reads the same OXIDE_AMQP_* variables as the server.
 *
 * The server loads the same ini files but has its own versions of these functions, so there the
 * extension registers nothing. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "../amqp_host.h"
#include "../amqp_php_args.h"

#include <main/SAPI.h>
#include <strings.h>
#include <unistd.h>

/* The CLI runs PHP on one thread. */
static OxideAmqpPublisher *g_publisher;
static pid_t g_publisher_pid;
static char g_last_error[512];

static uint64_t env_u64(const char *name, uint64_t fallback) {
    const char *v = getenv(name);
    if (!v || !v[0]) return fallback;
    char *end = NULL;
    unsigned long long n = strtoull(v, &end, 10);
    return (end && *end == '\0') ? (uint64_t)n : fallback;
}

/* Created on the first publish, because Laravel sets the variables of `.env` files at run time. */
static OxideAmqpPublisher *publisher(void) {
    if (g_publisher && g_publisher_pid != getpid()) {
        g_publisher = NULL; /* Forked: the connection still belongs to the parent */
    }
    if (!g_publisher) {
        const char *type = getenv("OXIDE_AMQP_QUEUE_TYPE");
        uint64_t heartbeat = env_u64("OXIDE_AMQP_HEARTBEAT", 30);
        g_publisher = oxide_amqp_publisher_create(
            getenv("OXIDE_AMQP_URL"),
            (uint16_t)(heartbeat > 65535 ? 65535 : heartbeat),
            env_u64("OXIDE_AMQP_CONNECTION_TIMEOUT", 10),
            env_u64("OXIDE_AMQP_PUBLISH_TIMEOUT", 10),
            (type && strcasecmp(type, "quorum") == 0) ? OXIDE_AMQP_QUEUE_QUORUM : OXIDE_AMQP_QUEUE_CLASSIC
        );
        g_publisher_pid = getpid();
    }
    return g_publisher;
}

static void publish(INTERNAL_FUNCTION_PARAMETERS, int delayed) {
    AmqpPublishArgs args;
    if (!amqp_parse_publish_args(INTERNAL_FUNCTION_PARAM_PASSTHRU, delayed, &args)) {
        return; /* Wrong arguments: PHP has thrown */
    }
    size_t err_len = 0;
    g_last_error[0] = '\0';
    int ok = oxide_amqp_publisher_publish(publisher(), &args.req, g_last_error, sizeof(g_last_error), &err_len);
    if (ok) g_last_error[0] = '\0';
    amqp_free_publish_args(&args);
    RETURN_BOOL(ok);
}

static PHP_FUNCTION(cli_amqp_publish) {
    publish(INTERNAL_FUNCTION_PARAM_PASSTHRU, 0);
}

static PHP_FUNCTION(cli_amqp_publish_delayed) {
    publish(INTERNAL_FUNCTION_PARAM_PASSTHRU, 1);
}

ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(arginfo_cli_amqp_last_error, 0, 0, IS_STRING, 0)
ZEND_END_ARG_INFO()

static PHP_FUNCTION(cli_amqp_last_error) {
    ZEND_PARSE_PARAMETERS_NONE();
    RETURN_STRING(g_last_error);
}

static const zend_function_entry cli_functions[] = {
    PHP_NAMED_FE(oxide_amqp_publish, PHP_FN(cli_amqp_publish), arginfo_runtime_amqp_publish)
    PHP_NAMED_FE(oxide_amqp_publish_delayed, PHP_FN(cli_amqp_publish_delayed), arginfo_runtime_amqp_publish_delayed)
    PHP_NAMED_FE(oxide_amqp_last_error, PHP_FN(cli_amqp_last_error), arginfo_cli_amqp_last_error)
    PHP_FE_END
};

static PHP_MINIT_FUNCTION(oxide_cli) {
    if (strcmp(sapi_module.name, "cli") != 0) return SUCCESS;
    return zend_register_functions(NULL, cli_functions, NULL, type);
}

static PHP_MSHUTDOWN_FUNCTION(oxide_cli) {
    if (g_publisher && g_publisher_pid == getpid()) oxide_amqp_publisher_destroy(g_publisher);
    g_publisher = NULL;
    return SUCCESS;
}

zend_module_entry oxide_cli_module_entry = {
    STANDARD_MODULE_HEADER,
    "oxide_cli",
    NULL,
    PHP_MINIT(oxide_cli),
    PHP_MSHUTDOWN(oxide_cli),
    NULL,
    NULL,
    NULL,
    "0.0.11",
    STANDARD_MODULE_PROPERTIES
};

ZEND_GET_MODULE(oxide_cli)
