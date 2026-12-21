<?php

declare(strict_types=1);

/**
 * Pure-PHP Persistent RabbitMQ/AMQP Consumer Worker for OxidePHP.
 *
 * Each delivery array passed to the handler contains:
 *   queue, consumer_tag, delivery_tag, redelivered, exchange, routing_key,
 *   body, headers, content_type, content_encoding, correlation_id, reply_to,
 *   message_id, type, app_id, user_id, expiration, timestamp, priority, delivery_mode
 *
 * Return values:
 *   - 'ack' | true | null                  -> basic.ack
 *   - 'nack' | false                       -> basic.nack(requeue=false) (routes to DLX)
 *   - 'requeue'                            -> basic.nack(requeue=true)
 *   - 'reject'                             -> basic.reject(requeue=false)
 *   - ['action' => 'nack', 'requeue' => true]
 *   - Uncaught Throwable                   -> logged; disposition follows OXIDE_AMQP_ON_ERROR
 *
 * Optionally point OXIDE_AMQP_HANDLER at a PHP file returning a callable(array): mixed.
 */

$customHandlerPath = getenv('OXIDE_AMQP_HANDLER') ?: '';
$handler = null;

if ($customHandlerPath !== '') {
    $loaded = require $customHandlerPath;
    if (!is_callable($loaded)) {
        throw new \RuntimeException("OXIDE_AMQP_HANDLER '{$customHandlerPath}' must return a callable");
    }
    $handler = $loaded;
} else {
    $handler = static function (array $delivery): string {
        return 'ack';
    };
}

while (oxide_handle_amqp_delivery($handler)) {
    // Persistent worker loop; exits cleanly on SIGTERM or memory/request recycle
}
