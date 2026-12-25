<?php

declare(strict_types=1);

/**
 * Zero-Octane Persistent Laravel RabbitMQ/AMQP Consumer Worker for OxidePHP.
 *
 * Boots the Laravel application ONCE per ZTS worker thread, handles incoming
 * RabbitMQ deliveries via the native AMQP host (with background AMQP heartbeats, prefetch,
 * reconnects, graceful SIGTERM drain, and Prometheus metrics), and flushes
 * per-delivery container/auth/DB/log state cleanly in a `finally` block.
 *
 * Dispatch modes (controlled via environment variables):
 *   1. Custom container-resolved handler (recommended for domain events):
 *      OXIDE_AMQP_HANDLER="App\Amqp\EventHandler"          (invokes __invoke($delivery, $payload))
 *      OXIDE_AMQP_HANDLER="App\Amqp\EventHandler@handle"   (invokes handle($delivery, $payload))
 *   2. Default Laravel Event Dispatcher (when OXIDE_AMQP_HANDLER is unset):
 *      Dispatches `event($eventName, [$payload, $delivery])` where `$eventName` is
 *      `$delivery['type'] ?: $delivery['routing_key'] ?: $delivery['queue']`.
 *      If any listener returns an explicit AMQP action ('ack'|'nack'|'requeue'|'reject'|array),
 *      that disposition is returned to RabbitMQ; otherwise 'ack'.
 */

use Illuminate\Container\Container;
use Illuminate\Contracts\Auth\Guard;
use Illuminate\Contracts\Console\Kernel as ConsoleKernel;
use Illuminate\Database\Connection as DatabaseConnection;
use Illuminate\Foundation\Application;
use Illuminate\Support\Facades\Facade;
use Illuminate\Support\Once;

$appDir = getenv('LARAVEL_APP_DIR') ?: getcwd();
$loader = require $appDir . '/vendor/autoload.php';
// Faster copies of some Laravel classes, if /app/compiler/compile.php ran when the image was built
if (is_file($appDir . '/bootstrap/cache/oxide/load.php')) {
    (require $appDir . '/bootstrap/cache/oxide/load.php')($loader);
}

/** @var Application $app */
$app = require $appDir . '/bootstrap/app.php';

// OPcache skips files that are newer than the start of the PHP request, and for a worker that is its own start.
// Views that Laravel compiles later would be compiled by PHP again for every message, so switch that off.
ini_set('opcache.file_update_protection', '0');

// OPcache does not look for changes either. Drop its copy when Laravel compiles a view again after an edit.
$app->afterResolving('blade.compiler', static function (\Illuminate\View\Compilers\BladeCompiler $blade): void {
    $blade->precompiler(static function (string $template) use ($blade): string {
        $view = (string) $blade->getPath();
        $compiled = $blade->getCompiledPath($view);
        if (is_file($view) && is_file($compiled) && filemtime($view) >= filemtime($compiled) && function_exists('opcache_invalidate')) {
            opcache_invalidate($compiled, true);
        }

        return $template;
    });
});

/** @var ConsoleKernel $consoleKernel */
$consoleKernel = $app->make(ConsoleKernel::class);
$consoleKernel->bootstrap();

// Static per ZTS worker thread — bind once at boot instead of per message
Container::setInstance($app);
Facade::setFacadeApplication($app);

// With the oxidephp/laravel package installed, let it run the consumer: it adds queued jobs, #[Consume]
// handlers and retries. OXIDE_AMQP_HANDLER and event listeners keep working as described above.
$packageDispatcher = 'OxidePhp\\Laravel\\Queue\\DeliveryDispatcher';
if ($app->bound($packageDispatcher) && method_exists($packageDispatcher, 'withArrayDeliveries')) {
    $dispatcher = $app->make($packageDispatcher)->withArrayDeliveries();
    while (oxide_handle_amqp_delivery([$dispatcher, 'handle'])) {
        // Persistent worker loop; exits cleanly on SIGTERM or memory/request recycle
    }

    return;
}

$defaultLocale = $app->getLocale();

$cachedConfig = $app->resolved('config') ? $app->make('config') : null;
$cachedEvents = $app->make('events');
$cachedAuth = null;
$canForgetGuards = false;
$cachedDb = null;
$canGetDbConnections = false;
$cachedLog = null;
$canClearLogContext = false;

$handlerSpec = trim((string) (getenv('OXIDE_AMQP_HANDLER') ?: ''));
$handlerClass = null;
$handlerMethod = '__invoke';
if ($handlerSpec !== '') {
    if (str_contains($handlerSpec, '@')) {
        [$handlerClass, $handlerMethod] = explode('@', $handlerSpec, 2);
    } else {
        $handlerClass = $handlerSpec;
    }
}

// Facades keep the object they resolved. For a scoped binding, such as Laravel's Context, that would be
// the object of an earlier message, so they have to be reset together. Clear all of them: a facade can use
// an alias, so its name need not match the binding.
$forgetScoped = static function (Application $app): void {
    $app->forgetScopedInstances();
    Facade::clearResolvedInstances();
    Once::flush(); // values that once() remembers outside of objects
};

// Two more places keep the guards of a message, with their user: the instance behind the `Guard` contract, and
// callbacks that give each guard the new request
$dropGuards = Closure::bind(static function (Application $app): void {
    unset($app->instances['auth.driver']);
    $app->reboundCallbacks['request'] = array_values(array_filter(
        $app->reboundCallbacks['request'] ?? [],
        static fn (Closure $callback): bool => !((new ReflectionFunction($callback))->getStaticVariables()['target'] ?? null) instanceof Guard,
    ));
}, null, Container::class);

$flushDeliveryState = static function () use (
    $app,
    $forgetScoped,
    $dropGuards,
    $defaultLocale,
    $cachedConfig,
    &$cachedAuth,
    &$canForgetGuards,
    &$cachedDb,
    &$canGetDbConnections,
    &$cachedLog,
    &$canClearLogContext
): void {
    $forgetScoped($app);

    if ($cachedAuth === null && $app->resolved('auth')) {
        $cachedAuth = $app->make('auth');
        $canForgetGuards = method_exists($cachedAuth, 'forgetGuards');
    }
    if ($canForgetGuards) {
        $cachedAuth->forgetGuards();
        $dropGuards($app);
    }

    if ($cachedDb === null && $app->resolved('db')) {
        $cachedDb = $app->make('db');
        $canGetDbConnections = method_exists($cachedDb, 'getConnections');
    }
    if ($canGetDbConnections) {
        foreach ($cachedDb->getConnections() as $connection) {
            if ($connection instanceof DatabaseConnection) {
                // DB::whenQueryingForLongerThan() counts per message, as in Laravel's queue worker
                $connection->resetTotalQueryDuration();
                $connection->allowQueryDurationHandlersToRunAgain();
                while ($connection->transactionLevel() > 0) {
                    try {
                        $connection->rollBack();
                    } catch (\Throwable) {
                        break;
                    }
                }
            }
        }
    }

    if ($cachedLog === null && $app->resolved('log')) {
        $cachedLog = $app->make('log');
        $canClearLogContext = method_exists($cachedLog, 'withoutContext') && method_exists($cachedLog, 'flushSharedContext');
    }
    if ($canClearLogContext) {
        $cachedLog->withoutContext();
        $cachedLog->flushSharedContext();
    }

    $currentLocale = $cachedConfig !== null ? $cachedConfig->get('app.locale') : $app->getLocale();
    if ($currentLocale !== $defaultLocale) {
        $app->setLocale($defaultLocale);
    }
};

$decodePayload = static function (array $delivery): mixed {
    $body = (string) ($delivery['body'] ?? '');
    if ($body === '') {
        return null;
    }
    $contentType = strtolower((string) ($delivery['content_type'] ?? ''));
    $looksJson = str_contains($contentType, 'json')
        || $body[0] === '{'
        || $body[0] === '[';
    if ($looksJson) {
        $decoded = json_decode($body, true);
        if (json_last_error() === JSON_ERROR_NONE) {
            return $decoded;
        }
    }
    return $body;
};

$handler = static function (array $delivery) use (
    $app,
    $cachedEvents,
    $handlerClass,
    $handlerMethod,
    $decodePayload,
    $flushDeliveryState
): mixed {
    try {
        $payload = $decodePayload($delivery);

        if ($handlerClass !== null) {
            $instance = $app->make($handlerClass);
            return $instance->{$handlerMethod}($delivery, $payload);
        }

        $eventName = ($delivery['type'] ?? '') !== ''
            ? (string) $delivery['type']
            : (($delivery['routing_key'] ?? '') !== ''
                ? (string) $delivery['routing_key']
                : (string) ($delivery['queue'] ?? 'amqp.message'));

        $responses = $cachedEvents->dispatch($eventName, [$payload, $delivery]);
        if (is_array($responses)) {
            foreach ($responses as $resp) {
                if (is_string($resp) || is_bool($resp) || (is_array($resp) && array_key_exists('action', $resp))) {
                    return $resp;
                }
            }
        }

        return 'ack';
    } finally {
        $flushDeliveryState();
    }
};

while (oxide_handle_amqp_delivery($handler)) {
    // Persistent worker loop; exits cleanly on SIGTERM or memory/request recycle
}
