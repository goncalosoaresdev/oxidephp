<?php

declare(strict_types=1);

/**
 * Zero-Octane Laravel Persistent Worker Bridge for Rust PHP Runtime.
 *
 * Boots the Laravel application ONCE per ZTS worker thread.
 * `runtime_handle_laravel_request()` hydrates `Illuminate\Http\Request` directly
 * in C/Rust (including nested query/POST arrays and multipart file uploads),
 * runs Laravel's HTTP Kernel, streams `BinaryFileResponse` / `StreamedResponse`
 * downloads natively without PHP memory buffering, and flushes per-request state
 * cleanly in a `finally` block.
 */

use Illuminate\Container\Container;
use Illuminate\Contracts\Http\Kernel;
use Illuminate\Foundation\Application;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\Facade;
use Symfony\Component\HttpFoundation\BinaryFileResponse;
use Symfony\Component\HttpFoundation\StreamedResponse;

$appDir = getenv('LARAVEL_APP_DIR') ?: getcwd();
require $appDir . '/vendor/autoload.php';

/** @var Application $app */
$app = require $appDir . '/bootstrap/app.php';

/** @var Kernel $kernel */
$kernel = $app->make(Kernel::class);

// Warm up Laravel bootstrappers once before serving live traffic
$warmupReq = Request::create('/up', 'GET');
$warmupResp = $kernel->handle($warmupReq);
$kernel->terminate($warmupReq, $warmupResp);
$app->forgetScopedInstances();
gc_collect_cycles();

$defaultLocale = $app->getLocale();

// Static per ZTS worker thread — bind once at boot instead of every request
Container::setInstance($app);

$flushRequestState = static function (Application $app, string $defaultLocale): void {
    $app->forgetScopedInstances();

    if ($app->resolved('auth')) {
        $auth = $app->make('auth');
        if (method_exists($auth, 'forgetGuards')) {
            $auth->forgetGuards();
        }
    }

    if ($app->resolved('session')) {
        $session = $app->make('session');
        if (method_exists($session, 'driver')) {
            $store = $session->driver();
            if (method_exists($store, 'flush')) {
                $store->flush();
            }
            if (method_exists($store, 'setId')) {
                $store->setId(null);
            }
        }
    }

    if ($app->resolved('cookie')) {
        $app->make('cookie')->flushQueuedCookies();
    }

    if ($app->resolved('view')) {
        $view = $app->make('view');
        if (method_exists($view, 'flushState')) {
            $view->flushState();
        }
    }

    if ($app->resolved('db')) {
        $db = $app->make('db');
        if (method_exists($db, 'getConnections')) {
            foreach ($db->getConnections() as $connection) {
                while (method_exists($connection, 'transactionLevel') && $connection->transactionLevel() > 0) {
                    try {
                        $connection->rollBack();
                    } catch (\Throwable) {
                        break;
                    }
                }
            }
        }
    }

    if ($app->getLocale() !== $defaultLocale) {
        $app->setLocale($defaultLocale);
    }
};

$handler = static function (Request $laravelRequest) use ($app, $kernel, $defaultLocale, $flushRequestState): ?array {
    $app->instance('request', $laravelRequest);
    Facade::clearResolvedInstance('request');
    if ($app->resolved('url')) {
        $app->make('url')->setRequest($laravelRequest);
    }

    $response = null;
    try {
        $response = $kernel->handle($laravelRequest);
        $status = $response->getStatusCode();

        // Stream BinaryFileResponse and StreamedResponse directly through Rust/Hyper
        // (supports Range, deleteFileAfterSend, large CSV/Excel/PDF downloads, and SSE)
        if ($response instanceof BinaryFileResponse || $response instanceof StreamedResponse) {
            if ($response instanceof BinaryFileResponse) {
                $response->prepare($laravelRequest);
                $status = $response->getStatusCode();
            }
            $respHeaders = $response->headers->all();
            runtime_stream_start($status, $respHeaders);

            if ($status !== 304 && $laravelRequest->getMethod() !== 'HEAD') {
                $response->sendContent();
            }

            return null;
        }

        $respHeaders = $response->headers->all();
        $body = (string) $response->getContent();

        return [
            'status'  => $status,
            'headers' => $respHeaders,
            'body'    => $body,
        ];
    } finally {
        if ($response !== null) {
            try {
                $kernel->terminate($laravelRequest, $response);
            } catch (\Throwable $e) {
                error_log(sprintf('Laravel terminate error: %s: %s', $e::class, $e->getMessage()));
            }
        }
        $flushRequestState($app, $defaultLocale);
    }
};

while (runtime_handle_laravel_request($handler)) {
    // Persistent worker loop; exits cleanly on SIGTERM or memory/request recycle
}
