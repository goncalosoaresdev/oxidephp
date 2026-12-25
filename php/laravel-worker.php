<?php

declare(strict_types=1);

/**
 * Zero-Octane Laravel Persistent Worker Bridge for OxidePHP.
 *
 * Boots the Laravel application ONCE per ZTS worker thread.
 * `oxide_handle_laravel_request()` hydrates `Illuminate\Http\Request` directly
 * in C (including nested query/POST arrays and multipart file uploads),
 * runs Laravel's HTTP Kernel, streams `BinaryFileResponse` / `StreamedResponse`
 * downloads natively without PHP memory buffering, and flushes per-request state
 * cleanly in a `finally` block.
 */

use Illuminate\Container\Container;
use Illuminate\Contracts\Http\Kernel;
use Illuminate\Database\Connection as DatabaseConnection;
use Illuminate\Foundation\Application;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\Facade;
use Illuminate\Support\Once;
use Illuminate\Support\ServiceProvider;
use Symfony\Component\HttpFoundation\BinaryFileResponse;
use Symfony\Component\HttpFoundation\StreamedResponse;

$appDir = getenv('LARAVEL_APP_DIR') ?: getcwd();
require $appDir . '/vendor/autoload.php';

/** @var Application $app */
$app = require $appDir . '/bootstrap/app.php';

/** @var Kernel $kernel */
$kernel = $app->make(Kernel::class);

// Facades keep the object they resolved. For a scoped binding, such as Laravel's Context, that would be
// the object of an earlier request, so they have to be reset together. Clear all of them: a facade can use
// an alias, so its name need not match the binding.
$forgetScoped = static function (Application $app): void {
    $app->forgetScopedInstances();
    Facade::clearResolvedInstances();
    Once::flush(); // values that once() remembers outside of objects
};

// Warm up Laravel bootstrappers once before serving live traffic
$warmupReq = Request::create('/up', 'GET');
$warmupResp = $kernel->handle($warmupReq);
$kernel->terminate($warmupReq, $warmupResp);
$forgetScoped($app);
gc_collect_cycles();

$defaultLocale = $app->getLocale();

// dispatchAfterResponse() and terminating() add to a list that Laravel runs after each response and never
// clears, because an application normally ends with its request. Drop what a request added, or it would run
// again after every later one. What a service provider registers is meant for all requests. That can happen
// during a request too: the view services do it when they are first used.
$dropAfterResponseWork = \Closure::bind(static function (Application $app, int $keep): int {
    $callbacks = array_slice($app->terminatingCallbacks, 0, $keep);
    foreach (array_slice($app->terminatingCallbacks, $keep) as $callback) {
        $owner = $callback instanceof \Closure
            ? (new \ReflectionFunction($callback))->getClosureScopeClass()?->name
            : (is_array($callback) ? $callback[0] : null);
        if ($owner !== null && is_subclass_of($owner, ServiceProvider::class)) {
            $callbacks[] = $callback;
        }
    }
    $app->terminatingCallbacks = $callbacks;
    return count($callbacks);
}, null, Application::class);
$terminatingCallbacks = $dropAfterResponseWork($app, PHP_INT_MAX);

// Optional user-supplied per-request flush hook (PHP file returning callable(Application): void)
$customFlushHook = null;
$flushHookPath = getenv('OXIDE_FLUSH_HOOK');
if (is_string($flushHookPath) && $flushHookPath !== '') {
    $loadedHook = require $flushHookPath;
    if (!is_callable($loadedHook)) {
        throw new \RuntimeException("OXIDE_FLUSH_HOOK ({$flushHookPath}) must return a callable");
    }
    $customFlushHook = $loadedHook;
}

// Optional superglobal sync for legacy third-party SDKs reading $_SERVER/$_GET/$_POST directly
$syncSuperglobals = in_array(
    strtolower((string) (getenv('OXIDE_SYNC_SUPERGLOBALS') ?: 'false')),
    ['1', 'true', 'yes'],
    true
);
$baseServer = $syncSuperglobals ? $_SERVER : [];

// Static per ZTS worker thread — bind once at boot instead of every request
Container::setInstance($app);

// Lazily cached singleton handles & method checks to avoid per-request container/reflection overhead
$cachedUrl = $app->resolved('url') ? $app->make('url') : null;
$cachedConfig = $app->resolved('config') ? $app->make('config') : null;
$cachedAuth = null;
$canForgetGuards = false;
$cachedSession = null;
$hasGetSessionDrivers = false;
$hasSessionDriver = false;
$cachedCookie = null;
$cachedView = null;
$canFlushView = false;
$cachedDb = null;
$canGetDbConnections = false;
$cachedLog = null;
$canClearLogContext = false;

$flushRequestState = static function () use (
    $app,
    $defaultLocale,
    $cachedConfig,
    $customFlushHook,
    $forgetScoped,
    $dropAfterResponseWork,
    &$terminatingCallbacks,
    &$cachedAuth,
    &$canForgetGuards,
    &$cachedSession,
    &$hasGetSessionDrivers,
    &$hasSessionDriver,
    &$cachedCookie,
    &$cachedView,
    &$canFlushView,
    &$cachedDb,
    &$canGetDbConnections,
    &$cachedLog,
    &$canClearLogContext
): void {
    $terminatingCallbacks = $dropAfterResponseWork($app, $terminatingCallbacks);
    $forgetScoped($app);

    if ($cachedAuth === null && $app->resolved('auth')) {
        $cachedAuth = $app->make('auth');
        $canForgetGuards = method_exists($cachedAuth, 'forgetGuards');
    }
    if ($canForgetGuards) {
        $cachedAuth->forgetGuards();
    }

    if ($cachedSession === null && $app->resolved('session')) {
        $cachedSession = $app->make('session');
        $hasGetSessionDrivers = method_exists($cachedSession, 'getDrivers');
        $hasSessionDriver = method_exists($cachedSession, 'driver');
    }
    if ($cachedSession !== null) {
        // Use getDrivers() so stateless API requests never lazily instantiate a session store
        if ($hasGetSessionDrivers) {
            foreach ($cachedSession->getDrivers() as $store) {
                if (method_exists($store, 'flush')) {
                    $store->flush();
                }
                if (method_exists($store, 'setId')) {
                    $store->setId(null);
                }
            }
        } elseif ($hasSessionDriver) {
            $store = $cachedSession->driver();
            if (method_exists($store, 'flush')) {
                $store->flush();
            }
            if (method_exists($store, 'setId')) {
                $store->setId(null);
            }
        }
    }

    if ($cachedCookie === null && $app->resolved('cookie')) {
        $cachedCookie = $app->make('cookie');
    }
    if ($cachedCookie !== null) {
        $cachedCookie->flushQueuedCookies();
    }

    if ($cachedView === null && $app->resolved('view')) {
        $cachedView = $app->make('view');
        $canFlushView = method_exists($cachedView, 'flushState');
    }
    if ($canFlushView) {
        $cachedView->flushState();
    }

    if ($cachedDb === null && $app->resolved('db')) {
        $cachedDb = $app->make('db');
        $canGetDbConnections = method_exists($cachedDb, 'getConnections');
    }
    if ($canGetDbConnections) {
        foreach ($cachedDb->getConnections() as $connection) {
            if ($connection instanceof DatabaseConnection) {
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

    if ($customFlushHook !== null) {
        $customFlushHook($app);
    }
};

$handler = static function (Request $laravelRequest) use (
    $app,
    $kernel,
    &$cachedUrl,
    $flushRequestState,
    $syncSuperglobals,
    $baseServer
): ?array {
    if ($syncSuperglobals) {
        $_SERVER = array_merge($baseServer, $laravelRequest->server->all());
        $_GET = $laravelRequest->query->all();
        $_POST = $laravelRequest->request->all();
        $_COOKIE = $laravelRequest->cookies->all();
        $_FILES = $laravelRequest->files->all();
    }

    $app->instance('request', $laravelRequest);
    Facade::clearResolvedInstance('request');
    if ($cachedUrl === null && $app->resolved('url')) {
        $cachedUrl = $app->make('url');
    }
    if ($cachedUrl !== null) {
        $cachedUrl->setRequest($laravelRequest);
    }

    $response = null;
    try {
        $response = $kernel->handle($laravelRequest);
        $status = $response->getStatusCode();

        // Stream BinaryFileResponse and StreamedResponse directly through the HTTP host
        // (supports Range, deleteFileAfterSend, large CSV/Excel/PDF downloads, and SSE)
        if ($response instanceof BinaryFileResponse || $response instanceof StreamedResponse) {
            if ($response instanceof BinaryFileResponse) {
                $response->prepare($laravelRequest);
                $status = $response->getStatusCode();
            }
            $respHeaders = $response->headers->all();
            oxide_stream_start($status, $respHeaders);

            if ($status !== 304 && $laravelRequest->getMethod() !== 'HEAD') {
                $response->sendContent();
            }

            return null;
        }

        $respHeaders = $response->headers->all();
        $body = (string) $response->getContent();

        // Flush the HTTP response to the HTTP host immediately so the client never waits
        // on $kernel->terminate() or per-request state resets in the finally block.
        oxide_send_response($status, $respHeaders, $body);

        return null;
    } finally {
        if ($response !== null) {
            try {
                $kernel->terminate($laravelRequest, $response);
            } catch (\Throwable $e) {
                error_log(sprintf('Laravel terminate error: %s: %s', $e::class, $e->getMessage()));
            }
        }
        if ($syncSuperglobals) {
            $_SERVER = $baseServer;
            $_GET = [];
            $_POST = [];
            $_COOKIE = [];
            $_FILES = [];
        }
        $flushRequestState();
    }
};

while (oxide_handle_laravel_request($handler)) {
    // Persistent worker loop; exits cleanly on SIGTERM or memory/request recycle
}
