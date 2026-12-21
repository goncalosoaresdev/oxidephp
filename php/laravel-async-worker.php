<?php

declare(strict_types=1);

/**
 * OxidePHP Laravel Fiber + Tokio Async I/O Worker (Zero Octane).
 *
 * - Hydrates Illuminate\Http\Request directly in C via oxide_poll_laravel_event().
 * - Isolates Laravel's static Container & Facade root per concurrent Fiber via a
 *   reusable pool of cloned Application sandboxes (swapped on every Fiber switch).
 * - Automatically plugs a Tokio-backed reqwest HTTP/2 handler into Laravel's `Http::`
 *   Guzzle facade so existing `Http::get()` calls suspend Fibers transparently!
 */

$appDir = getenv('LARAVEL_APP_DIR') ?: getcwd();
$maxFibers = max(1, (int) (getenv('OXIDE_MAX_FIBERS') ?: 64));
$exposeErrors = in_array(strtolower((string) (getenv('OXIDE_EXPOSE_ERRORS') ?: 'false')), ['1', 'true', 'yes'], true);

require $appDir . '/vendor/autoload.php';

/**
 * Drop-in Guzzle handler delegating outbound HTTP calls to Rust's shared Tokio reqwest pool.
 */
final class RuntimeAsyncGuzzleHandler
{
    public function __invoke(\Psr\Http\Message\RequestInterface $request, array $options): \GuzzleHttp\Promise\PromiseInterface
    {
        $headers = [];
        foreach ($request->getHeaders() as $name => $values) {
            $headers[$name] = implode(', ', $values);
        }

        $opId = oxide_submit_http(
            $request->getMethod(),
            (string) $request->getUri(),
            $headers,
            (string) $request->getBody()
        );
        if ($opId <= 0) {
            return \GuzzleHttp\Promise\Create::rejectionFor(
                new \GuzzleHttp\Exception\ConnectException('Async I/O queue saturated', $request)
            );
        }

        $ev = \Fiber::suspend($opId);
        if (!($ev['ok'] ?? false)) {
            $err = new \GuzzleHttp\Exception\ConnectException(
                (string) ($ev['error'] ?? 'Async HTTP error'),
                $request
            );
            return \GuzzleHttp\Promise\Create::rejectionFor($err);
        }

        $psrResponse = new \GuzzleHttp\Psr7\Response(
            (int) ($ev['status'] ?? 200),
            (array) ($ev['headers'] ?? []),
            (string) ($ev['body'] ?? '')
        );

        return \GuzzleHttp\Promise\Create::promiseFor($psrResponse);
    }
}

final class RuntimeAsyncHttpFactory extends \Illuminate\Http\Client\Factory
{
    public function __construct(
        private \GuzzleHttp\Client $sharedClient,
        ?\Illuminate\Contracts\Events\Dispatcher $dispatcher = null,
    ) {
        parent::__construct($dispatcher);
    }

    protected function newPendingRequest()
    {
        return parent::newPendingRequest()->setClient($this->sharedClient);
    }
}

/** @var \Illuminate\Foundation\Application $baseApp */
$baseApp = require $appDir . '/bootstrap/app.php';

/** @var \Illuminate\Contracts\Http\Kernel $baseKernel */
$baseKernel = $baseApp->make(\Illuminate\Contracts\Http\Kernel::class);

// Warm up Laravel bootstrappers once before cloning sandboxes
$warmupReq = \Illuminate\Http\Request::create('/up', 'GET');
$warmupResp = $baseKernel->handle($warmupReq);
$baseKernel->terminate($warmupReq, $warmupResp);
$baseApp->forgetScopedInstances();
gc_collect_cycles();

$asyncHandlerStack = \GuzzleHttp\HandlerStack::create(new RuntimeAsyncGuzzleHandler());
$sharedAsyncGuzzleClient = new \GuzzleHttp\Client([
    'handler' => $asyncHandlerStack,
    'http_errors' => false,
]);

/** @var list<array{app: \Illuminate\Foundation\Application, kernel: \Illuminate\Contracts\Http\Kernel}> $sandboxPool */
$sandboxPool = [];

$acquireSandbox = static function () use (&$sandboxPool, $baseApp, $sharedAsyncGuzzleClient): array {
    if ($sandboxPool !== []) {
        return array_pop($sandboxPool);
    }
    $sandbox = clone $baseApp;
    $sandbox->instance('app', $sandbox);
    $sandbox->instance(\Illuminate\Container\Container::class, $sandbox);
    $sandbox->instance(\Illuminate\Foundation\Application::class, $sandbox);

    \Illuminate\Container\Container::setInstance($sandbox);
    \Illuminate\Support\Facades\Facade::setFacadeApplication($sandbox);

    // Wire Laravel's Http:: facade on this sandbox to our non-blocking Tokio reqwest pool
    $dispatcher = $sandbox->bound(\Illuminate\Contracts\Events\Dispatcher::class)
        ? $sandbox->make(\Illuminate\Contracts\Events\Dispatcher::class)
        : null;
    $sandbox->instance(
        \Illuminate\Http\Client\Factory::class,
        new RuntimeAsyncHttpFactory($sharedAsyncGuzzleClient, $dispatcher)
    );
    \Illuminate\Support\Facades\Facade::clearResolvedInstance(\Illuminate\Http\Client\Factory::class);

    $kernel = $sandbox->make(\Illuminate\Contracts\Http\Kernel::class);
    return ['app' => $sandbox, 'kernel' => $kernel];
};

$defaultLocale = $baseApp->getLocale();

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

$activateSandbox = static function (\Illuminate\Foundation\Application $sandbox, \Illuminate\Http\Request $req): void {
    \Illuminate\Container\Container::setInstance($sandbox);
    \Illuminate\Support\Facades\Facade::setFacadeApplication($sandbox);
    $sandbox->instance('request', $req);
    \Illuminate\Support\Facades\Facade::clearResolvedInstance('request');
    if ($sandbox->resolved('url')) {
        $sandbox->make('url')->setRequest($req);
    }
};

$releaseSandbox = static function (array $ctx) use (&$sandboxPool, $defaultLocale, $customFlushHook): void {
    $app = $ctx['app'];
    $app->forgetScopedInstances();
    if ($app->resolved('auth')) {
        $auth = $app->make('auth');
        if (method_exists($auth, 'forgetGuards')) {
            $auth->forgetGuards();
        }
    }
    if ($app->resolved('session')) {
        $session = $app->make('session');
        if (method_exists($session, 'getDrivers')) {
            foreach ($session->getDrivers() as $store) {
                if (method_exists($store, 'flush')) {
                    $store->flush();
                }
                if (method_exists($store, 'setId')) {
                    $store->setId(null);
                }
            }
        } elseif (method_exists($session, 'driver')) {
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
                if ($connection instanceof \Illuminate\Database\Connection) {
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
    }
    if ($app->getLocale() !== $defaultLocale) {
        $app->setLocale($defaultLocale);
    }
    if ($customFlushHook !== null) {
        $customFlushHook($app);
    }
    $sandboxPool[] = $ctx;
};

$handler = static function (\Illuminate\Http\Request $laravelRequest, array $ctx) use ($activateSandbox): array {
    $app = $ctx['app'];
    $kernel = $ctx['kernel'];

    $activateSandbox($app, $laravelRequest);

    $response = $kernel->handle($laravelRequest);

    $status = $response->getStatusCode();
    if ($response instanceof \Symfony\Component\HttpFoundation\BinaryFileResponse) {
        $response->prepare($laravelRequest);
        $status = $response->getStatusCode();
    }
    $respHeaders = $response->headers->all();

    if ($response instanceof \Symfony\Component\HttpFoundation\BinaryFileResponse
        || $response instanceof \Symfony\Component\HttpFoundation\StreamedResponse) {
        if ($status === 304 || $laravelRequest->getMethod() === 'HEAD') {
            $body = '';
        } else {
            ob_start();
            try {
                $response->sendContent();
                $body = (string) ob_get_contents();
            } finally {
                ob_end_clean();
            }
        }
    } else {
        $body = (string) $response->getContent();
    }

    $kernel->terminate($laravelRequest, $response);

    return [
        'status'  => $status,
        'headers' => $respHeaders,
        'body'    => $body,
    ];
};

/** @var array<int, array{fiber: Fiber, req_id: int, ctx: array, req: \Illuminate\Http\Request}> $waiting */
$waiting = [];
$activeCount = 0;

while (($event = oxide_poll_laravel_event($activeCount, $maxFibers)) !== null) {
    if ($event['type'] === 'request') {
        $reqId = (int) $event['req_id'];
        /** @var \Illuminate\Http\Request $laravelReq */
        $laravelReq = $event['request'];
        $ctx = $acquireSandbox();
        $fiber = new Fiber($handler);
        $activeCount++;

        try {
            $activateSandbox($ctx['app'], $laravelReq);
            $opId = $fiber->start($laravelReq, $ctx);
            if ($fiber->isTerminated()) {
                $resp = $fiber->getReturn();
                $releaseSandbox($ctx);
                $activeCount--;
                oxide_finish_request(
                    $reqId,
                    (int) ($resp['status'] ?? 200),
                    (array) ($resp['headers'] ?? []),
                    (string) ($resp['body'] ?? '')
                );
            } else {
                $waiting[(int) $opId] = [
                    'fiber' => $fiber,
                    'req_id' => $reqId,
                    'ctx' => $ctx,
                    'req' => $laravelReq,
                ];
            }
        } catch (\Throwable $e) {
            error_log(sprintf('Laravel fiber error: Uncaught %s: %s in %s:%d', $e::class, $e->getMessage(), $e->getFile(), $e->getLine()));
            $releaseSandbox($ctx);
            $activeCount--;
            oxide_finish_request(
                $reqId,
                500,
                ['content-type' => 'text/plain; charset=utf-8'],
                $exposeErrors ? $e->getMessage() : 'Internal Server Error'
            );
        }
    } elseif ($event['type'] === 'io') {
        $opId = (int) $event['op_id'];
        $entry = $waiting[$opId] ?? null;
        if ($entry === null) {
            continue;
        }
        unset($waiting[$opId]);
        $fiber = $entry['fiber'];
        $reqId = $entry['req_id'];
        $ctx = $entry['ctx'];

        try {
            $activateSandbox($ctx['app'], $entry['req']);
            $nextOp = $fiber->resume($event);
            if ($fiber->isTerminated()) {
                $resp = $fiber->getReturn();
                $releaseSandbox($ctx);
                $activeCount--;
                oxide_finish_request(
                    $reqId,
                    (int) ($resp['status'] ?? 200),
                    (array) ($resp['headers'] ?? []),
                    (string) ($resp['body'] ?? '')
                );
            } else {
                $waiting[(int) $nextOp] = $entry;
            }
        } catch (\Throwable $e) {
            error_log(sprintf('Laravel fiber error: Uncaught %s: %s in %s:%d', $e::class, $e->getMessage(), $e->getFile(), $e->getLine()));
            $releaseSandbox($ctx);
            $activeCount--;
            oxide_finish_request(
                $reqId,
                500,
                ['content-type' => 'text/plain; charset=utf-8'],
                $exposeErrors ? $e->getMessage() : 'Internal Server Error'
            );
        }
    }
}
