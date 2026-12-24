<?php

declare(strict_types=1);

/**
 * OxidePHP Laravel Fiber + Async I/O Worker (Zero Octane).
 *
 * - Hydrates Illuminate\Http\Request directly in C via oxide_poll_laravel_event().
 * - Isolates Laravel's static Container & Facade root per concurrent Fiber via a
 *   reusable pool of cloned Application sandboxes (swapped on every Fiber switch).
 * - Automatically plugs a non-blocking libcurl HTTP/2 handler into Laravel's `Http::`
 *   Guzzle facade so existing `Http::get()` calls suspend Fibers transparently.
 * - Registers the `'oxide'` async Redis driver (`OXIDE_ASYNC_REDIS=true` or
 *   `REDIS_CLIENT=oxide`) and provides `oxide_async_redis()` for non-blocking Redis I/O.
 */

$appDir = getenv('LARAVEL_APP_DIR') ?: getcwd();
$maxFibers = max(1, (int) (getenv('OXIDE_MAX_FIBERS') ?: 64));
$exposeErrors = in_array(strtolower((string) (getenv('OXIDE_EXPOSE_ERRORS') ?: 'false')), ['1', 'true', 'yes'], true);
$enableAsyncRedis = in_array(strtolower((string) (getenv('OXIDE_ASYNC_REDIS') ?: 'false')), ['1', 'true', 'yes'], true);
$defaultRedisUrl = getenv('OXIDE_REDIS_URL') ?: '';

require $appDir . '/vendor/autoload.php';

if (!function_exists('oxide_async_redis')) {
    /**
     * Execute a Redis command asynchronously over the runtime's pooled RESP2 client,
     * suspending the current PHP Fiber until the reply arrives.
     *
     * @param list<scalar|\Stringable> $command
     */
    function oxide_async_redis(array $command, ?string $url = null): mixed
    {
        $target = $url ?? (getenv('OXIDE_REDIS_URL') ?: 'redis://127.0.0.1:6379/0');
        $opId = oxide_submit_redis($target, $command);
        if ($opId <= 0) {
            throw new \RuntimeException('Async Redis queue saturated or invalid command');
        }
        $ev = \Fiber::suspend($opId);
        if (!($ev['ok'] ?? false)) {
            throw new \RuntimeException((string) ($ev['error'] ?? 'Async Redis error'));
        }
        return $ev['result'] ?? null;
    }
}

/**
 * Fiber-suspending Laravel Redis connection backed by the runtime's pooled RESP2 client.
 */
final class RuntimeAsyncRedisConnection extends \Illuminate\Redis\Connections\Connection
{
    private const MULTI_KEY_COMMANDS = [
        'DEL' => true,
        'UNLINK' => true,
        'EXISTS' => true,
        'MGET' => true,
        'TOUCH' => true,
    ];

    private const NO_KEY_PREFIX_COMMANDS = [
        'PING' => true,
        'ECHO' => true,
        'INFO' => true,
        'DBSIZE' => true,
        'FLUSHDB' => true,
        'FLUSHALL' => true,
        'TIME' => true,
        'SELECT' => true,
        'AUTH' => true,
        'EVAL' => true,
        'EVALSHA' => true,
        'SCRIPT' => true,
        'MULTI' => true,
        'EXEC' => true,
        'DISCARD' => true,
    ];

    public function __construct(
        private string $url,
        private string $prefix = '',
    ) {
        $this->client = null;
    }

    public function createSubscription($channels, \Closure $callback, $method = 'subscribe')
    {
        throw new \BadMethodCallException('Pub/sub subscriptions are not supported on the async Fiber Redis driver');
    }

    public function executeRaw(array $parameters)
    {
        return oxide_async_redis($parameters, $this->url);
    }

    public function get($key)
    {
        $result = $this->command('get', [$key]);
        return $result !== null ? $result : null;
    }

    public function set($key, $value, $expireResolution = null, $expireTTL = null, $flag = null)
    {
        $args = [$key, $value];
        if ($expireResolution !== null && $expireTTL !== null) {
            $args[] = strtoupper((string) $expireResolution);
            $args[] = (string) $expireTTL;
        }
        if ($flag !== null) {
            $args[] = strtoupper((string) $flag);
        }
        return $this->command('set', $args);
    }

    public function command($method, array $parameters = [])
    {
        $cmd = strtoupper((string) $method);
        $flat = [];
        foreach ($parameters as $param) {
            if (is_array($param)) {
                foreach ($param as $k => $v) {
                    if (is_string($k)) {
                        $flat[] = $k;
                    }
                    $flat[] = $v;
                }
            } else {
                $flat[] = $param;
            }
        }

        if ($this->prefix !== '' && !isset(self::NO_KEY_PREFIX_COMMANDS[$cmd]) && $flat !== []) {
            if (isset(self::MULTI_KEY_COMMANDS[$cmd])) {
                foreach ($flat as $i => $key) {
                    $flat[$i] = $this->prefix . (string) $key;
                }
            } elseif ($cmd === 'MSET' || $cmd === 'MSETNX') {
                for ($i = 0, $n = count($flat); $i < $n; $i += 2) {
                    $flat[$i] = $this->prefix . (string) $flat[$i];
                }
            } else {
                $flat[0] = $this->prefix . (string) $flat[0];
            }
        }

        $result = oxide_async_redis(array_merge([$cmd], $flat), $this->url);

        if ($cmd === 'HGETALL' && is_array($result)) {
            $assoc = [];
            for ($i = 0, $n = count($result); $i + 1 < $n; $i += 2) {
                $assoc[(string) $result[$i]] = $result[$i + 1];
            }
            return $assoc;
        }

        return $result;
    }
}

final class RuntimeAsyncRedisConnector implements \Illuminate\Contracts\Redis\Connector
{
    public function __construct(private string $defaultUrl = '')
    {
    }

    public function connect(array $config, array $options)
    {
        $url = (string) ($config['url'] ?? '');
        if ($url === '') {
            if ($this->defaultUrl !== '' && empty($config['host'])) {
                $url = $this->defaultUrl;
            } else {
                $host = (string) ($config['host'] ?? '127.0.0.1');
                $port = (int) ($config['port'] ?? 6379);
                $db = (int) ($config['database'] ?? 0);
                $user = (string) ($config['username'] ?? '');
                $pass = (string) ($config['password'] ?? '');
                $auth = '';
                if ($pass !== '') {
                    $auth = ($user !== '' ? rawurlencode($user) : '') . ':' . rawurlencode($pass) . '@';
                }
                $hostPart = str_contains($host, ':') ? "[{$host}]" : $host;
                $url = "redis://{$auth}{$hostPart}:{$port}/{$db}";
            }
        }
        $prefix = (string) ($options['prefix'] ?? $config['prefix'] ?? '');
        return new RuntimeAsyncRedisConnection($url, $prefix);
    }

    public function connectToCluster(array $config, array $clusterOptions, array $options)
    {
        throw new \BadMethodCallException('Redis Cluster is not supported on the async Fiber Redis driver');
    }
}

final class RuntimeAsyncRedisManager extends \Illuminate\Redis\RedisManager
{
    public function __construct(
        $app,
        string $driver,
        array $config,
        private string $defaultUrl = '',
    ) {
        parent::__construct($app, $driver, $config);
    }

    protected function connector()
    {
        if ($this->driver === 'oxide') {
            return new RuntimeAsyncRedisConnector($this->defaultUrl);
        }
        return parent::connector();
    }
}

/**
 * Drop-in Guzzle handler delegating outbound HTTP calls to the runtime's shared libcurl pool.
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

$acquireSandbox = static function () use (&$sandboxPool, $baseApp, $sharedAsyncGuzzleClient, $enableAsyncRedis, $defaultRedisUrl): array {
    if ($sandboxPool !== []) {
        return array_pop($sandboxPool);
    }
    $sandbox = clone $baseApp;
    $sandbox->instance('app', $sandbox);
    $sandbox->instance(\Illuminate\Container\Container::class, $sandbox);
    $sandbox->instance(\Illuminate\Foundation\Application::class, $sandbox);

    \Illuminate\Container\Container::setInstance($sandbox);
    \Illuminate\Support\Facades\Facade::setFacadeApplication($sandbox);

    // Wire Laravel's Http:: facade on this sandbox to our non-blocking libcurl pool
    $dispatcher = $sandbox->bound(\Illuminate\Contracts\Events\Dispatcher::class)
        ? $sandbox->make(\Illuminate\Contracts\Events\Dispatcher::class)
        : null;
    $sandbox->instance(
        \Illuminate\Http\Client\Factory::class,
        new RuntimeAsyncHttpFactory($sharedAsyncGuzzleClient, $dispatcher)
    );
    \Illuminate\Support\Facades\Facade::clearResolvedInstance(\Illuminate\Http\Client\Factory::class);

    // Wire the 'oxide' non-blocking Redis driver (opt-in via OXIDE_ASYNC_REDIS=true or REDIS_CLIENT=oxide)
    if ($sandbox->bound('config')) {
        $cfg = $sandbox->make('config');
        $redisConfig = (array) $cfg->get('database.redis', []);
        $configuredClient = (string) ($redisConfig['client'] ?? 'phpredis');
        if ($enableAsyncRedis || $configuredClient === 'oxide') {
            $redisConfig['client'] = 'oxide';
            if ($defaultRedisUrl !== '') {
                $redisConfig['default']['url'] = $defaultRedisUrl;
                if (isset($redisConfig['cache']) && is_array($redisConfig['cache'])) {
                    $redisConfig['cache']['url'] = $defaultRedisUrl;
                }
            }
            $cfg->set('database.redis', $redisConfig);
            if (method_exists($sandbox, 'isDeferredService') && $sandbox->isDeferredService('redis')) {
                $sandbox->loadDeferredProvider('redis');
            }
            $asyncRedisManager = new RuntimeAsyncRedisManager($sandbox, 'oxide', $redisConfig, $defaultRedisUrl);
            $sandbox->instance('redis', $asyncRedisManager);
            $sandbox->instance(\Illuminate\Contracts\Redis\Factory::class, $asyncRedisManager);
            $sandbox->bind('redis.connection', static fn ($app) => $app->make('redis')->connection());
            \Illuminate\Support\Facades\Facade::clearResolvedInstance('redis');
        }
    }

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

// Facades keep the object they resolved, in one list for the whole thread. Each request gets its own list,
// which is put aside while the request waits for I/O: otherwise it would use objects of another request.
$swapFacades = \Closure::bind(static function (array $resolved): array {
    $previous = \Illuminate\Support\Facades\Facade::$resolvedInstance;
    \Illuminate\Support\Facades\Facade::$resolvedInstance = $resolved;
    return $previous;
}, null, \Illuminate\Support\Facades\Facade::class);

$activateSandbox = static function (\Illuminate\Foundation\Application $sandbox, \Illuminate\Http\Request $req, array $facades = []) use ($swapFacades): void {
    \Illuminate\Container\Container::setInstance($sandbox);
    \Illuminate\Support\Facades\Facade::setFacadeApplication($sandbox);
    $swapFacades($facades);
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

$handler = static function (int $reqId, \Illuminate\Http\Request $laravelRequest, array $ctx) use ($activateSandbox): bool {
    $app = $ctx['app'];
    $kernel = $ctx['kernel'];

    $activateSandbox($app, $laravelRequest);

    $response = null;
    try {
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

        // Flush the HTTP response to the HTTP host immediately before $kernel->terminate()
        // and sandbox cleanup so clients never wait on post-response work.
        oxide_finish_request($reqId, $status, $respHeaders, $body);

        return true;
    } finally {
        if ($response !== null) {
            try {
                $kernel->terminate($laravelRequest, $response);
            } catch (\Throwable $e) {
                error_log(sprintf('Laravel async terminate error: %s: %s', $e::class, $e->getMessage()));
            }
        }
    }
};

/** @var array<int, array{fiber: Fiber, req_id: int, ctx: array, req: \Illuminate\Http\Request, facades: array<string, mixed>}> $waiting */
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
            $opId = $fiber->start($reqId, $laravelReq, $ctx);
            if ($fiber->isTerminated()) {
                $releaseSandbox($ctx);
                $activeCount--;
            } else {
                $waiting[(int) $opId] = [
                    'fiber' => $fiber,
                    'req_id' => $reqId,
                    'ctx' => $ctx,
                    'req' => $laravelReq,
                    'facades' => $swapFacades([]),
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
            $activateSandbox($ctx['app'], $entry['req'], $entry['facades']);
            $nextOp = $fiber->resume($event);
            if ($fiber->isTerminated()) {
                $releaseSandbox($ctx);
                $activeCount--;
            } else {
                $entry['facades'] = $swapFacades([]);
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
