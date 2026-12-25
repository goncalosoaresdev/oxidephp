<?php

declare(strict_types=1);

/**
 * OxidePHP Laravel Fiber + Async I/O Worker (Zero Octane).
 *
 * - Hydrates Illuminate\Http\Request directly in C via oxide_poll_laravel_event().
 * - Gives every concurrent request a booted Application of its own, from a reusable pool, and swaps
 *   the static properties in which Laravel keeps application state on every Fiber switch.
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

$loader = require $appDir . '/vendor/autoload.php';
// Faster copies of some Laravel classes, if /app/compiler/compile.php ran when the image was built
if (is_file($appDir . '/bootstrap/cache/oxide/load.php')) {
    (require $appDir . '/bootstrap/cache/oxide/load.php')($loader);
}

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
        private string $defaultUrl,
        private \Illuminate\Redis\RedisManager $blocking,
    ) {
        parent::__construct($app, $driver, $config);
    }

    public function connection($name = null)
    {
        // Only a Fiber can wait without blocking. Service providers and the flush hook run outside of one.
        return \Fiber::getCurrent() === null ? $this->blocking->connection($name) : parent::connection($name);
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
    /** @var (callable(\Psr\Http\Message\RequestInterface, array<string, mixed>): \GuzzleHttp\Promise\PromiseInterface)|null */
    private $blocking = null;

    public function __invoke(\Psr\Http\Message\RequestInterface $request, array $options): \GuzzleHttp\Promise\PromiseInterface
    {
        // Only a Fiber can wait without blocking. Service providers and the flush hook run outside of one.
        if (\Fiber::getCurrent() === null) {
            $this->blocking ??= \GuzzleHttp\Utils::chooseHandler();
            return ($this->blocking)($request, $options);
        }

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

/**
 * Replaces only the transport. Middleware, events and fakes of the `Http::` facade keep working.
 */
final class RuntimeAsyncPendingRequest extends \Illuminate\Http\Client\PendingRequest
{
    public function buildHandlerStack()
    {
        static $transport = null;
        $transport ??= new RuntimeAsyncGuzzleHandler();
        return $this->pushHandlers(\GuzzleHttp\HandlerStack::create($transport));
    }
}

final class RuntimeAsyncHttpFactory extends \Illuminate\Http\Client\Factory
{
    protected function newPendingRequest()
    {
        return (new RuntimeAsyncPendingRequest($this, $this->globalMiddleware))->withOptions(value($this->globalOptions));
    }
}

/**
 * The state of an application right after it booted. `restore()` undoes what a request changed.
 *
 * An application normally ends with its request, so Laravel and apps freely change settings on the way. An
 * `auth:admin` middleware, for example, makes `admin` the default guard in the config. The next request
 * must not start with that. The other Laravel HTTP worker has the same class.
 */
final class RuntimeApplicationState
{
    private const URL_PROPERTIES = ['forcedRoot', 'forceScheme', 'assetRoot'];

    /** Callbacks that the container runs when it creates something */
    private const CONTAINER_CALLBACKS = [
        'globalBeforeResolvingCallbacks', 'globalResolvingCallbacks', 'globalAfterResolvingCallbacks',
        'beforeResolvingCallbacks', 'resolvingCallbacks', 'afterResolvingCallbacks',
    ];

    /** How to find the current page number and show the links. Livewire replaces these for its own tables. */
    private const PAGINATION = [
        \Illuminate\Pagination\AbstractPaginator::class => [
            'currentPathResolver', 'currentPageResolver', 'queryStringResolver', 'viewFactoryResolver', 'defaultView', 'defaultSimpleView',
        ],
        \Illuminate\Pagination\AbstractCursorPaginator::class => ['currentCursorResolver'],
    ];

    /** @var array<string, mixed> */
    private array $config;

    private int $terminatingCallbacks;

    /** @var array<string, array<mixed>> */
    private array $containerCallbacks = [];

    /** @var array<class-string, array<string, mixed>> */
    private array $pagination = [];

    private string $locale;

    private string $fallbackLocale;

    private string $dateLocale;

    /** @var array{string, string} Locale and currency */
    private array $number;

    private string $timezone;

    /** @var array<string, mixed> */
    private array $url = [];

    /** @var array<string, mixed> */
    private array $urlDefaults = [];

    /** @var array<string, mixed> */
    private array $viewData = [];

    /** @var array<string, mixed> */
    private array $vite = [];

    /** @var array<string, mixed> Data that Inertia shares with every page, and its other settings */
    private array $inertia = [];

    /** The team that Spatie's permission package checks the roles of */
    private mixed $permissionsTeam = null;

    /** @var array<string, array<string, mixed>> Contents of the `array` cache stores */
    private array $cache = [];

    /** @var array<string, true> Connections that log their queries */
    private array $queryLogs = [];

    public function __construct(private readonly \Illuminate\Foundation\Application $app)
    {
        // Packages can have service providers that Laravel loads when they are first needed. Load them now: they
        // add their default config only once, and restore() would remove it if that happened during a request.
        foreach ($app->getDeferredServices() as $service => $provider) {
            if (!str_starts_with($provider, 'Illuminate\\')) {
                try {
                    $app->loadDeferredProvider($service);
                } catch (\Throwable $e) {
                    report($e); // Only requests that use the package should fail
                }
            }
        }

        $this->locale = $app->getLocale();
        $this->fallbackLocale = $app->getFallbackLocale();
        $this->dateLocale = \Carbon\Carbon::getLocale();
        $this->number = [\Illuminate\Support\Number::defaultLocale(), \Illuminate\Support\Number::defaultCurrency()];
        $this->timezone = date_default_timezone_get();

        // Create these now. One that a request creates might already have the settings of that request.
        $url = $app->make('url');
        foreach (self::URL_PROPERTIES as $property) {
            $this->url[$property] = self::get($url, \Illuminate\Routing\UrlGenerator::class, $property);
        }
        $this->urlDefaults = $url->getDefaultParameters();
        $view = $app->bound('view') ? $app->make('view') : null;
        if ($view instanceof \Illuminate\View\Factory) {
            $this->viewData = $view->getShared();
        }
        $this->vite = self::all($app->make(\Illuminate\Foundation\Vite::class), \Illuminate\Foundation\Vite::class);
        if ($app->bound(\Inertia\ResponseFactory::class)) {
            $this->inertia = self::all($app->make(\Inertia\ResponseFactory::class), \Inertia\ResponseFactory::class);
        }
        if ($app->resolved(\Spatie\Permission\PermissionRegistrar::class)) {
            try {
                $this->permissionsTeam = $app->make(\Spatie\Permission\PermissionRegistrar::class)->getPermissionsTeamId();
            } catch (\Throwable) {
                // The app finds the team in its own way, which needs a request
            }
        }

        foreach ($this->arrayStores() as $name => $store) {
            $this->cache[$name] = self::get($store, \Illuminate\Cache\ArrayStore::class, 'storage');
        }
        foreach ($this->connections() as $name => $connection) {
            if ($connection->logging()) {
                $this->queryLogs[$name] = true;
            }
        }

        foreach (self::PAGINATION as $class => $properties) {
            foreach ($properties as $property) {
                $this->pagination[$class][$property] = self::get(null, $class, $property);
            }
        }

        // Last, because the lines above can add to them
        $this->config = $app->make('config')->all();
        $this->terminatingCallbacks = count(self::get($app, \Illuminate\Foundation\Application::class, 'terminatingCallbacks'));
        foreach (self::CONTAINER_CALLBACKS as $property) {
            $this->containerCallbacks[$property] = self::get($app, \Illuminate\Container\Container::class, $property);
        }
    }

    public function restore(): void
    {
        $app = $this->app;
        $this->dropAfterResponseWork();
        $this->dropContainerCallbacks();
        $this->dropGuards();
        foreach ($this->pagination as $class => $properties) {
            foreach ($properties as $property => $value) {
                self::set(null, $class, $property, $value);
            }
        }

        // Before the config, which these change too
        if ($app->getLocale() !== $this->locale) {
            $app->setLocale($this->locale);
        }
        if ($app->getFallbackLocale() !== $this->fallbackLocale) {
            $app->setFallbackLocale($this->fallbackLocale);
        }
        if (\Carbon\Carbon::getLocale() !== $this->dateLocale) {
            \Carbon\Carbon::setLocale($this->dateLocale);
        }
        \Illuminate\Support\Number::useLocale($this->number[0]);
        \Illuminate\Support\Number::useCurrency($this->number[1]);
        if (date_default_timezone_get() !== $this->timezone) {
            date_default_timezone_set($this->timezone);
        }

        self::set($app->make('config'), \Illuminate\Config\Repository::class, 'items', $this->config);

        $url = $app->make('url');
        foreach ($this->url as $property => $value) {
            self::set($url, \Illuminate\Routing\UrlGenerator::class, $property, $value);
        }
        if ($url->getDefaultParameters() !== $this->urlDefaults) {
            self::set($url, \Illuminate\Routing\UrlGenerator::class, 'routeGenerator', null); // holds the defaults
            $url->defaults($this->urlDefaults);
        }
        $view = $app->bound('view') ? $app->make('view') : null;
        if ($view instanceof \Illuminate\View\Factory) {
            self::set($view, \Illuminate\View\Factory::class, 'shared', $this->viewData);
        }
        self::putBack($app->make(\Illuminate\Foundation\Vite::class), \Illuminate\Foundation\Vite::class, $this->vite);
        $this->resetPackages();

        foreach ($this->arrayStores() as $name => $store) {
            self::set($store, \Illuminate\Cache\ArrayStore::class, 'storage', $this->cache[$name] ?? []);
            $store->locks = [];
        }
        foreach ($this->connections() as $name => $connection) {
            $connection->flushQueryLog();
            if ($connection->logging() && !isset($this->queryLogs[$name])) {
                $connection->disableQueryLog();
            }
            $connection->forgetRecordModificationState(); // `sticky` reads from the primary after a write
            $connection->resetTotalQueryDuration(); // DB::whenQueryingForLongerThan()
            $connection->allowQueryDurationHandlersToRunAgain();
        }
    }

    /** Packages that keep one object for all requests, with what it learned from the last one */
    private function resetPackages(): void
    {
        $app = $this->app;
        if ($app->resolved(\Inertia\ResponseFactory::class)) {
            self::putBack($app->make(\Inertia\ResponseFactory::class), \Inertia\ResponseFactory::class, $this->inertia);
        }
        $socialite = \Laravel\Socialite\Contracts\Factory::class;
        $socialite = $app->resolved($socialite) ? $app->make($socialite) : null;
        if ($socialite instanceof \Illuminate\Support\Manager) {
            $socialite->forgetDrivers(); // each has the request it was made in
        }
        // Values and roles can change while the worker runs, so they are looked up again for each request
        if ($app->resolved(\Laravel\Pennant\FeatureManager::class)) {
            $app->make(\Laravel\Pennant\FeatureManager::class)->flushCache();
        }
        if ($app->resolved(\Spatie\Permission\PermissionRegistrar::class)) {
            $permissions = $app->make(\Spatie\Permission\PermissionRegistrar::class);
            $permissions->setPermissionsTeamId($this->permissionsTeam);
            $permissions->clearPermissionsCollection();
        }
    }

    /**
     * dispatchAfterResponse() and terminating() add to a list that Laravel runs after each response and never
     * clears. Drop what a request added, or it would run again after every later one.
     */
    private function dropAfterResponseWork(): void
    {
        $all = self::get($this->app, \Illuminate\Foundation\Application::class, 'terminatingCallbacks');
        $keep = self::withoutCallbacksOfRequest($all, $this->terminatingCallbacks);
        $this->terminatingCallbacks = count($keep);
        self::set($this->app, \Illuminate\Foundation\Application::class, 'terminatingCallbacks', $keep);
    }

    /**
     * The same for `resolving()`, `afterResolving()` and the `resolved()` method of facades. Admin panels use these
     * on every page to add their colors, icons and page parts, which would also show up on other pages.
     */
    private function dropContainerCallbacks(): void
    {
        foreach ($this->containerCallbacks as $property => $known) {
            $all = self::get($this->app, \Illuminate\Container\Container::class, $property);
            if ($all === $known) {
                continue;
            }
            if (str_starts_with($property, 'global')) {
                $all = self::withoutCallbacksOfRequest($all, count($known));
            } else {
                foreach ($all as $service => $callbacks) {
                    $all[$service] = self::withoutCallbacksOfRequest($callbacks, count($known[$service] ?? []));
                }
            }
            $this->containerCallbacks[$property] = $all;
            self::set($this->app, \Illuminate\Container\Container::class, $property, $all);
        }
    }

    /**
     * The worker forgets the guards after each request, so that nobody stays logged in. Two more places keep them,
     * with their user: the instance behind the `Guard` contract, and callbacks that give each guard the new request.
     */
    private function dropGuards(): void
    {
        $this->app->forgetInstance('auth.driver');
        $callbacks = self::get($this->app, \Illuminate\Container\Container::class, 'reboundCallbacks');
        $callbacks['request'] = array_values(array_filter($callbacks['request'] ?? [], static function (\Closure $callback): bool {
            $target = (new \ReflectionFunction($callback))->getStaticVariables()['target'] ?? null;

            return !$target instanceof \Illuminate\Contracts\Auth\Guard;
        }));
        self::set($this->app, \Illuminate\Container\Container::class, 'reboundCallbacks', $callbacks);
    }

    /**
     * Drops what was added after the first `$known` callbacks. What a service provider adds is meant for all
     * requests, so that stays. It can happen during a request too: the view services do it when they are first used.
     *
     * @param array<mixed> $callbacks
     * @return array<mixed>
     */
    private static function withoutCallbacksOfRequest(array $callbacks, int $known): array
    {
        if (count($callbacks) === $known) {
            return $callbacks;
        }
        $keep = array_slice($callbacks, 0, $known);
        foreach (array_slice($callbacks, $known) as $callback) {
            $owner = self::owner($callback);
            if ($owner !== null && is_subclass_of($owner, \Illuminate\Support\ServiceProvider::class)) {
                $keep[] = $callback;
            }
        }

        return $keep;
    }

    /** The class whose code created the callback */
    private static function owner(mixed $callback): object|string|null
    {
        if (!$callback instanceof \Closure) {
            return is_array($callback) ? $callback[0] : null;
        }
        $function = new \ReflectionFunction($callback);
        $class = $function->getClosureScopeClass()?->name;

        // The resolved() method of facades puts the callback inside one of its own
        return $class === \Illuminate\Support\Facades\Facade::class
            ? self::owner($function->getStaticVariables()['callback'] ?? null)
            : $class;
    }

    /** @return array<string, \Illuminate\Cache\ArrayStore> */
    private function arrayStores(): array
    {
        $cache = $this->app->resolved('cache') ? $this->app->make('cache') : null;
        $stores = [];
        if ($cache instanceof \Illuminate\Cache\CacheManager) {
            foreach (self::get($cache, \Illuminate\Cache\CacheManager::class, 'stores') as $name => $repository) {
                $store = $repository instanceof \Illuminate\Cache\Repository ? $repository->getStore() : null;
                if ($store instanceof \Illuminate\Cache\ArrayStore) {
                    $stores[$name] = $store;
                }
            }
        }
        return $stores;
    }

    /** @return array<string, \Illuminate\Database\Connection> */
    private function connections(): array
    {
        $db = $this->app->resolved('db') ? $this->app->make('db') : null;
        return $db instanceof \Illuminate\Database\DatabaseManager
            ? array_filter($db->getConnections(), static fn ($c): bool => $c instanceof \Illuminate\Database\Connection)
            : [];
    }

    /** Without an object, the property is a static one */
    private static function get(?object $object, string $class, string $property): mixed
    {
        return \Closure::bind(static fn () => $object === null ? self::$$property : $object->{$property}, null, $class)();
    }

    private static function set(?object $object, string $class, string $property, mixed $value): void
    {
        \Closure::bind(static function () use ($object, $property, $value): void {
            if ($object === null) {
                self::$$property = $value;
            } else {
                $object->{$property} = $value;
            }
        }, null, $class)();
    }

    /** @return array<string, mixed> */
    private static function all(object $object, string $class): array
    {
        return \Closure::bind(static fn () => get_object_vars($object), null, $class)();
    }

    /** @param array<string, mixed> $values What all() returned earlier */
    private static function putBack(object $object, string $class, array $values): void
    {
        foreach (self::all($object, $class) as $property => $value) {
            if (array_key_exists($property, $values) && $value !== $values[$property]) {
                self::set($object, $class, $property, $values[$property]);
            }
        }
    }
}

/**
 * An application that serves one request at a time.
 *
 * Applications are booted separately instead of cloned: a clone shares every object that the original
 * has resolved (auth guards, the session store, database connections, the router and its routes, the
 * singletons of the app itself), and a request that waits for I/O would continue with the user of another.
 */
final class RuntimeSandbox
{
    public \Illuminate\Foundation\Application $app;

    public \Illuminate\Contracts\Http\Kernel $kernel;

    public RuntimeApplicationState $state;

    /** @var array<class-string, array<string, mixed>> Static properties, while another sandbox is active */
    public array $statics = [];

    /** Carbon's locale, which is one setting for the whole thread, while another sandbox is active */
    public string $dateLocale = '';

    /** The same for PHP's default timezone */
    public string $timezone = '';
}

/**
 * Laravel keeps some state of an application, or of its current request, in static properties. Only one
 * sandbox at a time can own those, so they are swapped whenever the worker turns to another one.
 */
final class RuntimeSandboxSwitch
{
    private const STATICS = [
        \Illuminate\Container\Container::class => ['instance'],
        \Illuminate\Support\Facades\Facade::class => ['app', 'resolvedInstance'],
        \Illuminate\Foundation\Bootstrap\HandleExceptions::class => ['app'],
        \Illuminate\Support\Once::class => ['instance'],
        // A model registers its listeners and scopes once, with the application that is active then
        \Illuminate\Database\Eloquent\Model::class => [
            'resolver', 'dispatcher', 'booting', 'booted', 'bootedCallbacks', 'traitInitializers',
            'globalScopes', 'ignoreOnTouch', 'ignoreTimestampsOn', 'isBroadcasting', 'unguarded',
        ],
        \Illuminate\Pagination\AbstractPaginator::class => [
            'currentPathResolver', 'currentPageResolver', 'queryStringResolver', 'viewFactoryResolver', 'defaultView', 'defaultSimpleView',
        ],
        \Illuminate\Pagination\AbstractCursorPaginator::class => ['currentCursorResolver'],
        \Illuminate\Support\Number::class => ['locale', 'currency'],
        \Illuminate\Queue\Queue::class => ['createPayloadCallbacks'],
        \Illuminate\View\Component::class => ['factory', 'componentsResolver', 'bladeViewCache'],
        \Illuminate\View\DynamicComponent::class => ['compiler', 'componentClasses'],
        // Set for each request by the TrustProxies and TrustHosts middleware
        \Symfony\Component\HttpFoundation\Request::class => [
            'trustedProxies', 'trustedHeaderSet', 'trustedHostPatterns', 'trustedHosts',
            'trustedHostsLiterals', 'trustedHostsRegexps',
        ],
        // What Livewire knows about the page or update that it is working on. flushState() clears it.
        \Livewire\ComponentHookRegistry::class => ['components'],
        \Livewire\Mechanisms\ExtendBlade\ExtendBlade::class => ['livewireComponents'],
        \Livewire\Mechanisms\HandleComponents\HandleComponents::class => ['renderStack', 'componentStack'],
        \Livewire\Features\SupportAutoInjectedAssets\SupportAutoInjectedAssets::class => ['hasRenderedAComponentThisRequest', 'forceAssetInjection'],
        \Livewire\Features\SupportCompiledWireKeys\SupportCompiledWireKeys::class => ['loopStack', 'currentLoop'],
        \Livewire\Features\SupportDisablingBackButtonCache\SupportDisablingBackButtonCache::class => ['disableBackButtonCache'],
        \Livewire\Features\SupportJsModules\SupportJsModules::class => ['modulesMountedThisRequest'],
        \Livewire\Features\SupportLegacyModels\SupportLegacyModels::class => ['rules'],
        \Livewire\Features\SupportModels\SupportModels::class => ['resolvedModels', 'staleModels'],
        \Livewire\Features\SupportNestingComponents\SupportNestingComponents::class => ['stubbedChildren'],
        \Livewire\Features\SupportReactiveProps\SupportReactiveProps::class => ['pendingChildParams', 'pendingUpdates'],
        \Livewire\Features\SupportRedirects\SupportRedirects::class => ['redirectorCacheStack', 'atLeastOneMountedComponentHasRedirected'],
        \Livewire\Features\SupportScriptsAndAssets\SupportScriptsAndAssets::class => [
            'alreadyRunAssetKeys', 'countersByViewPath', 'renderedAssets', 'nonLivewireAssets',
        ],
        \Livewire\Features\SupportStreaming\SupportStreaming::class => ['response'],
        \Livewire\Features\SupportValidation\SupportValidation::class => ['view'],
        \Livewire\Features\SupportWireModelingNestedComponents\SupportWireModelingNestedComponents::class => ['outersByComponentId'],
    ];

    private ?RuntimeSandbox $active = null;

    /** @var array<class-string, \Closure(?array<string, mixed>): array<string, mixed>> */
    private array $accessors = [];

    /** @var array<class-string, array<string, mixed>> Values from before any application was booted */
    private array $initial = [];

    public function __construct()
    {
        foreach (self::STATICS as $class => $names) {
            if (!class_exists($class)) {
                continue;
            }
            // Not every supported Laravel version has all of them
            $names = array_values(array_filter($names, static fn (string $name): bool => property_exists($class, $name)));
            $this->accessors[$class] = \Closure::bind(static function (?array $values) use ($names): array {
                if ($values !== null) {
                    foreach ($values as $name => $value) {
                        self::$$name = $value;
                    }
                    return $values;
                }
                $current = [];
                foreach ($names as $name) {
                    $current[$name] = self::$$name;
                }
                return $current;
            }, null, $class);
        }
        $this->initial = $this->read();
    }

    /** Make `$sandbox` the active one. `null` leaves none active, as before the first application was booted. */
    public function to(?RuntimeSandbox $sandbox): void
    {
        if ($sandbox !== null && $sandbox === $this->active) {
            return;
        }
        if ($this->active !== null) {
            $this->active->statics = $this->read();
            $this->active->dateLocale = \Carbon\Carbon::getLocale();
            $this->active->timezone = date_default_timezone_get();
        }
        $this->active = $sandbox;
        foreach ($sandbox->statics ?? $this->initial as $class => $values) {
            $this->accessors[$class]($values);
        }
        if ($sandbox !== null) {
            // The static properties hold these now. A second copy would only keep old objects alive.
            $sandbox->statics = [];
            $this->useDateLocale($sandbox->dateLocale);
            if (date_default_timezone_get() !== $sandbox->timezone) {
                date_default_timezone_set($sandbox->timezone);
            }
        }
    }

    /** `$sandbox` has just been booted, so the static properties are already its own. */
    public function adopt(RuntimeSandbox $sandbox): void
    {
        $this->active = $sandbox;
    }

    private function useDateLocale(string $locale): void
    {
        if (\Carbon\Carbon::getLocale() === $locale) {
            return;
        }
        \Carbon\Carbon::setLocale($locale);
        \Carbon\CarbonImmutable::setLocale($locale);
        \Carbon\CarbonPeriod::setLocale($locale);
        \Carbon\CarbonInterval::setLocale($locale);
        \Illuminate\Support\Carbon::setLocale($locale);
    }

    /** @return array<class-string, array<string, mixed>> */
    private function read(): array
    {
        return array_map(static fn (\Closure $accessor): array => $accessor(null), $this->accessors);
    }
}

$switch = new RuntimeSandboxSwitch();

// OPcache skips files that are newer than the start of the PHP request, and for a worker that is its own start.
// Views that Laravel compiles later would be compiled by PHP again for every page, so switch that off.
ini_set('opcache.file_update_protection', '0');

$bootSandbox = static function (bool $first) use ($appDir, $switch, $enableAsyncRedis, $defaultRedisUrl): RuntimeSandbox {
    $switch->to(null);

    /** @var \Illuminate\Foundation\Application $app */
    $app = require $appDir . '/bootstrap/app.php';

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

    // Register the non-blocking clients before the app boots. A service that is created while it boots, such
    // as the session store, would keep using the client it was given.
    $app->extend(
        \Illuminate\Http\Client\Factory::class,
        static fn ($factory, $app) => new RuntimeAsyncHttpFactory($app->make(\Illuminate\Contracts\Events\Dispatcher::class))
    );
    // Opt-in via OXIDE_ASYNC_REDIS=true or REDIS_CLIENT=oxide
    $app->extend('redis', static function ($redis, $app) use ($enableAsyncRedis, $defaultRedisUrl) {
        $redisConfig = (array) $app->make('config')->get('database.redis', []);
        $configuredClient = (string) ($redisConfig['client'] ?? 'phpredis');
        if (!$enableAsyncRedis && $configuredClient !== 'oxide') {
            return $redis;
        }
        $redisConfig['client'] = 'oxide';
        if ($defaultRedisUrl !== '') {
            $redisConfig['default']['url'] = $defaultRedisUrl;
            if (isset($redisConfig['cache']) && is_array($redisConfig['cache'])) {
                $redisConfig['cache']['url'] = $defaultRedisUrl;
            }
        }
        $app->make('config')->set('database.redis', $redisConfig);
        $blockingClient = $configuredClient === 'oxide' ? 'phpredis' : $configuredClient;
        $blocking = new \Illuminate\Redis\RedisManager($app, $blockingClient, ['client' => $blockingClient] + $redisConfig);
        return new RuntimeAsyncRedisManager($app, 'oxide', $redisConfig, $defaultRedisUrl, $blocking);
    });

    $sandbox = new RuntimeSandbox();
    $sandbox->app = $app;
    $sandbox->kernel = $kernel = $app->make(\Illuminate\Contracts\Http\Kernel::class);

    $warmupReq = \Illuminate\Http\Request::create('/up', 'GET');
    if ($first) {
        // Also loads the classes that every request needs
        $kernel->terminate($warmupReq, $kernel->handle($warmupReq));
    } else {
        // PHP has one set of error handlers, which the first application installed. Installing them again
        // would report every fatal error once per application.
        $app->instance(\Illuminate\Foundation\Bootstrap\HandleExceptions::class, new class {
            public function bootstrap(\Illuminate\Contracts\Foundation\Application $app): void
            {
                \Closure::bind(static function () use ($app): void {
                    self::$app = $app;
                }, null, \Illuminate\Foundation\Bootstrap\HandleExceptions::class)();
            }
        });
        $app->instance('request', $warmupReq);
        $kernel->bootstrap();
    }
    $app->forgetScopedInstances();

    \Illuminate\Support\Facades\Facade::clearResolvedInstances();
    $sandbox->state = new RuntimeApplicationState($app);
    $switch->adopt($sandbox);
    return $sandbox;
};

/** @var list<RuntimeSandbox> $sandboxPool */
$sandboxPool = [];

// Every sandbox holds an application in memory. Leave a quarter of the worker's memory to the requests, or
// it would keep reaching OXIDE_MAX_MEMORY_MB and restart.
$maxMemoryMb = getenv('OXIDE_MAX_MEMORY_MB');
$memoryLimits = array_filter([
    ($maxMemoryMb === false ? 128 : (int) $maxMemoryMb) * 1048576,
    ini_parse_quantity((string) ini_get('memory_limit')),
], static fn (int $bytes): bool => $bytes > 0);
$sandboxBudget = $memoryLimits === [] ? PHP_INT_MAX : intdiv(min($memoryLimits), 4) * 3;

$firstSandbox = $bootSandbox(true);
gc_collect_cycles();
$sandboxBytes = 0;
if ($maxFibers > 1) {
    // Boot a second one now. An app that cannot be booted twice, because a route file declares a function
    // for example, must fail at startup and not when two requests arrive at the same time.
    $before = memory_get_usage();
    $sandboxPool[] = $bootSandbox(false);
    $sandboxBytes = memory_get_usage() - $before;
}
$sandboxPool[] = $firstSandbox;
unset($firstSandbox);
$sandboxLimitLogged = false;

/** Whether another request can start now: with an idle sandbox, or with enough memory to boot one. */
$hasCapacity = static function (int $active) use (&$sandboxPool, &$sandboxBytes, &$sandboxLimitLogged, $sandboxBudget): bool {
    if ($sandboxPool !== [] || $active === 0 || memory_get_usage() + $sandboxBytes <= $sandboxBudget) {
        return true;
    }
    if (!$sandboxLimitLogged) {
        $sandboxLimitLogged = true;
        error_log(sprintf(
            'Laravel async worker: limited to %d concurrent requests by memory. Raise OXIDE_MAX_MEMORY_MB and memory_limit to allow more.',
            $active
        ));
    }
    return false;
};

$acquireSandbox = static function () use (&$sandboxPool, &$sandboxBytes, $bootSandbox): RuntimeSandbox {
    if ($sandboxPool !== []) {
        return array_pop($sandboxPool);
    }
    $before = memory_get_usage();
    $sandbox = $bootSandbox(false);
    $sandboxBytes = max($sandboxBytes, memory_get_usage() - $before);
    return $sandbox;
};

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

$resetSandbox = static function (RuntimeSandbox $sandbox) use ($customFlushHook): void {
    $app = $sandbox->app;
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
            $stores = $session->getDrivers();
        } else {
            $stores = method_exists($session, 'driver') ? [$session->driver()] : [];
        }
        foreach ($stores as $store) {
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
                        $connection->rollBack();
                    }
                }
            }
        }
    }
    $sandbox->state->restore();
    if ($app->resolved('livewire')) {
        $app->make('livewire')->flushState(); // after restore(), as it reads the config
    }
    if ($app->resolved('log')) {
        $log = $app->make('log');
        if (method_exists($log, 'withoutContext')) {
            $log->withoutContext();
        }
        if (method_exists($log, 'flushSharedContext')) {
            $log->flushSharedContext();
        }
    }
    \Illuminate\Support\Once::flush();
    if ($customFlushHook !== null) {
        $customFlushHook($app);
    }
    \Illuminate\Support\Facades\Facade::clearResolvedInstances();
};

/** Call while the sandbox is still active. One that cannot be reset is dropped, never reused. */
$releaseSandbox = static function (RuntimeSandbox $sandbox) use (&$sandboxPool, $resetSandbox, $switch): void {
    try {
        $resetSandbox($sandbox);
        $sandboxPool[] = $sandbox;
    } catch (\Throwable $e) {
        error_log(sprintf('Laravel async worker: request state could not be reset, booting a new application: %s: %s', $e::class, $e->getMessage()));
        try {
            if ($sandbox->app->resolved('db')) {
                foreach ($sandbox->app->make('db')->getConnections() as $connection) {
                    $connection->disconnect(); // ends an open transaction now, not when PHP frees the object
                }
            }
        } catch (\Throwable) {
        }
        $switch->to(null);
    }
};

$handler = static function (int $reqId, \Illuminate\Http\Request $laravelRequest, RuntimeSandbox $sandbox): void {
    $app = $sandbox->app;
    $kernel = $sandbox->kernel;

    $app->instance('request', $laravelRequest);
    \Illuminate\Support\Facades\Facade::clearResolvedInstance('request');
    if ($app->resolved('url')) {
        $app->make('url')->setRequest($laravelRequest);
    }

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

/** @var array<int, array{fiber: Fiber, req_id: int, sandbox: RuntimeSandbox, output: list<string>}> $waiting */
$waiting = [];
$activeCount = 0;
$baseObLevel = ob_get_level();

// Output buffers form one stack for the whole thread. Take those of a request that starts to wait (in the
// middle of a Blade view, for example) off it, or the next request would write into them.
$takeOutput = static function () use ($baseObLevel): array {
    $buffers = [];
    while (ob_get_level() > $baseObLevel) {
        $buffers[] = (string) ob_get_clean();
    }
    return array_reverse($buffers);
};
$restoreOutput = static function (array $buffers): void {
    foreach ($buffers as $buffer) {
        ob_start();
        echo $buffer;
    }
};

while (true) {
    $event = oxide_poll_laravel_event($activeCount, $hasCapacity($activeCount) ? $maxFibers : $activeCount);
    if ($event === null) {
        break;
    }
    if ($event['type'] === 'request') {
        $entry = ['fiber' => new Fiber($handler), 'req_id' => (int) $event['req_id'], 'sandbox' => null, 'output' => []];
        $activeCount++;
    } elseif ($event['type'] === 'io' && isset($waiting[(int) $event['op_id']])) {
        $entry = $waiting[(int) $event['op_id']];
        unset($waiting[(int) $event['op_id']]);
    } else {
        continue;
    }

    $fiber = $entry['fiber'];
    try {
        if ($fiber->isStarted()) {
            $switch->to($entry['sandbox']);
            $restoreOutput($entry['output']);
            $opId = $fiber->resume($event);
        } else {
            $entry['sandbox'] = $acquireSandbox();
            $switch->to($entry['sandbox']);
            $opId = $fiber->start($entry['req_id'], $event['request'], $entry['sandbox']);
        }
        if (!$fiber->isTerminated()) {
            $entry['output'] = $takeOutput();
            $waiting[(int) $opId] = $entry;
            continue;
        }
    } catch (\Throwable $e) {
        error_log(sprintf('Laravel fiber error: Uncaught %s: %s in %s:%d', $e::class, $e->getMessage(), $e->getFile(), $e->getLine()));
        oxide_finish_request(
            $entry['req_id'],
            500,
            ['content-type' => 'text/plain; charset=utf-8'],
            $exposeErrors ? $e->getMessage() : 'Internal Server Error'
        );
    }
    $takeOutput();
    $activeCount--;
    if ($entry['sandbox'] !== null) {
        $releaseSandbox($entry['sandbox']);
    }
    unset($entry, $fiber, $event);
}
