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
use Symfony\Component\HttpFoundation\BinaryFileResponse;
use Symfony\Component\HttpFoundation\StreamedResponse;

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

$appDir = getenv('LARAVEL_APP_DIR') ?: getcwd();
$loader = require $appDir . '/vendor/autoload.php';
// Faster copies of some Laravel classes, if /app/compiler/compile.php ran when the image was built
if (is_file($appDir . '/bootstrap/cache/oxide/load.php')) {
    (require $appDir . '/bootstrap/cache/oxide/load.php')($loader);
}

/** @var Application $app */
$app = require $appDir . '/bootstrap/app.php';

// OPcache skips files that are newer than the start of the PHP request, and for a worker that is its own start.
// Views that Laravel compiles later would be compiled by PHP again for every page, so switch that off.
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

$applicationState = new RuntimeApplicationState($app);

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
    $applicationState,
    $customFlushHook,
    $forgetScoped,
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

    $applicationState->restore();

    // Livewire remembers what it did for a page, such as adding its script. After restore(), as it reads the config.
    if ($app->resolved('livewire')) {
        $app->make('livewire')->flushState();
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
