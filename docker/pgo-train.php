<?php

declare(strict_types=1);

/**
 * Representative PGO training workload for embedded ZTS libphp:
 * exercises Laravel/API hot paths including Reflection-based DI resolution,
 * middleware closure pipelines, ArrayAccess/Iterator collections, magic getters,
 * JSON encode/decode, PCRE routing, DateTimeImmutable, HMAC/Base64 signing,
 * Fibers, multibyte strings, and exception handling.
 */

final class BenchContainer
{
    /** @var array<string, callable> */
    private array $bindings = [];

    /** @var array<string, ReflectionClass<object>> */
    private array $reflections = [];

    public function bind(string $key, callable $factory): void
    {
        $this->bindings[$key] = $factory;
    }

    public function make(string $key, array $args = []): mixed
    {
        return ($this->bindings[$key])($this, $args);
    }

    /**
     * @param class-string $class
     * @return list<string>
     */
    public function inspectConstructorParams(string $class): array
    {
        $ref = $this->reflections[$class] ??= new ReflectionClass($class);
        $ctor = $ref->getConstructor();
        if ($ctor === null) {
            return [];
        }
        $names = [];
        foreach ($ctor->getParameters() as $param) {
            $names[] = $param->getName();
        }
        return $names;
    }
}

final class BenchModel implements ArrayAccess
{
    public function __construct(private array $attributes)
    {
    }

    public function __get(string $key): mixed
    {
        return $this->attributes[$key] ?? null;
    }

    public function offsetExists(mixed $offset): bool
    {
        return isset($this->attributes[$offset]);
    }

    public function offsetGet(mixed $offset): mixed
    {
        return $this->attributes[$offset] ?? null;
    }

    public function offsetSet(mixed $offset, mixed $value): void
    {
        $this->attributes[$offset] = $value;
    }

    public function offsetUnset(mixed $offset): void
    {
        unset($this->attributes[$offset]);
    }

    public function toArray(): array
    {
        return $this->attributes;
    }
}

final class BenchCollection implements IteratorAggregate, Countable
{
    public function __construct(private array $items)
    {
    }

    public function filter(callable $fn): self
    {
        return new self(array_values(array_filter($this->items, $fn)));
    }

    public function map(callable $fn): self
    {
        return new self(array_map($fn, $this->items));
    }

    public function getIterator(): Traversable
    {
        return new ArrayIterator($this->items);
    }

    public function count(): int
    {
        return count($this->items);
    }
}

$container = new BenchContainer();
$container->bind('user', static fn (BenchContainer $c, array $a): BenchModel => new BenchModel([
    'id' => $a[0],
    'name' => 'User ' . $a[0],
    'email' => "user{$a[0]}@example.com",
    'roles' => ['admin', 'developer'],
    'active' => ($a[0] % 2 === 0),
]));

$headers = [
    'host' => 'api.example.com',
    'accept' => 'application/json',
    'user-agent' => 'oxidephp-pgo/1.0',
    'accept-encoding' => 'zstd, gzip',
    'x-request-id' => 'deadbeef-000000000001',
];

$middlewares = [
    static fn (array $req, callable $next): array => $next($req + ['auth' => true]),
    static fn (array $req, callable $next): array => $next($req + ['cors' => '*']),
    static fn (array $req, callable $next): array => $next($req + ['throttled' => false]),
];

$pipeline = array_reduce(
    array_reverse($middlewares),
    static fn (callable $carry, callable $mw): callable => static fn (array $req): array => $mw($req, $carry),
    static fn (array $req): array => ['status' => 200, 'req' => $req]
);

$tz = new DateTimeZone('UTC');
$secret = 'oxidephp-pgo-signing-key';

for ($i = 0; $i < 25000; $i++) {
    $model = $container->make('user', [$i]);
    $normalized = [];
    foreach ($headers as $k => $v) {
        $normalized['HTTP_' . strtoupper(str_replace('-', '_', $k))] = $v;
    }

    $resp = $pipeline(['path' => '/api/v1/users/' . $model['id'], 'host' => $normalized['HTTP_HOST']]);

    $payload = json_encode([
        'status' => $resp['status'],
        'id' => $model->id,
        'name' => $model->name,
        'meta' => $model->toArray(),
        'host' => $normalized['HTTP_HOST'],
    ], JSON_THROW_ON_ERROR);
    $decoded = json_decode($payload, true, 512, JSON_THROW_ON_ERROR);
    preg_match('#^/api/v1/users/(\d+)$#', '/api/v1/users/' . $decoded['id'], $matches);

    if (($i & 15) === 0) {
        $container->inspectConstructorParams(BenchModel::class);
        $col = (new BenchCollection([$i, $i + 1, $i + 2, $i + 3]))
            ->filter(static fn (int $n): bool => ($n & 1) === 0)
            ->map(static fn (int $n): string => sprintf('item-%04d', $n));
        $count = count($col);
        $ts = (new DateTimeImmutable('now', $tz))->format(DateTimeInterface::ATOM);
        $sig = base64_encode(hash_hmac('sha256', $ts . '|' . $count, $secret, true));
        $lower = mb_strtolower($sig . '|' . $model->email, 'UTF-8');
        str_contains($lower, '@example.com');
    }

    if (($i & 63) === 0) {
        $fiber = new Fiber(static function (int $v): int {
            $resumed = Fiber::suspend($v + 1);
            return $resumed * 2;
        });
        $yielded = $fiber->start($i);
        $fiber->resume($yielded + 1);
        $fiber->getReturn();

        try {
            throw new RuntimeException('pgo-exception-path');
        } catch (RuntimeException) {
            // Exercise exception unwind tables
        }
    }
}
