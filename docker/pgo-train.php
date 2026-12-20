<?php

declare(strict_types=1);

/**
 * Representative PGO training workload for libphp 8.4 ZTS:
 * exercises OOP/DI containers, magic getters, JSON encode/decode,
 * array pipelines, PCRE routing regexes, string transforms, and exceptions.
 */

final class BenchContainer
{
    /** @var array<string, callable> */
    private array $bindings = [];

    public function bind(string $key, callable $factory): void
    {
        $this->bindings[$key] = $factory;
    }

    public function make(string $key, array $args = []): mixed
    {
        return ($this->bindings[$key])($this, $args);
    }
}

final class BenchModel
{
    public function __construct(private array $attributes)
    {
    }

    public function __get(string $key): mixed
    {
        return $this->attributes[$key] ?? null;
    }

    public function toArray(): array
    {
        return $this->attributes;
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
    'user-agent' => 'oha/1.0',
    'accept-encoding' => 'zstd, gzip',
];

for ($i = 0; $i < 40000; $i++) {
    $model = $container->make('user', [$i]);
    $normalized = [];
    foreach ($headers as $k => $v) {
        $normalized['HTTP_' . strtoupper(str_replace('-', '_', $k))] = $v;
    }
    $payload = json_encode([
        'id' => $model->id,
        'name' => $model->name,
        'meta' => $model->toArray(),
        'host' => $normalized['HTTP_HOST'],
    ], JSON_THROW_ON_ERROR);
    $decoded = json_decode($payload, true, 512, JSON_THROW_ON_ERROR);
    preg_match('#^/api/v1/users/(\d+)$#', '/api/v1/users/' . $decoded['id'], $matches);
}
