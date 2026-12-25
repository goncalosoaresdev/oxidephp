<?php

declare(strict_types=1);

/**
 * Gives laravel-amqp-worker.php a few messages without RabbitMQ. The user of one message must be gone for the next.
 *
 * Usage: LARAVEL_APP_DIR=<app> php amqp-state.php /app/laravel-amqp-worker.php
 */

use Illuminate\Auth\GenericUser;
use Illuminate\Container\Container;
use Illuminate\Contracts\Auth\Guard;

/** The worker calls this in a loop. OxidePHP has it built in, the plain PHP CLI does not. */
function oxide_handle_amqp_delivery(callable $handler): bool
{
    static $users = ['ada', 'bob', '', 'eva'];
    $user = array_shift($users);
    if ($user !== null) {
        $handler(['body' => $user, 'queue' => 'test']);
    }

    return $user !== null;
}

final class RememberUser
{
    /** @var list<string> */
    public static array $seen = [];

    public function __invoke(array $delivery, mixed $user): string
    {
        $read = static fn (): string => (app(Guard::class)->id() ?? '-') . '/' . (auth()->id() ?? '-');
        $before = $read();
        if ($user !== null) {
            auth()->setUser(new GenericUser(['id' => $user]));
        }
        $callbacks = Closure::bind(static fn (Container $app): int => count($app->reboundCallbacks['request'] ?? []), null, Container::class);
        self::$seen[] = "{$before} {$read()} " . $callbacks(app());

        return 'ack';
    }
}

putenv('OXIDE_AMQP_HANDLER=' . RememberUser::class);
require $argv[1];

$callbacks = substr(RememberUser::$seen[0] ?? '', -1); // the same number after every message
$expected = ["-/- ada/ada {$callbacks}", "-/- bob/bob {$callbacks}", "-/- -/- {$callbacks}", "-/- eva/eva {$callbacks}"];
if (RememberUser::$seen !== $expected) {
    echo "FAILED: before and after the login of each message, and callbacks for guards:\n", implode("\n", RememberUser::$seen), "\n";
    exit(1);
}
echo "AMQP messages do not share a login\n";
