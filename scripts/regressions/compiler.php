<?php
/**
 * Checks php/compiler against Laravel's original classes: every case must give the same result with both.
 *
 *   php compiler.php <app directory> [pgsql DSN, user, password]     the app must have been compiled
 *
 * Runs itself twice, without and with the compiled classes, and compares the output.
 */

use Illuminate\Database\Capsule\Manager;
use Illuminate\Database\Eloquent\Casts\AsArrayObject;
use Illuminate\Database\Eloquent\Casts\Attribute;
use Illuminate\Database\Eloquent\Concerns\HasUuids;
use Illuminate\Database\Eloquent\Model;
use Illuminate\Database\Eloquent\SoftDeletes;
use Illuminate\Events\Dispatcher;

if (getenv('COMPILER_TEST') === false) {
    $run = static function (string $mode) use ($argv): string {
        putenv("COMPILER_TEST={$mode}");
        exec(implode(' ', array_map('escapeshellarg', [PHP_BINARY, ...$argv])) . ' 2>&1', $lines, $status);
        return implode("\n", $lines) . "\nstatus {$status}\n";
    };
    [$original, $compiled] = [$run('original'), $run('compiled')];
    if ($original !== $compiled || !str_ends_with($original, "end\nstatus 0\n")) {
        file_put_contents('/tmp/original.txt', $original);
        file_put_contents('/tmp/compiled.txt', $compiled);
        echo shell_exec('diff /tmp/original.txt /tmp/compiled.txt') ?: $original, "FAILED\n";
        exit(1);
    }
    echo 'ok: ', substr_count($original, "\n") - 2, " results are the same\n";
    exit(0);
}

$loader = require "{$argv[1]}/vendor/autoload.php";
if (getenv('COMPILER_TEST') === 'compiled' && !(require "{$argv[1]}/bootstrap/cache/oxide/load.php")($loader)) {
    exit("the compiled classes were not used\n");
}

class Post extends Model
{
    use SoftDeletes;

    protected $guarded = [];

    protected function casts(): array
    {
        return ['views' => 'integer', 'score' => 'decimal:2', 'live' => 'bool', 'tags' => 'array', 'extra' => AsArrayObject::class, 'at' => 'datetime', 'code' => 'string'];
    }

    public function getTitleAttribute($value) { return strtoupper((string) $value); }

    protected function slug(): Attribute { return Attribute::make(get: fn ($value, $all) => $value . '-' . $all['id']); }

    public function comments() { return $this->hasMany(Comment::class); }
}

class Comment extends Model { protected $guarded = []; public function post() { return $this->belongsTo(Post::class); } }

/** Models that must not be copied, because two new objects can differ */
class Counting extends Model
{
    public static int $made = 0;
    protected $table = 'posts';
    public function __construct(array $attributes = []) { $this->attributes['nth'] = ++self::$made; parent::__construct($attributes); }
}
class ByRequest extends Model { public static string $type = 'int'; protected $table = 'posts'; protected function casts(): array { return ['code' => self::$type]; } }
trait Stamped { public static int $n = 0; public ?string $stamp = null; public function initializeStamped() { $this->stamp = 'stamp ' . ++self::$n; } }
class WithTrait extends Model { use Stamped; protected $table = 'posts'; }
trait Labelled { public function initializeLabelled() { $this->mergeCasts(['code' => 'integer']); $this->hidden[] = 'score'; } }
class WithConstantTrait extends Model { use Labelled; protected $table = 'posts'; }
class OwnReads extends Model { protected $table = 'posts'; public function getAttributeValue($key) { return "own {$key}"; } }
class NoTimestamps extends Model { public $timestamps = false; protected $table = 'posts'; }
class TextKey extends Model { protected $table = 'posts'; protected $primaryKey = 'code'; protected $keyType = 'string'; public $incrementing = false; }
class Scoped extends Model { use SoftDeletes; protected $table = 'posts'; protected static function booted() { static::addGlobalScope('odd', fn ($query) => $query->where('live', true)); } }
class Uuid extends Model { use HasUuids; protected $table = 'uuids'; protected $guarded = []; public $timestamps = false; }

$db = new Manager;
$db->addConnection(['driver' => 'sqlite', 'database' => ':memory:']);
if (isset($argv[2])) {
    parse_str(strtr($argv[2], ';', '&'), $dsn);
    $db->addConnection(['driver' => 'pgsql', 'charset' => 'utf8', 'schema' => 'public', 'username' => $argv[3] ?? '', 'password' => $argv[4] ?? ''] + $dsn, 'pg');
}
$db->setEventDispatcher($events = new Dispatcher);
$db->setAsGlobal();
$db->bootEloquent();

$show = static function (string $what, mixed $value): void {
    echo $what, ': ', json_encode($value, JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION), "\n";
};
$try = static function (string $what, callable $do) use ($show): void {
    try {
        $show($what, $do());
    } catch (Throwable $e) {
        $show($what, $e::class . ' ' . preg_replace('/pdo_stmt_\w+/', 'S', strtok($e->getMessage(), "\n")));
    }
};

foreach (isset($argv[2]) ? ['default', 'pg'] : ['default'] as $connection) {
    echo "-- {$connection}\n";
    $db->getDatabaseManager()->setDefaultConnection($connection);
    $schema = Manager::schema($connection);
    foreach (['posts', 'comments', 'uuids'] as $table) { $schema->dropIfExists($table); }
    $schema->create('posts', function ($t) {
        $t->id(); $t->string('title')->nullable(); $t->string('slug')->nullable(); $t->integer('views')->nullable(); $t->decimal('score', 8, 4)->nullable();
        $t->boolean('live')->nullable(); $t->text('tags')->nullable(); $t->text('extra')->nullable(); $t->dateTime('at')->nullable(); $t->string('code')->nullable();
        $t->timestamps(); $t->softDeletes();
    });
    $schema->create('comments', function ($t) { $t->id(); $t->foreignId('post_id'); $t->string('body'); $t->timestamps(); });
    $schema->create('uuids', function ($t) { $t->uuid('id')->primary(); $t->string('name'); });

    Carbon\Carbon::setTestNow('2026-01-02 03:04:05');
    foreach ([1, 2, 3] as $i) {
        $post = Post::create(['title' => "post {$i}", 'slug' => 's', 'views' => "1{$i}", 'score' => "2.{$i}56", 'live' => $i % 2, 'tags' => [$i], 'extra' => ['a' => $i], 'at' => "2026-0{$i}-01 10:00:00", 'code' => "00{$i}"]);
        $post->comments()->createMany([['body' => 'x'], ['body' => 'y']]);
    }
    Post::create([]);

    $columns = ['id', 'title', 'slug', 'views', 'score', 'live', 'tags', 'at', 'code', 'created_at', 'deleted_at', 'missing', ''];
    foreach ([Post::class, WithTrait::class, WithConstantTrait::class, OwnReads::class, NoTimestamps::class, TextKey::class] as $class) {
        foreach ([1, 2] as $round) { // the second time every answer is remembered
            foreach ($class::orderBy('id')->get() as $model) {
                foreach ($columns as $column) { $try("{$class} {$column}", fn () => $model->{$column}); }
                $try("{$class} array", fn () => $model->toArray());
                $show("{$class} state", [$model->getTable(), $model->getConnectionName(), $model->exists, $model->getCasts(), $model->getHidden(), $model->isDirty(), $model->stamp ?? null]);
            }
        }
    }

    // What one object changes must not reach another
    $a = Post::first();
    $a->mergeCasts(['views' => 'string', 'code' => 'integer']);
    $a->setAttribute('views', 5)->makeVisible('x')->setTable('other');
    $b = Post::first();
    $show('merged casts', [$a->views, $a->code, $b->views, $b->code, $b->getTable(), $b->getCasts()]);
    $show('new from changed', [$a->newInstance()->getCasts(), $a->newInstance()->getTable(), $a->newInstance(['views' => 3])->views, (new Post)->getTable()]);
    $a = Post::first();
    $a->extra['a'] = 99;
    $show('class cast', [$a->extra['a'], $a->isDirty('extra'), $a->getAttributes()['extra'], Post::first()->extra['a']]);
    $a = Post::first();
    $a->timestamps = false;
    $show('timestamps off', [$a->created_at, Post::first()->created_at]);
    $a = Post::first();
    $a->setKeyName('code')->setIncrementing(false);
    $show('other key', [$a->getKey(), $a->id, $a->code]);
    $a = NoTimestamps::first();
    $a->timestamps = true;
    $show('timestamps on', $a->created_at);
    $a = Post::first();
    $a->setKeyType('string');
    $show('key type', $a->id);
    $a = Post::first();
    $a->setRawAttributes(['views' => '7', 'new' => '8']);
    $show('raw', [$a->views, $a->new, $a->title]);

    $show('counting', [Counting::first()->nth === null, Counting::$made > 0, (new Counting)->nth === Counting::$made]);
    foreach (['int', 'string', 'int'] as ByRequest::$type) { $show('casts by request', [ByRequest::first()->code, ByRequest::query()->getModel()->getCasts()]); }
    $show('relations', [Post::with('comments')->find(2)->comments->pluck('body')->all(), Comment::with('post')->first()->post->title, Post::withCount('comments')->first()->comments_count, Post::has('comments')->count()]);
    $u = Uuid::create(['name' => 'n']);
    $show('uuid', [strlen($u->id), Uuid::find($u->id)->is($u), $u->getIncrementing()]);
    $clone = Post::first()->replicate();
    $show('replicate', [$clone->exists, $clone->id, $clone->title]);
    $show('serialize', unserialize(serialize(Post::first()))->views);
    Post::find(3)->delete();
    $show('soft delete', [Post::count(), Post::withTrashed()->count(), Post::onlyTrashed()->first()->trashed()]);
    foreach ([true, false] as $strict) { Model::preventAccessingMissingAttributes($strict); $try('missing', fn () => Post::first()->nothing); }

    // laravel-async-worker.php has several applications in a thread, and swaps these properties between them
    $swap = Closure::bind(static function (array $new): array {
        $old = [];
        foreach (['booting', 'booted', 'bootedCallbacks', 'traitInitializers', 'globalScopes'] as $name) {
            if (property_exists(self::class, $name)) { [$old[$name], self::$$name] = [self::$$name, $new[$name] ?? []]; }
        }
        return $old;
    }, null, Model::class);
    $show('scopes, first application', [Scoped::count(), Scoped::count(), (new Scoped)->newInstance()->newQuery()->count()]);
    $first = $swap([]);
    $show('scopes, second application', [Scoped::count(), Scoped::count(), (new Scoped)->newInstance()->newQuery()->count()]);
    $swap($first);
    $show('scopes, first application again', Scoped::count());

    // Prepared statements
    $c = $db->getConnection($connection);
    $all = fn () => array_map(fn ($r) => (array) $r, $c->select('select * from uuids where name = ?', ['n']));
    $count = fn () => array_map('count', $all());
    $same = 'select id, views from posts where views > ? order by id';
    foreach ([10, 11, 12, 10] as $min) { $show("views > {$min}", array_map(fn ($r) => (array) $r, $c->select($same, [$min]))); }
    $try('wrong value', fn () => $c->select($same, ['x']));
    $show('after an error', count($c->select($same, [10])));
    $c->select($same, [10]);
    $try('no value', fn () => $c->select($same, []));
    $show('pairs', $c->table('posts')->orderBy('id')->pluck('views', 'id')->all());
    $show('while iterating', (function () use ($c, $same) { foreach ($c->cursor($same, [0]) as $row) { $n = ($n ?? 0) + count($c->select($same, [$row->views])); } return $n; })());
    $show('pretend', $c->pretend(fn ($c) => $c->select($same, [1]))[0]['query']);
    $count(); $count(); $count();
    $schema->table('uuids', fn ($t) => $t->string('later')->nullable());
    $show('new column', $count());
    $show('new column again', $count());
    $schema->table('uuids', fn ($t) => $t->dropColumn('later'));
    $c->beginTransaction();
    $show('in a transaction', $count());
    $c->rollBack();
    $show('after rollback', $count());
    if ($connection === 'pg') {
        $c->unprepared('deallocate all');
        $show('deallocated', $count());
        $pid = fn () => $c->select('select pg_backend_pid() as pid')[0]->pid;
        [$old] = [$pid(), $pid(), $pid()];
        $c->disconnect();
        $new = $pid();
        usleep(200000);
        $show('connection closed', [$old !== $new, $c->select('select count(*) as n from pg_stat_activity where pid = ?', [$old])[0]->n]);
        for ($i = 0; $i < 3; $i++) { for ($j = 0; $j < 150; $j++) { $c->select("select {$j} as n"); } }
        $show('statements on the server', $c->select('select count(*) as n from pg_prepared_statements')[0]->n <= 102);
    }
    $db->getDatabaseManager()->purge($connection);
}

// Wildcard listeners
$events->listen('app.*', fn () => 'wild');
$show('wildcard', [$events->hasListeners('app.x'), $events->hasListeners('app.x'), $events->hasListeners('other'), $events->hasListeners('other')]);
$events->listen('oth*', fn () => 'late');
$show('added later', [$events->hasListeners('other'), $events->dispatch('other'), $events->dispatch('app.x')]);
$events->forget('app.*');
$show('forgotten', [$events->hasListeners('app.x'), $events->hasListeners('other')]);
echo "end\n";
