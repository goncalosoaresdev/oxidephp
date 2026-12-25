#!/usr/local/bin/php
<?php

declare(strict_types=1);

/**
 * oxide build: puts an app, PHP, OxidePHP and the libraries they need into one file that runs on any Linux of the
 * same CPU type. It runs in the OxidePHP image, or an image made from it, and packs the PHP extensions and settings
 * of that image. csrc/onefile/launcher.c describes what the file does when it starts.
 */

const USAGE = <<<'TXT'
Usage: oxide build [options] [app directory]

Puts the app, PHP and OxidePHP into one file.

  -o, --output <file>    Name of the file (default: name of the app directory)
  -e, --env <NAME=value> Default for an environment variable, for example OXIDE_WORKERS=4. Can be used more than once.
                         Everybody who has the file can read it, so do not use it for passwords.
      --fast             Compress less: a quicker build, but a bigger file

TXT;

const PREFIX = '/usr/local';
const TOOLS = PREFIX . '/lib/oxide';
const MAGIC = 'OXIDEONE';

function fail(string $message): never
{
    fwrite(STDERR, "oxide: {$message}\n");
    exit(1);
}

/** Writes the archive that launcher.c reads */
final class Archive
{
    /** @var array<string, true> */
    private array $directories = ['' => true];

    public int $files = 0;

    public int $bytes = 0;

    /** @param resource $stream */
    public function __construct(private $stream) {}

    public function directory(string $path): void
    {
        if (!isset($this->directories[$path])) {
            $this->directory(self::parent($path));
            $this->directories[$path] = true;
            $this->entry('d', $path);
        }
    }

    public function link(string $path, string $target): void
    {
        $this->directory(self::parent($path));
        $this->entry('l', $path, strlen($target));
        $this->write($target);
    }

    public function text(string $path, string $contents): void
    {
        $this->directory(self::parent($path));
        $this->entry('f', $path, strlen($contents));
        $this->write($contents);
    }

    public function file(string $path, string $source): void
    {
        $this->directory(self::parent($path));
        $in = @fopen($source, 'rb') ?: fail("cannot read {$source}");
        $stat = fstat($in);
        $this->entry('f', $path, $stat['size'], ($stat['mode'] & 0111) !== 0, $stat['mtime']);
        // Not stream_copy_to_stream(): PHP 8.6 stops after 64 KB when it copies to a pipe
        for ($left = $stat['size']; $left > 0; $left -= strlen($data)) {
            $data = (string) fread($in, min($left, 1 << 18));
            $data !== '' || fail("cannot pack {$source}");
            $this->write($data);
        }
        fclose($in);
        $this->files++;
        $this->bytes += $stat['size'];
    }

    public function end(): void
    {
        $this->entry("\0", '');
    }

    private function entry(string $type, string $path, int $size = 0, bool $executable = false, int $time = 0): void
    {
        $this->write(pack('aCvPP', $type, (int) $executable, strlen($path), $size, max(0, $time)) . $path);
    }

    private function write(string $data): void
    {
        if (fwrite($this->stream, $data) !== strlen($data)) {
            fail('cannot compress the app');
        }
    }

    private static function parent(string $path): string
    {
        return str_contains($path, '/') ? dirname($path) : '';
    }
}

/**
 * The libraries that the files need, and the loader.
 *
 * @param  list<string>  $files
 * @return array{array<string, string>, string} [name => path, path of the loader]
 */
function libraries(array $files): array
{
    $libraries = [];
    $loader = null;
    foreach ($files as $file) {
        exec('ldd ' . escapeshellarg($file) . ' 2>&1', $lines);
    }
    foreach ($lines as $line) {
        if (preg_match('/^\s*(\S+) => not found/', $line, $m)) {
            fail("the library {$m[1]} is missing in this image");
        } elseif (preg_match('/^\s*(\S+) => (\/\S+)/', $line, $m)) {
            $libraries[basename($m[1])] = $m[2];
        } elseif (preg_match('/^\s*(\/\S*\/ld-linux\S*)/', $line, $m)) {
            $loader = $m[1];
            $libraries[basename($loader)] = $loader; // libc.so.6 needs it by this name
        }
    }
    ksort($libraries);

    return [$libraries, $loader ?? fail('this image has no loader for shared libraries')];
}

function pack_runtime(Archive $archive): void
{
    $binaries = ['oxidephp' => PREFIX . '/bin/oxidephp', 'php' => PREFIX . '/bin/php'];
    $extensions = glob(ini_get('extension_dir') . '/*.so') ?: [];
    if (extension_loaded('imagick')) { // ImageMagick loads each format from a system directory
        fwrite(STDERR, "oxide: imagick will not work in this file, because its image formats cannot be packed yet. gd works.\n");
    }
    [$libraries, $loader] = libraries([...array_values($binaries), ...$extensions]);

    $archive->file('bin/php', TOOLS . '/launcher');
    foreach ($binaries as $name => $path) {
        $archive->file("libexec/{$name}", $path);
        $archive->file("run/{$name}", $loader);
    }
    foreach ($libraries as $name => $path) {
        $archive->file("lib/{$name}", $path);
    }
    foreach ($extensions as $path) {
        $archive->file('ext/' . basename($path), $path);
    }
    // Character sets for iconv(). The C library loads them when they are needed.
    foreach (glob(dirname((string) realpath($libraries['libc.so.6'])) . '/gconv/*') ?: [] as $path) {
        if (is_file($path)) {
            $archive->file('lib/gconv/' . basename($path), $path);
        }
    }
    foreach (glob('/app/*.php') ?: [] as $path) {
        if (preg_match('/^(laravel|amqp)-/', basename($path))) {
            $archive->file('workers/' . basename($path), $path);
        }
    }

    $ini = (string) php_ini_loaded_file();
    $ini !== '' ? $archive->file('etc/php.ini', $ini) : $archive->text('etc/php.ini', '');
    $archive->text('etc/conf.d/00-oxide-files.ini', "extension_dir=\"\${OXIDE_FILES}/ext\"\nopenssl.cafile=\"\${SSL_CERT_FILE}\"\ncurl.cainfo=\"\${SSL_CERT_FILE}\"\n");
    foreach (array_filter(array_map('trim', explode(',', (string) php_ini_scanned_files()))) as $path) {
        $archive->file('etc/conf.d/' . basename($path), $path);
    }
    $archive->file('etc/cacert.pem', '/etc/ssl/certs/ca-certificates.crt');
    $archive->file('etc/openssl.cnf', '/etc/ssl/openssl.cnf');
}

/** What must not get into the file: secrets, data that belongs to one server, and what only development needs */
function is_skipped(string $path, bool $laravel): bool
{
    $name = basename($path);
    if (in_array($name, ['.git', '.DS_Store'], true) || in_array($path, ['node_modules', 'auth.json', '.oxide'], true)) {
        return true;
    }
    if (str_starts_with($path, '.env') && $path !== '.env.example') {
        return true;
    }
    if (!$laravel) {
        return false;
    }
    if (dirname($path) === 'bootstrap/cache') { // config.php contains the values of .env, and others contain absolute paths
        return !preg_match('/^(packages|services|events|routes-.*)\.php$|^oxide$|^\.gitignore$/', $name);
    }

    return $path === 'storage' || $path === 'public/hot' || $path === 'public/storage'
        || (dirname($path) === 'database' && preg_match('/\.(sqlite|sqlite3|db)\b/', $name) === 1);
}

/** Whether a file is an app that was packed before, or the one that is being written now */
function is_packed(string $file): bool
{
    $in = filesize($file) > filesize(TOOLS . '/launcher') ? @fopen($file, 'rb') : false;
    if ($in === false) {
        return false;
    }
    $start = fread($in, 65536);
    fseek($in, -32, SEEK_END);
    $end = fread($in, 8);
    fclose($in);

    return $end === MAGIC || $start === file_get_contents(TOOLS . '/launcher', length: 65536);
}

function pack_app(Archive $archive, string $root, bool $laravel, string $path = '', array $parents = []): void
{
    $directory = $path === '' ? $root : "{$root}/{$path}";
    $parents[] = realpath($directory);
    $names = @scandir($directory) ?: fail("cannot read {$directory}");
    foreach (array_diff($names, ['.', '..']) as $name) {
        $inner = $path === '' ? $name : "{$path}/{$name}";
        $source = "{$root}/{$inner}";
        if (is_skipped($inner, $laravel)) {
            continue;
        }
        if (is_link($source)) {
            $real = realpath($source);
            if ($real === false) {
                fwrite(STDERR, "oxide: skipped {$inner}, a link to a file that does not exist\n");
                continue;
            }
            $target = (string) readlink($source);
            if ($target[0] !== '/' && str_starts_with($real, "{$root}/")) {
                $archive->link("app/{$inner}", $target);
                continue;
            }
            if (in_array($real, $parents, true)) {
                continue;
            }
        }
        if (is_dir($source)) {
            $archive->directory("app/{$inner}");
            pack_app($archive, $root, $laravel, $inner, $parents);
        } elseif (is_file($source) && !($path === '' && is_packed($source))) {
            $archive->file("app/{$inner}", $source);
        }
    }
}

function build(array $arguments): void
{
    $app = $output = null;
    $environment = [];
    $level = 19;
    while (($argument = array_shift($arguments)) !== null) {
        if (preg_match('/^(--output|--env)=(.*)$/s', $argument, $m)) {
            [$argument, $value] = [$m[1], $m[2]];
        } elseif (in_array($argument, ['-o', '--output', '-e', '--env'], true)) {
            $value = array_shift($arguments) ?? fail("{$argument} needs a value");
        }
        match (true) {
            $argument === '-o', $argument === '--output' => $output = $value,
            $argument === '-e', $argument === '--env' => preg_match('/^[A-Za-z_]\w*=[^\0]*$/s', $value)
                ? $environment[] = $value : fail("--env needs NAME=value, not {$value}"),
            $argument === '--fast' => $level = 3,
            $argument[0] === '-' || $app !== null => fail("unknown option {$argument}\n\n" . USAGE),
            default => $app = $argument,
        };
    }
    $root = realpath($app ?? '.');
    if ($root === false || !is_dir($root)) {
        fail("there is no directory {$app}");
    }
    $laravel = is_file("{$root}/artisan");
    if (is_file("{$root}/composer.json") && !is_file("{$root}/vendor/autoload.php")) {
        fail("{$root}/vendor is missing. Run composer install first.");
    }
    if (!$laravel && !is_file("{$root}/worker.php") && !preg_grep('/^OXIDE_SCRIPT=/', $environment)) {
        fail("{$root} has no artisan and no worker.php. Name your worker script with --env OXIDE_SCRIPT=...");
    }
    $installed = "{$root}/vendor/composer/installed.json";
    if (is_file($installed) && (json_decode((string) file_get_contents($installed), true)['dev'] ?? false)) {
        fwrite(STDERR, "oxide: this app contains development packages. composer install --no-dev makes the file smaller.\n");
    }

    $output ??= basename($root);
    if (is_dir($output)) {
        fail("{$output} is a directory. Choose another name with --output.");
    }
    $temporary = "{$output}.tmp" . getmypid();
    register_shutdown_function(static function () use ($temporary): void {
        @unlink($temporary);
    });
    @copy(TOOLS . '/launcher', $temporary) || fail("cannot write {$output}");
    $offset = filesize($temporary);
    $process = proc_open([TOOLS . '/compress', (string) $level], [['pipe', 'r'], ['file', $temporary, 'a'], STDERR], $pipes)
        ?: fail('cannot compress the app');

    $archive = new Archive($pipes[0]);
    pack_runtime($archive);
    $runtime = $archive->bytes;
    $archive->directory('app');
    pack_app($archive, $root, $laravel);
    if ($laravel) {
        // From .oxide/<id>/app to the directory that .oxide is in
        $archive->link('app/.env', '../../../.env');
        $archive->link('app/storage', '../../../storage');
        if (is_dir("{$root}/database")) {
            $archive->link('app/database/database.sqlite', '../storage/database.sqlite');
        }
        if (is_link("{$root}/public/storage") || is_dir("{$root}/public/storage")) {
            $archive->link('app/public/storage', '../storage/app/public');
        }
        $archive->directory('views');
    }
    $archive->text('env', implode("\0", $environment));
    $archive->end();
    fclose($pipes[0]);
    if (proc_close($process) !== 0) {
        fail("cannot write {$output}");
    }

    // The id is also the name of the directory where the file unpacks itself
    $id = substr(hash_file('sha256', $temporary), 0, 16);
    if (file_put_contents($temporary, MAGIC . pack('P', $offset) . $id, FILE_APPEND) !== 32
        || !chmod($temporary, 0755) || !rename($temporary, $output)) {
        fail("cannot write {$output}");
    }
    clearstatcache();
    printf("%s: %.1f MB (unpacked: %.1f MB for the app, %.1f MB for PHP %s and OxidePHP)\n",
        $output, filesize($output) / 1e6, ($archive->bytes - $runtime) / 1e6, $runtime / 1e6, PHP_VERSION);
}

$arguments = array_slice($argv, 1);
$command = array_shift($arguments);
if ($command !== 'build' || array_intersect(['-h', '--help'], $arguments)) {
    $help = in_array($command, ['build', 'help', '-h', '--help'], true);
    fwrite($help ? STDOUT : STDERR, USAGE);
    exit($help ? 0 : 1);
}
ini_set('memory_limit', '1G');
build($arguments);
