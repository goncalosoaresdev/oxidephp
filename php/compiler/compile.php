<?php

declare(strict_types=1);

/**
 * Laravel compiler: writes faster copies of a few Laravel classes into bootstrap/cache/oxide, which the OxidePHP
 * workers load instead of the originals.
 *
 *   php /app/compiler/compile.php [app directory]     run it when the image is built, after `composer install`
 *   php compile.php --fingerprints <framework/src>    for maintainers: the fingerprints of a Laravel version
 *
 * Laravel works out many things again and again that cannot change while an image runs: the table of a model, its
 * casts, whether a class has a certain method. The copies remember the answer.
 *
 * Each change is written for exact versions of the methods it touches or relies on, known by a fingerprint of
 * their code. If one differs, for example in another version of Laravel, the change is left out and Laravel's own
 * code runs. So a new version of Laravel can make this useless, but not wrong.
 */

const COPY_MODELS = <<<'PHP'

    /** @var array<string, static|false> */
    private static array $oxidePristine = [];

    /** `new $class`, or a copy of an untouched object where that is the same */
    public static function oxideFresh(string $class): object
    {
        $pristine = self::oxidePristine($class);

        return $pristine === false ? new $class : clone $pristine;
    }

    private static function oxidePristine(string $class): self|false
    {
        // The first object boots the class, which adds its scopes and listeners. The async worker has several
        // applications, each with its own list of booted classes: in every one of them, `new` must do that first.
        if (! isset(self::$booted[$class])) {
            return false;
        }

        return self::$oxidePristine[$class] ??= \OxidePHP\Laravel\ModelFacts::pristine($class, self::$traitInitializers[$class] ?? []);
    }

PHP;

const READ_ATTRIBUTES = <<<'PHP'

    /** @var array<string, array<string, array{int, ?string, ?string}>> How to read an attribute, and the cast that is for */
    private static array $oxideReads = [];

    /** @var array<string, array<string, bool>> */
    private static array $oxideGetMutators = [];

    private function oxideRead($key): array
    {
        $cast = $this->casts[$key] ?? null;
        $how = 0; // Laravel's own code
        $scale = null;
        if (\OxidePHP\Laravel\ModelFacts::readsAreStandard(static::class)
            && ! $this->hasGetMutator($key) && ! $this->hasAttributeMutator($key)
            && $key !== $this->getCreatedAtColumn() && $key !== $this->getUpdatedAtColumn()) {
            $how = $cast === null ? 1 : match ($this->getCastType($key)) {
                'int', 'integer' => 2,
                'string' => 3,
                'bool', 'boolean' => 4,
                'decimal' => 5,
                default => 0,
            };
            if ($how === 5 && ($scale = explode(':', $cast, 2)[1] ?? null) === null) {
                $how = 0; // `decimal` without a number of digits: a mistake that Laravel reports
            }
        }

        return self::$oxideReads[static::class][$key] = [$how, $cast, $scale];
    }

PHP;

const READ_ATTRIBUTE = <<<'PHP'

        if ($key) {
            [$how, $cast, $scale] = self::$oxideReads[static::class][$key] ?? $this->oxideRead($key);
            if ($how !== 0 && ($this->casts[$key] ?? null) === $cast && array_key_exists($key, $this->attributes)
                && ! isset($this->classCastCache[$key]) && ! isset($this->attributeCastCache[$key])) {
                $value = $this->attributes[$key];
                if ($how === 1 && $key === $this->primaryKey && $this->incrementing) {
                    $how = $this->keyType === 'int' ? 2 : 0; // the key has a cast of its own
                }
                if ($how === 1 || ($value === null && $how !== 0)) {
                    return $value;
                }
                switch ($how) {
                    case 2: return (int) $value;
                    case 3: return (string) $value;
                    case 4: return (bool) $value;
                    case 5: return $this->asDecimal($value, $scale);
                }
            }
        }

PHP;

const REUSE_STATEMENTS = <<<'PHP'

    /** @var array<int, array{object, array<string, \PDOStatement>}> Prepared statements of each PDO connection */
    private array $oxideStatements = [];

    /** @var array<string, true> Queries that ran once */
    private array $oxideSeen = [];

    /** Prepared statements last as long as the connection: prepare a query that comes back only once. */
    private function oxideSelect($query, $bindings, $useReadPdo, $fetchUsing)
    {
        return $this->run($query, $bindings, function ($query, $bindings) use ($useReadPdo, $fetchUsing) {
            $pdo = $this->getPdoForSelect($useReadPdo);
            $id = spl_object_id($pdo);
            if (($this->oxideStatements[$id][0] ?? null) !== $pdo) {
                $this->oxideStatements[$id] = [$pdo, []];
            }
            $statements = &$this->oxideStatements[$id][1];
            $key = count($bindings) . ' ' . $query; // a statement remembers its values, so a missing one would go unnoticed
            $known = $statements[$key] ?? null;

            // Many queries never come back, because they contain ids. A statement also keeps its last result in memory.
            if ($known === null && ! isset($this->oxideSeen[$key])) {
                if (count($this->oxideSeen) >= 500) {
                    $this->oxideSeen = [];
                }
                $this->oxideSeen[$key] = true;

                return $this->oxideFetch($pdo->prepare($query), $bindings, $fetchUsing);
            }
            if ($pdo->inTransaction()) { // where the second attempt below is not possible
                return $this->oxideFetch($pdo->prepare($query), $bindings, $fetchUsing);
            }

            unset($statements[$key]); // it goes to the end of the list below, unless it fails
            try {
                $statement = $known ?? $pdo->prepare($query);
                $rows = $this->oxideFetch($statement, $bindings, $fetchUsing);
            } catch (\PDOException $e) {
                // The columns of the table changed, or something discarded the statement
                if ($known === null || ! in_array($e->getCode(), ['0A000', '26000'], true)) {
                    throw $e;
                }
                $statement = $pdo->prepare($query);
                $rows = $this->oxideFetch($statement, $bindings, $fetchUsing);
            }
            if (count($rows) <= 100) {
                $statements[$key] = $statement;
                if (count($statements) > 100) {
                    unset($statements[array_key_first($statements)]);
                }
            }

            return $rows;
        });
    }

    private function oxideFetch($statement, $bindings, $fetchUsing)
    {
        $statement = $this->prepared($statement);
        $this->bindValues($statement, $this->prepareBindings($bindings));
        $statement->execute();

        return $statement->fetchAll(...$fetchUsing);
    }

PHP;

/**
 * Changes that belong together. `methods`: file => [method => fingerprints]. `edits`: file => [method => code to put
 * at its start, or [search, replace]]. `add`: file => code to put at the end of the class.
 */
const CHANGES = [
    'copy models instead of building each one from scratch' => [
        'methods' => [
            'Database/Eloquent/Model.php' => [
                '__construct' => ['b3e2da8419c1'], 'newInstance' => ['3403ae079a68'], 'query' => ['d6db2eaf377b'], '__callStatic' => ['c1b9b00ffa0e'],
                'bootIfNotBooted' => ['e77cbefc9c66'], 'bootTraits' => ['be1ef25b078f', '68c39da5269d'], 'initializeTraits' => ['70d15d1bdad0'],
                'initializeModelAttributes' => ['4a1f2791570a', '2950037d16a5'], 'fill' => ['0766d9fbb6d9', 'cb72bfda47a8'],
                'setConnection' => ['f126384e01ff'], 'setTable' => ['cf1105e8e609'], 'resolveClassAttribute' => ['01889b6eb897'],
                'clearBootedModels' => ['dfdf63bceb50', 'cbc1b84f1593'],
            ],
            'Database/Eloquent/Concerns/HasAttributes.php' => [
                'initializeHasAttributes' => ['3258973b0735'], 'mergeDefaultAttributes' => ['12e4c471d47e', '503479782082'],
                'syncOriginal' => ['98a7747f05c2'], 'mergeCasts' => ['4ce648e2222b'], 'ensureCastsAreStringValues' => ['76b1529c2534', '693d20d56785'],
            ],
            'Database/Eloquent/Concerns/HasRelationships.php' => [
                'newRelatedInstance' => ['99a262d226a7', 'f2218ee3f614'], 'initializeHasRelationships' => ['68a33ed867f8'],
            ],
            'Database/Eloquent/Concerns/HasTimestamps.php' => ['initializeHasTimestamps' => ['6a4216dd7f38']],
            'Database/Eloquent/Concerns/GuardsAttributes.php' => ['initializeGuardsAttributes' => ['32bd3a6d2103']],
            'Database/Eloquent/Concerns/HidesAttributes.php' => ['initializeHidesAttributes' => ['969c48568449']],
            'Database/Eloquent/Concerns/HasUniqueStringIds.php' => ['initializeHasUniqueStringIds' => ['4164384e042a']],
            'Database/Eloquent/SoftDeletes.php' => ['initializeSoftDeletes' => ['22f6f9f06942', 'd301aac35450']],
        ],
        'edits' => [
            'Database/Eloquent/Model.php' => [
                'newInstance' => <<<'PHP'

        $pristine = self::oxidePristine(static::class);
        if ($pristine !== false && $this->casts === $pristine->casts) {
            $model = clone $pristine;
            $model->exists = $exists;
            $model->connection = $this->getConnectionName();
            $model->table = $this->getTable();

            return $attributes === [] ? $model : $model->fill((array) $attributes);
        }

PHP,
                'query' => ['new static', 'self::oxideFresh(static::class)'],
                '__callStatic' => ['new static', 'self::oxideFresh(static::class)'],
                'clearBootedModels' => "\n        self::\$oxidePristine = [];\n",
            ],
            'Database/Eloquent/Concerns/HasRelationships.php' => [
                'newRelatedInstance' => ['new $class', '\Illuminate\Database\Eloquent\Model::oxideFresh($class)'],
            ],
        ],
        'add' => ['Database/Eloquent/Model.php' => COPY_MODELS],
    ],
    'remember how to read each attribute' => [
        'methods' => [
            'Database/Eloquent/Model.php' => ['getKeyName' => ['ce5dda989918'], 'getKeyType' => ['c51858501375'], 'getIncrementing' => ['0f8d749b2817']],
            'Database/Eloquent/Concerns/HasAttributes.php' => [
                'getAttribute' => ['7e70eeeea07d'], 'hasAttribute' => ['54557641cbc1'], 'getAttributeValue' => ['34a362e4aa58'],
                'getAttributeFromArray' => ['ee51e89cbf92'], 'mergeAttributeFromCachedCasts' => ['83e0284ca5a1'],
                'mergeAttributeFromClassCasts' => ['ec15412a2e8c'], 'mergeAttributeFromAttributeCasts' => ['853bc978708d', '77c692995924'],
                'transformModelValue' => ['bf19f415a632', '67a7ccddf68c'], 'hasGetMutator' => ['13ce831a578a'],
                'hasAttributeGetMutator' => ['bf089d3d1d1d', '7d74044db636'], 'hasAttributeMutator' => ['339db6fe7823', 'dfd3a94405e2'],
                'hasCast' => ['e5a856d5737d'], 'getCasts' => ['2dd388c9fd52', '8dcc78467acc'], 'getCastType' => ['acb15f2a1250'],
                'castAttribute' => ['b868dd1d93c0'], 'isEncryptedCastable' => ['3ea9fca18316'], 'getDates' => ['a4ce27e8a984'],
            ],
            'Database/Eloquent/Concerns/HasTimestamps.php' => ['usesTimestamps' => ['4cd59a915b3e'], 'getCreatedAtColumn' => ['c4a8dbfdac11'], 'getUpdatedAtColumn' => ['1917c9cb25c1']],
        ],
        'edits' => ['Database/Eloquent/Concerns/HasAttributes.php' => [
            'getAttribute' => READ_ATTRIBUTE,
            'hasGetMutator' => ['return method_exists', 'return self::$oxideGetMutators[static::class][$key] ??= method_exists'],
        ]],
        'add' => ['Database/Eloquent/Concerns/HasAttributes.php' => READ_ATTRIBUTES],
    ],
    'remember the table name of each model' => [
        'methods' => ['Database/Eloquent/Model.php' => ['getTable' => ['1a75bb7fa1b2']]],
        'edits' => ['Database/Eloquent/Model.php' => [
            'getTable' => ['Str::snake(Str::pluralStudly(class_basename($this)))', '(self::$oxideTables[static::class] ??= Str::snake(Str::pluralStudly(class_basename($this))))'],
        ]],
        'add' => ['Database/Eloquent/Model.php' => "\n    /** @var array<string, string> */\n    private static array \$oxideTables = [];\n"],
    ],
    'remember which events have wildcard listeners' => [
        'methods' => ['Events/Dispatcher.php' => ['hasWildcardListeners' => ['7b4e19364a5b'], 'getWildcardListeners' => ['cabad7375cfc'], 'setupWildcardListen' => ['087498a93134'], 'forget' => ['446a8bdee013']]],
        'edits' => ['Events/Dispatcher.php' => [
            'hasWildcardListeners' => "\n        return (\$this->wildcardsCache[\$eventName] ?? \$this->getWildcardListeners(\$eventName)) !== [];\n",
        ]],
    ],
    'keep prepared statements (PostgreSQL)' => [
        'methods' => ['Database/Connection.php' => ['select' => ['dfa9fda0fe92'], 'setPdo' => ['9196b10fa07c'], 'setReadPdo' => ['39e58ef2c4e9'], 'run' => ['d9c4311e388f']]],
        'edits' => ['Database/Connection.php' => [
            'select' => <<<'PHP'

        if ($this instanceof PostgresConnection && ! $this->pretending()) {
            return $this->oxideSelect($query, $bindings, $useReadPdo, $fetchUsing);
        }

PHP,
            'setPdo' => "\n        \$this->oxideStatements = [];\n",
            'setReadPdo' => "\n        \$this->oxideStatements = [];\n",
        ]],
        'add' => ['Database/Connection.php' => REUSE_STATEMENTS],
    ],
];

/**
 * The methods of the first class in $code, and '' for the class itself. The fingerprint ignores comments and spaces.
 *
 * @return array<string, array{start: int, end: int, fingerprint: string}> Positions of the text between the braces
 */
function methods(string $code): array
{
    $methods = [];
    $depth = $start = 0;
    $name = null;
    $text = [];
    $tokens = array_values(array_filter(PhpToken::tokenize($code), static fn (PhpToken $t): bool => !$t->isIgnorable()));
    foreach ($tokens as $i => $token) {
        if ($depth === 1 && $name === null) {
            if ($token->is([';', '}'])) {
                $text = [];
            } else {
                $text[] = $token->text;
                if ($token->is(T_FUNCTION)) {
                    $name = $tokens[$i + 1]->is(T_STRING) ? $tokens[$i + 1]->text : $tokens[$i + 2]->text;
                }
            }
        } elseif ($name !== null) {
            $text[] = $token->text;
        }
        if ($token->is(['{', T_CURLY_OPEN, T_DOLLAR_OPEN_CURLY_BRACES])) {
            if (++$depth === 2) {
                $start = $token->pos + 1;
            } elseif ($depth === 1) {
                $text = [];
            }
        } elseif ($token->is('}')) {
            if (--$depth === 1 && $name !== null) {
                $methods[$name] = ['start' => $start, 'end' => $token->pos, 'fingerprint' => substr(hash('sha256', implode(' ', $text)), 0, 12)];
                $name = null;
                $text = [];
            } elseif ($depth === 0) {
                $methods[''] = ['start' => 0, 'end' => $token->pos, 'fingerprint' => ''];
                break;
            }
        } elseif ($depth === 1 && $token->is(';')) { // abstract
            $name = null;
            $text = [];
        }
    }
    return $methods;
}

/**
 * Applies every change that fits.
 *
 * @param  callable(string): ?string  $read  Contents of a file of the framework
 * @return array{files: array<string, string>, applied: list<string>, skipped: array<string, string>}
 */
function compile(callable $read): array
{
    $source = $methods = $edits = $applied = $skipped = [];
    foreach (CHANGES as $title => $change) {
        $new = [];
        foreach ($change['methods'] as $file => $expected) {
            $source[$file] ??= $read($file) ?? '';
            $methods[$file] ??= methods($source[$file]);
            foreach ($expected as $name => $fingerprints) {
                if (!in_array($methods[$file][$name]['fingerprint'] ?? null, $fingerprints, true)) {
                    $skipped[$title] = basename($file, '.php') . "::{$name}() is different in this version of Laravel";
                    continue 3;
                }
            }
        }
        foreach ($change['edits'] as $file => $changes) {
            foreach ($changes as $name => $edit) {
                ['start' => $start, 'end' => $end] = $methods[$file][$name];
                if (is_string($edit)) {
                    $new[] = [$file, $start, 0, $edit];
                    continue;
                }
                $body = substr($source[$file], $start, $end - $start);
                if (substr_count($body, $edit[0]) !== 1) {
                    $skipped[$title] = basename($file, '.php') . "::{$name}() is written differently";
                    continue 3;
                }
                $new[] = [$file, $start + strpos($body, $edit[0]), strlen($edit[0]), $edit[1]];
            }
        }
        foreach ($change['add'] ?? [] as $file => $code) {
            $new[] = [$file, $methods[$file]['']['end'], 0, $code];
        }
        array_push($edits, ...$new);
        $applied[] = $title;
    }

    $files = [];
    usort($edits, static fn (array $a, array $b): int => $b[1] <=> $a[1]); // from the end, so that positions stay right
    foreach ($edits as [$file, $position, $length, $code]) {
        $files[$file] = substr_replace($files[$file] ?? $source[$file], $code, $position, $length);
    }
    return ['files' => $files, 'applied' => $applied, 'skipped' => $skipped];
}

if ($argc > 2 && $argv[1] === '--fingerprints') {
    foreach (CHANGES as $change) {
        foreach ($change['methods'] as $file => $names) {
            $found = methods((string) file_get_contents("{$argv[2]}/Illuminate/{$file}"));
            foreach (array_keys($names) as $name) {
                printf("%-46s %-34s %s\n", $file, $name, $found[$name]['fingerprint'] ?? 'missing');
            }
        }
    }
    exit(0);
}

$app = rtrim($argv[1] ?? (getenv('LARAVEL_APP_DIR') ?: getcwd()), '/');
$framework = 'vendor/laravel/framework/src/Illuminate';
if (!is_dir("{$app}/{$framework}")) {
    fwrite(STDERR, "No Laravel app with installed packages in {$app}\n");
    exit(1);
}

$result = compile(static fn (string $file): ?string => is_file("{$app}/{$framework}/{$file}") ? file_get_contents("{$app}/{$framework}/{$file}") : null);
foreach ($result['applied'] as $title) {
    echo "  done     {$title}\n";
}
foreach ($result['skipped'] as $title => $reason) {
    echo "  skipped  {$title}: {$reason}\n";
}

$target = "{$app}/bootstrap/cache/oxide";
if (is_dir($target)) {
    array_map('unlink', glob("{$target}/*.php") ?: []);
}
if ($result['files'] === []) {
    exit(0);
}
if (!is_dir($target) && !mkdir($target, 0755, true)) {
    exit(1);
}

$classes = $sources = [];
foreach ($result['files'] as $file => $code) {
    $name = strtr(substr($file, 0, -4), '/', '-') . '.php';
    $code = preg_replace('/^<\?php\n/', "<?php\n\n// Generated by OxidePHP from {$framework}/{$file}. Do not edit.\n", $code, 1);
    try {
        PhpToken::tokenize($code, TOKEN_PARSE);
    } catch (ParseError $e) {
        fwrite(STDERR, "The compiled {$file} is not valid PHP: {$e->getMessage()}\n");
        exit(1);
    }
    file_put_contents("{$target}/{$name}", $code);
    $classes['Illuminate\\' . strtr(substr($file, 0, -4), '/', '\\')] = $name;
    $sources["{$framework}/{$file}"] = hash_file('xxh128', "{$app}/{$framework}/{$file}");
}
copy(__DIR__ . '/ModelFacts.php', "{$target}/ModelFacts.php");
$classes['OxidePHP\Laravel\ModelFacts'] = 'ModelFacts.php';

// Last: without this file the workers ignore all others
file_put_contents("{$target}/load.php", "<?php\n\n// Generated by OxidePHP. The workers call this right after Composer's autoloader.\n"
    . 'return static function (Composer\Autoload\ClassLoader $loader): bool {' . "\n"
    . '    $sources = ' . var_export($sources, true) . ";\n    \$classes = " . var_export($classes, true) . ";\n" . <<<'PHP'
    if (getenv('OXIDE_LARAVEL_COMPILED') === '0') {
        return false;
    }
    foreach ($sources as $file => $hash) {
        if (@hash_file('xxh128', dirname(__DIR__, 3) . '/' . $file) !== $hash) {
            error_log("OxidePHP: {$file} changed after Laravel was compiled, so the compiled classes are not used. Run compile.php again.");
            return false;
        }
    }
    foreach ($classes as $class => $file) {
        if (class_exists($class, false) || trait_exists($class, false)) {
            error_log("OxidePHP: {$class} was loaded too early, so the compiled Laravel classes are not used.");
            return false;
        }
    }
    $loader->addClassMap(array_map(static fn (string $file): string => __DIR__ . '/' . $file, $classes));
    return true;
};

PHP);
echo '  ' . count($result['files']) . " classes written to {$target}\n";
