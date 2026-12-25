<?php

declare(strict_types=1);

namespace OxidePHP\Laravel;

use Illuminate\Database\Eloquent\Model;

/**
 * Decides for which models the compiled Eloquent classes may take a shortcut. compile.php copies this file next
 * to them. Every answer is asked once per class and worker, and "no" always means Laravel's own code runs.
 */
final class ModelFacts
{
    /** What `new Model` runs. A model that overrides any of these can do anything in there. */
    private const CONSTRUCTION = [
        '__construct', 'bootIfNotBooted', 'initializeTraits', 'initializeModelAttributes', 'mergeDefaultAttributes', 'syncOriginal',
        'fill', 'setConnection', 'setTable', 'mergeCasts', 'ensureCastsAreStringValues', 'resolveClassAttribute', 'mergeFillable',
        'mergeHidden', 'mergeVisible', 'mergeAppends', 'getAttributes', 'totallyGuarded', 'fillableFromArray',
    ];

    /** What reading a plain attribute runs */
    private const READING = [
        'hasAttribute', 'getAttributeValue', 'getAttributeFromArray', 'transformModelValue', 'mergeAttributeFromCachedCasts',
        'mergeAttributeFromClassCasts', 'mergeAttributeFromAttributeCasts', 'hasGetMutator', 'hasAttributeGetMutator', 'hasAttributeMutator',
        'hasCast', 'getCasts', 'getCastType', 'castAttribute', 'isEncryptedCastable', 'isCustomDateTimeCast', 'isImmutableCustomDateTimeCast',
        'isDecimalCast', 'getDates', 'usesTimestamps', 'getCreatedAtColumn', 'getUpdatedAtColumn', 'getKeyName', 'getKeyType', 'getIncrementing',
    ];

    /** Initializers of Laravel's own traits. compile.php has checked their code. */
    private const INITIALIZERS = [
        'initializeHasAttributes', 'initializeHasTimestamps', 'initializeGuardsAttributes', 'initializeHidesAttributes',
        'initializeHasRelationships', 'initializeSoftDeletes', 'initializeHasUniqueStringIds',
    ];

    /** @var array<string, bool> */
    private static array $standardReads = [];

    /**
     * An untouched object of $class to clone instead of calling `new`, or false if two new objects can differ.
     *
     * @param  list<string>  $initializers
     */
    public static function pristine(string $class, array $initializers): Model|false
    {
        $reflection = new \ReflectionClass($class);
        if (!$reflection->isSubclassOf(Model::class) || $reflection->hasMethod('__clone')
            || $reflection->hasMethod('defaults') // HasDefaultAttributes: values such as now()
            || self::overrides($reflection, self::CONSTRUCTION)) {
            return false;
        }
        foreach (['casts', 'getDeletedAtColumn', ...$initializers] as $name) {
            if (!$reflection->hasMethod($name)) {
                continue;
            }
            $method = $reflection->getMethod($name);
            $laravel = $method->class === Model::class || (in_array($name, ['getDeletedAtColumn', ...self::INITIALIZERS], true)
                && str_starts_with(self::origin($method), 'Illuminate\\'));
            if (!$laravel && !self::isConstant($method)) {
                return false;
            }
        }

        $model = new $class;
        $values = (array) $model;
        $same = $values === (array) new $class;
        array_walk_recursive($values, static function (mixed $value) use (&$same): void {
            $same = $same && !is_object($value); // clones would share it
        });

        return $same ? $model : false;
    }

    public static function readsAreStandard(string $class): bool
    {
        return self::$standardReads[$class] ??= is_subclass_of($class, Model::class)
            && !self::overrides(new \ReflectionClass($class), self::READING);
    }

    /**
     * @param  \ReflectionClass<object>  $class
     * @param  list<string>  $methods
     */
    private static function overrides(\ReflectionClass $class, array $methods): bool
    {
        foreach ($methods as $name) {
            if ($class->hasMethod($name) && $class->getMethod($name)->class !== Model::class) {
                return true;
            }
        }
        return false;
    }

    /** The class or trait that contains the code of a method */
    private static function origin(\ReflectionMethod $method): string
    {
        $file = $method->getFileName();
        $traits = $method->getDeclaringClass()->getTraits();
        while ($trait = array_pop($traits)) {
            if ($trait->hasMethod($method->name)) {
                if ($trait->getFileName() === $file) {
                    return $trait->name;
                }
                array_push($traits, ...array_values($trait->getTraits()));
            }
        }
        return $method->class;
    }

    /**
     * Whether a method only works with constants, so that it does the same for every object: no variables except
     * `$this->property` and no calls except the ones below. Reads the source, as nothing else can tell.
     */
    private static function isConstant(\ReflectionMethod $method): bool
    {
        $lines = is_file((string) $method->getFileName()) ? file($method->getFileName()) : [];
        $code = implode('', array_slice($lines, $method->getStartLine() - 1, $method->getEndLine() - $method->getStartLine() + 1));
        $tokens = array_values(array_filter(\PhpToken::tokenize('<?php ' . $code), static fn (\PhpToken $t): bool => !$t->isIgnorable()));
        $body = array_search('{', array_column($tokens, 'text'), true);
        if ($body === false || $method->getNumberOfParameters() > 0) {
            return false;
        }
        for ($i = $body + 1, $n = count($tokens) - 1; $i < $n; $i++) {
            $token = $tokens[$i];
            $call = $tokens[$i + 1]->is('(') && $token->is([T_STRING, T_NAME_QUALIFIED, T_NAME_FULLY_QUALIFIED]);
            if ($call) {
                $target = $tokens[$i - 1]->is(T_DOUBLE_COLON) ? $tokens[$i - 2] : null;
                $allowed = $target !== null
                    ? ($target->is(T_STRING) && in_array($token->text, ['of', 'using'], true)
                        && preg_match('/^use Illuminate\\\\Database\\\\Eloquent\\\\Casts\\\\' . $target->text . ';/m', implode('', $lines)))
                        || ($target->text === 'parent' && $token->text === $method->name && $method->getDeclaringClass()->getParentClass()->name === Model::class)
                    : $tokens[$i - 1]->is(T_OBJECT_OPERATOR) && in_array($token->text, ['mergeCasts', 'mergeFillable', 'mergeHidden', 'mergeVisible', 'mergeAppends'], true);
                if (!$allowed) {
                    return false;
                }
            } elseif (!($token->is(T_VARIABLE) && $token->text === '$this' && $tokens[$i + 1]->is(T_OBJECT_OPERATOR))
                && !$token->is([
                    T_RETURN, T_STRING, T_NAME_QUALIFIED, T_NAME_FULLY_QUALIFIED, T_CONSTANT_ENCAPSED_STRING, T_LNUMBER, T_DNUMBER, T_CLASS,
                    T_DOUBLE_COLON, T_DOUBLE_ARROW, T_OBJECT_OPERATOR, T_STATIC, T_ARRAY, T_ELLIPSIS, T_COALESCE_EQUAL,
                    '[', ']', '(', ')', ',', ';', '=', '.',
                ])) {
                return false;
            }
        }
        return true;
    }
}
