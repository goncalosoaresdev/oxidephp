/* Lets the `php` CLI use libphp.so instead of containing a second copy of the PHP engine (20 MB).
 *
 * The CLI objects expect the thread-safe engine's per-thread cache pointer, which is private to
 * libphp.so. Give the CLI its own copy and set it as soon as TSRM is up. Linked with
 * -Wl,--wrap=php_tsrm_startup (see Dockerfile.runtime). */
#define ZEND_ENABLE_STATIC_TSRMLS_CACHE 1
#include "php.h"
#include "php_main.h"

TSRMLS_CACHE_DEFINE()

bool __real_php_tsrm_startup(void);
bool __wrap_php_tsrm_startup(void) {
    bool ok = __real_php_tsrm_startup();
    TSRMLS_CACHE_UPDATE();
    return ok;
}
