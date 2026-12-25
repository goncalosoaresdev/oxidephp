/* libFuzzer target for the request parser in csrc/php_hydration.c (query, cookies, urlencoded and
 * multipart bodies). It needs no PHP:
 *
 *   clang -g -O1 -fsanitize=fuzzer,address,undefined -Icsrc tools/fuzz_hydration.c csrc/php_hydration.c -o /tmp/fuzz
 *   /tmp/fuzz -max_total_time=60 -close_fd_mask=0
 *
 * Input: 1 flag byte, then query, cookie, content-type and body separated by 0xFF. */
#include "php_hydration.h"
#include <stdlib.h>
#include <string.h>

static void touch(const RuntimeHeader *h, size_t n) {
    volatile size_t sum = 0;
    for (size_t i = 0; i < n; i++) {
        for (size_t k = 0; k < h[i].name_len; k++) sum += (unsigned char)h[i].name[k];
        for (size_t k = 0; k < h[i].value_len; k++) sum += (unsigned char)h[i].value[k];
    }
}

static void touch_files(const RuntimeUploadedFile *f, size_t n) {
    volatile size_t sum = 0;
    for (size_t i = 0; i < n; i++) {
        for (size_t k = 0; k < f[i].field_name_len; k++) sum += (unsigned char)f[i].field_name[k];
        for (size_t k = 0; k < f[i].filename_len; k++) sum += (unsigned char)f[i].filename[k];
        for (size_t k = 0; k < f[i].mime_type_len; k++) sum += (unsigned char)f[i].mime_type[k];
        for (size_t k = 0; k < f[i].tmp_path_len; k++) sum += (unsigned char)f[i].tmp_path[k];
    }
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    static OxideHydrationState hs;
    static int inited;
    if (!inited) { oxide_hydration_init(&hs); inited = 1; }
    if (size < 1) return 0;
    int flags = data[0];
    /* Exact-size heap copies, so that any over-read is visible to ASan */
    char *part[4];
    size_t len[4];
    const uint8_t *p = data + 1, *end = data + size;
    for (int i = 0; i < 4; i++) {
        const uint8_t *sep = i < 3 ? memchr(p, 0xFF, (size_t)(end - p)) : NULL;
        const uint8_t *stop = sep ? sep : end;
        len[i] = (size_t)(stop - p);
        part[i] = malloc(len[i] ? len[i] : 1);
        memcpy(part[i], p, len[i]);
        p = sep ? sep + 1 : end;
    }
    RuntimeHeader h[4] = {
        { .name = "host", .name_len = 4, .value = "example.test:8080", .value_len = 17 },
        { .name = "cookie", .name_len = 6, .value = part[1], .value_len = len[1] },
        { .name = "content-type", .name_len = 12, .value = part[2], .value_len = len[2] },
        { .name = "x-forwarded-proto", .name_len = 17, .value = "https", .value_len = 5 },
    };
    RuntimeCRequest req;
    memset(&req, 0, sizeof(req));
    oxide_hydrate_laravel_request(&hs, h, 4, "POST", 4, "/a", 2, "/a", 2, part[0], len[0], part[3], len[3],
                                  "127.0.0.1", 9, flags & 1, (flags & 2) ? 8 : 0, &req);
    touch(req.server_vars, req.server_vars_len);
    touch(req.query_params, req.query_params_len);
    touch(req.cookies, req.cookies_len);
    touch(req.post_params, req.post_params_len);
    touch_files(req.uploaded_files, req.uploaded_files_len);
    if (flags & 4) {
        size_t n = 0;
        OxideStagedFile *f = oxide_hydration_detach_files(&hs, &n);
        oxide_staged_files_free(f, n);
    }
    oxide_hydration_cleanup_files(&hs);
    for (int i = 0; i < 4; i++) free(part[i]);
    return 0;
}
