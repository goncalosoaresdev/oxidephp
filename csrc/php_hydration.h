#ifndef OXIDE_PHP_HYDRATION_H
#define OXIDE_PHP_HYDRATION_H

#include "sapi_bridge.h"
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define OXIDE_MAX_MULTIPART_PARTS 1000
#define OXIDE_MAX_UPLOADED_FILES  64

typedef struct {
    char *field_name;
    size_t field_name_len;
    char *filename;
    size_t filename_len;
    char *mime_type;
    size_t mime_type_len;
    char *tmp_path;
    size_t tmp_path_len;
    size_t size;
    int error;
} OxideStagedFile;

typedef struct {
    char *arena;
    size_t arena_len;
    size_t arena_cap;

    /* Deferred pointer pairs stored as offsets into arena (when bit 63 set) or raw pointers */
    RuntimeHeader *srv_vars;
    size_t srv_len;
    size_t srv_cap;

    RuntimeHeader *query_params;
    size_t query_len;
    size_t query_cap;

    RuntimeHeader *cookies;
    size_t cookies_len;
    size_t cookies_cap;

    RuntimeHeader *post_params;
    size_t post_len;
    size_t post_cap;

    OxideStagedFile *staged_files;
    size_t staged_len;
    size_t staged_cap;

    RuntimeUploadedFile *c_files;
    size_t c_files_cap;

    size_t max_vars;    /* per-source limit, like PHP's max_input_vars */
    int vars_truncated; /* last request exceeded it */
} OxideHydrationState;

void oxide_hydration_init(OxideHydrationState *hs);
void oxide_hydration_cleanup_files(OxideHydrationState *hs);
/* Take over the staged uploads of the request just hydrated (used when several requests are in
 * flight on one worker). Free with oxide_staged_files_free(), which also unlinks the temp files. */
OxideStagedFile *oxide_hydration_detach_files(OxideHydrationState *hs, size_t *out_len);
void oxide_staged_files_free(OxideStagedFile *files, size_t len);
void oxide_hydration_destroy(OxideHydrationState *hs);

/* Populate out_req->server_vars, query_params, cookies, post_params, uploaded_files
 * `trust_forwarded`: honour X-Forwarded-Proto (only when the peer is a trusted proxy).
 * `max_vars`: maximum query, cookie and body variables, each (0 = unlimited). */
void oxide_hydrate_laravel_request(
    OxideHydrationState *hs,
    const RuntimeHeader *hdrs,
    size_t hdr_count,
    const char *method,
    size_t method_len,
    const char *uri,
    size_t uri_len,
    const char *path,
    size_t path_len,
    const char *query,
    size_t query_len,
    const char *body,
    size_t body_len,
    const char *remote_addr,
    size_t remote_addr_len,
    int trust_forwarded,
    size_t max_vars,
    RuntimeCRequest *out_req
);

#ifdef __cplusplus
}
#endif

#endif /* OXIDE_PHP_HYDRATION_H */
