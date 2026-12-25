#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "php_hydration.h"

#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define UPLOAD_ERR_OK_VAL         0
#define UPLOAD_ERR_NO_FILE_VAL    4
#define UPLOAD_ERR_CANT_WRITE_VAL 7
#define ARENA_SHRINK_THRESHOLD    (64 * 1024)

/* Tagged ref: either external borrowed pointer (is_arena=0) or offset into hs->arena (is_arena=1) */
typedef struct {
    int is_arena;
    const char *ptr;
    size_t off;
    size_t len;
} HStrRef;

typedef struct {
    HStrRef k;
    HStrRef v;
} HKvRef;

#define HKV_STACK_CAP 32

typedef struct {
    HKvRef stack[HKV_STACK_CAP];
    HKvRef *items;
    size_t len;
    size_t cap;
} HKvVec;

static inline void kv_init(HKvVec *vec) {
    vec->items = vec->stack;
    vec->len = 0;
    vec->cap = HKV_STACK_CAP;
}

static inline void kv_destroy(HKvVec *vec) {
    if (vec->items && vec->items != vec->stack) {
        free(vec->items);
    }
    vec->items = NULL;
    vec->len = 0;
    vec->cap = 0;
}

static void kv_push(HKvVec *vec, HStrRef k, HStrRef v) {
    if (vec->len == vec->cap) {
        size_t ncap = vec->cap ? vec->cap * 2 : 32;
        HKvRef *n;
        if (vec->items == vec->stack) {
            n = (HKvRef *)malloc(ncap * sizeof(HKvRef));
            if (!n) return;
            memcpy(n, vec->stack, vec->len * sizeof(HKvRef));
        } else {
            n = (HKvRef *)realloc(vec->items, ncap * sizeof(HKvRef));
            if (!n) return;
        }
        vec->items = n;
        vec->cap = ncap;
    }
    vec->items[vec->len].k = k;
    vec->items[vec->len].v = v;
    vec->len++;
}

static inline HStrRef href_borrow(const char *p, size_t n) {
    HStrRef r = {0, p, 0, n};
    return r;
}

static HStrRef href_arena_alloc(OxideHydrationState *hs, size_t len) {
    if (hs->arena_len + len + 1 > hs->arena_cap) {
        size_t ncap = hs->arena_cap ? hs->arena_cap * 2 : 4096;
        while (ncap < hs->arena_len + len + 1) ncap *= 2;
        char *na = (char *)realloc(hs->arena, ncap);
        if (!na) {
            HStrRef empty = {0, "", 0, 0};
            return empty;
        }
        hs->arena = na;
        hs->arena_cap = ncap;
    }
    size_t off = hs->arena_len;
    hs->arena_len += len + 1;
    hs->arena[off + len] = '\0';
    HStrRef r = {1, NULL, off, len};
    return r;
}

static HStrRef href_arena_copy(OxideHydrationState *hs, const char *p, size_t len) {
    HStrRef r = href_arena_alloc(hs, len);
    if (r.is_arena && len > 0) memcpy(hs->arena + r.off, p, len);
    return r;
}

static inline int hex_val(unsigned char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

static inline int ieq_n(const char *a, size_t al, const char *b, size_t bl) {
    if (al != bl) return 0;
    for (size_t i = 0; i < bl; i++) {
        unsigned char ca = (unsigned char)a[i];
        unsigned char cb = (unsigned char)b[i];
        if (ca >= 'A' && ca <= 'Z') ca += 32;
        if (cb >= 'A' && cb <= 'Z') cb += 32;
        if (ca != cb) return 0;
    }
    return 1;
}

static inline int istarts_with(const char *a, size_t al, const char *prefix, size_t pl) {
    if (al < pl) return 0;
    return ieq_n(a, pl, prefix, pl);
}

static HStrRef percent_decode_ref(OxideHydrationState *hs, const char *in, size_t len, int plus_as_space) {
    int needs = 0;
    for (size_t i = 0; i < len; i++) {
        if (in[i] == '%' || (plus_as_space && in[i] == '+')) {
            needs = 1;
            break;
        }
    }
    if (!needs) return href_borrow(in, len);

    HStrRef r = href_arena_alloc(hs, len);
    if (!r.is_arena) return href_borrow(in, len);
    char *dst = hs->arena + r.off;
    size_t out = 0;
    for (size_t i = 0; i < len; i++) {
        if (plus_as_space && in[i] == '+') {
            dst[out++] = ' ';
        } else if (in[i] == '%' && i + 2 < len) {
            int hi = hex_val((unsigned char)in[i + 1]);
            int lo = hex_val((unsigned char)in[i + 2]);
            if (hi >= 0 && lo >= 0) {
                dst[out++] = (char)((hi << 4) | lo);
                i += 2;
                continue;
            }
            dst[out++] = '%';
        } else {
            dst[out++] = in[i];
        }
    }
    dst[out] = '\0';
    r.len = out;
    return r;
}

/* True once a source reached max_vars. Checked before parsing each variable, so a body with millions
 * of tiny pairs costs neither memory nor hash insertions. */
static inline int vars_full(OxideHydrationState *hs, const HKvVec *out) {
    if (hs->max_vars == 0 || out->len < hs->max_vars) return 0;
    hs->vars_truncated = 1;
    return 1;
}

static void parse_urlencoded(OxideHydrationState *hs, const char *s, size_t len, HKvVec *out) {
    size_t pos = 0;
    while (pos < len) {
        size_t amp = pos;
        while (amp < len && s[amp] != '&') amp++;
        size_t pair_len = amp - pos;
        if (pair_len > 0) {
            if (vars_full(hs, out)) return;
            const char *p = s + pos;
            const char *eq = (const char *)memchr(p, '=', pair_len);
            if (eq) {
                size_t kl = (size_t)(eq - p);
                size_t vl = pair_len - kl - 1;
                if (kl > 0) {
                    kv_push(out,
                            percent_decode_ref(hs, p, kl, 1),
                            percent_decode_ref(hs, eq + 1, vl, 1));
                }
            } else {
                kv_push(out, percent_decode_ref(hs, p, pair_len, 1), href_borrow("", 0));
            }
        }
        pos = (amp < len) ? amp + 1 : len;
    }
}

static void parse_cookies(OxideHydrationState *hs, const char *s, size_t len, HKvVec *out) {
    size_t pos = 0;
    while (pos < len) {
        size_t semi = pos;
        while (semi < len && s[semi] != ';') semi++;
        size_t a = pos, b = semi;
        while (a < b && (s[a] == ' ' || s[a] == '\t')) a++;
        while (b > a && (s[b - 1] == ' ' || s[b - 1] == '\t')) b--;
        if (b > a) {
            if (vars_full(hs, out)) return;
            const char *p = s + a;
            size_t pl = b - a;
            const char *eq = (const char *)memchr(p, '=', pl);
            if (eq) {
                size_t kl = (size_t)(eq - p);
                while (kl > 0 && (p[kl - 1] == ' ' || p[kl - 1] == '\t')) kl--;
                const char *vp = eq + 1;
                size_t vl = (size_t)((s + b) - vp);
                while (vl > 0 && (vp[0] == ' ' || vp[0] == '\t')) { vp++; vl--; }
                if (vl >= 2 && vp[0] == '"' && vp[vl - 1] == '"') { vp++; vl -= 2; }
                if (kl > 0) {
                    kv_push(out,
                            percent_decode_ref(hs, p, kl, 1),
                            percent_decode_ref(hs, vp, vl, 1));
                }
            }
        }
        pos = (semi < len) ? semi + 1 : len;
    }
}

static void parse_host_and_port(
    const char *host,
    size_t len,
    int is_https,
    const char **out_name,
    size_t *out_name_len,
    const char **out_port,
    size_t *out_port_len
) {
    const char *def_port = is_https ? "443" : "80";
    size_t def_port_len = is_https ? 3 : 2;
    if (len > 0 && host[0] == '[') {
        const char *rb = (const char *)memchr(host, ']', len);
        if (rb) {
            *out_name = host;
            *out_name_len = (size_t)(rb - host + 1);
            size_t rem = len - *out_name_len;
            if (rem > 1 && rb[1] == ':') {
                *out_port = rb + 2;
                *out_port_len = rem - 1;
            } else {
                *out_port = def_port;
                *out_port_len = def_port_len;
            }
            return;
        }
    }
    const char *colon = NULL;
    for (size_t i = len; i > 0; i--) {
        if (host[i - 1] == ':') { colon = host + i - 1; break; }
    }
    if (colon && colon > host && (size_t)((host + len) - (colon + 1)) > 0) {
        *out_name = host;
        *out_name_len = (size_t)(colon - host);
        *out_port = colon + 1;
        *out_port_len = (size_t)((host + len) - (colon + 1));
    } else {
        *out_name = host;
        *out_name_len = len;
        *out_port = def_port;
        *out_port_len = def_port_len;
    }
}

static int extract_multipart_boundary(const char *ct, size_t ct_len, char *out, size_t out_cap, size_t *out_len) {
    const char *p = ct;
    const char *end = ct + ct_len;
    while (p < end) {
        const char *semi = (const char *)memchr(p, ';', (size_t)(end - p));
        const char *seg_end = semi ? semi : end;
        while (p < seg_end && (*p == ' ' || *p == '\t')) p++;
        size_t sl = (size_t)(seg_end - p);
        if (istarts_with(p, sl, "boundary=", 9)) {
            const char *val = p + 9;
            size_t vl = sl - 9;
            while (vl > 0 && (val[vl - 1] == ' ' || val[vl - 1] == '\t')) vl--;
            if (vl >= 2 && val[0] == '"' && val[vl - 1] == '"') { val++; vl -= 2; }
            if (vl > 0 && vl < out_cap) {
                memcpy(out, val, vl);
                out[vl] = '\0';
                *out_len = vl;
                return 1;
            }
        }
        if (!semi) break;
        p = semi + 1;
    }
    return 0;
}

/* Reads `param` of a Content-Disposition value into the arena. In a quoted value, `;` is an ordinary
 * character and `\"` and `\\` stand for `"` and `\`, as in PHP's own multipart parser. */
static int parse_disp_param(OxideHydrationState *hs, const char *hval, size_t hlen, const char *param, HStrRef *out) {
    size_t plen = strlen(param);
    const char *p = hval;
    const char *end = hval + hlen;
    while (p < end) {
        while (p < end && (*p == ' ' || *p == '\t' || *p == ';')) p++;
        const char *name = p;
        while (p < end && *p != '=' && *p != ';') p++;
        size_t nlen = (size_t)(p - name);
        while (nlen > 0 && (name[nlen - 1] == ' ' || name[nlen - 1] == '\t')) nlen--;
        if (p == end || *p == ';') continue; /* no value, like the leading `form-data` */
        p++;
        while (p < end && (*p == ' ' || *p == '\t')) p++;

        int quoted = p < end && *p == '"';
        if (quoted) p++;
        const char *val = p;
        while (p < end && *p != (quoted ? '"' : ';')) {
            if (quoted && *p == '\\' && p + 1 < end && (p[1] == '"' || p[1] == '\\')) p++;
            p++;
        }
        size_t vlen = (size_t)(p - val);
        while (p < end && *p != ';') p++;
        if (!ieq_n(name, nlen, param, plen)) continue;

        while (!quoted && vlen > 0 && (val[vlen - 1] == ' ' || val[vlen - 1] == '\t')) vlen--;
        HStrRef r = href_arena_alloc(hs, vlen);
        if (!r.is_arena) return 0;
        char *dst = hs->arena + r.off;
        size_t n = 0;
        for (size_t i = 0; i < vlen; i++) {
            if (quoted && val[i] == '\\' && i + 1 < vlen && (val[i + 1] == '"' || val[i + 1] == '\\')) i++;
            dst[n++] = val[i];
        }
        dst[n] = '\0';
        r.len = n;
        *out = r;
        return 1;
    }
    return 0;
}

static int push_staged_file(
    OxideHydrationState *hs,
    const char *field, size_t field_len,
    const char *fname, size_t fname_len,
    const char *mime, size_t mime_len,
    const char *tmp_path, size_t tmp_len,
    size_t size,
    int err
) {
    if (hs->staged_len >= OXIDE_MAX_UPLOADED_FILES) return 0;
    if (hs->staged_len == hs->staged_cap) {
        size_t ncap = hs->staged_cap ? hs->staged_cap * 2 : 8;
        if (ncap > OXIDE_MAX_UPLOADED_FILES) ncap = OXIDE_MAX_UPLOADED_FILES;
        OxideStagedFile *nf = (OxideStagedFile *)realloc(hs->staged_files, ncap * sizeof(OxideStagedFile));
        if (!nf) return 0;
        hs->staged_files = nf;
        hs->staged_cap = ncap;
    }

    int want_tmp = (tmp_path && tmp_len > 0);
    char *field_copy = (char *)malloc(field_len + 1);
    char *fname_copy = (char *)malloc(fname_len + 1);
    char *mime_copy = (char *)malloc(mime_len + 1);
    char *tmp_copy = want_tmp ? (char *)malloc(tmp_len + 1) : NULL;
    if (!field_copy || !fname_copy || !mime_copy || (want_tmp && !tmp_copy)) {
        free(field_copy);
        free(fname_copy);
        free(mime_copy);
        free(tmp_copy);
        return 0;
    }

    if (field_len > 0) memcpy(field_copy, field, field_len);
    field_copy[field_len] = '\0';
    if (fname_len > 0) memcpy(fname_copy, fname, fname_len);
    fname_copy[fname_len] = '\0';
    if (mime_len > 0) memcpy(mime_copy, mime, mime_len);
    mime_copy[mime_len] = '\0';
    if (tmp_copy) {
        memcpy(tmp_copy, tmp_path, tmp_len);
        tmp_copy[tmp_len] = '\0';
    }

    OxideStagedFile *sf = &hs->staged_files[hs->staged_len++];
    sf->field_name = field_copy;
    sf->field_name_len = field_len;
    sf->filename = fname_copy;
    sf->filename_len = fname_len;
    sf->mime_type = mime_copy;
    sf->mime_type_len = mime_len;
    sf->tmp_path = tmp_copy;
    sf->tmp_path_len = tmp_copy ? tmp_len : 0;
    sf->size = size;
    sf->error = err;
    return 1;
}

static void parse_multipart(
    OxideHydrationState *hs,
    const char *body,
    size_t body_len,
    const char *boundary,
    size_t boundary_len,
    HKvVec *post_out
) {
    char delim[260];
    if (boundary_len + 2 >= sizeof(delim)) return;
    delim[0] = '-'; delim[1] = '-';
    memcpy(delim + 2, boundary, boundary_len);
    size_t dlen = boundary_len + 2;

    const char *first = (const char *)memmem(body, body_len, delim, dlen);
    if (!first) return;
    size_t pos = (size_t)(first - body) + dlen;
    size_t parts = 0;

    while (pos < body_len && parts < OXIDE_MAX_MULTIPART_PARTS) {
        if (pos + 2 <= body_len && body[pos] == '-' && body[pos + 1] == '-') break;
        if (pos + 2 <= body_len && body[pos] == '\r' && body[pos + 1] == '\n') pos += 2;
        else if (body[pos] == '\n') pos += 1;
        else break;

        const char *next = (const char *)memmem(body + pos, body_len - pos, delim, dlen);
        if (!next) break;
        size_t part_end = (size_t)(next - body);
        const char *part = body + pos;
        size_t part_len = part_end - pos;
        pos = part_end + dlen;
        parts++;

        if (part_len >= 2 && part[part_len - 2] == '\r' && part[part_len - 1] == '\n') part_len -= 2;
        else if (part_len >= 1 && part[part_len - 1] == '\n') part_len -= 1;

        const char *sep = (const char *)memmem(part, part_len, "\r\n\r\n", 4);
        size_t sep_len = 4;
        if (!sep) {
            sep = (const char *)memmem(part, part_len, "\n\n", 2);
            sep_len = 2;
        }
        if (!sep) continue;

        size_t hdr_len = (size_t)(sep - part);
        const char *data = sep + sep_len;
        size_t data_len = part_len - hdr_len - sep_len;

        HStrRef field = {0, "", 0, 0}; int has_field = 0;
        HStrRef fname = {0, "", 0, 0}; int has_fname = 0;
        char mime_type[256];  size_t mime_len = 0;  int has_mime = 0;

        size_t hp = 0;
        while (hp < hdr_len) {
            size_t le = hp;
            while (le < hdr_len && part[le] != '\n') le++;
            size_t ll = le - hp;
            if (ll > 0 && part[hp + ll - 1] == '\r') ll--;
            const char *colon = (const char *)memchr(part + hp, ':', ll);
            if (colon) {
                size_t nl = (size_t)(colon - (part + hp));
                while (nl > 0 && (part[hp + nl - 1] == ' ' || part[hp + nl - 1] == '\t')) nl--;
                const char *vp = colon + 1;
                size_t vl = (size_t)((part + hp + ll) - vp);
                while (vl > 0 && (vp[0] == ' ' || vp[0] == '\t')) { vp++; vl--; }
                if (ieq_n(part + hp, nl, "content-disposition", 19)) {
                    if (parse_disp_param(hs, vp, vl, "name", &field)) has_field = 1;
                    if (parse_disp_param(hs, vp, vl, "filename", &fname)) has_fname = 1;
                } else if (ieq_n(part + hp, nl, "content-type", 12)) {
                    size_t cpy = vl < sizeof(mime_type) - 1 ? vl : sizeof(mime_type) - 1;
                    memcpy(mime_type, vp, cpy);
                    mime_type[cpy] = '\0';
                    mime_len = cpy;
                    has_mime = 1;
                }
            }
            hp = (le < hdr_len) ? le + 1 : hdr_len;
        }

        if (!has_field) continue;

        if (has_fname) {
            if (hs->staged_len >= OXIDE_MAX_UPLOADED_FILES) continue;
            /* Valid until the next allocation from the arena, which is after this part */
            const char *field_name = hs->arena + field.off;
            const char *filename = hs->arena + fname.off;
            if (fname.len == 0 && data_len == 0) {
                push_staged_file(hs, field_name, field.len, "", 0, "", 0, NULL, 0, 0, UPLOAD_ERR_NO_FILE_VAL);
                continue;
            }
            const char *ct = has_mime ? mime_type : "application/octet-stream";
            size_t ctl = has_mime ? mime_len : 24;
            char tmpl[] = "/tmp/oxide-upload-XXXXXX";
            int fd = mkstemp(tmpl);
            if (fd < 0) {
                push_staged_file(hs, field_name, field.len, filename, fname.len, ct, ctl, NULL, 0, 0, UPLOAD_ERR_CANT_WRITE_VAL);
                continue;
            }
            size_t written = 0;
            int ok = 1;
            while (written < data_len) {
                ssize_t w = write(fd, data + written, data_len - written);
                if (w < 0) {
                    if (errno == EINTR) continue;
                    ok = 0;
                    break;
                }
                if (w == 0) { ok = 0; break; }
                written += (size_t)w;
            }
            close(fd);
            if (!ok) {
                unlink(tmpl);
                push_staged_file(hs, field_name, field.len, filename, fname.len, ct, ctl, NULL, 0, 0, UPLOAD_ERR_CANT_WRITE_VAL);
            } else if (!push_staged_file(hs, field_name, field.len, filename, fname.len, ct, ctl, tmpl, strlen(tmpl), data_len, UPLOAD_ERR_OK_VAL)) {
                unlink(tmpl);
            }
        } else {
            if (vars_full(hs, post_out)) continue; /* later parts may still be files */
            kv_push(post_out, field, href_borrow(data, data_len));
        }
    }
}

static void materialize_kv_vec(
    OxideHydrationState *hs,
    const HKvVec *src,
    RuntimeHeader **dst,
    size_t *dst_len,
    size_t *dst_cap
) {
    if (src->len == 0) {
        *dst_len = 0;
        return;
    }
    if (src->len > *dst_cap) {
        size_t ncap = src->len < 32 ? 32 : src->len;
        RuntimeHeader *n = (RuntimeHeader *)realloc(*dst, ncap * sizeof(RuntimeHeader));
        if (!n) { *dst_len = 0; return; }
        *dst = n;
        *dst_cap = ncap;
    }
    RuntimeHeader *out = *dst;
    for (size_t i = 0; i < src->len; i++) {
        HStrRef k = src->items[i].k;
        HStrRef v = src->items[i].v;
        out[i].name = k.is_arena ? (hs->arena + k.off) : k.ptr;
        out[i].name_len = k.len;
        out[i].value = v.is_arena ? (hs->arena + v.off) : v.ptr;
        out[i].value_len = v.len;
    }
    *dst_len = src->len;
}

void oxide_hydration_init(OxideHydrationState *hs) {
    memset(hs, 0, sizeof(*hs));
}

static void staged_files_clear(OxideStagedFile *files, size_t len) {
    for (size_t i = 0; i < len; i++) {
        OxideStagedFile *sf = &files[i];
        if (sf->tmp_path) {
            unlink(sf->tmp_path);
            free(sf->tmp_path);
        }
        free(sf->field_name);
        free(sf->filename);
        free(sf->mime_type);
    }
}

void oxide_hydration_cleanup_files(OxideHydrationState *hs) {
    staged_files_clear(hs->staged_files, hs->staged_len);
    hs->staged_len = 0;
}

OxideStagedFile *oxide_hydration_detach_files(OxideHydrationState *hs, size_t *out_len) {
    OxideStagedFile *files = hs->staged_files;
    *out_len = hs->staged_len;
    hs->staged_files = NULL;
    hs->staged_len = 0;
    hs->staged_cap = 0;
    return files;
}

void oxide_staged_files_free(OxideStagedFile *files, size_t len) {
    if (!files) return;
    staged_files_clear(files, len);
    free(files);
}

void oxide_hydration_destroy(OxideHydrationState *hs) {
    oxide_hydration_cleanup_files(hs);
    free(hs->arena);
    free(hs->srv_vars);
    free(hs->query_params);
    free(hs->cookies);
    free(hs->post_params);
    free(hs->staged_files);
    free(hs->c_files);
    memset(hs, 0, sizeof(*hs));
}

/* PHP sees `X-Real-IP` and `X_Real_IP` under one name. A proxy that sets or removes the first lets the second
 * through, so a client could replace the value that the application trusts. */
static int imitates_dashed_header(const RuntimeHeader *hdrs, size_t hdr_count, const char *name, size_t len) {
    static const char forwarded[] = "x-forwarded-";
    size_t k = 0;
    while (k < len && k < sizeof(forwarded) - 1 && (name[k] == '_' ? '-' : tolower((unsigned char)name[k])) == forwarded[k]) k++;
    if (k == sizeof(forwarded) - 1) return 1;
    for (size_t i = 0; i < hdr_count; i++) {
        if (hdrs[i].name_len != len || memchr(hdrs[i].name, '_', len)) continue;
        for (k = 0; k < len; k++) {
            int c = name[k] == '_' ? '-' : tolower((unsigned char)name[k]);
            if (c != tolower((unsigned char)hdrs[i].name[k])) break;
        }
        if (k == len) return 1;
    }
    return 0;
}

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
) {
    oxide_hydration_cleanup_files(hs);
    hs->max_vars = max_vars;
    hs->vars_truncated = 0;
    hs->arena_len = 0;
    if (hs->arena_cap > ARENA_SHRINK_THRESHOLD) {
        free(hs->arena);
        hs->arena = NULL;
        hs->arena_cap = 0;
    }

    HKvVec srv_refs; kv_init(&srv_refs);
    HKvVec q_refs;   kv_init(&q_refs);
    HKvVec c_refs;   kv_init(&c_refs);
    HKvVec p_refs;   kv_init(&p_refs);

    const char *host_val = NULL;
    size_t host_len = 0;
    int forwarded_https = 0;
    int is_urlencoded = 0;
    char boundary[256];
    size_t boundary_len = 0;
    int has_multipart = 0;

    for (size_t i = 0; i < hdr_count; i++) {
        const char *n = hdrs[i].name;
        size_t nl = hdrs[i].name_len;
        const char *v = hdrs[i].value;
        size_t vl = hdrs[i].value_len;
        HStrRef vref = href_borrow(v, vl);

        if (memchr(n, '_', nl) && imitates_dashed_header(hdrs, hdr_count, n, nl)) continue;
        if (ieq_n(n, nl, "host", 4)) {
            host_val = v;
            host_len = vl;
            kv_push(&srv_refs, href_borrow("HTTP_HOST", 9), vref);
        } else if (ieq_n(n, nl, "content-type", 12)) {
            kv_push(&srv_refs, href_borrow("CONTENT_TYPE", 12), vref);
            kv_push(&srv_refs, href_borrow("HTTP_CONTENT_TYPE", 17), vref);
            if (istarts_with(v, vl, "application/x-www-form-urlencoded", 33)) {
                is_urlencoded = 1;
            } else if (istarts_with(v, vl, "multipart/form-data", 19)) {
                if (extract_multipart_boundary(v, vl, boundary, sizeof(boundary), &boundary_len)) {
                    has_multipart = 1;
                }
            }
        } else if (ieq_n(n, nl, "content-length", 14)) {
            kv_push(&srv_refs, href_borrow("CONTENT_LENGTH", 14), vref);
            kv_push(&srv_refs, href_borrow("HTTP_CONTENT_LENGTH", 19), vref);
        } else {
            if (ieq_n(n, nl, "cookie", 6)) {
                parse_cookies(hs, v, vl, &c_refs);
            } else if (trust_forwarded && ieq_n(n, nl, "x-forwarded-proto", 17) && ieq_n(v, vl, "https", 5)) {
                forwarded_https = 1;
            }
            HStrRef kref = href_arena_alloc(hs, 5 + nl);
            if (kref.is_arena) {
                char *dst = hs->arena + kref.off;
                memcpy(dst, "HTTP_", 5);
                for (size_t j = 0; j < nl; j++) {
                    unsigned char ch = (unsigned char)n[j];
                    dst[5 + j] = (ch == '-') ? '_' : (char)toupper(ch);
                }
                kv_push(&srv_refs, kref, vref);
            }
        }
    }

    if (query && query_len > 0) {
        parse_urlencoded(hs, query, query_len, &q_refs);
    }
    if (has_multipart && body && body_len > 0) {
        parse_multipart(hs, body, body_len, boundary, boundary_len, &p_refs);
    } else if (is_urlencoded && body && body_len > 0) {
        parse_urlencoded(hs, body, body_len, &p_refs);
    }

    const char *srv_name = "localhost"; size_t srv_name_len = 9;
    const char *srv_port = "8080";      size_t srv_port_len = 4;
    if (host_val && host_len > 0) {
        parse_host_and_port(host_val, host_len, forwarded_https, &srv_name, &srv_name_len, &srv_port, &srv_port_len);
    }

    /* Prepend standard CGI SERVER vars + materialize all refs now that hs->arena is frozen */
    size_t total_srv = srv_refs.len + 12;
    if (total_srv > hs->srv_cap) {
        size_t ncap = total_srv < 64 ? 64 : total_srv;
        RuntimeHeader *n = (RuntimeHeader *)realloc(hs->srv_vars, ncap * sizeof(RuntimeHeader));
        if (n) { hs->srv_vars = n; hs->srv_cap = ncap; }
    }
    size_t si = 0;
    if (hs->srv_vars && hs->srv_cap >= total_srv) {
        #define ADD_S(k, v, vl) do { \
            hs->srv_vars[si].name = (k); \
            hs->srv_vars[si].name_len = sizeof(k) - 1; \
            hs->srv_vars[si].value = (v); \
            hs->srv_vars[si].value_len = (vl); \
            si++; \
        } while (0)
        ADD_S("REQUEST_METHOD", method, method_len);
        ADD_S("REQUEST_URI", uri, uri_len);
        ADD_S("PATH_INFO", path, path_len);
        ADD_S("QUERY_STRING", query, query_len);
        ADD_S("REMOTE_ADDR", remote_addr, remote_addr_len);
        ADD_S("SERVER_PROTOCOL", "HTTP/1.1", 8);
        ADD_S("SERVER_NAME", srv_name, srv_name_len);
        ADD_S("SERVER_PORT", srv_port, srv_port_len);
        ADD_S("SCRIPT_NAME", "/index.php", 10);
        ADD_S("PHP_SELF", "/index.php", 10);
        if (forwarded_https) {
            ADD_S("HTTPS", "on", 2);
        }
        if (!host_val) {
            ADD_S("HTTP_HOST", "localhost", 9);
        }
        #undef ADD_S
        for (size_t i = 0; i < srv_refs.len; i++) {
            HStrRef k = srv_refs.items[i].k;
            HStrRef v = srv_refs.items[i].v;
            hs->srv_vars[si].name = k.is_arena ? (hs->arena + k.off) : k.ptr;
            hs->srv_vars[si].name_len = k.len;
            hs->srv_vars[si].value = v.is_arena ? (hs->arena + v.off) : v.ptr;
            hs->srv_vars[si].value_len = v.len;
            si++;
        }
    }
    hs->srv_len = si;

    materialize_kv_vec(hs, &q_refs, &hs->query_params, &hs->query_len, &hs->query_cap);
    materialize_kv_vec(hs, &c_refs, &hs->cookies, &hs->cookies_len, &hs->cookies_cap);
    materialize_kv_vec(hs, &p_refs, &hs->post_params, &hs->post_len, &hs->post_cap);

    size_t out_files_len = 0;
    if (hs->staged_len > 0) {
        if (hs->staged_len > hs->c_files_cap) {
            RuntimeUploadedFile *nf = (RuntimeUploadedFile *)realloc(hs->c_files, hs->staged_len * sizeof(RuntimeUploadedFile));
            if (nf) { hs->c_files = nf; hs->c_files_cap = hs->staged_len; }
        }
        if (hs->c_files && hs->c_files_cap >= hs->staged_len) {
            for (size_t i = 0; i < hs->staged_len; i++) {
                OxideStagedFile *sf = &hs->staged_files[i];
                hs->c_files[i].field_name = sf->field_name ? sf->field_name : "";
                hs->c_files[i].field_name_len = sf->field_name ? sf->field_name_len : 0;
                hs->c_files[i].filename = sf->filename ? sf->filename : "";
                hs->c_files[i].filename_len = sf->filename ? sf->filename_len : 0;
                hs->c_files[i].mime_type = sf->mime_type ? sf->mime_type : "";
                hs->c_files[i].mime_type_len = sf->mime_type ? sf->mime_type_len : 0;
                hs->c_files[i].tmp_path = sf->tmp_path ? sf->tmp_path : "";
                hs->c_files[i].tmp_path_len = sf->tmp_path ? sf->tmp_path_len : 0;
                hs->c_files[i].size = sf->size;
                hs->c_files[i].error = sf->error;
            }
            out_files_len = hs->staged_len;
        }
    }

    out_req->headers = NULL;
    out_req->headers_len = 0;
    out_req->server_vars = hs->srv_vars;
    out_req->server_vars_len = hs->srv_len;
    out_req->query_params = hs->query_params;
    out_req->query_params_len = hs->query_len;
    out_req->cookies = hs->cookies;
    out_req->cookies_len = hs->cookies_len;
    out_req->post_params = hs->post_params;
    out_req->post_params_len = hs->post_len;
    out_req->uploaded_files = out_files_len > 0 ? hs->c_files : NULL;
    out_req->uploaded_files_len = out_files_len;

    kv_destroy(&srv_refs);
    kv_destroy(&q_refs);
    kv_destroy(&c_refs);
    kv_destroy(&p_refs);
}
