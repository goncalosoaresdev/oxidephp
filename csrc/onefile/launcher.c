/* The start of every file that `oxide build` makes. The rest of the file is a zstd archive with PHP, OxidePHP, the
 * libraries they need and the app.
 *
 * The first start unpacks the archive into .oxide/<id> next to the file, later starts use what is there. Then this
 * program replaces itself with OxidePHP or PHP. Both run with the C library from the archive, so the system needs
 * nothing but Linux.
 *
 * A copy of this program without an archive is .oxide/<id>/bin/php, the PHP that the app sees as PHP_BINARY. */
#define _GNU_SOURCE
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <libgen.h>
#include <limits.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <zstd.h>

/* The last 32 bytes of the file, written by php/oxide.php: MAGIC, start of the archive (little endian), id (hex) */
#define MAGIC "OXIDEONE"
#define ID_LEN 16
struct trailer { char magic[8]; uint64_t offset; char id[ID_LEN]; };

static const char *g_name = "oxide";
static char *g_unfinished; /* directory that is being unpacked */

static int remove_entry(const char *path, const struct stat *st, int type, struct FTW *ftw) {
    (void)st, (void)type, (void)ftw;
    return remove(path) < 0 && errno != ENOENT ? -1 : 0;
}

/* Without following links, because storage and .env are links to the user's data */
static void remove_tree(const char *path) { nftw(path, remove_entry, 32, FTW_DEPTH | FTW_PHYS | FTW_MOUNT); }

__attribute__((noreturn, format(printf, 1, 2))) static void fail(const char *format, ...) {
    va_list args;
    fprintf(stderr, "%s: ", g_name);
    va_start(args, format);
    vfprintf(stderr, format, args);
    va_end(args);
    fputc('\n', stderr);
    if (g_unfinished) remove_tree(g_unfinished);
    exit(1);
}

__attribute__((format(printf, 1, 2))) static char *text(const char *format, ...) {
    char *out;
    va_list args;
    va_start(args, format);
    if (vasprintf(&out, format, args) < 0) fail("out of memory");
    va_end(args);
    return out;
}

/* ---- Unpacking ---- */

static struct {
    int fd;
    uint64_t left; /* compressed bytes that were not read yet */
    ZSTD_DStream *zstd;
    ZSTD_inBuffer in;
    char *in_buffer, *buffer;
    size_t in_size, size, at, used;
    int more; /* zstd still has output */
} archive;

/* Up to `want` unpacked bytes, 0 only at the end */
static size_t archive_some(const char **data, size_t want) {
    while (archive.at == archive.used) {
        if (archive.in.pos == archive.in.size && !archive.more) {
            ssize_t n = read(archive.fd, archive.in_buffer, archive.left < archive.in_size ? archive.left : archive.in_size);
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) fail("cannot read this file: %m");
            if (n == 0) return 0;
            archive.left -= (uint64_t)n;
            archive.in = (ZSTD_inBuffer){archive.in_buffer, (size_t)n, 0};
        }
        ZSTD_outBuffer out = {archive.buffer, archive.size, 0};
        size_t rc = ZSTD_decompressStream(archive.zstd, &out, &archive.in);
        if (ZSTD_isError(rc)) fail("this file is damaged (%s), copy it again", ZSTD_getErrorName(rc));
        archive.at = 0;
        archive.used = out.pos;
        archive.more = out.pos == out.size;
    }
    size_t n = archive.used - archive.at;
    if (n > want) n = want;
    *data = archive.buffer + archive.at;
    archive.at += n;
    return n;
}

static void archive_read(void *to, size_t n) {
    const char *data;
    for (size_t got; n > 0; n -= got, to = (char *)to + got) {
        if ((got = archive_some(&data, n)) == 0) fail("this file is damaged, copy it again");
        memcpy(to, data, got);
    }
}

/* Entries: type (d, f or l), executable (0 or 1), length of the path (2 bytes), size (8), time (8), path, contents.
 * Type 0 ends the archive. */
static void unpack(int dir) {
    struct __attribute__((packed)) { char type; uint8_t executable; uint16_t path_len; uint64_t size, time; } entry;
    char path[UINT16_MAX + 1], target[PATH_MAX];
    archive.in_size = ZSTD_DStreamInSize();
    archive.size = ZSTD_DStreamOutSize();
    archive.in_buffer = malloc(archive.in_size);
    archive.buffer = malloc(archive.size);
    archive.zstd = ZSTD_createDStream();
    if (!archive.in_buffer || !archive.buffer || !archive.zstd) fail("out of memory");

    for (;;) {
        archive_read(&entry, sizeof entry);
        if (entry.type == 0) break;
        archive_read(path, entry.path_len);
        path[entry.path_len] = 0;
        if (entry.type == 'd') {
            if (mkdirat(dir, path, 0755) < 0) fail("cannot create %s: %m", path);
        } else if (entry.type == 'l') {
            if (entry.size >= sizeof target) fail("this file is damaged, copy it again");
            archive_read(target, entry.size);
            target[entry.size] = 0;
            if (symlinkat(target, dir, path) < 0) fail("cannot create %s: %m", path);
        } else {
            int fd = openat(dir, path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, entry.executable ? 0755 : 0644);
            if (fd < 0) fail("cannot create %s: %m", path);
            for (uint64_t left = entry.size; left > 0;) {
                const char *data;
                size_t n = archive_some(&data, left < SIZE_MAX ? (size_t)left : SIZE_MAX);
                if (n == 0) fail("this file is damaged, copy it again");
                for (size_t done = 0; done < n;) {
                    ssize_t w = write(fd, data + done, n - done);
                    if (w < 0 && errno != EINTR) fail("cannot write %s: %m", path);
                    if (w > 0) done += (size_t)w;
                }
                left -= n;
            }
            struct timespec times[2] = {{.tv_sec = (time_t)entry.time}, {.tv_sec = (time_t)entry.time}};
            futimens(fd, times);
            close(fd);
        }
    }
    const char *data; /* reads the checksum at the end */
    if (archive_some(&data, 1) != 0) fail("this file is damaged, copy it again");
    ZSTD_freeDStream(archive.zstd);
    free(archive.in_buffer);
    free(archive.buffer);
}

/* Removes other versions that no process uses. Every process holds a lock on the directory of its version. */
static void remove_unused(const char *versions, const char *id) {
    DIR *d = opendir(versions);
    if (!d) return;
    for (struct dirent *e; (e = readdir(d));) {
        struct stat st;
        if (e->d_name[0] == '.' || strcmp(e->d_name, id) == 0) continue;
        int fd = openat(dirfd(d), e->d_name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
        if (fd < 0) continue;
        int temporary = strncmp(e->d_name, "tmp-", 4) == 0;
        if (flock(fd, LOCK_EX | LOCK_NB) == 0 && fstat(fd, &st) == 0
            && (!temporary || st.st_mtime < time(NULL) - 3600)) { /* a new one may not be locked yet */
            char *path = text("%s/%s", versions, e->d_name), *old = text("%s/tmp-old-%s", versions, e->d_name);
            if (temporary) remove_tree(path);
            else if (rename(path, old) == 0) remove_tree(old); /* never leaves half a version under its real name */
            free(path);
            free(old);
        }
        close(fd);
    }
    closedir(d);
}

/* .oxide/<id> in `home`, unpacked if it was not there. Leaves a file descriptor open that holds its lock. */
static char *prepare(int self, const struct trailer *trailer, uint64_t size, const char *home) {
    char *versions = text("%s/.oxide", home), id[ID_LEN + 1] = {0};
    struct stat st, now;
    memcpy(id, trailer->id, ID_LEN);
    if (mkdir(versions, 0700) < 0 && errno != EEXIST)
        fail("cannot create %s: %m. Put this file in a directory that you can write to, or set OXIDE_HOME to one", versions);
    if (lstat(versions, &st) < 0) fail("cannot open %s: %m", versions);
    /* This runs the code in there, so nobody else may be able to change it */
    if (!S_ISDIR(st.st_mode) || (st.st_uid != geteuid() && st.st_uid != 0) || (st.st_mode & 022))
        fail("%s belongs to another user, or others can write to it. Run this as its owner, or set OXIDE_HOME to another directory", versions);

    char *dir = text("%s/%s", versions, id);
    for (;;) {
        int fd = open(dir, O_RDONLY | O_DIRECTORY);
        if (fd >= 0) {
            flock(fd, LOCK_SH);
            if (stat(dir, &now) == 0 && fstat(fd, &st) == 0 && st.st_ino == now.st_ino) return dir;
            close(fd); /* another process was just removing it */
            continue;
        }
        if (errno != ENOENT) fail("cannot open %s: %m", dir);

        char *tmp = text("%s/tmp-XXXXXX", versions);
        if (!mkdtemp(tmp) || (fd = open(tmp, O_RDONLY | O_DIRECTORY | O_CLOEXEC)) < 0) fail("cannot create %s: %m", tmp);
        flock(fd, LOCK_EX | LOCK_NB);
        g_unfinished = tmp;
        archive.fd = self;
        archive.left = size - sizeof *trailer - trailer->offset;
        if (lseek(self, (off_t)trailer->offset, SEEK_SET) < 0) fail("cannot read this file: %m");
        unpack(fd);
        syncfs(fd); /* a crash must not leave empty files under the final name */
        if (rename(tmp, dir) < 0) {
            if (errno != EEXIST && errno != ENOTEMPTY) fail("cannot create %s: %m", dir);
            remove_tree(tmp); /* another process was faster */
        }
        g_unfinished = NULL;
        close(fd);
        free(tmp);
        remove_unused(versions, id);
    }
}

/* ---- Starting ---- */

/* Sets a variable, unless the user did. A value from another version can come from a parent process. */
static void set_default(const char *name, const char *value) {
    const char *current = getenv(name);
    if (!current || !*current || strstr(current, "/.oxide/")) setenv(name, value, 1);
}

static void read_defaults(const char *dir) { /* `oxide build --env` */
    char *line = NULL;
    size_t capacity = 0;
    FILE *f = fopen(text("%s/env", dir), "re");
    if (!f) return;
    for (ssize_t n; (n = getdelim(&line, &capacity, 0, f)) > 0;) {
        char *value = strchr(line, '=');
        if (!value) continue;
        *value++ = 0;
        setenv(line, value, 0);
    }
    free(line);
    fclose(f);
}

static void set_environment(const char *dir) {
    static const char *const certificates[] = {
        "/etc/ssl/certs/ca-certificates.crt", "/etc/pki/tls/certs/ca-bundle.crt", "/etc/ssl/ca-bundle.pem", "/etc/ssl/cert.pem",
    };
    char *ini = text("%s/etc/conf.d", dir), *certificate = text("%s/etc/cacert.pem", dir);
    const char *more = getenv("PHP_INI_SCAN_DIR");
    if (more && strstr(more, "/.oxide/")) more = strchr(more, ':') ? strchr(more, ':') + 1 : NULL;
    setenv("PHP_INI_SCAN_DIR", more && *more ? text("%s:%s", ini, more) : ini, 1);
    set_default("PHPRC", text("%s/etc", dir));
    setenv("OXIDE_FILES", dir, 1); /* conf.d/00-oxide-files.ini uses it */
    setenv("PHP_BINARY", text("%s/bin/php", dir), 1);
    setenv("LARAVEL_APP_DIR", text("%s/app", dir), 1);
    set_default("VIEW_COMPILED_PATH", text("%s/views", dir)); /* the name of a compiled view depends on its path */
    set_default("GCONV_PATH", text("%s/lib/gconv", dir));
    set_default("OPENSSL_CONF", text("%s/etc/openssl.cnf", dir));
    for (size_t i = 0; i < sizeof certificates / sizeof *certificates; i++) {
        if (access(certificates[i], R_OK) == 0) {
            certificate = (char *)certificates[i];
            break;
        }
    }
    set_default("SSL_CERT_FILE", certificate);
    if (access("/tmp", W_OK) < 0 && mkdir("/tmp", 01777) == 0) chmod("/tmp", 01777); /* for uploads */
}

/* Runs `program` with the loader and the C library from the archive. The loader has two names, so that `ps` shows them. */
__attribute__((noreturn)) static void run(const char *dir, const char *program, char *const first[], int n, char **args) {
    char *loader = text("%s/run/%s", dir, program), **argv = calloc((size_t)n + 16, sizeof *argv);
    int i = 0;
    if (!argv) fail("out of memory");
    argv[i++] = (char *)program;
    argv[i++] = "--inhibit-cache";
    argv[i++] = "--library-path";
    argv[i++] = text("%s/lib", dir);
    argv[i++] = "--argv0";
    argv[i++] = text("%s/bin/%s", dir, program);
    argv[i++] = text("%s/libexec/%s", dir, program);
    while (*first) argv[i++] = *first++;
    while (n-- > 0) argv[i++] = *args++;
    execv(loader, argv);
    fail("cannot start %s: %m%s", loader, errno == EACCES ? ". Is the disk mounted with noexec?" : "");
}

__attribute__((noreturn)) static void serve(const char *dir, const char *home, int n, char **args) {
    int laravel = access("artisan", F_OK) == 0, i = 0;
    const char *script = getenv("OXIDE_SCRIPT");
    char *first[5] = {0};
    if (!script || !*script) script = laravel ? "laravel-worker.php" : "worker.php";
    const char *name = strncmp(script, "/app/", 5) == 0 ? script + 5 : script; /* as in the Docker image */
    char *bundled = text("%s/workers/%s", dir, name);
    first[i++] = "--script";
    first[i++] = access(bundled, F_OK) == 0 ? bundled : (char *)script;
    if (!getenv("OXIDE_PUBLIC_DIR") && access("public", F_OK) == 0) {
        first[i++] = "--public-dir";
        first[i++] = text("%s/app/public", dir);
    }
    if (laravel && !getenv("APP_KEY") && access(".env", F_OK) < 0)
        fprintf(stderr, "%s: there is no .env file in %s, and APP_KEY is not set\n", g_name, home);
    run(dir, "oxidephp", first, n, args);
}

int main(int argc, char **argv) {
    static char *const nothing[] = {NULL};
    static char *const artisan[] = {"artisan", NULL};
    struct trailer trailer;
    struct stat st;
    if (argc < 1) return 1;
    g_name = strrchr(argv[0], '/') ? strrchr(argv[0], '/') + 1 : argv[0];

    char self_path[PATH_MAX], home[PATH_MAX];
    int self = open("/proc/self/exe", O_RDONLY | O_CLOEXEC);
    ssize_t len = readlink("/proc/self/exe", self_path, sizeof self_path - 1);
    if (self < 0 || len < 0 || fstat(self, &st) < 0) fail("cannot read this file: %m. Is /proc mounted?");
    self_path[len] = 0;

    if (st.st_size < (off_t)sizeof trailer || pread(self, &trailer, sizeof trailer, st.st_size - (off_t)sizeof trailer) != sizeof trailer
        || memcmp(trailer.magic, MAGIC, sizeof trailer.magic) != 0) {
        char *bin = strrchr(self_path, '/');
        if (!strstr(self_path, "/.oxide/") || bin - self_path < 4 || strcmp(bin -= 4, "/bin/php") != 0) fail("this file is incomplete, copy it again");
        *bin = 0;
        set_environment(self_path);
        run(self_path, "php", nothing, argc - 1, argv + 1);
    }

    /* Not the current directory: cron and systemd start programs somewhere else, and would get other data */
    const char *wanted = getenv("OXIDE_HOME");
    if (!wanted || !*wanted) wanted = dirname(text("%s", self_path));
    if (!realpath(wanted, home)) fail("cannot open %s: %m", wanted);
    if (argc > 1 && argv[1][0] != '-' && strcmp(argv[1], "artisan") != 0 && strcmp(argv[1], "php") != 0)
        fail("unknown command \"%s\". Use \"artisan ...\", \"php ...\" or the options of OxidePHP (--help)", argv[1]);

    char *dir = prepare(self, &trailer, (uint64_t)st.st_size, home);
    read_defaults(dir);
    set_environment(dir);
    if (chdir(text("%s/app", dir)) < 0) fail("cannot open %s/app: %m", dir);
    if (access("artisan", F_OK) == 0) { /* app/storage is a link to it */
        static const char *const directories[] = {"", "/app", "/app/public", "/app/private", "/framework", "/framework/cache",
                                                   "/framework/cache/data", "/framework/sessions", "/framework/views", "/logs"};
        for (size_t i = 0; i < sizeof directories / sizeof *directories; i++) {
            if (mkdir(text("%s/storage%s", home, directories[i]), 0755) < 0 && errno != EEXIST)
                fail("cannot create %s/storage%s: %m", home, directories[i]);
        }
    }
    if (argc > 1 && strcmp(argv[1], "artisan") == 0) run(dir, "php", artisan, argc - 2, argv + 2);
    if (argc > 1 && strcmp(argv[1], "php") == 0) run(dir, "php", nothing, argc - 2, argv + 2);
    serve(dir, home, argc - 1, argv + 1);
}
