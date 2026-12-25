/* zstd for `oxide build`: compresses stdin to stdout. Usage: compress <level> */
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <zstd.h>

int main(int argc, char **argv) {
    size_t in_size = ZSTD_CStreamInSize(), out_size = ZSTD_CStreamOutSize(), n;
    char *in = malloc(in_size), *out = malloc(out_size);
    ZSTD_CCtx *zstd = ZSTD_createCCtx();
    if (argc != 2 || !in || !out || !zstd) return 1;
    ZSTD_CCtx_setParameter(zstd, ZSTD_c_compressionLevel, atoi(argv[1]));
    ZSTD_CCtx_setParameter(zstd, ZSTD_c_checksumFlag, 1);
    ZSTD_CCtx_setParameter(zstd, ZSTD_c_nbWorkers, (int)sysconf(_SC_NPROCESSORS_ONLN)); /* ignored if zstd has no threads */
    do {
        n = fread(in, 1, in_size, stdin);
        ZSTD_inBuffer input = {in, n, 0};
        ZSTD_EndDirective mode = n < in_size ? ZSTD_e_end : ZSTD_e_continue;
        size_t left;
        do {
            ZSTD_outBuffer output = {out, out_size, 0};
            left = ZSTD_compressStream2(zstd, &output, &input, mode);
            if (ZSTD_isError(left)) {
                fprintf(stderr, "zstd: %s\n", ZSTD_getErrorName(left));
                return 1;
            }
            if (fwrite(out, 1, output.pos, stdout) != output.pos) return 1;
        } while (mode == ZSTD_e_end ? left != 0 : input.pos < input.size);
    } while (n == in_size);
    return ferror(stdin) || fflush(stdout) != 0;
}
