#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static const char *REQS[] = {
    "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n",
    "GET /api/json HTTP/1.1\r\nHost: localhost\r\n\r\n",
    "GET /api/compute HTTP/1.1\r\nHost: localhost\r\n\r\n",
    "GET /api/cached/json HTTP/1.1\r\nHost: localhost\r\n\r\n",
    "GET /api/large HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n",
    "GET /api/large HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: zstd\r\n\r\n",
    "GET /api/stream HTTP/1.1\r\nHost: localhost\r\n\r\n",
};

static int connect_local(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    struct sockaddr_in sa;
    memset(&sa, 0, sizeof(sa));
    sa.sin_family = AF_INET;
    sa.sin_port = htons(18088);
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (connect(fd, (struct sockaddr *)&sa, sizeof(sa)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

static void drain_response(int fd, char *buf, size_t cap) {
    size_t got = 0;
    long content_len = -1;
    size_t body_off = 0;
    while (got < cap) {
        ssize_t n = recv(fd, buf + got, cap - got, 0);
        if (n <= 0) break;
        got += (size_t)n;
        if (content_len < 0) {
            for (size_t i = 0; i + 3 < got; i++) {
                if (buf[i] == '\r' && buf[i+1] == '\n' && buf[i+2] == '\r' && buf[i+3] == '\n') {
                    body_off = i + 4;
                    buf[i] = '\0';
                    const char *cl = strstr(buf, "Content-Length:");
                    if (!cl) cl = strstr(buf, "content-length:");
                    content_len = cl ? atol(cl + 15) : 0;
                    break;
                }
            }
        }
        if (content_len >= 0 && got >= body_off + (size_t)content_len) break;
    }
}

static void *worker(void *arg) {
    int tid = (int)(long)arg;
    int route = tid % 7;
    int iters = (route == 2) ? 600 : 1500;
    char *buf = malloc(65536);
    int fd = connect_local();
    if (fd < 0 || !buf) { free(buf); return NULL; }
    const char *req = REQS[route];
    size_t rlen = strlen(req);
    for (int i = 0; i < iters; i++) {
        if (send(fd, req, rlen, 0) != (ssize_t)rlen) {
            close(fd);
            fd = connect_local();
            if (fd < 0) break;
            continue;
        }
        drain_response(fd, buf, 65536);
    }
    if (fd >= 0) close(fd);
    free(buf);
    return NULL;
}

int main(void) {
    pthread_t ts[14];
    for (long i = 0; i < 14; i++) pthread_create(&ts[i], NULL, worker, (void *)i);
    for (int i = 0; i < 14; i++) pthread_join(ts[i], NULL);
    return 0;
}
