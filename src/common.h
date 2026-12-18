/* common.h - shared by server, worker and client: the team number, TCP helpers
 * and a buffered line reader. One message is one line ending in '\n'; the only
 * binary parts (job output) are preceded by a line that gives their length.
 */
#ifndef COMMON_H
#define COMMON_H

#include <errno.h>
#include <netdb.h>
#include <signal.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#ifndef TEAM
#define TEAM 8                 /* job ids are T<TEAM>-1, T<TEAM>-2, ... */
#endif

#define MAX_LINE   8192         /* longest protocol line we accept */
#define MAX_CMD    3900         /* longest command (it must fit in one journal line) */
#define OUT_LIMIT  65536        /* output kept per job: the first 64 KiB */

/* Write all n bytes, retrying after short writes and EINTR. 0 or -1. */
static inline int write_all(int fd, const void *buf, size_t n)
{
    const char *p = buf;
    while (n > 0) {
        ssize_t w = send(fd, p, n, MSG_NOSIGNAL);
        if (w < 0 && errno == ENOTSOCK)
            w = write(fd, p, n);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        p += w;
        n -= (size_t)w;
    }
    return 0;
}

static inline int write_str(int fd, const char *s)
{
    return write_all(fd, s, strlen(s));
}

/* A buffered reader: one write is not one read, so we keep what arrived
 * after the end of a line for the next call. */
struct reader {
    int fd;
    size_t len;
    char buf[MAX_LINE];
};

static inline void reader_init(struct reader *r, int fd)
{
    r->fd = fd;
    r->len = 0;
}

/* Read one line (without '\n') into line. 1 = a line, 0 = the peer closed,
 * -1 = error or a line longer than MAX_LINE. */
static inline int read_line(struct reader *r, char *line, size_t size)
{
    for (;;) {
        char *nl = memchr(r->buf, '\n', r->len);
        if (nl) {
            size_t n = (size_t)(nl - r->buf);
            if (n >= size)
                return -1;
            memcpy(line, r->buf, n);
            line[n] = '\0';
            if (n > 0 && line[n - 1] == '\r')
                line[n - 1] = '\0';
            r->len -= n + 1;
            memmove(r->buf, nl + 1, r->len);
            return 1;
        }
        if (r->len >= sizeof r->buf)
            return -1;
        ssize_t got = read(r->fd, r->buf + r->len, sizeof r->buf - r->len);
        if (got < 0 && errno == EINTR)
            continue;
        if (got <= 0)
            return got == 0 ? 0 : -1;
        r->len += (size_t)got;
    }
}

/* Read exactly n bytes (taking what is already buffered first). 0 or -1. */
static inline int read_exact(struct reader *r, char *dst, size_t n)
{
    size_t take = r->len < n ? r->len : n;
    memcpy(dst, r->buf, take);
    r->len -= take;
    memmove(r->buf, r->buf + take, r->len);
    dst += take;
    n -= take;
    while (n > 0) {
        ssize_t got = read(r->fd, dst, n);
        if (got < 0 && errno == EINTR)
            continue;
        if (got <= 0)
            return -1;
        dst += got;
        n -= (size_t)got;
    }
    return 0;
}

/* Connect to host:port over TCP. A descriptor (close-on-exec), or -1. */
static inline int tcp_connect(const char *host, const char *port)
{
    struct addrinfo hints, *res, *ai;
    int fd = -1;

    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, port, &hints, &res) != 0)
        return -1;
    for (ai = res; ai; ai = ai->ai_next) {
        fd = socket(ai->ai_family, ai->ai_socktype | SOCK_CLOEXEC, ai->ai_protocol);
        if (fd < 0)
            continue;
        if (connect(fd, ai->ai_addr, ai->ai_addrlen) == 0)
            break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd >= 0) {
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    }
    return fd;
}

/* Listen on TCP port on all interfaces. SO_REUSEADDR lets a new server take
 * the port at once after the old one exits. A descriptor, or -1. */
static inline int tcp_listen(int port)
{
    struct sockaddr_in a;
    int one = 1;
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);

    if (fd < 0)
        return -1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons((unsigned short)port);
    if (bind(fd, (struct sockaddr *)&a, sizeof a) < 0 || listen(fd, 64) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

#endif
