#define _GNU_SOURCE
#include <unistd.h>
#include <errno.h>
#include <sys/socket.h>
#include <string.h>
#include "netutil.h"

int net_read_line(int sock, char *buf, size_t buflen) {
    if (buflen == 0) return -1;

    size_t off = 0;
    char peek_buf[4096];

    while (off < buflen - 1) {

        ssize_t peeked = recv(sock, peek_buf, sizeof(peek_buf), MSG_PEEK);

        if (peeked == 0) {

            if (off > 0) {
                buf[off] = '\0';
                return 1;
            }
            return 0;
        }

        if (peeked < 0) {
            if (errno == EINTR) continue;
            return -1;
        }

        char *newline = memchr(peek_buf, '\n', peeked);
        size_t to_copy;
        int found_newline = 0;

        if (newline) {

            to_copy = (newline - peek_buf) + 1;
            found_newline = 1;
        } else {

            to_copy = peeked;
        }

        if (off + to_copy > buflen - 1) {
            to_copy = buflen - 1 - off;
        }

        ssize_t n = recv(sock, buf + off, to_copy, 0);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            return (n == 0 && off > 0) ? 1 : n;
        }

        off += n;

        if (found_newline) {
            break;
        }
    }

    buf[off] = '\0';

    while (off > 0 && (buf[off-1] == '\n' || buf[off-1] == '\r')) {
        buf[--off] = '\0';
    }

    return 1;
}
