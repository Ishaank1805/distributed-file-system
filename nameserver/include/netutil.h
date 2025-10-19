#ifndef NETUTIL_H
#define NETUTIL_H
#include <stddef.h>

int net_read_line(int sock, char *buf, size_t buflen);

#endif
