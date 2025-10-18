#include <time.h>
#include <stdio.h>
#include "timeutil.h"

void format_time(time_t t, char *buf, size_t len) {
    struct tm tm;
    localtime_r(&t, &tm);
    strftime(buf, len, "%Y-%m-%d %H:%M", &tm);
}
