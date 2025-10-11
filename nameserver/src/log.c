#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <stdarg.h>
#include <time.h>
#include <pthread.h>
#include "nm.h"

pthread_mutex_t g_log_lock = PTHREAD_MUTEX_INITIALIZER;
FILE *g_logfile = NULL;

void nm_log_init(const char *path) {
    pthread_mutex_lock(&g_log_lock);
    if (g_logfile) {
        fclose(g_logfile);
    }
    g_logfile = fopen(path, "a");
    if (!g_logfile) {
        perror("fopen logfile");
    }
    pthread_mutex_unlock(&g_log_lock);
}

void nm_log_close(void) {
    pthread_mutex_lock(&g_log_lock);
    if (g_logfile) {
        fclose(g_logfile);
        g_logfile = NULL;
    }
    pthread_mutex_unlock(&g_log_lock);
}

void nm_log(const char *fmt, ...) {
    pthread_mutex_lock(&g_log_lock);

    va_list ap, ap_copy;
    va_start(ap, fmt);
    va_copy(ap_copy, ap);

    time_t t = time(NULL);
    struct tm tm;
    localtime_r(&t, &tm);
    char ts[64];
    strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", &tm);

    fprintf(stdout, "[%s] ", ts);
    vfprintf(stdout, fmt, ap);
    fputc('\n', stdout);
    fflush(stdout);

    if (g_logfile) {
        fprintf(g_logfile, "[%s] ", ts);
        vfprintf(g_logfile, fmt, ap_copy);
        fputc('\n', g_logfile);
        fflush(g_logfile);
    }

    va_end(ap_copy);
    va_end(ap);

    pthread_mutex_unlock(&g_log_lock);
}
