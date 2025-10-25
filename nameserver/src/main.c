#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <stdarg.h>
#include <string.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <time.h>
#include <signal.h>
#include "nm.h"
#include "filemeta.h"
#include "netutil.h"

#define PORT_NUMBER 8081
#define BACKLOG_SIZE 128

volatile int g_shutdown = 0;

static int g_listen_sock = -1;

static void shutdown_handler(int signum) {
    (void)signum;
    g_shutdown = 1;
    nm_log("Shutdown signal received, flushing metadata...");

    filemeta_force_flush();
    nm_log("Metadata flushed to disk");

    if (g_listen_sock >= 0) {
        shutdown(g_listen_sock, SHUT_RDWR);
        close(g_listen_sock);
        g_listen_sock = -1;
    }
}

static void* heartbeat_monitor_thread(void* arg) {
    (void)arg;

    nm_log("Heartbeat monitor thread started");

    while (!g_shutdown) {
        sleep(30);

        if (g_shutdown) break;

        time_t now = time(NULL);
        pthread_mutex_lock(&g_lock);

        for (int i = 0; i < g_server_count; i++) {
            if (g_servers[i].alive) {

                if (now - g_servers[i].last_heartbeat > 60) {
                    g_servers[i].alive = 0;
                    nm_log("FAILOVER: SS %d marked as dead (no heartbeat for %ld seconds)", 
                           g_servers[i].id, (long)(now - g_servers[i].last_heartbeat));
                }
            }
        }

        pthread_mutex_unlock(&g_lock);
    }

    nm_log("Heartbeat monitor thread exiting");
    return NULL;
}

int main() {

    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, shutdown_handler);
    signal(SIGTERM, shutdown_handler);

    nm_log_init(NM_LOG_FILE);

    filemeta_init();
    filemeta_load_all(NM_METADATA_FILE);
    nm_log("Loaded file metadata from %s", NM_METADATA_FILE);

    access_request_init();
    access_request_load_all("access_requests.db");
    nm_log("Loaded access requests from access_requests.db");

    filemeta_batch_init(NM_METADATA_FILE, 5);

    pthread_t heartbeat_tid;
    if (pthread_create(&heartbeat_tid, NULL, heartbeat_monitor_thread, NULL) == 0) {
        pthread_detach(heartbeat_tid);
        nm_log("Heartbeat monitor thread started");
    } else {
        nm_log("WARNING: Failed to start heartbeat monitor thread");
    }

    int sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0) {
        perror("socket");
        exit(1);
    }
    g_listen_sock = sockfd;

    int opt = 1;
    setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(PORT_NUMBER);
    server_addr.sin_addr.s_addr = INADDR_ANY;

    if (bind(sockfd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("bind");
        nm_log_close();
        exit(1);
    }
    if (listen(sockfd, BACKLOG_SIZE) < 0) {
        perror("listen");
        nm_log_close();
        exit(1);
    }
    nm_log("Name Server listening on 0.0.0.0:%d", PORT_NUMBER);

    while (!g_shutdown) {
        struct sockaddr_in addr;
        socklen_t alen = sizeof(addr);
        int cs = accept(sockfd, (struct sockaddr *)&addr, &alen);
        if (cs < 0) {
            if (errno == EINTR || errno == EBADF || errno == EINVAL) {

                if (g_shutdown) break;
                continue;
            }
            perror("accept");
            continue;
        }

        if (g_shutdown) {
            close(cs);
            break;
        }

        char conn_ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &addr.sin_addr, conn_ip, sizeof(conn_ip));
        int conn_port = ntohs(addr.sin_port);
        nm_log("Connection received from %s:%d", conn_ip, conn_port);

        char line[1024];
        int r = net_read_line(cs, line, sizeof(line));
        if (r <= 0) {
            nm_log("Failed to read handshake from %s:%d", conn_ip, conn_port);
            close(cs);
            continue;
        }

        ConnInit *ci = (ConnInit*)malloc(sizeof(ConnInit));
        if (!ci) {
            nm_log("ERROR: Failed to allocate ConnInit for %s:%d", conn_ip, conn_port);
            close(cs);
            continue;
        }
        ci->sock = cs;
        ci->addr = addr;
        snprintf(ci->first_line, sizeof(ci->first_line), "%s", line);

        pthread_t th;
        int rc;
        if (strncmp(line, "HELLO SS", 8) == 0) {
            rc = pthread_create(&th, NULL, server_thread, ci);
        } else {

            rc = pthread_create(&th, NULL, client_thread, ci);
        }

        if (rc != 0) {
            nm_log("ERROR: pthread_create failed: %s", strerror(rc));
            free(ci);
            close(cs);
            continue;
        }
        pthread_detach(th);
    }

    nm_log("Shutting down Name Server...");

    if (g_listen_sock >= 0) {
        close(g_listen_sock);
        g_listen_sock = -1;
    }

    sleep(1);

    filemeta_batch_shutdown();
    filemeta_force_flush();
    nm_log("Saved file metadata to %s", NM_METADATA_FILE);

    nm_log("Name Server shutdown complete");
    nm_log_close();

    return 0;
}
