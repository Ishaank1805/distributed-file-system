#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <time.h>
#include "nm.h"
#include "filemeta.h"

pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;
StorageServerInfo g_servers[NM_MAX_STORAGE];
int g_server_count = 0;
UserInfo g_users[NM_MAX_USERS];
int g_user_count = 0;
FileMeta *g_file_map[FILE_HASH_SIZE];
FolderMeta *g_folder_map[FOLDER_HASH_SIZE];
AccessRequest *g_request_map[REQUEST_HASH_SIZE];
int g_next_request_id = 1;

int find_user(const char *username) {
    for (int i = 0; i < g_user_count; ++i) {
        if (strcmp(g_users[i].username, username) == 0) return i;
    }
    return -1;
}

int register_user(int sock, const char *username, const char *ip, int nm_port, int ss_port) {
    (void)sock;
    pthread_mutex_lock(&g_lock);
    int idx = find_user(username);
    if (idx < 0) {
        if (g_user_count >= NM_MAX_USERS) {
            pthread_mutex_unlock(&g_lock);
            nm_log("ERROR: User registry full, cannot register '%s'", username);
            return ERR_INTERNAL;
        }
        idx = g_user_count++;
        snprintf(g_users[idx].username, sizeof(g_users[idx].username), "%s", username);
        snprintf(g_users[idx].client_ip, sizeof(g_users[idx].client_ip), "%s", ip);
        g_users[idx].client_nm_port = nm_port;
        g_users[idx].client_ss_port = ss_port;
        g_users[idx].first_seen = time(NULL);
        g_users[idx].active_connections = 0;
        nm_log("New user registered: %s (ip=%s nm_port=%d ss_port=%d)", username, ip, nm_port, ss_port);
    }
    g_users[idx].last_seen = time(NULL);
    g_users[idx].active_connections++;
    pthread_mutex_unlock(&g_lock);
    return ERR_OK;
}

int register_storage_server(int sock, const char *line) {

    int client_port = 0;
    char copy[1024];
    snprintf(copy, sizeof(copy), "%s", line);
    char *save = NULL;
    char *tok = strtok_r(copy, " ", &save);
    if (!tok || strcmp(tok, "HELLO") != 0) return ERR_BAD_HANDSHAKE;
    tok = strtok_r(NULL, " ", &save);
    if (!tok || strcmp(tok, "SS") != 0) return ERR_BAD_HANDSHAKE;
    tok = strtok_r(NULL, " ", &save);
    if (!tok) return ERR_BAD_HANDSHAKE;

    char *endptr;
    long port_long = strtol(tok, &endptr, 10);
    if (*endptr != '\0' || port_long <= 0 || port_long > 65535) {
        nm_log("ERROR: Invalid client_port in SS handshake: %s", tok);
        return ERR_BAD_HANDSHAKE;
    }
    client_port = (int)port_long;

    struct sockaddr_in peer;
    socklen_t len = sizeof(peer);
    char ip[64] = {0};
    if (getpeername(sock, (struct sockaddr*)&peer, &len) == 0) {
        inet_ntop(AF_INET, &peer.sin_addr, ip, sizeof(ip));
    } else {
        snprintf(ip, sizeof(ip), "unknown");
    }

    pthread_mutex_lock(&g_lock);
    if (g_server_count >= NM_MAX_STORAGE) {
        pthread_mutex_unlock(&g_lock);
        nm_log("ERROR: Storage server registry full");
        return ERR_INTERNAL;
    }
    int id = g_server_count;
    StorageServerInfo *s = &g_servers[g_server_count++];
    memset(s, 0, sizeof(*s));
    s->id = id;
    snprintf(s->ip, sizeof(s->ip), "%s", ip);
    s->nm_port = 8081;
    s->client_port = client_port;
    s->alive = 1;
    s->registered_at = time(NULL);

    s->file_count = 0;
    s->files = NULL;
    char *fname = NULL;
    int cap = 0;
    while ((fname = strtok_r(NULL, " ", &save)) != NULL) {
        if (s->file_count == cap) {
            int newcap = cap == 0 ? 8 : cap * 2;
            char **nf = realloc(s->files, newcap * sizeof(char*));
            if (!nf) {
                nm_log("ERROR: Failed to allocate memory for files array");
                for (int i = 0; i < s->file_count; i++) {
                    free(s->files[i]);
                }
                free(s->files);
                s->files = NULL;
                s->file_count = 0;
                break;
            }
            s->files = nf;
            cap = newcap;
        }
        char *dup = strdup(fname);
        if (!dup) {
            nm_log("ERROR: Failed to strdup filename");
            break;
        }
        s->files[s->file_count] = dup;
        s->file_count++;
    }
    pthread_mutex_unlock(&g_lock);
    nm_log("SS registered: id=%d ip=%s client_port=%d files=%d", id, s->ip, s->client_port, s->file_count);
    return ERR_OK;
}
