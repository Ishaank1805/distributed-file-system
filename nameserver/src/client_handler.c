#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include "nm.h"
#include "filemeta.h"
#include "lru_cache.h"
#include "netutil.h"
#include "timeutil.h"

static StorageServerInfo* find_ss_with_failover(int primary_ss_id, int lock_needed) {
    if (lock_needed) pthread_mutex_lock(&g_lock);

    StorageServerInfo *ss = NULL;

    for (int i = 0; i < g_server_count; i++) {
        if (g_servers[i].id == primary_ss_id && g_servers[i].alive) {
            ss = &g_servers[i];
            break;
        }
    }

    if (!ss) {
        StorageServerInfo *best_ss = NULL;
        int min_load = INT_MAX;

        nm_log("FAILOVER: Primary SS %d unavailable, selecting best replica...", 
               primary_ss_id);

        for (int i = 0; i < g_server_count; i++) {
            if (g_servers[i].alive) {

                int load = g_servers[i].file_count;

                nm_log("  SS %d: %d files", g_servers[i].id, load);

                if (load < min_load) {
                    min_load = load;
                    best_ss = &g_servers[i];
                }
            }
        }

        if (best_ss) {
            ss = best_ss;
            nm_log("FAILOVER: Selected SS %d (load: %d files)", 
                   ss->id, ss->file_count);
        } else {
            nm_log("FAILOVER: No alive storage servers available!");
        }
    }

    if (lock_needed) pthread_mutex_unlock(&g_lock);

    return ss;
}

int ss_send_command(const char* ss_ip, int ss_port, const char* command, 
                           char* response, size_t response_size) {

    int ss_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (ss_sock < 0) {
        nm_log("Failed to create socket for SS communication: %s", strerror(errno));
        return -1;
    }

    struct sockaddr_in ss_addr;
    memset(&ss_addr, 0, sizeof(ss_addr));
    ss_addr.sin_family = AF_INET;
    ss_addr.sin_port = htons(ss_port);

    if (inet_pton(AF_INET, ss_ip, &ss_addr.sin_addr) <= 0) {
        nm_log("Invalid SS IP address: %s", ss_ip);
        close(ss_sock);
        return -1;
    }

    struct timeval timeout;
    timeout.tv_sec = 5;
    timeout.tv_usec = 0;
    setsockopt(ss_sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(ss_sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

    if (connect(ss_sock, (struct sockaddr*)&ss_addr, sizeof(ss_addr)) < 0) {
        nm_log("Failed to connect to SS %s:%d: %s", ss_ip, ss_port, strerror(errno));
        close(ss_sock);
        return -1;
    }

    size_t cmd_len = strlen(command);
    if (write(ss_sock, command, cmd_len) != (ssize_t)cmd_len) {
        nm_log("Failed to send command to SS: %s", strerror(errno));
        close(ss_sock);
        return -1;
    }

    int result = net_read_line(ss_sock, response, response_size);
    close(ss_sock);

    if (result <= 0) {
        nm_log("Failed to read response from SS");
        return -1;
    }

    if (strncmp(response, "OK", 2) == 0) {
        return 0;
    }

    return -1;
}

static int ss_fetch_file_content(const char* ss_ip, int ss_port,
                                 const char* filename, const char* username,
                                 char** out_buf, size_t* out_size) {
    if (!out_buf || !out_size) return -1;

    int ss_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (ss_sock < 0) {
        nm_log("EXEC: socket() failed: %s", strerror(errno));
        return -1;
    }

    struct sockaddr_in ss_addr;
    memset(&ss_addr, 0, sizeof(ss_addr));
    ss_addr.sin_family = AF_INET;
    ss_addr.sin_port = htons(ss_port);
    if (inet_pton(AF_INET, ss_ip, &ss_addr.sin_addr) <= 0) {
        nm_log("EXEC: invalid SS IP: %s", ss_ip);
        close(ss_sock);
        return -1;
    }

    struct timeval tv; tv.tv_sec = 0; tv.tv_usec = 400000;
    setsockopt(ss_sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    tv.tv_sec = 3; tv.tv_usec = 0;
    setsockopt(ss_sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    if (connect(ss_sock, (struct sockaddr*)&ss_addr, sizeof(ss_addr)) < 0) {
        nm_log("EXEC: connect to SS %s:%d failed: %s", ss_ip, ss_port, strerror(errno));
        close(ss_sock);
        return -1;
    }

    char cmd[512];
    int n = snprintf(cmd, sizeof(cmd), "READ %s %s\n", filename, username ? username : "system");
    if (write(ss_sock, cmd, n) != n) {
        nm_log("EXEC: failed to send READ to SS: %s", strerror(errno));
        close(ss_sock);
        return -1;
    }

    size_t cap = 4096, len = 0;
    char* buf = (char*)malloc(cap);
    if (!buf) { close(ss_sock); return -1; }

    for (;;) {
        if (cap - len < 2048) {
            size_t new_cap = cap * 2;
            char* nb = (char*)realloc(buf, new_cap);
            if (!nb) { free(buf); close(ss_sock); return -1; }
            buf = nb; cap = new_cap;
        }
        ssize_t r = recv(ss_sock, buf + len, cap - len - 1, 0);
        if (r <= 0) break;
        len += (size_t)r;
    }
    close(ss_sock);

    buf[len] = '\0';
    *out_buf = buf; *out_size = len;
    return 0;
}

void* client_thread(void* arg) {
    ConnInit *ci = (ConnInit*)arg;
    int sock = ci ? ci->sock : -1;
    char first_line[1024];
    char client_ip[INET_ADDRSTRLEN] = "unknown";
    int client_port = 0;

    if (ci) {
        snprintf(first_line, sizeof(first_line), "%s", ci->first_line);
        inet_ntop(AF_INET, &ci->addr.sin_addr, client_ip, sizeof(client_ip));
        client_port = ntohs(ci->addr.sin_port);
    }
    free(ci);
    if (sock < 0) return NULL;

    char username[64] = "anonymous";
    char user_ip[64] = "0.0.0.0";
    int user_nm_port = 0;
    int user_ss_port = 0;

    if (strncmp(first_line, "HELLO CLIENT", 12) == 0) {

        char copy[1024];
        snprintf(copy, sizeof(copy), "%s", first_line);
        char *save = NULL;
        char *tok = strtok_r(copy, " ", &save);
        tok = strtok_r(NULL, " ", &save);
        tok = strtok_r(NULL, " ", &save);
        if (tok) snprintf(username, sizeof(username), "%s", tok);

        tok = strtok_r(NULL, " ", &save);
        if (tok) {
            snprintf(user_ip, sizeof(user_ip), "%s", tok);
            tok = strtok_r(NULL, " ", &save);
            if (tok) {
                user_nm_port = atoi(tok);
                tok = strtok_r(NULL, " ", &save);
                if (tok) {
                    user_ss_port = atoi(tok);
                }
            }
        }

        register_user(sock, username, user_ip, user_nm_port, user_ss_port);
        dprintf(sock, "OK WELCOME %s\n", username);

        if (user_nm_port > 0 && user_ss_port > 0) {
            nm_log("Client HELLO CLIENT %s connected from %s:%d username=%s (user_ip=%s nm_port=%d ss_port=%d)", 
                   username, client_ip, client_port, username, user_ip, user_nm_port, user_ss_port);
        } else {
            nm_log("Client HELLO CLIENT %s connected from %s:%d username=%s", 
                   username, client_ip, client_port, username);
        }
    } else {

        register_user(sock, username, client_ip, 0, 0);
        dprintf(sock, "OK\n");
        nm_log("Client connected from %s:%d (no handshake, anonymous)", client_ip, client_port);
    }

    char line[1024];
    while (1) {
        int r = net_read_line(sock, line, sizeof(line));
        if (r <= 0) {
            nm_log("Client %s@%s:%d disconnected", username, client_ip, client_port);
            break;
        }
        if (line[0] == '\0') continue;

        nm_log("Command from %s@%s:%d: %s", username, client_ip, client_port, line);

        if (strcmp(line, "PING") == 0) {
            dprintf(sock, "PONG\n");

        } else if (strncmp(line, "VIEW", 4) == 0 && (line[4] == '\0' || line[4] == ' ' || line[4] == '-')) {

            int show_all = 0, show_details = 0;
            char *flag = line + 4;
            while (*flag == ' ') flag++;
            if (*flag == '-') {
                flag++;
                while (*flag) {
                    if (*flag == 'a') show_all = 1;
                    if (*flag == 'l') show_details = 1;
                    flag++;
                }
            }

            if (show_details) {

                dprintf(sock, "---------------------------------------------------------\n");
                dprintf(sock, "|  Filename  | Words | Chars | Last Access Time | Owner |\n");
                dprintf(sock, "|------------|-------|-------|------------------|-------|\n");

                pthread_mutex_lock(&g_lock);
                for (int i = 0; i < FILE_HASH_SIZE; ++i) {
                    for (FileMeta *fm = g_file_map[i]; fm; fm = fm->next) {

                        if (!show_all && !filemeta_check_access(fm->filename, username, ACCESS_READ)) {
                            continue;
                        }

                        char timebuf[32];
                        format_time(fm->last_accessed, timebuf, sizeof(timebuf));
                        dprintf(sock, "| %-10s | %5d | %5d | %-16s | %-5s |\n",
                                fm->filename, fm->word_count, fm->char_count, timebuf, fm->owner);
                    }
                }
                pthread_mutex_unlock(&g_lock);
                dprintf(sock, "---------------------------------------------------------\n");
            } else {

                pthread_mutex_lock(&g_lock);
                for (int i = 0; i < FILE_HASH_SIZE; ++i) {
                    for (FileMeta *fm = g_file_map[i]; fm; fm = fm->next) {
                        if (!show_all && !filemeta_check_access(fm->filename, username, ACCESS_READ)) {
                            continue;
                        }
                        dprintf(sock, "-> %s\n", fm->filename);
                    }
                }
                pthread_mutex_unlock(&g_lock);
            }
            dprintf(sock, "END\n");

        } else if (strcmp(line, "LIST") == 0 || strncmp(line, "LIST ", 5) == 0) {

            bool show_details = (strstr(line, "-l") != NULL);

            pthread_mutex_lock(&g_lock);

            if (show_details) {

                dprintf(sock, "╔═══════════════════════════════════════════════════════════╗\n");
                dprintf(sock, "║                    REGISTERED USERS                       ║\n");
                dprintf(sock, "╠═══════════════════════════════════════════════════════════╣\n");

                for (int i = 0; i < g_user_count; ++i) {

                    char last_seen[32];
                    struct tm *tm_info = localtime(&g_users[i].last_seen);
                    strftime(last_seen, sizeof(last_seen), "%Y-%m-%d %H:%M:%S", tm_info);

                    const char* status;
                    if (g_users[i].active_connections > 0) {
                        status = "🟢 ONLINE ";
                    } else {
                        status = "⚪ OFFLINE";
                    }

                    char conn_info[64];
                    if (g_users[i].active_connections > 0) {
                        snprintf(conn_info, sizeof(conn_info), "(%d active)", 
                                g_users[i].active_connections);
                    } else {
                        snprintf(conn_info, sizeof(conn_info), "         ");
                    }

                    dprintf(sock, "║ %-15s %s %-12s Last: %s ║\n",
                           g_users[i].username, status, conn_info, last_seen);
                }

                dprintf(sock, "╚═══════════════════════════════════════════════════════════╝\n");
                dprintf(sock, "Total users: %d\n", g_user_count);
            } else {

                for (int i = 0; i < g_user_count; ++i) {
                    dprintf(sock, "-> %s\n", g_users[i].username);
                }
            }

            pthread_mutex_unlock(&g_lock);
            dprintf(sock, "END\n");

        } else if (strncmp(line, "CREATE ", 7) == 0) {
            char filename[256];
            if (sscanf(line + 7, "%255s", filename) == 1) {

                FileMeta *existing = filemeta_find_cached(filename);
                if (existing) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_EXISTS, error_message(ERR_EXISTS));
                } else {

                    char *last_slash = strrchr(filename, '/');
                    if (last_slash) {
                        char folder_path[256];
                        size_t folder_len = last_slash - filename;
                        memcpy(folder_path, filename, folder_len);
                        folder_path[folder_len] = '\0';

                        if (!foldermeta_find(folder_path)) {
                            dprintf(sock, "ERR %d Parent folder does not exist\nEND\n", ERR_NOTFOUND);
                            nm_log("CREATE %s: Parent folder '%s' does not exist", filename, folder_path);
                            continue;
                        }
                    }

                    pthread_mutex_lock(&g_lock);
                    StorageServerInfo *ss = NULL;
                    int ss_id = -1;

                    if (g_server_count > 0) {

                        for (int i = 0; i < g_server_count; i++) {
                            if (g_servers[i].alive) {
                                ss = &g_servers[i];
                                ss_id = ss->id;
                                break;
                            }
                        }
                    }
                    pthread_mutex_unlock(&g_lock);

                    if (!ss || ss_id < 0) {
                        dprintf(sock, "ERR %d No storage servers available\nEND\n", ERR_INTERNAL);
                    } else {

                        char cmd[512];
                        char response[512];
                        snprintf(cmd, sizeof(cmd), "CREATE %s %s\n", filename, username);

                        if (ss_send_command(ss->ip, ss->client_port, cmd, response, sizeof(response)) == 0) {

                            FileMeta *fm = filemeta_create(filename, username, ss_id);
                            if (fm) {
                                nm_log("CREATE %s: File created on SS %s:%d and metadata stored", 
                                      filename, ss->ip, ss->client_port);
                                dprintf(sock, "OK File created: %s\nEND\n", filename);
                                filemeta_mark_dirty();
                            } else {

                                nm_log("CREATE %s: Metadata creation failed after SS creation", filename);
                                dprintf(sock, "ERR %d Failed to create metadata\nEND\n", ERR_INTERNAL);
                            }
                        } else {

                            nm_log("CREATE %s: SS failed to create file: %s", filename, response);
                            dprintf(sock, "ERR %d Storage server failed to create file\nEND\n", ERR_INTERNAL);
                        }
                    }
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "DELETE ", 7) == 0) {
            char filename[256];
            if (sscanf(line + 7, "%255s", filename) == 1) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                } else if (strcmp(fm->owner, username) != 0) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOACCESS, error_message(ERR_NOACCESS));
                } else {

                    pthread_mutex_lock(&g_lock);
                    StorageServerInfo *ss = find_ss_with_failover(fm->ss_id, 0);
                    pthread_mutex_unlock(&g_lock);

                    if (!ss) {
                        dprintf(sock, "ERR %d Storage server unavailable\nEND\n", ERR_INTERNAL);
                    } else {

                        char cmd[512];
                        char response[512];
                        snprintf(cmd, sizeof(cmd), "DELETE %s %s\n", filename, username);

                        if (ss_send_command(ss->ip, ss->client_port, cmd, response, sizeof(response)) == 0) {

                            filemeta_delete(filename);
                            nm_log("DELETE %s: File deleted from SS %s:%d and metadata removed", 
                                  filename, ss->ip, ss->client_port);
                            dprintf(sock, "OK File deleted: %s\n", filename);
                            filemeta_mark_dirty();
                        } else {

                            nm_log("DELETE %s: SS failed to delete file: %s", filename, response);
                            dprintf(sock, "ERR %d Storage server failed to delete file\nEND\n", ERR_INTERNAL);
                        }
                    }
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "INFO ", 5) == 0) {
            char filename[256];
            if (sscanf(line + 5, "%255s", filename) == 1) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                } else {
                    char created[32], modified[32], accessed[32];
                    format_time(fm->created_at, created, sizeof(created));
                    format_time(fm->last_modified, modified, sizeof(modified));
                    format_time(fm->last_accessed, accessed, sizeof(accessed));

                    dprintf(sock, "--> File: %s\n", fm->filename);
                    dprintf(sock, "--> Owner: %s\n", fm->owner);
                    dprintf(sock, "--> Created: %s\n", created);
                    dprintf(sock, "--> Last Modified: %s\n", modified);
                    dprintf(sock, "--> Size: %d bytes\n", fm->char_count);
                    dprintf(sock, "--> Access:");
                    for (int i = 0; i < fm->acl_count; ++i) {
                        char perm[8] = "";
                        if (fm->acl[i].permissions & ACCESS_READ) strcat(perm, "R");
                        if (fm->acl[i].permissions & ACCESS_WRITE) strcat(perm, "W");
                        dprintf(sock, " %s (%s)", fm->acl[i].username, perm);
                    }
                    dprintf(sock, "\n");
                    dprintf(sock, "--> Last Accessed: %s by %s\n", accessed, fm->last_modifier);
                    dprintf(sock, "END\n");
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "ADDACCESS ", 10) == 0) {
            char flag[8], filename[256], target_user[64];
            if (sscanf(line + 10, "%7s %255s %63s", flag, filename, target_user) == 3) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                } else if (strcmp(fm->owner, username) != 0) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOACCESS, error_message(ERR_NOACCESS));
                } else {
                    int perm = (strcmp(flag, "-R") == 0) ? ACCESS_READ : (ACCESS_READ | ACCESS_WRITE);
                    if (filemeta_add_access(filename, target_user, perm) == ERR_OK) {
                        dprintf(sock, "OK Access granted\n");
                        filemeta_mark_dirty();
                    } else { dprintf(sock, "ERR %d Failed\nEND\n", ERR_INTERNAL); }
                }
            } else { dprintf(sock, "ERR %d Invalid syntax\nEND\n", ERR_UNKNOWN_CMD); }

        } else if (strncmp(line, "REMACCESS ", 10) == 0) {
            char filename[256], target_user[64];
            if (sscanf(line + 10, "%255s %63s", filename, target_user) == 2) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                } else if (strcmp(fm->owner, username) != 0) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOACCESS, error_message(ERR_NOACCESS));
                } else if (filemeta_remove_access(filename, target_user) == ERR_OK) {
                    dprintf(sock, "OK Access removed\n");
                    filemeta_mark_dirty();
                } else { dprintf(sock, "ERR %d Not found\nEND\n", ERR_NOTFOUND); }
            } else { dprintf(sock, "ERR %d Invalid syntax\nEND\n", ERR_UNKNOWN_CMD); }
        } else if (strcmp(line, "CACHE_STATS") == 0) {
            int hits, misses, size;
            lru_stats(&hits, &misses, &size);
            float hit_rate = (hits + misses > 0) ? (100.0 * hits / (hits + misses)) : 0.0;
            dprintf(sock, "=== LRU Cache Statistics ===\n");
            dprintf(sock, "Cache Size: %d / %d\n", size, LRU_CACHE_SIZE);
            dprintf(sock, "Hits: %d\n", hits);
            dprintf(sock, "Misses: %d\n", misses);
            dprintf(sock, "Hit Rate: %.2f%%\n", hit_rate);
            dprintf(sock, "END\n");

        } else if (strncmp(line, "READ ", 5) == 0) {
            char filename[256];
            if (sscanf(line + 5, "%255s", filename) == 1) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                } else if (!filemeta_check_access(filename, username, ACCESS_READ)) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOACCESS, error_message(ERR_NOACCESS));
                } else {

                    pthread_mutex_lock(&g_lock);
                    StorageServerInfo *ss = find_ss_with_failover(fm->ss_id, 0);
                    if (ss) {
                        dprintf(sock, "OK CONNECT %s %d\n", ss->ip, ss->client_port);
                        nm_log("READ %s: Redirecting %s to SS %s:%d", filename, username, ss->ip, ss->client_port);
                    } else {
                        dprintf(sock, "ERR %d Storage server unavailable\nEND\n", ERR_INTERNAL);
                        nm_log("READ %s: No storage servers available for failover", filename);
                    }
                    pthread_mutex_unlock(&g_lock);
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "WRITE ", 6) == 0) {
            char filename[256];
            int sentence_num;
            if (sscanf(line + 6, "%255s %d", filename, &sentence_num) == 2) {
                if (sentence_num < 0) {
                    dprintf(sock, "ERR %d Invalid sentence number\nEND\n", ERR_UNKNOWN_CMD);
                } else {
                    FileMeta *fm = filemeta_find_cached(filename);
                    if (!fm) {
                        dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                    } else if (!filemeta_check_access(filename, username, ACCESS_WRITE)) {
                        dprintf(sock, "ERR %d %s\nEND\n", ERR_NOACCESS, error_message(ERR_NOACCESS));
                    } else {

                        pthread_mutex_lock(&g_lock);
                        StorageServerInfo *ss = find_ss_with_failover(fm->ss_id, 0);
                        if (ss) {
                            dprintf(sock, "OK CONNECT %s %d\n", ss->ip, ss->client_port);
                            nm_log("WRITE %s: Redirecting %s to SS %s:%d", filename, username, ss->ip, ss->client_port);
                        } else {
                            dprintf(sock, "ERR %d Storage server unavailable\nEND\n", ERR_INTERNAL);
                            nm_log("WRITE %s: No storage servers available for failover", filename);
                        }
                        pthread_mutex_unlock(&g_lock);
                    }
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "STREAM ", 7) == 0) {
            char filename[256];
            if (sscanf(line + 7, "%255s", filename) == 1) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                } else if (!filemeta_check_access(filename, username, ACCESS_READ)) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOACCESS, error_message(ERR_NOACCESS));
                } else {

                    pthread_mutex_lock(&g_lock);
                    StorageServerInfo *ss = find_ss_with_failover(fm->ss_id, 0);
                    if (ss) {
                        dprintf(sock, "OK CONNECT %s %d\n", ss->ip, ss->client_port);
                        nm_log("STREAM %s: Redirecting %s to SS %s:%d", filename, username, ss->ip, ss->client_port);
                    } else {
                        dprintf(sock, "ERR %d Storage server unavailable\nEND\n", ERR_INTERNAL);
                    }
                    pthread_mutex_unlock(&g_lock);
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "EXEC ", 5) == 0) {
            char filename[256];
            if (sscanf(line + 5, "%255s", filename) == 1) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                } else if (!filemeta_check_access(filename, username, ACCESS_READ)) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOACCESS, error_message(ERR_NOACCESS));
                } else {

                    pthread_mutex_lock(&g_lock);
                    StorageServerInfo *ss = find_ss_with_failover(fm->ss_id, 0);
                    pthread_mutex_unlock(&g_lock);
                    if (!ss) {
                        dprintf(sock, "ERR %d Storage server unavailable\nEND\n", ERR_INTERNAL);
                    } else {

                        char* script = NULL; size_t script_len = 0;
                        if (ss_fetch_file_content(ss->ip, ss->client_port, filename, username, &script, &script_len) != 0) {
                            dprintf(sock, "ERR %d Failed to read script\nEND\n", ERR_INTERNAL);
                        } else {
                            nm_log("EXEC %s: Executing bash script (%zu bytes) for user %s", filename, script_len, username);
                            dprintf(sock, "-- EXEC BEGIN %s --\n", filename);

                            char *saveptr = NULL;
                            for (char* lp = strtok_r(script, "\r\n", &saveptr); lp; lp = strtok_r(NULL, "\r\n", &saveptr)) {

                                while (*lp == ' ' || *lp == '\t') lp++;
                                if (*lp == '\0' || *lp == '#') continue;

                                nm_log("EXEC: Running bash command: %s", lp);
                                dprintf(sock, "$ %s\n", lp);

                                FILE* fp = popen(lp, "r");
                                if (fp == NULL) {
                                    dprintf(sock, "ERR %d Failed to execute command\nEND\n", ERR_INTERNAL);
                                    nm_log("EXEC: popen failed for command: %s", lp);
                                } else {
                                    char output[1024];
                                    while (fgets(output, sizeof(output), fp) != NULL) {
                                        ssize_t written = write(sock, output, strlen(output));
                                        (void)written;
                                    }
                                    int status = pclose(fp);
                                    if (status != 0) {
                                        dprintf(sock, "[Exit code: %d]\n", WEXITSTATUS(status));
                                    }
                                }
                            }

                            dprintf(sock, "-- EXEC END %s --\n", filename);
                            dprintf(sock, "END\n");
                            free(script);
                        }
                    }
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "UNDO ", 5) == 0) {
            char filename[256];
            if (sscanf(line + 5, "%255s", filename) == 1) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                } else if (!filemeta_check_access(filename, username, ACCESS_WRITE)) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOACCESS, error_message(ERR_NOACCESS));
                } else {

                    pthread_mutex_lock(&g_lock);
                    StorageServerInfo *ss = find_ss_with_failover(fm->ss_id, 0);
                    if (ss) {
                        dprintf(sock, "OK CONNECT %s %d\n", ss->ip, ss->client_port);
                        nm_log("UNDO %s: Redirecting %s to SS %s:%d", filename, username, ss->ip, ss->client_port);
                    } else {
                        dprintf(sock, "ERR %d Storage server unavailable\nEND\n", ERR_INTERNAL);
                    }
                    pthread_mutex_unlock(&g_lock);
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "CHECKPOINT ", 11) == 0) {
            char filename[256], tag[128];
            if (sscanf(line + 11, "%255s %127s", filename, tag) == 2) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                } else if (!filemeta_check_access(filename, username, ACCESS_READ)) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOACCESS, error_message(ERR_NOACCESS));
                } else {

                    pthread_mutex_lock(&g_lock);
                    StorageServerInfo *ss = find_ss_with_failover(fm->ss_id, 0);
                    if (ss) {
                        dprintf(sock, "OK CONNECT %s %d\n", ss->ip, ss->client_port);
                        nm_log("CHECKPOINT %s %s: Redirecting %s to SS %s:%d", filename, tag, username, ss->ip, ss->client_port);
                    } else {
                        dprintf(sock, "ERR %d Storage server unavailable\nEND\n", ERR_INTERNAL);
                    }
                    pthread_mutex_unlock(&g_lock);
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax. Usage: CHECKPOINT <filename> <tag>\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "VIEWCHECKPOINT ", 15) == 0) {
            char filename[256], tag[128];
            if (sscanf(line + 15, "%255s %127s", filename, tag) == 2) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                } else if (!filemeta_check_access(filename, username, ACCESS_READ)) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOACCESS, error_message(ERR_NOACCESS));
                } else {

                    pthread_mutex_lock(&g_lock);
                    StorageServerInfo *ss = find_ss_with_failover(fm->ss_id, 0);
                    if (ss) {
                        dprintf(sock, "OK CONNECT %s %d\n", ss->ip, ss->client_port);
                        nm_log("VIEWCHECKPOINT %s %s: Redirecting %s to SS %s:%d", filename, tag, username, ss->ip, ss->client_port);
                    } else {
                        dprintf(sock, "ERR %d Storage server unavailable\nEND\n", ERR_INTERNAL);
                    }
                    pthread_mutex_unlock(&g_lock);
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax. Usage: VIEWCHECKPOINT <filename> <tag>\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "REVERT ", 7) == 0) {
            char filename[256], tag[128];
            if (sscanf(line + 7, "%255s %127s", filename, tag) == 2) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                } else if (!filemeta_check_access(filename, username, ACCESS_WRITE)) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOACCESS, error_message(ERR_NOACCESS));
                } else {

                    pthread_mutex_lock(&g_lock);
                    StorageServerInfo *ss = find_ss_with_failover(fm->ss_id, 0);
                    if (ss) {
                        dprintf(sock, "OK CONNECT %s %d\n", ss->ip, ss->client_port);
                        nm_log("REVERT %s %s: Redirecting %s to SS %s:%d", filename, tag, username, ss->ip, ss->client_port);
                    } else {
                        dprintf(sock, "ERR %d Storage server unavailable\nEND\n", ERR_INTERNAL);
                    }
                    pthread_mutex_unlock(&g_lock);
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax. Usage: REVERT <filename> <tag>\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "LISTCHECKPOINTS ", 16) == 0) {
            char filename[256];
            if (sscanf(line + 16, "%255s", filename) == 1) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOTFOUND, error_message(ERR_NOTFOUND));
                } else if (!filemeta_check_access(filename, username, ACCESS_READ)) {
                    dprintf(sock, "ERR %d %s\nEND\n", ERR_NOACCESS, error_message(ERR_NOACCESS));
                } else {

                    pthread_mutex_lock(&g_lock);
                    StorageServerInfo *ss = find_ss_with_failover(fm->ss_id, 0);
                    if (ss) {
                        dprintf(sock, "OK CONNECT %s %d\n", ss->ip, ss->client_port);
                        nm_log("LISTCHECKPOINTS %s: Redirecting %s to SS %s:%d", filename, username, ss->ip, ss->client_port);
                    } else {
                        dprintf(sock, "ERR %d Storage server unavailable\nEND\n", ERR_INTERNAL);
                    }
                    pthread_mutex_unlock(&g_lock);
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax. Usage: LISTCHECKPOINTS <filename>\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strcmp(line, "QUIT") == 0) {
        } else if (strncmp(line, "REQUESTACCESS ", 14) == 0) {
            char flag[8], filename[256], message[256] = "";
            int scanned = sscanf(line + 14, "%7s %255s %255[^\n]", flag, filename, message);

            if (scanned >= 2) {

                int perm = (strcmp(flag, "-R") == 0) ? ACCESS_READ : 
                           (strcmp(flag, "-W") == 0) ? (ACCESS_READ | ACCESS_WRITE) : 0;

                if (perm == 0) {
                    dprintf(sock, "ERR %d Invalid flag. Use -R or -W\nEND\n", ERR_UNKNOWN_CMD);
                } else {
                    FileMeta *fm = filemeta_find_cached(filename);
                    if (!fm) {
                        dprintf(sock, "ERR %d File not found\nEND\n", ERR_NOTFOUND);
                    } else if (strcmp(fm->owner, username) == 0) {
                        dprintf(sock, "ERR %d You already own this file\nEND\n", ERR_EXISTS);
                    } else if (filemeta_check_access(filename, username, perm)) {
                        dprintf(sock, "ERR %d You already have this access\nEND\n", ERR_EXISTS);
                    } else {

                        int request_id = access_request_create(filename, username, fm->owner, 
                                                              perm, scanned == 3 ? message : NULL);

                        if (request_id > 0) {
                            dprintf(sock, "OK Access request submitted (ID: %d). Owner will be notified.\nEND\n", 
                                   request_id);
                            filemeta_mark_dirty();
                        } else if (request_id == -2) {
                            dprintf(sock, "ERR %d You already have a pending request for this file\nEND\n", 
                                   ERR_EXISTS);
                        } else {
                            dprintf(sock, "ERR %d Failed to create request\nEND\n", ERR_INTERNAL);
                        }
                    }
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax. Usage: REQUESTACCESS -R/-W <filename> [message]\nEND\n", 
                       ERR_UNKNOWN_CMD);
            }

        } else if (strcmp(line, "VIEWREQUESTS") == 0) {

            int count;
            AccessRequest **requests = access_request_list_for_user(username, &count);

            if (requests && count > 0) {
                dprintf(sock, "=== Pending Access Requests ===\n");

                for (int j = 0; j < count; j++) {
                    AccessRequest *ar = requests[j];
                    char timestr[32];
                    format_time(ar->requested_at, timestr, sizeof(timestr));

                    char perm_str[16];
                    if (ar->requested_permissions & ACCESS_WRITE) {
                        strcpy(perm_str, "WRITE");
                    } else {
                        strcpy(perm_str, "READ");
                    }

                    dprintf(sock, "[%d] %s requests %s access to '%s'\n",
                           ar->request_id, ar->requester, perm_str, ar->filename);
                    dprintf(sock, "    Requested: %s\n", timestr);

                    if (ar->message[0] != '\0') {
                        dprintf(sock, "    Message: %s\n", ar->message);
                    }

                    dprintf(sock, "    To approve: APPROVEREQUEST %d\n", ar->request_id);
                    dprintf(sock, "    To reject:  REJECTREQUEST %d [reason]\n\n", ar->request_id);
                }

                free(requests);
            } else {
                dprintf(sock, "No pending access requests\n");
            }
            dprintf(sock, "END\n");

        } else if (strcmp(line, "MYREQUESTS") == 0) {

            dprintf(sock, "=== Your Access Requests ===\n");

            extern AccessRequest *g_request_map[];
            int found = 0;

            for (int i = 0; i < REQUEST_HASH_SIZE; i++) {
                for (AccessRequest *ar = g_request_map[i]; ar; ar = ar->next) {
                    if (strcmp(ar->requester, username) == 0) {
                        char timestr[32];
                        format_time(ar->requested_at, timestr, sizeof(timestr));

                        const char *status_str = (ar->status == REQUEST_PENDING) ? "PENDING" :
                                                (ar->status == REQUEST_APPROVED) ? "APPROVED" :
                                                (ar->status == REQUEST_REJECTED) ? "REJECTED" : "CANCELLED";

                        char perm_str[16];
                        strcpy(perm_str, (ar->requested_permissions & ACCESS_WRITE) ? "WRITE" : "READ");

                        dprintf(sock, "[%d] File: %s | Access: %s | Status: %s\n",
                               ar->request_id, ar->filename, perm_str, status_str);
                        dprintf(sock, "    Owner: %s | Requested: %s\n", ar->owner, timestr);

                        if (ar->status == REQUEST_PENDING) {
                            dprintf(sock, "    To cancel: CANCELREQUEST %d\n", ar->request_id);
                        } else if (ar->status == REQUEST_REJECTED && ar->message[0] != '\0') {
                            dprintf(sock, "    Reason: %s\n", ar->message);
                        }

                        dprintf(sock, "\n");
                        found++;
                    }
                }
            }

            if (found == 0) {
                dprintf(sock, "You have not made any access requests\n");
            }

            dprintf(sock, "END\n");

        } else if (strncmp(line, "APPROVEREQUEST ", 15) == 0) {
            int request_id;
            if (sscanf(line + 15, "%d", &request_id) == 1) {
                int result = access_request_approve(request_id, username);

                if (result == ERR_OK) {
                    dprintf(sock, "OK Access request approved\nEND\n");
                    filemeta_mark_dirty();
                } else {
                    dprintf(sock, "ERR %d %s\nEND\n", result, error_message(result));
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax. Usage: APPROVEREQUEST <request_id>\nEND\n", 
                       ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "REJECTREQUEST ", 14) == 0) {
            int request_id;
            char reason[256] = "";

            int scanned = sscanf(line + 14, "%d %255[^\n]", &request_id, reason);

            if (scanned >= 1) {
                int result = access_request_reject(request_id, username, 
                                                  scanned == 2 ? reason : NULL);

                if (result == ERR_OK) {
                    dprintf(sock, "OK Access request rejected\nEND\n");
                    filemeta_mark_dirty();
                } else {
                    dprintf(sock, "ERR %d %s\nEND\n", result, error_message(result));
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax. Usage: REJECTREQUEST <request_id> [reason]\nEND\n", 
                       ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "CANCELREQUEST ", 14) == 0) {
            int request_id;
            if (sscanf(line + 14, "%d", &request_id) == 1) {
                int result = access_request_cancel(request_id, username);

                if (result == ERR_OK) {
                    dprintf(sock, "OK Request cancelled\nEND\n");
                    filemeta_mark_dirty();
                } else {
                    dprintf(sock, "ERR %d %s\nEND\n", result, error_message(result));
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax. Usage: CANCELREQUEST <request_id>\nEND\n", 
                       ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "CREATEFOLDER ", 13) == 0) {
            char foldername[256];
            if (sscanf(line + 13, "%255s", foldername) == 1) {

                if (!is_valid_folder_path(foldername)) {
                    dprintf(sock, "ERR %d Invalid folder path\nEND\n", ERR_UNKNOWN_CMD);
                } else if (foldermeta_find(foldername)) {
                    dprintf(sock, "ERR %d Folder already exists\nEND\n", ERR_EXISTS);
                } else {

                    char *parent = get_parent_folder(foldername);
                    if (parent && strlen(parent) > 0 && !foldermeta_find(parent)) {
                        dprintf(sock, "ERR %d Parent folder does not exist\nEND\n", ERR_NOTFOUND);
                        free(parent);
                    } else {
                        if (parent) free(parent);

                        FolderMeta *fm = foldermeta_create(foldername, username);
                        if (fm) {
                            dprintf(sock, "OK Folder created: %s\nEND\n", foldername);
                            filemeta_mark_dirty();
                        } else {
                            dprintf(sock, "ERR %d Failed to create folder\nEND\n", ERR_INTERNAL);
                        }
                    }
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax. Usage: CREATEFOLDER <foldername>\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "VIEWFOLDER ", 11) == 0) {
            char foldername[256];
            if (sscanf(line + 11, "%255s", foldername) == 1) {

                if (strcmp(foldername, ".") == 0 || strcmp(foldername, "/") == 0) {
                    foldername[0] = '\0';
                }

                nm_log("VIEWFOLDER request: '%s' (len=%zu)", foldername, strlen(foldername));

                if (strlen(foldername) > 0 && !foldermeta_find(foldername)) {
                    nm_log("Folder not found: '%s'", foldername);
                    dprintf(sock, "ERROR: Folder '%s' not found\n", foldername);
                    dprintf(sock, "END\n");
                } else {

                    int count = 0;
                    char **items = foldermeta_list_contents(foldername, &count);

                    nm_log("foldermeta_list_contents returned %d items", count);

                    if (items && count > 0) {
                        dprintf(sock, "Contents of /%s:\n", strlen(foldername) > 0 ? foldername : "");
                        for (int i = 0; i < count; i++) {

                            char full_path[MAX_FILENAME_LEN];
                            if (strlen(foldername) > 0) {
                                snprintf(full_path, sizeof(full_path), "%s/%s", foldername, items[i]);
                            } else {
                                snprintf(full_path, sizeof(full_path), "%s", items[i]);
                            }

                            if (foldermeta_find(full_path)) {
                                dprintf(sock, "  [DIR]  %s/\n", items[i]);
                            } else {
                                dprintf(sock, "  [FILE] %s\n", items[i]);
                            }

                            free(items[i]);
                        }
                        free(items);
                    } else {
                        if (strlen(foldername) > 0) {
                            dprintf(sock, "Folder '%s' is empty\n", foldername);
                        } else {
                            dprintf(sock, "No files or folders at root level\n");
                        }
                        if (items) free(items);
                    }

                    dprintf(sock, "END\n");
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax. Usage: VIEWFOLDER <foldername>\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else if (strncmp(line, "MOVE ", 5) == 0) {
            char filename[256], dest_folder[256];
            if (sscanf(line + 5, "%255s %255s", filename, dest_folder) == 2) {
                FileMeta *fm = filemeta_find_cached(filename);
                if (!fm) {
                    dprintf(sock, "ERR %d File not found\nEND\n", ERR_NOTFOUND);
                } else if (strcmp(fm->owner, username) != 0) {
                    dprintf(sock, "ERR %d Only file owner can move files\nEND\n", ERR_NOACCESS);
                } else {

                    if (strcmp(dest_folder, ".") == 0) {
                        dest_folder[0] = '\0';
                    }

                    int result = foldermeta_move_file(filename, dest_folder);
                    if (result == ERR_OK) {
                        dprintf(sock, "OK File moved successfully\nEND\n");
                        filemeta_mark_dirty();
                    } else {
                        dprintf(sock, "ERR %d %s\nEND\n", result, error_message(result));
                    }
                }
            } else {
                dprintf(sock, "ERR %d Invalid syntax. Usage: MOVE <filename> <dest_folder>\nEND\n", ERR_UNKNOWN_CMD);
            }

        } else {
            dprintf(sock, "ERR %d %s\nEND\n", ERR_UNKNOWN_CMD, error_message(ERR_UNKNOWN_CMD));
        }
    }

    pthread_mutex_lock(&g_lock);
    int idx = find_user(username);
    if (idx >= 0 && g_users[idx].active_connections > 0) {
        g_users[idx].active_connections--;
    }
    pthread_mutex_unlock(&g_lock);

    close(sock);
    return NULL;
}
