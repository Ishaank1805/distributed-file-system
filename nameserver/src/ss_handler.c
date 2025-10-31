#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <errno.h>
#include <sys/socket.h>
#include "nm.h"
#include "filemeta.h"
#include "nm_chunked_registration.h"

static int trigger_sync_for_reconnected_ss(int reconnected_ss_id, 
                                           const char* reconnected_ip,
                                           int reconnected_port,
                                           int file_count) {

    if (file_count > 0) {
        nm_log("SS %d reconnected with %d files, no sync needed", 
               reconnected_ss_id, file_count);
        return 0;
    }

    nm_log("SS %d reconnected with EMPTY storage, checking for sync source...", 
           reconnected_ss_id);

    pthread_mutex_lock(&g_lock);

    int source_ss_id = -1;
    char source_ip[64] = {0};
    int source_port = 0;
    int source_file_count = 0;

    for (int i = 0; i < g_server_count; i++) {
        if (g_servers[i].alive && 
            g_servers[i].id != reconnected_ss_id &&
            g_servers[i].file_count > 0) {

            source_ss_id = g_servers[i].id;
            snprintf(source_ip, sizeof(source_ip), "%s", g_servers[i].ip);
            source_port = g_servers[i].client_port;
            source_file_count = g_servers[i].file_count;
            break;
        }
    }

    pthread_mutex_unlock(&g_lock);

    if (source_ss_id < 0) {
        nm_log("No source SS found for sync (no alive SS with files)");
        return -1;
    }

    nm_log("SYNC TRIGGER: Found source SS %d (%s:%d) with %d files", 
           source_ss_id, source_ip, source_port, source_file_count);
    nm_log("SYNC TRIGGER: Will sync from SS %d to reconnected SS %d (%s:%d)",
           source_ss_id, reconnected_ss_id, reconnected_ip, reconnected_port);

    int ss_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (ss_sock < 0) {
        nm_log("Failed to create socket for sync trigger: %s", strerror(errno));
        return -1;
    }

    struct timeval timeout;
    timeout.tv_sec = 5;
    timeout.tv_usec = 0;
    setsockopt(ss_sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(ss_sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

    struct sockaddr_in ss_addr;
    memset(&ss_addr, 0, sizeof(ss_addr));
    ss_addr.sin_family = AF_INET;
    ss_addr.sin_port = htons(source_port);

    if (inet_pton(AF_INET, source_ip, &ss_addr.sin_addr) <= 0) {
        nm_log("Invalid source SS IP: %s", source_ip);
        close(ss_sock);
        return -1;
    }

    if (connect(ss_sock, (struct sockaddr*)&ss_addr, sizeof(ss_addr)) < 0) {
        nm_log("Failed to connect to source SS %s:%d: %s", 
               source_ip, source_port, strerror(errno));
        close(ss_sock);
        return -1;
    }

    char cmd[512];
    int len = snprintf(cmd, sizeof(cmd), "SYNC_TO %s %d\n", 
                      reconnected_ip, reconnected_port);

    ssize_t sent = write(ss_sock, cmd, len);
    if (sent != len) {
        nm_log("Failed to send SYNC command: %s", strerror(errno));
        close(ss_sock);
        return -1;
    }

    nm_log("SYNC TRIGGER: Sent SYNC_TO command to SS %d", source_ss_id);

    char response[256];
    ssize_t n = recv(ss_sock, response, sizeof(response) - 1, 0);
    if (n > 0) {
        response[n] = '\0';

        char* newline = strchr(response, '\n');
        if (newline) *newline = '\0';
        nm_log("SYNC TRIGGER: Response from source SS: %s", response);
    }

    close(ss_sock);

    nm_log("SYNC TRIGGER: Successfully triggered sync from SS %d to SS %d", 
           source_ss_id, reconnected_ss_id);

    return 0;
}

static int handle_ss_registration(int sock, SSRegistrationMsg* reg_msg) {
    nm_log("=== Handling SS Registration ===");

    if (!reg_msg) {
        nm_log("ERROR: NULL registration message");
        return -1;
    }

    char ip[64] = {0};
    struct sockaddr_in peer;
    socklen_t len = sizeof(peer);

    if (getpeername(sock, (struct sockaddr*)&peer, &len) == 0) {
        inet_ntop(AF_INET, &peer.sin_addr, ip, sizeof(ip));
        nm_log("SS peer address: %s:%d", ip, ntohs(peer.sin_port));
    } else {
        nm_log("WARNING: Cannot get peer address, using fallback");
        strcpy(ip, "127.0.0.1");
    }

    pthread_mutex_lock(&g_lock);

    if (g_server_count >= NM_MAX_STORAGE) {
        pthread_mutex_unlock(&g_lock);
        nm_log("ERROR: Maximum storage servers reached (%d)", NM_MAX_STORAGE);

        SSRegistrationAck ack;
        memset(&ack, 0, sizeof(ack));
        init_message_header(&ack.header, MSG_NM_REGISTER_ACK, "nameserver");
        ack.assigned_ss_id = -1;
        ack.status = STATUS_SERVICE_UNAVAILABLE;
        snprintf(ack.message, sizeof(ack.message), "Maximum storage servers reached");

        send_message(sock, &ack, MSG_NM_REGISTER_ACK);
        return -1;
    }

    int assigned_id = g_server_count;
    StorageServerInfo *s = &g_servers[g_server_count++];

    nm_log("Assigning SS ID: %d", assigned_id);

    memset(s, 0, sizeof(*s));
    s->id = assigned_id;
    snprintf(s->ip, sizeof(s->ip), "%s", ip);
    s->nm_port = ntohs(peer.sin_port);
    s->client_port = reg_msg->client_port;
    s->alive = 1;
    s->registered_at = time(NULL);
    s->last_heartbeat = s->registered_at;
    pthread_mutex_init(&s->lock, NULL);

    nm_log("SS info: client_port=%d file_count=%d", s->client_port, reg_msg->file_count);

    s->file_count = reg_msg->file_count;
    if (s->file_count > 0 && s->file_count < MAX_FILES) {
        s->files = malloc(s->file_count * sizeof(char*));
        if (s->files) {
            for (int i = 0; i < s->file_count; i++) {
                s->files[i] = strdup(reg_msg->files[i]);
                nm_log("SS file %d: %s", i, reg_msg->files[i]);

                FileMeta* existing = filemeta_find(reg_msg->files[i]);
                if (existing) {

                    nm_log("FileMeta exists for %s (owner=%s), updating SS mapping to %d", 
                           reg_msg->files[i], existing->owner, assigned_id);
                    existing->ss_id = assigned_id;
                } else {

                    nm_log("Creating new FileMeta for %s (owner=system)", reg_msg->files[i]);
                    filemeta_create(reg_msg->files[i], "system", assigned_id);
                }
            }
        } else {
            nm_log("WARNING: Failed to allocate files array");
        }
    }

    pthread_mutex_unlock(&g_lock);

    nm_log("Creating registration ACK...");

    SSRegistrationAck ack;
    memset(&ack, 0, sizeof(ack));
    init_message_header(&ack.header, MSG_NM_REGISTER_ACK, "nameserver");
    ack.assigned_ss_id = assigned_id;
    ack.status = STATUS_OK;
    snprintf(ack.message, sizeof(ack.message), "Registration successful");

    nm_log("Sending ACK: ss_id=%d status=%d msg='%s'", 
           ack.assigned_ss_id, ack.status, ack.message);

    int send_result = send_message(sock, &ack, MSG_NM_REGISTER_ACK);

    if (send_result < 0) {
        nm_log("ERROR: Failed to send registration ACK (result=%d)", send_result);
        return -1;
    }

    nm_log("✓ Registration ACK sent successfully (%d bytes)", send_result);
    nm_log("SS registered: id=%d ip=%s client_port=%d files=%d", 
           assigned_id, s->ip, s->client_port, s->file_count);

    filemeta_mark_dirty();
    nm_log("Metadata marked dirty for batch save");

    if (s->file_count == 0) {
        nm_log("SS %d registered with empty storage, triggering sync...", assigned_id);

        int sync_result = trigger_sync_for_reconnected_ss(
            assigned_id, 
            s->ip, 
            s->client_port,
            s->file_count
        );

        if (sync_result == 0) {
            nm_log("✓ Sync triggered successfully for SS %d", assigned_id);
        } else {
            nm_log("⚠ Failed to trigger sync for SS %d (may need manual sync)", 
                   assigned_id);
        }
    } else {
        nm_log("SS %d has %d files, no sync needed", assigned_id, s->file_count);
    }

    return 0;
}

static int handle_ss_heartbeat(HeartbeatMsg* hb_msg) {
    if (!hb_msg) {
        nm_log("ERROR: NULL heartbeat message");
        return -1;
    }

    pthread_mutex_lock(&g_lock);

    for (int i = 0; i < g_server_count; i++) {
        if (g_servers[i].id == hb_msg->ss_id) {
            g_servers[i].last_heartbeat = time(NULL);
            g_servers[i].alive = 1;
            pthread_mutex_unlock(&g_lock);
            nm_log("Heartbeat received from SS %d", hb_msg->ss_id);
            return 0;
        }
    }

    pthread_mutex_unlock(&g_lock);
    nm_log("WARNING: Heartbeat from unknown SS %d", hb_msg->ss_id);
    return -1;
}

static int handle_file_notification(FileOperationMsg* msg, MessageType type) {
    if (!msg) {
        nm_log("ERROR: NULL file operation message");
        return -1;
    }

    if (type == MSG_SS_FILE_CREATED) {
        char owner[MAX_USERNAME_LEN] = "unknown";
        const char* owner_key = strstr(msg->parameters, "\"owner\"");
        if (owner_key) {
            const char* ov = strchr(owner_key, ':');
            if (ov) {
                ov++;
                while (*ov && (*ov == ' ' || *ov == '"')) ov++;
                int i = 0;
                while (*ov && *ov != '"' && i < MAX_USERNAME_LEN - 1) {
                    owner[i++] = *ov++;
                }
                owner[i] = '\0';
            }
        }

        if (!filemeta_find(msg->filename)) {
            filemeta_create(msg->filename, owner, 0);
            filemeta_mark_dirty();
            nm_log("File created notification: %s by %s", msg->filename, owner);
        }
    } else if (type == MSG_SS_FILE_DELETED) {
        filemeta_delete(msg->filename);
        filemeta_mark_dirty();
        nm_log("File deleted notification: %s", msg->filename);
    } else if (type == MSG_SS_FILE_UPDATED) {

        int word_count = 0, char_count = 0;
        const char* wc_key = strstr(msg->parameters, "word_count");
        const char* cc_key = strstr(msg->parameters, "char_count");

        if (wc_key) {
            const char* val = strchr(wc_key, ':');
            if (val) {
                sscanf(val + 1, "%d", &word_count);
            }
        }

        if (cc_key) {
            const char* val = strchr(cc_key, ':');
            if (val) {
                sscanf(val + 1, "%d", &char_count);
            }
        }

        FileMeta* fm = filemeta_find(msg->filename);
        if (fm) {

            const char* modifier = (fm->last_modifier && fm->last_modifier[0]) ? 
                                   fm->last_modifier : fm->owner;
            filemeta_update_stats(fm, word_count, char_count, modifier);
            filemeta_mark_dirty();
            nm_log("File updated notification: %s (words=%d chars=%d)", 
                   msg->filename, word_count, char_count);
        } else {
            nm_log("File updated notification for unknown file: %s", msg->filename);
        }
    }

    return 0;
}

void* server_thread(void* arg) {
    ConnInit *ci = (ConnInit*)arg;
    int sock = ci ? ci->sock : -1;
    char server_ip[INET_ADDRSTRLEN] = "unknown";
    int server_port = 0;

    if (ci) {
        inet_ntop(AF_INET, &ci->addr.sin_addr, server_ip, sizeof(server_ip));
        server_port = ntohs(ci->addr.sin_port);
    }
    free(ci);

    if (sock < 0) {
        nm_log("ERROR: Invalid socket in server_thread");
        return NULL;
    }

    nm_log("=== Storage Server Thread Started ===");
    nm_log("SS connection from %s:%d on socket %d", server_ip, server_port, sock);

    while (1) {
        nm_log("Waiting for message from SS...");

        void* message = NULL;
        MessageType type = MSG_UNKNOWN;

        type = receive_message(sock, &message);

        if (type == MSG_UNKNOWN) {
            nm_log("Failed to receive message (type=UNKNOWN)");
            if (message) {
                nm_log("Freeing message buffer");
                free(message);
            }
            nm_log("SS disconnected: %s:%d (failed to receive message)", server_ip, server_port);
            break;
        }

        nm_log("Received message: type=%d (%s)", type,
               type == MSG_SS_REGISTER ? "REGISTER" :
               type == MSG_SS_REGISTER_INIT ? "REGISTER_INIT" :
               type == MSG_SS_HEARTBEAT ? "HEARTBEAT" :
               type == MSG_SS_FILE_CREATED ? "FILE_CREATED" :
               type == MSG_SS_FILE_DELETED ? "FILE_DELETED" :
               type == MSG_SS_FILE_UPDATED ? "FILE_UPDATED" :
               type == MSG_PING ? "PING" : "OTHER");

        int result = 0;

        switch (type) {
            case MSG_SS_REGISTER_INIT:
                nm_log("Processing chunked SS registration...");

                result = nm_handle_chunked_registration(sock, message);
                message = NULL;
                nm_log("Chunked registration result: %d", result);
                if (result < 0) {
                    nm_log("Chunked registration failed, closing connection");
                    close(sock);
                    return NULL;
                }
                nm_log("SS registered with ID %d via chunked protocol", result);
                nm_log("Keeping connection alive for heartbeats and commands...");

                break;

            case MSG_SS_REGISTER:
                nm_log("Processing SS registration...");
                result = handle_ss_registration(sock, (SSRegistrationMsg*)message);
                nm_log("Registration result: %d", result);
                break;

            case MSG_SS_HEARTBEAT:
                nm_log("Processing SS heartbeat...");
                result = handle_ss_heartbeat((HeartbeatMsg*)message);
                if (result == 0) {
                    send_success_response_proto(sock, "Heartbeat received");
                }
                break;

            case MSG_SS_FILE_CREATED:
            case MSG_SS_FILE_DELETED:
            case MSG_SS_FILE_UPDATED:
                nm_log("Processing file notification...");
                result = handle_file_notification((FileOperationMsg*)message, type);
                if (result == 0) {
                    send_success_response_proto(sock, "Notification received");
                }
                break;

            case MSG_PING:
                nm_log("Processing PING...");
                send_success_response_proto(sock, "PONG");
                break;

            default:
                nm_log("WARNING: Unknown message type %d from SS", type);
                send_error_response_proto(sock, STATUS_BAD_REQUEST, "Unknown message");
                break;
        }

        nm_log("Freeing message buffer");
        if (message) {
            free(message);
        }

        if (type == MSG_SS_REGISTER && result < 0) {
            nm_log("Registration failed, closing connection");
            break;
        }

        nm_log("Ready for next message from SS");
    }

    nm_log("=== Closing SS Thread ===");
    nm_log("Closing socket %d from %s:%d", sock, server_ip, server_port);
    close(sock);
    nm_log("SS thread terminated");

    return NULL;
}
