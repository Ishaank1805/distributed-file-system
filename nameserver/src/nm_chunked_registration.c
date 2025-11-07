#include "nm.h"
#include "filemeta.h"
#include <stdlib.h>
#include <string.h>

#ifndef CHUNK_SIZE
#define CHUNK_SIZE 100
#endif

#ifndef MAX_FILENAME_LEN
#define MAX_FILENAME_LEN 256
#endif

typedef struct {
    MessageHeader header;
    int ss_id;
    char ip_address[16];
    int client_port;
    int nm_port;
    int total_file_count;
} SSRegistrationInitMsg;

typedef struct {
    MessageHeader header;
    int chunk_number;
    int file_count;
    int is_last_chunk;
    char files[CHUNK_SIZE][MAX_FILENAME_LEN];
} FileListChunkMsg;

typedef struct {
    MessageHeader header;
    int total_files_sent;
} SSRegistrationCompleteMsg;

typedef struct {
    MessageHeader header;
    int expected_file_count;
    StatusCode status;
    char message[256];
} NMReadyForFilesMsg;

typedef struct {
    MessageHeader header;
    int chunk_number;
    int files_received;
    StatusCode status;
} NMChunkAckMsg;

typedef struct {
    MessageHeader header;
    int assigned_ss_id;
    int total_files_received;
    StatusCode status;
    char message[256];
} NMFinalRegisterAckMsg;

extern StorageServerInfo g_servers[];
extern int g_server_count;
extern pthread_mutex_t g_lock;

int nm_handle_chunked_registration(int ss_socket, void* init_msg_ptr) {
    nm_log("Starting chunked registration handler...");

    SSRegistrationInitMsg* init_msg = NULL;

    if (init_msg_ptr == NULL) {
        nm_log("Step 1: Waiting for REGISTER_INIT...");

        MessageType init_type = receive_message(ss_socket, &init_msg_ptr);

        if (init_type != MSG_SS_REGISTER_INIT) {
            nm_log("Expected REGISTER_INIT, got type %d", init_type);
            if (init_msg_ptr) free(init_msg_ptr);
            return -1;
        }
    } else {
        nm_log("Step 1: Using already-received REGISTER_INIT...");
    }

    init_msg = (SSRegistrationInitMsg*)init_msg_ptr;

    nm_log("Received REGISTER_INIT:");
    nm_log("  SS ID: %d", init_msg->ss_id);
    nm_log("  IP: %s", init_msg->ip_address);
    nm_log("  Client Port: %d", init_msg->client_port);
    nm_log("  NM Port: %d", init_msg->nm_port);
    nm_log("  Total Files: %d", init_msg->total_file_count);

    int total_expected = init_msg->total_file_count;
    char ip[16];
    int client_port = init_msg->client_port;
    int nm_port = init_msg->nm_port;
    strncpy(ip, init_msg->ip_address, sizeof(ip));

    free(init_msg_ptr);

    nm_log("Step 2: Sending READY_FOR_FILES...");

    NMReadyForFilesMsg ready_msg;
    memset(&ready_msg, 0, sizeof(ready_msg));

    init_message_header(&ready_msg.header, MSG_NM_READY_FOR_FILES, "nameserver");
    ready_msg.expected_file_count = total_expected;
    ready_msg.status = STATUS_OK;
    strncpy(ready_msg.message, "Ready to receive file list", sizeof(ready_msg.message));

    if (send_message(ss_socket, &ready_msg, MSG_NM_READY_FOR_FILES) < 0) {
        nm_log("Failed to send READY_FOR_FILES");
        return -1;
    }

    char** file_list = malloc(total_expected * sizeof(char*));
    if (!file_list) {
        nm_log("Failed to allocate memory for file list");
        return -1;
    }

    int total_received = 0;
    int chunk_num = 0;

    if (total_expected > 0) {
        while (1) {
            nm_log("Step %d: Waiting for FILE_CHUNK %d...", 3 + chunk_num * 2, chunk_num);

            void* chunk_msg_ptr = NULL;
            MessageType chunk_type = receive_message(ss_socket, &chunk_msg_ptr);

            if (chunk_type != MSG_SS_FILE_CHUNK) {
                nm_log("Expected FILE_CHUNK, got type %d", chunk_type);
                if (chunk_msg_ptr) free(chunk_msg_ptr);
                goto cleanup;
            }

        FileListChunkMsg* chunk = (FileListChunkMsg*)chunk_msg_ptr;

        if (chunk->chunk_number != chunk_num) {
            nm_log("Chunk number mismatch: expected %d, got %d", 
                   chunk_num, chunk->chunk_number);
            free(chunk_msg_ptr);
            goto cleanup;
        }

        nm_log("Received chunk %d: %d files, is_last=%d", 
               chunk->chunk_number, chunk->file_count, chunk->is_last_chunk);

        for (int i = 0; i < chunk->file_count; i++) {
            if (total_received >= total_expected) {
                nm_log("ERROR: Received more files than expected!");
                free(chunk_msg_ptr);
                goto cleanup;
            }

            file_list[total_received] = strdup(chunk->files[i]);
            if (!file_list[total_received]) {
                nm_log("Failed to allocate memory for filename");
                free(chunk_msg_ptr);
                goto cleanup;
            }

            total_received++;
        }

        int is_last = chunk->is_last_chunk;
        free(chunk_msg_ptr);

        nm_log("Sending CHUNK_ACK for chunk %d...", chunk_num);

        NMChunkAckMsg ack_msg;
        memset(&ack_msg, 0, sizeof(ack_msg));

        init_message_header(&ack_msg.header, MSG_NM_CHUNK_ACK, "nameserver");
        ack_msg.chunk_number = chunk_num;
        ack_msg.files_received = total_received;
        ack_msg.status = STATUS_OK;

        if (send_message(ss_socket, &ack_msg, MSG_NM_CHUNK_ACK) < 0) {
            nm_log("Failed to send CHUNK_ACK");
            goto cleanup;
        }

        nm_log("CHUNK_ACK sent (total received: %d/%d)", total_received, total_expected);

        chunk_num++;

        if (is_last) {
            nm_log("Last chunk received");
            break;
        }
    }
    } else {
        nm_log("No files to receive (total_expected = 0), skipping to REGISTER_COMPLETE");
    }

    nm_log("Step 7: Waiting for REGISTER_COMPLETE...");

    void* complete_msg_ptr = NULL;
    MessageType complete_type = receive_message(ss_socket, &complete_msg_ptr);

    if (complete_type != MSG_SS_REGISTER_COMPLETE) {
        nm_log("Expected REGISTER_COMPLETE, got type %d", complete_type);
        if (complete_msg_ptr) free(complete_msg_ptr);
        goto cleanup;
    }

    SSRegistrationCompleteMsg* complete = (SSRegistrationCompleteMsg*)complete_msg_ptr;

    if (complete->total_files_sent != total_received) {
        nm_log("File count mismatch: SS says %d, NM has %d", 
               complete->total_files_sent, total_received);
        free(complete_msg_ptr);
        goto cleanup;
    }

    nm_log("Received REGISTER_COMPLETE: %d files confirmed", total_received);
    free(complete_msg_ptr);

    pthread_mutex_lock(&g_lock);

    int assigned_id = g_server_count;

    if (assigned_id >= MAX_STORAGE_SERVERS) {
        pthread_mutex_unlock(&g_lock);
        nm_log("Maximum storage servers reached");
        goto cleanup;
    }

    StorageServerInfo* s = &g_servers[assigned_id];
    memset(s, 0, sizeof(StorageServerInfo));

    s->id = assigned_id;
    strncpy(s->ip, ip, sizeof(s->ip));
    s->client_port = client_port;
    s->nm_port = nm_port;
    s->alive = 1;
    s->registered_at = time(NULL);
    s->last_heartbeat = time(NULL);
    s->file_count = total_received;

    if (total_received > 0) {
        s->files = malloc(total_received * sizeof(char*));
        if (s->files) {
            for (int i = 0; i < total_received; i++) {
                s->files[i] = file_list[i];
                file_list[i] = NULL;
            }
        }
    }

    pthread_mutex_init(&s->lock, NULL);

    g_server_count++;

    pthread_mutex_unlock(&g_lock);

    nm_log("SS registered with ID %d (%d files)", assigned_id, total_received);

    for (int i = 0; i < total_received; i++) {
        if (!s->files || !s->files[i]) continue;

        const char* filename = s->files[i];
        FileMeta* existing = filemeta_find(filename);

        if (existing) {

            existing->ss_id = assigned_id;
            existing->last_accessed = time(NULL);
            nm_log("Updated FileMeta for '%s' (SS %d, owner: %s)", 
                   filename, assigned_id, existing->owner);
        } else {

            FileMeta* fm = filemeta_create(filename, "system", assigned_id);
            if (fm) {
                nm_log("Created FileMeta for '%s' (SS %d, owner: system)", filename, assigned_id);
            } else {
                nm_log("WARNING: Failed to create FileMeta for '%s'", filename);
            }
        }
    }

    nm_log("Step 8: Sending FINAL_ACK...");

    NMFinalRegisterAckMsg final_msg;
    memset(&final_msg, 0, sizeof(final_msg));

    init_message_header(&final_msg.header, MSG_NM_REGISTER_FINAL_ACK, "nameserver");
    final_msg.assigned_ss_id = assigned_id;
    final_msg.total_files_received = total_received;
    final_msg.status = STATUS_OK;
    strncpy(final_msg.message, "Registration successful", sizeof(final_msg.message));

    if (send_message(ss_socket, &final_msg, MSG_NM_REGISTER_FINAL_ACK) < 0) {
        nm_log("Failed to send FINAL_ACK");

    }

    nm_log("✓ Chunked registration complete: SS %d with %d files", 
           assigned_id, total_received);

    for (int i = 0; i < total_expected; i++) {
        if (file_list[i]) free(file_list[i]);
    }
    free(file_list);

    filemeta_mark_dirty();

    return assigned_id;

cleanup:

    if (file_list) {
        for (int i = 0; i < total_received; i++) {
            if (file_list[i]) free(file_list[i]);
        }
        free(file_list);
    }
    return -1;
}
