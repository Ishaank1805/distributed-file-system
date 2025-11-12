#include "ss_protocol.h"
#include "ss_logging.h"
#include "ss_persistence.h"
#include "ss_nm_client.h"
#include <string.h>
#include <stdlib.h>

int nm_client_register_chunked(int nm_socket, int ss_id, const char* ip, 
                               int client_port, int nm_port) {
    log_info("Starting CHUNKED registration with Name Server...");

    int total_files = 0;
    char** files = persistence_list_files(&total_files);

    if (!files && total_files > 0) {
        log_error("Failed to get file list");
        return -1;
    }

    log_info("Total files to register: %d", total_files);

    SSRegistrationInitMsg init_msg;
    memset(&init_msg, 0, sizeof(init_msg));

    init_message_header(&init_msg.header, MSG_SS_REGISTER_INIT, "storage_server");
    init_msg.ss_id = ss_id;
    safe_strncpy(init_msg.ip_address, ip, sizeof(init_msg.ip_address));
    init_msg.client_port = client_port;
    init_msg.nm_port = nm_port;
    init_msg.total_file_count = total_files;

    log_info("Step 1: Sending REGISTER_INIT (total_files=%d)", total_files);

    if (send_message(nm_socket, &init_msg, MSG_SS_REGISTER_INIT) < 0) {
        log_error("Failed to send REGISTER_INIT");
        goto cleanup_files;
    }

    log_info("Step 2: Waiting for READY_FOR_FILES...");

    void* ready_msg = NULL;
    MessageType ready_type = receive_message(nm_socket, &ready_msg);

    if (ready_type != MSG_NM_READY_FOR_FILES) {
        log_error("Expected READY_FOR_FILES, got type %d", ready_type);
        if (ready_msg) free(ready_msg);
        goto cleanup_files;
    }

    NMReadyForFilesMsg* ready = (NMReadyForFilesMsg*)ready_msg;
    log_info("NM ready to receive %d files", ready->expected_file_count);
    free(ready_msg);

    int files_sent = 0;
    int chunk_num = 0;

    while (files_sent < total_files) {
        int chunk_count = (total_files - files_sent > CHUNK_SIZE) ? 
                         CHUNK_SIZE : (total_files - files_sent);
        int is_last = (files_sent + chunk_count >= total_files);

        log_info("Step %d: Sending chunk %d (%d files, is_last=%d)", 
                3 + chunk_num * 2, chunk_num, chunk_count, is_last);

        FileListChunkMsg chunk_msg;
        memset(&chunk_msg, 0, sizeof(chunk_msg));

        init_message_header(&chunk_msg.header, MSG_SS_FILE_CHUNK, "storage_server");
        chunk_msg.chunk_number = chunk_num;
        chunk_msg.file_count = chunk_count;
        chunk_msg.is_last_chunk = is_last;

        for (int i = 0; i < chunk_count; i++) {
            safe_strncpy(chunk_msg.files[i], files[files_sent + i], MAX_FILENAME_LEN);
        }

        if (send_message(nm_socket, &chunk_msg, MSG_SS_FILE_CHUNK) < 0) {
            log_error("Failed to send chunk %d", chunk_num);
            goto cleanup_files;
        }

        log_info("  Chunk %d sent (%d files)", chunk_num, chunk_count);

        void* ack_msg = NULL;
        MessageType ack_type = receive_message(nm_socket, &ack_msg);

        if (ack_type != MSG_NM_CHUNK_ACK) {
            log_error("Expected CHUNK_ACK, got type %d", ack_type);
            if (ack_msg) free(ack_msg);
            goto cleanup_files;
        }

        NMChunkAckMsg* ack = (NMChunkAckMsg*)ack_msg;

        if (ack->chunk_number != chunk_num) {
            log_error("Chunk number mismatch: sent %d, ack %d", 
                     chunk_num, ack->chunk_number);
            free(ack_msg);
            goto cleanup_files;
        }

        log_info("  Chunk %d ACK received (NM has %d files total)", 
                chunk_num, ack->files_received);

        free(ack_msg);

        files_sent += chunk_count;
        chunk_num++;
    }

    log_info("All chunks sent (%d files in %d chunks)", files_sent, chunk_num);

    log_info("Step 7: Sending REGISTER_COMPLETE...");

    SSRegistrationCompleteMsg complete_msg;
    memset(&complete_msg, 0, sizeof(complete_msg));

    init_message_header(&complete_msg.header, MSG_SS_REGISTER_COMPLETE, "storage_server");
    complete_msg.total_files_sent = files_sent;

    if (send_message(nm_socket, &complete_msg, MSG_SS_REGISTER_COMPLETE) < 0) {
        log_error("Failed to send REGISTER_COMPLETE");
        goto cleanup_files;
    }

    log_info("Step 8: Waiting for FINAL_ACK...");

    void* final_msg = NULL;
    MessageType final_type = receive_message(nm_socket, &final_msg);

    if (final_type != MSG_NM_REGISTER_FINAL_ACK) {
        log_error("Expected FINAL_ACK, got type %d", final_type);
        if (final_msg) free(final_msg);
        goto cleanup_files;
    }

    NMFinalRegisterAckMsg* final_ack = (NMFinalRegisterAckMsg*)final_msg;

    if (final_ack->total_files_received != files_sent) {
        log_error("File count mismatch: sent %d, NM received %d", 
                 files_sent, final_ack->total_files_received);
        free(final_msg);
        goto cleanup_files;
    }

    int assigned_id = final_ack->assigned_ss_id;
    log_info("✓ Registration COMPLETE: Assigned SS ID = %d", assigned_id);
    log_info("✓ NM confirmed receipt of %d files", final_ack->total_files_received);

    free(final_msg);

    for (int i = 0; i < total_files; i++) {
        free(files[i]);
    }
    free(files);

    return assigned_id;

cleanup_files:
    if (files) {
        for (int i = 0; i < total_files; i++) {
            if (files[i]) free(files[i]);
        }
        free(files);
    }
    return -1;
}
