 #include "ss_file_ops.h"
 #include "ss_persistence.h"
 #include "ss_logging.h"
#include "ss_write.h"
#include "ss_replication.h"
#include "ss_nm_client.h"

 #include <ctype.h>

 static FileOpsStats g_file_ops_stats = {0};
 static pthread_mutex_t g_stats_lock = PTHREAD_MUTEX_INITIALIZER;
 static bool g_file_ops_initialized = false;

 int file_ops_init(void) {
     if (g_file_ops_initialized) {
         log_warning("File operations already initialized");
         return 0;
     }

     pthread_mutex_init(&g_stats_lock, NULL);
     file_ops_reset_stats();

     g_file_ops_initialized = true;
     log_info("File operations initialized");

     return 0;
 }

 void file_ops_shutdown(void) {
     if (!g_file_ops_initialized) {
         return;
     }

     file_ops_print_stats();

     g_file_ops_initialized = false;
     log_info("File operations shutdown");
 }

 static void record_create_success(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_file_ops_stats.creates++;
     g_file_ops_stats.last_create = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_create_failure(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_file_ops_stats.failed_creates++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_read_success(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_file_ops_stats.reads++;
     g_file_ops_stats.last_read = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_read_failure(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_file_ops_stats.failed_reads++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_delete_success(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_file_ops_stats.deletes++;
     g_file_ops_stats.last_delete = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_delete_failure(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_file_ops_stats.failed_deletes++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 int handle_create_file(int socket_fd, const char* filename, const char* username) {
     if (!filename || !username) {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_PARAMETER, 
                              "Missing filename or username");
     }

     log_request("client", 0, username, "CREATE", filename);

     if (!validate_filename(filename)) {
         record_create_failure();
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_FILENAME, 
                              "Invalid filename format");
     }

     if (!validate_username(username)) {
         record_create_failure();
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_USERNAME, 
                              "Invalid username format");
     }

     if (persistence_file_exists(filename)) {
         record_create_failure();
         log_error_with_context("CREATE", filename, username, "File already exists");
         SEND_ERROR_AND_RETURN(socket_fd, ERR_FILE_ALREADY_EXISTS, 
                              "File already exists");
     }

     ErrorCode result = persistence_create_file(filename, username);

     if (result != ERR_SUCCESS) {
         record_create_failure();
         log_error_with_context("CREATE", filename, username, error_get_message(result));
         return send_error_response(socket_fd, error_code_to_status(result), 
                                    error_get_message(result));
     }

     record_create_success();
     log_file_operation("CREATE", filename, username, true);

     nm_client_notify_file_created(filename, username);

     if (replication_is_enabled()) {
         log_info("Replicating newly created file %s to backups", filename);

         ErrorCode repl_result = replication_replicate_create(filename, username);

         if (repl_result == ERR_SUCCESS) {
             log_info("File %s replicated to backup servers", filename);
         } else {
             log_warning("Failed to replicate %s to backups (will sync later)", filename);
         }
     }

     return send_success_response(socket_fd, SUCCESS_MSG_FILE_CREATED);
 }

 ErrorCode file_ops_create_from_nm(const FileOperationMsg* msg) {
     if (!msg) {
         return ERR_INVALID_PARAMETER;
     }

     log_info("Creating file from NM request: %s", msg->filename);

     char owner[MAX_USERNAME_LEN] = "system";

     const char* owner_key = strstr(msg->parameters, "\"owner\"");
     if (owner_key) {
         const char* owner_value = strchr(owner_key, ':');
         if (owner_value) {
             owner_value++;

             while (*owner_value && (isspace(*owner_value) || *owner_value == '"')) {
                 owner_value++;
             }

             int i = 0;
             while (*owner_value && *owner_value != '"' && 
                    !isspace(*owner_value) && i < MAX_USERNAME_LEN - 1) {
                 owner[i++] = *owner_value++;
             }
             owner[i] = '\0';
         }
     }

    ErrorCode result = persistence_create_file(msg->filename, owner);

    if (result == ERR_SUCCESS) {
        record_create_success();
    } else {
        record_create_failure();
    }

    return result;
}

ErrorCode file_ops_handle_acl_update(const NMACLUpdateMsg* msg) {
    if (!msg) {
        return ERR_INVALID_PARAMETER;
    }

    log_info("Handling ACL update from NM: file=%s, user=%s, access=%d, add=%d",
             msg->filename, msg->username, msg->access, msg->is_add);

    if (!validate_filename(msg->filename)) {
        log_error("Invalid filename in ACL update: %s", msg->filename);
        return ERR_INVALID_FILENAME;
    }

    if (!persistence_file_exists(msg->filename)) {
        log_error("File not found for ACL update: %s", msg->filename);
        return ERR_FILE_NOT_FOUND;
    }

    FileMetadata metadata;
    ErrorCode result = persistence_load_metadata(msg->filename, &metadata);
    if (result != ERR_SUCCESS) {
        log_error("Failed to load metadata for ACL update: %s", msg->filename);
        return result;
    }

    if (msg->is_add) {

        int existing_idx = -1;

        for (int i = 0; i < metadata.acl_count; i++) {
            if (strcmp(metadata.acl[i].username, msg->username) == 0) {
                existing_idx = i;
                break;
            }
        }

        if (existing_idx >= 0) {

            metadata.acl[existing_idx].access = msg->access;
            log_info("Updated ACL entry for %s on %s: access=%d",
                     msg->username, msg->filename, msg->access);
        } else {

            if (metadata.acl_count >= MAX_ACL_ENTRIES) {
                log_error("ACL full for file %s (max %d entries)", 
                         msg->filename, MAX_ACL_ENTRIES);
                return ERR_PERMISSION_DENIED;
            }

            safe_strncpy(metadata.acl[metadata.acl_count].username, 
                        msg->username, MAX_USERNAME_LEN);
            metadata.acl[metadata.acl_count].access = msg->access;
            metadata.acl_count++;

            log_info("Added ACL entry for %s on %s: access=%d",
                     msg->username, msg->filename, msg->access);
        }
    } else {

        int found_idx = -1;

        for (int i = 0; i < metadata.acl_count; i++) {
            if (strcmp(metadata.acl[i].username, msg->username) == 0) {
                found_idx = i;
                break;
            }
        }

        if (found_idx >= 0) {

            for (int i = found_idx; i < metadata.acl_count - 1; i++) {
                metadata.acl[i] = metadata.acl[i + 1];
            }
            metadata.acl_count--;

            log_info("Removed ACL entry for %s on %s",
                     msg->username, msg->filename);
        } else {
            log_warning("ACL entry not found for removal: %s on %s",
                       msg->username, msg->filename);

        }
    }

    result = persistence_save_metadata(&metadata);
    if (result != ERR_SUCCESS) {
        log_error("Failed to save metadata after ACL update: %s", msg->filename);
        return result;
    }

    log_info("ACL updated successfully for %s", msg->filename);
    return ERR_SUCCESS;
}

 int handle_read_file(int socket_fd, const char* filename, const char* username) {
     if (!filename || !username) {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_PARAMETER, 
                              "Missing filename or username");
     }

     log_request("client", 0, username, "READ", filename);

     if (!validate_filename(filename)) {
         record_read_failure();
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_FILENAME, 
                              "Invalid filename format");
     }

     if (!persistence_file_exists(filename)) {
         record_read_failure();
         log_error_with_context("READ", filename, username, "File not found");
         SEND_ERROR_AND_RETURN(socket_fd, ERR_FILE_NOT_FOUND, 
                              "File not found");
     }

     FileMetadata metadata;
     ErrorCode result = persistence_load_metadata(filename, &metadata);
     if (result != ERR_SUCCESS) {
         record_read_failure();
         log_error_with_context("READ", filename, username, "Failed to load metadata");
         return send_error_response(socket_fd, error_code_to_status(result), 
                                    error_get_message(result));
     }

     size_t content_size;
     char* content = persistence_read_file(filename, &content_size);
     if (!content) {
         record_read_failure();
         log_error_with_context("READ", filename, username, "Failed to read file");
         SEND_ERROR_AND_RETURN(socket_fd, ERR_FILE_READ_FAILED, 
                              "Failed to read file content");
     }

     int send_result = send_data_response(socket_fd, STATUS_OK, 
                                          "File content retrieved",
                                          content, content_size);

     free(content);

     if (send_result >= 0) {
         record_read_success();
         log_file_operation("READ", filename, username, true);
     } else {
         record_read_failure();
         log_file_operation("READ", filename, username, false);
     }

     return send_result;
 }

 ErrorCode file_ops_read_content(const char* filename, char** content, size_t* size) {
     if (!filename || !content || !size) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     if (!persistence_file_exists(filename)) {
         return ERR_FILE_NOT_FOUND;
     }

     *content = persistence_read_file(filename, size);
     if (!*content) {
         return ERR_FILE_READ_FAILED;
     }

     return ERR_SUCCESS;
 }

 ErrorCode file_ops_get_info(const char* filename, FileMetadata* metadata) {
     if (!filename || !metadata) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     if (!persistence_file_exists(filename)) {
         return ERR_FILE_NOT_FOUND;
     }

     return persistence_load_metadata(filename, metadata);
 }

 int handle_delete_file(int socket_fd, const char* filename, const char* username) {
     if (!filename || !username) {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_PARAMETER, 
                              "Missing filename or username");
     }

     log_request("client", 0, username, "DELETE", filename);

     if (!validate_filename(filename)) {
         record_delete_failure();
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_FILENAME, 
                              "Invalid filename format");
     }

     if (!persistence_file_exists(filename)) {
         record_delete_failure();
         log_error_with_context("DELETE", filename, username, "File not found");
         SEND_ERROR_AND_RETURN(socket_fd, ERR_FILE_NOT_FOUND, 
                              "File not found");
     }

     FileMetadata metadata;
     ErrorCode load_result = persistence_load_metadata(filename, &metadata);
     if (load_result == ERR_SUCCESS) {
         if (strcmp(metadata.owner, username) != 0) {
             record_delete_failure();
             log_error_with_context("DELETE", filename, username, "Not file owner");
             SEND_ERROR_AND_RETURN(socket_fd, ERR_NOT_OWNER, 
                                  "Only file owner can delete");
         }
     }

     if (write_ops_has_active_sessions(filename)) {
         record_delete_failure();
         log_error_with_context("DELETE", filename, username, 
                               "File has active write sessions");
         SEND_ERROR_AND_RETURN(socket_fd, ERR_FILE_LOCKED, 
                              "Cannot delete file with active write sessions");
     }

     ErrorCode result = persistence_delete_file(filename);

     if (result != ERR_SUCCESS) {
         record_delete_failure();
         log_error_with_context("DELETE", filename, username, error_get_message(result));
         return send_error_response(socket_fd, error_code_to_status(result), 
                                    error_get_message(result));
     }

     record_delete_success();
     log_file_operation("DELETE", filename, username, true);

     nm_client_notify_file_deleted(filename);

     if (replication_is_enabled()) {
         log_info("Replicating file deletion of %s to backups", filename);

         ErrorCode repl_result = replication_replicate_delete(filename);

         if (repl_result == ERR_SUCCESS) {
             log_info("File %s deletion replicated to backup servers", filename);
         } else {
             log_warning("Failed to replicate deletion of %s to backups", filename);
         }
     }

     return send_success_response(socket_fd, SUCCESS_MSG_FILE_DELETED);
 }

 ErrorCode file_ops_delete_from_nm(const FileOperationMsg* msg) {
     if (!msg) {
         return ERR_INVALID_PARAMETER;
     }

     log_info("Deleting file from NM request: %s", msg->filename);

     ErrorCode result = persistence_delete_file(msg->filename);

     if (result == ERR_SUCCESS) {
         record_delete_success();
     } else {
         record_delete_failure();
     }

     return result;
 }

 ErrorCode file_ops_list_all(char*** files, int* count) {
     if (!files || !count) {
         return ERR_INVALID_PARAMETER;
     }

     *files = persistence_list_files(count);
     if (!*files && *count > 0) {
         return ERR_INTERNAL_ERROR;
     }

     return ERR_SUCCESS;
 }

 ErrorCode file_ops_get_files_for_registration(SSRegistrationMsg* msg) {
     if (!msg) {
         return ERR_INVALID_PARAMETER;
     }

     int file_count;
     char** files = persistence_list_files(&file_count);

     if (!files) {
         msg->file_count = 0;
         return ERR_SUCCESS;
     }

     msg->file_count = MIN(file_count, MAX_FILES);
     for (int i = 0; i < msg->file_count; i++) {
         safe_strncpy(msg->files[i], files[i], MAX_FILENAME_LEN);
     }

     for (int i = 0; i < file_count; i++) {
         free(files[i]);
     }
     free(files);

     log_info("Prepared %d files for registration", msg->file_count);

     return ERR_SUCCESS;
 }

 bool file_ops_exists(const char* filename) {
     if (!filename || !validate_filename(filename)) {
         return false;
     }

     return persistence_file_exists(filename);
 }

 bool file_ops_validate_access(const char* filename, const char* username, 
                                AccessType access_type) {
    (void)access_type;
     if (!filename || !username) {
         return false;
     }

     if (!persistence_file_exists(filename)) {
         return false;
     }

     FileMetadata metadata;
     if (persistence_load_metadata(filename, &metadata) != ERR_SUCCESS) {
         return false;
     }

     if (strcmp(metadata.owner, username) == 0) {
         return true;
     }

     return false;
 }

 bool file_ops_is_owner(const char* filename, const char* username) {
     if (!filename || !username) {
         return false;
     }

     FileMetadata metadata;
     if (persistence_load_metadata(filename, &metadata) != ERR_SUCCESS) {
         return false;
     }

     return strcmp(metadata.owner, username) == 0;
 }

 ErrorCode file_ops_parse_sentences(const char* content, char*** sentences, int* count) {
     if (!content || !sentences || !count) {
         return ERR_INVALID_PARAMETER;
     }

     *sentences = NULL;
     *count = 0;

     size_t content_len = strlen(content);
     if (content_len == 0) {
         return ERR_SUCCESS;
     }

     int sentence_count = 0;
     for (size_t i = 0; i < content_len; i++) {
         if (content[i] == '.' || content[i] == '!' || content[i] == '?') {
             sentence_count++;
         }
     }

     if (sentence_count == 0) {
         sentence_count = 1;
     }

     char** sent_array = malloc(sentence_count * sizeof(char*));
     if (!sent_array) {
         return ERR_OUT_OF_MEMORY;
     }

     int sent_idx = 0;
     size_t sent_start = 0;

     for (size_t i = 0; i < content_len; i++) {
         if (content[i] == '.' || content[i] == '!' || content[i] == '?') {

             size_t sent_len = i - sent_start + 1;

             char* sentence = malloc(sent_len + 1);
             if (!sentence) {

                 for (int j = 0; j < sent_idx; j++) {
                     free(sent_array[j]);
                 }
                 free(sent_array);
                 return ERR_OUT_OF_MEMORY;
             }

             memcpy(sentence, content + sent_start, sent_len);
             sentence[sent_len] = '\0';

             trim_whitespace(sentence);

             sent_array[sent_idx++] = sentence;
             sent_start = i + 1;

             while (sent_start < content_len && isspace(content[sent_start])) {
                 sent_start++;
             }
         }
     }

     if (sent_start < content_len) {
         size_t sent_len = content_len - sent_start;

         char* sentence = malloc(sent_len + 1);
         if (!sentence) {
             for (int j = 0; j < sent_idx; j++) {
                 free(sent_array[j]);
             }
             free(sent_array);
             return ERR_OUT_OF_MEMORY;
         }

         memcpy(sentence, content + sent_start, sent_len);
         sentence[sent_len] = '\0';
         trim_whitespace(sentence);

         if (strlen(sentence) > 0) {
             sent_array[sent_idx++] = sentence;
         } else {
             free(sentence);
         }
     }

     *sentences = sent_array;
     *count = sent_idx;

     return ERR_SUCCESS;
 }

 ErrorCode file_ops_parse_words(const char* sentence, char*** words, int* count) {
     if (!sentence || !words || !count) {
         return ERR_INVALID_PARAMETER;
     }

     *words = NULL;
     *count = 0;

     size_t sent_len = strlen(sentence);
     if (sent_len == 0) {
         return ERR_SUCCESS;
     }

     int word_count = 0;
     bool in_word = false;
     for (size_t i = 0; i < sent_len; i++) {
         if (isspace(sentence[i])) {
             in_word = false;
         } else {
             if (!in_word) {
                 word_count++;
                 in_word = true;
             }
         }
     }

     if (word_count == 0) {
         return ERR_SUCCESS;
     }

     char** word_array = malloc(word_count * sizeof(char*));
     if (!word_array) {
         return ERR_OUT_OF_MEMORY;
     }

     int word_idx = 0;
     size_t word_start = 0;
     in_word = false;

     for (size_t i = 0; i <= sent_len; i++) {
         if (i == sent_len || isspace(sentence[i])) {
             if (in_word) {

                 size_t word_len = i - word_start;

                 char* word = malloc(word_len + 1);
                 if (!word) {

                     for (int j = 0; j < word_idx; j++) {
                         free(word_array[j]);
                     }
                     free(word_array);
                     return ERR_OUT_OF_MEMORY;
                 }

                 memcpy(word, sentence + word_start, word_len);
                 word[word_len] = '\0';

                 word_array[word_idx++] = word;
                 in_word = false;
             }
         } else {
             if (!in_word) {
                 word_start = i;
                 in_word = true;
             }
         }
     }

     *words = word_array;
     *count = word_idx;

     return ERR_SUCCESS;
 }

 char* file_ops_reconstruct_content(char** sentences, int count) {
     if (!sentences || count <= 0) {
         return NULL;
     }

     size_t total_size = 0;
     for (int i = 0; i < count; i++) {
         if (sentences[i]) {
             total_size += strlen(sentences[i]);
             if (i < count - 1) {
                 total_size += 1;
             }
         }
     }

     char* content = malloc(total_size + 1);
     if (!content) {
         return NULL;
     }

     size_t offset = 0;
     for (int i = 0; i < count; i++) {
         if (sentences[i]) {
             size_t len = strlen(sentences[i]);
             memcpy(content + offset, sentences[i], len);
             offset += len;

             if (i < count - 1) {
                 content[offset++] = ' ';
             }
         }
     }
     content[offset] = '\0';

     return content;
 }

 char* file_ops_format_info(const FileMetadata* metadata) {
     if (!metadata) {
         return NULL;
     }

     size_t buf_size = 1024;
     char* info = malloc(buf_size);
     if (!info) {
         return NULL;
     }

     char created_str[64], modified_str[64], accessed_str[64];
     strftime(created_str, sizeof(created_str), "%Y-%m-%d %H:%M:%S", 
              localtime(&metadata->created));
     strftime(modified_str, sizeof(modified_str), "%Y-%m-%d %H:%M:%S", 
              localtime(&metadata->modified));
     strftime(accessed_str, sizeof(accessed_str), "%Y-%m-%d %H:%M:%S", 
              localtime(&metadata->last_accessed));

     snprintf(info, buf_size,
              "File: %s\n"
              "Owner: %s\n"
              "Created: %s\n"
              "Last Modified: %s\n"
              "Last Accessed: %s\n"
              "Size: %zu bytes\n"
              "Words: %d\n"
              "Characters: %d\n"
              "Sentences: %d\n"
              "Storage Path: %s",
              metadata->filename,
              metadata->owner,
              created_str,
              modified_str,
              accessed_str,
              metadata->size,
              metadata->word_count,
              metadata->char_count,
              metadata->sentence_count,
              metadata->storage_path);

     return info;
 }

 void file_ops_calculate_stats(const char* content, int* word_count, 
                               int* char_count, int* sentence_count) {
     if (!content) {
         if (word_count) *word_count = 0;
         if (char_count) *char_count = 0;
         if (sentence_count) *sentence_count = 0;
         return;
     }

     if (char_count) {
         *char_count = count_characters(content);
     }

     if (word_count) {
         *word_count = count_words(content);
     }

     if (sentence_count) {
         int count = 0;
         for (const char* p = content; *p; p++) {
             if (*p == '.' || *p == '!' || *p == '?') {
                 count++;
             }
         }
         *sentence_count = count;
     }
 }

 FileOpsStats* file_ops_get_stats(void) {
     return &g_file_ops_stats;
 }

 void file_ops_reset_stats(void) {
     pthread_mutex_lock(&g_stats_lock);
     memset(&g_file_ops_stats, 0, sizeof(FileOpsStats));
     pthread_mutex_unlock(&g_stats_lock);
 }

 void file_ops_print_stats(void) {
     pthread_mutex_lock(&g_stats_lock);

     log_info("=== File Operations Statistics ===");
     log_info("Creates: %lu (failed: %lu)", 
              g_file_ops_stats.creates, g_file_ops_stats.failed_creates);
     log_info("Reads: %lu (failed: %lu)", 
              g_file_ops_stats.reads, g_file_ops_stats.failed_reads);
     log_info("Deletes: %lu (failed: %lu)", 
              g_file_ops_stats.deletes, g_file_ops_stats.failed_deletes);

     if (g_file_ops_stats.last_create > 0) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&g_file_ops_stats.last_create));
         log_info("Last Create: %s", time_str);
     }

     if (g_file_ops_stats.last_read > 0) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&g_file_ops_stats.last_read));
         log_info("Last Read: %s", time_str);
     }

     if (g_file_ops_stats.last_delete > 0) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&g_file_ops_stats.last_delete));
         log_info("Last Delete: %s", time_str);
     }

     pthread_mutex_unlock(&g_stats_lock);
 }
