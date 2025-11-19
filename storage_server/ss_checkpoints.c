 #include "ss_checkpoints.h"
 #include "ss_persistence.h"
 #include "ss_file_ops.h"
 #include "ss_logging.h"

 static CheckpointOpsStats g_checkpoint_stats = {0};
 static pthread_mutex_t g_stats_lock = PTHREAD_MUTEX_INITIALIZER;
 static pthread_mutex_t g_checkpoint_lock = PTHREAD_MUTEX_INITIALIZER;
 static bool g_checkpoint_ops_initialized = false;

 int checkpoint_ops_init(void) {
     if (g_checkpoint_ops_initialized) {
         log_warning("Checkpoint operations already initialized");
         return 0;
     }

     pthread_mutex_init(&g_stats_lock, NULL);
     pthread_mutex_init(&g_checkpoint_lock, NULL);
     checkpoint_ops_reset_stats();

     g_checkpoint_ops_initialized = true;
     log_info("Checkpoint operations initialized");

     return 0;
 }

 void checkpoint_ops_shutdown(void) {
     if (!g_checkpoint_ops_initialized) {
         return;
     }

     checkpoint_ops_print_stats();

     g_checkpoint_ops_initialized = false;
     log_info("Checkpoint operations shutdown");
 }

 static void record_checkpoint_created(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_checkpoint_stats.checkpoints_created++;
     g_checkpoint_stats.last_checkpoint = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_checkpoint_reverted(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_checkpoint_stats.checkpoints_reverted++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_checkpoint_viewed(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_checkpoint_stats.checkpoints_viewed++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_checkpoint_deleted(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_checkpoint_stats.checkpoints_deleted++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_checkpoint_failure(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_checkpoint_stats.checkpoint_failures++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 bool checkpoint_validate_tag(const char* tag) {
     return validate_checkpoint_tag(tag);
 }

 bool checkpoint_exists(const char* filename, const char* tag) {
     if (!filename || !tag) {
         return false;
     }

     char checkpoint_path[MAX_PATH_LEN];
     persistence_get_checkpoint_path(filename, tag, checkpoint_path, 
                                    sizeof(checkpoint_path));

     struct stat st;
     return stat(checkpoint_path, &st) == 0;
 }

 int checkpoint_count(const char* filename) {
     if (!filename) {
         return 0;
     }

     int count;
     char** tags = persistence_list_checkpoints(filename, &count);

     if (tags) {
         for (int i = 0; i < count; i++) {
             free(tags[i]);
         }
         free(tags);
     }

     return count;
 }

 bool checkpoint_at_limit(const char* filename) {
     return checkpoint_count(filename) >= MAX_CHECKPOINTS_PER_FILE;
 }

 ErrorCode checkpoint_create(const char* filename, const char* tag,
                             const char* username) {
     if (!filename || !tag || !username) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     if (!validate_checkpoint_tag(tag)) {
         return ERR_INVALID_CHECKPOINT_TAG;
     }

     pthread_mutex_lock(&g_checkpoint_lock);

     if (!persistence_file_exists(filename)) {
         pthread_mutex_unlock(&g_checkpoint_lock);
         return ERR_FILE_NOT_FOUND;
     }

     if (checkpoint_exists(filename, tag)) {
         pthread_mutex_unlock(&g_checkpoint_lock);
         log_warning("Checkpoint already exists: %s:%s", filename, tag);
         return ERR_CHECKPOINT_ALREADY_EXISTS;
     }

     if (checkpoint_at_limit(filename)) {
         pthread_mutex_unlock(&g_checkpoint_lock);
         log_warning("Checkpoint limit reached for %s", filename);
         return ERR_TOO_MANY_CHECKPOINTS;
     }

     size_t content_size;
     char* content = persistence_read_file(filename, &content_size);

     if (!content) {
         pthread_mutex_unlock(&g_checkpoint_lock);
         log_error("Failed to read file for checkpoint: %s", filename);
         return ERR_FILE_READ_FAILED;
     }

     ErrorCode result = persistence_save_checkpoint(filename, tag, content,
                                                    content_size, username);

     free(content);

     pthread_mutex_unlock(&g_checkpoint_lock);

     if (result == ERR_SUCCESS) {
         record_checkpoint_created();
         log_info("Checkpoint created: %s:%s by %s", filename, tag, username);
     } else {
         log_error("Failed to create checkpoint %s:%s: %s",
                  filename, tag, error_get_message(result));
     }

     return result;
 }

 ErrorCode checkpoint_get_content(const char* filename, const char* tag,
                                  char** content, size_t* size) {
     if (!filename || !tag || !content || !size) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     if (!validate_checkpoint_tag(tag)) {
         return ERR_INVALID_CHECKPOINT_TAG;
     }

     pthread_mutex_lock(&g_checkpoint_lock);

     if (!checkpoint_exists(filename, tag)) {
         pthread_mutex_unlock(&g_checkpoint_lock);
         return ERR_CHECKPOINT_NOT_FOUND;
     }

     *content = persistence_load_checkpoint(filename, tag, size);

     pthread_mutex_unlock(&g_checkpoint_lock);

     if (!*content) {
         log_error("Failed to load checkpoint content: %s:%s", filename, tag);
         return ERR_CHECKPOINT_FAILED;
     }

     return ERR_SUCCESS;
 }

 ErrorCode checkpoint_revert(const char* filename, const char* tag) {
     if (!filename || !tag) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     if (!validate_checkpoint_tag(tag)) {
         return ERR_INVALID_CHECKPOINT_TAG;
     }

     pthread_mutex_lock(&g_checkpoint_lock);

     if (!checkpoint_exists(filename, tag)) {
         pthread_mutex_unlock(&g_checkpoint_lock);
         return ERR_CHECKPOINT_NOT_FOUND;
     }

     size_t checkpoint_size;
     char* checkpoint_content = persistence_load_checkpoint(filename, tag,
                                                           &checkpoint_size);

     if (!checkpoint_content) {
         pthread_mutex_unlock(&g_checkpoint_lock);
         log_error("Failed to load checkpoint for revert: %s:%s", filename, tag);
         return ERR_CHECKPOINT_FAILED;
     }

     size_t current_size;
     char* current_content = persistence_read_file(filename, &current_size);
     if (current_content) {
         persistence_save_undo(filename, current_content, current_size, "checkpoint_revert");
         free(current_content);
     }

     ErrorCode result = persistence_write_file(filename, checkpoint_content,
                                              checkpoint_size);

     free(checkpoint_content);

     pthread_mutex_unlock(&g_checkpoint_lock);

     if (result == ERR_SUCCESS) {
         log_info("File reverted to checkpoint: %s:%s", filename, tag);
     } else {
         log_error("Failed to revert to checkpoint %s:%s: %s",
                  filename, tag, error_get_message(result));
     }

     return result;
 }

 ErrorCode checkpoint_delete(const char* filename, const char* tag) {
     if (!filename || !tag) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     if (!validate_checkpoint_tag(tag)) {
         return ERR_INVALID_CHECKPOINT_TAG;
     }

     pthread_mutex_lock(&g_checkpoint_lock);

     ErrorCode result = persistence_delete_checkpoint(filename, tag);

     pthread_mutex_unlock(&g_checkpoint_lock);

     if (result == ERR_SUCCESS) {
         record_checkpoint_deleted();
         log_info("Checkpoint deleted: %s:%s", filename, tag);
     }

     return result;
 }

 ErrorCode checkpoint_list(const char* filename, CheckpointListEntry** checkpoints,
                           int* count) {
     if (!filename || !checkpoints || !count) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     pthread_mutex_lock(&g_checkpoint_lock);

     char** tags = persistence_list_checkpoints(filename, count);

     if (!tags || *count == 0) {
         pthread_mutex_unlock(&g_checkpoint_lock);
         *checkpoints = NULL;
         *count = 0;
         return ERR_SUCCESS;
     }

     CheckpointListEntry* entries = malloc(*count * sizeof(CheckpointListEntry));
     if (!entries) {
         for (int i = 0; i < *count; i++) {
             free(tags[i]);
         }
         free(tags);
         pthread_mutex_unlock(&g_checkpoint_lock);
         return ERR_OUT_OF_MEMORY;
     }

     for (int i = 0; i < *count; i++) {
         memset(&entries[i], 0, sizeof(CheckpointListEntry));
         safe_strncpy(entries[i].tag, tags[i], MAX_CHECKPOINT_TAG_LEN);

         char checkpoint_path[MAX_PATH_LEN];
         persistence_get_checkpoint_path(filename, tags[i], checkpoint_path,
                                        sizeof(checkpoint_path));

         struct stat st;
         if (stat(checkpoint_path, &st) == 0) {
             entries[i].created = st.st_mtime;
             entries[i].size = st.st_size;
         }

         safe_strncpy(entries[i].created_by, "unknown", MAX_USERNAME_LEN);

         free(tags[i]);
     }

     free(tags);

     *checkpoints = entries;

     pthread_mutex_unlock(&g_checkpoint_lock);

     return ERR_SUCCESS;
 }

 ErrorCode checkpoint_get_info(const char* filename, const char* tag,
                               Checkpoint* info) {
     if (!filename || !tag || !info) {
         return ERR_INVALID_PARAMETER;
     }

     if (!checkpoint_exists(filename, tag)) {
         return ERR_CHECKPOINT_NOT_FOUND;
     }

     memset(info, 0, sizeof(Checkpoint));
     safe_strncpy(info->filename, filename, MAX_FILENAME_LEN);
     safe_strncpy(info->tag, tag, MAX_CHECKPOINT_TAG_LEN);

     char checkpoint_path[MAX_PATH_LEN];
     persistence_get_checkpoint_path(filename, tag, checkpoint_path,
                                    sizeof(checkpoint_path));

     struct stat st;
     if (stat(checkpoint_path, &st) == 0) {
         info->created = st.st_mtime;
         info->content_size = st.st_size;
     }

     size_t size;
     info->content = persistence_load_checkpoint(filename, tag, &size);

     if (!info->content) {
         return ERR_CHECKPOINT_FAILED;
     }

     return ERR_SUCCESS;
 }

 int handle_checkpoint_create(int socket_fd, const char* filename,
                              const char* tag, const char* username) {
     log_request("client", 0, username, "CHECKPOINT_CREATE", filename);

     ErrorCode result = checkpoint_create(filename, tag, username);

     if (result != ERR_SUCCESS) {
         record_checkpoint_failure();
         log_error_with_context("CHECKPOINT_CREATE", filename, username,
                               error_get_message(result));
         return send_error_response(socket_fd, error_code_to_status(result),
                                   error_get_message(result));
     }

     return send_success_response(socket_fd, SUCCESS_MSG_CHECKPOINT_CREATED);
 }

 int handle_checkpoint_view(int socket_fd, const char* filename,
                            const char* tag, const char* username) {
     log_request("client", 0, username, "CHECKPOINT_VIEW", filename);

     char* content;
     size_t size;
     ErrorCode result = checkpoint_get_content(filename, tag, &content, &size);

     if (result != ERR_SUCCESS) {
         record_checkpoint_failure();
         log_error_with_context("CHECKPOINT_VIEW", filename, username,
                               error_get_message(result));
         return send_error_response(socket_fd, error_code_to_status(result),
                                   error_get_message(result));
     }

     int send_result = send_data_response(socket_fd, STATUS_OK,
                                         "Checkpoint content",
                                         content, size);

     free(content);

     if (send_result >= 0) {
         record_checkpoint_viewed();
         log_file_operation("CHECKPOINT_VIEW", filename, username, true);
     }

     return send_result;
 }

 int handle_checkpoint_revert(int socket_fd, const char* filename,
                              const char* tag, const char* username) {
     log_request("client", 0, username, "CHECKPOINT_REVERT", filename);

     ErrorCode result = checkpoint_revert(filename, tag);

     if (result != ERR_SUCCESS) {
         record_checkpoint_failure();
         log_error_with_context("CHECKPOINT_REVERT", filename, username,
                               error_get_message(result));
         return send_error_response(socket_fd, error_code_to_status(result),
                                   error_get_message(result));
     }

     record_checkpoint_reverted();
     log_file_operation("CHECKPOINT_REVERT", filename, username, true);

     return send_success_response(socket_fd, SUCCESS_MSG_CHECKPOINT_REVERTED);
 }

 int handle_checkpoint_list(int socket_fd, const char* filename,
                            const char* username) {
     log_request("client", 0, username, "CHECKPOINT_LIST", filename);

     CheckpointListEntry* checkpoints;
     int count;
     ErrorCode result = checkpoint_list(filename, &checkpoints, &count);

     if (result != ERR_SUCCESS) {
         record_checkpoint_failure();
         return send_error_response(socket_fd, error_code_to_status(result),
                                   error_get_message(result));
     }

     char* formatted = checkpoint_format_list(filename, checkpoints, count);

     int send_result;
     if (formatted) {
         send_result = send_data_response(socket_fd, STATUS_OK,
                                          "Checkpoint list",
                                          formatted, strlen(formatted));
         free(formatted);
     } else {
         send_result = send_success_response(socket_fd, "No checkpoints found");
     }

     if (checkpoints) {
         free(checkpoints);
     }

     return send_result;
 }

 int handle_checkpoint(int socket_fd, const CheckpointRequest* req) {
     if (!req) {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_PARAMETER, "Invalid request");
     }

     if (!validate_filename(req->filename)) {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_FILENAME, "Invalid filename");
     }

     if (strcasecmp(req->operation, "CREATE") == 0) {
         if (!validate_checkpoint_tag(req->tag)) {
             SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_CHECKPOINT_TAG,
                                  "Invalid checkpoint tag");
         }
         return handle_checkpoint_create(socket_fd, req->filename, req->tag,
                                        req->header.username);

     } else if (strcasecmp(req->operation, "VIEW") == 0) {
         if (!validate_checkpoint_tag(req->tag)) {
             SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_CHECKPOINT_TAG,
                                  "Invalid checkpoint tag");
         }
         return handle_checkpoint_view(socket_fd, req->filename, req->tag,
                                      req->header.username);

     } else if (strcasecmp(req->operation, "REVERT") == 0) {
         if (!validate_checkpoint_tag(req->tag)) {
             SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_CHECKPOINT_TAG,
                                  "Invalid checkpoint tag");
         }
         return handle_checkpoint_revert(socket_fd, req->filename, req->tag,
                                        req->header.username);

     } else if (strcasecmp(req->operation, "LIST") == 0) {
         return handle_checkpoint_list(socket_fd, req->filename,
                                      req->header.username);

     } else {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_COMMAND,
                              "Invalid checkpoint operation");
     }
 }

 char* checkpoint_format_list(const char* filename,
                              const CheckpointListEntry* checkpoints,
                              int count) {
     if (!filename || count == 0) {
         return NULL;
     }

     size_t buffer_size = 1024 + (count * 256);
     char* buffer = malloc(buffer_size);
     if (!buffer) {
         return NULL;
     }

     int offset = snprintf(buffer, buffer_size,
                          "Checkpoints for %s:\n"
                          "Total: %d\n\n",
                          filename, count);

     for (int i = 0; i < count && (size_t)offset < buffer_size - 256; i++) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&checkpoints[i].created));

         offset += snprintf(buffer + offset, buffer_size - offset,
                           "%d. Tag: %s\n"
                           "   Created: %s\n"
                           "   Size: %zu bytes\n"
                           "   By: %s\n\n",
                           i + 1,
                           checkpoints[i].tag,
                           time_str,
                           checkpoints[i].size,
                           checkpoints[i].created_by);
     }

     return buffer;
 }

 CheckpointOpsStats* checkpoint_ops_get_stats(void) {
     return &g_checkpoint_stats;
 }

 void checkpoint_ops_reset_stats(void) {
     pthread_mutex_lock(&g_stats_lock);
     memset(&g_checkpoint_stats, 0, sizeof(CheckpointOpsStats));
     pthread_mutex_unlock(&g_stats_lock);
 }

 void checkpoint_ops_print_stats(void) {
     pthread_mutex_lock(&g_stats_lock);

     log_info("=== Checkpoint Operations Statistics ===");
     log_info("Checkpoints Created: %lu", g_checkpoint_stats.checkpoints_created);
     log_info("Checkpoints Reverted: %lu", g_checkpoint_stats.checkpoints_reverted);
     log_info("Checkpoints Viewed: %lu", g_checkpoint_stats.checkpoints_viewed);
     log_info("Checkpoints Deleted: %lu", g_checkpoint_stats.checkpoints_deleted);
     log_info("Checkpoint Failures: %lu", g_checkpoint_stats.checkpoint_failures);

     if (g_checkpoint_stats.last_checkpoint > 0) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&g_checkpoint_stats.last_checkpoint));
         log_info("Last Checkpoint: %s", time_str);
     }

     pthread_mutex_unlock(&g_stats_lock);
 }
