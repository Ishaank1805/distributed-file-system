 #include "ss_undo.h"
 #include "ss_persistence.h"
 #include "ss_file_ops.h"
 #include "ss_logging.h"

 static UndoOpsStats g_undo_stats = {0};
 static pthread_mutex_t g_stats_lock = PTHREAD_MUTEX_INITIALIZER;
 static pthread_mutex_t g_undo_lock = PTHREAD_MUTEX_INITIALIZER;
 static bool g_undo_ops_initialized = false;

 int undo_ops_init(void) {
     if (g_undo_ops_initialized) {
         log_warning("Undo operations already initialized");
         return 0;
     }

     pthread_mutex_init(&g_stats_lock, NULL);
     pthread_mutex_init(&g_undo_lock, NULL);
     undo_ops_reset_stats();

     g_undo_ops_initialized = true;
     log_info("Undo operations initialized");

     return 0;
 }

 void undo_ops_shutdown(void) {
     if (!g_undo_ops_initialized) {
         return;
     }

     undo_ops_print_stats();

     g_undo_ops_initialized = false;
     log_info("Undo operations shutdown");
 }

 static void record_undo_performed(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_undo_stats.undos_performed++;
     g_undo_stats.last_undo = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_undo_failure(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_undo_stats.undo_failures++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_state_saved(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_undo_stats.states_saved++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_state_corrupted(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_undo_stats.states_corrupted++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 ErrorCode undo_save_state(const char* filename, const char* current_content,
                           size_t content_size, const char* modified_by) {
     if (!filename || !current_content) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     pthread_mutex_lock(&g_undo_lock);

     log_debug("Saving undo state for %s (size: %zu bytes, by: %s)", 
              filename, content_size, modified_by ? modified_by : "unknown");

     ErrorCode result = persistence_save_undo(filename, current_content, 
                                             content_size, modified_by);

     pthread_mutex_unlock(&g_undo_lock);

     if (result == ERR_SUCCESS) {
         record_state_saved();
         log_debug("Undo state saved successfully for %s", filename);
     } else {
         log_error("Failed to save undo state for %s: %s", 
                  filename, error_get_message(result));
     }

     return result;
 }

 ErrorCode undo_restore_file(const char* filename) {
     if (!filename) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     pthread_mutex_lock(&g_undo_lock);

     if (!persistence_undo_exists(filename)) {
         pthread_mutex_unlock(&g_undo_lock);
         return ERR_NO_UNDO_HISTORY;
     }

     size_t undo_size;
     char* undo_content = persistence_load_undo(filename, &undo_size);

     if (!undo_content) {
         pthread_mutex_unlock(&g_undo_lock);
         log_error("Failed to load undo state for %s", filename);
         return ERR_UNDO_FAILED;
     }

     if (undo_size == 0) {
         free(undo_content);
         pthread_mutex_unlock(&g_undo_lock);
         log_error("Undo state corrupted for %s (zero size)", filename);
         record_state_corrupted();
         return ERR_UNDO_CORRUPTED;
     }

     size_t current_size;
     char* current_content = persistence_read_file(filename, &current_size);

     ErrorCode result = persistence_write_file(filename, undo_content, undo_size);

     if (result != ERR_SUCCESS) {
         free(undo_content);
         if (current_content) {
             free(current_content);
         }
         pthread_mutex_unlock(&g_undo_lock);
         log_error("Failed to restore file %s: %s", 
                  filename, error_get_message(result));
         return ERR_UNDO_FAILED;
     }

     if (current_content) {
         persistence_save_undo(filename, current_content, current_size, "undo");
         free(current_content);
     }

     free(undo_content);

     pthread_mutex_unlock(&g_undo_lock);

     log_info("File %s restored from undo state", filename);

     return ERR_SUCCESS;
 }

 bool undo_is_available(const char* filename) {
     if (!filename || !validate_filename(filename)) {
         return false;
     }

     return persistence_undo_exists(filename);
 }

 ErrorCode undo_get_state(const char* filename, UndoState* state) {
     if (!filename || !state) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     pthread_mutex_lock(&g_undo_lock);

     if (!persistence_undo_exists(filename)) {
         pthread_mutex_unlock(&g_undo_lock);
         return ERR_NO_UNDO_HISTORY;
     }

     size_t content_size;
     char* content = persistence_load_undo(filename, &content_size);

     if (!content) {
         pthread_mutex_unlock(&g_undo_lock);
         return ERR_UNDO_FAILED;
     }

     memset(state, 0, sizeof(UndoState));
     safe_strncpy(state->filename, filename, MAX_FILENAME_LEN);
     state->previous_content = content;
     state->content_size = content_size;

     char undo_path[MAX_PATH_LEN];
     persistence_get_undo_path(filename, undo_path, sizeof(undo_path));

     struct stat st;
     if (stat(undo_path, &st) == 0) {
         state->modification_time = st.st_mtime;
     }

     state->checksum = persistence_calculate_checksum(content, content_size);

     safe_strncpy(state->modified_by, "unknown", MAX_USERNAME_LEN);

     pthread_mutex_unlock(&g_undo_lock);

     return ERR_SUCCESS;
 }

 ErrorCode undo_clear_state(const char* filename) {
     if (!filename) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     pthread_mutex_lock(&g_undo_lock);

     ErrorCode result = persistence_delete_undo(filename);

     pthread_mutex_unlock(&g_undo_lock);

     if (result == ERR_SUCCESS) {
         log_debug("Undo state cleared for %s", filename);
     }

     return result;
 }

 ErrorCode undo_validate_request(const char* filename) {
     if (!filename) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     if (!persistence_file_exists(filename)) {
         return ERR_FILE_NOT_FOUND;
     }

     if (!persistence_undo_exists(filename)) {
         return ERR_NO_UNDO_HISTORY;
     }

     return ERR_SUCCESS;
 }

 bool undo_verify_integrity(const char* filename) {
     if (!filename || !validate_filename(filename)) {
         return false;
     }

     pthread_mutex_lock(&g_undo_lock);

     if (!persistence_undo_exists(filename)) {
         pthread_mutex_unlock(&g_undo_lock);
         return false;
     }

     size_t content_size;
     char* content = persistence_load_undo(filename, &content_size);

     if (!content) {
         pthread_mutex_unlock(&g_undo_lock);
         return false;
     }

     bool valid = true;

     if (content_size == 0) {
         log_warning("Undo state for %s is empty", filename);

     }

     if (content_size > MAX_CONTENT_SIZE) {
         log_error("Undo state for %s is too large: %zu bytes", filename, content_size);
         valid = false;
     }

     free(content);

     pthread_mutex_unlock(&g_undo_lock);

     return valid;
 }

 int handle_undo(int socket_fd, const UndoRequest* req) {
     if (!req) {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_PARAMETER, "Invalid request");
     }

     log_request("client", 0, req->header.username, "UNDO", req->filename);

     if (!validate_filename(req->filename)) {
         record_undo_failure();
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_FILENAME, "Invalid filename");
     }

     ErrorCode validation = undo_validate_request(req->filename);
     if (validation != ERR_SUCCESS) {
         record_undo_failure();

         if (validation == ERR_FILE_NOT_FOUND) {
             log_error_with_context("UNDO", req->filename, req->header.username, 
                                   "File not found");
             SEND_ERROR_AND_RETURN(socket_fd, ERR_FILE_NOT_FOUND, "File not found");
         } else if (validation == ERR_NO_UNDO_HISTORY) {
             log_error_with_context("UNDO", req->filename, req->header.username, 
                                   "No undo history");
             SEND_ERROR_AND_RETURN(socket_fd, ERR_NO_UNDO_HISTORY, 
                                  "No undo history available");
         } else {
             return send_error_response(socket_fd, error_code_to_status(validation),
                                       error_get_message(validation));
         }
     }

     if (!undo_verify_integrity(req->filename)) {
         record_undo_failure();
         record_state_corrupted();
         log_error_with_context("UNDO", req->filename, req->header.username, 
                               "Undo state corrupted");
         SEND_ERROR_AND_RETURN(socket_fd, ERR_UNDO_CORRUPTED, 
                              "Undo state corrupted");
     }

     ErrorCode result = undo_restore_file(req->filename);

     if (result != ERR_SUCCESS) {
         record_undo_failure();
         log_error_with_context("UNDO", req->filename, req->header.username, 
                               error_get_message(result));
         return send_error_response(socket_fd, error_code_to_status(result),
                                   error_get_message(result));
     }

     record_undo_performed();
     log_file_operation("UNDO", req->filename, req->header.username, true);

     return send_success_response(socket_fd, SUCCESS_MSG_UNDO_COMPLETE);
 }

 UndoOpsStats* undo_ops_get_stats(void) {
     return &g_undo_stats;
 }

 void undo_ops_reset_stats(void) {
     pthread_mutex_lock(&g_stats_lock);
     memset(&g_undo_stats, 0, sizeof(UndoOpsStats));
     pthread_mutex_unlock(&g_stats_lock);
 }

 void undo_ops_print_stats(void) {
     pthread_mutex_lock(&g_stats_lock);

     log_info("=== Undo Operations Statistics ===");
     log_info("Undos Performed: %lu", g_undo_stats.undos_performed);
     log_info("Undo Failures: %lu", g_undo_stats.undo_failures);
     log_info("States Saved: %lu", g_undo_stats.states_saved);
     log_info("States Corrupted: %lu", g_undo_stats.states_corrupted);

     if (g_undo_stats.last_undo > 0) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&g_undo_stats.last_undo));
         log_info("Last Undo: %s", time_str);
     }

     if (g_undo_stats.undos_performed > 0 && g_undo_stats.undo_failures > 0) {
         double success_rate = (double)g_undo_stats.undos_performed / 
                              (g_undo_stats.undos_performed + g_undo_stats.undo_failures) * 100.0;
         log_info("Success Rate: %.1f%%", success_rate);
     }

     pthread_mutex_unlock(&g_stats_lock);
 }
