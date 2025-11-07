 #include "ss_errors.h"
 #include "ss_logging.h"
 #include <ctype.h>

 static ErrorStats g_error_stats = {
     .total_errors = 0,
     .errors_by_code = {0},
     .critical_errors = 0,
     .recoverable_errors = 0,
     .last_error_time = 0,
     .stats_lock = PTHREAD_MUTEX_INITIALIZER
 };

 static const struct {
     ErrorCode code;
     const char* message;
     StatusCode status;
     bool recoverable;
     bool critical;
 } error_info_table[] = {

     {ERR_SUCCESS, "Success", STATUS_OK, true, false},

     {ERR_FILE_NOT_FOUND, "File not found", STATUS_NOT_FOUND, true, false},
     {ERR_FILE_ALREADY_EXISTS, "File already exists", STATUS_CONFLICT, true, false},
     {ERR_FILE_TOO_LARGE, "File exceeds maximum size", STATUS_PAYLOAD_TOO_LARGE, true, false},
     {ERR_FILE_CORRUPTED, "File is corrupted", STATUS_INTERNAL_ERROR, false, true},
     {ERR_FILE_LOCKED, "File is locked by another user", STATUS_LOCKED, true, false},
     {ERR_FILE_READ_FAILED, "Failed to read file", STATUS_INTERNAL_ERROR, false, false},
     {ERR_FILE_WRITE_FAILED, "Failed to write file", STATUS_INTERNAL_ERROR, false, false},
     {ERR_FILE_DELETE_FAILED, "Failed to delete file", STATUS_INTERNAL_ERROR, false, false},
     {ERR_FILE_OPEN_FAILED, "Failed to open file", STATUS_INTERNAL_ERROR, false, false},
     {ERR_FILE_CLOSE_FAILED, "Failed to close file", STATUS_INTERNAL_ERROR, false, false},
     {ERR_FILE_SEEK_FAILED, "Failed to seek in file", STATUS_INTERNAL_ERROR, false, false},
     {ERR_FILE_EMPTY, "File is empty", STATUS_NO_CONTENT, true, false},
     {ERR_FILE_ACCESS_DENIED, "File access denied", STATUS_FORBIDDEN, true, false},

     {ERR_INVALID_SENTENCE_NUM, "Invalid sentence number", STATUS_BAD_REQUEST, true, false},
     {ERR_INVALID_WORD_INDEX, "Invalid word index", STATUS_BAD_REQUEST, true, false},
     {ERR_SENTENCE_LOCKED, "Sentence is locked by another user", STATUS_LOCKED, true, false},
     {ERR_SENTENCE_TOO_LONG, "Sentence exceeds maximum length", STATUS_PAYLOAD_TOO_LARGE, true, false},
     {ERR_WORD_TOO_LONG, "Word exceeds maximum length", STATUS_PAYLOAD_TOO_LARGE, true, false},
     {ERR_SENTENCE_NOT_LOCKED, "Sentence is not locked", STATUS_PRECONDITION_FAILED, true, false},
     {ERR_LOCK_TIMEOUT, "Lock acquisition timeout", STATUS_TIMEOUT, true, false},
     {ERR_LOCK_FAILED, "Failed to acquire lock", STATUS_INTERNAL_ERROR, false, false},
     {ERR_UNLOCK_FAILED, "Failed to release lock", STATUS_INTERNAL_ERROR, false, true},
     {ERR_LOCK_NOT_OWNED, "Lock not owned by this user", STATUS_FORBIDDEN, true, false},

     {ERR_PERMISSION_DENIED, "Permission denied", STATUS_FORBIDDEN, true, false},
     {ERR_NOT_OWNER, "Operation requires file ownership", STATUS_FORBIDDEN, true, false},
     {ERR_NO_READ_PERMISSION, "No read permission", STATUS_FORBIDDEN, true, false},
     {ERR_NO_WRITE_PERMISSION, "No write permission", STATUS_FORBIDDEN, true, false},
     {ERR_INVALID_USER, "Invalid user", STATUS_UNAUTHORIZED, true, false},
     {ERR_USER_NOT_AUTHENTICATED, "User not authenticated", STATUS_UNAUTHORIZED, true, false},

     {ERR_NO_UNDO_HISTORY, "No undo history available", STATUS_NOT_FOUND, true, false},
     {ERR_UNDO_FAILED, "Undo operation failed", STATUS_INTERNAL_ERROR, false, false},
     {ERR_UNDO_CORRUPTED, "Undo history corrupted", STATUS_INTERNAL_ERROR, false, true},

     {ERR_CHECKPOINT_NOT_FOUND, "Checkpoint not found", STATUS_NOT_FOUND, true, false},
     {ERR_CHECKPOINT_ALREADY_EXISTS, "Checkpoint already exists", STATUS_CONFLICT, true, false},
     {ERR_CHECKPOINT_TOO_LARGE, "Checkpoint exceeds size limit", STATUS_PAYLOAD_TOO_LARGE, true, false},
     {ERR_CHECKPOINT_FAILED, "Failed to create checkpoint", STATUS_INTERNAL_ERROR, false, false},
     {ERR_CHECKPOINT_CORRUPTED, "Checkpoint is corrupted", STATUS_INTERNAL_ERROR, false, true},
     {ERR_TOO_MANY_CHECKPOINTS, "Maximum checkpoints reached", STATUS_CONFLICT, true, false},
     {ERR_INVALID_CHECKPOINT_TAG, "Invalid checkpoint tag", STATUS_BAD_REQUEST, true, false},
     {ERR_CHECKPOINT_REVERT_FAILED, "Failed to revert checkpoint", STATUS_INTERNAL_ERROR, false, false},

     {ERR_CONNECTION_FAILED, "Connection failed", STATUS_SERVICE_UNAVAILABLE, false, false},
     {ERR_CONNECTION_LOST, "Connection lost", STATUS_SERVICE_UNAVAILABLE, false, false},
     {ERR_CONNECTION_TIMEOUT, "Connection timeout", STATUS_TIMEOUT, true, false},
     {ERR_SEND_FAILED, "Failed to send data", STATUS_INTERNAL_ERROR, false, false},
     {ERR_RECEIVE_FAILED, "Failed to receive data", STATUS_INTERNAL_ERROR, false, false},
     {ERR_INVALID_MESSAGE, "Invalid message format", STATUS_BAD_REQUEST, true, false},
     {ERR_MESSAGE_TOO_LARGE, "Message exceeds size limit", STATUS_PAYLOAD_TOO_LARGE, true, false},
     {ERR_PROTOCOL_ERROR, "Protocol error", STATUS_BAD_REQUEST, false, false},
     {ERR_CHECKSUM_MISMATCH, "Checksum mismatch", STATUS_BAD_REQUEST, true, false},

     {ERR_OUT_OF_MEMORY, "Out of memory", STATUS_INTERNAL_ERROR, false, true},
     {ERR_BUFFER_OVERFLOW, "Buffer overflow", STATUS_INTERNAL_ERROR, false, true},
     {ERR_BUFFER_TOO_SMALL, "Buffer too small", STATUS_INTERNAL_ERROR, false, false},
     {ERR_ALLOCATION_FAILED, "Memory allocation failed", STATUS_INTERNAL_ERROR, false, true},

     {ERR_DISK_FULL, "Disk full", STATUS_INSUFFICIENT_STORAGE, false, true},
     {ERR_DISK_READ_ERROR, "Disk read error", STATUS_INTERNAL_ERROR, false, true},
     {ERR_DISK_WRITE_ERROR, "Disk write error", STATUS_INTERNAL_ERROR, false, true},
     {ERR_INSUFFICIENT_SPACE, "Insufficient disk space", STATUS_INSUFFICIENT_STORAGE, false, true},
     {ERR_DISK_IO_ERROR, "Disk I/O error", STATUS_INTERNAL_ERROR, false, true},

     {ERR_INTERNAL_ERROR, "Internal server error", STATUS_INTERNAL_ERROR, false, true},
     {ERR_NOT_IMPLEMENTED, "Feature not implemented", STATUS_NOT_IMPLEMENTED, true, false},
     {ERR_INVALID_STATE, "Invalid system state", STATUS_INTERNAL_ERROR, false, true},
     {ERR_INITIALIZATION_FAILED, "Initialization failed", STATUS_INTERNAL_ERROR, false, true},
     {ERR_SHUTDOWN_FAILED, "Shutdown failed", STATUS_INTERNAL_ERROR, false, true},
     {ERR_THREAD_CREATE_FAILED, "Thread creation failed", STATUS_INTERNAL_ERROR, false, true},
     {ERR_MUTEX_ERROR, "Mutex error", STATUS_INTERNAL_ERROR, false, true},
     {ERR_TIMEOUT, "Operation timeout", STATUS_TIMEOUT, true, false},

     {ERR_INVALID_PARAMETER, "Invalid parameter", STATUS_BAD_REQUEST, true, false},
     {ERR_INVALID_FILENAME, "Invalid filename", STATUS_BAD_REQUEST, true, false},
     {ERR_INVALID_USERNAME, "Invalid username", STATUS_BAD_REQUEST, true, false},
     {ERR_INVALID_PATH, "Invalid file path", STATUS_BAD_REQUEST, true, false},
     {ERR_INVALID_COMMAND, "Invalid command", STATUS_BAD_REQUEST, true, false},
     {ERR_INVALID_REQUEST, "Invalid request", STATUS_BAD_REQUEST, true, false},
     {ERR_MISSING_PARAMETER, "Missing required parameter", STATUS_BAD_REQUEST, true, false},
     {ERR_PARAMETER_OUT_OF_RANGE, "Parameter out of range", STATUS_BAD_REQUEST, true, false},

     {ERR_REPLICATION_FAILED, "Replication failed", STATUS_INTERNAL_ERROR, false, false},
     {ERR_NO_REPLICAS_AVAILABLE, "No replicas available", STATUS_SERVICE_UNAVAILABLE, false, true},
     {ERR_REPLICA_OUT_OF_SYNC, "Replica out of sync", STATUS_INTERNAL_ERROR, false, false},
     {ERR_REPLICA_CONNECTION_FAILED, "Failed to connect to replica", STATUS_SERVICE_UNAVAILABLE, false, false},

     {ERR_RATE_LIMIT_EXCEEDED, "Rate limit exceeded", STATUS_TOO_MANY_REQUESTS, true, false},
     {ERR_TOO_MANY_CONNECTIONS, "Too many connections", STATUS_TOO_MANY_REQUESTS, true, false},
     {ERR_TOO_MANY_REQUESTS, "Too many requests", STATUS_TOO_MANY_REQUESTS, true, false},

     {ERR_UNKNOWN, "Unknown error", STATUS_INTERNAL_ERROR, false, true}
 };

 static const int error_info_table_size = sizeof(error_info_table) / sizeof(error_info_table[0]);

 void error_init(void) {
     pthread_mutex_init(&g_error_stats.stats_lock, NULL);
     error_stats_reset();
     log_info("Error handling system initialized");
 }

 static const void* find_error_info(ErrorCode code) {
     for (int i = 0; i < error_info_table_size; i++) {
         if (error_info_table[i].code == code) {
             return &error_info_table[i];
         }
     }
     return &error_info_table[error_info_table_size - 1];
 }

 const char* error_get_message(ErrorCode code) {
     const void* info = find_error_info(code);
     return ((typeof(error_info_table[0])*)info)->message;
 }

 StatusCode error_get_status_code(ErrorCode code) {
     const void* info = find_error_info(code);
     return ((typeof(error_info_table[0])*)info)->status;
 }

 StatusCode error_code_to_status(ErrorCode code) {
     return error_get_status_code(code);
 }

 bool error_is_recoverable(ErrorCode code) {
     const void* info = find_error_info(code);
     return ((typeof(error_info_table[0])*)info)->recoverable;
 }

 bool error_is_critical(ErrorCode code) {
     const void* info = find_error_info(code);
     return ((typeof(error_info_table[0])*)info)->critical;
 }

 ErrorContext* error_create_context(ErrorCode code, const char* file, int line,
                                     const char* function) {
     ErrorContext* ctx = malloc(sizeof(ErrorContext));
     if (!ctx) {
         log_critical("Failed to allocate error context");
         return NULL;
     }

     memset(ctx, 0, sizeof(ErrorContext));
     ctx->error_code = code;
     ctx->status_code = error_get_status_code(code);
     safe_strncpy(ctx->error_message, error_get_message(code), sizeof(ctx->error_message));
     ctx->system_errno = errno;
     ctx->timestamp = time(NULL);

     if (file) {
         const char* filename = strrchr(file, '/');
         filename = filename ? filename + 1 : file;
         safe_strncpy(ctx->source_file, filename, sizeof(ctx->source_file));
     }

     ctx->source_line = line;

     if (function) {
         safe_strncpy(ctx->function, function, sizeof(ctx->function));
     }

     return ctx;
 }

 void error_set_context_details(ErrorContext* ctx, const char* operation,
                                const char* filename, const char* username,
                                const char* details) {
     if (!ctx) return;

     if (operation) {
         safe_strncpy(ctx->operation, operation, sizeof(ctx->operation));
     }
     if (filename) {
         safe_strncpy(ctx->filename, filename, sizeof(ctx->filename));
     }
     if (username) {
         safe_strncpy(ctx->username, username, sizeof(ctx->username));
     }
     if (details) {
         safe_strncpy(ctx->details, details, sizeof(ctx->details));
     }
 }

 void error_free_context(ErrorContext* ctx) {
     SAFE_FREE(ctx);
 }

 void error_log_context(const ErrorContext* ctx) {
     if (!ctx) return;

     error_stats_record(ctx->error_code);

     char log_msg[2048];
     int offset = 0;

     offset += snprintf(log_msg + offset, sizeof(log_msg) - offset,
                       "Error %d: %s", ctx->error_code, ctx->error_message);

     if (ctx->operation[0]) {
         offset += snprintf(log_msg + offset, sizeof(log_msg) - offset,
                           " | Operation: %s", ctx->operation);
     }

     if (ctx->filename[0]) {
         offset += snprintf(log_msg + offset, sizeof(log_msg) - offset,
                           " | File: %s", ctx->filename);
     }

     if (ctx->username[0]) {
         offset += snprintf(log_msg + offset, sizeof(log_msg) - offset,
                           " | User: %s", ctx->username);
     }

     if (ctx->details[0]) {
         offset += snprintf(log_msg + offset, sizeof(log_msg) - offset,
                           " | Details: %s", ctx->details);
     }

     if (ctx->system_errno != 0) {
         offset += snprintf(log_msg + offset, sizeof(log_msg) - offset,
                           " | System: %s", strerror(ctx->system_errno));
     }

     if (ctx->source_file[0]) {
         offset += snprintf(log_msg + offset, sizeof(log_msg) - offset,
                           " | Location: %s:%d", ctx->source_file, ctx->source_line);
     }

     if (error_is_critical(ctx->error_code)) {
         log_critical("%s", log_msg);
     } else if (error_is_recoverable(ctx->error_code)) {
         log_warning("%s", log_msg);
     } else {
         log_error("%s", log_msg);
     }
 }

 int error_send_response(int socket_fd, const ErrorContext* ctx) {
     if (!ctx) return -1;

     char detailed_msg[1024];
     int offset = 0;

     offset += snprintf(detailed_msg + offset, sizeof(detailed_msg) - offset,
                       "%s", ctx->error_message);

     if (ctx->filename[0]) {
         offset += snprintf(detailed_msg + offset, sizeof(detailed_msg) - offset,
                           " (file: %s)", ctx->filename);
     }

     if (ctx->details[0]) {
         offset += snprintf(detailed_msg + offset, sizeof(detailed_msg) - offset,
                           " - %s", ctx->details);
     }

     return send_error_response(socket_fd, ctx->status_code, detailed_msg);
 }

 char* error_format(ErrorCode code, const char* context) {
     size_t msg_size = 512;
     char* msg = malloc(msg_size);
     if (!msg) return NULL;

     if (context) {
         snprintf(msg, msg_size, "Error %d: %s - %s", 
                 code, error_get_message(code), context);
     } else {
         snprintf(msg, msg_size, "Error %d: %s", 
                 code, error_get_message(code));
     }

     return msg;
 }

 char* error_format_detailed(const ErrorContext* ctx) {
     if (!ctx) return NULL;

     size_t msg_size = 2048;
     char* msg = malloc(msg_size);
     if (!msg) return NULL;

     char timestamp[64];
     strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", 
              localtime(&ctx->timestamp));

     snprintf(msg, msg_size,
              "Error Code: %d\n"
              "Message: %s\n"
              "Status: %d (%s)\n"
              "Timestamp: %s\n"
              "Operation: %s\n"
              "File: %s\n"
              "User: %s\n"
              "Details: %s\n"
              "Source: %s:%d in %s()\n"
              "Recoverable: %s\n"
              "Critical: %s\n",
              ctx->error_code,
              ctx->error_message,
              ctx->status_code, get_status_message(ctx->status_code),
              timestamp,
              ctx->operation[0] ? ctx->operation : "N/A",
              ctx->filename[0] ? ctx->filename : "N/A",
              ctx->username[0] ? ctx->username : "N/A",
              ctx->details[0] ? ctx->details : "N/A",
              ctx->source_file, ctx->source_line, ctx->function,
              error_is_recoverable(ctx->error_code) ? "Yes" : "No",
              error_is_critical(ctx->error_code) ? "Yes" : "No");

     return msg;
 }

 int error_get_last_system_error(void) {
     return errno;
 }

 const char* error_get_system_error_message(int errno_val) {
     return strerror(errno_val);
 }

 bool validate_filename(const char* filename) {
     if (!filename || filename[0] == '\0') {
         return false;
     }

     size_t len = strlen(filename);
     if (len >= MAX_FILENAME_LEN) {
         return false;
     }

     for (size_t i = 0; i < len; i++) {
         char c = filename[i];

         if (!isalnum(c) && c != '_' && c != '-' && c != '.' && c != '/') {
             return false;
         }
     }

     if (filename[0] == '.' || filename[0] == '/') {
         return false;
     }

     for (size_t i = 0; i < len - 1; i++) {
         if (filename[i] == '/' && filename[i+1] == '/') {
             return false;
         }
     }
     if (len > 0 && filename[len-1] == '/') {
         return false;
     }

     return true;
 }

 bool validate_username(const char* username) {
     if (!username || username[0] == '\0') {
         return false;
     }

     size_t len = strlen(username);
     if (len >= MAX_USERNAME_LEN || len < 2) {
         return false;
     }

     for (size_t i = 0; i < len; i++) {
         char c = username[i];

         if (!isalnum(c) && c != '_') {
             return false;
         }
     }

     if (!isalpha(username[0])) {
         return false;
     }

     return true;
 }

 bool validate_sentence_num(int sentence_num, int max_sentences) {
     return sentence_num >= 0 && sentence_num < max_sentences;
 }

 bool validate_word_index(int word_index, int max_words) {

     return word_index >= 0 && word_index <= max_words;
 }

 bool validate_file_path(const char* path) {
     if (!path || path[0] == '\0') {
         return false;
     }

     size_t len = strlen(path);
     if (len >= MAX_PATH_LEN) {
         return false;
     }

     if (strstr(path, "..") != NULL) {
         return false;
     }

     return true;
 }

 bool validate_checkpoint_tag(const char* tag) {
     if (!tag || tag[0] == '\0') {
         return false;
     }

     size_t len = strlen(tag);
     if (len >= MAX_CHECKPOINT_TAG_LEN || len < 1) {
         return false;
     }

     for (size_t i = 0; i < len; i++) {
         char c = tag[i];
         if (!isalnum(c) && c != '_' && c != '-') {
             return false;
         }
     }

     return true;
 }

 void error_stats_init(void) {
     pthread_mutex_lock(&g_error_stats.stats_lock);
     error_stats_reset();
     pthread_mutex_unlock(&g_error_stats.stats_lock);
 }

 void error_stats_record(ErrorCode code) {
     pthread_mutex_lock(&g_error_stats.stats_lock);

     g_error_stats.total_errors++;
     g_error_stats.last_error_time = time(NULL);

     if (error_is_critical(code)) {
         g_error_stats.critical_errors++;
     }

     if (error_is_recoverable(code)) {
         g_error_stats.recoverable_errors++;
     }

     if (code < 100) {
         g_error_stats.errors_by_code[code]++;
     }

     pthread_mutex_unlock(&g_error_stats.stats_lock);
 }

 ErrorStats* error_stats_get(void) {
     return &g_error_stats;
 }

 void error_stats_print(void) {
     pthread_mutex_lock(&g_error_stats.stats_lock);

     log_info("=== Error Statistics ===");
     log_info("Total Errors: %lu", g_error_stats.total_errors);
     log_info("Critical Errors: %lu", g_error_stats.critical_errors);
     log_info("Recoverable Errors: %lu", g_error_stats.recoverable_errors);

     if (g_error_stats.last_error_time > 0) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&g_error_stats.last_error_time));
         log_info("Last Error: %s", time_str);
     }

     pthread_mutex_unlock(&g_error_stats.stats_lock);
 }

 void error_stats_reset(void) {
     pthread_mutex_lock(&g_error_stats.stats_lock);

     g_error_stats.total_errors = 0;
     g_error_stats.critical_errors = 0;
     g_error_stats.recoverable_errors = 0;
     g_error_stats.last_error_time = 0;
     memset(g_error_stats.errors_by_code, 0, sizeof(g_error_stats.errors_by_code));

     pthread_mutex_unlock(&g_error_stats.stats_lock);
 }
