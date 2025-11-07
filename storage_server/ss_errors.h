 #ifndef SS_ERRORS_H
 #define SS_ERRORS_H

 #include "ss_common.h"
 #include "ss_protocol.h"

 typedef enum {

     ERR_SUCCESS = 0,

     ERR_FILE_NOT_FOUND = 1000,
     ERR_FILE_ALREADY_EXISTS = 1001,
     ERR_FILE_TOO_LARGE = 1002,
     ERR_FILE_CORRUPTED = 1003,
     ERR_FILE_LOCKED = 1004,
     ERR_FILE_READ_FAILED = 1005,
     ERR_FILE_WRITE_FAILED = 1006,
     ERR_FILE_DELETE_FAILED = 1007,
     ERR_FILE_OPEN_FAILED = 1008,
     ERR_FILE_CLOSE_FAILED = 1009,
     ERR_FILE_SEEK_FAILED = 1010,
     ERR_FILE_EMPTY = 1011,
     ERR_FILE_ACCESS_DENIED = 1012,

     ERR_INVALID_SENTENCE_NUM = 1100,
     ERR_INVALID_WORD_INDEX = 1101,
     ERR_SENTENCE_LOCKED = 1102,
     ERR_SENTENCE_TOO_LONG = 1103,
     ERR_WORD_TOO_LONG = 1104,
     ERR_SENTENCE_NOT_LOCKED = 1105,
     ERR_LOCK_TIMEOUT = 1106,
     ERR_LOCK_FAILED = 1107,
     ERR_UNLOCK_FAILED = 1108,
     ERR_LOCK_NOT_OWNED = 1109,

     ERR_PERMISSION_DENIED = 1200,
     ERR_NOT_OWNER = 1201,
     ERR_NO_READ_PERMISSION = 1202,
     ERR_NO_WRITE_PERMISSION = 1203,
     ERR_INVALID_USER = 1204,
     ERR_USER_NOT_AUTHENTICATED = 1205,

     ERR_NO_UNDO_HISTORY = 1300,
     ERR_UNDO_FAILED = 1301,
     ERR_UNDO_CORRUPTED = 1302,

     ERR_CHECKPOINT_NOT_FOUND = 1400,
     ERR_CHECKPOINT_ALREADY_EXISTS = 1401,
     ERR_CHECKPOINT_TOO_LARGE = 1402,
     ERR_CHECKPOINT_FAILED = 1403,
     ERR_CHECKPOINT_CORRUPTED = 1404,
     ERR_TOO_MANY_CHECKPOINTS = 1405,
     ERR_INVALID_CHECKPOINT_TAG = 1406,
     ERR_CHECKPOINT_REVERT_FAILED = 1407,

     ERR_CONNECTION_FAILED = 1500,
     ERR_CONNECTION_LOST = 1501,
     ERR_CONNECTION_TIMEOUT = 1502,
     ERR_SEND_FAILED = 1503,
     ERR_RECEIVE_FAILED = 1504,
     ERR_INVALID_MESSAGE = 1505,
     ERR_MESSAGE_TOO_LARGE = 1506,
     ERR_PROTOCOL_ERROR = 1507,
     ERR_CHECKSUM_MISMATCH = 1508,

     ERR_OUT_OF_MEMORY = 1600,
     ERR_BUFFER_OVERFLOW = 1601,
     ERR_BUFFER_TOO_SMALL = 1602,
     ERR_ALLOCATION_FAILED = 1603,

     ERR_DISK_FULL = 1700,
     ERR_DISK_READ_ERROR = 1701,
     ERR_DISK_WRITE_ERROR = 1702,
     ERR_INSUFFICIENT_SPACE = 1703,
     ERR_DISK_IO_ERROR = 1704,

     ERR_INTERNAL_ERROR = 1800,
     ERR_NOT_IMPLEMENTED = 1801,
     ERR_INVALID_STATE = 1802,
     ERR_INITIALIZATION_FAILED = 1803,
     ERR_SHUTDOWN_FAILED = 1804,
     ERR_THREAD_CREATE_FAILED = 1805,
     ERR_MUTEX_ERROR = 1806,
     ERR_TIMEOUT = 1807,

     ERR_INVALID_PARAMETER = 1900,
     ERR_INVALID_FILENAME = 1901,
     ERR_INVALID_USERNAME = 1902,
     ERR_INVALID_PATH = 1903,
     ERR_INVALID_COMMAND = 1904,
     ERR_INVALID_REQUEST = 1905,
     ERR_MISSING_PARAMETER = 1906,
     ERR_PARAMETER_OUT_OF_RANGE = 1907,

     ERR_REPLICATION_FAILED = 2000,
     ERR_NO_REPLICAS_AVAILABLE = 2001,
     ERR_REPLICA_OUT_OF_SYNC = 2002,
     ERR_REPLICA_CONNECTION_FAILED = 2003,

     ERR_RATE_LIMIT_EXCEEDED = 2100,
     ERR_TOO_MANY_CONNECTIONS = 2101,
     ERR_TOO_MANY_REQUESTS = 2102,

     ERR_UNKNOWN = 9999
 } ErrorCode;

 typedef struct {
     ErrorCode error_code;
     StatusCode status_code;
     char error_message[512];
     char filename[MAX_FILENAME_LEN];
     char username[MAX_USERNAME_LEN];
     char operation[64];
     char details[1024];
     int system_errno;
     time_t timestamp;
     char source_file[128];
     int source_line;
     char function[64];
 } ErrorContext;

 void error_init(void);

 const char* error_get_message(ErrorCode code);

 StatusCode error_get_status_code(ErrorCode code);

 ErrorContext* error_create_context(ErrorCode code, const char* file, int line,
                                     const char* function);

 void error_set_context_details(ErrorContext* ctx, const char* operation,
                                const char* filename, const char* username,
                                const char* details);

 void error_free_context(ErrorContext* ctx);

 void error_log_context(const ErrorContext* ctx);

 int error_send_response(int socket_fd, const ErrorContext* ctx);

 StatusCode error_code_to_status(ErrorCode code);

 int error_get_last_system_error(void);

 const char* error_get_system_error_message(int errno_val);

 bool error_is_recoverable(ErrorCode code);

 bool error_is_critical(ErrorCode code);

 char* error_format(ErrorCode code, const char* context);

 char* error_format_detailed(const ErrorContext* ctx);

 #define RETURN_ERROR(code) do { \
     ErrorContext* ctx = error_create_context(code, __FILE__, __LINE__, __func__); \
     error_log_context(ctx); \
     error_free_context(ctx); \
     return code; \
 } while(0)

 #define RETURN_ERROR_WITH_DETAILS(code, op, file, user, details) do { \
     ErrorContext* ctx = error_create_context(code, __FILE__, __LINE__, __func__); \
     error_set_context_details(ctx, op, file, user, details); \
     error_log_context(ctx); \
     error_free_context(ctx); \
     return code; \
 } while(0)

 #define SEND_ERROR_AND_RETURN(socket_fd, code, detail_msg) do { \
     ErrorContext* ctx = error_create_context(code, __FILE__, __LINE__, __func__); \
     if (detail_msg) { \
         snprintf(ctx->details, sizeof(ctx->details), "%s", detail_msg); \
     } \
     error_log_context(ctx); \
     error_send_response(socket_fd, ctx); \
     error_free_context(ctx); \
     return -1; \
 } while(0)

 #define CHECK_OR_ERROR(condition, code) do { \
     if (!(condition)) { \
         RETURN_ERROR(code); \
     } \
 } while(0)

 #define CHECK_NULL_OR_ERROR(ptr, code) do { \
     if ((ptr) == NULL) { \
         RETURN_ERROR(code); \
     } \
 } while(0)

 #define CHECK_SYSCALL_OR_ERROR(result, code) do { \
     if ((result) < 0) { \
         ErrorContext* ctx = error_create_context(code, __FILE__, __LINE__, __func__); \
         ctx->system_errno = errno; \
         snprintf(ctx->details, sizeof(ctx->details), "System error: %s", strerror(errno)); \
         error_log_context(ctx); \
         error_free_context(ctx); \
         return code; \
     } \
 } while(0)

 bool validate_filename(const char* filename);

 bool validate_username(const char* username);

 bool validate_sentence_num(int sentence_num, int max_sentences);

 bool validate_word_index(int word_index, int max_words);

 bool validate_file_path(const char* path);

 bool validate_checkpoint_tag(const char* tag);

 typedef struct {
     unsigned long total_errors;
     unsigned long errors_by_code[100];
     unsigned long critical_errors;
     unsigned long recoverable_errors;
     time_t last_error_time;
     pthread_mutex_t stats_lock;
 } ErrorStats;

 void error_stats_init(void);

 void error_stats_record(ErrorCode code);

 ErrorStats* error_stats_get(void);

 void error_stats_print(void);

 void error_stats_reset(void);

 #endif
