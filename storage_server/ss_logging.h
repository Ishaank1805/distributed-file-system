 #ifndef SS_LOGGING_H
 #define SS_LOGGING_H

#include "ss_common.h"
 #include <stdio.h>
 #include <stdarg.h>
 #include <stdbool.h>
 #include <time.h>
 #include <pthread.h>

 typedef enum {
     LOG_LEVEL_DEBUG = 0,
     LOG_LEVEL_INFO = 1,
     LOG_LEVEL_WARNING = 2,
     LOG_LEVEL_ERROR = 3,
     LOG_LEVEL_CRITICAL = 4
 } LogLevel;

 typedef struct {
     LogLevel min_level;
     bool log_to_console;
     bool log_to_file;
     bool use_colors;
     bool include_timestamp;
     bool include_thread_id;
     bool include_source_location;
     char log_file_path[256];
     size_t max_log_file_size;
     int max_log_files;
     pthread_mutex_t log_mutex;
     FILE* log_file_handle;
 } LogConfig;

 #define ANSI_COLOR_RESET   "\x1b[0m"
 #define ANSI_COLOR_BLACK   "\x1b[30m"
 #define ANSI_COLOR_RED     "\x1b[31m"
 #define ANSI_COLOR_GREEN   "\x1b[32m"
 #define ANSI_COLOR_YELLOW  "\x1b[33m"
 #define ANSI_COLOR_BLUE    "\x1b[34m"
 #define ANSI_COLOR_MAGENTA "\x1b[35m"
 #define ANSI_COLOR_CYAN    "\x1b[36m"
 #define ANSI_COLOR_WHITE   "\x1b[37m"
 #define ANSI_COLOR_BRIGHT_BLACK   "\x1b[90m"
 #define ANSI_COLOR_BRIGHT_RED     "\x1b[91m"
 #define ANSI_COLOR_BRIGHT_GREEN   "\x1b[92m"
 #define ANSI_COLOR_BRIGHT_YELLOW  "\x1b[93m"
 #define ANSI_COLOR_BRIGHT_BLUE    "\x1b[94m"
 #define ANSI_COLOR_BRIGHT_MAGENTA "\x1b[95m"
 #define ANSI_COLOR_BRIGHT_CYAN    "\x1b[96m"
 #define ANSI_COLOR_BRIGHT_WHITE   "\x1b[97m"

 int logging_init(const char* log_file_path, LogLevel min_level);

 void logging_shutdown(void);

 void logging_set_level(LogLevel level);

 LogLevel logging_get_level(void);

 void logging_set_console_output(bool enabled);

 void logging_set_file_output(bool enabled);

 void logging_set_colors(bool enabled);

 void log_message(LogLevel level, const char* file, int line, 
                  const char* function, const char* format, ...);

 void log_message_va(LogLevel level, const char* file, int line,
                     const char* function, const char* format, va_list args);

 int log_rotate_if_needed(void);

 const char* log_level_name(LogLevel level);

 const char* log_level_color(LogLevel level);

 void log_flush(void);

 #define log_debug(format, ...) \
     log_message(LOG_LEVEL_DEBUG, __FILE__, __LINE__, __func__, format, ##__VA_ARGS__)

 #define log_info(format, ...) \
     log_message(LOG_LEVEL_INFO, __FILE__, __LINE__, __func__, format, ##__VA_ARGS__)

 #define log_warning(format, ...) \
     log_message(LOG_LEVEL_WARNING, __FILE__, __LINE__, __func__, format, ##__VA_ARGS__)

 #define log_error(format, ...) \
     log_message(LOG_LEVEL_ERROR, __FILE__, __LINE__, __func__, format, ##__VA_ARGS__)

 #define log_critical(format, ...) \
     log_message(LOG_LEVEL_CRITICAL, __FILE__, __LINE__, __func__, format, ##__VA_ARGS__)

 #define log_debug_if(condition, format, ...) \
     do { if (condition) log_debug(format, ##__VA_ARGS__); } while(0)

 #define log_info_if(condition, format, ...) \
     do { if (condition) log_info(format, ##__VA_ARGS__); } while(0)

 #define log_warning_if(condition, format, ...) \
     do { if (condition) log_warning(format, ##__VA_ARGS__); } while(0)

 #define log_error_if(condition, format, ...) \
     do { if (condition) log_error(format, ##__VA_ARGS__); } while(0)

 #define log_error_errno(format, ...) \
     log_error(format ": %s", ##__VA_ARGS__, strerror(errno))

 #define log_assert(condition, format, ...) \
     do { \
         if (!(condition)) { \
             log_critical("Assertion failed: %s - " format, #condition, ##__VA_ARGS__); \
         } \
     } while(0)

 void log_client_connection(const char* client_ip, int port, const char* username);

 void log_client_disconnection(const char* client_ip, int port, const char* username);

 void log_file_operation(const char* operation, const char* filename, 
                         const char* username, bool success);

 void log_error_with_context(const char* operation, const char* filename,
                             const char* username, const char* error_message);

 void log_request(const char* client_ip, int port, const char* username,
                  const char* command, const char* details);

 void log_response(const char* client_ip, int port, int status_code,
                   const char* message);

 void log_statistics(unsigned long total_operations, unsigned long active_connections,
                    double uptime_hours);

 size_t log_get_file_size(void);

 int log_rotate_now(void);

 int log_clear_all(void);

 const char* log_get_file_path(void);

 #endif
