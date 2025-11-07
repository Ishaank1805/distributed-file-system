 #include "ss_logging.h"
 #include <string.h>
 #include <stdlib.h>
 #include <unistd.h>
 #include <sys/stat.h>
 #include <errno.h>
 #include <limits.h>

 static LogConfig g_log_config = {
     .min_level = LOG_LEVEL_INFO,
     .log_to_console = true,
     .log_to_file = true,
     .use_colors = true,
     .include_timestamp = true,
     .include_thread_id = true,
     .include_source_location = true,
     .log_file_path = {0},
     .max_log_file_size = 10 * 1024 * 1024,
     .max_log_files = 5,
     .log_mutex = PTHREAD_MUTEX_INITIALIZER,
     .log_file_handle = NULL
 };

 static bool g_logging_initialized = false;

 static void get_timestamp(char* buffer, size_t size) {
     time_t now = time(NULL);
     struct tm* tm_info = localtime(&now);
     strftime(buffer, size, "%Y-%m-%d %H:%M:%S", tm_info);
 }

 static void get_thread_id(char* buffer, size_t size) {
     pthread_t tid = pthread_self();
     snprintf(buffer, size, "%lu", (unsigned long)tid);
 }

 static int ensure_log_directory_exists(const char* filepath) {
     char dir_path[MAX_PATH_LEN];
     strncpy(dir_path, filepath, sizeof(dir_path) - 1);
     dir_path[sizeof(dir_path) - 1] = '\0';

     char* last_slash = strrchr(dir_path, '/');
     if (last_slash) {
         *last_slash = '\0';

         struct stat st;
         if (stat(dir_path, &st) != 0) {
             if (mkdir(dir_path, 0755) != 0 && errno != EEXIST) {
                 fprintf(stderr, "Failed to create log directory: %s\n", strerror(errno));
                 return -1;
             }
         }
     }

     return 0;
 }

 static int open_log_file(void) {
     if (g_log_config.log_file_handle) {
         fclose(g_log_config.log_file_handle);
         g_log_config.log_file_handle = NULL;
     }

     g_log_config.log_file_handle = fopen(g_log_config.log_file_path, "a");
     if (!g_log_config.log_file_handle) {
         fprintf(stderr, "Failed to open log file: %s - %s\n", 
                 g_log_config.log_file_path, strerror(errno));
         return -1;
     }

     setlinebuf(g_log_config.log_file_handle);

     return 0;
 }

 int log_rotate_now(void) {
     pthread_mutex_lock(&g_log_config.log_mutex);

     if (!g_log_config.log_to_file || !g_log_config.log_file_handle) {
         pthread_mutex_unlock(&g_log_config.log_mutex);
         return 0;
     }

     fclose(g_log_config.log_file_handle);
     g_log_config.log_file_handle = NULL;

     for (int i = g_log_config.max_log_files - 1; i >= 1; i--) {
         char old_name[MAX_PATH_LEN + 20];
         char new_name[MAX_PATH_LEN + 20];

         if (i == 1) {
             snprintf(old_name, sizeof(old_name), "%s", g_log_config.log_file_path);
         } else {
             snprintf(old_name, sizeof(old_name), "%s.%d", g_log_config.log_file_path, i - 1);
         }

         snprintf(new_name, sizeof(new_name), "%s.%d", g_log_config.log_file_path, i);

         struct stat st;
         if (stat(old_name, &st) == 0) {

             rename(old_name, new_name);
         }
     }

     int result = open_log_file();

     pthread_mutex_unlock(&g_log_config.log_mutex);

     if (result == 0) {
         log_info("Log file rotated successfully");
     }

     return result;
 }

 int log_rotate_if_needed(void) {
     if (!g_log_config.log_to_file || !g_log_config.log_file_handle) {
         return 0;
     }

     size_t current_size = log_get_file_size();
     if (current_size >= g_log_config.max_log_file_size) {
         return log_rotate_now();
     }

     return 0;
 }

 size_t log_get_file_size(void) {
     struct stat st;
     if (stat(g_log_config.log_file_path, &st) == 0) {
         return st.st_size;
     }
     return 0;
 }

 int logging_init(const char* log_file_path, LogLevel min_level) {
     pthread_mutex_lock(&g_log_config.log_mutex);

     if (g_logging_initialized) {
         pthread_mutex_unlock(&g_log_config.log_mutex);
         return 0;
     }

     g_log_config.min_level = min_level;

     if (log_file_path) {
         strncpy(g_log_config.log_file_path, log_file_path, 
                 sizeof(g_log_config.log_file_path) - 1);

         if (ensure_log_directory_exists(log_file_path) != 0) {
             pthread_mutex_unlock(&g_log_config.log_mutex);
             return -1;
         }

         if (open_log_file() != 0) {
             pthread_mutex_unlock(&g_log_config.log_mutex);
             return -1;
         }
     }

     g_logging_initialized = true;

     pthread_mutex_unlock(&g_log_config.log_mutex);

     log_info("Logging system initialized - Level: %s, File: %s", 
              log_level_name(min_level), 
              log_file_path ? log_file_path : "none");

     return 0;
 }

 void logging_shutdown(void) {
     pthread_mutex_lock(&g_log_config.log_mutex);

     if (!g_logging_initialized) {
         pthread_mutex_unlock(&g_log_config.log_mutex);
         return;
     }

     log_info("Logging system shutting down");

     if (g_log_config.log_file_handle) {
         fflush(g_log_config.log_file_handle);
         fclose(g_log_config.log_file_handle);
         g_log_config.log_file_handle = NULL;
     }

     g_logging_initialized = false;

     pthread_mutex_unlock(&g_log_config.log_mutex);
 }

 void logging_set_level(LogLevel level) {
     pthread_mutex_lock(&g_log_config.log_mutex);
     g_log_config.min_level = level;
     pthread_mutex_unlock(&g_log_config.log_mutex);
 }

 LogLevel logging_get_level(void) {
     return g_log_config.min_level;
 }

 void logging_set_console_output(bool enabled) {
     pthread_mutex_lock(&g_log_config.log_mutex);
     g_log_config.log_to_console = enabled;
     pthread_mutex_unlock(&g_log_config.log_mutex);
 }

 void logging_set_file_output(bool enabled) {
     pthread_mutex_lock(&g_log_config.log_mutex);
     g_log_config.log_to_file = enabled;
     pthread_mutex_unlock(&g_log_config.log_mutex);
 }

 void logging_set_colors(bool enabled) {
     pthread_mutex_lock(&g_log_config.log_mutex);
     g_log_config.use_colors = enabled;
     pthread_mutex_unlock(&g_log_config.log_mutex);
 }

 const char* log_get_file_path(void) {
     return g_log_config.log_file_path;
 }

 const char* log_level_name(LogLevel level) {
     switch (level) {
         case LOG_LEVEL_DEBUG:    return "DEBUG";
         case LOG_LEVEL_INFO:     return "INFO";
         case LOG_LEVEL_WARNING:  return "WARNING";
         case LOG_LEVEL_ERROR:    return "ERROR";
         case LOG_LEVEL_CRITICAL: return "CRITICAL";
         default:                 return "UNKNOWN";
     }
 }

 const char* log_level_color(LogLevel level) {
     switch (level) {
         case LOG_LEVEL_DEBUG:    return ANSI_COLOR_CYAN;
         case LOG_LEVEL_INFO:     return ANSI_COLOR_GREEN;
         case LOG_LEVEL_WARNING:  return ANSI_COLOR_YELLOW;
         case LOG_LEVEL_ERROR:    return ANSI_COLOR_RED;
         case LOG_LEVEL_CRITICAL: return ANSI_COLOR_BRIGHT_RED;
         default:                 return ANSI_COLOR_RESET;
     }
 }

 void log_flush(void) {
     pthread_mutex_lock(&g_log_config.log_mutex);

     if (g_log_config.log_to_console) {
         fflush(stdout);
         fflush(stderr);
     }

     if (g_log_config.log_to_file && g_log_config.log_file_handle) {
         fflush(g_log_config.log_file_handle);
     }

     pthread_mutex_unlock(&g_log_config.log_mutex);
 }

 void log_message_va(LogLevel level, const char* file, int line,
                     const char* function, const char* format, va_list args) {
    (void)function;

     if (level < g_log_config.min_level) {
         return;
     }

     pthread_mutex_lock(&g_log_config.log_mutex);

     char message[4096];
     vsnprintf(message, sizeof(message), format, args);

     char timestamp[64] = {0};
     if (g_log_config.include_timestamp) {
         get_timestamp(timestamp, sizeof(timestamp));
     }

     char thread_id[32] = {0};
     if (g_log_config.include_thread_id) {
         get_thread_id(thread_id, sizeof(thread_id));
     }

     char location[256] = {0};
     if (g_log_config.include_source_location) {
         const char* filename = strrchr(file, '/');
         filename = filename ? filename + 1 : file;
         snprintf(location, sizeof(location), "%s:%d", filename, line);
     }

     if (g_log_config.log_to_console) {
         FILE* out = (level >= LOG_LEVEL_ERROR) ? stderr : stdout;

         if (g_log_config.use_colors) {
             fprintf(out, "%s[%s]%s ", log_level_color(level), 
                     log_level_name(level), ANSI_COLOR_RESET);
         } else {
             fprintf(out, "[%s] ", log_level_name(level));
         }

         if (g_log_config.include_timestamp) {
             fprintf(out, "[%s] ", timestamp);
         }

         if (g_log_config.include_thread_id) {
             fprintf(out, "[T:%s] ", thread_id);
         }

         if (g_log_config.include_source_location) {
             fprintf(out, "[%s] ", location);
         }

         fprintf(out, "%s\n", message);
         fflush(out);
     }

     if (g_log_config.log_to_file && g_log_config.log_file_handle) {
         fprintf(g_log_config.log_file_handle, "[%s] ", log_level_name(level));

         if (g_log_config.include_timestamp) {
             fprintf(g_log_config.log_file_handle, "[%s] ", timestamp);
         }

         if (g_log_config.include_thread_id) {
             fprintf(g_log_config.log_file_handle, "[T:%s] ", thread_id);
         }

         if (g_log_config.include_source_location) {
             fprintf(g_log_config.log_file_handle, "[%s] ", location);
         }

         fprintf(g_log_config.log_file_handle, "%s\n", message);
         fflush(g_log_config.log_file_handle);
     }

     pthread_mutex_unlock(&g_log_config.log_mutex);

     log_rotate_if_needed();
 }

 void log_message(LogLevel level, const char* file, int line,
                  const char* function, const char* format, ...) {
     va_list args;
     va_start(args, format);
     log_message_va(level, file, line, function, format, args);
     va_end(args);
 }

 void log_client_connection(const char* client_ip, int port, const char* username) {
     log_info("Client connected: %s:%d (user: %s)", 
              client_ip ? client_ip : "unknown", 
              port, 
              username ? username : "anonymous");
 }

 void log_client_disconnection(const char* client_ip, int port, const char* username) {
     log_info("Client disconnected: %s:%d (user: %s)", 
              client_ip ? client_ip : "unknown", 
              port, 
              username ? username : "anonymous");
 }

 void log_file_operation(const char* operation, const char* filename,
                         const char* username, bool success) {
     if (success) {
         log_info("File operation successful: %s on '%s' by %s", 
                  operation, filename, username);
     } else {
         log_error("File operation failed: %s on '%s' by %s", 
                   operation, filename, username);
     }
 }

 void log_error_with_context(const char* operation, const char* filename,
                             const char* username, const char* error_message) {
     log_error("Operation: %s, File: %s, User: %s, Error: %s",
               operation ? operation : "unknown",
               filename ? filename : "unknown",
               username ? username : "unknown",
               error_message ? error_message : "unknown error");
 }

 void log_request(const char* client_ip, int port, const char* username,
                  const char* command, const char* details) {
     log_info("Request from %s:%d [%s]: %s %s",
              client_ip ? client_ip : "unknown",
              port,
              username ? username : "anonymous",
              command ? command : "unknown",
              details ? details : "");
 }

 void log_response(const char* client_ip, int port, int status_code,
                   const char* message) {
     if (status_code >= 200 && status_code < 300) {
         log_info("Response to %s:%d: %d %s",
                  client_ip ? client_ip : "unknown",
                  port,
                  status_code,
                  message ? message : "");
     } else if (status_code >= 400) {
         log_warning("Response to %s:%d: %d %s",
                     client_ip ? client_ip : "unknown",
                     port,
                     status_code,
                     message ? message : "");
     }
 }

 void log_statistics(unsigned long total_operations, unsigned long active_connections,
                    double uptime_hours) {
     log_info("Statistics: Operations=%lu, Active Connections=%lu, Uptime=%.2fh",
              total_operations, active_connections, uptime_hours);
 }

 int log_clear_all(void) {
     pthread_mutex_lock(&g_log_config.log_mutex);

     if (g_log_config.log_file_handle) {
         fclose(g_log_config.log_file_handle);
         g_log_config.log_file_handle = NULL;
     }

     unlink(g_log_config.log_file_path);

     for (int i = 1; i <= g_log_config.max_log_files; i++) {
         char filename[MAX_PATH_LEN + 20];
         snprintf(filename, sizeof(filename), "%s.%d", g_log_config.log_file_path, i);
         unlink(filename);
     }

     int result = open_log_file();

     pthread_mutex_unlock(&g_log_config.log_mutex);

     if (result == 0) {
         log_info("All log files cleared");
     }

     return result;
 }
