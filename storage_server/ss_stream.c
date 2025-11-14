 #include "ss_stream.h"
 #include "ss_persistence.h"
 #include "ss_file_ops.h"
 #include "ss_logging.h"
 #include <sys/socket.h>
 #include <poll.h>
 #include <ctype.h>

 static StreamOpsStats g_stream_stats = {0};
 static pthread_mutex_t g_stats_lock = PTHREAD_MUTEX_INITIALIZER;
 static bool g_stream_ops_initialized = false;

 int stream_ops_init(void) {
     if (g_stream_ops_initialized) {
         log_warning("Stream operations already initialized");
         return 0;
     }

     pthread_mutex_init(&g_stats_lock, NULL);
     stream_ops_reset_stats();

     g_stream_ops_initialized = true;
     log_info("Stream operations initialized");

     return 0;
 }

 void stream_ops_shutdown(void) {
     if (!g_stream_ops_initialized) {
         return;
     }

     stream_ops_print_stats();

     g_stream_ops_initialized = false;
     log_info("Stream operations shutdown");
 }

 static void record_stream_completed(unsigned long words, unsigned long bytes) {
     pthread_mutex_lock(&g_stats_lock);
     g_stream_stats.streams_completed++;
     g_stream_stats.total_words_streamed += words;
     g_stream_stats.total_bytes_streamed += bytes;
     g_stream_stats.last_stream = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_stream_interrupted(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_stream_stats.streams_interrupted++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_stream_failed(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_stream_stats.streams_failed++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 bool stream_check_connection(int socket_fd) {

     struct pollfd pfd;
     pfd.fd = socket_fd;
     pfd.events = POLLIN | POLLOUT;
     pfd.revents = 0;

     int result = poll(&pfd, 1, 0);

     if (result < 0) {
         log_error("Poll failed: %s", strerror(errno));
         return false;
     }

     if (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) {
         log_debug("Client disconnected (poll revents: %d)", pfd.revents);
         return false;
     }

     char dummy;
     ssize_t sent = send(socket_fd, &dummy, 0, MSG_NOSIGNAL);

     if (sent < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
         log_debug("Client disconnected (send failed: %s)", strerror(errno));
         return false;
     }

     return true;
 }

 void stream_handle_disconnect(int socket_fd __attribute__((unused)), 
                               const char* filename, 
                               const char* username) {
     log_warning("Client disconnected during stream: %s streaming %s", 
                username ? username : "unknown", 
                filename ? filename : "unknown");
     record_stream_interrupted();
 }

 ErrorCode stream_validate_request(const char* filename) {
     if (!filename) {
         return ERR_INVALID_PARAMETER;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     if (!persistence_file_exists(filename)) {
         return ERR_FILE_NOT_FOUND;
     }

     return ERR_SUCCESS;
 }

 int stream_send_word(int socket_fd, const char* word, int word_number,
                      int total_words, bool is_last) {
     if (!word) {
         return -1;
     }

     StreamWordMsg msg;
     memset(&msg, 0, sizeof(StreamWordMsg));

     init_message_header(&msg.header, MSG_SS_STREAM_WORD, "system");
     msg.word_number = word_number;
     msg.total_words = total_words;
     safe_strncpy(msg.word, word, MAX_WORD_LEN);
     msg.is_last = is_last;

     int result = send_message(socket_fd, &msg, MSG_SS_STREAM_WORD);

     if (result < 0) {
         log_error("Failed to send stream word: %s", word);
         return -1;
     }

     log_debug("Streamed word %d/%d: %s", word_number, total_words, word);

     return 0;
 }

 int stream_send_end(int socket_fd) {

     ResponseMsg msg;
     memset(&msg, 0, sizeof(ResponseMsg));

     init_message_header(&msg.header, MSG_SS_STREAM_END, "system");
     msg.status = STATUS_OK;
     safe_strncpy(msg.message, "Stream complete", sizeof(msg.message));
     msg.data_length = 0;

     int result = send_message(socket_fd, &msg, MSG_SS_STREAM_END);

     if (result < 0) {
         log_error("Failed to send stream end marker");
         return -1;
     }

     log_debug("Sent stream end marker");

     return 0;
 }

 ErrorCode stream_file_content(int socket_fd, const char* filename, int delay_ms) {
     if (!filename) {
         return ERR_INVALID_PARAMETER;
     }

     if (delay_ms < 0 || delay_ms > 10000) {
         delay_ms = STREAM_WORD_DELAY_MS;
     }

     size_t content_size;
     char* content = persistence_read_file(filename, &content_size);

     if (!content) {
         log_error("Failed to read file for streaming: %s", filename);
         return ERR_FILE_READ_FAILED;
     }

     if (content_size == 0 || strlen(content) == 0) {
         free(content);
         log_info("Streaming empty file: %s", filename);
         stream_send_end(socket_fd);
         return ERR_SUCCESS;
     }

     int total_words = count_words(content);

     if (total_words == 0) {
         free(content);
         stream_send_end(socket_fd);
         return ERR_SUCCESS;
     }

     log_info("Streaming %d words from %s with %dms delay", 
             total_words, filename, delay_ms);

     char** words_array = NULL;
     int word_count = 0;

     words_array = malloc(total_words * sizeof(char*));
     if (!words_array) {
         free(content);
         return ERR_OUT_OF_MEMORY;
     }

     char* content_copy = strdup(content);
     if (!content_copy) {
         free(content);
         free(words_array);
         return ERR_OUT_OF_MEMORY;
     }

     char* token_state = NULL;
     char* word = strtok_r(content_copy, " \t\n\r", &token_state);

     while (word != NULL && word_count < total_words) {
         words_array[word_count] = strdup(word);
         if (!words_array[word_count]) {

             for (int i = 0; i < word_count; i++) {
                 free(words_array[i]);
             }
             free(words_array);
             free(content_copy);
             free(content);
             return ERR_OUT_OF_MEMORY;
         }

         word_count++;
         word = strtok_r(NULL, " \t\n\r", &token_state);
     }

     free(content_copy);
     free(content);

     for (int i = 0; i < word_count; i++) {

         if (!stream_check_connection(socket_fd)) {
             log_warning("Client disconnected during stream at word %d/%d", 
                        i + 1, word_count);

             for (int j = i; j < word_count; j++) {
                 free(words_array[j]);
             }
             free(words_array);

             record_stream_interrupted();
             return ERR_CONNECTION_LOST;
         }

         bool is_last = (i == word_count - 1);
         int result = stream_send_word(socket_fd, words_array[i], i + 1, 
                                      word_count, is_last);

         if (result < 0) {
             log_error("Failed to send word %d during stream", i + 1);

             for (int j = i; j < word_count; j++) {
                 free(words_array[j]);
             }
             free(words_array);

             record_stream_failed();
             return ERR_SEND_FAILED;
         }

         free(words_array[i]);

         if (!is_last) {
             usleep(delay_ms * 1000);
         }
     }

     free(words_array);

     stream_send_end(socket_fd);

     log_info("Stream completed: %d words streamed from %s", word_count, filename);
     record_stream_completed(word_count, content_size);

     return ERR_SUCCESS;
 }

 int handle_stream(int socket_fd, const StreamRequest* req) {
     if (!req) {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_PARAMETER, "Invalid request");
     }

     log_request("client", 0, req->header.username, "STREAM", req->filename);

     if (!validate_filename(req->filename)) {
         record_stream_failed();
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_FILENAME, "Invalid filename");
     }

     ErrorCode validation = stream_validate_request(req->filename);
     if (validation != ERR_SUCCESS) {
         record_stream_failed();

         if (validation == ERR_FILE_NOT_FOUND) {
             log_error_with_context("STREAM", req->filename, req->header.username,
                                   "File not found");
             SEND_ERROR_AND_RETURN(socket_fd, ERR_FILE_NOT_FOUND, "File not found");
         } else {
             return send_error_response(socket_fd, error_code_to_status(validation),
                                       error_get_message(validation));
         }
     }

     int delay_ms = req->delay_ms;
     if (delay_ms <= 0) {
         delay_ms = STREAM_WORD_DELAY_MS;
     }

     ErrorCode result = stream_file_content(socket_fd, req->filename, delay_ms);

     if (result != ERR_SUCCESS) {
         record_stream_failed();

         if (result == ERR_CONNECTION_LOST) {
             stream_handle_disconnect(socket_fd, req->filename, req->header.username);

             return -1;
         }

         log_error_with_context("STREAM", req->filename, req->header.username,
                               error_get_message(result));
         return send_error_response(socket_fd, error_code_to_status(result),
                                   error_get_message(result));
     }

     log_file_operation("STREAM", req->filename, req->header.username, true);

     return 0;
 }

 StreamOpsStats* stream_ops_get_stats(void) {
     return &g_stream_stats;
 }

 void stream_ops_reset_stats(void) {
     pthread_mutex_lock(&g_stats_lock);
     memset(&g_stream_stats, 0, sizeof(StreamOpsStats));
     pthread_mutex_unlock(&g_stats_lock);
 }

 void stream_ops_print_stats(void) {
     pthread_mutex_lock(&g_stats_lock);

     log_info("=== Stream Operations Statistics ===");
     log_info("Streams Completed: %lu", g_stream_stats.streams_completed);
     log_info("Streams Interrupted: %lu", g_stream_stats.streams_interrupted);
     log_info("Streams Failed: %lu", g_stream_stats.streams_failed);
     log_info("Total Words Streamed: %lu", g_stream_stats.total_words_streamed);
     log_info("Total Bytes Streamed: %lu", g_stream_stats.total_bytes_streamed);

     if (g_stream_stats.last_stream > 0) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&g_stream_stats.last_stream));
         log_info("Last Stream: %s", time_str);
     }

     if (g_stream_stats.streams_completed > 0) {
         double avg_words = (double)g_stream_stats.total_words_streamed / 
                           g_stream_stats.streams_completed;
         double avg_bytes = (double)g_stream_stats.total_bytes_streamed / 
                           g_stream_stats.streams_completed;
         log_info("Average per stream: %.1f words, %.1f bytes", avg_words, avg_bytes);
     }

     pthread_mutex_unlock(&g_stats_lock);
 }
