 #ifndef SS_STREAM_H
 #define SS_STREAM_H

 #include "ss_common.h"
 #include "ss_errors.h"
 #include "ss_protocol.h"

 int stream_ops_init(void);

 void stream_ops_shutdown(void);

 int handle_stream(int socket_fd, const StreamRequest* req);

 ErrorCode stream_file_content(int socket_fd, const char* filename, int delay_ms);

 int stream_send_word(int socket_fd, const char* word, int word_number, 
                      int total_words, bool is_last);

 int stream_send_end(int socket_fd);

 bool stream_check_connection(int socket_fd);

 void stream_handle_disconnect(int socket_fd, const char* filename, 
                               const char* username);

 ErrorCode stream_validate_request(const char* filename);

 typedef struct {
     unsigned long streams_completed;
     unsigned long streams_interrupted;
     unsigned long streams_failed;
     unsigned long total_words_streamed;
     unsigned long total_bytes_streamed;
     time_t last_stream;
 } StreamOpsStats;

 StreamOpsStats* stream_ops_get_stats(void);

 void stream_ops_reset_stats(void);

 void stream_ops_print_stats(void);

 #endif
