 #ifndef SS_WRITE_H
 #define SS_WRITE_H

 #include "ss_common.h"
 #include "ss_errors.h"
 #include "ss_protocol.h"

 int write_ops_init(void);

 void write_ops_shutdown(void);

 typedef struct {
     int session_id;
     int client_fd;
     char filename[MAX_FILENAME_LEN];
     char username[MAX_USERNAME_LEN];
     int sentence_num;
     bool active;
     time_t lock_time;
     pthread_mutex_t session_lock;
     char** modified_sentences;
     int num_sentences;
     int original_num_sentences;
     bool modified;
 } WriteSession;

 int write_ops_acquire_lock(int socket_fd, const char* filename, 
                            int sentence_num, const char* username,
                            int timeout_seconds);

 int write_ops_release_lock(int socket_fd, int session_id);

 bool write_ops_is_sentence_locked(const char* filename, int sentence_num);

 const char* write_ops_get_lock_owner(const char* filename, int sentence_num);

 int handle_write_lock(int socket_fd, const WriteLockRequest* req);

 int handle_write_update(int socket_fd, const WriteUpdateRequest* req);

 int handle_write_release(int socket_fd, const WriteReleaseRequest* req);

 ErrorCode write_ops_update_word(char** sentence, int word_index, const char* content);

 ErrorCode write_ops_split_on_delimiters(const char* sentence, 
                                         char*** sentences, int* count);

 char* write_ops_insert_word(const char* sentence, int word_index, const char* word);

 char* write_ops_replace_word(const char* sentence, int word_index, const char* word);

 WriteSession* write_ops_get_session_by_fd(int client_fd);

 WriteSession* write_ops_get_session_by_id(int session_id);

 bool write_ops_validate_session(int session_id, int client_fd, const char* username);

 void write_ops_cleanup_stale_sessions(void);

 void write_ops_force_release_client_sessions(int client_fd);

bool write_ops_has_active_sessions(const char* filename);

 ErrorCode write_ops_validate_sentence_num(const char* filename, int sentence_num);

 ErrorCode write_ops_validate_word_index(const char* sentence, int word_index);

 typedef struct {
     unsigned long locks_acquired;
     unsigned long locks_released;
     unsigned long lock_timeouts;
     unsigned long lock_conflicts;
     unsigned long write_updates;
     unsigned long sentences_modified;
     unsigned long words_inserted;
     unsigned long failed_writes;
     unsigned long active_sessions;
     time_t last_write;
 } WriteOpsStats;

 WriteOpsStats* write_ops_get_stats(void);

 void write_ops_reset_stats(void);

 void write_ops_print_stats(void);

 void write_ops_print_active_sessions(void);

 void write_ops_print_lock_state(const char* filename);

 #endif
