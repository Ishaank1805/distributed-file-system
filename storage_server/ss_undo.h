 #ifndef SS_UNDO_H
 #define SS_UNDO_H

 #include "ss_common.h"
 #include "ss_errors.h"
 #include "ss_protocol.h"

 int undo_ops_init(void);

 void undo_ops_shutdown(void);

 typedef struct {
     char filename[MAX_FILENAME_LEN];
     char* previous_content;
     size_t content_size;
     char modified_by[MAX_USERNAME_LEN];
     time_t modification_time;
     uint32_t checksum;
 } UndoState;

 int handle_undo(int socket_fd, const UndoRequest* req);

 ErrorCode undo_save_state(const char* filename, const char* current_content,
                           size_t content_size, const char* modified_by);

 ErrorCode undo_restore_file(const char* filename);

 bool undo_is_available(const char* filename);

 ErrorCode undo_get_state(const char* filename, UndoState* state);

 ErrorCode undo_clear_state(const char* filename);

 ErrorCode undo_validate_request(const char* filename);

 bool undo_verify_integrity(const char* filename);

 typedef struct {
     unsigned long undos_performed;
     unsigned long undo_failures;
     unsigned long states_saved;
     unsigned long states_corrupted;
     time_t last_undo;
 } UndoOpsStats;

 UndoOpsStats* undo_ops_get_stats(void);

 void undo_ops_reset_stats(void);

 void undo_ops_print_stats(void);

 #endif
