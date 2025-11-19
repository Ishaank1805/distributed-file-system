 #ifndef SS_CHECKPOINTS_H
 #define SS_CHECKPOINTS_H

 #include "ss_common.h"
 #include "ss_errors.h"
 #include "ss_protocol.h"

 int checkpoint_ops_init(void);

 void checkpoint_ops_shutdown(void);

 int handle_checkpoint_create(int socket_fd, const char* filename,
                              const char* tag, const char* username);

 int handle_checkpoint_view(int socket_fd, const char* filename,
                            const char* tag, const char* username);

 int handle_checkpoint_revert(int socket_fd, const char* filename,
                              const char* tag, const char* username);

 int handle_checkpoint_list(int socket_fd, const char* filename,
                            const char* username);

 int handle_checkpoint(int socket_fd, const CheckpointRequest* req);

 ErrorCode checkpoint_create(const char* filename, const char* tag,
                             const char* username);

 ErrorCode checkpoint_get_content(const char* filename, const char* tag,
                                  char** content, size_t* size);

 ErrorCode checkpoint_revert(const char* filename, const char* tag);

 ErrorCode checkpoint_delete(const char* filename, const char* tag);

 ErrorCode checkpoint_list(const char* filename, CheckpointListEntry** checkpoints,
                           int* count);

 bool checkpoint_validate_tag(const char* tag);

 bool checkpoint_exists(const char* filename, const char* tag);

 int checkpoint_count(const char* filename);

 bool checkpoint_at_limit(const char* filename);

 ErrorCode checkpoint_get_info(const char* filename, const char* tag,
                               Checkpoint* info);

 char* checkpoint_format_list(const char* filename,
                              const CheckpointListEntry* checkpoints,
                              int count);

 typedef struct {
     unsigned long checkpoints_created;
     unsigned long checkpoints_reverted;
     unsigned long checkpoints_viewed;
     unsigned long checkpoints_deleted;
     unsigned long checkpoint_failures;
     time_t last_checkpoint;
 } CheckpointOpsStats;

 CheckpointOpsStats* checkpoint_ops_get_stats(void);

 void checkpoint_ops_reset_stats(void);

 void checkpoint_ops_print_stats(void);

 #endif
