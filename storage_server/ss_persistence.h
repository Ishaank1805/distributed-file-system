 #ifndef SS_PERSISTENCE_H
 #define SS_PERSISTENCE_H

 #include "ss_common.h"
 #include "ss_errors.h"

 typedef struct {
     char filename[MAX_FILENAME_LEN];
     char owner[MAX_USERNAME_LEN];
     time_t created;
     time_t modified;
     time_t last_accessed;
     size_t size;
     int word_count;
     int char_count;
     int sentence_count;
     uint32_t checksum;
     int version;

     ACLEntry acl[MAX_ACL_ENTRIES];
     int acl_count;
 } PersistentMetadata;

 typedef struct {
     char storage_root[MAX_PATH_LEN];
     char files_dir[MAX_PATH_LEN];
     char metadata_dir[MAX_PATH_LEN];
     char undo_dir[MAX_PATH_LEN];
     char checkpoint_dir[MAX_PATH_LEN];
     char temp_dir[MAX_PATH_LEN];
 } StoragePaths;

 int persistence_init(const char* storage_root);

 void persistence_shutdown(void);

 const StoragePaths* persistence_get_paths(void);

 bool persistence_is_initialized(void);

 ErrorCode persistence_create_file(const char* filename, const char* owner);

 ErrorCode persistence_delete_file(const char* filename);

 bool persistence_file_exists(const char* filename);

 char* persistence_read_file(const char* filename, size_t* size);

 ErrorCode persistence_write_file(const char* filename, const char* content, 
                                  size_t size);

 ErrorCode persistence_append_file(const char* filename, const char* content,
                                   size_t size);

 ErrorCode persistence_copy_file(const char* src_filename, const char* dst_filename);

 ErrorCode persistence_rename_file(const char* old_filename, const char* new_filename);

 size_t persistence_get_file_size(const char* filename);

 ErrorCode persistence_load_metadata(const char* filename, FileMetadata* metadata);

 ErrorCode persistence_save_metadata(const FileMetadata* metadata);

 ErrorCode persistence_update_file_stats(const char* filename, 
                                         const char* content, size_t size);

 ErrorCode persistence_update_access_time(const char* filename);

 ErrorCode persistence_update_modified_time(const char* filename);

 char** persistence_list_files(int* count);

 int persistence_begin_transaction(const char* filename);

 ErrorCode persistence_transaction_write(int transaction_id, const char* content,
                                         size_t size);

 ErrorCode persistence_commit_transaction(int transaction_id);

 ErrorCode persistence_rollback_transaction(int transaction_id);

 ErrorCode persistence_create_backup(const char* filename);

 ErrorCode persistence_restore_backup(const char* filename);

 ErrorCode persistence_delete_backup(const char* filename);

 bool persistence_backup_exists(const char* filename);

 ErrorCode persistence_save_checkpoint(const char* filename, const char* tag,
                                       const char* content, size_t size,
                                       const char* created_by);

 char* persistence_load_checkpoint(const char* filename, const char* tag,
                                   size_t* size);

 ErrorCode persistence_delete_checkpoint(const char* filename, const char* tag);

 char** persistence_list_checkpoints(const char* filename, int* count);

 ErrorCode persistence_get_checkpoint_info(const char* filename, const char* tag,
                                          Checkpoint* checkpoint);

 ErrorCode persistence_save_undo(const char* filename, const char* content,
                                 size_t size, const char* modified_by);

 char* persistence_load_undo(const char* filename, size_t* size);

 ErrorCode persistence_delete_undo(const char* filename);

 bool persistence_undo_exists(const char* filename);

 ErrorCode persistence_verify_file(const char* filename);

 ErrorCode persistence_repair_file(const char* filename);

 ErrorCode persistence_compact_storage(void);

 typedef struct {
     size_t total_files;
     size_t total_size;
     size_t metadata_size;
     size_t undo_size;
     size_t checkpoint_size;
     size_t available_space;
     size_t used_space;
 } StorageStats;

 ErrorCode persistence_get_stats(StorageStats* stats);

 ErrorCode persistence_cleanup(void);

 void persistence_get_file_path(const char* filename, char* path, size_t path_size);

 void persistence_get_metadata_path(const char* filename, char* path, size_t path_size);

 void persistence_get_backup_path(const char* filename, char* path, size_t path_size);

 void persistence_get_checkpoint_path(const char* filename, const char* tag,
                                     char* path, size_t path_size);

 void persistence_get_undo_path(const char* filename, char* path, size_t path_size);

 void persistence_sanitize_filename(char* filename);

 uint32_t persistence_calculate_checksum(const char* content, size_t size);

 bool persistence_verify_checksum(const char* filename);

 void persistence_sync(void);

 size_t persistence_get_disk_usage(void);

 size_t persistence_get_available_space(void);

 bool persistence_has_space(size_t required_size);

 #endif
