 #ifndef SS_FILE_OPS_H
 #define SS_FILE_OPS_H

 #include "ss_common.h"
 #include "ss_errors.h"
 #include "ss_protocol.h"

 int file_ops_init(void);

 void file_ops_shutdown(void);

 int handle_create_file(int socket_fd, const char* filename, const char* username);

 ErrorCode file_ops_create_from_nm(const FileOperationMsg* msg);

 ErrorCode file_ops_handle_acl_update(const NMACLUpdateMsg* msg);

 int handle_read_file(int socket_fd, const char* filename, const char* username);

 ErrorCode file_ops_read_content(const char* filename, char** content, size_t* size);

 ErrorCode file_ops_get_info(const char* filename, FileMetadata* metadata);

 int handle_delete_file(int socket_fd, const char* filename, const char* username);

 ErrorCode file_ops_delete_from_nm(const FileOperationMsg* msg);

 ErrorCode file_ops_list_all(char*** files, int* count);

 ErrorCode file_ops_get_files_for_registration(SSRegistrationMsg* msg);

 bool file_ops_exists(const char* filename);

 bool file_ops_validate_access(const char* filename, const char* username, 
                                AccessType access_type);

 bool file_ops_is_owner(const char* filename, const char* username);

 typedef struct {
     unsigned long creates;
     unsigned long reads;
     unsigned long deletes;
     unsigned long failed_creates;
     unsigned long failed_reads;
     unsigned long failed_deletes;
     time_t last_create;
     time_t last_read;
     time_t last_delete;
 } FileOpsStats;

 FileOpsStats* file_ops_get_stats(void);

 void file_ops_reset_stats(void);

 void file_ops_print_stats(void);

 ErrorCode file_ops_parse_sentences(const char* content, char*** sentences, int* count);

 ErrorCode file_ops_parse_words(const char* sentence, char*** words, int* count);

 char* file_ops_reconstruct_content(char** sentences, int count);

 char* file_ops_format_info(const FileMetadata* metadata);

 void file_ops_calculate_stats(const char* content, int* word_count, 
                               int* char_count, int* sentence_count);

 #endif
