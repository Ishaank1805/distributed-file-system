#ifndef FILEMETA_H
#define FILEMETA_H
#include <time.h>
#include <stdbool.h>

#define MAX_ACL_ENTRIES 64
#define MAX_FILENAME_LEN 256

#define ACCESS_NONE 0
#define ACCESS_READ 1
#define ACCESS_WRITE 2

typedef struct ACLEntry {
    char username[64];
    int permissions;
} ACLEntry;

typedef enum {
    REQUEST_PENDING = 0,
    REQUEST_APPROVED = 1,
    REQUEST_REJECTED = 2,
    REQUEST_CANCELLED = 3
} RequestStatus;

typedef struct AccessRequest {
    int request_id;
    char filename[MAX_FILENAME_LEN];
    char requester[64];
    char owner[64];
    int requested_permissions;
    time_t requested_at;
    time_t processed_at;
    RequestStatus status;
    char message[256];
    struct AccessRequest *next;
} AccessRequest;

typedef struct FolderMeta {
    char foldername[MAX_FILENAME_LEN];
    char owner[64];
    time_t created_at;
    time_t last_modified;
    struct FolderMeta *parent;
    struct FolderMeta *next;
} FolderMeta;

typedef struct FileMeta {
    char filename[MAX_FILENAME_LEN];
    char display_name[MAX_FILENAME_LEN];
    char folder_path[MAX_FILENAME_LEN];
    char owner[64];
    int ss_id;
    ACLEntry acl[MAX_ACL_ENTRIES];
    int acl_count;

    int word_count;
    int char_count;
    time_t created_at;
    time_t last_modified;
    time_t last_accessed;
    char last_modifier[64];

    char *undo_snapshot;

    struct FileMeta *next;
} FileMeta;

#define FILE_HASH_SIZE 256
extern FileMeta *g_file_map[FILE_HASH_SIZE];

#define FOLDER_HASH_SIZE 256
extern FolderMeta *g_folder_map[FOLDER_HASH_SIZE];

void filemeta_init(void);
FileMeta* filemeta_create(const char *filename, const char *owner, int ss_id);
FileMeta* filemeta_find(const char *filename);
FileMeta* filemeta_find_cached(const char *filename);
int filemeta_delete(const char *filename);
int filemeta_add_access(const char *filename, const char *username, int permissions);
int filemeta_remove_access(const char *filename, const char *username);
int filemeta_check_access(const char *filename, const char *username, int required_perm);
void filemeta_update_stats(FileMeta *fm, int word_count, int char_count, const char *modifier);

void foldermeta_init(void);
FolderMeta* foldermeta_create(const char *foldername, const char *owner);
FolderMeta* foldermeta_find(const char *foldername);
int foldermeta_delete(const char *foldername, bool recursive);
bool foldermeta_is_empty(const char *foldername);
char** foldermeta_list_contents(const char *foldername, int *count);
int foldermeta_move_file(const char *filename, const char *dest_folder);

bool is_valid_folder_path(const char *path);
char* get_parent_folder(const char *path);
char* get_folder_name(const char *path);
bool is_subfolder(const char *parent, const char *child);

int filemeta_save_all(const char *path);
int filemeta_load_all(const char *path);

void filemeta_batch_init(const char *metadata_path, int flush_interval_sec);
void filemeta_batch_shutdown(void);
void filemeta_mark_dirty(void);
void filemeta_force_flush(void);

#define REQUEST_HASH_SIZE 256
extern AccessRequest *g_request_map[REQUEST_HASH_SIZE];
extern int g_next_request_id;

void access_request_init(void);
int access_request_create(const char *filename, const char *requester, 
                          const char *owner, int permissions, const char *message);
AccessRequest* access_request_find(int request_id);
AccessRequest** access_request_list_for_user(const char *username, int *count);
AccessRequest** access_request_list_for_file(const char *filename, int *count);
int access_request_approve(int request_id, const char *approver);
int access_request_reject(int request_id, const char *approver, const char *reason);
int access_request_cancel(int request_id, const char *requester);
int access_request_cleanup_old(int days_old);

int access_request_save_all(const char *path);
int access_request_load_all(const char *path);

#endif
