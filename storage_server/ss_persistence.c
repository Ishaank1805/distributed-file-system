 #include "ss_persistence.h"
 #include "ss_logging.h"
 #include "ss_protocol.h"
 #include <sys/statvfs.h>
 #include <dirent.h>
 #include <libgen.h>
 #include <fcntl.h>

 static StoragePaths g_storage_paths;
 static bool g_persistence_initialized = false;
 static pthread_rwlock_t g_persistence_lock = PTHREAD_RWLOCK_INITIALIZER;

 #define MAX_TRANSACTIONS 100
 typedef struct {
     int id;
     char filename[MAX_FILENAME_LEN];
     char temp_file[MAX_PATH_LEN * 2];
     FILE* fp;
     bool active;
     pthread_mutex_t lock;
 } Transaction;

 static Transaction g_transactions[MAX_TRANSACTIONS];
 static int g_next_transaction_id = 1;
 static pthread_mutex_t g_transaction_lock = PTHREAD_MUTEX_INITIALIZER;

 static int ensure_dir(const char* path) {
     struct stat st;
     if (stat(path, &st) == 0) {
         if (S_ISDIR(st.st_mode)) {
             return 0;
         } else {
             log_error("Path exists but is not a directory: %s", path);
             return -1;
         }
     }

     char tmp[MAX_PATH_LEN];
     safe_strncpy(tmp, path, sizeof(tmp));

     for (char* p = tmp + 1; *p; p++) {
         if (*p == '/') {
             *p = '\0';
             if (mkdir(tmp, 0755) != 0 && errno != EEXIST) {
                 log_error("Failed to create directory %s: %s", tmp, strerror(errno));
                 return -1;
             }
             *p = '/';
         }
     }

     if (mkdir(tmp, 0755) != 0 && errno != EEXIST) {
         log_error("Failed to create directory %s: %s", tmp, strerror(errno));
         return -1;
     }

     return 0;
 }

static int fsync_directory(const char* dirpath) {
    int fd = open(dirpath, O_RDONLY);
    if (fd < 0) {
        log_error("Failed to open directory for sync: %s", strerror(errno));
        return -1;
    }

    if (fsync(fd) < 0) {
        log_error("Failed to fsync directory: %s", strerror(errno));
        close(fd);
        return -1;
    }

    close(fd);
    return 0;
}

static ErrorCode atomic_write(const char* filepath, const char* content, size_t size) {

     char temp_path[MAX_PATH_LEN];
     snprintf(temp_path, sizeof(temp_path), "%s.tmp.%d", filepath, getpid());

     FILE* fp = fopen(temp_path, "wb");
     if (!fp) {
         log_error("Failed to create temp file %s: %s", temp_path, strerror(errno));
         return ERR_FILE_WRITE_FAILED;
     }

     size_t written = fwrite(content, 1, size, fp);
     if (written != size) {
         log_error("Failed to write complete content: %zu/%zu bytes", written, size);
         fclose(fp);
         unlink(temp_path);
         return ERR_FILE_WRITE_FAILED;
     }

     fflush(fp);
     fsync(fileno(fp));
     fclose(fp);

     if (rename(temp_path, filepath) != 0) {
         log_error("Failed to rename %s to %s: %s", temp_path, filepath, strerror(errno));
         unlink(temp_path);
         return ERR_FILE_WRITE_FAILED;
     }

     char dir_path[MAX_PATH_LEN];
     snprintf(dir_path, sizeof(dir_path), "%s", filepath);
     char* last_slash = strrchr(dir_path, '/');
     if (last_slash) {
         *last_slash = '\0';
         if (fsync_directory(dir_path) < 0) {
             log_warning("Failed to sync directory (rename may not survive crash)");

         }
     }

     return ERR_SUCCESS;
 }

static uint32_t calculate_metadata_checksum(const PersistentMetadata* pmeta) {
    char checksum_buf[1024];
    int offset = 0;

    memcpy(checksum_buf + offset, pmeta->filename, MAX_FILENAME_LEN);
    offset += MAX_FILENAME_LEN;

    memcpy(checksum_buf + offset, pmeta->owner, MAX_USERNAME_LEN);
    offset += MAX_USERNAME_LEN;

    memcpy(checksum_buf + offset, &pmeta->created, sizeof(time_t));
    offset += sizeof(time_t);

    memcpy(checksum_buf + offset, &pmeta->modified, sizeof(time_t));
    offset += sizeof(time_t);

    memcpy(checksum_buf + offset, &pmeta->last_accessed, sizeof(time_t));
    offset += sizeof(time_t);

    memcpy(checksum_buf + offset, &pmeta->size, sizeof(size_t));
    offset += sizeof(size_t);

    memcpy(checksum_buf + offset, &pmeta->word_count, sizeof(int));
    offset += sizeof(int);

    memcpy(checksum_buf + offset, &pmeta->char_count, sizeof(int));
    offset += sizeof(int);

    memcpy(checksum_buf + offset, &pmeta->sentence_count, sizeof(int));
    offset += sizeof(int);

    memcpy(checksum_buf + offset, &pmeta->version, sizeof(int));
    offset += sizeof(int);

    return calculate_checksum(checksum_buf, offset);
}

 static char* read_file_content_internal(const char* filepath, size_t* size) {
     FILE* fp = fopen(filepath, "rb");
     if (!fp) {
         log_error("Failed to open file %s: %s", filepath, strerror(errno));
         return NULL;
     }

     fseek(fp, 0, SEEK_END);
     long file_size = ftell(fp);
     fseek(fp, 0, SEEK_SET);

     if (file_size < 0) {
         log_error("Failed to get file size: %s", filepath);
         fclose(fp);
         return NULL;
     }

     if (file_size > MAX_CONTENT_SIZE) {
         log_error("File too large: %ld bytes", file_size);
         fclose(fp);
         return NULL;
     }

     char* content = malloc(file_size + 1);
     if (!content) {
         log_error("Failed to allocate buffer for file content");
         fclose(fp);
         return NULL;
     }

     size_t read = fread(content, 1, file_size, fp);
     fclose(fp);

     if (read != (size_t)file_size) {
         log_error("Failed to read complete file: %zu/%ld bytes", read, file_size);
         free(content);
         return NULL;
     }

     content[file_size] = '\0';

     if (size) {
         *size = file_size;
     }

     return content;
 }

 int persistence_init(const char* storage_root) {
     pthread_rwlock_wrlock(&g_persistence_lock);

     if (g_persistence_initialized) {
         pthread_rwlock_unlock(&g_persistence_lock);
         log_warning("Persistence already initialized");
         return 0;
     }

     safe_strncpy(g_storage_paths.storage_root, storage_root, MAX_PATH_LEN);
     snprintf(g_storage_paths.files_dir, MAX_PATH_LEN, "%s/files", storage_root);
     snprintf(g_storage_paths.metadata_dir, MAX_PATH_LEN, "%s/.metadata", storage_root);
     snprintf(g_storage_paths.undo_dir, MAX_PATH_LEN, "%s/.undo", storage_root);
     snprintf(g_storage_paths.checkpoint_dir, MAX_PATH_LEN, "%s/.checkpoints", storage_root);
     snprintf(g_storage_paths.temp_dir, MAX_PATH_LEN, "%s/.temp", storage_root);

     if (ensure_dir(g_storage_paths.storage_root) != 0 ||
         ensure_dir(g_storage_paths.files_dir) != 0 ||
         ensure_dir(g_storage_paths.metadata_dir) != 0 ||
         ensure_dir(g_storage_paths.undo_dir) != 0 ||
         ensure_dir(g_storage_paths.checkpoint_dir) != 0 ||
         ensure_dir(g_storage_paths.temp_dir) != 0) {
         pthread_rwlock_unlock(&g_persistence_lock);
         log_error("Failed to create storage directories");
         return -1;
     }

     for (int i = 0; i < MAX_TRANSACTIONS; i++) {
         g_transactions[i].id = 0;
         g_transactions[i].active = false;
         pthread_mutex_init(&g_transactions[i].lock, NULL);
     }

     g_persistence_initialized = true;

     pthread_rwlock_unlock(&g_persistence_lock);

     log_info("Persistence initialized: %s", storage_root);

     int file_count;
     char** files = persistence_list_files(&file_count);
     if (files) {
         log_info("Found %d existing files in storage", file_count);
         for (int i = 0; i < file_count; i++) {
             free(files[i]);
         }
         free(files);
     }

     return 0;
 }

 void persistence_shutdown(void) {
     pthread_rwlock_wrlock(&g_persistence_lock);

     if (!g_persistence_initialized) {
         pthread_rwlock_unlock(&g_persistence_lock);
         return;
     }

     pthread_mutex_lock(&g_transaction_lock);
     for (int i = 0; i < MAX_TRANSACTIONS; i++) {
         if (g_transactions[i].active) {
             if (g_transactions[i].fp) {
                 fclose(g_transactions[i].fp);
             }
             unlink(g_transactions[i].temp_file);
             g_transactions[i].active = false;
         }
     }
     pthread_mutex_unlock(&g_transaction_lock);

     sync();

     g_persistence_initialized = false;

     pthread_rwlock_unlock(&g_persistence_lock);

     log_info("Persistence shutdown complete");
 }

 const StoragePaths* persistence_get_paths(void) {
     return &g_storage_paths;
 }

 bool persistence_is_initialized(void) {
     return g_persistence_initialized;
 }

 void persistence_get_file_path(const char* filename, char* path, size_t path_size) {
     snprintf(path, path_size, "%s/%s", g_storage_paths.files_dir, filename);
 }

 void persistence_get_metadata_path(const char* filename, char* path, size_t path_size) {
     snprintf(path, path_size, "%s/%s.meta", g_storage_paths.metadata_dir, filename);
 }

 void persistence_get_backup_path(const char* filename, char* path, size_t path_size) {
     snprintf(path, path_size, "%s/%s.backup", g_storage_paths.files_dir, filename);
 }

 void persistence_get_checkpoint_path(const char* filename, const char* tag,
                                     char* path, size_t path_size) {
     snprintf(path, path_size, "%s/%s.%s", g_storage_paths.checkpoint_dir, 
              filename, tag);
 }

 void persistence_get_undo_path(const char* filename, char* path, size_t path_size) {
     snprintf(path, path_size, "%s/%s.undo", g_storage_paths.undo_dir, filename);
 }

 void persistence_sanitize_filename(char* filename) {
     if (!filename) return;

     for (char* p = filename; *p; p++) {
         if (*p == '/' || *p == '\\' || *p == '.') {
             *p = '_';
         }
     }
 }

 ErrorCode persistence_create_file(const char* filename, const char* owner) {
     if (!g_persistence_initialized) {
         return ERR_INVALID_STATE;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     if (!validate_username(owner)) {
         return ERR_INVALID_USERNAME;
     }

     pthread_rwlock_wrlock(&g_persistence_lock);

     if (persistence_file_exists(filename)) {
         pthread_rwlock_unlock(&g_persistence_lock);
         return ERR_FILE_ALREADY_EXISTS;
     }

     char filepath[MAX_PATH_LEN];
     persistence_get_file_path(filename, filepath, sizeof(filepath));

    char* last_slash = strrchr(filepath, '/');
    if (last_slash && last_slash != filepath) {
        char dir_path[MAX_PATH_LEN];
        size_t dir_len = last_slash - filepath;
        memcpy(dir_path, filepath, dir_len);
        dir_path[dir_len] = '\0';

        char temp_path[MAX_PATH_LEN];
        char* p = dir_path;
        if (*p == '/') p++;

        while (*p) {
            char* slash = strchr(p, '/');
            if (slash) {
                size_t len = slash - dir_path;
                memcpy(temp_path, dir_path, len);
                temp_path[len] = '\0';
                mkdir(temp_path, 0755);
                p = slash + 1;
            } else {
                mkdir(dir_path, 0755);
                break;
            }
        }
    }

     FILE* fp = fopen(filepath, "w");
     if (!fp) {
         pthread_rwlock_unlock(&g_persistence_lock);
         log_error("Failed to create file %s: %s", filepath, strerror(errno));
         return ERR_FILE_WRITE_FAILED;
     }
     fclose(fp);

     FileMetadata metadata;
     memset(&metadata, 0, sizeof(FileMetadata));
     safe_strncpy(metadata.filename, filename, MAX_FILENAME_LEN);
     safe_strncpy(metadata.owner, owner, MAX_USERNAME_LEN);

     time_t now = time(NULL);
     metadata.created = now;
     metadata.modified = now;
     metadata.last_accessed = now;
     metadata.size = 0;
     metadata.word_count = 0;
     metadata.char_count = 0;
     metadata.sentence_count = 0;

     persistence_get_file_path(filename, metadata.storage_path, MAX_PATH_LEN);
     pthread_rwlock_init(&metadata.metadata_lock, NULL);

     ErrorCode result = persistence_save_metadata(&metadata);

     pthread_rwlock_unlock(&g_persistence_lock);

     if (result != ERR_SUCCESS) {
         unlink(filepath);
     }

     return result;
 }

 ErrorCode persistence_delete_file(const char* filename) {
     if (!g_persistence_initialized) {
         return ERR_INVALID_STATE;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     pthread_rwlock_wrlock(&g_persistence_lock);

     if (!persistence_file_exists(filename)) {
         pthread_rwlock_unlock(&g_persistence_lock);
         return ERR_FILE_NOT_FOUND;
     }

     char filepath[MAX_PATH_LEN];
     persistence_get_file_path(filename, filepath, sizeof(filepath));

     if (unlink(filepath) != 0 && errno != ENOENT) {
         pthread_rwlock_unlock(&g_persistence_lock);
         log_error("Failed to delete file %s: %s", filepath, strerror(errno));
         return ERR_FILE_DELETE_FAILED;
     }

     char metapath[MAX_PATH_LEN];
     persistence_get_metadata_path(filename, metapath, sizeof(metapath));
     unlink(metapath);

     char backuppath[MAX_PATH_LEN];
     persistence_get_backup_path(filename, backuppath, sizeof(backuppath));
     unlink(backuppath);

     char undopath[MAX_PATH_LEN];
     persistence_get_undo_path(filename, undopath, sizeof(undopath));
     unlink(undopath);

     DIR* dir = opendir(g_storage_paths.checkpoint_dir);
     if (dir) {
         struct dirent* entry;
         char prefix[MAX_FILENAME_LEN + 2];
         snprintf(prefix, sizeof(prefix), "%s.", filename);

         while ((entry = readdir(dir)) != NULL) {
             if (strncmp(entry->d_name, prefix, strlen(prefix)) == 0) {
                 char checkpoint_path[MAX_PATH_LEN * 2];
                 snprintf(checkpoint_path, sizeof(checkpoint_path), "%s/%s",
                         g_storage_paths.checkpoint_dir, entry->d_name);
                 unlink(checkpoint_path);
             }
         }
         closedir(dir);
     }

     pthread_rwlock_unlock(&g_persistence_lock);

     return ERR_SUCCESS;
 }

 bool persistence_file_exists(const char* filename) {
     char filepath[MAX_PATH_LEN];
     persistence_get_file_path(filename, filepath, sizeof(filepath));

     struct stat st;
     return stat(filepath, &st) == 0 && S_ISREG(st.st_mode);
 }

 char* persistence_read_file(const char* filename, size_t* size) {
     if (!g_persistence_initialized) {
         return NULL;
     }

     if (!validate_filename(filename)) {
         return NULL;
     }

     pthread_rwlock_rdlock(&g_persistence_lock);

     if (!persistence_file_exists(filename)) {
         pthread_rwlock_unlock(&g_persistence_lock);
         return NULL;
     }

     char filepath[MAX_PATH_LEN];
     persistence_get_file_path(filename, filepath, sizeof(filepath));

     char* content = read_file_content_internal(filepath, size);

     pthread_rwlock_unlock(&g_persistence_lock);

     if (content) {
         persistence_update_access_time(filename);
     }

     return content;
 }

 ErrorCode persistence_write_file(const char* filename, const char* content, 
                                  size_t size) {
     if (!g_persistence_initialized) {
         return ERR_INVALID_STATE;
     }

     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     if (!content) {
         return ERR_INVALID_PARAMETER;
     }

     if (size > MAX_CONTENT_SIZE) {
         return ERR_FILE_TOO_LARGE;
     }

     if (!persistence_has_space(size)) {
         return ERR_DISK_FULL;
     }

     pthread_rwlock_wrlock(&g_persistence_lock);

     if (!persistence_file_exists(filename)) {
         pthread_rwlock_unlock(&g_persistence_lock);
         return ERR_FILE_NOT_FOUND;
     }

     char filepath[MAX_PATH_LEN];
     persistence_get_file_path(filename, filepath, sizeof(filepath));

     ErrorCode result = atomic_write(filepath, content, size);

     if (result == ERR_SUCCESS) {
         persistence_update_file_stats(filename, content, size);
         persistence_update_modified_time(filename);
     }

     pthread_rwlock_unlock(&g_persistence_lock);

     return result;
 }

 ErrorCode persistence_append_file(const char* filename, const char* content,
                                   size_t size) {
     if (!g_persistence_initialized) {
         return ERR_INVALID_STATE;
     }

     pthread_rwlock_wrlock(&g_persistence_lock);

     size_t existing_size;
     char* existing = persistence_read_file(filename, &existing_size);
     if (!existing && persistence_file_exists(filename)) {
         pthread_rwlock_unlock(&g_persistence_lock);
         return ERR_FILE_READ_FAILED;
     }

     size_t new_size = existing_size + size;
     if (new_size > MAX_CONTENT_SIZE) {
         SAFE_FREE(existing);
         pthread_rwlock_unlock(&g_persistence_lock);
         return ERR_FILE_TOO_LARGE;
     }

     char* new_content = malloc(new_size + 1);
     if (!new_content) {
         SAFE_FREE(existing);
         pthread_rwlock_unlock(&g_persistence_lock);
         return ERR_OUT_OF_MEMORY;
     }

     if (existing) {
         memcpy(new_content, existing, existing_size);
         SAFE_FREE(existing);
     }
     memcpy(new_content + existing_size, content, size);
     new_content[new_size] = '\0';

     ErrorCode result = persistence_write_file(filename, new_content, new_size);

     SAFE_FREE(new_content);
     pthread_rwlock_unlock(&g_persistence_lock);

     return result;
 }

 ErrorCode persistence_copy_file(const char* src_filename, const char* dst_filename) {
     if (!src_filename || !dst_filename) {
         return ERR_INVALID_PARAMETER;
     }

     size_t size;
     char* content = persistence_read_file(src_filename, &size);
     if (!content) {
         return ERR_FILE_READ_FAILED;
     }

     FileMetadata src_meta;
     ErrorCode result = persistence_load_metadata(src_filename, &src_meta);
     if (result != ERR_SUCCESS) {
         free(content);
         return result;
     }

     result = persistence_create_file(dst_filename, src_meta.owner);
     if (result != ERR_SUCCESS) {
         free(content);
         return result;
     }

     result = persistence_write_file(dst_filename, content, size);

     free(content);

     return result;
 }

 ErrorCode persistence_rename_file(const char* old_filename, const char* new_filename) {
     if (!old_filename || !new_filename) {
         return ERR_INVALID_PARAMETER;
     }

     if (!persistence_file_exists(old_filename)) {
         return ERR_FILE_NOT_FOUND;
     }

     if (persistence_file_exists(new_filename)) {
         return ERR_FILE_ALREADY_EXISTS;
     }

     char old_path[MAX_PATH_LEN], new_path[MAX_PATH_LEN];
     persistence_get_file_path(old_filename, old_path, sizeof(old_path));
     persistence_get_file_path(new_filename, new_path, sizeof(new_path));

     if (rename(old_path, new_path) != 0) {
         log_error("Failed to rename file: %s", strerror(errno));
         return ERR_FILE_WRITE_FAILED;
     }

     char old_meta[MAX_PATH_LEN], new_meta[MAX_PATH_LEN];
     persistence_get_metadata_path(old_filename, old_meta, sizeof(old_meta));
     persistence_get_metadata_path(new_filename, new_meta, sizeof(new_meta));
     rename(old_meta, new_meta);

     return ERR_SUCCESS;
 }

 size_t persistence_get_file_size(const char* filename) {
     char filepath[MAX_PATH_LEN];
     persistence_get_file_path(filename, filepath, sizeof(filepath));

     struct stat st;
     if (stat(filepath, &st) == 0) {
         return st.st_size;
     }
     return 0;
 }

 ErrorCode persistence_save_metadata(const FileMetadata* metadata) {
     if (!metadata) {
         return ERR_INVALID_PARAMETER;
     }

     char metapath[MAX_PATH_LEN];
     persistence_get_metadata_path(metadata->filename, metapath, sizeof(metapath));

     char* last_slash = strrchr(metapath, '/');
     if (last_slash && last_slash != metapath) {
         char dir_path[MAX_PATH_LEN];
         size_t dir_len = last_slash - metapath;
         memcpy(dir_path, metapath, dir_len);
         dir_path[dir_len] = '\0';

         char temp_path[MAX_PATH_LEN];
         char* p = dir_path;
         if (*p == '/') p++;

         while (*p) {
             char* slash = strchr(p, '/');
             if (slash) {
                 size_t len = slash - dir_path;
                 memcpy(temp_path, dir_path, len);
                 temp_path[len] = '\0';
                 mkdir(temp_path, 0755);
             }

             if (slash) {
                 p = slash + 1;
             } else {
                 break;
             }
         }

         mkdir(dir_path, 0755);
     }

     PersistentMetadata pmeta;
     memset(&pmeta, 0, sizeof(PersistentMetadata));

    safe_strncpy(pmeta.filename, metadata->filename, MAX_FILENAME_LEN);
    safe_strncpy(pmeta.owner, metadata->owner, MAX_USERNAME_LEN);
    pmeta.created = metadata->created;
    pmeta.modified = metadata->modified;
    pmeta.last_accessed = metadata->last_accessed;
    pmeta.size = metadata->size;
    pmeta.word_count = metadata->word_count;
    pmeta.char_count = metadata->char_count;
    pmeta.sentence_count = metadata->sentence_count;
    pmeta.version = 1;

    pmeta.acl_count = metadata->acl_count;
    for (int i = 0; i < metadata->acl_count && i < MAX_ACL_ENTRIES; i++) {
        memcpy(&pmeta.acl[i], &metadata->acl[i], sizeof(ACLEntry));
    }

    pmeta.checksum = 0;

    pmeta.checksum = calculate_metadata_checksum(&pmeta);

     ErrorCode result = atomic_write(metapath, (char*)&pmeta, sizeof(PersistentMetadata));

     if (result != ERR_SUCCESS) {
         log_error("Failed to save metadata for %s", metadata->filename);
     }

     return result;
 }

 ErrorCode persistence_load_metadata(const char* filename, FileMetadata* metadata) {
     if (!filename || !metadata) {
         return ERR_INVALID_PARAMETER;
     }

     char metapath[MAX_PATH_LEN];
     persistence_get_metadata_path(filename, metapath, sizeof(metapath));

     FILE* fp = fopen(metapath, "rb");
     if (!fp) {
         log_error("Failed to open metadata file %s: %s", metapath, strerror(errno));
         return ERR_FILE_NOT_FOUND;
     }

     PersistentMetadata pmeta;
     size_t read = fread(&pmeta, 1, sizeof(PersistentMetadata), fp);
     fclose(fp);

     if (read != sizeof(PersistentMetadata)) {
         log_error("Failed to read metadata file %s", metapath);
         return ERR_FILE_CORRUPTED;
     }

    uint32_t stored_checksum = pmeta.checksum;
    pmeta.checksum = 0;

    uint32_t calc_checksum_new = calculate_metadata_checksum(&pmeta);

    bool checksum_valid = false;
    if (calc_checksum_new == stored_checksum) {
        checksum_valid = true;
    } else {

        uint32_t calc_checksum_old1 = calculate_checksum((char*)&pmeta, sizeof(PersistentMetadata));
        if (calc_checksum_old1 == stored_checksum) {
            checksum_valid = true;
            log_warning("Metadata for %s uses old checksum format (with padding), will be updated on next save", 
                       filename);
        } else {

            uint32_t calc_checksum_old2 = calculate_checksum((char*)&pmeta, 
                                                             sizeof(PersistentMetadata) - sizeof(uint32_t));
            if (calc_checksum_old2 == stored_checksum) {
                checksum_valid = true;
                log_warning("Metadata for %s uses old checksum format, will be updated on next save", 
                           filename);
            }
        }
    }

    if (!checksum_valid) {
        log_error("Metadata checksum mismatch for %s (expected: %u, got: %u)", 
                 filename, stored_checksum, calc_checksum_new);
        return ERR_FILE_CORRUPTED;
    }
    pmeta.checksum = stored_checksum;
     memset(metadata, 0, sizeof(FileMetadata));
     safe_strncpy(metadata->filename, pmeta.filename, MAX_FILENAME_LEN);
     safe_strncpy(metadata->owner, pmeta.owner, MAX_USERNAME_LEN);
     metadata->created = pmeta.created;
     metadata->modified = pmeta.modified;
     metadata->last_accessed = pmeta.last_accessed;
     metadata->size = pmeta.size;
     metadata->word_count = pmeta.word_count;
     metadata->char_count = pmeta.char_count;
     metadata->sentence_count = pmeta.sentence_count;

     metadata->acl_count = pmeta.acl_count;
     for (int i = 0; i < pmeta.acl_count && i < MAX_ACL_ENTRIES; i++) {
         memcpy(&metadata->acl[i], &pmeta.acl[i], sizeof(ACLEntry));
     }

     persistence_get_file_path(filename, metadata->storage_path, MAX_PATH_LEN);
     pthread_rwlock_init(&metadata->metadata_lock, NULL);

     return ERR_SUCCESS;
 }

 ErrorCode persistence_update_file_stats(const char* filename, 
                                         const char* content, size_t size) {
     if (!filename || !content) {
         return ERR_INVALID_PARAMETER;
     }

     FileMetadata metadata;
     ErrorCode result = persistence_load_metadata(filename, &metadata);
     if (result != ERR_SUCCESS) {
         return result;
     }

     metadata.size = size;
     metadata.char_count = count_characters(content);
     metadata.word_count = count_words(content);

     int sentence_count = 0;
     for (size_t i = 0; i < size; i++) {
         if (content[i] == '.' || content[i] == '!' || content[i] == '?') {
             sentence_count++;
         }
     }
     metadata.sentence_count = sentence_count > 0 ? sentence_count : 0;

     return persistence_save_metadata(&metadata);
 }

 ErrorCode persistence_update_access_time(const char* filename) {
     FileMetadata metadata;
     ErrorCode result = persistence_load_metadata(filename, &metadata);
     if (result != ERR_SUCCESS) {
         return result;
     }

     metadata.last_accessed = time(NULL);
     return persistence_save_metadata(&metadata);
 }

 ErrorCode persistence_update_modified_time(const char* filename) {
     FileMetadata metadata;
     ErrorCode result = persistence_load_metadata(filename, &metadata);
     if (result != ERR_SUCCESS) {
         return result;
     }

     metadata.modified = time(NULL);
     return persistence_save_metadata(&metadata);
 }

static int scan_directory_recursive(const char* dirpath, const char* prefix, 
                                    char*** files_ptr, int* count_ptr, int* capacity_ptr) {
    DIR* dir = opendir(dirpath);
    if (!dir) {
        log_warning("Failed to open directory %s: %s", dirpath, strerror(errno));
        return 0;
    }

    struct dirent* entry;
    while ((entry = readdir(dir)) != NULL) {

        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
            continue;
        }

        char full_path[MAX_PATH_LEN];
        snprintf(full_path, sizeof(full_path), "%s/%s", dirpath, entry->d_name);

        char rel_path[MAX_FILENAME_LEN];
        if (prefix && prefix[0]) {
            snprintf(rel_path, sizeof(rel_path), "%s/%s", prefix, entry->d_name);
        } else {
            snprintf(rel_path, sizeof(rel_path), "%s", entry->d_name);
        }

        struct stat st;
        if (stat(full_path, &st) != 0) {
            continue;
        }

        if (S_ISDIR(st.st_mode)) {

            scan_directory_recursive(full_path, rel_path, files_ptr, count_ptr, capacity_ptr);
        } else if (S_ISREG(st.st_mode)) {

            if (strstr(entry->d_name, ".tmp") || strstr(entry->d_name, ".backup")) {
                continue;
            }

            if (*count_ptr >= *capacity_ptr) {
                *capacity_ptr *= 2;
                char** new_files = realloc(*files_ptr, (*capacity_ptr) * sizeof(char*));
                if (!new_files) {
                    closedir(dir);
                    return -1;
                }
                *files_ptr = new_files;
            }

            (*files_ptr)[*count_ptr] = strdup(rel_path);
            if ((*files_ptr)[*count_ptr]) {
                log_debug("Found file: %s", rel_path);
                (*count_ptr)++;
            }
        }
    }

    closedir(dir);
    return 0;
}

char** persistence_list_files(int* count) {
     if (!count) return NULL;

     *count = 0;

     char** files = NULL;
     int capacity = 16;
     int file_count = 0;

     files = malloc(capacity * sizeof(char*));
     if (!files) return NULL;

     scan_directory_recursive(g_storage_paths.files_dir, "", &files, &file_count, &capacity);

     *count = file_count;

     if (file_count == 0) {
         free(files);
         return NULL;
     }

     return files;
 }

 ErrorCode persistence_save_checkpoint(const char* filename, const char* tag,
                                       const char* content, size_t size,
                                       const char* created_by) {
     if (!validate_filename(filename) || !validate_checkpoint_tag(tag)) {
         return ERR_INVALID_PARAMETER;
     }

     char checkpoint_path[MAX_PATH_LEN];
     persistence_get_checkpoint_path(filename, tag, checkpoint_path, sizeof(checkpoint_path));

     struct stat st;
     if (stat(checkpoint_path, &st) == 0) {
         return ERR_CHECKPOINT_ALREADY_EXISTS;
     }

     ErrorCode result = atomic_write(checkpoint_path, content, size);

     if (result == ERR_SUCCESS) {
         log_info("Checkpoint created: %s (%s) by %s", filename, tag, created_by);
     }

     return result;
 }

 char* persistence_load_checkpoint(const char* filename, const char* tag, size_t* size) {
     if (!validate_filename(filename) || !validate_checkpoint_tag(tag)) {
         return NULL;
     }

     char checkpoint_path[MAX_PATH_LEN];
     persistence_get_checkpoint_path(filename, tag, checkpoint_path, sizeof(checkpoint_path));

     return read_file_content_internal(checkpoint_path, size);
 }

 ErrorCode persistence_delete_checkpoint(const char* filename, const char* tag) {
     if (!validate_filename(filename) || !validate_checkpoint_tag(tag)) {
         return ERR_INVALID_PARAMETER;
     }

     char checkpoint_path[MAX_PATH_LEN];
     persistence_get_checkpoint_path(filename, tag, checkpoint_path, sizeof(checkpoint_path));

     if (unlink(checkpoint_path) != 0) {
         if (errno == ENOENT) {
             return ERR_CHECKPOINT_NOT_FOUND;
         }
         return ERR_CHECKPOINT_FAILED;
     }

     return ERR_SUCCESS;
 }

 char** persistence_list_checkpoints(const char* filename, int* count) {
     if (!count) return NULL;

     *count = 0;

     DIR* dir = opendir(g_storage_paths.checkpoint_dir);
     if (!dir) {
         return NULL;
     }

     char prefix[MAX_FILENAME_LEN + 2];
     snprintf(prefix, sizeof(prefix), "%s.", filename);
     size_t prefix_len = strlen(prefix);

     int checkpoint_count = 0;
     struct dirent* entry;
     while ((entry = readdir(dir)) != NULL) {
         if (strncmp(entry->d_name, prefix, prefix_len) == 0) {
             checkpoint_count++;
         }
     }

     if (checkpoint_count == 0) {
         closedir(dir);
         return NULL;
     }

     char** tags = malloc(checkpoint_count * sizeof(char*));
     if (!tags) {
         closedir(dir);
         return NULL;
     }

     rewinddir(dir);
     int i = 0;
     while ((entry = readdir(dir)) != NULL && i < checkpoint_count) {
         if (strncmp(entry->d_name, prefix, prefix_len) == 0) {

             tags[i] = strdup(entry->d_name + prefix_len);
             if (tags[i]) {
                 i++;
             }
         }
     }

     closedir(dir);
     *count = i;

     return tags;
 }

 ErrorCode persistence_get_checkpoint_info(const char* filename, const char* tag,
                                          Checkpoint* checkpoint) {
     if (!filename || !tag || !checkpoint) {
         return ERR_INVALID_PARAMETER;
     }

     char checkpoint_path[MAX_PATH_LEN];
     persistence_get_checkpoint_path(filename, tag, checkpoint_path, sizeof(checkpoint_path));

     struct stat st;
     if (stat(checkpoint_path, &st) != 0) {
         return ERR_CHECKPOINT_NOT_FOUND;
     }

     memset(checkpoint, 0, sizeof(Checkpoint));
     safe_strncpy(checkpoint->filename, filename, MAX_FILENAME_LEN);
     safe_strncpy(checkpoint->tag, tag, MAX_CHECKPOINT_TAG_LEN);
     checkpoint->content_size = st.st_size;
     checkpoint->created = st.st_mtime;

     checkpoint->content = read_file_content_internal(checkpoint_path, &checkpoint->content_size);

     return ERR_SUCCESS;
 }

 ErrorCode persistence_save_undo(const char* filename, const char* content,
                                 size_t size, const char* modified_by) {
     if (!validate_filename(filename)) {
         return ERR_INVALID_PARAMETER;
     }

     char undo_path[MAX_PATH_LEN];
     persistence_get_undo_path(filename, undo_path, sizeof(undo_path));

     ErrorCode result = atomic_write(undo_path, content, size);

     if (result == ERR_SUCCESS) {
         log_debug("Undo state saved for %s by %s", filename, modified_by);
     }

     return result;
 }

 char* persistence_load_undo(const char* filename, size_t* size) {
     if (!validate_filename(filename)) {
         return NULL;
     }

     char undo_path[MAX_PATH_LEN];
     persistence_get_undo_path(filename, undo_path, sizeof(undo_path));

     return read_file_content_internal(undo_path, size);
 }

 ErrorCode persistence_delete_undo(const char* filename) {
     if (!validate_filename(filename)) {
         return ERR_INVALID_PARAMETER;
     }

     char undo_path[MAX_PATH_LEN];
     persistence_get_undo_path(filename, undo_path, sizeof(undo_path));

     if (unlink(undo_path) != 0 && errno != ENOENT) {
         return ERR_UNDO_FAILED;
     }

     return ERR_SUCCESS;
 }

 bool persistence_undo_exists(const char* filename) {
     char undo_path[MAX_PATH_LEN];
     persistence_get_undo_path(filename, undo_path, sizeof(undo_path));

     struct stat st;
     return stat(undo_path, &st) == 0;
 }

 int persistence_begin_transaction(const char* filename) {
     if (!filename) {
         return -1;
     }

     pthread_mutex_lock(&g_transaction_lock);

     for (int i = 0; i < MAX_TRANSACTIONS; i++) {
         if (!g_transactions[i].active) {
             g_transactions[i].id = g_next_transaction_id++;
             g_transactions[i].active = true;
             safe_strncpy(g_transactions[i].filename, filename, MAX_FILENAME_LEN);

             snprintf(g_transactions[i].temp_file, sizeof(g_transactions[i].temp_file),
                     "%s/.temp/trans_%d_%s", g_storage_paths.storage_root,
                     g_transactions[i].id, filename);

             g_transactions[i].fp = fopen(g_transactions[i].temp_file, "w");
             if (!g_transactions[i].fp) {
                 g_transactions[i].active = false;
                 pthread_mutex_unlock(&g_transaction_lock);
                 return -1;
             }

             int trans_id = g_transactions[i].id;
             pthread_mutex_unlock(&g_transaction_lock);

             log_debug("Transaction %d started for %s", trans_id, filename);
             return trans_id;
         }
     }

     pthread_mutex_unlock(&g_transaction_lock);
     return -1;
 }

 ErrorCode persistence_transaction_write(int transaction_id, const char* content,
                                         size_t size) {
     pthread_mutex_lock(&g_transaction_lock);

     Transaction* trans = NULL;
     for (int i = 0; i < MAX_TRANSACTIONS; i++) {
         if (g_transactions[i].active && g_transactions[i].id == transaction_id) {
             trans = &g_transactions[i];
             break;
         }
     }

     if (!trans) {
         pthread_mutex_unlock(&g_transaction_lock);
         return ERR_INVALID_PARAMETER;
     }

     pthread_mutex_lock(&trans->lock);
     pthread_mutex_unlock(&g_transaction_lock);

     size_t written = fwrite(content, 1, size, trans->fp);

     pthread_mutex_unlock(&trans->lock);

     if (written != size) {
         return ERR_FILE_WRITE_FAILED;
     }

     return ERR_SUCCESS;
 }

 ErrorCode persistence_commit_transaction(int transaction_id) {
     pthread_mutex_lock(&g_transaction_lock);

     Transaction* trans = NULL;
     for (int i = 0; i < MAX_TRANSACTIONS; i++) {
         if (g_transactions[i].active && g_transactions[i].id == transaction_id) {
             trans = &g_transactions[i];
             break;
         }
     }

     if (!trans) {
         pthread_mutex_unlock(&g_transaction_lock);
         return ERR_INVALID_PARAMETER;
     }

     pthread_mutex_lock(&trans->lock);

     fflush(trans->fp);
     fsync(fileno(trans->fp));
     fclose(trans->fp);
     trans->fp = NULL;

     char filepath[MAX_PATH_LEN];
     persistence_get_file_path(trans->filename, filepath, sizeof(filepath));

     ErrorCode result = ERR_SUCCESS;
     if (rename(trans->temp_file, filepath) != 0) {
         log_error("Failed to commit transaction: %s", strerror(errno));
         result = ERR_FILE_WRITE_FAILED;
     }

     trans->active = false;

     pthread_mutex_unlock(&trans->lock);
     pthread_mutex_unlock(&g_transaction_lock);

     log_debug("Transaction %d committed", transaction_id);

     return result;
 }

 ErrorCode persistence_rollback_transaction(int transaction_id) {
     pthread_mutex_lock(&g_transaction_lock);

     Transaction* trans = NULL;
     for (int i = 0; i < MAX_TRANSACTIONS; i++) {
         if (g_transactions[i].active && g_transactions[i].id == transaction_id) {
             trans = &g_transactions[i];
             break;
         }
     }

     if (!trans) {
         pthread_mutex_unlock(&g_transaction_lock);
         return ERR_INVALID_PARAMETER;
     }

     pthread_mutex_lock(&trans->lock);

     if (trans->fp) {
         fclose(trans->fp);
         trans->fp = NULL;
     }
     unlink(trans->temp_file);

     trans->active = false;

     pthread_mutex_unlock(&trans->lock);
     pthread_mutex_unlock(&g_transaction_lock);

     log_debug("Transaction %d rolled back", transaction_id);

     return ERR_SUCCESS;
 }

 ErrorCode persistence_create_backup(const char* filename) {
     if (!validate_filename(filename)) {
         return ERR_INVALID_PARAMETER;
     }

     char filepath[MAX_PATH_LEN];
     char backuppath[MAX_PATH_LEN];

     persistence_get_file_path(filename, filepath, sizeof(filepath));
     persistence_get_backup_path(filename, backuppath, sizeof(backuppath));

     size_t size;
     char* content = read_file_content_internal(filepath, &size);
     if (!content) {
         return ERR_FILE_READ_FAILED;
     }

     ErrorCode result = atomic_write(backuppath, content, size);

     free(content);

     if (result == ERR_SUCCESS) {
         log_debug("Backup created for %s", filename);
     }

     return result;
 }

 ErrorCode persistence_restore_backup(const char* filename) {
     if (!validate_filename(filename)) {
         return ERR_INVALID_PARAMETER;
     }

     char filepath[MAX_PATH_LEN];
     char backuppath[MAX_PATH_LEN];

     persistence_get_file_path(filename, filepath, sizeof(filepath));
     persistence_get_backup_path(filename, backuppath, sizeof(backuppath));

     struct stat st;
     if (stat(backuppath, &st) != 0) {
         return ERR_FILE_NOT_FOUND;
     }

     size_t size;
     char* content = read_file_content_internal(backuppath, &size);
     if (!content) {
         return ERR_FILE_READ_FAILED;
     }

     ErrorCode result = atomic_write(filepath, content, size);

     free(content);

     if (result == ERR_SUCCESS) {
         log_info("Backup restored for %s", filename);
     }

     return result;
 }

 ErrorCode persistence_delete_backup(const char* filename) {
     if (!validate_filename(filename)) {
         return ERR_INVALID_PARAMETER;
     }

     char backuppath[MAX_PATH_LEN];
     persistence_get_backup_path(filename, backuppath, sizeof(backuppath));

     if (unlink(backuppath) != 0 && errno != ENOENT) {
         return ERR_FILE_DELETE_FAILED;
     }

     return ERR_SUCCESS;
 }

 bool persistence_backup_exists(const char* filename) {
     char backuppath[MAX_PATH_LEN];
     persistence_get_backup_path(filename, backuppath, sizeof(backuppath));

     struct stat st;
     return stat(backuppath, &st) == 0;
 }

 uint32_t persistence_calculate_checksum(const char* content, size_t size) {
     return calculate_checksum(content, size);
 }

 bool persistence_verify_checksum(const char* filename) {
     FileMetadata metadata;
     if (persistence_load_metadata(filename, &metadata) != ERR_SUCCESS) {
         return false;
     }

     size_t size;
     char* content = persistence_read_file(filename, &size);
     if (!content) {
         return false;
     }

     (void)calculate_checksum(content, size);
     free(content);

     return true;
 }

 void persistence_sync(void) {
     sync();
 }

 size_t persistence_get_disk_usage(void) {
     size_t total = 0;

     DIR* dir = opendir(g_storage_paths.files_dir);
     if (dir) {
         struct dirent* entry;
         while ((entry = readdir(dir)) != NULL) {
             char path[MAX_PATH_LEN * 2];
             snprintf(path, sizeof(path), "%s/%s", g_storage_paths.files_dir, entry->d_name);

             struct stat st;
             if (stat(path, &st) == 0 && S_ISREG(st.st_mode)) {
                 total += st.st_size;
             }
         }
         closedir(dir);
     }

     return total;
 }

 size_t persistence_get_available_space(void) {
     struct statvfs stat;

     if (statvfs(g_storage_paths.storage_root, &stat) != 0) {
         log_error("Failed to get filesystem stats: %s", strerror(errno));
         return 0;
     }

     return (size_t)stat.f_bavail * stat.f_frsize;
 }

 bool persistence_has_space(size_t required_size) {
     size_t available = persistence_get_available_space();

     size_t buffer = 100 * 1024 * 1024;

     return available > (required_size + buffer);
 }

 ErrorCode persistence_verify_file(const char* filename) {
     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     if (!persistence_file_exists(filename)) {
         return ERR_FILE_NOT_FOUND;
     }

     FileMetadata metadata;
     ErrorCode result = persistence_load_metadata(filename, &metadata);
     if (result != ERR_SUCCESS) {
         return result;
     }

     size_t size;
     char* content = persistence_read_file(filename, &size);
     if (!content) {
         return ERR_FILE_READ_FAILED;
     }

     if (size != metadata.size) {
         log_warning("Size mismatch for %s: actual=%zu, metadata=%zu",
                    filename, size, metadata.size);
         free(content);
         return ERR_FILE_CORRUPTED;
     }

     free(content);

     return ERR_SUCCESS;
 }

 ErrorCode persistence_repair_file(const char* filename) {
     if (!validate_filename(filename)) {
         return ERR_INVALID_FILENAME;
     }

     if (persistence_backup_exists(filename)) {
         log_info("Attempting to repair %s from backup", filename);
         return persistence_restore_backup(filename);
     }

     int checkpoint_count;
     char** checkpoints = persistence_list_checkpoints(filename, &checkpoint_count);

     if (checkpoints && checkpoint_count > 0) {
         log_info("Attempting to repair %s from checkpoint", filename);

         char* latest_tag = checkpoints[checkpoint_count - 1];

         size_t size;
         char* content = persistence_load_checkpoint(filename, latest_tag, &size);

         for (int i = 0; i < checkpoint_count; i++) {
             free(checkpoints[i]);
         }
         free(checkpoints);

         if (content) {
             ErrorCode result = persistence_write_file(filename, content, size);
             free(content);

             if (result == ERR_SUCCESS) {
                 log_info("File %s repaired from checkpoint", filename);
             }

             return result;
         }
     }

     log_error("Cannot repair %s: no backup or checkpoint available", filename);
     return ERR_FILE_CORRUPTED;
 }

 ErrorCode persistence_compact_storage(void) {
     log_info("Starting storage compaction...");

     DIR* temp_dir = opendir(g_storage_paths.temp_dir);
     if (temp_dir) {
         struct dirent* entry;
         while ((entry = readdir(temp_dir)) != NULL) {
             if (entry->d_type == DT_REG) {
                 char path[MAX_PATH_LEN * 2];
                 snprintf(path, sizeof(path), "%s/%s", 
                         g_storage_paths.temp_dir, entry->d_name);

                 struct stat st;
                 if (stat(path, &st) == 0) {
                     time_t now = time(NULL);
                     if (now - st.st_mtime > 3600) {
                         unlink(path);
                         log_debug("Deleted old temp file: %s", entry->d_name);
                     }
                 }
             }
         }
         closedir(temp_dir);
     }

     log_info("Storage compaction complete");

     return ERR_SUCCESS;
 }

 ErrorCode persistence_cleanup(void) {
     log_info("Cleaning up storage...");

     int cleaned = 0;

     DIR* temp_dir = opendir(g_storage_paths.temp_dir);
     if (temp_dir) {
         struct dirent* entry;
         while ((entry = readdir(temp_dir)) != NULL) {
             if (entry->d_type == DT_REG) {
                 char path[MAX_PATH_LEN * 2];
                 snprintf(path, sizeof(path), "%s/%s", 
                         g_storage_paths.temp_dir, entry->d_name);
                 unlink(path);
                 cleaned++;
             }
         }
         closedir(temp_dir);
     }

     log_info("Cleanup complete: %d temporary files removed", cleaned);

     return ERR_SUCCESS;
 }

 ErrorCode persistence_get_stats(StorageStats* stats) {
     if (!stats) {
         return ERR_INVALID_PARAMETER;
     }

     memset(stats, 0, sizeof(StorageStats));

     int file_count = 0;
     char** files = persistence_list_files(&file_count);

     stats->total_files = file_count;
     stats->total_size = persistence_get_disk_usage();
     stats->available_space = persistence_get_available_space();
     stats->used_space = stats->total_size;

     DIR* meta_dir = opendir(g_storage_paths.metadata_dir);
     if (meta_dir) {
         struct dirent* entry;
         while ((entry = readdir(meta_dir)) != NULL) {
             char path[MAX_PATH_LEN * 2];
             snprintf(path, sizeof(path), "%s/%s", 
                     g_storage_paths.metadata_dir, entry->d_name);

             struct stat st;
             if (stat(path, &st) == 0 && S_ISREG(st.st_mode)) {
                 stats->metadata_size += st.st_size;
             }
         }
         closedir(meta_dir);
     }

     DIR* undo_dir = opendir(g_storage_paths.undo_dir);
     if (undo_dir) {
         struct dirent* entry;
         while ((entry = readdir(undo_dir)) != NULL) {
             char path[MAX_PATH_LEN * 2];
             snprintf(path, sizeof(path), "%s/%s", 
                     g_storage_paths.undo_dir, entry->d_name);

             struct stat st;
             if (stat(path, &st) == 0 && S_ISREG(st.st_mode)) {
                 stats->undo_size += st.st_size;
             }
         }
         closedir(undo_dir);
     }

     DIR* checkpoint_dir = opendir(g_storage_paths.checkpoint_dir);
     if (checkpoint_dir) {
         struct dirent* entry;
         while ((entry = readdir(checkpoint_dir)) != NULL) {
             char path[MAX_PATH_LEN * 2];
             snprintf(path, sizeof(path), "%s/%s", 
                     g_storage_paths.checkpoint_dir, entry->d_name);

             struct stat st;
             if (stat(path, &st) == 0 && S_ISREG(st.st_mode)) {
                 stats->checkpoint_size += st.st_size;
             }
         }
         closedir(checkpoint_dir);
     }

     if (files) {
         for (int i = 0; i < file_count; i++) {
             free(files[i]);
         }
         free(files);
     }

     return ERR_SUCCESS;
 }
