#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include "filemeta.h"
#include "lru_cache.h"

#include "nm.h"

static pthread_mutex_t filemeta_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t folder_lock = PTHREAD_MUTEX_INITIALIZER;

static FolderMeta* foldermeta_find_locked(const char *foldername);
static FileMeta* filemeta_find_locked(const char *filename);

static unsigned int hash_filename(const char *s) {
    unsigned int h = 5381;
    while (*s) h = ((h << 5) + h) + (unsigned char)(*s++);
    return h % FILE_HASH_SIZE;
}

static unsigned int hash_foldername(const char *s) {
    unsigned int h = 5381;
    while (*s) h = ((h << 5) + h) + (unsigned char)(*s++);
    return h % FOLDER_HASH_SIZE;
}

void filemeta_init(void) {
    memset(g_file_map, 0, sizeof(g_file_map));
    memset(g_folder_map, 0, sizeof(g_folder_map));
    lru_init();
}

FileMeta* filemeta_create(const char *filename, const char *owner, int ss_id) {
    pthread_mutex_lock(&filemeta_lock);

    char folder_path[MAX_FILENAME_LEN] = "";
    char display_name[MAX_FILENAME_LEN];

    char *last_slash = strrchr(filename, '/');
    if (last_slash) {

        size_t folder_len = last_slash - filename;
        memcpy(folder_path, filename, folder_len);
        folder_path[folder_len] = '\0';

        snprintf(display_name, sizeof(display_name), "%s", last_slash + 1);

        if (!foldermeta_find(folder_path)) {
            pthread_mutex_unlock(&filemeta_lock);
            nm_log("Parent folder does not exist: %s", folder_path);
            return NULL;
        }
    } else {

        snprintf(display_name, sizeof(display_name), "%s", filename);
    }

    unsigned int idx = hash_filename(filename);
    for (FileMeta *fm = g_file_map[idx]; fm; fm = fm->next) {
        if (strcmp(fm->filename, filename) == 0) {
            pthread_mutex_unlock(&filemeta_lock);
            return NULL;
        }
    }

    FileMeta *fm = (FileMeta*)calloc(1, sizeof(FileMeta));
    if (!fm) {
        pthread_mutex_unlock(&filemeta_lock);
        return NULL;
    }

    snprintf(fm->filename, sizeof(fm->filename), "%s", filename);
    snprintf(fm->display_name, sizeof(fm->display_name), "%s", display_name);
    snprintf(fm->folder_path, sizeof(fm->folder_path), "%s", folder_path);
    snprintf(fm->owner, sizeof(fm->owner), "%s", owner);
    fm->ss_id = ss_id;
    fm->created_at = time(NULL);
    fm->last_modified = fm->created_at;
    fm->last_accessed = fm->created_at;
    snprintf(fm->last_modifier, sizeof(fm->last_modifier), "%s", owner);

    fm->acl[0].permissions = ACCESS_READ | ACCESS_WRITE;
    snprintf(fm->acl[0].username, sizeof(fm->acl[0].username), "%s", owner);
    fm->acl_count = 1;

    fm->next = g_file_map[idx];
    g_file_map[idx] = fm;

    pthread_mutex_unlock(&filemeta_lock);
    return fm;
}

static FileMeta* filemeta_find_locked(const char *filename) {
    unsigned int idx = hash_filename(filename);
    for (FileMeta *fm = g_file_map[idx]; fm; fm = fm->next) {
        if (strcmp(fm->filename, filename) == 0) {
            return fm;
        }
    }
    return NULL;
}

FileMeta* filemeta_find(const char *filename) {
    pthread_mutex_lock(&filemeta_lock);
    FileMeta *fm = filemeta_find_locked(filename);
    pthread_mutex_unlock(&filemeta_lock);
    return fm;
}

int filemeta_delete(const char *filename) {

    lru_invalidate(filename);

    unsigned int idx = hash_filename(filename);
    pthread_mutex_lock(&filemeta_lock);

    FileMeta **pp = &g_file_map[idx];
    while (*pp) {
        if (strcmp((*pp)->filename, filename) == 0) {
            FileMeta *victim = *pp;
            *pp = victim->next;
            if (victim->undo_snapshot) free(victim->undo_snapshot);
            free(victim);
            pthread_mutex_unlock(&filemeta_lock);

            lru_invalidate(filename);

            return ERR_OK;
        }
        pp = &(*pp)->next;
    }

    pthread_mutex_unlock(&filemeta_lock);
    return -1;
}

int filemeta_add_access(const char *filename, const char *username, int permissions) {
    FileMeta *fm = filemeta_find(filename);
    if (!fm) return -1;

    if (strcmp(fm->owner, username) == 0) {
        nm_log("Cannot add owner to ACL: %s (owner already has full access)", filename);
        return -1;
    }

    pthread_mutex_lock(&filemeta_lock);
    for (int i = 0; i < fm->acl_count; ++i) {
        if (strcmp(fm->acl[i].username, username) == 0) {
            fm->acl[i].permissions = permissions;
            pthread_mutex_unlock(&filemeta_lock);
            nm_log("ACL updated: %s user=%s perm=%d", filename, username, permissions);
            return ERR_OK;
        }
    }

    if (fm->acl_count >= MAX_ACL_ENTRIES) {
        pthread_mutex_unlock(&filemeta_lock);
        return -1;
    }

    snprintf(fm->acl[fm->acl_count].username, sizeof(fm->acl[0].username), "%s", username);
    fm->acl[fm->acl_count].permissions = permissions;
    fm->acl_count++;
    pthread_mutex_unlock(&filemeta_lock);
    nm_log("ACL added: %s user=%s perm=%d", filename, username, permissions);
    return ERR_OK;
}

int filemeta_remove_access(const char *filename, const char *username) {
    FileMeta *fm = filemeta_find(filename);
    if (!fm) return -1;

    if (strcmp(fm->owner, username) == 0) {
        nm_log("Cannot remove owner's access: %s (owner: %s)", filename, username);
        return -1;
    }

    pthread_mutex_lock(&filemeta_lock);
    for (int i = 0; i < fm->acl_count; ++i) {
        if (strcmp(fm->acl[i].username, username) == 0) {
            for (int j = i; j < fm->acl_count - 1; ++j) {
                fm->acl[j] = fm->acl[j+1];
            }
            fm->acl_count--;
            pthread_mutex_unlock(&filemeta_lock);
            nm_log("ACL removed: %s user=%s", filename, username);
            return ERR_OK;
        }
    }
    pthread_mutex_unlock(&filemeta_lock);
    return -1;
}

int filemeta_check_access(const char *filename, const char *username, int required_perm) {
    FileMeta *fm = filemeta_find(filename);
    if (!fm) return 0;

    if (strcmp(fm->owner, username) == 0) {
        return 1;
    }

    if (strcmp(fm->owner, "system") == 0) {
        return 1;
    }

    pthread_mutex_lock(&filemeta_lock);
    for (int i = 0; i < fm->acl_count; ++i) {
        if (strcmp(fm->acl[i].username, username) == 0) {
            int ok = (fm->acl[i].permissions & required_perm) == required_perm;
            pthread_mutex_unlock(&filemeta_lock);
            return ok;
        }
    }
    pthread_mutex_unlock(&filemeta_lock);
    return 0;
}

void filemeta_update_stats(FileMeta *fm, int word_count, int char_count, const char *modifier) {
    if (!fm) return;
    pthread_mutex_lock(&filemeta_lock);
    fm->word_count = word_count;
    fm->char_count = char_count;
    fm->last_modified = time(NULL);
    snprintf(fm->last_modifier, sizeof(fm->last_modifier), "%s", modifier);
    pthread_mutex_unlock(&filemeta_lock);
}

int filemeta_save_all(const char *path) {
    FILE *f = fopen(path, "w");
    if (!f) return -1;

    pthread_mutex_lock(&filemeta_lock);
    for (int i = 0; i < FILE_HASH_SIZE; ++i) {
        for (FileMeta *fm = g_file_map[i]; fm; fm = fm->next) {
            fprintf(f, "FILE|%s|%s|%s|%s|%d|%ld|%ld|%ld|%s|%d|%d|%d",
                    fm->filename, fm->display_name, fm->folder_path, fm->owner, fm->ss_id,
                    (long)fm->created_at, (long)fm->last_modified, (long)fm->last_accessed,
                    fm->last_modifier, fm->word_count, fm->char_count, fm->acl_count);
            for (int j = 0; j < fm->acl_count; ++j) {
                fprintf(f, "|%s:%d", fm->acl[j].username, fm->acl[j].permissions);
            }
            fprintf(f, "\n");
        }
    }
    pthread_mutex_unlock(&filemeta_lock);

    pthread_mutex_lock(&folder_lock);
    for (int i = 0; i < FOLDER_HASH_SIZE; ++i) {
        for (FolderMeta *fm = g_folder_map[i]; fm; fm = fm->next) {
            fprintf(f, "FOLDER|%s|%s|%ld|%ld\n",
                    fm->foldername, fm->owner,
                    (long)fm->created_at, (long)fm->last_modified);
        }
    }
    pthread_mutex_unlock(&folder_lock);

    fclose(f);
    return ERR_OK;
}

int filemeta_load_all(const char *path) {
    FILE *f = fopen(path, "r");
    if (!f) {
        nm_log("No metadata file found, starting fresh");
        return ERR_OK;
    }

    char line[2048];
    while (fgets(line, sizeof(line), f)) {
        size_t len = strlen(line);
        if (len > 0 && line[len-1] == '\n') line[len-1] = '\0';

        char *save = NULL;
        char *type = strtok_r(line, "|", &save);
        if (!type) continue;

        if (strcmp(type, "FILE") == 0) {

            char filename[MAX_FILENAME_LEN], display_name[MAX_FILENAME_LEN];
            char folder_path[MAX_FILENAME_LEN], owner[64], modifier[64];
            int ss_id, word_count, char_count, acl_count;
            long created, modified, accessed;

            char *tok = strtok_r(NULL, "|", &save);
            if (!tok) continue;
            snprintf(filename, sizeof(filename), "%s", tok);

            tok = strtok_r(NULL, "|", &save);
            if (!tok) continue;
            snprintf(display_name, sizeof(display_name), "%s", tok);

            tok = strtok_r(NULL, "|", &save);
            if (!tok) continue;
            snprintf(folder_path, sizeof(folder_path), "%s", tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            snprintf(owner, sizeof(owner), "%s", tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            ss_id = atoi(tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            created = atol(tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            modified = atol(tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            accessed = atol(tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            snprintf(modifier, sizeof(modifier), "%s", tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            word_count = atoi(tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            char_count = atoi(tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            acl_count = atoi(tok);

            FileMeta *fm = (FileMeta*)calloc(1, sizeof(FileMeta));
            if (!fm) continue;

            snprintf(fm->filename, sizeof(fm->filename), "%s", filename);
            snprintf(fm->display_name, sizeof(fm->display_name), "%s", display_name);
            snprintf(fm->folder_path, sizeof(fm->folder_path), "%s", folder_path);
            snprintf(fm->owner, sizeof(fm->owner), "%s", owner);
            fm->ss_id = ss_id;
            fm->created_at = (time_t)created;
            fm->last_modified = (time_t)modified;
            fm->last_accessed = (time_t)accessed;
            snprintf(fm->last_modifier, sizeof(fm->last_modifier), "%s", modifier);
            fm->word_count = word_count;
            fm->char_count = char_count;
            fm->acl_count = 0;

            for (int i = 0; i < acl_count && i < MAX_ACL_ENTRIES; ++i) {
                tok = strtok_r(NULL, "|", &save);
                if (!tok) break;
                char *colon = strchr(tok, ':');
                if (!colon) break;
                *colon = '\0';
                snprintf(fm->acl[fm->acl_count].username, sizeof(fm->acl[0].username), "%s", tok);
                fm->acl[fm->acl_count].permissions = atoi(colon+1);
                fm->acl_count++;
            }

            unsigned int idx = hash_filename(filename);
            pthread_mutex_lock(&filemeta_lock);
            fm->next = g_file_map[idx];
            g_file_map[idx] = fm;
            pthread_mutex_unlock(&filemeta_lock);

        } else if (strcmp(type, "FOLDER") == 0) {

            char *foldername = strtok_r(NULL, "|", &save);
            char *owner = strtok_r(NULL, "|", &save);
            char *created = strtok_r(NULL, "|", &save);
            char *modified = strtok_r(NULL, "|", &save);

            if (!foldername || !owner) continue;

            FolderMeta *fm = (FolderMeta*)calloc(1, sizeof(FolderMeta));
            if (!fm) continue;

            snprintf(fm->foldername, sizeof(fm->foldername), "%s", foldername);
            snprintf(fm->owner, sizeof(fm->owner), "%s", owner);
            fm->created_at = created ? (time_t)atol(created) : time(NULL);
            fm->last_modified = modified ? (time_t)atol(modified) : time(NULL);

            unsigned int idx = hash_foldername(foldername);
            pthread_mutex_lock(&folder_lock);
            fm->next = g_folder_map[idx];
            g_folder_map[idx] = fm;
            pthread_mutex_unlock(&folder_lock);
        } else {

            char filename[MAX_FILENAME_LEN], owner[64], modifier[64];
            int ss_id, word_count, char_count, acl_count;
            long created, modified, accessed;

            snprintf(filename, sizeof(filename), "%s", type);

            char *tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            snprintf(owner, sizeof(owner), "%s", tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            ss_id = atoi(tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            created = atol(tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            modified = atol(tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            accessed = atol(tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            snprintf(modifier, sizeof(modifier), "%s", tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            word_count = atoi(tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            char_count = atoi(tok);

            tok = strtok_r(NULL, "|", &save); if (!tok) continue;
            acl_count = atoi(tok);

            FileMeta *fm = (FileMeta*)calloc(1, sizeof(FileMeta));
            if (!fm) continue;

            snprintf(fm->filename, sizeof(fm->filename), "%s", filename);

            char *last_slash = strrchr(filename, '/');
            if (last_slash) {
                snprintf(fm->display_name, sizeof(fm->display_name), "%s", last_slash + 1);
                size_t folder_len = last_slash - filename;
                memcpy(fm->folder_path, filename, folder_len);
                fm->folder_path[folder_len] = '\0';
            } else {
                snprintf(fm->display_name, sizeof(fm->display_name), "%s", filename);
                fm->folder_path[0] = '\0';
            }

            snprintf(fm->owner, sizeof(fm->owner), "%s", owner);
            fm->ss_id = ss_id;
            fm->created_at = (time_t)created;
            fm->last_modified = (time_t)modified;
            fm->last_accessed = (time_t)accessed;
            snprintf(fm->last_modifier, sizeof(fm->last_modifier), "%s", modifier);
            fm->word_count = word_count;
            fm->char_count = char_count;
            fm->acl_count = 0;

            for (int i = 0; i < acl_count && i < MAX_ACL_ENTRIES; ++i) {
                tok = strtok_r(NULL, "|", &save);
                if (!tok) break;
                char *colon = strchr(tok, ':');
                if (!colon) break;
                *colon = '\0';
                snprintf(fm->acl[fm->acl_count].username, sizeof(fm->acl[0].username), "%s", tok);
                fm->acl[fm->acl_count].permissions = atoi(colon+1);
                fm->acl_count++;
            }

            unsigned int idx = hash_filename(filename);
            pthread_mutex_lock(&filemeta_lock);
            fm->next = g_file_map[idx];
            g_file_map[idx] = fm;
            pthread_mutex_unlock(&filemeta_lock);
        }
    }
    fclose(f);

    pthread_mutex_lock(&folder_lock);
    for (int i = 0; i < FOLDER_HASH_SIZE; ++i) {
        for (FolderMeta *fm = g_folder_map[i]; fm; fm = fm->next) {
            char *parent_path = get_parent_folder(fm->foldername);
            if (parent_path && strlen(parent_path) > 0) {
                fm->parent = foldermeta_find_locked(parent_path);
            }
            if (parent_path) free(parent_path);
        }
    }
    pthread_mutex_unlock(&folder_lock);

    nm_log("Metadata loaded from %s", path);
    return ERR_OK;
}

FileMeta* filemeta_find_cached(const char *filename) {
    return filemeta_find(filename);
}

static pthread_t batch_thread;
static pthread_mutex_t batch_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t batch_cond = PTHREAD_COND_INITIALIZER;
static int batch_running = 0;
static int batch_dirty = 0;
static char batch_metadata_path[512] = {0};
static int batch_flush_interval = 5;

static void* batch_writer_thread(void *arg) {
    struct timespec ts;

    while (1) {
        pthread_mutex_lock(&batch_lock);

        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec += batch_flush_interval;

        int ret = pthread_cond_timedwait(&batch_cond, &batch_lock, &ts);

        if (!batch_running) {
            pthread_mutex_unlock(&batch_lock);
            break;
        }

        int should_save = batch_dirty;
        if (should_save) {
            batch_dirty = 0;
        }

        pthread_mutex_unlock(&batch_lock);

        if (should_save) {
            nm_log("Batch writer: flushing metadata and requests to disk...");
            int result = filemeta_save_all(batch_metadata_path);
            access_request_save_all("access_requests.db");
            if (result == ERR_OK) {
                nm_log("Batch writer: metadata and requests saved successfully");
            } else {
                nm_log("Batch writer: ERROR saving metadata");
            }
        }
    }

    nm_log("Batch writer thread exiting");
    return NULL;
}

void filemeta_batch_init(const char *metadata_path, int flush_interval_sec) {
    pthread_mutex_lock(&batch_lock);

    if (batch_running) {
        pthread_mutex_unlock(&batch_lock);
        nm_log("Batch writer already running");
        return;
    }

    snprintf(batch_metadata_path, sizeof(batch_metadata_path), "%s", metadata_path);
    batch_flush_interval = flush_interval_sec;
    batch_dirty = 0;
    batch_running = 1;

    if (pthread_create(&batch_thread, NULL, batch_writer_thread, NULL) != 0) {
        nm_log("ERROR: Failed to create batch writer thread");
        batch_running = 0;
        pthread_mutex_unlock(&batch_lock);
        return;
    }

    pthread_mutex_unlock(&batch_lock);
    nm_log("Batch writer initialized (flush interval: %d seconds)", flush_interval_sec);
}

void filemeta_batch_shutdown(void) {
    pthread_mutex_lock(&batch_lock);

    if (!batch_running) {
        pthread_mutex_unlock(&batch_lock);
        return;
    }

    batch_running = 0;
    pthread_cond_signal(&batch_cond);
    pthread_mutex_unlock(&batch_lock);

    pthread_join(batch_thread, NULL);
    nm_log("Batch writer shutdown complete");
}

void filemeta_mark_dirty(void) {
    pthread_mutex_lock(&batch_lock);
    batch_dirty = 1;
    pthread_cond_signal(&batch_cond);
    pthread_mutex_unlock(&batch_lock);
}

void filemeta_force_flush(void) {
    nm_log("Force flushing metadata and requests...");
    filemeta_save_all(batch_metadata_path);
    access_request_save_all("access_requests.db");

    pthread_mutex_lock(&batch_lock);
    batch_dirty = 0;
    pthread_mutex_unlock(&batch_lock);
}

FolderMeta* foldermeta_create(const char *foldername, const char *owner) {
    if (!is_valid_folder_path(foldername)) {
        nm_log("Invalid folder path: %s", foldername);
        return NULL;
    }

    pthread_mutex_lock(&folder_lock);

    unsigned int idx = hash_foldername(foldername);
    for (FolderMeta *fm = g_folder_map[idx]; fm; fm = fm->next) {
        if (strcmp(fm->foldername, foldername) == 0) {
            pthread_mutex_unlock(&folder_lock);
            return NULL;
        }
    }

    FolderMeta *fm = (FolderMeta*)calloc(1, sizeof(FolderMeta));
    if (!fm) {
        pthread_mutex_unlock(&folder_lock);
        return NULL;
    }

    snprintf(fm->foldername, sizeof(fm->foldername), "%s", foldername);
    snprintf(fm->owner, sizeof(fm->owner), "%s", owner);
    fm->created_at = time(NULL);
    fm->last_modified = fm->created_at;

    char *parent_path = get_parent_folder(foldername);
    if (parent_path && strlen(parent_path) > 0) {
        fm->parent = foldermeta_find_locked(parent_path);
        free(parent_path);
    } else {
        fm->parent = NULL;
        if (parent_path) free(parent_path);
    }

    fm->next = g_folder_map[idx];
    g_folder_map[idx] = fm;

    pthread_mutex_unlock(&folder_lock);

    nm_log("Folder created: %s by %s", foldername, owner);
    return fm;
}

static FolderMeta* foldermeta_find_locked(const char *foldername) {
    unsigned int idx = hash_foldername(foldername);
    for (FolderMeta *fm = g_folder_map[idx]; fm; fm = fm->next) {
        if (strcmp(fm->foldername, foldername) == 0) {
            return fm;
        }
    }
    return NULL;
}

FolderMeta* foldermeta_find(const char *foldername) {
    pthread_mutex_lock(&folder_lock);
    FolderMeta *result = foldermeta_find_locked(foldername);
    pthread_mutex_unlock(&folder_lock);
    return result;
}

bool foldermeta_is_empty(const char *foldername) {
    pthread_mutex_lock(&filemeta_lock);

    for (int i = 0; i < FILE_HASH_SIZE; i++) {
        for (FileMeta *fm = g_file_map[i]; fm; fm = fm->next) {
            if (strcmp(fm->folder_path, foldername) == 0) {
                pthread_mutex_unlock(&filemeta_lock);
                return false;
            }
        }
    }

    pthread_mutex_unlock(&filemeta_lock);

    pthread_mutex_lock(&folder_lock);

    for (int i = 0; i < FOLDER_HASH_SIZE; i++) {
        for (FolderMeta *fm = g_folder_map[i]; fm; fm = fm->next) {
            if (is_subfolder(foldername, fm->foldername) && 
                strcmp(foldername, fm->foldername) != 0) {
                pthread_mutex_unlock(&folder_lock);
                return false;
            }
        }
    }

    pthread_mutex_unlock(&folder_lock);
    return true;
}

int foldermeta_delete(const char *foldername, bool recursive) {

    FolderMeta *folder = foldermeta_find(foldername);
    if (!folder) {
        return ERR_NOTFOUND;
    }

    if (!recursive && !foldermeta_is_empty(foldername)) {
        return ERR_EXISTS;
    }

    pthread_mutex_lock(&folder_lock);

    if (recursive) {

        pthread_mutex_lock(&filemeta_lock);
        for (int i = 0; i < FILE_HASH_SIZE; i++) {
            FileMeta **pp = &g_file_map[i];
            while (*pp) {
                if (strcmp((*pp)->folder_path, foldername) == 0 ||
                    is_subfolder(foldername, (*pp)->folder_path)) {
                    FileMeta *victim = *pp;
                    *pp = victim->next;
                    if (victim->undo_snapshot) free(victim->undo_snapshot);
                    lru_invalidate(victim->filename);
                    free(victim);
                } else {
                    pp = &(*pp)->next;
                }
            }
        }
        pthread_mutex_unlock(&filemeta_lock);

        for (int i = 0; i < FOLDER_HASH_SIZE; i++) {
            FolderMeta **pp = &g_folder_map[i];
            while (*pp) {
                if (is_subfolder(foldername, (*pp)->foldername) &&
                    strcmp(foldername, (*pp)->foldername) != 0) {
                    FolderMeta *victim = *pp;
                    *pp = victim->next;
                    free(victim);
                } else {
                    pp = &(*pp)->next;
                }
            }
        }
    }

    unsigned int idx = hash_foldername(foldername);
    FolderMeta **pp = &g_folder_map[idx];
    while (*pp) {
        if (strcmp((*pp)->foldername, foldername) == 0) {
            FolderMeta *victim = *pp;
            *pp = victim->next;
            free(victim);
            pthread_mutex_unlock(&folder_lock);
            nm_log("Folder deleted: %s", foldername);
            return ERR_OK;
        }
        pp = &(*pp)->next;
    }

    pthread_mutex_unlock(&folder_lock);
    return ERR_NOTFOUND;
}

int foldermeta_move_file(const char *filename, const char *dest_folder) {
    pthread_mutex_lock(&filemeta_lock);

    FileMeta *fm = filemeta_find_locked(filename);
    if (!fm) {
        pthread_mutex_unlock(&filemeta_lock);
        return ERR_NOTFOUND;
    }

    if (strlen(dest_folder) > 0) {
        pthread_mutex_unlock(&filemeta_lock);
        if (!foldermeta_find(dest_folder)) {
            return ERR_NOTFOUND;
        }
        pthread_mutex_lock(&filemeta_lock);

        fm = filemeta_find_locked(filename);
        if (!fm) {
            pthread_mutex_unlock(&filemeta_lock);
            return ERR_NOTFOUND;
        }
    }

    char *last_slash = strrchr(fm->filename, '/');
    char file_only_buffer[MAX_FILENAME_LEN];
    if (last_slash) {
        snprintf(file_only_buffer, sizeof(file_only_buffer), "%s", last_slash + 1);
    } else {
        snprintf(file_only_buffer, sizeof(file_only_buffer), "%s", fm->filename);
    }

    nm_log("MOVE: file_only='%s'", file_only_buffer);

    char new_path[MAX_FILENAME_LEN];
    if (strlen(dest_folder) > 0) {
        snprintf(new_path, sizeof(new_path), "%s/%s", dest_folder, file_only_buffer);
    } else {
        snprintf(new_path, sizeof(new_path), "%s", file_only_buffer);
    }

    if (filemeta_find_locked(new_path)) {
        pthread_mutex_unlock(&filemeta_lock);
        return ERR_EXISTS;
    }

    char old_filename[MAX_FILENAME_LEN];
    snprintf(old_filename, sizeof(old_filename), "%s", fm->filename);
    unsigned int old_idx = hash_filename(old_filename);

    FileMeta **prev_ptr = &g_file_map[old_idx];
    while (*prev_ptr) {
        if (*prev_ptr == fm) {
            *prev_ptr = fm->next;
            break;
        }
        prev_ptr = &(*prev_ptr)->next;
    }

    snprintf(fm->filename, sizeof(fm->filename), "%s", new_path);
    snprintf(fm->display_name, sizeof(fm->display_name), "%s", file_only_buffer);
    snprintf(fm->folder_path, sizeof(fm->folder_path), "%s", dest_folder);
    fm->last_modified = time(NULL);

    unsigned int new_idx = hash_filename(new_path);
    fm->next = g_file_map[new_idx];
    g_file_map[new_idx] = fm;

    int ss_id = fm->ss_id;

    nm_log("MOVE: Updated metadata - filename='%s', display_name='%s', folder_path='%s'",
           fm->filename, fm->display_name, fm->folder_path);

    pthread_mutex_unlock(&filemeta_lock);

    pthread_mutex_lock(&g_lock);
    StorageServerInfo *ss = NULL;
    for (int i = 0; i < g_server_count; i++) {
        if (g_servers[i].id == ss_id && g_servers[i].alive) {
            ss = &g_servers[i];
            break;
        }
    }

    if (ss) {
        char cmd[512];
        char response[512];
        snprintf(cmd, sizeof(cmd), "RENAME %s %s\n", old_filename, new_path);

        int result = ss_send_command(ss->ip, ss->client_port, cmd, response, sizeof(response));

        if (result == 0 && strstr(response, "OK")) {
            nm_log("File physically renamed on SS: %s -> %s", old_filename, new_path);
        } else {
            nm_log("WARNING: File metadata updated but physical rename failed on SS: %s", 
                   response[0] ? response : "no response");

        }
    } else {
        nm_log("WARNING: SS %d not found or not alive, file physically not renamed", ss_id);
    }
    pthread_mutex_unlock(&g_lock);

    lru_invalidate(old_filename);
    lru_put(new_path, fm);

    nm_log("File moved: %s to folder %s", file_only_buffer, dest_folder);

    filemeta_mark_dirty();

    return ERR_OK;
}

char** foldermeta_list_contents(const char *foldername, int *count) {
    if (!count) return NULL;

    *count = 0;
    char **items = malloc(1000 * sizeof(char*));
    if (!items) return NULL;

    int idx = 0;

    nm_log("Listing contents of folder: '%s'", foldername);

    pthread_mutex_lock(&filemeta_lock);
    for (int i = 0; i < FILE_HASH_SIZE; i++) {
        for (FileMeta *fm = g_file_map[i]; fm; fm = fm->next) {
            nm_log("  Checking file: filename='%s', folder_path='%s', display_name='%s'",
                   fm->filename, fm->folder_path, fm->display_name);
            if (strcmp(fm->folder_path, foldername) == 0) {
                nm_log("    -> MATCH! Adding '%s'", fm->display_name);
                items[idx++] = strdup(fm->display_name);
                if (idx >= 1000) goto done_files;
            }
        }
    }
done_files:
    nm_log("Found %d files in folder '%s'", idx, foldername);
    pthread_mutex_unlock(&filemeta_lock);

    pthread_mutex_lock(&folder_lock);
    for (int i = 0; i < FOLDER_HASH_SIZE; i++) {
        for (FolderMeta *fm = g_folder_map[i]; fm; fm = fm->next) {

            char *parent = get_parent_folder(fm->foldername);
            bool is_immediate_child = false;

            if (parent) {
                if (strlen(foldername) == 0) {

                    is_immediate_child = (strlen(parent) == 0);
                } else {
                    is_immediate_child = (strcmp(parent, foldername) == 0);
                }
                free(parent);
            } else {
                is_immediate_child = (strlen(foldername) == 0);
            }

            if (is_immediate_child) {
                char *folder_name = get_folder_name(fm->foldername);
                if (folder_name) {
                    items[idx++] = folder_name;
                    if (idx >= 1000) {
                        pthread_mutex_unlock(&folder_lock);
                        goto done;
                    }
                }
            }
        }
    }
    pthread_mutex_unlock(&folder_lock);

done:
    *count = idx;
    return items;
}

bool is_valid_folder_path(const char *path) {
    if (!path) return false;

    if (strlen(path) == 0) return true;

    for (const char *p = path; *p; p++) {
        if (*p == '/' && *(p+1) == '/') return false;
        if (*p == '.' && *(p+1) == '.') return false;
    }

    size_t len = strlen(path);
    if (path[0] == '/' || (len > 0 && path[len-1] == '/')) return false;

    return true;
}

char* get_parent_folder(const char *path) {
    if (!path || strlen(path) == 0) return strdup("");

    char *last_slash = strrchr(path, '/');
    if (!last_slash) return strdup("");

    size_t len = last_slash - path;
    char *parent = malloc(len + 1);
    if (parent) {
        memcpy(parent, path, len);
        parent[len] = '\0';
    }
    return parent;
}

char* get_folder_name(const char *path) {
    if (!path) return NULL;

    char *last_slash = strrchr(path, '/');
    return strdup(last_slash ? last_slash + 1 : path);
}

bool is_subfolder(const char *parent, const char *child) {
    if (!parent || !child) return false;

    size_t parent_len = strlen(parent);
    if (parent_len == 0) return true;

    if (strncmp(child, parent, parent_len) != 0) return false;

    if (child[parent_len] != '/' && child[parent_len] != '\0') return false;

    return true;
}
