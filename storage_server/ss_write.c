 #include "ss_write.h"
 #include "ss_file_ops.h"
 #include "ss_persistence.h"
 #include "ss_logging.h"
 #include "ss_replication.h"
 #include "ss_undo.h"
 #include "ss_nm_client.h"
 #include <ctype.h>
 #include <stdatomic.h>
 #include <errno.h>

 #define MAX_WRITE_SESSIONS 1000
 #define SESSION_TIMEOUT_SECONDS 300
 #define LOCK_CHECK_INTERVAL_MS 100
 #define MAX_LOCK_ATTEMPTS 300

 static WriteSession g_write_sessions[MAX_WRITE_SESSIONS];
 static int g_next_session_id = 1;
 static pthread_mutex_t g_sessions_lock = PTHREAD_MUTEX_INITIALIZER;
 static pthread_mutex_t g_session_id_lock = PTHREAD_MUTEX_INITIALIZER;

 static WriteOpsStats g_write_stats = {0};
 static pthread_mutex_t g_stats_lock = PTHREAD_MUTEX_INITIALIZER;

 static bool g_write_ops_initialized = false;

typedef struct {
    char filename[MAX_FILENAME_LEN];
    pthread_mutex_t* sentence_locks;
    char** lock_owners;
    int* lock_client_fds;
    _Atomic(uint8_t)* sentence_locked_flags;
    int num_sentences;
    pthread_rwlock_t file_metadata_lock;
    bool active;
} FileLockState;

 #define MAX_FILE_LOCKS 100
 static FileLockState g_file_locks[MAX_FILE_LOCKS];
 static pthread_mutex_t g_file_locks_lock = PTHREAD_MUTEX_INITIALIZER;

 int write_ops_init(void) {
     if (g_write_ops_initialized) {
         log_warning("Write operations already initialized");
         return 0;
     }

     pthread_mutex_lock(&g_sessions_lock);
     for (int i = 0; i < MAX_WRITE_SESSIONS; i++) {
         memset(&g_write_sessions[i], 0, sizeof(WriteSession));
         g_write_sessions[i].session_id = 0;
         g_write_sessions[i].active = false;
         g_write_sessions[i].modified_sentences = NULL;
         g_write_sessions[i].num_sentences = 0;
         g_write_sessions[i].client_fd = -1;
         pthread_mutex_init(&g_write_sessions[i].session_lock, NULL);
     }
     pthread_mutex_unlock(&g_sessions_lock);

     pthread_mutex_lock(&g_file_locks_lock);
     for (int i = 0; i < MAX_FILE_LOCKS; i++) {
         memset(&g_file_locks[i], 0, sizeof(FileLockState));
         g_file_locks[i].active = false;
         g_file_locks[i].sentence_locks = NULL;
         g_file_locks[i].lock_owners = NULL;
         g_file_locks[i].lock_client_fds = NULL;
         g_file_locks[i].sentence_locked_flags = NULL;
         g_file_locks[i].num_sentences = 0;
         pthread_rwlock_init(&g_file_locks[i].file_metadata_lock, NULL);
     }
     pthread_mutex_unlock(&g_file_locks_lock);

     pthread_mutex_init(&g_stats_lock, NULL);
     pthread_mutex_init(&g_session_id_lock, NULL);
     write_ops_reset_stats();

     g_write_ops_initialized = true;
     log_info("Write operations initialized");

     return 0;
 }

 void write_ops_shutdown(void) {
     if (!g_write_ops_initialized) {
         return;
     }

     write_ops_print_stats();

     pthread_mutex_lock(&g_sessions_lock);
     for (int i = 0; i < MAX_WRITE_SESSIONS; i++) {
         if (g_write_sessions[i].active) {

             if (g_write_sessions[i].modified_sentences) {
                 for (int j = 0; j < g_write_sessions[i].num_sentences; j++) {
                     SAFE_FREE(g_write_sessions[i].modified_sentences[j]);
                 }
                 SAFE_FREE(g_write_sessions[i].modified_sentences);
             }
             g_write_sessions[i].active = false;
         }
     }
     pthread_mutex_unlock(&g_sessions_lock);

     pthread_mutex_lock(&g_file_locks_lock);
     for (int i = 0; i < MAX_FILE_LOCKS; i++) {
         if (g_file_locks[i].active) {
             SAFE_FREE(g_file_locks[i].sentence_locks);

             if (g_file_locks[i].lock_owners) {
                 for (int j = 0; j < g_file_locks[i].num_sentences; j++) {
                     SAFE_FREE(g_file_locks[i].lock_owners[j]);
                 }
                 SAFE_FREE(g_file_locks[i].lock_owners);
             }

             SAFE_FREE(g_file_locks[i].lock_client_fds);
             g_file_locks[i].active = false;
         }
     }
     pthread_mutex_unlock(&g_file_locks_lock);

     g_write_ops_initialized = false;
     log_info("Write operations shutdown");
 }

 static void record_lock_acquired(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_write_stats.locks_acquired++;
     g_write_stats.active_sessions++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_lock_released(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_write_stats.locks_released++;
     if (g_write_stats.active_sessions > 0) {
         g_write_stats.active_sessions--;
     }
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_lock_timeout(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_write_stats.lock_timeouts++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_lock_conflict(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_write_stats.lock_conflicts++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_write_update(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_write_stats.write_updates++;
     g_write_stats.last_write = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_sentence_modified(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_write_stats.sentences_modified++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_word_inserted(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_write_stats.words_inserted++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_write_failure(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_write_stats.failed_writes++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static FileLockState* get_file_lock_state(const char* filename, bool create) {
     pthread_mutex_lock(&g_file_locks_lock);

     for (int i = 0; i < MAX_FILE_LOCKS; i++) {
         if (g_file_locks[i].active && 
             strcmp(g_file_locks[i].filename, filename) == 0) {
             pthread_mutex_unlock(&g_file_locks_lock);
             return &g_file_locks[i];
         }
     }

     if (!create) {
         pthread_mutex_unlock(&g_file_locks_lock);
         return NULL;
     }

     for (int i = 0; i < MAX_FILE_LOCKS; i++) {
         if (!g_file_locks[i].active) {

             size_t content_size;
             char* content = persistence_read_file(filename, &content_size);
            if (!content) {
                log_info("File %s doesn't exist, creating empty file", filename);

                if (persistence_create_file(filename, "system") != ERR_SUCCESS) {
                    log_error("Failed to create empty file %s", filename);
                    pthread_mutex_unlock(&g_file_locks_lock);
                    return NULL;
                }
                content = strdup("");
                if (!content) {
                    pthread_mutex_unlock(&g_file_locks_lock);
                    return NULL;
                }
                content_size = 0;
            }

             char** sentences;
             int num_sentences;
             ErrorCode result = file_ops_parse_sentences(content, &sentences, &num_sentences);
             free(content);

             if (result != ERR_SUCCESS) {
                 pthread_mutex_unlock(&g_file_locks_lock);
                 return NULL;
             }

             for (int j = 0; j < num_sentences; j++) {
                 free(sentences[j]);
             }
             free(sentences);

             if (num_sentences == 0) {
                 num_sentences = 1;
             }

             safe_strncpy(g_file_locks[i].filename, filename, MAX_FILENAME_LEN);
             g_file_locks[i].num_sentences = num_sentences;

             g_file_locks[i].sentence_locks = malloc(num_sentences * sizeof(pthread_mutex_t));
             g_file_locks[i].lock_owners = malloc(num_sentences * sizeof(char*));
             g_file_locks[i].lock_client_fds = malloc(num_sentences * sizeof(int));
             g_file_locks[i].sentence_locked_flags = malloc(num_sentences * sizeof(_Atomic(uint8_t)));

             if (!g_file_locks[i].sentence_locks || 
                 !g_file_locks[i].lock_owners ||
                 !g_file_locks[i].lock_client_fds ||
                 !g_file_locks[i].sentence_locked_flags) {
                 SAFE_FREE(g_file_locks[i].sentence_locks);
                 SAFE_FREE(g_file_locks[i].lock_owners);
                 SAFE_FREE(g_file_locks[i].lock_client_fds);
                 SAFE_FREE(g_file_locks[i].sentence_locked_flags);
                 pthread_mutex_unlock(&g_file_locks_lock);
                 return NULL;
             }

             for (int j = 0; j < num_sentences; j++) {
                 pthread_mutex_init(&g_file_locks[i].sentence_locks[j], NULL);
                 g_file_locks[i].lock_owners[j] = NULL;
                 g_file_locks[i].lock_client_fds[j] = -1;
                 atomic_init(&g_file_locks[i].sentence_locked_flags[j], 0);
             }

             g_file_locks[i].active = true;

             pthread_mutex_unlock(&g_file_locks_lock);

             log_debug("Created file lock state for %s (%d sentences)", 
                      filename, num_sentences);

             return &g_file_locks[i];
         }
     }

     pthread_mutex_unlock(&g_file_locks_lock);
     log_error("No free file lock slots");
     return NULL;
 }

 static int get_next_session_id(void) {
     pthread_mutex_lock(&g_session_id_lock);
     int id = g_next_session_id++;
     pthread_mutex_unlock(&g_session_id_lock);
     return id;
 }

 static WriteSession* allocate_session(void) {
     pthread_mutex_lock(&g_sessions_lock);

     for (int i = 0; i < MAX_WRITE_SESSIONS; i++) {
         if (!g_write_sessions[i].active) {
             memset(&g_write_sessions[i], 0, sizeof(WriteSession));
             g_write_sessions[i].session_id = get_next_session_id();
             g_write_sessions[i].active = true;
             g_write_sessions[i].lock_time = time(NULL);
             g_write_sessions[i].client_fd = -1;
             g_write_sessions[i].modified = false;
             g_write_sessions[i].modified_sentences = NULL;
             g_write_sessions[i].num_sentences = 0;

             pthread_mutex_unlock(&g_sessions_lock);
             return &g_write_sessions[i];
         }
     }

     pthread_mutex_unlock(&g_sessions_lock);
     return NULL;
 }

 static void free_session(WriteSession* session) {
     if (!session) return;

     pthread_mutex_lock(&session->session_lock);

     if (session->modified_sentences) {
         for (int i = 0; i < session->num_sentences; i++) {
             SAFE_FREE(session->modified_sentences[i]);
         }
         SAFE_FREE(session->modified_sentences);
     }

     session->active = false;
     session->modified = false;
     session->num_sentences = 0;

     pthread_mutex_unlock(&session->session_lock);
 }

 WriteSession* write_ops_get_session_by_fd(int client_fd) {
     pthread_mutex_lock(&g_sessions_lock);

     for (int i = 0; i < MAX_WRITE_SESSIONS; i++) {
         if (g_write_sessions[i].active && 
             g_write_sessions[i].client_fd == client_fd) {
             pthread_mutex_unlock(&g_sessions_lock);
             return &g_write_sessions[i];
         }
     }

     pthread_mutex_unlock(&g_sessions_lock);
     return NULL;
 }

 WriteSession* write_ops_get_session_by_id(int session_id) {
     pthread_mutex_lock(&g_sessions_lock);

     for (int i = 0; i < MAX_WRITE_SESSIONS; i++) {
         if (g_write_sessions[i].active && 
             g_write_sessions[i].session_id == session_id) {
             pthread_mutex_unlock(&g_sessions_lock);
             return &g_write_sessions[i];
         }
     }

     pthread_mutex_unlock(&g_sessions_lock);
     return NULL;
 }

 bool write_ops_validate_session(int session_id, int client_fd, const char* username) {
     WriteSession* session = write_ops_get_session_by_id(session_id);

     if (!session) {
         return false;
     }

     if (session->client_fd != client_fd) {
         return false;
     }

     if (strcmp(session->username, username) != 0) {
         return false;
     }

     return true;
 }

bool write_ops_has_active_sessions(const char* filename) {
    if (!filename) {
        return false;
    }

    pthread_mutex_lock(&g_sessions_lock);

    for (int i = 0; i < MAX_WRITE_SESSIONS; i++) {
        if (g_write_sessions[i].active && 
            strcmp(g_write_sessions[i].filename, filename) == 0) {
            pthread_mutex_unlock(&g_sessions_lock);
            return true;
        }
    }

    pthread_mutex_unlock(&g_sessions_lock);
    return false;
}

 void write_ops_cleanup_stale_sessions(void) {
     time_t now = time(NULL);

     pthread_mutex_lock(&g_sessions_lock);

     for (int i = 0; i < MAX_WRITE_SESSIONS; i++) {
         if (g_write_sessions[i].active) {
             if (now - g_write_sessions[i].lock_time > SESSION_TIMEOUT_SECONDS) {
                 log_warning("Cleaning up stale write session %d for %s (user: %s)",
                            g_write_sessions[i].session_id,
                            g_write_sessions[i].filename,
                            g_write_sessions[i].username);

                 FileLockState* flock = get_file_lock_state(
                     g_write_sessions[i].filename, false);
                 if (flock) {
                                         pthread_rwlock_wrlock(&flock->file_metadata_lock);
                     int sent_num = g_write_sessions[i].sentence_num;
                     if (sent_num >= 0 && sent_num < flock->num_sentences) {
                         pthread_mutex_unlock(&flock->sentence_locks[sent_num]);
                         SAFE_FREE(flock->lock_owners[sent_num]);
                         flock->lock_client_fds[sent_num] = -1;
                         atomic_store(&flock->sentence_locked_flags[sent_num], 0);
                     }
                     pthread_rwlock_unlock(&flock->file_metadata_lock);
                 }

                 free_session(&g_write_sessions[i]);
                 record_lock_timeout();
             }
         }
     }

     pthread_mutex_unlock(&g_sessions_lock);
 }

 void write_ops_force_release_client_sessions(int client_fd) {
     pthread_mutex_lock(&g_sessions_lock);

     for (int i = 0; i < MAX_WRITE_SESSIONS; i++) {
         if (g_write_sessions[i].active && 
             g_write_sessions[i].client_fd == client_fd) {

             log_info("Force releasing session %d for disconnected client (fd=%d)",
                     g_write_sessions[i].session_id, client_fd);

             FileLockState* flock = get_file_lock_state(
                 g_write_sessions[i].filename, false);
             if (flock) {
                 pthread_rwlock_wrlock(&flock->file_metadata_lock);
                 int sent_num = g_write_sessions[i].sentence_num;
                 if (sent_num >= 0 && sent_num < flock->num_sentences) {
                     pthread_mutex_unlock(&flock->sentence_locks[sent_num]);
                     SAFE_FREE(flock->lock_owners[sent_num]);
                     flock->lock_client_fds[sent_num] = -1;
                     atomic_store(&flock->sentence_locked_flags[sent_num], 0);
                 }
                 pthread_rwlock_unlock(&flock->file_metadata_lock);
             }

             free_session(&g_write_sessions[i]);
         }
     }

     pthread_mutex_unlock(&g_sessions_lock);
 }

 bool write_ops_is_sentence_locked(const char* filename, int sentence_num) {
     FileLockState* flock = get_file_lock_state(filename, false);
     if (!flock) {
         return false;
     }

     pthread_rwlock_wrlock(&flock->file_metadata_lock);

     if (sentence_num < 0 || sentence_num >= flock->num_sentences) {
         pthread_rwlock_unlock(&flock->file_metadata_lock);
         return false;
     }

     bool locked = (flock->lock_owners[sentence_num] != NULL);

     pthread_rwlock_unlock(&flock->file_metadata_lock);

     return locked;
 }

 const char* write_ops_get_lock_owner(const char* filename, int sentence_num) {
     FileLockState* flock = get_file_lock_state(filename, false);
     if (!flock) {
         return NULL;
     }

     pthread_rwlock_wrlock(&flock->file_metadata_lock);

     if (sentence_num < 0 || sentence_num >= flock->num_sentences) {
         pthread_rwlock_unlock(&flock->file_metadata_lock);
         return NULL;
     }

     const char* owner = flock->lock_owners[sentence_num];

     pthread_rwlock_unlock(&flock->file_metadata_lock);

     return owner;
 }

int write_ops_acquire_lock(int socket_fd, const char* filename, 
                            int sentence_num, const char* username,
                            int timeout_seconds) {

    FileLockState* flock = get_file_lock_state(filename, true);
    if (!flock) {
        log_error("Failed to get file lock state for %s", filename);
        return -1;
    }

    if (sentence_num < 0 || sentence_num > flock->num_sentences) {
        log_error("Invalid sentence number %d (valid: 0-%d)", 
                 sentence_num, flock->num_sentences);
        return -1;
    }

    if (sentence_num == flock->num_sentences) {
        log_info("Auto-expanding file %s to add sentence %d", filename, sentence_num);

        pthread_rwlock_wrlock(&flock->file_metadata_lock);

        int new_count = sentence_num + 1;

        pthread_mutex_t* new_locks = realloc(flock->sentence_locks,
                                            new_count * sizeof(pthread_mutex_t));
        char** new_owners = realloc(flock->lock_owners,
                                   new_count * sizeof(char*));
        int* new_fds = realloc(flock->lock_client_fds,
                              new_count * sizeof(int));
        _Atomic(uint8_t)* new_flags = realloc(flock->sentence_locked_flags,
                                              new_count * sizeof(_Atomic(uint8_t)));

        if (!new_locks || !new_owners || !new_fds || !new_flags) {
            pthread_rwlock_unlock(&flock->file_metadata_lock);
            log_error("Failed to allocate lock structures for sentence expansion");
            return -1;
        }

        flock->sentence_locks = new_locks;
        flock->lock_owners = new_owners;
        flock->lock_client_fds = new_fds;
        flock->sentence_locked_flags = new_flags;

        pthread_mutex_init(&flock->sentence_locks[sentence_num], NULL);
        flock->lock_owners[sentence_num] = NULL;
        flock->lock_client_fds[sentence_num] = -1;
        atomic_init(&flock->sentence_locked_flags[sentence_num], 0);

        flock->num_sentences = new_count;

        pthread_rwlock_unlock(&flock->file_metadata_lock);

        log_info("Expanded file %s lock state to %d sentences", filename, new_count);
    }

    if (atomic_load(&flock->sentence_locked_flags[sentence_num])) {

        pthread_rwlock_rdlock(&flock->file_metadata_lock);
        const char* owner = flock->lock_owners[sentence_num];

        if (owner && strcmp(owner, username) == 0) {

            pthread_rwlock_unlock(&flock->file_metadata_lock);
            log_debug("User %s already holds lock on sentence %d", username, sentence_num);
            return -1;
        }

        pthread_rwlock_unlock(&flock->file_metadata_lock);

        log_warning("Sentence %d of %s is locked by %s", 
                   sentence_num, filename, owner ? owner : "another user");
        record_lock_conflict();
        return -1;
    }

    struct timespec timeout_ts;
    clock_gettime(CLOCK_REALTIME, &timeout_ts);
    timeout_ts.tv_sec += timeout_seconds;

    int lock_result = pthread_mutex_timedlock(
        &flock->sentence_locks[sentence_num], 
        &timeout_ts
    );

    if (lock_result == ETIMEDOUT) {
        log_warning("Lock acquisition timeout for sentence %d of %s (waited %ds)", 
                   sentence_num, filename, timeout_seconds);
        record_lock_timeout();
        return -1;
    }

    if (lock_result != 0) {
        log_error("Failed to acquire sentence lock: %s", strerror(lock_result));
        return -1;
    }

    pthread_rwlock_wrlock(&flock->file_metadata_lock);

    if (flock->lock_owners[sentence_num] != NULL) {

        pthread_rwlock_unlock(&flock->file_metadata_lock);
        pthread_mutex_unlock(&flock->sentence_locks[sentence_num]);
        record_lock_conflict();
        return -1;
    }

    flock->lock_owners[sentence_num] = strdup(username);
    flock->lock_client_fds[sentence_num] = socket_fd;
    atomic_store(&flock->sentence_locked_flags[sentence_num], 1);

    pthread_rwlock_unlock(&flock->file_metadata_lock);

    WriteSession* session = allocate_session();
    if (!session) {

        pthread_rwlock_wrlock(&flock->file_metadata_lock);
        pthread_mutex_unlock(&flock->sentence_locks[sentence_num]);
        SAFE_FREE(flock->lock_owners[sentence_num]);
        flock->lock_client_fds[sentence_num] = -1;
        atomic_store(&flock->sentence_locked_flags[sentence_num], 0);
        pthread_rwlock_unlock(&flock->file_metadata_lock);
        atomic_store(&flock->sentence_locked_flags[sentence_num], 0);
        pthread_rwlock_unlock(&flock->file_metadata_lock);

        log_error("Failed to allocate write session");
        return -1;
    }

    safe_strncpy(session->filename, filename, MAX_FILENAME_LEN);
    safe_strncpy(session->username, username, MAX_USERNAME_LEN);
    session->client_fd = socket_fd;
    session->sentence_num = sentence_num;
    session->modified = false;

    pthread_rwlock_rdlock(&flock->file_metadata_lock);

    size_t content_size;
    char* content = persistence_read_file(filename, &content_size);

    if (content && content_size > 0) {
        file_ops_parse_sentences(content, &session->modified_sentences, 
                                &session->num_sentences);
        free(content);
        session->original_num_sentences = session->num_sentences;
    } else {
        if (content) free(content);

        session->modified_sentences = malloc(sizeof(char*));
        session->modified_sentences[0] = strdup("");
        session->num_sentences = 1;
        session->original_num_sentences = 1;
    }

    if (sentence_num >= session->num_sentences) {
        int new_count = sentence_num + 1;
        char** expanded = realloc(session->modified_sentences, new_count * sizeof(char*));

        if (!expanded) {
            pthread_rwlock_unlock(&flock->file_metadata_lock);

            for (int i = 0; i < session->num_sentences; i++) {
                free(session->modified_sentences[i]);
            }
            free(session->modified_sentences);
            session->modified_sentences = NULL;
            session->num_sentences = 0;

            pthread_rwlock_wrlock(&flock->file_metadata_lock);
            pthread_mutex_unlock(&flock->sentence_locks[sentence_num]);
            SAFE_FREE(flock->lock_owners[sentence_num]);
            flock->lock_client_fds[sentence_num] = -1;
            atomic_store(&flock->sentence_locked_flags[sentence_num], 0);
            pthread_rwlock_unlock(&flock->file_metadata_lock);

            log_error("Failed to expand session sentences for %s", filename);
            return -1;
        }

        session->modified_sentences = expanded;

        for (int i = session->num_sentences; i < new_count; i++) {
            session->modified_sentences[i] = strdup("");
        }

        session->num_sentences = new_count;
        log_info("Expanded session for %s to %d sentences (locking sentence %d)",
                filename, new_count, sentence_num);
    }

    pthread_rwlock_unlock(&flock->file_metadata_lock);

    record_lock_acquired();

    log_info("Lock acquired: %s sentence %d by %s (session %d)",
                filename, sentence_num, username, session->session_id);

    return session->session_id;
}

int write_ops_release_lock(int socket_fd, int session_id) {

     pthread_mutex_lock(&g_sessions_lock);

     WriteSession* session = NULL;
     for (int i = 0; i < MAX_WRITE_SESSIONS; i++) {
         if (g_write_sessions[i].active && 
             g_write_sessions[i].session_id == session_id) {
             session = &g_write_sessions[i];
             break;
         }
     }

     if (!session) {
         pthread_mutex_unlock(&g_sessions_lock);
         log_error("Invalid session ID: %d", session_id);
         return -1;
     }

     pthread_mutex_lock(&session->session_lock);

     if (session->client_fd != socket_fd) {
         pthread_mutex_unlock(&session->session_lock);
         pthread_mutex_unlock(&g_sessions_lock);
         log_error("Session ownership mismatch");
         return -1;
     }

     if (session->modified && session->modified_sentences) {

         FileMetadata metadata;
         bool permission_granted = true;

         if (persistence_load_metadata(session->filename, &metadata) == ERR_SUCCESS) {

             bool is_owner = (strcmp(session->username, metadata.owner) == 0);

             if (!is_owner) {

                 log_info("Verifying write permission for non-owner %s on %s (owned by %s)",
                         session->username, session->filename, metadata.owner);

                 permission_granted = nm_client_verify_write_permission(session->filename, 
                                                                        session->username);

                 if (!permission_granted) {
                     log_warning("Permission verification failed for %s on %s - allowing release since lock was already granted",
                                session->username, session->filename);

                     permission_granted = true;
                 } else {
                     log_info("Permission verified: %s has write access to %s",
                             session->username, session->filename);
                 }
             }
         }

         size_t current_size;
         char* current_content = persistence_read_file(session->filename, &current_size);

         char** current_sentences = NULL;
         int current_num_sentences = 0;

         if (current_content && current_size > 0) {
             file_ops_parse_sentences(current_content, &current_sentences, &current_num_sentences);
         }

         char** merged_sentences = NULL;
         int merged_count = 0;

         if (current_sentences && current_num_sentences > 0) {

             merged_count = (session->num_sentences > current_num_sentences) ? 
                           session->num_sentences : current_num_sentences;
             merged_sentences = malloc(merged_count * sizeof(char*));

             for (int i = 0; i < merged_count; i++) {
                 if (i == session->sentence_num) {

                     merged_sentences[i] = strdup(session->modified_sentences[i]);
                 } else if (i < current_num_sentences) {

                     merged_sentences[i] = strdup(current_sentences[i]);
                 } else if (i < session->num_sentences) {

                     merged_sentences[i] = strdup(session->modified_sentences[i]);
                 } else {

                     merged_sentences[i] = strdup("");
                 }
             }
         } else {

             merged_count = session->num_sentences;
             merged_sentences = malloc(merged_count * sizeof(char*));
             for (int i = 0; i < merged_count; i++) {
                 merged_sentences[i] = strdup(session->modified_sentences[i]);
             }
         }

         char* new_content = file_ops_reconstruct_content(merged_sentences, merged_count);

         if (merged_sentences) {
             for (int i = 0; i < merged_count; i++) {
                 free(merged_sentences[i]);
             }
             free(merged_sentences);
         }

         if (current_sentences) {
             for (int i = 0; i < current_num_sentences; i++) {
                 free(current_sentences[i]);
             }
             free(current_sentences);
         }

         if (new_content) {

             if (current_content) {
                 undo_save_state(session->filename, current_content, current_size, 
                               session->username);
             }

             ErrorCode result = persistence_write_file(session->filename, 
                                                      new_content, strlen(new_content));

             if (current_content) {
                 free(current_content);
             }

             if (result == ERR_SUCCESS) {
                 log_file_operation("WRITE", session->filename, 
                                   session->username, true);
                 record_sentence_modified();

                 if (merged_count != session->original_num_sentences) {
                     log_info("Sentence count changed from %d to %d after write to %s",
                             session->original_num_sentences, merged_count, 
                             session->filename);

                     FileLockState* flock = get_file_lock_state(session->filename, false);
                     if (flock) {
                         pthread_rwlock_wrlock(&flock->file_metadata_lock);

                         int old_count = flock->num_sentences;
                         int new_count = merged_count;

                         if (new_count != old_count) {

                             pthread_mutex_t* new_locks = realloc(flock->sentence_locks,
                                                                 new_count * sizeof(pthread_mutex_t));
                             char** new_owners = realloc(flock->lock_owners,
                                                        new_count * sizeof(char*));
                             int* new_fds = realloc(flock->lock_client_fds,
                                                   new_count * sizeof(int));
                             _Atomic(uint8_t)* new_flags = realloc(flock->sentence_locked_flags,
                                                                   new_count * sizeof(_Atomic(uint8_t)));

                             if (new_locks && new_owners && new_fds && new_flags) {
                                 flock->sentence_locks = new_locks;
                                 flock->lock_owners = new_owners;
                                 flock->lock_client_fds = new_fds;
                                 flock->sentence_locked_flags = new_flags;

                                 for (int j = old_count; j < new_count; j++) {
                                     pthread_mutex_init(&flock->sentence_locks[j], NULL);
                                     flock->lock_owners[j] = NULL;
                                     flock->lock_client_fds[j] = -1;
                                     atomic_init(&flock->sentence_locked_flags[j], 0);
                                 }

                                 flock->num_sentences = new_count;
                                 log_info("Updated file lock state for %s: %d -> %d sentences",
                                         session->filename, old_count, new_count);
                             } else {
                                 log_error("Failed to reallocate lock structures for %s",
                                          session->filename);
                             }
                         }

                         pthread_rwlock_unlock(&flock->file_metadata_lock);
                     }
                 }

                 int word_count = 0, char_count = 0;
                 file_ops_calculate_stats(new_content, &word_count, &char_count, NULL);
                 nm_client_notify_file_updated(session->filename, word_count, char_count);

                 if (replication_is_enabled()) {
                     replication_replicate_write(session->filename, new_content, 
                                               strlen(new_content));
                 }
             } else {
                 log_file_operation("WRITE", session->filename, 
                                   session->username, false);
                 record_write_failure();
             }

             free(new_content);
         }
     }

     FileLockState* flock = get_file_lock_state(session->filename, false);
     if (flock) {
                 pthread_rwlock_wrlock(&flock->file_metadata_lock);
         int sent_num = session->sentence_num;
         if (sent_num >= 0 && sent_num < flock->num_sentences) {
             pthread_mutex_unlock(&flock->sentence_locks[sent_num]);
             SAFE_FREE(flock->lock_owners[sent_num]);
             flock->lock_client_fds[sent_num] = -1;
             atomic_store(&flock->sentence_locked_flags[sent_num], 0);
         }
         pthread_rwlock_unlock(&flock->file_metadata_lock);
     }

     log_info("Lock released: session %d (modified: %s)", 
             session_id, session->modified ? "yes" : "no");

     if (session->modified_sentences) {
         for (int i = 0; i < session->num_sentences; i++) {
             SAFE_FREE(session->modified_sentences[i]);
         }
         SAFE_FREE(session->modified_sentences);
     }

     session->active = false;
     session->modified = false;
     session->num_sentences = 0;

     pthread_mutex_unlock(&session->session_lock);
     pthread_mutex_unlock(&g_sessions_lock);

     record_lock_released();

     return 0;
 }

int handle_write_lock(int socket_fd, const WriteLockRequest* req) {
    if (!req) {
        SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_PARAMETER, "Invalid request");
    }

    log_request("client", 0, req->header.username, "WRITE_LOCK", req->filename);

    if (!validate_filename(req->filename)) {
        SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_FILENAME, "Invalid filename");
    }

    if (!persistence_file_exists(req->filename)) {
        SEND_ERROR_AND_RETURN(socket_fd, ERR_FILE_NOT_FOUND, "File not found");
    }

    ErrorCode validation = write_ops_validate_sentence_num(req->filename, req->sentence_num);
    if (validation != ERR_SUCCESS) {
        return send_error_response(socket_fd, error_code_to_status(validation),
                                  error_get_message(validation));
    }

    int session_id = write_ops_acquire_lock(socket_fd, req->filename, 
                                           req->sentence_num, req->header.username,
                                           req->timeout_seconds);

    if (session_id < 0) {
        if (write_ops_is_sentence_locked(req->filename, req->sentence_num)) {
            const char* owner = write_ops_get_lock_owner(req->filename, 
                                                        req->sentence_num);
            char msg_buf[256];
            snprintf(msg_buf, sizeof(msg_buf), "Sentence locked by %s", 
                    owner ? owner : "another user");
            SEND_ERROR_AND_RETURN(socket_fd, ERR_SENTENCE_LOCKED, msg_buf);
        } else {
            SEND_ERROR_AND_RETURN(socket_fd, ERR_LOCK_FAILED, "Failed to acquire lock");
        }
    }

    char response[256];
    snprintf(response, sizeof(response), "%s (session: %d)", 
            SUCCESS_MSG_WRITE_LOCKED, session_id);

    return send_success_response(socket_fd, response);
}

 int handle_write_update(int socket_fd, const WriteUpdateRequest* req) {
     if (!req) {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_PARAMETER, "Invalid request");
     }

     log_debug("Write update: sentence %d, word %d, content '%s'",
              req->sentence_num, req->word_index, req->content);

     WriteSession* session = write_ops_get_session_by_fd(socket_fd);

     if (!session) {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_SENTENCE_NOT_LOCKED, 
                              "No active write session");
     }

     pthread_mutex_lock(&session->session_lock);

     if (session->sentence_num != req->sentence_num) {
         pthread_mutex_unlock(&session->session_lock);
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_SENTENCE_NUM, 
                              "Sentence number mismatch");
     }

     if (req->sentence_num >= session->num_sentences) {
         pthread_mutex_unlock(&session->session_lock);
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_SENTENCE_NUM, 
                              "Sentence index out of range");
     }

     char** current_sentence = &session->modified_sentences[req->sentence_num];

     ErrorCode result = write_ops_update_word(current_sentence, req->word_index, 
                                             req->content);

     if (result != ERR_SUCCESS) {
         pthread_mutex_unlock(&session->session_lock);
         return send_error_response(socket_fd, error_code_to_status(result), 
                                    error_get_message(result));
     }

     if (strchr(req->content, '.') || strchr(req->content, '!') || 
         strchr(req->content, '?')) {

         char** new_sentences;
         int new_count;
         result = write_ops_split_on_delimiters(*current_sentence, 
                                               &new_sentences, &new_count);

         if (result == ERR_SUCCESS && new_count > 1) {

             int total_sentences = session->num_sentences - 1 + new_count;
             char** updated_sentences = malloc(total_sentences * sizeof(char*));

             if (updated_sentences) {

                 for (int i = 0; i < req->sentence_num; i++) {
                     updated_sentences[i] = session->modified_sentences[i];
                 }

                 for (int i = 0; i < new_count; i++) {
                     updated_sentences[req->sentence_num + i] = new_sentences[i];
                 }

                 for (int i = req->sentence_num + 1; i < session->num_sentences; i++) {
                     updated_sentences[i - 1 + new_count] = session->modified_sentences[i];
                 }

                 free(*current_sentence);
                 free(session->modified_sentences);
                 free(new_sentences);

                 session->modified_sentences = updated_sentences;
                 session->num_sentences = total_sentences;

                 log_debug("Sentence %d split into %d sentences", 
                          req->sentence_num, new_count);
             }
         } else if (new_sentences) {

             for (int i = 0; i < new_count; i++) {
                 free(new_sentences[i]);
             }
             free(new_sentences);
         }
     }

     session->modified = true;

     pthread_mutex_unlock(&session->session_lock);

     record_write_update();
     record_word_inserted();

     return send_success_response(socket_fd, "Word updated");
 }

 int handle_write_release(int socket_fd, const WriteReleaseRequest* req) {
     if (!req) {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_INVALID_PARAMETER, "Invalid request");
     }

     log_request("client", 0, req->header.username, "WRITE_RELEASE", req->filename);

     WriteSession* session = write_ops_get_session_by_fd(socket_fd);

     if (!session) {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_SENTENCE_NOT_LOCKED, 
                              "No active write session");
     }

     int session_id = session->session_id;

     int result = write_ops_release_lock(socket_fd, session_id);

     if (result != 0) {
         SEND_ERROR_AND_RETURN(socket_fd, ERR_UNLOCK_FAILED, "Failed to release lock");
     }

     return send_success_response(socket_fd, SUCCESS_MSG_WRITE_RELEASED);
 }

ErrorCode write_ops_update_word(char** sentence, int word_index, const char* content) {
    if (!sentence || !*sentence || !content) {
        return ERR_INVALID_PARAMETER;
    }

    char trailing_delimiter = '\0';
    size_t orig_len = strlen(*sentence);
    if (orig_len > 0) {
        char last_char = (*sentence)[orig_len - 1];
        if (last_char == '.' || last_char == '!' || last_char == '?') {
            trailing_delimiter = last_char;
        }
    }

    char** words;
    int word_count;
    ErrorCode result = file_ops_parse_words(*sentence, &words, &word_count);

    if (result != ERR_SUCCESS) {
        return result;
    }

    int actual_word_count = word_count;
    bool has_delimiter_word = false;
    if (word_count > 0 && trailing_delimiter != '\0') {
        char* last_word = words[word_count - 1];
        if (strlen(last_word) == 1 && 
            (last_word[0] == '.' || last_word[0] == '!' || last_word[0] == '?')) {
            actual_word_count = word_count - 1;
            has_delimiter_word = true;
        }
    }

    if (word_index < 1 || word_index > actual_word_count + 1) {

        for (int i = 0; i < word_count; i++) {
            free(words[i]);
        }
        free(words);
        return ERR_INVALID_WORD_INDEX;
    }

    int array_index = word_index - 1;

    if (array_index < 0 || array_index > actual_word_count) {

        for (int i = 0; i < word_count; i++) {
            free(words[i]);
        }
        free(words);
        return ERR_INVALID_WORD_INDEX;
    }

    char** content_words;
    int content_word_count;
    result = file_ops_parse_words(content, &content_words, &content_word_count);

    if (result != ERR_SUCCESS) {
        for (int i = 0; i < word_count; i++) {
            free(words[i]);
        }
        free(words);
        return result;
    }

    if (content_word_count == 0) {

        for (int i = 0; i < word_count; i++) {
            free(words[i]);
        }
        free(words);
        for (int i = 0; i < content_word_count; i++) {
            free(content_words[i]);
        }
        free(content_words);
        return ERR_SUCCESS;
    }

    int new_word_count = actual_word_count + content_word_count + (has_delimiter_word ? 1 : 0);
    char** new_words = malloc(new_word_count * sizeof(char*));

    if (!new_words) {
        for (int i = 0; i < word_count; i++) {
            free(words[i]);
        }
        free(words);
        for (int i = 0; i < content_word_count; i++) {
            free(content_words[i]);
        }
        free(content_words);
        return ERR_OUT_OF_MEMORY;
    }

    int new_idx = 0;

    for (int i = 0; i < array_index; i++) {
        new_words[new_idx++] = words[i];
    }

    for (int i = 0; i < content_word_count; i++) {
        new_words[new_idx++] = content_words[i];
    }

    for (int i = array_index; i < actual_word_count; i++) {
        new_words[new_idx++] = words[i];
    }

    if (has_delimiter_word) {
        new_words[new_idx++] = words[word_count - 1];
    }

    for (int i = 0; i < actual_word_count; i++) {
        if (i < array_index || i >= array_index) {

        }
    }
    free(words);
    free(content_words);

    size_t total_len = 0;
    for (int i = 0; i < new_word_count; i++) {
        total_len += strlen(new_words[i]);
        if (i < new_word_count - 1) {
            total_len += 1;
        }
    }

    char* new_sentence = malloc(total_len + 1);
    if (!new_sentence) {
        for (int i = 0; i < new_word_count; i++) {
            free(new_words[i]);
        }
        free(new_words);
        return ERR_OUT_OF_MEMORY;
    }

    size_t offset = 0;
    for (int i = 0; i < new_word_count; i++) {
        size_t len = strlen(new_words[i]);
        memcpy(new_sentence + offset, new_words[i], len);
        offset += len;

        if (i < new_word_count - 1) {
            new_sentence[offset++] = ' ';
        }

        free(new_words[i]);
    }
    new_sentence[offset] = '\0';

    free(new_words);

    free(*sentence);
    *sentence = new_sentence;

    return ERR_SUCCESS;
} ErrorCode write_ops_split_on_delimiters(const char* sentence, 
                                         char*** sentences, int* count) {
     if (!sentence || !sentences || !count) {
         return ERR_INVALID_PARAMETER;
     }

     return file_ops_parse_sentences(sentence, sentences, count);
 }

 char* write_ops_insert_word(const char* sentence, int word_index, const char* word) {
     if (!sentence || !word) {
         return NULL;
     }

     char* sentence_copy = strdup(sentence);
     if (!sentence_copy) {
         return NULL;
     }

     ErrorCode result = write_ops_update_word(&sentence_copy, word_index, word);

     if (result != ERR_SUCCESS) {
         free(sentence_copy);
         return NULL;
     }

     return sentence_copy;
 }

 char* write_ops_replace_word(const char* sentence, int word_index, const char* word) {

     return write_ops_insert_word(sentence, word_index, word);
 }

 ErrorCode write_ops_validate_sentence_num(const char* filename, int sentence_num) {
     if (sentence_num < 0) {
         return ERR_INVALID_SENTENCE_NUM;
     }

     size_t content_size;
     char* content = persistence_read_file(filename, &content_size);
     if (!content) {
         return ERR_FILE_READ_FAILED;
     }

     char** sentences;
     int num_sentences;
     ErrorCode result = file_ops_parse_sentences(content, &sentences, &num_sentences);
     free(content);

     if (result != ERR_SUCCESS) {
         return result;
     }

     for (int i = 0; i < num_sentences; i++) {
         free(sentences[i]);
     }
     free(sentences);

     if (num_sentences == 0 && sentence_num == 0) {
         return ERR_SUCCESS;
     }

     if (sentence_num >= num_sentences) {
         return ERR_INVALID_SENTENCE_NUM;
     }

     return ERR_SUCCESS;
 }

 ErrorCode write_ops_validate_word_index(const char* sentence, int word_index) {
     if (!sentence) {
         return ERR_INVALID_PARAMETER;
     }

     if (word_index < 1) {
         return ERR_INVALID_WORD_INDEX;
     }

     char** words;
     int word_count;
     ErrorCode result = file_ops_parse_words(sentence, &words, &word_count);

     if (result != ERR_SUCCESS) {
         return result;
     }

     for (int i = 0; i < word_count; i++) {
         free(words[i]);
     }
     free(words);

     if (word_index > word_count + 1) {
         return ERR_INVALID_WORD_INDEX;
     }

     return ERR_SUCCESS;
 }

 WriteOpsStats* write_ops_get_stats(void) {
     return &g_write_stats;
 }

 void write_ops_reset_stats(void) {
     pthread_mutex_lock(&g_stats_lock);
     memset(&g_write_stats, 0, sizeof(WriteOpsStats));
     pthread_mutex_unlock(&g_stats_lock);
 }

 void write_ops_print_stats(void) {
     pthread_mutex_lock(&g_stats_lock);

     log_info("=== Write Operations Statistics ===");
     log_info("Locks Acquired: %lu", g_write_stats.locks_acquired);
     log_info("Locks Released: %lu", g_write_stats.locks_released);
     log_info("Lock Timeouts: %lu", g_write_stats.lock_timeouts);
     log_info("Lock Conflicts: %lu", g_write_stats.lock_conflicts);
     log_info("Write Updates: %lu", g_write_stats.write_updates);
     log_info("Sentences Modified: %lu", g_write_stats.sentences_modified);
     log_info("Words Inserted: %lu", g_write_stats.words_inserted);
     log_info("Failed Writes: %lu", g_write_stats.failed_writes);
     log_info("Active Sessions: %lu", g_write_stats.active_sessions);

     if (g_write_stats.last_write > 0) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&g_write_stats.last_write));
         log_info("Last Write: %s", time_str);
     }

     pthread_mutex_unlock(&g_stats_lock);
 }

 void write_ops_print_active_sessions(void) {
     pthread_mutex_lock(&g_sessions_lock);

     log_info("=== Active Write Sessions ===");
     int active_count = 0;

     for (int i = 0; i < MAX_WRITE_SESSIONS; i++) {
         if (g_write_sessions[i].active) {
             active_count++;
             log_info("Session %d: %s sentence %d by %s (modified: %s, fd: %d)",
                     g_write_sessions[i].session_id,
                     g_write_sessions[i].filename,
                     g_write_sessions[i].sentence_num,
                     g_write_sessions[i].username,
                     g_write_sessions[i].modified ? "yes" : "no",
                     g_write_sessions[i].client_fd);
         }
     }

     log_info("Total active sessions: %d", active_count);

     pthread_mutex_unlock(&g_sessions_lock);
 }

 void write_ops_print_lock_state(const char* filename) {
     if (!filename) {
         return;
     }

     FileLockState* flock = get_file_lock_state(filename, false);
     if (!flock) {
         log_info("No lock state for file: %s", filename);
         return;
     }

     pthread_rwlock_wrlock(&flock->file_metadata_lock);

     log_info("=== Lock State for %s ===", filename);
     log_info("Total sentences: %d", flock->num_sentences);

     for (int i = 0; i < flock->num_sentences; i++) {
         if (flock->lock_owners[i]) {
             log_info("Sentence %d: LOCKED by %s (fd: %d)", 
                     i, flock->lock_owners[i], flock->lock_client_fds[i]);
         } else {
             log_info("Sentence %d: UNLOCKED", i);
         }
     }

     pthread_rwlock_unlock(&flock->file_metadata_lock);
 }
