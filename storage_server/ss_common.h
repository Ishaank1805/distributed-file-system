 #ifndef SS_COMMON_H
 #define SS_COMMON_H

#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

 #include <stdio.h>
 #include <stdlib.h>
 #include <string.h>
 #include <unistd.h>
 #include <pthread.h>
 #include <stdbool.h>
 #include <time.h>
#include <ctype.h>
 #include <sys/socket.h>
 #include <netinet/in.h>
 #include <arpa/inet.h>
 #include <sys/stat.h>
 #include <sys/types.h>
 #include <dirent.h>
 #include <errno.h>
 #include <fcntl.h>
 #include <signal.h>

 #define SS_VERSION "1.0.0"

 #define MAX_CLIENTS 100
 #define MAX_PENDING_CONNECTIONS 10
 #define BUFFER_SIZE 8192
 #define MAX_MESSAGE_SIZE 65536

 #define MAX_FILENAME_LEN 256
 #define MAX_PATH_LEN 256
 #define MAX_USERNAME_LEN 64
 #define MAX_CONTENT_SIZE (10 * 1024 * 1024)
 #define MAX_WORD_LEN 256
 #define MAX_SENTENCE_LEN 4096
 #define MAX_SENTENCES 10000
 #define MAX_FILES 10000

 #define STORAGE_DIR "./ss_storage"
 #define METADATA_DIR "./ss_storage/.metadata"
 #define UNDO_DIR "./ss_storage/.undo"
 #define CHECKPOINT_DIR "./ss_storage/.checkpoints"
 #define LOG_DIR "./ss_logs"
 #define LOG_FILE "./ss_logs/storage_server.log"

 #define LOCK_TIMEOUT_SECONDS 30
 #define MAX_LOCKS_PER_FILE 100

 #define STREAM_WORD_DELAY_MS 100

 #define MAX_CHECKPOINTS_PER_FILE 10
 #define MAX_CHECKPOINT_TAG_LEN 32

 #define MAX_REPLICA_SERVERS 2
 #define REPLICATION_TIMEOUT_SECONDS 5

 typedef enum {
     ACCESS_NONE = 0,
     ACCESS_READ = 1,
     ACCESS_WRITE = 2,
     ACCESS_READ_WRITE = 3
 } AccessType;

 #define MAX_ACL_ENTRIES 64
 typedef struct {
     char username[MAX_USERNAME_LEN];
     AccessType access;
 } ACLEntry;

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
     char storage_path[MAX_PATH_LEN];
     pthread_rwlock_t metadata_lock;

     ACLEntry acl[MAX_ACL_ENTRIES];
     int acl_count;
 } FileMetadata;

 typedef struct {
     char filename[MAX_FILENAME_LEN];
     int sentence_num;
     bool locked;
     char locked_by_user[MAX_USERNAME_LEN];
     int client_fd;
     time_t lock_time;
     pthread_mutex_t lock;
 } SentenceLock;

 typedef struct {
     char filename[MAX_FILENAME_LEN];
     SentenceLock* sentence_locks;
     int num_sentences;
     pthread_mutex_t manager_lock;
 } FileLockManager;

 typedef struct {
     char filename[MAX_FILENAME_LEN];
     char* previous_content;
     size_t content_size;
     time_t timestamp;
     char modified_by[MAX_USERNAME_LEN];
 } UndoHistory;

 typedef struct {
     char filename[MAX_FILENAME_LEN];
     char tag[MAX_CHECKPOINT_TAG_LEN];
     char* content;
     size_t content_size;
     time_t created;
     char created_by[MAX_USERNAME_LEN];
 } Checkpoint;

 typedef struct {
     int socket_fd;
     char ip_address[16];
     int port;
     char username[MAX_USERNAME_LEN];
     time_t connected_at;
     bool authenticated;
     pthread_t thread_id;
 } ClientConnection;

 typedef struct {
     char nm_ip[16];
     int nm_port;
     int client_port;
     int ss_id;
     bool running;
     bool registered_with_nm;
     pthread_mutex_t config_lock;
 } ServerConfig;

 typedef struct {
     unsigned long total_reads;
     unsigned long total_writes;
     unsigned long total_creates;
     unsigned long total_deletes;
     unsigned long total_streams;
     unsigned long total_undos;
     unsigned long total_checkpoints;
     unsigned long active_connections;
     time_t start_time;
     pthread_mutex_t stats_lock;
 } ServerStats;

 typedef struct {
     ServerConfig config;
     ServerStats stats;
     FileMetadata* file_metadata_cache;
     int num_files;
     FileLockManager* lock_managers;
     int num_lock_managers;
     UndoHistory* undo_history;
     int num_undo_entries;
     pthread_rwlock_t global_state_lock;
 } ServerState;

 #define MIN(a, b) ((a) < (b) ? (a) : (b))
 #define MAX(a, b) ((a) > (b) ? (a) : (b))

 #define SAFE_FREE(ptr) do { \
     if (ptr) { \
         free(ptr); \
         ptr = NULL; \
     } \
 } while(0)

 #define SAFE_CLOSE(fd) do { \
     if (fd >= 0) { \
         close(fd); \
         fd = -1; \
     } \
 } while(0)

 #define SAFE_MALLOC(ptr, size) do { \
     ptr = malloc(size); \
     if (!ptr) { \
         fprintf(stderr, "Memory allocation failed: %s:%d\n", __FILE__, __LINE__); \
         exit(EXIT_FAILURE); \
     } \
     memset(ptr, 0, size); \
 } while(0)

 extern ServerState g_server_state;

 extern volatile sig_atomic_t g_shutdown_requested;

 void get_timestamp_str(char* buffer, size_t size);

 int ensure_directory_exists(const char* path);

 long get_file_size(const char* filepath);

 bool file_exists(const char* filepath);

 int copy_file(const char* src, const char* dst);

 char* read_file_content(const char* filepath, size_t* size);

 int write_file_content(const char* filepath, const char* content, size_t size);

 void trim_whitespace(char* str);

 int count_words(const char* str);

 int count_characters(const char* str);

 void safe_strncpy(char* dest, const char* src, size_t size);

 #endif
