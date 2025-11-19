 #include "ss_replication.h"
 #include "ss_logging.h"
 #include "ss_persistence.h"
 #include "ss_file_ops.h"
 #include "ss_nm_client.h"
 #include <netinet/in.h>
 #include <arpa/inet.h>
 #include <sys/socket.h>

 #define MAX_REPLICATION_QUEUE 10000
 #define DEFAULT_REPLICATION_TIMEOUT_MS 5000
 #define DEFAULT_RETRY_ATTEMPTS 3
 #define DEFAULT_RETRY_DELAY_MS 1000

 static ReplicaServer g_replicas[MAX_REPLICA_SERVERS];
 static int g_replica_count = 0;
 static pthread_mutex_t g_replicas_lock = PTHREAD_MUTEX_INITIALIZER;

 static ReplicationConfig g_replication_config = {
     .enabled = true,
     .max_replicas = MAX_REPLICA_SERVERS,
     .replication_timeout_ms = DEFAULT_REPLICATION_TIMEOUT_MS,
     .max_queue_size = MAX_REPLICATION_QUEUE,
     .retry_attempts = DEFAULT_RETRY_ATTEMPTS,
     .retry_delay_ms = DEFAULT_RETRY_DELAY_MS,
     .async_replication = true
 };

 static ReplicationStats g_replication_stats = {0};
 static pthread_mutex_t g_stats_lock = PTHREAD_MUTEX_INITIALIZER;

 static ReplicationQueueEntry* g_replication_queue = NULL;
 static int g_queue_size = 0;
 static int g_queue_head = 0;
 static int g_queue_tail = 0;
 static pthread_mutex_t g_queue_lock = PTHREAD_MUTEX_INITIALIZER;
 static pthread_cond_t g_queue_cond = PTHREAD_COND_INITIALIZER;

 static pthread_t g_worker_thread;
 static bool g_worker_running = false;

 static pthread_t g_health_monitor_thread;
 static bool g_health_monitor_running = false;
 static int g_health_check_interval = 30;

 static bool g_replication_initialized = false;

 int replication_init(void) {
     if (g_replication_initialized) {
         log_warning("Replication already initialized");
         return 0;
     }

     pthread_mutex_lock(&g_replicas_lock);
     for (int i = 0; i < MAX_REPLICA_SERVERS; i++) {
         memset(&g_replicas[i], 0, sizeof(ReplicaServer));
         g_replicas[i].replica_id = -1;
         g_replicas[i].active = false;
         g_replicas[i].connected = false;
         g_replicas[i].socket_fd = -1;
         pthread_mutex_init(&g_replicas[i].lock, NULL);
     }
     g_replica_count = 0;
     pthread_mutex_unlock(&g_replicas_lock);

     pthread_mutex_lock(&g_queue_lock);
     g_replication_queue = malloc(MAX_REPLICATION_QUEUE * sizeof(ReplicationQueueEntry));
     if (!g_replication_queue) {
         pthread_mutex_unlock(&g_queue_lock);
         log_error("Failed to allocate replication queue");
         return -1;
     }

     for (int i = 0; i < MAX_REPLICATION_QUEUE; i++) {
         memset(&g_replication_queue[i], 0, sizeof(ReplicationQueueEntry));
         g_replication_queue[i].data = NULL;
     }

     g_queue_size = 0;
     g_queue_head = 0;
     g_queue_tail = 0;
     pthread_mutex_unlock(&g_queue_lock);

     pthread_mutex_init(&g_stats_lock, NULL);
     replication_reset_stats();

     g_replication_initialized = true;
     log_info("Replication initialized");

     return 0;
 }

 void replication_shutdown(void) {
     if (!g_replication_initialized) {
         return;
     }

     if (g_worker_running) {
         replication_stop_worker();
     }

     if (g_health_monitor_running) {
         replication_stop_health_monitor();
     }

     pthread_mutex_lock(&g_replicas_lock);
     for (int i = 0; i < MAX_REPLICA_SERVERS; i++) {
         if (g_replicas[i].active) {
             if (g_replicas[i].connected && g_replicas[i].socket_fd >= 0) {
                 close(g_replicas[i].socket_fd);
             }
             g_replicas[i].active = false;
         }
     }
     pthread_mutex_unlock(&g_replicas_lock);

     replication_clear_queue();

     pthread_mutex_lock(&g_queue_lock);
     SAFE_FREE(g_replication_queue);
     pthread_mutex_unlock(&g_queue_lock);

     replication_print_stats();

     g_replication_initialized = false;
     log_info("Replication shutdown complete");
 }

 bool replication_is_enabled(void) {
     return g_replication_config.enabled && g_replication_initialized;
 }

 static void record_write_replicated(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_replication_stats.writes_replicated++;
     g_replication_stats.last_replication = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_create_replicated(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_replication_stats.creates_replicated++;
     g_replication_stats.last_replication = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_delete_replicated(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_replication_stats.deletes_replicated++;
     g_replication_stats.last_replication = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_replication_failure(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_replication_stats.replication_failures++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_queue_overflow(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_replication_stats.queue_overflows++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_sync_success(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_replication_stats.successful_syncs++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 static void record_sync_failure(void) {
     pthread_mutex_lock(&g_stats_lock);
     g_replication_stats.failed_syncs++;
     pthread_mutex_unlock(&g_stats_lock);
 }

 int replication_add_replica(const char* ip, int port) {
     if (!ip || port <= 0) {
         return -1;
     }

     pthread_mutex_lock(&g_replicas_lock);

     if (g_replica_count >= MAX_REPLICA_SERVERS) {
         pthread_mutex_unlock(&g_replicas_lock);
         log_error("Maximum replica count reached");
         return -1;
     }

     for (int i = 0; i < MAX_REPLICA_SERVERS; i++) {
         if (!g_replicas[i].active) {
             memset(&g_replicas[i], 0, sizeof(ReplicaServer));
             g_replicas[i].replica_id = i;
             safe_strncpy(g_replicas[i].ip_address, ip, sizeof(g_replicas[i].ip_address));
             g_replicas[i].port = port;
             g_replicas[i].active = true;
             g_replicas[i].connected = false;
             g_replicas[i].socket_fd = -1;
             g_replicas[i].operations_replicated = 0;
             g_replicas[i].replication_failures = 0;
             pthread_mutex_init(&g_replicas[i].lock, NULL);

             g_replica_count++;

             pthread_mutex_unlock(&g_replicas_lock);

             log_info("Replica added: %s:%d (ID: %d)", ip, port, i);

             replication_connect_replica(i);

             return i;
         }
     }

     pthread_mutex_unlock(&g_replicas_lock);
     return -1;
 }

 int replication_remove_replica(int replica_id) {
     if (replica_id < 0 || replica_id >= MAX_REPLICA_SERVERS) {
         return -1;
     }

     pthread_mutex_lock(&g_replicas_lock);

     if (!g_replicas[replica_id].active) {
         pthread_mutex_unlock(&g_replicas_lock);
         return -1;
     }

     if (g_replicas[replica_id].connected && g_replicas[replica_id].socket_fd >= 0) {
         close(g_replicas[replica_id].socket_fd);
     }

     g_replicas[replica_id].active = false;
     g_replica_count--;

     pthread_mutex_unlock(&g_replicas_lock);

     log_info("Replica removed: ID %d", replica_id);

     return 0;
 }

 ReplicaServer* replication_get_replica(int replica_id) {
     if (replica_id < 0 || replica_id >= MAX_REPLICA_SERVERS) {
         return NULL;
     }

     if (!g_replicas[replica_id].active) {
         return NULL;
     }

     return &g_replicas[replica_id];
 }

 int replication_connect_replica(int replica_id) {
     if (replica_id < 0 || replica_id >= MAX_REPLICA_SERVERS) {
         return -1;
     }

     ReplicaServer* replica = &g_replicas[replica_id];

     pthread_mutex_lock(&replica->lock);

     if (!replica->active) {
         pthread_mutex_unlock(&replica->lock);
         return -1;
     }

     if (replica->connected) {
         pthread_mutex_unlock(&replica->lock);
         log_debug("Already connected to replica %d", replica_id);
         return 0;
     }

     int sock = socket(AF_INET, SOCK_STREAM, 0);
     if (sock < 0) {
         pthread_mutex_unlock(&replica->lock);
         log_error("Failed to create socket for replica %d: %s", 
                  replica_id, strerror(errno));
         return -1;
     }

     struct timeval tv;
     tv.tv_sec = g_replication_config.replication_timeout_ms / 1000;
     tv.tv_usec = (g_replication_config.replication_timeout_ms % 1000) * 1000;
     setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
     setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

     struct sockaddr_in addr;
     memset(&addr, 0, sizeof(addr));
     addr.sin_family = AF_INET;
     addr.sin_port = htons(replica->port);

     if (inet_pton(AF_INET, replica->ip_address, &addr.sin_addr) <= 0) {
         close(sock);
         pthread_mutex_unlock(&replica->lock);
         log_error("Invalid replica IP: %s", replica->ip_address);
         return -1;
     }

     if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
         close(sock);
         pthread_mutex_unlock(&replica->lock);
         log_error("Failed to connect to replica %s:%d: %s",
                  replica->ip_address, replica->port, strerror(errno));
         return -1;
     }

     replica->socket_fd = sock;
     replica->connected = true;

     pthread_mutex_unlock(&replica->lock);

     log_info("Connected to replica %d: %s:%d", 
             replica_id, replica->ip_address, replica->port);

     return 0;
 }

 void replication_disconnect_replica(int replica_id) {
     if (replica_id < 0 || replica_id >= MAX_REPLICA_SERVERS) {
         return;
     }

     ReplicaServer* replica = &g_replicas[replica_id];

     pthread_mutex_lock(&replica->lock);

     if (replica->connected && replica->socket_fd >= 0) {
         close(replica->socket_fd);
         replica->socket_fd = -1;
     }

     replica->connected = false;

     pthread_mutex_unlock(&replica->lock);

     log_info("Disconnected from replica %d", replica_id);
 }

 int replication_list_replicas(ReplicaServer*** replicas, int* count) {
     if (!replicas || !count) {
         return -1;
     }

     pthread_mutex_lock(&g_replicas_lock);

     *count = g_replica_count;

     *replicas = (ReplicaServer**)&g_replicas;

     pthread_mutex_unlock(&g_replicas_lock);

     return 0;
 }

 int replication_queue_operation(MessageType type, const char* filename,
                                 const char* data, size_t size) {
     if (!filename) {
         return -1;
     }

     pthread_mutex_lock(&g_queue_lock);

     if (g_queue_size >= g_replication_config.max_queue_size) {
         pthread_mutex_unlock(&g_queue_lock);
         log_error("Replication queue full");
         record_queue_overflow();
         return -1;
     }

     ReplicationQueueEntry* entry = &g_replication_queue[g_queue_tail];

     entry->type = type;
     safe_strncpy(entry->filename, filename, MAX_FILENAME_LEN);

     if (data && size > 0) {
         entry->data = malloc(size);
         if (entry->data) {
             memcpy(entry->data, data, size);
             entry->data_size = size;
         } else {
             pthread_mutex_unlock(&g_queue_lock);
             log_error("Failed to allocate queue entry data");
             return -1;
         }
     } else {
         entry->data = NULL;
         entry->data_size = 0;
     }

     entry->queued_at = time(NULL);
     entry->retry_count = 0;

     g_queue_tail = (g_queue_tail + 1) % g_replication_config.max_queue_size;
     g_queue_size++;

     pthread_cond_signal(&g_queue_cond);

     pthread_mutex_unlock(&g_queue_lock);

     log_debug("Operation queued for replication: %s (%s)",
              get_message_type_name(type), filename);

     return 0;
 }

 static ReplicationQueueEntry* dequeue_operation(void) {
     pthread_mutex_lock(&g_queue_lock);

     if (g_queue_size == 0) {
         pthread_mutex_unlock(&g_queue_lock);
         return NULL;
     }

     ReplicationQueueEntry* entry = &g_replication_queue[g_queue_head];

     g_queue_head = (g_queue_head + 1) % g_replication_config.max_queue_size;
     g_queue_size--;

     pthread_mutex_unlock(&g_queue_lock);

     return entry;
 }

 void replication_clear_queue(void) {
     pthread_mutex_lock(&g_queue_lock);

     for (int i = 0; i < g_replication_config.max_queue_size; i++) {
         SAFE_FREE(g_replication_queue[i].data);
     }

     g_queue_size = 0;
     g_queue_head = 0;
     g_queue_tail = 0;

     pthread_mutex_unlock(&g_queue_lock);

     log_info("Replication queue cleared");
 }

 int replication_get_queue_size(void) {
     pthread_mutex_lock(&g_queue_lock);
     int size = g_queue_size;
     pthread_mutex_unlock(&g_queue_lock);
     return size;
 }

 static int send_replication_to_replica(int replica_id, const ReplicationMsg* msg) {
     ReplicaServer* replica = replication_get_replica(replica_id);
     if (!replica) {
         return -1;
     }

     pthread_mutex_lock(&replica->lock);

     if (!replica->connected || replica->socket_fd < 0) {
         pthread_mutex_unlock(&replica->lock);
         return -1;
     }

     int result = send_message(replica->socket_fd, msg, MSG_REPLICATE_WRITE);

     if (result >= 0) {
         replica->operations_replicated++;
         log_debug("Replicated to replica %d: %s", replica_id, msg->filename);
     } else {
         replica->replication_failures++;
         log_error("Failed to replicate to replica %d", replica_id);
     }

     pthread_mutex_unlock(&replica->lock);

     return result;
 }

 int replication_replicate_write(const char* filename, const char* content, size_t size) {
     if (!replication_is_enabled()) {
         return 0;
     }

     if (!filename || !content) {
         return -1;
     }

     if (g_replication_config.async_replication) {
         return replication_queue_operation(MSG_REPLICATE_WRITE, filename, content, size);
     }

     ReplicationMsg msg;
     memset(&msg, 0, sizeof(ReplicationMsg));

     init_message_header(&msg.header, MSG_REPLICATE_WRITE, "storage_server");
     msg.source_ss_id = nm_client_get_ss_id();
     safe_strncpy(msg.filename, filename, MAX_FILENAME_LEN);
     safe_strncpy(msg.operation, "WRITE", sizeof(msg.operation));
     msg.data_size = size;
     msg.data = (char*)content;

     int success_count = 0;
     pthread_mutex_lock(&g_replicas_lock);

     for (int i = 0; i < MAX_REPLICA_SERVERS; i++) {
         if (g_replicas[i].active && g_replicas[i].connected) {
             if (send_replication_to_replica(i, &msg) >= 0) {
                 success_count++;
             }
         }
     }

     pthread_mutex_unlock(&g_replicas_lock);

     if (success_count > 0) {
         record_write_replicated();
         log_debug("Write replicated to %d replicas", success_count);
     } else if (g_replica_count > 0) {
         record_replication_failure();
         log_warning("Failed to replicate write to any replica");
     }

     return 0;
 }

 int replication_replicate_create(const char* filename, const char* owner) {
     if (!replication_is_enabled()) {
         return 0;
     }

     if (!filename || !owner) {
         return -1;
     }

     char data[512];
     snprintf(data, sizeof(data), "{\"owner\":\"%s\"}", owner);

     if (g_replication_config.async_replication) {
         return replication_queue_operation(MSG_REPLICATE_WRITE, filename, data, strlen(data));
     }

     ReplicationMsg msg;
     memset(&msg, 0, sizeof(ReplicationMsg));

     init_message_header(&msg.header, MSG_REPLICATE_WRITE, "storage_server");
     msg.source_ss_id = nm_client_get_ss_id();
     safe_strncpy(msg.filename, filename, MAX_FILENAME_LEN);
     safe_strncpy(msg.operation, "CREATE", sizeof(msg.operation));
     msg.data_size = strlen(data);
     msg.data = data;

     int success_count = 0;
     pthread_mutex_lock(&g_replicas_lock);

     for (int i = 0; i < MAX_REPLICA_SERVERS; i++) {
         if (g_replicas[i].active && g_replicas[i].connected) {
             if (send_replication_to_replica(i, &msg) >= 0) {
                 success_count++;
             }
         }
     }

     pthread_mutex_unlock(&g_replicas_lock);

     if (success_count > 0) {
         record_create_replicated();
     }

     return 0;
 }

 int replication_replicate_delete(const char* filename) {
     if (!replication_is_enabled()) {
         return 0;
     }

     if (!filename) {
         return -1;
     }

     if (g_replication_config.async_replication) {
         return replication_queue_operation(MSG_REPLICATE_DELETE, filename, NULL, 0);
     }

     ReplicationMsg msg;
     memset(&msg, 0, sizeof(ReplicationMsg));

     init_message_header(&msg.header, MSG_REPLICATE_DELETE, "storage_server");
     msg.source_ss_id = nm_client_get_ss_id();
     safe_strncpy(msg.filename, filename, MAX_FILENAME_LEN);
     safe_strncpy(msg.operation, "DELETE", sizeof(msg.operation));
     msg.data_size = 0;
     msg.data = NULL;

     int success_count = 0;
     pthread_mutex_lock(&g_replicas_lock);

     for (int i = 0; i < MAX_REPLICA_SERVERS; i++) {
         if (g_replicas[i].active && g_replicas[i].connected) {
             if (send_replication_to_replica(i, &msg) >= 0) {
                 success_count++;
             }
         }
     }

     pthread_mutex_unlock(&g_replicas_lock);

     if (success_count > 0) {
         record_delete_replicated();
     }

     return 0;
 }

 ErrorCode replication_handle_incoming_write(const ReplicationMsg* msg) {
     if (!msg) {
         return ERR_INVALID_PARAMETER;
     }

     log_info("Received replication write from SS %d: %s", 
             msg->source_ss_id, msg->filename);

     if (strcmp(msg->operation, "WRITE") == 0) {

         if (!msg->data || msg->data_size == 0) {
             return ERR_INVALID_PARAMETER;
         }

         if (!persistence_file_exists(msg->filename)) {

             char owner[MAX_USERNAME_LEN] = "replica";
             persistence_create_file(msg->filename, owner);
         }

         return persistence_write_file(msg->filename, msg->data, msg->data_size);

     } else if (strcmp(msg->operation, "CREATE") == 0) {

         char owner[MAX_USERNAME_LEN] = "replica";

         if (msg->data) {
             const char* owner_key = strstr(msg->data, "\"owner\"");
             if (owner_key) {
                 const char* owner_value = strchr(owner_key, ':');
                 if (owner_value) {
                     owner_value++;
                     while (*owner_value && (isspace(*owner_value) || *owner_value == '"')) {
                         owner_value++;
                     }
                     int i = 0;
                     while (*owner_value && *owner_value != '"' && 
                            !isspace(*owner_value) && i < MAX_USERNAME_LEN - 1) {
                         owner[i++] = *owner_value++;
                     }
                     owner[i] = '\0';
                 }
             }
         }

         return persistence_create_file(msg->filename, owner);
     }

     return ERR_INVALID_COMMAND;
 }

 ErrorCode replication_handle_incoming_delete(const ReplicationMsg* msg) {
     if (!msg) {
         return ERR_INVALID_PARAMETER;
     }

     log_info("Received replication delete from SS %d: %s",
             msg->source_ss_id, msg->filename);

     return persistence_delete_file(msg->filename);
 }

 static void* replication_worker_func(void* arg) {
     (void)arg;

     log_info("Replication worker thread started");

     while (g_worker_running && !g_shutdown_requested) {
         pthread_mutex_lock(&g_queue_lock);

         while (g_queue_size == 0 && g_worker_running) {
             struct timespec ts;
             clock_gettime(CLOCK_REALTIME, &ts);
             ts.tv_sec += 1;

             pthread_cond_timedwait(&g_queue_cond, &g_queue_lock, &ts);
         }

         pthread_mutex_unlock(&g_queue_lock);

         if (!g_worker_running) {
             break;
         }

         ReplicationQueueEntry* entry = dequeue_operation();

         if (!entry) {
             continue;
         }

         ReplicationMsg msg;
         memset(&msg, 0, sizeof(ReplicationMsg));

         init_message_header(&msg.header, entry->type, "storage_server");
         msg.source_ss_id = nm_client_get_ss_id();
         safe_strncpy(msg.filename, entry->filename, MAX_FILENAME_LEN);

         if (entry->type == MSG_REPLICATE_WRITE) {
             safe_strncpy(msg.operation, "WRITE", sizeof(msg.operation));
         } else if (entry->type == MSG_REPLICATE_DELETE) {
             safe_strncpy(msg.operation, "DELETE", sizeof(msg.operation));
         }

         msg.data = entry->data;
         msg.data_size = entry->data_size;

         int success_count = 0;
         pthread_mutex_lock(&g_replicas_lock);

         for (int i = 0; i < MAX_REPLICA_SERVERS; i++) {
             if (g_replicas[i].active) {

                 if (!g_replicas[i].connected) {
                     pthread_mutex_unlock(&g_replicas_lock);
                     replication_connect_replica(i);
                     pthread_mutex_lock(&g_replicas_lock);
                 }

                 if (g_replicas[i].connected) {
                     if (send_replication_to_replica(i, &msg) >= 0) {
                         success_count++;
                     }
                 }
             }
         }

         pthread_mutex_unlock(&g_replicas_lock);

         if (entry->type == MSG_REPLICATE_WRITE) {
             record_write_replicated();
         } else if (entry->type == MSG_REPLICATE_DELETE) {
             record_delete_replicated();
         }

         SAFE_FREE(entry->data);
         entry->data_size = 0;
     }

     log_info("Replication worker thread stopped");

     return NULL;
 }

 int replication_start_worker(void) {
     pthread_mutex_lock(&g_queue_lock);

     if (g_worker_running) {
         pthread_mutex_unlock(&g_queue_lock);
         log_warning("Replication worker already running");
         return 0;
     }

     g_worker_running = true;

     if (pthread_create(&g_worker_thread, NULL, replication_worker_func, NULL) != 0) {
         g_worker_running = false;
         pthread_mutex_unlock(&g_queue_lock);
         log_error("Failed to create replication worker thread: %s", strerror(errno));
         return -1;
     }

     pthread_mutex_unlock(&g_queue_lock);

     log_info("Replication worker started");

     return 0;
 }

 void replication_stop_worker(void) {
     pthread_mutex_lock(&g_queue_lock);

     if (!g_worker_running) {
         pthread_mutex_unlock(&g_queue_lock);
         return;
     }

     g_worker_running = false;

     pthread_cond_signal(&g_queue_cond);

     pthread_mutex_unlock(&g_queue_lock);

     pthread_join(g_worker_thread, NULL);

     log_info("Replication worker stopped");
 }

 int replication_sync_file(int replica_id, const char* filename) {
     if (!filename) {
         return -1;
     }

     ReplicaServer* replica = replication_get_replica(replica_id);
     if (!replica) {
         return -1;
     }

     log_info("Syncing file %s to replica %d", filename, replica_id);

     size_t size;
     char* content = persistence_read_file(filename, &size);
     if (!content) {
         log_error("Failed to read file for sync: %s", filename);
         record_sync_failure();
         return -1;
     }

     FileMetadata metadata;
     ErrorCode result = persistence_load_metadata(filename, &metadata);
     if (result != ERR_SUCCESS) {
         free(content);
         record_sync_failure();
         return -1;
     }

     ReplicationMsg msg;
     memset(&msg, 0, sizeof(ReplicationMsg));

     init_message_header(&msg.header, MSG_REPLICATE_WRITE, "storage_server");
     msg.source_ss_id = nm_client_get_ss_id();
     safe_strncpy(msg.filename, filename, MAX_FILENAME_LEN);
     safe_strncpy(msg.operation, "SYNC", sizeof(msg.operation));
     msg.data = content;
     msg.data_size = size;

     int send_result = send_replication_to_replica(replica_id, &msg);

     free(content);

     if (send_result >= 0) {
         pthread_mutex_lock(&replica->lock);
         replica->last_sync = time(NULL);
         pthread_mutex_unlock(&replica->lock);

         log_debug("File synced: %s", filename);
         return 0;
     } else {
         record_sync_failure();
         return -1;
     }
 }

 int replication_sync_all_files(int replica_id) {
     ReplicaServer* replica = replication_get_replica(replica_id);
     if (!replica) {
         return -1;
     }

     log_info("Starting full sync to replica %d", replica_id);

     int file_count;
     char** files = persistence_list_files(&file_count);

     if (!files || file_count == 0) {
         log_info("No files to sync");
         record_sync_success();
         return 0;
     }

     int synced = 0;
     int failed = 0;

     for (int i = 0; i < file_count; i++) {
         if (replication_sync_file(replica_id, files[i]) == 0) {
             synced++;
         } else {
             failed++;
         }
         free(files[i]);
     }

     free(files);

     log_info("Sync complete: %d synced, %d failed", synced, failed);

     if (failed == 0) {
         record_sync_success();
         return 0;
     } else {
         record_sync_failure();
         return -1;
     }
 }

 int replication_request_sync(const char* primary_ip, int primary_port) {
     if (!primary_ip) {
         return -1;
     }

     log_info("Requesting sync from primary SS: %s:%d", primary_ip, primary_port);

     int sock = socket(AF_INET, SOCK_STREAM, 0);
     if (sock < 0) {
         log_error("Failed to create socket: %s", strerror(errno));
         return -1;
     }

     struct sockaddr_in addr;
     memset(&addr, 0, sizeof(addr));
     addr.sin_family = AF_INET;
     addr.sin_port = htons(primary_port);

     if (inet_pton(AF_INET, primary_ip, &addr.sin_addr) <= 0) {
         close(sock);
         log_error("Invalid primary IP: %s", primary_ip);
         return -1;
     }

     if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
         close(sock);
         log_error("Failed to connect to primary: %s", strerror(errno));
         return -1;
     }

     ResponseMsg req;
     memset(&req, 0, sizeof(ResponseMsg));
     init_message_header(&req.header, MSG_SYNC_REQUEST, "storage_server");
     req.status = STATUS_OK;
     safe_strncpy(req.message, "Sync request", sizeof(req.message));

     if (send_message(sock, &req, MSG_SYNC_REQUEST) < 0) {
         close(sock);
         log_error("Failed to send sync request");
         return -1;
     }

     log_info("Sync request sent to primary");

     close(sock);

     return 0;
 }

 int replication_handle_sync_request(int replica_socket) {
     log_info("Handling sync request from replica");

     send_success_response(replica_socket, "Sync started");

     return 0;
 }

 bool replication_check_replica_health(int replica_id) {
     ReplicaServer* replica = replication_get_replica(replica_id);
     if (!replica) {
         return false;
     }

     pthread_mutex_lock(&replica->lock);

     if (!replica->connected || replica->socket_fd < 0) {
         pthread_mutex_unlock(&replica->lock);
         return false;
     }

     ResponseMsg ping;
     memset(&ping, 0, sizeof(ResponseMsg));
     init_message_header(&ping.header, MSG_PING, "storage_server");
     ping.status = STATUS_OK;

     int result = send_message(replica->socket_fd, &ping, MSG_PING);

     pthread_mutex_unlock(&replica->lock);

     if (result < 0) {
         log_warning("Health check failed for replica %d", replica_id);
         return false;
     }

     return true;
 }

 static void* health_monitor_func(void* arg) {
     (void)arg;

     log_info("Replication health monitor started");

     while (g_health_monitor_running && !g_shutdown_requested) {
         sleep(g_health_check_interval);

         if (!g_health_monitor_running) {
             break;
         }

         pthread_mutex_lock(&g_replicas_lock);

         for (int i = 0; i < MAX_REPLICA_SERVERS; i++) {
             if (g_replicas[i].active) {
                 pthread_mutex_unlock(&g_replicas_lock);

                 bool healthy = replication_check_replica_health(i);

                 pthread_mutex_lock(&g_replicas_lock);

                 if (!healthy && g_replicas[i].connected) {
                     log_warning("Replica %d unhealthy, disconnecting", i);
                     pthread_mutex_unlock(&g_replicas_lock);
                     replication_disconnect_replica(i);
                     pthread_mutex_lock(&g_replicas_lock);
                 } else if (healthy && !g_replicas[i].connected) {
                     log_info("Replica %d recovered, connecting", i);
                     pthread_mutex_unlock(&g_replicas_lock);
                     replication_connect_replica(i);
                     pthread_mutex_lock(&g_replicas_lock);
                 }
             }
         }

         pthread_mutex_unlock(&g_replicas_lock);
     }

     log_info("Replication health monitor stopped");

     return NULL;
 }

 int replication_start_health_monitor(int interval_seconds) {
     if (g_health_monitor_running) {
         log_warning("Health monitor already running");
         return 0;
     }

     g_health_check_interval = interval_seconds;
     g_health_monitor_running = true;

     if (pthread_create(&g_health_monitor_thread, NULL, health_monitor_func, NULL) != 0) {
         g_health_monitor_running = false;
         log_error("Failed to create health monitor thread: %s", strerror(errno));
         return -1;
     }

     log_info("Replication health monitor started (interval: %d seconds)", interval_seconds);

     return 0;
 }

 void replication_stop_health_monitor(void) {
     if (!g_health_monitor_running) {
         return;
     }

     g_health_monitor_running = false;

     pthread_join(g_health_monitor_thread, NULL);

     log_info("Replication health monitor stopped");
 }

 void replication_set_config(const ReplicationConfig* config) {
     if (!config) return;

     memcpy(&g_replication_config, config, sizeof(ReplicationConfig));

     log_info("Replication config updated: enabled=%d, async=%d",
             config->enabled, config->async_replication);
 }

 const ReplicationConfig* replication_get_config(void) {
     return &g_replication_config;
 }

 void replication_set_enabled(bool enabled) {
     g_replication_config.enabled = enabled;
     log_info("Replication %s", enabled ? "enabled" : "disabled");
 }

 ReplicationStats* replication_get_stats(void) {
     return &g_replication_stats;
 }

 void replication_reset_stats(void) {
     pthread_mutex_lock(&g_stats_lock);
     memset(&g_replication_stats, 0, sizeof(ReplicationStats));
     pthread_mutex_unlock(&g_stats_lock);
 }

 void replication_print_stats(void) {
     pthread_mutex_lock(&g_stats_lock);

     log_info("=== Replication Statistics ===");
     log_info("Writes Replicated: %lu", g_replication_stats.writes_replicated);
     log_info("Creates Replicated: %lu", g_replication_stats.creates_replicated);
     log_info("Deletes Replicated: %lu", g_replication_stats.deletes_replicated);
     log_info("Replication Failures: %lu", g_replication_stats.replication_failures);
     log_info("Queue Overflows: %lu", g_replication_stats.queue_overflows);
     log_info("Retries Attempted: %lu", g_replication_stats.retries_attempted);
     log_info("Successful Syncs: %lu", g_replication_stats.successful_syncs);
     log_info("Failed Syncs: %lu", g_replication_stats.failed_syncs);

     if (g_replication_stats.last_replication > 0) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&g_replication_stats.last_replication));
         log_info("Last Replication: %s", time_str);
     }

     pthread_mutex_lock(&g_replicas_lock);
     for (int i = 0; i < MAX_REPLICA_SERVERS; i++) {
         if (g_replicas[i].active) {
             log_info("Replica %d (%s:%d): ops=%lu, failures=%lu, connected=%s",
                     i, g_replicas[i].ip_address, g_replicas[i].port,
                     g_replicas[i].operations_replicated,
                     g_replicas[i].replication_failures,
                     g_replicas[i].connected ? "yes" : "no");
         }
     }
     pthread_mutex_unlock(&g_replicas_lock);

     pthread_mutex_unlock(&g_stats_lock);
 }

 int replication_get_replica_stats(int replica_id, unsigned long* ops_replicated,
                                   unsigned long* failures) {
     ReplicaServer* replica = replication_get_replica(replica_id);
     if (!replica) {
         return -1;
     }

     pthread_mutex_lock(&replica->lock);

     if (ops_replicated) {
         *ops_replicated = replica->operations_replicated;
     }

     if (failures) {
         *failures = replica->replication_failures;
     }

     pthread_mutex_unlock(&replica->lock);

     return 0;
 }
