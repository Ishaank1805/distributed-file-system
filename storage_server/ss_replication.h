 #ifndef SS_REPLICATION_H
 #define SS_REPLICATION_H

 #include "ss_common.h"
 #include "ss_errors.h"
 #include "ss_protocol.h"

 int replication_init(void);

 void replication_shutdown(void);

 bool replication_is_enabled(void);

 typedef struct {
     int replica_id;
     char ip_address[16];
     int port;
     bool active;
     bool connected;
     int socket_fd;
     time_t last_sync;
     unsigned long operations_replicated;
     unsigned long replication_failures;
     pthread_mutex_t lock;
 } ReplicaServer;

 int replication_add_replica(const char* ip, int port);

 int replication_remove_replica(int replica_id);

 ReplicaServer* replication_get_replica(int replica_id);

 int replication_connect_replica(int replica_id);

 void replication_disconnect_replica(int replica_id);

 int replication_list_replicas(ReplicaServer*** replicas, int* count);

 int replication_replicate_write(const char* filename, const char* content, size_t size);

 int replication_replicate_create(const char* filename, const char* owner);

 int replication_replicate_delete(const char* filename);

 ErrorCode replication_handle_incoming_write(const ReplicationMsg* msg);

 ErrorCode replication_handle_incoming_delete(const ReplicationMsg* msg);

 int replication_sync_all_files(int replica_id);

 int replication_sync_file(int replica_id, const char* filename);

 int replication_request_sync(const char* primary_ip, int primary_port);

 int replication_handle_sync_request(int replica_socket);

 typedef struct {
     MessageType type;
     char filename[MAX_FILENAME_LEN];
     char* data;
     size_t data_size;
     time_t queued_at;
     int retry_count;
 } ReplicationQueueEntry;

 int replication_queue_operation(MessageType type, const char* filename,
                                 const char* data, size_t size);

 void replication_process_queue(void);

 int replication_start_worker(void);

 void replication_stop_worker(void);

 void replication_clear_queue(void);

 int replication_get_queue_size(void);

 typedef struct {
     bool enabled;
     int max_replicas;
     int replication_timeout_ms;
     int max_queue_size;
     int retry_attempts;
     int retry_delay_ms;
     bool async_replication;
 } ReplicationConfig;

 void replication_set_config(const ReplicationConfig* config);

 const ReplicationConfig* replication_get_config(void);

 void replication_set_enabled(bool enabled);

 typedef struct {
     unsigned long writes_replicated;
     unsigned long creates_replicated;
     unsigned long deletes_replicated;
     unsigned long replication_failures;
     unsigned long queue_overflows;
     unsigned long retries_attempted;
     unsigned long successful_syncs;
     unsigned long failed_syncs;
     time_t last_replication;
 } ReplicationStats;

 ReplicationStats* replication_get_stats(void);

 void replication_reset_stats(void);

 void replication_print_stats(void);

 int replication_get_replica_stats(int replica_id, unsigned long* ops_replicated,
                                   unsigned long* failures);

 bool replication_check_replica_health(int replica_id);

 int replication_start_health_monitor(int interval_seconds);

 void replication_stop_health_monitor(void);

 #endif
