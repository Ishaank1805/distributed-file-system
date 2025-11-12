 #ifndef SS_NM_CLIENT_H
 #define SS_NM_CLIENT_H

 #include "ss_common.h"
 #include "ss_errors.h"
 #include "ss_protocol.h"

 int nm_client_init(const char* nm_ip, int nm_port, int client_port);

 void nm_client_shutdown(void);

 bool nm_client_is_connected(void);

 int nm_client_register(void);

 int nm_client_reregister(void);

 int nm_client_get_ss_id(void);

 int nm_client_start_heartbeat(int interval_seconds);

 void nm_client_stop_heartbeat(void);

 int nm_client_send_heartbeat(void);

 int nm_client_notify_file_created(const char* filename, const char* owner);

 int nm_client_notify_file_deleted(const char* filename);

 int nm_client_notify_file_updated(const char* filename, int word_count, int char_count);

 bool nm_client_verify_write_permission(const char* filename, const char* username);

 int nm_client_start_command_listener(void);

 void nm_client_stop_command_listener(void);

 int nm_client_handle_command(MessageType type, void* message);

 int nm_client_connect(void);

 void nm_client_disconnect(void);

 int nm_client_reconnect(int max_attempts);

 bool nm_client_check_connection(void);

typedef struct {
    char nm_ip[16];
    int nm_port;
    int client_port;
    char my_ip[16];
    int ss_id;
    int heartbeat_interval;
    bool auto_reconnect;
    int reconnect_max_attempts;
    int reconnect_delay_seconds;
} NMClientConfig;

 void nm_client_set_config(const NMClientConfig* config);

 const NMClientConfig* nm_client_get_config(void);

 void nm_client_set_my_ip(const char* ip_address);

 typedef struct {
     unsigned long heartbeats_sent;
     unsigned long heartbeats_failed;
     unsigned long notifications_sent;
     unsigned long commands_received;
     unsigned long reconnection_attempts;
     unsigned long successful_reconnections;
     time_t last_heartbeat;
     time_t last_command;
     time_t connected_at;
 } NMClientStats;

 NMClientStats* nm_client_get_stats(void);

 void nm_client_reset_stats(void);

 void nm_client_print_stats(void);

 #endif
