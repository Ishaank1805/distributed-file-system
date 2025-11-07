 #ifndef SS_SERVER_H
 #define SS_SERVER_H

 #include "ss_common.h"
 #include "ss_errors.h"
 #include "ss_protocol.h"

 int server_init(int port);

 int server_start(void);

 void server_stop(void);

 void server_shutdown(void);

 bool server_is_running(void);

 int server_accept_client(int timeout_ms);

 void* server_handle_client(void* arg);

 void server_disconnect_client(int client_fd);

 int server_get_active_connections(void);

 ClientConnection* server_get_client_connection(int client_fd);

 int server_route_request(int client_fd, MessageType type, void* message);

 int server_process_request(ClientConnection* client_conn);

 void server_set_port(int port);

 int server_get_port(void);

 void server_set_max_connections(int max);

 int server_get_max_connections(void);

 void server_set_connection_logging(bool enabled);

 void server_set_connection_timeout(int timeout_seconds);

 typedef struct {
     unsigned long total_connections;
     unsigned long active_connections;
     unsigned long requests_processed;
     unsigned long requests_failed;
     unsigned long bytes_sent;
     unsigned long bytes_received;
     time_t server_start_time;
     time_t last_connection;
 } NetworkStats;

 NetworkStats* server_get_stats(void);

 void server_reset_stats(void);

 void server_print_stats(void);

 int server_get_client_info(int client_fd, char* ip, size_t ip_size, int* port);

 void server_broadcast(const void* message, MessageType type);

 int server_send_to_client(int client_fd, const void* message, MessageType type);

 void server_kick_client(int client_fd, const char* reason);

 #endif
