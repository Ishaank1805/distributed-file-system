 #include "ss_nm_client.h"
 #include "ss_chunked_registration.h"
 #include "ss_logging.h"
 #include "ss_file_ops.h"
 #include "ss_server.h"
 #include <netinet/in.h>
 #include <netinet/tcp.h>
 #include <arpa/inet.h>
 #include <sys/socket.h>
 #include <ifaddrs.h>
 #include <net/if.h>

 static int get_local_ip(char* buffer, size_t buflen) {
     struct ifaddrs *ifaddr, *ifa;
     int result = -1;

     if (getifaddrs(&ifaddr) == -1) {
         log_error("getifaddrs failed: %s", strerror(errno));
         return -1;
     }

     for (ifa = ifaddr; ifa != NULL; ifa = ifa->ifa_next) {
         if (ifa->ifa_addr == NULL) {
             continue;
         }

         if (strcmp(ifa->ifa_name, "lo") == 0) {
             continue;
         }

         if (ifa->ifa_addr->sa_family == AF_INET) {
             struct sockaddr_in *addr = (struct sockaddr_in *)ifa->ifa_addr;

             uint32_t ip = ntohl(addr->sin_addr.s_addr);
             if ((ip & 0xFFFF0000) == 0xA9FE0000) {
                 continue;
             }

             if (inet_ntop(AF_INET, &addr->sin_addr, buffer, buflen) != NULL) {
                 log_info("Detected local IP: %s (interface: %s)", buffer, ifa->ifa_name);
                 result = 0;
                 break;
             }
         }
     }

     freeifaddrs(ifaddr);

     if (result != 0) {
         log_warning("Could not detect local IP, falling back to 127.0.0.1");
         safe_strncpy(buffer, "127.0.0.1", buflen);
         result = 0;
     }

     return result;
 }

 static struct {
     int nm_socket;
     NMClientConfig config;
     bool connected;
     bool registered;
     pthread_t heartbeat_thread;
     pthread_t command_listener_thread;
     bool heartbeat_running;
     bool command_listener_running;
     pthread_mutex_t nm_lock;
 } g_nm_client = {
     .nm_socket = -1,
     .connected = false,
     .registered = false,
     .heartbeat_running = false,
     .command_listener_running = false,
     .nm_lock = PTHREAD_MUTEX_INITIALIZER
 };

 static NMClientStats g_nm_stats = {0};
 static pthread_mutex_t g_stats_lock = PTHREAD_MUTEX_INITIALIZER;

 int nm_client_init(const char* nm_ip, int nm_port, int client_port) {
     if (!nm_ip) {
         log_error("Invalid NM IP address");
         return -1;
     }

     pthread_mutex_lock(&g_nm_client.nm_lock);

     safe_strncpy(g_nm_client.config.nm_ip, nm_ip, sizeof(g_nm_client.config.nm_ip));
     g_nm_client.config.nm_port = nm_port;
     g_nm_client.config.client_port = client_port;
     g_nm_client.config.ss_id = 0;
     g_nm_client.config.heartbeat_interval = 10;
     g_nm_client.config.auto_reconnect = true;
     g_nm_client.config.reconnect_max_attempts = 5;
     g_nm_client.config.reconnect_delay_seconds = 5;

     if (get_local_ip(g_nm_client.config.my_ip, sizeof(g_nm_client.config.my_ip)) != 0) {
         safe_strncpy(g_nm_client.config.my_ip, "127.0.0.1", sizeof(g_nm_client.config.my_ip));
         log_warning("Failed to detect local IP, using 127.0.0.1");
     }

     pthread_mutex_unlock(&g_nm_client.nm_lock);

     log_info("NM client initialized: NM=%s:%d, My IP=%s, Client Port=%d", 
              nm_ip, nm_port, g_nm_client.config.my_ip, client_port);

     return 0;
 }

 void nm_client_shutdown(void) {
     pthread_mutex_lock(&g_nm_client.nm_lock);

     if (g_nm_client.heartbeat_running) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         nm_client_stop_heartbeat();
         pthread_mutex_lock(&g_nm_client.nm_lock);
     }

     if (g_nm_client.command_listener_running) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         nm_client_stop_command_listener();
         pthread_mutex_lock(&g_nm_client.nm_lock);
     }

     if (g_nm_client.connected) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         nm_client_disconnect();
         pthread_mutex_lock(&g_nm_client.nm_lock);
     }

     pthread_mutex_unlock(&g_nm_client.nm_lock);

     nm_client_print_stats();

     log_info("NM client shutdown complete");
 }

 bool nm_client_is_connected(void) {
     return g_nm_client.connected;
 }

 int nm_client_connect(void) {
     pthread_mutex_lock(&g_nm_client.nm_lock);

     if (g_nm_client.connected) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_warning("Already connected to NM");
         return 0;
     }

     int sock = socket(AF_INET, SOCK_STREAM, 0);
     if (sock < 0) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_error("Failed to create NM socket: %s", strerror(errno));
         return -1;
     }

     int keepalive = 1;
     int keepidle = 60;
     int keepintvl = 10;
     int keepcnt = 6;

     setsockopt(sock, SOL_SOCKET, SO_KEEPALIVE, &keepalive, sizeof(keepalive));

     #ifdef TCP_KEEPIDLE
     setsockopt(sock, IPPROTO_TCP, TCP_KEEPIDLE, &keepidle, sizeof(keepidle));
     #endif

     #ifdef TCP_KEEPINTVL
     setsockopt(sock, IPPROTO_TCP, TCP_KEEPINTVL, &keepintvl, sizeof(keepintvl));
     #endif

     #ifdef TCP_KEEPCNT
     setsockopt(sock, IPPROTO_TCP, TCP_KEEPCNT, &keepcnt, sizeof(keepcnt));
     #endif

     int nodelay = 1;
     setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

     log_info("✓ TCP Keepalive configured (idle=%ds, interval=%ds, count=%d)", 
             keepidle, keepintvl, keepcnt);

     int opt = 1;
     setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

     struct sockaddr_in nm_addr;
     memset(&nm_addr, 0, sizeof(nm_addr));
     nm_addr.sin_family = AF_INET;
     nm_addr.sin_port = htons(g_nm_client.config.nm_port);

     if (inet_pton(AF_INET, g_nm_client.config.nm_ip, &nm_addr.sin_addr) <= 0) {
         close(sock);
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_error("Invalid NM IP address: %s", g_nm_client.config.nm_ip);
         return -1;
     }

     if (connect(sock, (struct sockaddr*)&nm_addr, sizeof(nm_addr)) < 0) {
         close(sock);
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_error("Failed to connect to NM %s:%d: %s",
                  g_nm_client.config.nm_ip, g_nm_client.config.nm_port,
                  strerror(errno));
         return -1;
     }

     g_nm_client.nm_socket = sock;
     g_nm_client.connected = true;

     const char* handshake = "HELLO SS\n";
     ssize_t sent = send(sock, handshake, strlen(handshake), 0);
     if (sent < 0) {
         close(sock);
         g_nm_client.nm_socket = -1;
         g_nm_client.connected = false;
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_error("Failed to send handshake to NM");
         return -1;
     }

     pthread_mutex_lock(&g_stats_lock);
     g_nm_stats.connected_at = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);

     pthread_mutex_unlock(&g_nm_client.nm_lock);

     log_info("Connected to Name Server: %s:%d",
             g_nm_client.config.nm_ip, g_nm_client.config.nm_port);

     return 0;
 }

 void nm_client_disconnect(void) {
     pthread_mutex_lock(&g_nm_client.nm_lock);

     if (!g_nm_client.connected) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         return;
     }

     if (g_nm_client.nm_socket >= 0) {
         close(g_nm_client.nm_socket);
         g_nm_client.nm_socket = -1;
     }

     g_nm_client.connected = false;
     g_nm_client.registered = false;

     pthread_mutex_unlock(&g_nm_client.nm_lock);

     log_info("Disconnected from Name Server");
 }

 int nm_client_register(void) {
    log_info("╔════════════════════════════════════════════════════════════╗");
    log_info("║         STARTING CHUNKED REGISTRATION WITH NM             ║");
    log_info("╚════════════════════════════════════════════════════════════╝");

    pthread_mutex_lock(&g_nm_client.nm_lock);

    if (!g_nm_client.connected) {
        pthread_mutex_unlock(&g_nm_client.nm_lock);
        log_error("Not connected to Name Server");
        return -1;
    }

    if (g_nm_client.registered) {
        pthread_mutex_unlock(&g_nm_client.nm_lock);
        log_warning("Already registered with Name Server");
        return 0;
    }

    log_info("Using chunked registration protocol for robust file list transmission");
    log_info("Registering with IP: %s, Client Port: %d", 
             g_nm_client.config.my_ip, g_nm_client.config.client_port);

    int assigned_id = nm_client_register_chunked(
        g_nm_client.nm_socket,
        g_nm_client.config.ss_id,
        g_nm_client.config.my_ip,
        g_nm_client.config.client_port,
        g_nm_client.config.nm_port
    );

    if (assigned_id < 0) {
        pthread_mutex_unlock(&g_nm_client.nm_lock);
        log_error("Chunked registration failed");
        return -1;
    }

    g_nm_client.config.ss_id = assigned_id;
    g_nm_client.registered = true;

    pthread_mutex_unlock(&g_nm_client.nm_lock);

    log_info("╔════════════════════════════════════════════════════════════╗");
    log_info("║     CHUNKED REGISTRATION COMPLETED SUCCESSFULLY           ║");
    log_info("║     Assigned SS ID: %-3d                                   ║", assigned_id);
    log_info("╚════════════════════════════════════════════════════════════╝");

    return 0;
 }

 int nm_client_reregister(void) {
     pthread_mutex_lock(&g_nm_client.nm_lock);
     g_nm_client.registered = false;
     pthread_mutex_unlock(&g_nm_client.nm_lock);

     return nm_client_register();
 }

 int nm_client_get_ss_id(void) {
     return g_nm_client.config.ss_id;
 }

static void* heartbeat_worker(void* arg) {
    int interval_seconds = *(int*)arg;
    free(arg);

    log_info("Heartbeat worker thread started (interval: %d seconds)", interval_seconds);

    int consecutive_failures = 0;

    while (g_nm_client.heartbeat_running) {

        if (nm_client_send_heartbeat() < 0) {
            consecutive_failures++;
            log_error("Failed to send heartbeat to NM (consecutive failures: %d)", consecutive_failures);

            if (consecutive_failures >= 3) {
                log_warning("Multiple heartbeat failures detected, attempting reconnection...");
                if (nm_client_reconnect(2) == 0) {
                    consecutive_failures = 0;
                } else {

                    sleep(5);
                }
            }
        } else {
            consecutive_failures = 0;
        }

        for (int i = 0; i < interval_seconds && g_nm_client.heartbeat_running; i++) {
            sleep(1);
        }
    }

    log_info("Heartbeat worker thread stopped");
    return NULL;
}

 int nm_client_start_heartbeat(int interval_seconds) {
     pthread_mutex_lock(&g_nm_client.nm_lock);

     if (g_nm_client.heartbeat_running) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_warning("Heartbeat already running");
         return 0;
     }

     if (!g_nm_client.connected) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_error("Not connected to Name Server");
         return -1;
     }

     g_nm_client.heartbeat_running = true;
     g_nm_client.config.heartbeat_interval = interval_seconds;

     int* interval_arg = malloc(sizeof(int));
     if (!interval_arg) {
         g_nm_client.heartbeat_running = false;
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_error("Failed to allocate memory for heartbeat thread");
         return -1;
     }
     *interval_arg = interval_seconds;

     if (pthread_create(&g_nm_client.heartbeat_thread, NULL, 
                        heartbeat_worker, interval_arg) != 0) {
         log_error("Failed to create heartbeat thread");
         g_nm_client.heartbeat_running = false;
         free(interval_arg);
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         return -1;
     }

     pthread_mutex_unlock(&g_nm_client.nm_lock);

     log_info("Heartbeat started");

     return 0;
 }

 void nm_client_stop_heartbeat(void) {
     pthread_mutex_lock(&g_nm_client.nm_lock);

     if (!g_nm_client.heartbeat_running) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         return;
     }

     g_nm_client.heartbeat_running = false;
     pthread_t thread = g_nm_client.heartbeat_thread;

     pthread_mutex_unlock(&g_nm_client.nm_lock);

     pthread_join(thread, NULL);

     log_info("Heartbeat stopped");
 }

 int nm_client_send_heartbeat(void) {
    pthread_mutex_lock(&g_nm_client.nm_lock);

    if (!g_nm_client.connected) {
        pthread_mutex_unlock(&g_nm_client.nm_lock);
        return -1;
    }

    HeartbeatMsg heartbeat;
    memset(&heartbeat, 0, sizeof(HeartbeatMsg));

    init_message_header(&heartbeat.header, MSG_SS_HEARTBEAT, "storage_server");
    heartbeat.ss_id = g_nm_client.config.ss_id;
    heartbeat.active_connections = server_get_active_connections();
    heartbeat.total_operations = 0;
    heartbeat.cpu_usage = 0.0f;
    heartbeat.disk_usage = 0.0f;

    int result = send_message(g_nm_client.nm_socket, &heartbeat, MSG_SS_HEARTBEAT);

    if (result < 0) {
        pthread_mutex_unlock(&g_nm_client.nm_lock);
        log_error("Failed to send heartbeat to NM");
        return -1;
    }

    struct timeval old_tv, new_tv;
    socklen_t optlen = sizeof(old_tv);

    getsockopt(g_nm_client.nm_socket, SOL_SOCKET, SO_RCVTIMEO, &old_tv, &optlen);

    new_tv.tv_sec = 5;
    new_tv.tv_usec = 0;
    setsockopt(g_nm_client.nm_socket, SOL_SOCKET, SO_RCVTIMEO, &new_tv, sizeof(new_tv));

    void* ack_msg = NULL;
    MessageType ack_type = receive_message(g_nm_client.nm_socket, &ack_msg);

    setsockopt(g_nm_client.nm_socket, SOL_SOCKET, SO_RCVTIMEO, &old_tv, sizeof(old_tv));

    pthread_mutex_unlock(&g_nm_client.nm_lock);

    if (ack_type == MSG_UNKNOWN || ack_type < 0) {
        log_error("No heartbeat ACK received from NM");
        if (ack_msg) free(ack_msg);
        return -1;
    }

    if (ack_msg) free(ack_msg);

    log_debug("✓ Heartbeat ACK received from NM (SS ID: %d)", heartbeat.ss_id);

    return 0;
 }

 int nm_client_notify_file_created(const char* filename, const char* owner) {
     if (!filename || !owner) return -1;

     pthread_mutex_lock(&g_nm_client.nm_lock);

     if (!g_nm_client.connected) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_warning("Cannot notify file creation: not connected to NM");
         return -1;
     }

     FileOperationMsg msg;
     memset(&msg, 0, sizeof(msg));
     init_message_header(&msg.header, MSG_SS_FILE_CREATED, "storage_server");
     safe_strncpy(msg.filename, filename, MAX_FILENAME_LEN);
     safe_strncpy(msg.operation, "CREATE", sizeof(msg.operation));

     snprintf(msg.parameters, sizeof(msg.parameters), "{\"owner\":\"%s\"}", owner);

     int result = send_message(g_nm_client.nm_socket, &msg, MSG_SS_FILE_CREATED);

     pthread_mutex_unlock(&g_nm_client.nm_lock);

     if (result < 0) {
         log_error("Failed to notify NM of file creation: %s", filename);
         return -1;
     }

     log_info("Notified NM of file creation: %s (owner=%s)", filename, owner);
     return 0;
 }

 int nm_client_notify_file_deleted(const char* filename) {
     if (!filename) return -1;

     pthread_mutex_lock(&g_nm_client.nm_lock);

     if (!g_nm_client.connected) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_warning("Cannot notify file deletion: not connected to NM");
         return -1;
     }

     FileOperationMsg msg;
     memset(&msg, 0, sizeof(msg));
     init_message_header(&msg.header, MSG_SS_FILE_DELETED, "storage_server");
     safe_strncpy(msg.filename, filename, MAX_FILENAME_LEN);
     safe_strncpy(msg.operation, "DELETE", sizeof(msg.operation));

     int result = send_message(g_nm_client.nm_socket, &msg, MSG_SS_FILE_DELETED);

     pthread_mutex_unlock(&g_nm_client.nm_lock);

     if (result < 0) {
         log_error("Failed to notify NM of file deletion: %s", filename);
         return -1;
     }

     log_info("Notified NM of file deletion: %s", filename);
     return 0;
 }

 int nm_client_notify_file_updated(const char* filename, int word_count, int char_count) {
     if (!filename) return -1;

     pthread_mutex_lock(&g_nm_client.nm_lock);

     if (!g_nm_client.connected) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_warning("Cannot notify file update: not connected to NM");
         return -1;
     }

     FileOperationMsg msg;
     memset(&msg, 0, sizeof(msg));
     init_message_header(&msg.header, MSG_SS_FILE_UPDATED, "storage_server");
     safe_strncpy(msg.filename, filename, MAX_FILENAME_LEN);
     safe_strncpy(msg.operation, "UPDATE", sizeof(msg.operation));

     snprintf(msg.parameters, sizeof(msg.parameters), 
              "{\"word_count\":%d,\"char_count\":%d}", word_count, char_count);

     int result = send_message(g_nm_client.nm_socket, &msg, MSG_SS_FILE_UPDATED);

     pthread_mutex_unlock(&g_nm_client.nm_lock);

     if (result < 0) {
         log_error("Failed to notify NM of file update: %s", filename);
         return -1;
     }

     log_info("Notified NM of file update: %s (words=%d chars=%d)", 
              filename, word_count, char_count);
     return 0;
 }

int nm_client_handle_command(MessageType type, void* message) {
    if (!message) {
        log_error("NULL message in nm_client_handle_command");
        return -1;
    }

    switch (type) {
        case MSG_NM_UPDATE_ACL: {
            NMACLUpdateMsg* acl_msg = (NMACLUpdateMsg*)message;
            log_info("Received ACL update from NM: file=%s, user=%s, access=%d, add=%d",
                     acl_msg->filename, acl_msg->username, acl_msg->access, acl_msg->is_add);

            ErrorCode result = file_ops_handle_acl_update(acl_msg);
            if (result != ERR_SUCCESS) {
                log_error("Failed to handle ACL update: %s", error_get_message(result));
                return -1;
            }

            log_info("ACL update processed successfully");
            return 0;
        }

        case MSG_NM_CREATE_FILE: {
            FileOperationMsg* file_msg = (FileOperationMsg*)message;
            log_info("Received CREATE request from NM: %s", file_msg->filename);

            ErrorCode result = file_ops_create_from_nm(file_msg);
            if (result != ERR_SUCCESS) {
                log_error("Failed to create file from NM: %s", error_get_message(result));
                return -1;
            }

            log_info("File created from NM request: %s", file_msg->filename);
            return 0;
        }

        case MSG_NM_DELETE_FILE: {
            FileOperationMsg* file_msg = (FileOperationMsg*)message;
            log_info("Received DELETE request from NM: %s", file_msg->filename);

            log_warning("DELETE from NM not yet implemented");
            return 0;
        }

        case MSG_NM_SHUTDOWN: {
            log_info("Received SHUTDOWN request from NM");

            log_warning("SHUTDOWN from NM not yet implemented");
            return 0;
        }

        default:
            log_warning("Unhandled NM command type: %d", type);
            return -1;
    }
} int nm_client_start_command_listener(void) {
     return 0;
 }

 void nm_client_stop_command_listener(void) {

 }

 int nm_client_reconnect(int max_attempts) {
    log_info("Attempting to reconnect to Name Server (max attempts: %d)...", max_attempts);

    for (int attempt = 1; attempt <= max_attempts; attempt++) {
        log_info("Reconnection attempt %d/%d", attempt, max_attempts);

        pthread_mutex_lock(&g_nm_client.nm_lock);
        if (g_nm_client.nm_socket >= 0) {
            close(g_nm_client.nm_socket);
            g_nm_client.nm_socket = -1;
        }
        g_nm_client.connected = false;
        pthread_mutex_unlock(&g_nm_client.nm_lock);

        if (nm_client_connect() < 0) {
            log_error("Reconnection attempt %d failed", attempt);
            if (attempt < max_attempts) {
                sleep(2);
            }
            continue;
        }

        if (nm_client_register() < 0) {
            log_error("Failed to re-register with Name Server after reconnection");
            if (attempt < max_attempts) {
                sleep(2);
            }
            continue;
        }

        log_info("Successfully reconnected and re-registered with Name Server");
        return 0;
    }

    log_error("Failed to reconnect to Name Server after %d attempts", max_attempts);
    return -1;
}

 bool nm_client_check_connection(void) {
     return g_nm_client.connected;
 }

 void nm_client_set_config(const NMClientConfig* config) {
     if (!config) return;

     pthread_mutex_lock(&g_nm_client.nm_lock);
     memcpy(&g_nm_client.config, config, sizeof(NMClientConfig));
     pthread_mutex_unlock(&g_nm_client.nm_lock);
 }

const NMClientConfig* nm_client_get_config(void) {
    return &g_nm_client.config;
}

void nm_client_set_my_ip(const char* ip_address) {
    if (!ip_address) {
        log_error("Invalid IP address");
        return;
    }

    pthread_mutex_lock(&g_nm_client.nm_lock);
    safe_strncpy(g_nm_client.config.my_ip, ip_address, sizeof(g_nm_client.config.my_ip));
    pthread_mutex_unlock(&g_nm_client.nm_lock);

    log_info("Storage Server IP set to: %s", ip_address);
}

NMClientStats* nm_client_get_stats(void) {
    return &g_nm_stats;
} void nm_client_reset_stats(void) {
     pthread_mutex_lock(&g_stats_lock);
     memset(&g_nm_stats, 0, sizeof(NMClientStats));
     pthread_mutex_unlock(&g_stats_lock);
 }

 void nm_client_print_stats(void) {
     pthread_mutex_lock(&g_stats_lock);

     log_info("=== NM Client Statistics ===");
     log_info("Heartbeats Sent: %lu", g_nm_stats.heartbeats_sent);
     log_info("Heartbeats Failed: %lu", g_nm_stats.heartbeats_failed);
     log_info("Notifications Sent: %lu", g_nm_stats.notifications_sent);
     log_info("Commands Received: %lu", g_nm_stats.commands_received);
     log_info("Reconnection Attempts: %lu", g_nm_stats.reconnection_attempts);
     log_info("Successful Reconnections: %lu", g_nm_stats.successful_reconnections);

     if (g_nm_stats.connected_at > 0) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&g_nm_stats.connected_at));
         log_info("Connected At: %s", time_str);
     }

     if (g_nm_stats.last_heartbeat > 0) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&g_nm_stats.last_heartbeat));
         log_info("Last Heartbeat: %s", time_str);
     }

     pthread_mutex_unlock(&g_stats_lock);
 }

 bool nm_client_verify_write_permission(const char* filename, const char* username) {
     if (!filename || !username) {
         return false;
     }

     pthread_mutex_lock(&g_nm_client.nm_lock);

     if (!g_nm_client.connected) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_warning("Cannot verify permission: not connected to Name Server");
         return false;
     }

     char query[1024];
     int len = snprintf(query, sizeof(query), "VERIFY_WRITE_PERMISSION %s %s\n", 
                       filename, username);

     ssize_t sent = send(g_nm_client.nm_socket, query, len, 0);
     if (sent < 0) {
         pthread_mutex_unlock(&g_nm_client.nm_lock);
         log_error("Failed to send permission verification query");
         return false;
     }

     struct timeval tv;
     tv.tv_sec = 5;
     tv.tv_usec = 0;
     setsockopt(g_nm_client.nm_socket, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

     char response[256];
     ssize_t received = recv(g_nm_client.nm_socket, response, sizeof(response) - 1, 0);

     pthread_mutex_unlock(&g_nm_client.nm_lock);

     if (received <= 0) {
         log_error("Failed to receive permission verification response");
         return false;
     }

     response[received] = '\0';

     if (strncmp(response, "OK", 2) == 0) {
         log_debug("Permission verified: %s has write access to %s", username, filename);
         return true;
     }

     log_warning("Permission denied: %s does not have write access to %s", username, filename);
     return false;
 }
