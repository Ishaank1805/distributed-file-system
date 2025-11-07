 #include "ss_common.h"
 #include "ss_logging.h"
 #include "ss_errors.h"
 #include "ss_protocol.h"
 #include "ss_persistence.h"
 #include "ss_file_ops.h"
 #include "ss_write.h"
 #include "ss_undo.h"
 #include "ss_stream.h"
 #include "ss_checkpoints.h"
 #include "ss_replication.h"
 #include "ss_server.h"
 #include "ss_nm_client.h"
 #include <signal.h>
 #include <getopt.h>

 ServerState g_server_state;
 volatile sig_atomic_t g_shutdown_requested = 0;

 void signal_handler(int signum) {
     if (signum == SIGINT || signum == SIGTERM) {

         printf("\n");
         fflush(stdout);
         fflush(stderr);
         log_info("Shutdown signal received (signal %d)", signum);
         g_shutdown_requested = 1;
         server_stop();
     } else if (signum == SIGUSR1) {

         log_info("Statistics signal received");
         server_print_stats();
         file_ops_print_stats();
         write_ops_print_stats();
         undo_ops_print_stats();
         stream_ops_print_stats();
         checkpoint_ops_print_stats();
         if (replication_is_enabled()) {
             replication_print_stats();
         }
         nm_client_print_stats();
     } else if (signum == SIGUSR2) {

         log_info("Active sessions signal received");
         write_ops_print_active_sessions();
     }
 }

 void setup_signal_handlers(void) {
     struct sigaction sa;
     memset(&sa, 0, sizeof(sa));
     sa.sa_handler = signal_handler;
     sigemptyset(&sa.sa_mask);
     sa.sa_flags = 0;

     sigaction(SIGINT, &sa, NULL);
     sigaction(SIGTERM, &sa, NULL);
     sigaction(SIGUSR1, &sa, NULL);
     sigaction(SIGUSR2, &sa, NULL);

     signal(SIGPIPE, SIG_IGN);

     log_debug("Signal handlers configured");
 }

 int initialize_storage_server(const char* storage_root) {
     log_info("╔════════════════════════════════════════════════════════════╗");
     log_info("║        Initializing Storage Server v%-21s║", SS_VERSION);
     log_info("╚════════════════════════════════════════════════════════════╝");

     error_init();
     log_info("✓ Error handling initialized");

     if (persistence_init(storage_root) != 0) {
         log_critical("Failed to initialize persistence layer");
         return -1;
     }
     log_info("✓ Persistence layer initialized: %s", storage_root);

     if (file_ops_init() != 0) {
         log_critical("Failed to initialize file operations");
         return -1;
     }
     log_info("✓ File operations initialized");

     if (write_ops_init() != 0) {
         log_critical("Failed to initialize write operations");
         return -1;
     }
     log_info("✓ Write operations initialized");

     if (undo_ops_init() != 0) {
         log_critical("Failed to initialize undo operations");
         return -1;
     }
     log_info("✓ Undo operations initialized");

     if (stream_ops_init() != 0) {
         log_critical("Failed to initialize stream operations");
         return -1;
     }
     log_info("✓ Stream operations initialized");

     if (checkpoint_ops_init() != 0) {
         log_critical("Failed to initialize checkpoint operations");
         return -1;
     }
     log_info("✓ Checkpoint operations initialized");

     if (replication_init() != 0) {
         log_warning("Failed to initialize replication (continuing without it)");
     } else {
         log_info("✓ Replication initialized");
     }

     memset(&g_server_state, 0, sizeof(ServerState));
     pthread_rwlock_init(&g_server_state.global_state_lock, NULL);
     pthread_mutex_init(&g_server_state.stats.stats_lock, NULL);
     g_server_state.stats.start_time = time(NULL);

     log_info("✓ Global server state initialized");

     log_info("╔════════════════════════════════════════════════════════════╗");
     log_info("║         Storage Server Initialization Complete            ║");
     log_info("╚════════════════════════════════════════════════════════════╝");

     return 0;
 }

 void shutdown_storage_server(void) {
     log_info("╔════════════════════════════════════════════════════════════╗");
     log_info("║          Shutting Down Storage Server                     ║");
     log_info("╚════════════════════════════════════════════════════════════╝");

     log_info("Stopping Name Server client...");
     nm_client_shutdown();
     log_info("✓ Name Server client stopped");

     log_info("Stopping client server...");
     server_shutdown();
     log_info("✓ Client server stopped");

     log_info("Shutting down replication...");
     replication_shutdown();
     log_info("✓ Replication shutdown");

     log_info("Shutting down checkpoints...");
     checkpoint_ops_shutdown();
     log_info("✓ Checkpoint operations shutdown");

     log_info("Shutting down streaming...");
     stream_ops_shutdown();
     log_info("✓ Stream operations shutdown");

     log_info("Shutting down undo...");
     undo_ops_shutdown();
     log_info("✓ Undo operations shutdown");

     log_info("Shutting down write operations...");
     write_ops_shutdown();
     log_info("✓ Write operations shutdown");

     log_info("Shutting down file operations...");
     file_ops_shutdown();
     log_info("✓ File operations shutdown");

     log_info("Shutting down persistence...");
     persistence_shutdown();
     log_info("✓ Persistence layer shutdown");

     log_info("╔════════════════════════════════════════════════════════════╗");
     log_info("║         Storage Server Shutdown Complete                  ║");
     log_info("╚════════════════════════════════════════════════════════════╝");

     logging_shutdown();
 }

 void print_usage(const char* program_name) {
     printf("Usage: %s [OPTIONS]\n", program_name);
     printf("\n");
     printf("Docs++ Storage Server - Distributed File System Storage Node\n");
     printf("\n");
     printf("Required Options:\n");
     printf("  -n, --nm-ip IP           Name Server IP address\n");
     printf("  -m, --nm-port PORT       Name Server port\n");
     printf("\n");
     printf("Optional Options:\n");
     printf("  -p, --port PORT          Port for client connections (default: 8080)\n");
     printf("  -i, --my-ip IP           This server's IP address (auto-detected if not specified)\n");
     printf("  -s, --storage PATH       Storage root directory (default: ./ss_storage)\n");
     printf("  -l, --log PATH           Log file path (default: ./ss_logs/storage_server.log)\n");
     printf("  -v, --verbose            Enable verbose logging (DEBUG level)\n");
     printf("  -r, --replica IP:PORT    Add replica server (can be used multiple times)\n");
     printf("  --no-replication         Disable replication\n");
     printf("  -h, --help               Show this help message\n");
     printf("\n");
     printf("Example:\n");
     printf("  %s -n 192.168.1.100 -m 9090 -p 8080 -i 192.168.1.50 -s /data/storage\n", program_name);
     printf("  %s -n localhost -m 9090 -r 192.168.1.101:8081 -v\n", program_name);
     printf("\n");
     printf("Signals:\n");
     printf("  SIGINT/SIGTERM  - Graceful shutdown\n");
     printf("  SIGUSR1         - Print statistics\n");
     printf("  SIGUSR2         - Print active write sessions\n");
     printf("\n");
 }

 void print_banner(void) {
     printf("\n");
     printf("╔════════════════════════════════════════════════════════════╗\n");
     printf("║                                                            ║\n");
     printf("║              📁 Docs++ Storage Server v%-18s ║\n", SS_VERSION);
     printf("║              Distributed File System Storage Node         ║\n");
     printf("║                                                            ║\n");
     printf("╚════════════════════════════════════════════════════════════╝\n");
     printf("\n");
 }

 void print_startup_info(int port, const char* storage_root, 
                        const char* nm_ip, int nm_port) {
     printf("╔════════════════════════════════════════════════════════════╗\n");
     printf("║                  Server Configuration                      ║\n");
     printf("╠════════════════════════════════════════════════════════════╣\n");
     printf("║  Client Port:        %-38d║\n", port);
     printf("║  Storage Root:       %-38s║\n", storage_root);
     printf("║  Log File:           %-38s║\n", log_get_file_path());
     printf("║  Name Server:        %-38s║\n", 
            (char[]){nm_ip[0] ? nm_ip[0] : '?', ':', '0' + (nm_port/1000)%10, 
                     '0' + (nm_port/100)%10, '0' + (nm_port/10)%10, '0' + nm_port%10, 0});
     printf("║  Max Clients:        %-38d║\n", MAX_CLIENTS);
     printf("║  Max File Size:      %-35d MB ║\n", MAX_CONTENT_SIZE / (1024 * 1024));
     printf("║  Replication:        %-38s║\n", 
            replication_is_enabled() ? "Enabled" : "Disabled");
     printf("╚════════════════════════════════════════════════════════════╝\n");
     printf("\n");
 }

 void print_ready_message(void) {
     printf("╔════════════════════════════════════════════════════════════╗\n");
     printf("║                                                            ║\n");
     printf("║          ✓ Server is ready to accept connections          ║\n");
     printf("║                                                            ║\n");
     printf("║          Press Ctrl+C to shutdown gracefully              ║\n");
     printf("║          Send SIGUSR1 for statistics                      ║\n");
     printf("║          Send SIGUSR2 for active sessions                 ║\n");
     printf("║                                                            ║\n");
     printf("╚════════════════════════════════════════════════════════════╝\n");
     printf("\n");
 }

static void* cleanup_thread_func(void* arg) {
    (void)arg;

    while (!g_shutdown_requested) {
        sleep(60);
        if (!g_shutdown_requested) {
            write_ops_cleanup_stale_sessions();
        }
    }

    return NULL;
}

 int main(int argc, char* argv[]) {

     int port = 8080;
     char storage_root[MAX_PATH_LEN] = "./ss_storage";
     char log_path[MAX_PATH_LEN] = "./ss_logs/storage_server.log";
     char nm_ip[16] = {0};
     int nm_port = 0;
     char my_ip[16] = {0};
     LogLevel log_level = LOG_LEVEL_INFO;
     bool enable_replication = true;

     char replica_ips[MAX_REPLICA_SERVERS][16];
     int replica_ports[MAX_REPLICA_SERVERS];
     int replica_count = 0;

     static struct option long_options[] = {
         {"nm-ip",          required_argument, 0, 'n'},
         {"nm-port",        required_argument, 0, 'm'},
         {"port",           required_argument, 0, 'p'},
         {"my-ip",          required_argument, 0, 'i'},
         {"storage",        required_argument, 0, 's'},
         {"log",            required_argument, 0, 'l'},
         {"verbose",        no_argument,       0, 'v'},
         {"replica",        required_argument, 0, 'r'},
         {"no-replication", no_argument,       0,  0 },
         {"help",           no_argument,       0, 'h'},
         {0, 0, 0, 0}
     };

     int opt;
     int option_index = 0;

    while ((opt = getopt_long(argc, argv, "n:m:p:i:s:l:r:vh", long_options, &option_index)) != -1) {
        switch (opt) {
            case 'n':
                safe_strncpy(nm_ip, optarg, sizeof(nm_ip));
                break;

            case 'm':
                nm_port = atoi(optarg);
                if (nm_port <= 0 || nm_port > 65535) {
                    fprintf(stderr, "Invalid Name Server port: %s\n", optarg);
                    return EXIT_FAILURE;
                }
                break;

            case 'p':
                port = atoi(optarg);
                if (port <= 0 || port > 65535) {
                    fprintf(stderr, "Invalid port number: %s\n", optarg);
                    return EXIT_FAILURE;
                }
                break;

            case 'i':
                safe_strncpy(my_ip, optarg, sizeof(my_ip));
                break;             case 's':
                 safe_strncpy(storage_root, optarg, sizeof(storage_root));
                 break;

             case 'l':
                 safe_strncpy(log_path, optarg, sizeof(log_path));
                 break;

             case 'v':
                 log_level = LOG_LEVEL_DEBUG;
                 break;

             case 'r':

                 if (replica_count < MAX_REPLICA_SERVERS) {
                     char* colon = strchr(optarg, ':');
                     if (colon) {
                         *colon = '\0';
                         safe_strncpy(replica_ips[replica_count], optarg, 16);
                         replica_ports[replica_count] = atoi(colon + 1);
                         replica_count++;
                     } else {
                         fprintf(stderr, "Invalid replica format: %s (use IP:PORT)\n", optarg);
                         return EXIT_FAILURE;
                     }
                 } else {
                     fprintf(stderr, "Maximum replica count reached (%d)\n", MAX_REPLICA_SERVERS);
                 }
                 break;

             case 0:

                 if (strcmp(long_options[option_index].name, "no-replication") == 0) {
                     enable_replication = false;
                 }
                 break;

             case 'h':
                 print_usage(argv[0]);
                 return EXIT_SUCCESS;

             default:
                 print_usage(argv[0]);
                 return EXIT_FAILURE;
         }
     }

     if (nm_ip[0] == '\0' || nm_port == 0) {
         fprintf(stderr, "Error: Name Server IP and port are required\n\n");
         print_usage(argv[0]);
         return EXIT_FAILURE;
     }

     print_banner();

     if (logging_init(log_path, log_level) != 0) {
         fprintf(stderr, "Failed to initialize logging\n");
         return EXIT_FAILURE;
     }

     log_info("Storage Server starting...");
     log_info("PID: %d", getpid());

     setup_signal_handlers();

     if (initialize_storage_server(storage_root) != 0) {
         fprintf(stderr, "Failed to initialize storage server\n");
         logging_shutdown();
         return EXIT_FAILURE;
     }

     if (server_init(port) != 0) {
         log_critical("Failed to initialize server");
         shutdown_storage_server();
         return EXIT_FAILURE;
     }

     if (nm_client_init(nm_ip, nm_port, port) != 0) {
         log_critical("Failed to initialize NM client");
         shutdown_storage_server();
         return EXIT_FAILURE;
     }
     log_info("✓ Name Server client initialized");

     if (my_ip[0] != '\0') {
         nm_client_set_my_ip(my_ip);
         log_info("Using specified IP address: %s", my_ip);
     } else {
         log_info("Using auto-detected IP address (see NM client init log above)");
     }

     log_info("Connecting to Name Server at %s:%d...", nm_ip, nm_port);
     if (nm_client_connect() != 0) {
         log_critical("Failed to connect to Name Server");
         shutdown_storage_server();
         return EXIT_FAILURE;
     }
     log_info("✓ Connected to Name Server");

     log_info("Registering with Name Server...");
     if (nm_client_register() != 0) {
         log_critical("Failed to register with Name Server");
         shutdown_storage_server();
         return EXIT_FAILURE;
     }
     log_info("✓ Registered with Name Server (SS ID: %d)", nm_client_get_ss_id());

     if (nm_client_start_heartbeat(10) != 0) {
         log_warning("Failed to start heartbeat (continuing without it)");
     } else {
         log_info("✓ Heartbeat started (interval: 10s)");
     }

     if (nm_client_start_command_listener() != 0) {
         log_warning("Failed to start NM command listener");
     } else {
         log_info("✓ Name Server command listener started");
     }

     if (enable_replication) {
         replication_set_enabled(true);

         for (int i = 0; i < replica_count; i++) {
             int replica_id = replication_add_replica(replica_ips[i], replica_ports[i]);
             if (replica_id >= 0) {
                 log_info("✓ Replica added: %s:%d (ID: %d)", 
                         replica_ips[i], replica_ports[i], replica_id);
             } else {
                 log_warning("Failed to add replica: %s:%d", 
                            replica_ips[i], replica_ports[i]);
             }
         }

         if (replication_start_worker() != 0) {
             log_warning("Failed to start replication worker");
         } else {
             log_info("✓ Replication worker started");
         }

         if (replication_start_health_monitor(30) != 0) {
             log_warning("Failed to start health monitor");
         } else {
             log_info("✓ Replication health monitor started");
         }
     } else {
         replication_set_enabled(false);
         log_info("Replication disabled");
     }

     if (server_start() != 0) {
         log_critical("Failed to start server");
         shutdown_storage_server();
         return EXIT_FAILURE;
     }

     printf("\n");
     print_startup_info(port, storage_root, nm_ip, nm_port);
     print_ready_message();

    pthread_t cleanup_thread;
    pthread_create(&cleanup_thread, NULL, cleanup_thread_func, NULL);
    pthread_detach(cleanup_thread);

     int idle_cycles = 0;
     while (!g_shutdown_requested && server_is_running()) {

         int client_fd = server_accept_client(1000);

         if (client_fd < 0) {
             idle_cycles++;

             if (idle_cycles >= 60) {
                 log_debug("Performing periodic maintenance...");

                 write_ops_cleanup_stale_sessions();

                 static int stats_counter = 0;
                 stats_counter++;
                 if (stats_counter >= 10) {
                     log_info("=== Periodic Statistics ===");
                     log_info("Active connections: %d", server_get_active_connections());
                     log_info("Queue size: %d", replication_get_queue_size());

                     StorageStats storage_stats;
                     if (persistence_get_stats(&storage_stats) == ERR_SUCCESS) {
                         log_info("Files: %zu, Size: %.2f MB, Available: %.2f GB",
                                 storage_stats.total_files,
                                 storage_stats.total_size / (1024.0 * 1024.0),
                                 storage_stats.available_space / (1024.0 * 1024.0 * 1024.0));
                     }

                     stats_counter = 0;
                 }

                 idle_cycles = 0;
             }

             continue;
         }

         idle_cycles = 0;

         if (server_get_active_connections() >= MAX_CLIENTS) {
             log_warning("Connection limit reached (%d), rejecting client", MAX_CLIENTS);
             send_error_response(client_fd, STATUS_SERVICE_UNAVAILABLE,
                                "Server at maximum capacity");
             close(client_fd);
             continue;
         }

         pthread_t thread;
         int* client_fd_ptr = malloc(sizeof(int));
         if (!client_fd_ptr) {
             log_error("Failed to allocate memory for client thread");
             close(client_fd);
             continue;
         }

         *client_fd_ptr = client_fd;

         if (pthread_create(&thread, NULL, server_handle_client, client_fd_ptr) != 0) {
             log_error("Failed to create client thread: %s", strerror(errno));
             close(client_fd);
             free(client_fd_ptr);
         } else {
             pthread_detach(thread);
             log_debug("Client handler thread created");
         }
     }

     printf("\n");
     log_info("Shutdown initiated...");
     printf("Shutting down gracefully...\n");

     shutdown_storage_server();

     printf("\n");
     printf("╔════════════════════════════════════════════════════════════╗\n");
     printf("║                                                            ║\n");
     printf("║              Storage Server Stopped Successfully          ║\n");
     printf("║              Thank you for using Docs++!                  ║\n");
     printf("║                                                            ║\n");
     printf("╚════════════════════════════════════════════════════════════╝\n");
     printf("\n");

     fflush(stdout);
     fflush(stderr);

     return EXIT_SUCCESS;
 }

 void get_timestamp_str(char* buffer, size_t size) {
     time_t now = time(NULL);
     struct tm* tm_info = localtime(&now);
     strftime(buffer, size, "%Y-%m-%d %H:%M:%S", tm_info);
 }

 int ensure_directory_exists(const char* path) {
     struct stat st;
     if (stat(path, &st) == 0) {
         return 0;
     }

     char tmp[MAX_PATH_LEN];
     safe_strncpy(tmp, path, sizeof(tmp));

     for (char* p = tmp + 1; *p; p++) {
         if (*p == '/') {
             *p = '\0';
             if (mkdir(tmp, 0755) != 0 && errno != EEXIST) {
                 return -1;
             }
             *p = '/';
         }
     }

     if (mkdir(tmp, 0755) != 0 && errno != EEXIST) {
         return -1;
     }

     return 0;
 }

 long get_file_size(const char* filepath) {
     struct stat st;
     if (stat(filepath, &st) == 0) {
         return st.st_size;
     }
     return -1;
 }

 bool file_exists(const char* filepath) {
     struct stat st;
     return stat(filepath, &st) == 0;
 }

 int copy_file(const char* src, const char* dst) {
     FILE* src_fp = fopen(src, "rb");
     if (!src_fp) {
         return -1;
     }

     FILE* dst_fp = fopen(dst, "wb");
     if (!dst_fp) {
         fclose(src_fp);
         return -1;
     }

     char buffer[8192];
     size_t bytes;

     while ((bytes = fread(buffer, 1, sizeof(buffer), src_fp)) > 0) {
         if (fwrite(buffer, 1, bytes, dst_fp) != bytes) {
             fclose(src_fp);
             fclose(dst_fp);
             return -1;
         }
     }

     fclose(src_fp);
     fclose(dst_fp);

     return 0;
 }

 char* read_file_content(const char* filepath, size_t* size) {
     FILE* fp = fopen(filepath, "rb");
     if (!fp) {
         return NULL;
     }

     fseek(fp, 0, SEEK_END);
     long file_size = ftell(fp);
     fseek(fp, 0, SEEK_SET);

     if (file_size < 0 || file_size > MAX_CONTENT_SIZE) {
         fclose(fp);
         return NULL;
     }

     char* content = malloc(file_size + 1);
     if (!content) {
         fclose(fp);
         return NULL;
     }

     size_t read_size = fread(content, 1, file_size, fp);
     fclose(fp);

     if (read_size != (size_t)file_size) {
         free(content);
         return NULL;
     }

     content[file_size] = '\0';

     if (size) {
         *size = file_size;
     }

     return content;
 }

 int write_file_content(const char* filepath, const char* content, size_t size) {
     FILE* fp = fopen(filepath, "wb");
     if (!fp) {
         return -1;
     }

     size_t written = fwrite(content, 1, size, fp);
     fclose(fp);

     return (written == size) ? 0 : -1;
 }

 void trim_whitespace(char* str) {
     if (!str) return;

     char* start = str;
     while (*start && isspace((unsigned char)*start)) {
         start++;
     }

     char* end = start + strlen(start) - 1;
     while (end > start && isspace((unsigned char)*end)) {
         end--;
     }
     *(end + 1) = '\0';

     if (start != str) {
         memmove(str, start, strlen(start) + 1);
     }
 }

 int count_words(const char* str) {
     if (!str) return 0;

     int count = 0;
     bool in_word = false;

     for (const char* p = str; *p; p++) {
         if (isspace((unsigned char)*p)) {
             in_word = false;
         } else {
             if (!in_word) {
                 count++;
                 in_word = true;
             }
         }
     }

     return count;
 }

 int count_characters(const char* str) {
     return str ? strlen(str) : 0;
 }

 void safe_strncpy(char* dest, const char* src, size_t size) {
     if (!dest || !src || size == 0) {
         return;
     }

     strncpy(dest, src, size - 1);
     dest[size - 1] = '\0';
 }
