 #include "ss_server.h"
 #include "ss_logging.h"
 #include "ss_file_ops.h"
 #include "ss_write.h"
 #include "ss_undo.h"
 #include "ss_stream.h"
 #include "ss_checkpoints.h"
 #include "ss_replication.h"
 #include "ss_persistence.h"
 #include "ss_nm_client.h"
 #include <netinet/in.h>
 #include <arpa/inet.h>
 #include <sys/socket.h>
 #include <poll.h>
 #include <ctype.h>

 static struct {
     int server_socket;
     int port;
     bool running;
     int max_connections;
     int connection_timeout;
     bool connection_logging_enabled;
     pthread_mutex_t server_lock;
 } server_state_local = {
     .server_socket = -1,
     .port = 0,
     .running = false,
     .max_connections = MAX_CLIENTS,
     .connection_timeout = 0,
     .connection_logging_enabled = true,
     .server_lock = PTHREAD_MUTEX_INITIALIZER
 };

 static NetworkStats g_server_stats = {0};
 static pthread_mutex_t g_stats_lock = PTHREAD_MUTEX_INITIALIZER;

 static ClientConnection g_client_connections[MAX_CLIENTS];
 static pthread_mutex_t g_connections_lock = PTHREAD_MUTEX_INITIALIZER;

 static int read_text_line(int sock, char *buf, size_t buflen) {
     size_t off = 0;
     while (off + 1 < buflen) {
         char c;
         ssize_t n = recv(sock, &c, 1, 0);
         if (n == 0) return 0;
         if (n < 0) {
             if (errno == EINTR) continue;
             return -1;
         }
         if (c == '\n') break;
         buf[off++] = c;
     }
     buf[off] = '\0';
     if (off > 0 && buf[off-1] == '\r') buf[off-1] = '\0';
     return 1;
 }

 static int try_handle_text_protocol(int client_fd, const char* username) {
     char line[2048];

     char peek_buf[16];
     ssize_t peeked = recv(client_fd, peek_buf, sizeof(peek_buf), MSG_PEEK);

     if (peeked <= 0) {
         return -1;
     }

     if (!isalpha(peek_buf[0])) {
         return 0;
     }

     int r = read_text_line(client_fd, line, sizeof(line));
     if (r <= 0) return -1;
     if (line[0] == '\0') return 0;

     log_debug("Text command received: %s", line);

     char filename[256];
     int sentence_num;

    if (strncmp(line, "CREATE ", 7) == 0) {
        char filename[256], user[64] = {0};
        int scanned = sscanf(line + 7, "%255s %63s", filename, user);
        if (scanned >= 1) {
            if (scanned == 1 || user[0] == '\0') {

                snprintf(user, sizeof(user), "%s", username ? username : "system");
            }

            if (!validate_filename(filename)) {
                dprintf(client_fd, "ERR Invalid filename\n");
                return 1;
            }

            if (persistence_file_exists(filename)) {
                dprintf(client_fd, "ERR File already exists\n");
                return 1;
            }

            ErrorCode err = persistence_create_file(filename, user);
            if (err == ERR_SUCCESS) {
                log_file_operation("CREATE", filename, user, true);
                dprintf(client_fd, "OK File created\n");

                nm_client_notify_file_created(filename, user);
            } else {
                dprintf(client_fd, "ERR %s\n", error_get_message(err));
            }
            return 1;
        }
    }

    else if (strncmp(line, "DELETE ", 7) == 0) {
        char filename[256], user[64] = {0};
        int scanned = sscanf(line + 7, "%255s %63s", filename, user);
        if (scanned >= 1) {
            if (scanned == 1 || user[0] == '\0') {
                snprintf(user, sizeof(user), "%s", username ? username : "system");
            }

            if (!validate_filename(filename)) {
                dprintf(client_fd, "ERR Invalid filename\n");
                return 1;
            }

            if (!persistence_file_exists(filename)) {
                dprintf(client_fd, "ERR File not found\n");
                return 1;
            }

            FileMetadata md;
            ErrorCode md_res = persistence_load_metadata(filename, &md);
            if (md_res == ERR_SUCCESS && strcmp(md.owner, user) != 0) {
                dprintf(client_fd, "ERR Only file owner can delete\n");
                return 1;
            }

            ErrorCode derr = persistence_delete_file(filename);
            if (derr == ERR_SUCCESS) {
                log_file_operation("DELETE", filename, user, true);
                dprintf(client_fd, "OK File deleted\n");

                nm_client_notify_file_deleted(filename);
            } else {
                dprintf(client_fd, "ERR %s\n", error_get_message(derr));
            }
            return 1;
        }
    }

    else if (strncmp(line, "RENAME ", 7) == 0) {
        char old_path[256], new_path[256];
        if (sscanf(line + 7, "%255s %255s", old_path, new_path) == 2) {
            if (!validate_filename(old_path) || !validate_filename(new_path)) {
                dprintf(client_fd, "ERR Invalid filename\n");
                return 1;
            }

            if (!persistence_file_exists(old_path)) {
                dprintf(client_fd, "ERR Source file not found\n");
                return 1;
            }

            if (persistence_file_exists(new_path)) {
                dprintf(client_fd, "ERR Destination file already exists\n");
                return 1;
            }

            size_t content_size;
            char* content = persistence_read_file(old_path, &content_size);
            if (!content) {
                dprintf(client_fd, "ERR Failed to read source file\n");
                return 1;
            }

            FileMetadata md;
            ErrorCode md_res = persistence_load_metadata(old_path, &md);
            if (md_res != ERR_SUCCESS) {
                free(content);
                dprintf(client_fd, "ERR Failed to load metadata\n");
                return 1;
            }

            ErrorCode create_err = persistence_create_file(new_path, md.owner);
            if (create_err != ERR_SUCCESS) {
                free(content);
                dprintf(client_fd, "ERR Failed to create destination file\n");
                return 1;
            }

            ErrorCode write_err = persistence_write_file(new_path, content, content_size);
            free(content);

            if (write_err != ERR_SUCCESS) {
                persistence_delete_file(new_path);
                dprintf(client_fd, "ERR Failed to write to destination\n");
                return 1;
            }

            ErrorCode delete_err = persistence_delete_file(old_path);
            if (delete_err != ERR_SUCCESS) {

                log_warning("RENAME: Created %s but failed to delete %s", new_path, old_path);
            }

            log_info("File renamed: %s -> %s", old_path, new_path);
            dprintf(client_fd, "OK File renamed\n");
            return 1;
        }
    }

     if (strncmp(line, "READ ", 5) == 0) {
         char read_username[64] = "";

         int parsed = sscanf(line + 5, "%255s %63s", filename, read_username);

         if (parsed >= 1) {
             if (!persistence_file_exists(filename)) {
                 dprintf(client_fd, "ERR File not found\nSTOP\n");
                 return 1;
             }

             const char* actual_username = (read_username[0] != '\0') ? read_username : username;

             size_t size;
             char* content = persistence_read_file(filename, &size);
             if (!content) {
                 dprintf(client_fd, "ERR Failed to read file\nSTOP\n");
                 return 1;
             }

             ssize_t sent = send(client_fd, content, size, 0);
             free(content);

             if (sent > 0) {
                 dprintf(client_fd, "\nSTOP\n");
             }

             log_file_operation("READ", filename, actual_username, true);
             return 1;
         }
     }

     else if (strncmp(line, "WRITE ", 6) == 0) {
         char write_username[64];

         int parsed = sscanf(line + 6, "%255s %d %63s", filename, &sentence_num, write_username);

         if (parsed >= 2) {

             const char* effective_user = (parsed == 3) ? write_username : username;

             log_info("WRITE: file=%s, sentence=%d, user=%s (parsed=%d)", 
                     filename, sentence_num, effective_user, parsed);

             int session_id = write_ops_acquire_lock(client_fd, filename, 
                                                     sentence_num, effective_user, 
                                                     LOCK_TIMEOUT_SECONDS);

             if (session_id < 0) {
                 if (write_ops_is_sentence_locked(filename, sentence_num)) {
                     const char* owner = write_ops_get_lock_owner(filename, sentence_num);
                     dprintf(client_fd, "ERR Sentence locked by %s\n", 
                            owner ? owner : "another user");
                 } else {
                     dprintf(client_fd, "ERR Failed to acquire lock\n");
                 }
             } else {
                 dprintf(client_fd, "OK Sentence locked (session: %d)\n", session_id);
             }
             return 1;
         }
     }

     else if (strncmp(line, "UPDATE ", 7) == 0) {
         char extracted_username[64];
         int word_idx;
         char content[512];

         if (sscanf(line + 7, "%255s %d %63s %d %511[^\n]", 
                    filename, &sentence_num, extracted_username, &word_idx, content) == 5) {

             WriteSession* session = write_ops_get_session_by_fd(client_fd);

             if (!session) {
                 dprintf(client_fd, "ERR No active write session\n");
                 return 1;
             }

             pthread_mutex_lock(&session->session_lock);

             if (session->sentence_num != sentence_num) {
                 pthread_mutex_unlock(&session->session_lock);
                 dprintf(client_fd, "ERR Sentence number mismatch\n");
                 return 1;
             }

             if (sentence_num >= session->num_sentences) {
                 pthread_mutex_unlock(&session->session_lock);
                 dprintf(client_fd, "ERR Sentence index out of range\n");
                 return 1;
             }

             char** current_sentence = &session->modified_sentences[sentence_num];

             ErrorCode result = write_ops_update_word(current_sentence, word_idx, content);

            if (result == ERR_SUCCESS) {
                session->modified = true;
            }

             pthread_mutex_unlock(&session->session_lock);

             if (result == ERR_SUCCESS) {
                 dprintf(client_fd, "OK Word updated\n");
             } else {
                 dprintf(client_fd, "ERR Update failed\n");
             }
             return 1;
         }

         else if (sscanf(line + 7, "%255s %d %d %511[^\n]", 
                    filename, &sentence_num, &word_idx, content) == 4) {

             char* last_space = strrchr(content, ' ');
             if (last_space) {
                 snprintf(extracted_username, sizeof(extracted_username), "%s", last_space + 1);
                 *last_space = '\0';
                 trim_whitespace(content);
             } else {

                 snprintf(extracted_username, sizeof(extracted_username), "%s", username);
             }

             WriteSession* session = write_ops_get_session_by_fd(client_fd);

             if (!session) {
                 dprintf(client_fd, "ERR No active write session\n");
                 return 1;
             }

             pthread_mutex_lock(&session->session_lock);

             if (session->sentence_num != sentence_num) {
                 pthread_mutex_unlock(&session->session_lock);
                 dprintf(client_fd, "ERR Sentence number mismatch\n");
                 return 1;
             }

             if (sentence_num >= session->num_sentences) {
                 pthread_mutex_unlock(&session->session_lock);
                 dprintf(client_fd, "ERR Sentence index out of range\n");
                 return 1;
             }

             char** current_sentence = &session->modified_sentences[sentence_num];
             ErrorCode result = write_ops_update_word(current_sentence, word_idx, content);

            if (result == ERR_SUCCESS) {
                session->modified = true;
            }

             pthread_mutex_unlock(&session->session_lock);

             if (result == ERR_SUCCESS) {
                 dprintf(client_fd, "OK Word updated\n");
             } else {
                 dprintf(client_fd, "ERR Update failed\n");
             }
             return 1;
         }
     }

     else if (strncmp(line, "RELEASE ", 8) == 0) {
         if (sscanf(line + 8, "%255s %d", filename, &sentence_num) == 2) {

             WriteSession* session = write_ops_get_session_by_fd(client_fd);

             if (!session) {
                 dprintf(client_fd, "ERR No active write session\n");
                 return 1;
             }

             pthread_mutex_lock(&session->session_lock);

             if (session->sentence_num != sentence_num || 
                 strcmp(session->filename, filename) != 0) {
                 pthread_mutex_unlock(&session->session_lock);
                 dprintf(client_fd, "ERR Session mismatch\n");
                 return 1;
             }

             int session_id = session->session_id;
             pthread_mutex_unlock(&session->session_lock);

             int result = write_ops_release_lock(client_fd, session_id);

             if (result >= 0) {
                 dprintf(client_fd, "OK Lock released\n");
             } else {
                 dprintf(client_fd, "ERR Release failed\n");
             }
         }
     }

     else if (strncmp(line, "STREAM ", 7) == 0) {
         char stream_username[64] = "";

         int parsed = sscanf(line + 7, "%255s %63s", filename, stream_username);

         if (parsed >= 1) {
             if (!persistence_file_exists(filename)) {
                 dprintf(client_fd, "ERR File not found\nSTOP\n");
                 return 1;
             }

             const char* actual_username = (stream_username[0] != '\0') ? stream_username : username;

             size_t size;
             char* content = persistence_read_file(filename, &size);
             if (!content) {
                 dprintf(client_fd, "ERR Failed to read file\nSTOP\n");
                 return 1;
             }

             if (size == 0 || strlen(content) == 0) {
                 free(content);
                 dprintf(client_fd, "STOP\n");
                 log_file_operation("STREAM", filename, actual_username, true);
                 return 1;
             }

             char* content_copy = strdup(content);
             free(content);

             if (!content_copy) {
                 dprintf(client_fd, "ERR Out of memory\nSTOP\n");
                 return 1;
             }

             char* word = strtok(content_copy, " \t\n\r");
             int word_count = 0;

             while (word != NULL) {

                 char test;
                 ssize_t test_recv = recv(client_fd, &test, 0, MSG_PEEK | MSG_DONTWAIT);
                 if (test_recv == 0 || (test_recv < 0 && errno != EAGAIN && errno != EWOULDBLOCK)) {
                     log_warning("Client disconnected during stream");
                     free(content_copy);
                     return -1;
                 }

                 dprintf(client_fd, "%s ", word);
                 fflush(fdopen(dup(client_fd), "w"));
                 usleep(100000);

                 word_count++;
                 word = strtok(NULL, " \t\n\r");
             }

             free(content_copy);

             dprintf(client_fd, "\nSTOP\n");
             log_file_operation("STREAM", filename, actual_username, true);

             return 1;
         }
     }

     else if (strncmp(line, "UNDO ", 5) == 0) {
         char undo_username[64] = "";

         int parsed = sscanf(line + 5, "%255s %63s", filename, undo_username);

         if (parsed >= 1) {

             const char* actual_username = (undo_username[0] != '\0') ? undo_username : username;

             UndoRequest req;
             memset(&req, 0, sizeof(req));
             init_message_header(&req.header, MSG_CLIENT_UNDO, actual_username);
             safe_strncpy(req.filename, filename, MAX_FILENAME_LEN);

             int result = handle_undo(client_fd, &req);
             if (result >= 0) {
                 dprintf(client_fd, "OK Undo successful\n");
             } else {
                 dprintf(client_fd, "ERR Undo failed\n");
             }
             return 1;
         }
     }

    else if (strncmp(line, "CHECKPOINT CREATE ", 18) == 0) {
        char tag[128];
        char checkpoint_username[64] = "";

        int parsed = sscanf(line + 18, "%255s %127s %63s", filename, tag, checkpoint_username);

        if (parsed >= 2) {

            const char* actual_username = (checkpoint_username[0] != '\0') ? checkpoint_username : 
                                         (username ? username : "system");

            ErrorCode result = checkpoint_create(filename, tag, actual_username);
            if (result == ERR_SUCCESS) {
                dprintf(client_fd, "OK Checkpoint created successfully\n");
            } else {
                dprintf(client_fd, "ERR %s\n", error_get_message(result));
            }
            return 1;
        }
    }

    else if (strncmp(line, "CHECKPOINT VIEW ", 16) == 0) {
        char tag[128];
        char checkpoint_username[64] = "";

        int parsed = sscanf(line + 16, "%255s %127s %63s", filename, tag, checkpoint_username);

        if (parsed >= 2) {
            char* content;
            size_t size;
            ErrorCode result = checkpoint_get_content(filename, tag, &content, &size);
            if (result == ERR_SUCCESS) {
                dprintf(client_fd, "OK\n%s\nSTOP\n", content ? content : "");
                if (content) free(content);
            } else {
                dprintf(client_fd, "ERR %s\n", error_get_message(result));
            }
            return 1;
        }
    }

    else if (strncmp(line, "CHECKPOINT REVERT ", 18) == 0) {
        char tag[128];
        char checkpoint_username[64] = "";

        int parsed = sscanf(line + 18, "%255s %127s %63s", filename, tag, checkpoint_username);

        if (parsed >= 2) {
            ErrorCode result = checkpoint_revert(filename, tag);
            if (result == ERR_SUCCESS) {
                dprintf(client_fd, "OK Reverted to checkpoint successfully\n");
            } else {
                dprintf(client_fd, "ERR %s\n", error_get_message(result));
            }
            return 1;
        }
    }

    else if (strncmp(line, "CHECKPOINT LIST ", 16) == 0) {
        char checkpoint_username[64] = "";

        int parsed = sscanf(line + 16, "%255s %63s", filename, checkpoint_username);

        if (parsed >= 1) {
            CheckpointListEntry* checkpoints;
            int count;
            ErrorCode result = checkpoint_list(filename, &checkpoints, &count);
            if (result == ERR_SUCCESS) {
                dprintf(client_fd, "OK\nCheckpoints for %s:\nTotal: %d\n", filename, count);
                for (int i = 0; i < count; i++) {
                    dprintf(client_fd, "\n%d. Tag: %s\n", i+1, checkpoints[i].tag);
                }
                if (checkpoints) free(checkpoints);
                dprintf(client_fd, "STOP\n");
            } else {
                dprintf(client_fd, "ERR %s\n", error_get_message(result));
            }
            return 1;
        }
    }

     dprintf(client_fd, "ERR Unknown command: %s\n", line);
     return 1;
 }

 int server_init(int port) {
     pthread_mutex_lock(&server_state_local.server_lock);

     if (server_state_local.server_socket >= 0) {
         pthread_mutex_unlock(&server_state_local.server_lock);
         log_warning("Server already initialized");
         return 0;
     }

     server_state_local.server_socket = socket(AF_INET, SOCK_STREAM, 0);
     if (server_state_local.server_socket < 0) {
         pthread_mutex_unlock(&server_state_local.server_lock);
         log_error("Failed to create server socket: %s", strerror(errno));
         return -1;
     }

     int opt = 1;
     if (setsockopt(server_state_local.server_socket, SOL_SOCKET, SO_REUSEADDR,
                    &opt, sizeof(opt)) < 0) {
         log_warning("Failed to set SO_REUSEADDR: %s", strerror(errno));
     }

     if (setsockopt(server_state_local.server_socket, SOL_SOCKET, SO_REUSEPORT,
                    &opt, sizeof(opt)) < 0) {
         log_warning("Failed to set SO_REUSEPORT: %s", strerror(errno));
     }

     struct sockaddr_in server_addr;
     memset(&server_addr, 0, sizeof(server_addr));
     server_addr.sin_family = AF_INET;
     server_addr.sin_addr.s_addr = INADDR_ANY;
     server_addr.sin_port = htons(port);

     if (bind(server_state_local.server_socket, (struct sockaddr*)&server_addr,
              sizeof(server_addr)) < 0) {
         close(server_state_local.server_socket);
         server_state_local.server_socket = -1;
         pthread_mutex_unlock(&server_state_local.server_lock);
         log_error("Failed to bind to port %d: %s", port, strerror(errno));
         return -1;
     }

     if (listen(server_state_local.server_socket, MAX_PENDING_CONNECTIONS) < 0) {
         close(server_state_local.server_socket);
         server_state_local.server_socket = -1;
         pthread_mutex_unlock(&server_state_local.server_lock);
         log_error("Failed to listen on socket: %s", strerror(errno));
         return -1;
     }

     server_state_local.port = port;

     pthread_mutex_lock(&g_connections_lock);
     for (int i = 0; i < MAX_CLIENTS; i++) {
         memset(&g_client_connections[i], 0, sizeof(ClientConnection));
         g_client_connections[i].socket_fd = -1;
         g_client_connections[i].authenticated = false;
         g_client_connections[i].connected_at = 0;
     }
     pthread_mutex_unlock(&g_connections_lock);

     pthread_mutex_lock(&g_stats_lock);
     memset(&g_server_stats, 0, sizeof(NetworkStats));
     pthread_mutex_unlock(&g_stats_lock);

     pthread_mutex_unlock(&server_state_local.server_lock);

     log_info("Server initialized on port %d", port);

     return 0;
 }

 int server_start(void) {
     pthread_mutex_lock(&server_state_local.server_lock);

     if (server_state_local.server_socket < 0) {
         pthread_mutex_unlock(&server_state_local.server_lock);
         log_error("Server not initialized");
         return -1;
     }

     if (server_state_local.running) {
         pthread_mutex_unlock(&server_state_local.server_lock);
         log_warning("Server already running");
         return 0;
     }

     server_state_local.running = true;

     pthread_mutex_lock(&g_stats_lock);
     g_server_stats.server_start_time = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);

     pthread_mutex_unlock(&server_state_local.server_lock);

     log_info("Server started on port %d", server_state_local.port);

     return 0;
 }

void server_stop(void) {
    pthread_mutex_lock(&server_state_local.server_lock);

    if (!server_state_local.running) {
        pthread_mutex_unlock(&server_state_local.server_lock);
        return;
    }

    server_state_local.running = false;

    if (server_state_local.server_socket >= 0) {
        shutdown(server_state_local.server_socket, SHUT_RDWR);
        close(server_state_local.server_socket);
        server_state_local.server_socket = -1;
    }

    pthread_mutex_unlock(&server_state_local.server_lock);

    log_info("Server stopping...");

    pthread_mutex_lock(&g_connections_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (g_client_connections[i].socket_fd >= 0) {
            server_disconnect_client(g_client_connections[i].socket_fd);
        }
    }
    pthread_mutex_unlock(&g_connections_lock);

    log_info("Server stopped");
} void server_shutdown(void) {
     pthread_mutex_lock(&server_state_local.server_lock);

     if (server_state_local.running) {
         pthread_mutex_unlock(&server_state_local.server_lock);
         server_stop();
         pthread_mutex_lock(&server_state_local.server_lock);
     }

     if (server_state_local.server_socket >= 0) {
         close(server_state_local.server_socket);
         server_state_local.server_socket = -1;
     }

     pthread_mutex_unlock(&server_state_local.server_lock);

     server_print_stats();

     log_info("Server shutdown complete");
 }

 bool server_is_running(void) {
     return server_state_local.running;
 }

 int server_accept_client(int timeout_ms) {
     if (!server_state_local.running) {
         return -1;
     }

     struct pollfd pfd;
     pfd.fd = server_state_local.server_socket;
     pfd.events = POLLIN;

     int poll_result = poll(&pfd, 1, timeout_ms);

     if (poll_result < 0) {
         if (errno != EINTR) {
             log_error("Poll failed: %s", strerror(errno));
         }
         return -1;
     }

     if (poll_result == 0) {

         return -1;
     }

     struct sockaddr_in client_addr;
     socklen_t addr_len = sizeof(client_addr);

     int client_fd = accept(server_state_local.server_socket,
                           (struct sockaddr*)&client_addr, &addr_len);

     if (client_fd < 0) {
         if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
             log_error("Accept failed: %s", strerror(errno));
         }
         return -1;
     }

     char client_ip[16];
     inet_ntop(AF_INET, &client_addr.sin_addr, client_ip, sizeof(client_ip));
     int client_port = ntohs(client_addr.sin_port);

     if (server_state_local.connection_logging_enabled) {
         log_info("Client connected: %s:%d (fd=%d)", client_ip, client_port, client_fd);
     }

     pthread_mutex_lock(&g_stats_lock);
     g_server_stats.total_connections++;
     g_server_stats.active_connections++;
     g_server_stats.last_connection = time(NULL);
     pthread_mutex_unlock(&g_stats_lock);

     return client_fd;
 }

 void* server_handle_client(void* arg) {
     int client_fd = *(int*)arg;
     free(arg);

     ClientConnection* client_conn = NULL;

     pthread_mutex_lock(&g_connections_lock);
     for (int i = 0; i < MAX_CLIENTS; i++) {
         if (g_client_connections[i].socket_fd == -1) {
             client_conn = &g_client_connections[i];
             client_conn->socket_fd = client_fd;
             client_conn->connected_at = time(NULL);
             client_conn->authenticated = false;
             client_conn->thread_id = pthread_self();

             struct sockaddr_in addr;
             socklen_t addr_len = sizeof(addr);
             if (getpeername(client_fd, (struct sockaddr*)&addr, &addr_len) == 0) {
                 inet_ntop(AF_INET, &addr.sin_addr, client_conn->ip_address,
                          sizeof(client_conn->ip_address));
                 client_conn->port = ntohs(addr.sin_port);
             }

             break;
         }
     }
     pthread_mutex_unlock(&g_connections_lock);

     if (!client_conn) {
         log_error("No free connection slots");
         close(client_fd);

         pthread_mutex_lock(&g_stats_lock);
         g_server_stats.active_connections--;
         pthread_mutex_unlock(&g_stats_lock);

         return NULL;
     }

     log_client_connection(client_conn->ip_address, client_conn->port, "unknown");

     while (server_state_local.running) {
         int result = server_process_request(client_conn);
         if (result < 0) {
             break;
         }
     }

     server_disconnect_client(client_fd);

     return NULL;
 }

 void server_disconnect_client(int client_fd) {
     pthread_mutex_lock(&g_connections_lock);

     for (int i = 0; i < MAX_CLIENTS; i++) {
         if (g_client_connections[i].socket_fd == client_fd) {
             if (server_state_local.connection_logging_enabled) {
                 log_client_disconnection(g_client_connections[i].ip_address,
                                         g_client_connections[i].port,
                                         g_client_connections[i].username);
             }

             write_ops_force_release_client_sessions(client_fd);

             close(client_fd);
             g_client_connections[i].socket_fd = -1;
             g_client_connections[i].authenticated = false;
             memset(g_client_connections[i].username, 0, MAX_USERNAME_LEN);

             break;
         }
     }

     pthread_mutex_unlock(&g_connections_lock);

     pthread_mutex_lock(&g_stats_lock);
     if (g_server_stats.active_connections > 0) {
         g_server_stats.active_connections--;
     }
     pthread_mutex_unlock(&g_stats_lock);
 }

 int server_get_active_connections(void) {
     int count = 0;

     pthread_mutex_lock(&g_connections_lock);
     for (int i = 0; i < MAX_CLIENTS; i++) {
         if (g_client_connections[i].socket_fd >= 0) {
             count++;
         }
     }
     pthread_mutex_unlock(&g_connections_lock);

     return count;
 }

 ClientConnection* server_get_client_connection(int client_fd) {
     pthread_mutex_lock(&g_connections_lock);

     for (int i = 0; i < MAX_CLIENTS; i++) {
         if (g_client_connections[i].socket_fd == client_fd) {
             pthread_mutex_unlock(&g_connections_lock);
             return &g_client_connections[i];
         }
     }

     pthread_mutex_unlock(&g_connections_lock);
     return NULL;
 }

 int server_route_request(int client_fd, MessageType type, void* message) {
     if (!message) {
         return -1;
     }

     int result = 0;

     pthread_mutex_lock(&g_stats_lock);
     g_server_stats.requests_processed++;
     pthread_mutex_unlock(&g_stats_lock);

     switch (type) {
         case MSG_CLIENT_READ:
             {
                 ReadFileRequest* req = (ReadFileRequest*)message;
                 result = handle_read_file(client_fd, req->filename,
                                          req->header.username);
             }
             break;

         case MSG_CLIENT_WRITE_LOCK:
             {
                 WriteLockRequest* req = (WriteLockRequest*)message;
                 result = handle_write_lock(client_fd, req);
             }
             break;

         case MSG_CLIENT_WRITE_UPDATE:
             {
                 WriteUpdateRequest* req = (WriteUpdateRequest*)message;
                 result = handle_write_update(client_fd, req);
             }
             break;

         case MSG_CLIENT_WRITE_RELEASE:
             {
                 WriteReleaseRequest* req = (WriteReleaseRequest*)message;
                 result = handle_write_release(client_fd, req);
             }
             break;

         case MSG_CLIENT_STREAM:
             {
                 StreamRequest* req = (StreamRequest*)message;
                 result = handle_stream(client_fd, req);
             }
             break;

         case MSG_CLIENT_UNDO:
             {
                 UndoRequest* req = (UndoRequest*)message;
                 result = handle_undo(client_fd, req);
             }
             break;

         case MSG_CLIENT_CHECKPOINT_CREATE:
         case MSG_CLIENT_CHECKPOINT_VIEW:
         case MSG_CLIENT_CHECKPOINT_REVERT:
         case MSG_CLIENT_CHECKPOINT_LIST:
             {
                 CheckpointRequest* req = (CheckpointRequest*)message;
                 result = handle_checkpoint(client_fd, req);
             }
             break;

         case MSG_REPLICATE_WRITE:
             {
                 ReplicationMsg* req = (ReplicationMsg*)message;
                 ErrorCode err = replication_handle_incoming_write(req);

                 if (err == ERR_SUCCESS) {
                     result = send_success_response(client_fd, "Replication successful");
                 } else {
                     result = send_error_response(client_fd, error_code_to_status(err),
                                                 error_get_message(err));
                 }
             }
             break;

         case MSG_REPLICATE_DELETE:
             {
                 ReplicationMsg* req = (ReplicationMsg*)message;
                 ErrorCode err = replication_handle_incoming_delete(req);

                 if (err == ERR_SUCCESS) {
                     result = send_success_response(client_fd, "Replication successful");
                 } else {
                     result = send_error_response(client_fd, error_code_to_status(err),
                                                 error_get_message(err));
                 }
             }
             break;

         case MSG_SYNC_REQUEST:
             {
                 result = replication_handle_sync_request(client_fd);
             }
             break;

         case MSG_PING:
             {

                 result = send_success_response(client_fd, "PONG");
             }
             break;

         case MSG_DISCONNECT:
             {
                 log_info("Client requested disconnect");
                 result = -1;
             }
             break;

         default:
             log_warning("Unknown message type: %d", type);
             result = send_error_response(client_fd, STATUS_BAD_REQUEST,
                                         "Unknown request type");

             pthread_mutex_lock(&g_stats_lock);
             g_server_stats.requests_failed++;
             pthread_mutex_unlock(&g_stats_lock);
             break;
     }

     if (result < 0) {
         pthread_mutex_lock(&g_stats_lock);
         g_server_stats.requests_failed++;
         pthread_mutex_unlock(&g_stats_lock);
     }

     return result;
 }

 int server_process_request(ClientConnection* client_conn) {
     if (!client_conn || client_conn->socket_fd < 0) {
         return -1;
     }

     if (server_state_local.connection_timeout > 0) {
         time_t now = time(NULL);
         if (now - client_conn->connected_at > server_state_local.connection_timeout) {
             log_warning("Client connection timeout: %s:%d",
                        client_conn->ip_address, client_conn->port);
             return -1;
         }
     }

     const char* username = client_conn->username[0] ? client_conn->username : "anonymous";
     int text_result = try_handle_text_protocol(client_conn->socket_fd, username);

     if (text_result == 1) {

         return 0;
     } else if (text_result < 0) {

         return -1;
     }

     void* message = NULL;
     MessageType type = receive_message(client_conn->socket_fd, &message);

     if (type == MSG_UNKNOWN) {
         if (message) {
             free(message);
         }
         log_debug("Failed to receive message from client fd=%d",
                  client_conn->socket_fd);
         return -1;
     }

     MessageHeader* header = (MessageHeader*)message;
     if (header && header->username[0] != '\0') {
         safe_strncpy(client_conn->username, header->username, MAX_USERNAME_LEN);
         if (!client_conn->authenticated) {
             client_conn->authenticated = true;
             log_debug("Client authenticated: %s", client_conn->username);
         }
     }

     int result = server_route_request(client_conn->socket_fd, type, message);

     free(message);

     return result;
 }

 void server_set_port(int port) {
     pthread_mutex_lock(&server_state_local.server_lock);
     server_state_local.port = port;
     pthread_mutex_unlock(&server_state_local.server_lock);
 }

 int server_get_port(void) {
     return server_state_local.port;
 }

 void server_set_max_connections(int max) {
     pthread_mutex_lock(&server_state_local.server_lock);
     server_state_local.max_connections = MIN(max, MAX_CLIENTS);
     pthread_mutex_unlock(&server_state_local.server_lock);
 }

 int server_get_max_connections(void) {
     return server_state_local.max_connections;
 }

 void server_set_connection_logging(bool enabled) {
     pthread_mutex_lock(&server_state_local.server_lock);
     server_state_local.connection_logging_enabled = enabled;
     pthread_mutex_unlock(&server_state_local.server_lock);
 }

 void server_set_connection_timeout(int timeout_seconds) {
     pthread_mutex_lock(&server_state_local.server_lock);
     server_state_local.connection_timeout = timeout_seconds;
     pthread_mutex_unlock(&server_state_local.server_lock);
 }

 NetworkStats* server_get_stats(void) {
     return &g_server_stats;
 }

 void server_reset_stats(void) {
     pthread_mutex_lock(&g_stats_lock);

     time_t start_time = g_server_stats.server_start_time;
     memset(&g_server_stats, 0, sizeof(NetworkStats));
     g_server_stats.server_start_time = start_time;

     pthread_mutex_unlock(&g_stats_lock);
 }

 void server_print_stats(void) {
     pthread_mutex_lock(&g_stats_lock);

     log_info("=== Server Statistics ===");
     log_info("Total Connections: %lu", g_server_stats.total_connections);
     log_info("Active Connections: %lu", g_server_stats.active_connections);
     log_info("Requests Processed: %lu", g_server_stats.requests_processed);
     log_info("Requests Failed: %lu", g_server_stats.requests_failed);
     log_info("Bytes Sent: %lu", g_server_stats.bytes_sent);
     log_info("Bytes Received: %lu", g_server_stats.bytes_received);

     if (g_server_stats.server_start_time > 0) {
         time_t uptime = time(NULL) - g_server_stats.server_start_time;
         log_info("Uptime: %ld seconds (%.2f hours)",
                 uptime, uptime / 3600.0);
     }

     if (g_server_stats.last_connection > 0) {
         char time_str[64];
         strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S",
                 localtime(&g_server_stats.last_connection));
         log_info("Last Connection: %s", time_str);
     }

     pthread_mutex_unlock(&g_stats_lock);
 }

 int server_get_client_info(int client_fd, char* ip, size_t ip_size, int* port) {
     struct sockaddr_in addr;
     socklen_t addr_len = sizeof(addr);

     if (getpeername(client_fd, (struct sockaddr*)&addr, &addr_len) < 0) {
         return -1;
     }

     if (ip) {
         inet_ntop(AF_INET, &addr.sin_addr, ip, ip_size);
     }

     if (port) {
         *port = ntohs(addr.sin_port);
     }

     return 0;
 }

 void server_broadcast(const void* message, MessageType type) {
     if (!message) {
         return;
     }

     pthread_mutex_lock(&g_connections_lock);

     int sent = 0;
     for (int i = 0; i < MAX_CLIENTS; i++) {
         if (g_client_connections[i].socket_fd >= 0) {
             if (send_message(g_client_connections[i].socket_fd, message, type) >= 0) {
                 sent++;
             }
         }
     }

     pthread_mutex_unlock(&g_connections_lock);

     log_debug("Broadcast sent to %d clients", sent);
 }

 int server_send_to_client(int client_fd, const void* message, MessageType type) {
     if (!message || client_fd < 0) {
         return -1;
     }

     return send_message(client_fd, message, type);
 }

 void server_kick_client(int client_fd, const char* reason) {
     log_info("Kicking client fd=%d: %s", client_fd, reason ? reason : "no reason");

     ResponseMsg msg;
     memset(&msg, 0, sizeof(ResponseMsg));
     init_message_header(&msg.header, MSG_DISCONNECT, "system");
     msg.status = STATUS_FORBIDDEN;
     safe_strncpy(msg.message, reason ? reason : "Disconnected by server",
                 sizeof(msg.message));

     send_message(client_fd, &msg, MSG_DISCONNECT);

     server_disconnect_client(client_fd);
 }
