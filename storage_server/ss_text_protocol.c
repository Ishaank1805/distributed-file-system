 #include "ss_common.h"
 #include "ss_logging.h"
 #include "ss_file_ops.h"
 #include "ss_write.h"
 #include "ss_stream.h"
 #include "ss_undo.h"
 #include "ss_checkpoints.h"
 #include "ss_protocol.h"
 #include <ctype.h>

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

 static int handle_text_read(int client_fd, const char* filename, const char* username) {
     log_info("Text protocol READ: %s by %s", filename, username);

     if (!persistence_file_exists(filename)) {
         dprintf(client_fd, "ERR File not found\nSTOP\n");
         return -1;
     }

     size_t size;
     char* content = persistence_read_file(filename, &size);
     if (!content) {
         dprintf(client_fd, "ERR Failed to read file\nSTOP\n");
         return -1;
     }

     ssize_t sent = send(client_fd, content, size, 0);
     free(content);

     if (sent > 0) {

         dprintf(client_fd, "\nSTOP\n");
     }

     log_file_operation("READ", filename, username, true);

     return (sent > 0) ? 0 : -1;
 }

 static int handle_text_write(int client_fd, const char* filename, 
                              int sentence_num, const char* username) {
     log_info("Text protocol WRITE: %s sentence %d by %s", filename, sentence_num, username);

     WriteLockRequest req;
     memset(&req, 0, sizeof(req));
     init_message_header(&req.header, MSG_CLIENT_WRITE_LOCK, username);
     safe_strncpy(req.filename, filename, MAX_FILENAME_LEN);
     req.sentence_num = sentence_num;
     req.timeout_seconds = LOCK_TIMEOUT_SECONDS;

     int session_id = write_ops_acquire_lock(client_fd, filename, sentence_num, 
                                            username, LOCK_TIMEOUT_SECONDS);

     if (session_id < 0) {
         if (write_ops_is_sentence_locked(filename, sentence_num)) {
             const char* owner = write_ops_get_lock_owner(filename, sentence_num);
             dprintf(client_fd, "ERR Sentence locked by %s\nSTOP\n", owner ? owner : "another user");
         } else {
             dprintf(client_fd, "ERR Failed to acquire lock\nSTOP\n");
         }
         return -1;
     }

     dprintf(client_fd, "OK Sentence locked (session: %d)\nSTOP\n", session_id);

     return 0;
 }

 static int handle_text_update(int client_fd, const char* filename, int sentence_num,
                               int word_idx, const char* content, const char* username) {
     log_debug("Text protocol UPDATE: %s[%d][%d] = '%s' by %s", 
              filename, sentence_num, word_idx, content, username);

     WriteUpdateRequest req;
     memset(&req, 0, sizeof(req));
     init_message_header(&req.header, MSG_CLIENT_WRITE_UPDATE, username);
     safe_strncpy(req.filename, filename, MAX_FILENAME_LEN);
     req.sentence_num = sentence_num;
     req.word_index = word_idx;
     safe_strncpy(req.content, content, MAX_WORD_LEN);

     int result = handle_write_update(client_fd, &req);

     if (result >= 0) {

         dprintf(client_fd, "STOP\n");
         return 0;
     }

     dprintf(client_fd, "STOP\n");
     return -1;
 }

 static int handle_text_release(int client_fd, const char* filename, 
                                int sentence_num, const char* username) {
     log_info("Text protocol RELEASE: %s sentence %d by %s", filename, sentence_num, username);

     WriteReleaseRequest req;
     memset(&req, 0, sizeof(req));
     init_message_header(&req.header, MSG_CLIENT_WRITE_RELEASE, username);
     safe_strncpy(req.filename, filename, MAX_FILENAME_LEN);
     req.sentence_num = sentence_num;

     int result = handle_write_release(client_fd, &req);

     if (result >= 0) {

         dprintf(client_fd, "STOP\n");
         return 0;
     }

     dprintf(client_fd, "STOP\n");
     return -1;
 }

 static int handle_text_stream(int client_fd, const char* filename, const char* username) {
     log_info("Text protocol STREAM: %s by %s", filename, username);

     if (!persistence_file_exists(filename)) {
         dprintf(client_fd, "ERR File not found\nSTOP\n");
         return -1;
     }

     size_t size;
     char* content = persistence_read_file(filename, &size);
     if (!content) {
         dprintf(client_fd, "ERR Failed to read file\nSTOP\n");
         return -1;
     }

     if (size == 0 || strlen(content) == 0) {
         free(content);
         dprintf(client_fd, "STOP\n");
         log_file_operation("STREAM", filename, username, true);
         return 0;
     }

     int word_count = count_words(content);
     if (word_count == 0) {
         free(content);
         dprintf(client_fd, "STOP\n");
         return 0;
     }

     char* word = strtok(content, " \t\n\r");
     int count = 0;
     while (word != NULL) {

         dprintf(client_fd, "%s ", word);
         fflush(fdopen(dup(client_fd), "w"));

         usleep(100000);

         count++;
         word = strtok(NULL, " \t\n\r");
     }

     free(content);

     dprintf(client_fd, "\nSTOP\n");
     log_file_operation("STREAM", filename, username, true);

     return 0;
 }

 static int handle_text_undo(int client_fd, const char* filename, const char* username) {
     log_info("Text protocol UNDO: %s by %s", filename, username);

     UndoRequest req;
     memset(&req, 0, sizeof(req));
     init_message_header(&req.header, MSG_CLIENT_UNDO, username);
     safe_strncpy(req.filename, filename, MAX_FILENAME_LEN);

     int result = handle_undo(client_fd, &req);

     if (result >= 0) {

         return 0;
     }

     return -1;
 }

static int handle_text_sync_to(int client_fd, const char* target_ip, int target_port) {
    log_info("Text protocol SYNC_TO: target=%s:%d", target_ip, target_port);

    int file_count = 0;
    char** files = persistence_list_files(&file_count);

    if (!files || file_count == 0) {
        dprintf(client_fd, "OK Synced 0 files (no files to sync)\nSTOP\n");
        log_info("SYNC_TO: No files to sync");
        return 0;
    }

    log_info("SYNC_TO: Syncing %d files to %s:%d", file_count, target_ip, target_port);

    int synced = 0;
    int failed = 0;

    for (int i = 0; i < file_count; i++) {
        char* filename = files[i];

        size_t content_size;
        char* content = persistence_read_file(filename, &content_size);

        if (!content) {
            log_error("SYNC_TO: Failed to read %s", filename);
            failed++;
            free(files[i]);
            continue;
        }

        FileMetadata metadata;
        char owner[64] = "system";
        if (persistence_load_metadata(filename, &metadata) == ERR_SUCCESS) {
            snprintf(owner, sizeof(owner), "%s", metadata.owner);
        }

        log_info("SYNC_TO: Replicating %s to %s:%d (owner: %s)", 
                filename, target_ip, target_port, owner);

        int target_sock = socket(AF_INET, SOCK_STREAM, 0);
        if (target_sock < 0) {
            free(content);
            failed++;
            free(files[i]);
            continue;
        }

        struct sockaddr_in target_addr;
        memset(&target_addr, 0, sizeof(target_addr));
        target_addr.sin_family = AF_INET;
        target_addr.sin_port = htons(target_port);

        if (inet_pton(AF_INET, target_ip, &target_addr.sin_addr) <= 0) {
            close(target_sock);
            free(content);
            failed++;
            free(files[i]);
            continue;
        }

        if (connect(target_sock, (struct sockaddr*)&target_addr, sizeof(target_addr)) < 0) {
            log_error("SYNC_TO: Cannot connect to target %s:%d: %s", 
                     target_ip, target_port, strerror(errno));
            close(target_sock);
            free(content);
            failed++;
            free(files[i]);
            continue;
        }

        dprintf(target_sock, "CREATE %s %s\n", filename, owner);

        char resp[256];
        recv(target_sock, resp, sizeof(resp) - 1, 0);

        close(target_sock);
        free(content);
        synced++;

        log_info("SYNC_TO: Synced %s (%d/%d)", filename, i+1, file_count);
        free(files[i]);
    }

    free(files);

    log_info("SYNC_TO complete: %d synced, %d failed", synced, failed);
    dprintf(client_fd, "OK Synced %d files\nSTOP\n", synced);

    return 0;
}

 int try_handle_text_protocol(int client_fd) {
     char line[2048];

     struct timeval tv;
     tv.tv_sec = 0;
     tv.tv_usec = 100000;
     setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

     int r = read_text_line(client_fd, line, sizeof(line));

     tv.tv_sec = 10;
     tv.tv_usec = 0;
     setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

     if (r <= 0) {
         return 0;
     }

     if (line[0] == '\0') {
         return 0;
     }

     if (!isalpha(line[0])) {
         return 0;
     }

     log_debug("Received text command: %s", line);

     char cmd[32];
     if (sscanf(line, "%31s", cmd) < 1) {
         return 0;
     }

     char filename[256], username[64];
     safe_strncpy(username, "anonymous", sizeof(username));

     if (strcasecmp(cmd, "READ") == 0) {

         if (sscanf(line, "%31s %255s %63s", cmd, filename, username) >= 2) {
             handle_text_read(client_fd, filename, username);
             return 1;
         }

     } else if (strcasecmp(cmd, "WRITE") == 0) {

         int sentence_num;
         if (sscanf(line, "%31s %255s %d %63s", cmd, filename, &sentence_num, username) == 4) {
             log_info("WRITE: file=%s, sentence=%d, user=%s", filename, sentence_num, username);
             handle_text_write(client_fd, filename, sentence_num, username);
             return 1;
         } else {
             log_warning("WRITE command parse failed");
             dprintf(client_fd, "ERR Invalid WRITE syntax\nSTOP\n");
             return 1;
         }

     } else if (strcasecmp(cmd, "UPDATE") == 0) {

         int sentence_num, word_idx;
         char content[512];
         int parsed = sscanf(line, "%31s %255s %d %d %511[^\n]", cmd, filename, 
                   &sentence_num, &word_idx, content);
         log_debug("UPDATE parse: line='%s', parsed=%d, content='%s'", line, parsed, parsed >= 5 ? content : "NONE");
         if (parsed >= 4) {

             char* last_space = strrchr(content, ' ');
             if (last_space) {
                 log_debug("Found space in content, extracting username from '%s'", content);
                 snprintf(username, sizeof(username), "%s", last_space + 1);
                 *last_space = '\0';
                 trim_whitespace(content);
                 log_debug("After extraction: content='%s', username='%s'", content, username);
             } else {
                 log_debug("No space in content='%s', username='%s'", content, username);
             }
             handle_text_update(client_fd, filename, sentence_num, word_idx, content, username);
             return 1;
         }

     } else if (strcasecmp(cmd, "RELEASE") == 0) {
             int sentence_num;
             if (sscanf(line, "%31s %255s %d %63s", cmd, filename, &sentence_num, username) == 4) {
                 handle_text_release(client_fd, filename, sentence_num, username);
                 return 1;
             }

         } else if (strcasecmp(cmd, "STREAM") == 0) {

             if (sscanf(line, "%31s %255s %63s", cmd, filename, username) >= 2) {
                 handle_text_stream(client_fd, filename, username);
                 return 1;
             }

         } else if (strcasecmp(cmd, "UNDO") == 0) {

             if (sscanf(line, "%31s %255s %63s", cmd, filename, username) >= 2) {
                 handle_text_undo(client_fd, filename, username);
                 return 1;
             }

         } else if (strcasecmp(cmd, "SYNC_TO") == 0) {

             char target_ip[64];
             int target_port;

             if (sscanf(line, "%31s %63s %d", cmd, target_ip, &target_port) == 3) {
                 handle_text_sync_to(client_fd, target_ip, target_port);
                 return 1;
             } else {
                 dprintf(client_fd, "ERR Invalid SYNC_TO syntax. Usage: SYNC_TO <ip> <port>\nSTOP\n");
                 return 1;
             }
     }

     dprintf(client_fd, "ERR Unknown command\n");
     return 1;
 }
