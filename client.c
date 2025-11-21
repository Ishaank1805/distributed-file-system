#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <errno.h>
#include <ctype.h>
#include <stdbool.h>
#include <sys/socket.h>

#define NM_DEFAULT_IP "127.0.0.1"
#define NM_DEFAULT_PORT 8081
#define BUFFER_SIZE 65536

typedef struct {
    int nm_sock;
    char username[64];
    char nm_ip[16];
    int nm_port;
} ClientContext;

static bool validate_username(const char* username) {
    if (!username || username[0] == '\0') {
        printf("✗ Username cannot be empty\n");
        return false;
    }

    size_t len = strlen(username);
    if (len < 2) {
        printf("✗ Username must be at least 2 characters long\n");
        return false;
    }

    if (len >= 64) {
        printf("✗ Username must be less than 64 characters\n");
        return false;
    }

    if (!isalpha(username[0])) {
        printf("✗ Username must start with a letter\n");
        return false;
    }

    for (size_t i = 0; i < len; i++) {
        char c = username[i];

        if (!isalnum(c) && c != '_') {
            printf("✗ Username can only contain letters, numbers, and underscores\n");
            return false;
        }
    }

    return true;
}

static int read_line(int sock, char *buf, size_t buflen) {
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

static int connect_to_nm(ClientContext* ctx) {
    ctx->nm_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (ctx->nm_sock < 0) {
        perror("socket");
        return -1;
    }

    int flag = 1;
    setsockopt(ctx->nm_sock, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag));

    struct timeval tv;
    tv.tv_sec = 30;
    tv.tv_usec = 0;
    setsockopt(ctx->nm_sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(ctx->nm_sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    struct sockaddr_in nm_addr;
    memset(&nm_addr, 0, sizeof(nm_addr));
    nm_addr.sin_family = AF_INET;
    nm_addr.sin_port = htons(ctx->nm_port);
    inet_pton(AF_INET, ctx->nm_ip, &nm_addr.sin_addr);

    if (connect(ctx->nm_sock, (struct sockaddr*)&nm_addr, sizeof(nm_addr)) < 0) {
        perror("connect to NM");
        close(ctx->nm_sock);
        return -1;
    }

    struct sockaddr_in local_addr;
    socklen_t addr_len = sizeof(local_addr);
    if (getsockname(ctx->nm_sock, (struct sockaddr*)&local_addr, &addr_len) < 0) {
        perror("getsockname");
        close(ctx->nm_sock);
        return -1;
    }

    char client_ip[16];
    inet_ntop(AF_INET, &local_addr.sin_addr, client_ip, sizeof(client_ip));
    int client_nm_port = ntohs(local_addr.sin_port);
    int client_ss_port = client_nm_port + 1000;

    dprintf(ctx->nm_sock, "HELLO CLIENT %s %s %d %d\n", 
            ctx->username, client_ip, client_nm_port, client_ss_port);

    char response[1024];
    if (read_line(ctx->nm_sock, response, sizeof(response)) <= 0) {
        printf("Failed to receive welcome from NM\n");
        close(ctx->nm_sock);
        return -1;
    }

    if (strstr(response, "WELCOME")) {
        printf("✓ Connected to Name Server as '%s'\n", ctx->username);
        return 0;
    }

    printf("Unexpected response: %s\n", response);
    close(ctx->nm_sock);
    return -1;
}

static int connect_to_ss(const char* ip, int port) {
    int ss_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (ss_sock < 0) return -1;

    struct timeval tv;
    tv.tv_sec = 10;
    tv.tv_usec = 0;
    setsockopt(ss_sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(ss_sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    struct sockaddr_in ss_addr;
    memset(&ss_addr, 0, sizeof(ss_addr));
    ss_addr.sin_family = AF_INET;
    ss_addr.sin_port = htons(port);
    inet_pton(AF_INET, ip, &ss_addr.sin_addr);

    if (connect(ss_sock, (struct sockaddr*)&ss_addr, sizeof(ss_addr)) < 0) {
        close(ss_sock);
        return -1;
    }

    return ss_sock;
}

static void handle_read(ClientContext* ctx, const char* filename) {
    dprintf(ctx->nm_sock, "READ %s\n", filename);

    char response[1024];
    if (read_line(ctx->nm_sock, response, sizeof(response)) <= 0) {
        printf("Error: No response from NM\n");
        return;
    }

    if (strncmp(response, "OK CONNECT", 10) == 0) {
        char ss_ip[64];
        int ss_port;
        if (sscanf(response + 11, "%63s %d", ss_ip, &ss_port) == 2) {
            printf("Connecting to Storage Server %s:%d...\n", ss_ip, ss_port);

            int ss_sock = connect_to_ss(ss_ip, ss_port);
            if (ss_sock < 0) {
                printf("Error: Cannot connect to storage server\n");
                return;
            }

            dprintf(ss_sock, "READ %s %s\n", filename, ctx->username);

            printf("\n--- File Content ---\n");

            char buf[BUFFER_SIZE];
            int total = 0;

            while (1) {
                ssize_t n = recv(ss_sock, buf, sizeof(buf) - 1, 0);
                if (n <= 0) {
                    if (n == 0) {
                        printf("\nWarning: Connection closed without STOP packet\n");
                    }
                    break;
                }

                buf[n] = '\0';

                char* stop_marker = strstr(buf, "\nSTOP\n");
                if (stop_marker) {

                    *stop_marker = '\0';
                    printf("%s", buf);
                    total += (stop_marker - buf);
                    break;
                }

                if (strncmp(buf, "ERR", 3) == 0) {
                    printf("%s", buf);
                    if (strstr(buf, "STOP\n")) {
                        break;
                    }
                }

                printf("%s", buf);
                total += n;
            }

            printf("\n--- End of File (%d bytes) ---\n", total);
            close(ss_sock);
        }
    } else if (strncmp(response, "ERR", 3) == 0) {
        printf("%s\n", response);
    } else {
        printf("Unexpected response: %s\n", response);
    }
}

static void handle_write(ClientContext* ctx, const char* filename, int sentence_num) {
    dprintf(ctx->nm_sock, "WRITE %s %d\n", filename, sentence_num);

    char response[1024];
    if (read_line(ctx->nm_sock, response, sizeof(response)) <= 0) {
        printf("Error: No response from NM\n");
        return;
    }

    if (strncmp(response, "OK CONNECT", 10) == 0) {
        char ss_ip[64];
        int ss_port;
        if (sscanf(response + 11, "%63s %d", ss_ip, &ss_port) == 2) {
            printf("Connecting to Storage Server %s:%d...\n", ss_ip, ss_port);

            int ss_sock = connect_to_ss(ss_ip, ss_port);
            if (ss_sock < 0) {
                printf("Error: Cannot connect to storage server\n");
                return;
            }

            dprintf(ss_sock, "WRITE %s %d %s\n", filename, sentence_num, ctx->username);

            if (read_line(ss_sock, response, sizeof(response)) <= 0) {
                printf("Error: No response from SS\n");
                close(ss_sock);
                return;
            }

            if (strstr(response, "session")) {
                printf("%s\n", response);
                printf("Enter word updates (format: <word_index> <content>)\n");
                printf("Type 'ETIRW' when done:\n");

                char input[1024];
                while (fgets(input, sizeof(input), stdin)) {
                    input[strcspn(input, "\n")] = 0;

                    if (strcmp(input, "ETIRW") == 0) {
                        dprintf(ss_sock, "RELEASE %s %d %s\n", filename, sentence_num, ctx->username);
                        if (read_line(ss_sock, response, sizeof(response)) > 0) {
                            printf("%s\n", response);
                        }
                        break;
                    }

                    int word_idx;
                    char content[512];
                    if (sscanf(input, "%d %511[^\n]", &word_idx, content) == 2) {

                        dprintf(ss_sock, "UPDATE %s %d %d %s %s\n", 
                               filename, sentence_num, word_idx, content, ctx->username);
                        if (read_line(ss_sock, response, sizeof(response)) > 0) {
                            printf("%s\n", response);
                        }
                    } else {
                        printf("Invalid format. Use: <word_index> <content>\n");
                    }
                }
            } else {
                printf("%s\n", response);
            }

            close(ss_sock);
        }
    } else {
        printf("%s\n", response);
    }
}

static void handle_stream(ClientContext* ctx, const char* filename) {
    dprintf(ctx->nm_sock, "STREAM %s\n", filename);

    char response[1024];
    if (read_line(ctx->nm_sock, response, sizeof(response)) <= 0) {
        printf("Error: No response from NM\n");
        return;
    }

    if (strncmp(response, "OK CONNECT", 10) == 0) {
        char ss_ip[64];
        int ss_port;
        if (sscanf(response + 11, "%63s %d", ss_ip, &ss_port) == 2) {
            printf("Streaming from Storage Server %s:%d...\n\n", ss_ip, ss_port);

            int ss_sock = connect_to_ss(ss_ip, ss_port);
            if (ss_sock < 0) {
                printf("Error: Cannot connect to storage server\n");
                return;
            }

            dprintf(ss_sock, "STREAM %s %s\n", filename, ctx->username);

            struct timeval tv;
            tv.tv_sec = 5;
            tv.tv_usec = 0;
            setsockopt(ss_sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

            bool stream_completed = false;
            bool stream_error = false;

            while (1) {
                char buf[BUFFER_SIZE];
                ssize_t n = recv(ss_sock, buf, sizeof(buf) - 1, 0);

                if (n < 0) {

                    printf("\n\n❌ ERROR: Storage Server connection lost during stream\n");
                    printf("Error: %s\n", strerror(errno));
                    stream_error = true;
                    break;
                }

                if (n == 0) {

                    printf("\n[Connection closed by server without STOP packet]\n");
                    stream_error = true;
                    break;
                }

                buf[n] = '\0';

                char* stop_marker = strstr(buf, "\nSTOP\n");
                if (stop_marker) {

                    *stop_marker = '\0';
                    printf("%s", buf);
                    fflush(stdout);
                    stream_completed = true;
                    break;
                }

                if (strncmp(buf, "STOP\n", 5) == 0) {
                    stream_completed = true;
                    break;
                }

                if (strncmp(buf, "ERR", 3) == 0) {
                    printf("%s", buf);
                    if (strstr(buf, "STOP\n")) {
                        stream_error = true;
                        break;
                    }
                }

                printf("%s", buf);
                fflush(stdout);
            }

            if (stream_completed) {
                printf("\n\n--- Stream Complete ---\n");
            } else if (!stream_error) {
                printf("\n\n⚠️  WARNING: Stream ended without STOP packet\n");
            }

            close(ss_sock);
        }
    } else {
        printf("%s\n", response);
    }
}

static void handle_undo(ClientContext* ctx, const char* filename) {
    dprintf(ctx->nm_sock, "UNDO %s\n", filename);

    char response[1024];
    if (read_line(ctx->nm_sock, response, sizeof(response)) <= 0) {
        printf("Error: No response from NM\n");
        return;
    }

    if (strncmp(response, "OK CONNECT", 10) == 0) {
        char ss_ip[64];
        int ss_port;
        if (sscanf(response + 11, "%63s %d", ss_ip, &ss_port) == 2) {
            int ss_sock = connect_to_ss(ss_ip, ss_port);
            if (ss_sock < 0) {
                printf("Error: Cannot connect to storage server\n");
                return;
            }

            dprintf(ss_sock, "UNDO %s %s\n", filename, ctx->username);

            char buf[BUFFER_SIZE];
            ssize_t n = recv(ss_sock, buf, sizeof(buf) - 1, 0);
            if (n > 0) {
                buf[n] = '\0';
                printf("%s\n", buf);
            }

            close(ss_sock);
        }
    } else {
        printf("%s\n", response);
    }
}

static void handle_checkpoint(ClientContext* ctx, const char* filename, const char* tag) {
    dprintf(ctx->nm_sock, "CHECKPOINT %s %s\n", filename, tag);

    char response[1024];
    if (read_line(ctx->nm_sock, response, sizeof(response)) <= 0) {
        printf("Error: No response from NM\n");
        return;
    }

    if (strncmp(response, "OK CONNECT", 10) == 0) {
        char ss_ip[64];
        int ss_port;
        if (sscanf(response + 11, "%63s %d", ss_ip, &ss_port) == 2) {
            int ss_sock = connect_to_ss(ss_ip, ss_port);
            if (ss_sock < 0) {
                printf("Error: Cannot connect to storage server\n");
                return;
            }

            dprintf(ss_sock, "CHECKPOINT CREATE %s %s %s\n", filename, tag, ctx->username);

            char buf[BUFFER_SIZE];
            ssize_t n = recv(ss_sock, buf, sizeof(buf) - 1, 0);
            if (n > 0) {
                buf[n] = '\0';
                printf("%s\n", buf);
            }

            close(ss_sock);
        }
    } else {
        printf("%s\n", response);
    }
}

static void handle_viewcheckpoint(ClientContext* ctx, const char* filename, const char* tag) {
    dprintf(ctx->nm_sock, "VIEWCHECKPOINT %s %s\n", filename, tag);

    char response[1024];
    if (read_line(ctx->nm_sock, response, sizeof(response)) <= 0) {
        printf("Error: No response from NM\n");
        return;
    }

    if (strncmp(response, "OK CONNECT", 10) == 0) {
        char ss_ip[64];
        int ss_port;
        if (sscanf(response + 11, "%63s %d", ss_ip, &ss_port) == 2) {
            int ss_sock = connect_to_ss(ss_ip, ss_port);
            if (ss_sock < 0) {
                printf("Error: Cannot connect to storage server\n");
                return;
            }

            dprintf(ss_sock, "CHECKPOINT VIEW %s %s %s\n", filename, tag, ctx->username);

            char buf[BUFFER_SIZE];
            int total = 0;
            while (total < BUFFER_SIZE - 1) {
                ssize_t n = recv(ss_sock, buf + total, BUFFER_SIZE - total - 1, 0);
                if (n <= 0) break;
                total += n;
            }
            if (total > 0) {
                buf[total] = '\0';
                printf("%s\n", buf);
            }

            close(ss_sock);
        }
    } else {
        printf("%s\n", response);
    }
}

static void handle_revert(ClientContext* ctx, const char* filename, const char* tag) {
    dprintf(ctx->nm_sock, "REVERT %s %s\n", filename, tag);

    char response[1024];
    if (read_line(ctx->nm_sock, response, sizeof(response)) <= 0) {
        printf("Error: No response from NM\n");
        return;
    }

    if (strncmp(response, "OK CONNECT", 10) == 0) {
        char ss_ip[64];
        int ss_port;
        if (sscanf(response + 11, "%63s %d", ss_ip, &ss_port) == 2) {
            int ss_sock = connect_to_ss(ss_ip, ss_port);
            if (ss_sock < 0) {
                printf("Error: Cannot connect to storage server\n");
                return;
            }

            dprintf(ss_sock, "CHECKPOINT REVERT %s %s %s\n", filename, tag, ctx->username);

            char buf[BUFFER_SIZE];
            ssize_t n = recv(ss_sock, buf, sizeof(buf) - 1, 0);
            if (n > 0) {
                buf[n] = '\0';
                printf("%s\n", buf);
            }

            close(ss_sock);
        }
    } else {
        printf("%s\n", response);
    }
}

static void handle_listcheckpoints(ClientContext* ctx, const char* filename) {
    dprintf(ctx->nm_sock, "LISTCHECKPOINTS %s\n", filename);

    char response[1024];
    if (read_line(ctx->nm_sock, response, sizeof(response)) <= 0) {
        printf("Error: No response from NM\n");
        return;
    }

    if (strncmp(response, "OK CONNECT", 10) == 0) {
        char ss_ip[64];
        int ss_port;
        if (sscanf(response + 11, "%63s %d", ss_ip, &ss_port) == 2) {
            int ss_sock = connect_to_ss(ss_ip, ss_port);
            if (ss_sock < 0) {
                printf("Error: Cannot connect to storage server\n");
                return;
            }

            dprintf(ss_sock, "CHECKPOINT LIST %s %s\n", filename, ctx->username);

            char buf[BUFFER_SIZE];
            int total = 0;
            while (total < BUFFER_SIZE - 1) {
                ssize_t n = recv(ss_sock, buf + total, BUFFER_SIZE - total - 1, 0);
                if (n <= 0) break;
                total += n;
            }
            if (total > 0) {
                buf[total] = '\0';
                printf("%s\n", buf);
            }

            close(ss_sock);
        }
    } else {
        printf("%s\n", response);
    }
}

static void handle_nm_command(ClientContext* ctx, const char* command) {

    char cmd_buf[2048];
    int len = snprintf(cmd_buf, sizeof(cmd_buf), "%s\n", command);
    ssize_t sent = send(ctx->nm_sock, cmd_buf, len, 0);

    if (sent < 0) {
        perror("send failed");
        return;
    }

    char buf[BUFFER_SIZE];
    int total = 0;
    int timeout_count = 0;

    while ((size_t)total < sizeof(buf) - 1) {
        ssize_t n = recv(ctx->nm_sock, buf + total, sizeof(buf) - total - 1, 0);
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {

                if (total > 0) {
                    break;
                }

                timeout_count++;
                if (timeout_count > 2) {
                    printf("Error: Command timed out (no response from server)\n");
                    return;
                }
                continue;
            }
            perror("recv error");
            return;
        }
        if (n == 0) {

            if (total == 0) {
                printf("Error: Connection closed by server\n");
                return;
            }
            break;
        }
        total += n;
        buf[total] = '\0';

        if (strstr(buf, "END\n") || strstr(buf, "BYE\n")) {
            break;
        }
    }

    if (total > 0) {
        buf[total] = '\0';

        char *end_marker = strstr(buf, "END\n");
        if (end_marker) *end_marker = '\0';

        char *bye_marker = strstr(buf, "BYE\n");
        if (bye_marker) *bye_marker = '\0';

        size_t len = strlen(buf);
        if (len > 0) {
            printf("%s", buf);
            if (buf[len-1] != '\n') printf("\n");
        }

    }
}

static void interactive_mode(ClientContext* ctx) {
    printf("\n╔══════════════════════════════════════════════════════════╗\n");
    printf("║              Interactive Docs++ Client                  ║\n");
    printf("║  Type 'HELP' for commands, 'QUIT' to exit               ║\n");
    printf("╚══════════════════════════════════════════════════════════╝\n\n");

    char line[1024];
    while (1) {
        printf("%s> ", ctx->username);
        fflush(stdout);

        if (!fgets(line, sizeof(line), stdin)) {
            break;
        }

        line[strcspn(line, "\n")] = 0;
        if (strlen(line) == 0) continue;

        if (strcmp(line, "HELP") == 0) {
            printf("\nAvailable Commands:\n");
            printf("  VIEW [-a] [-l]          - List files\n");
            printf("  CREATE <filename>       - Create new file\n");
            printf("  DELETE <filename>       - Delete file\n");
            printf("  READ <filename>         - Read file content\n");
            printf("  WRITE <file> <sent#>    - Edit sentence\n");
            printf("  STREAM <filename>       - Stream file word-by-word\n");
            printf("  UNDO <filename>         - Undo last change\n");
            printf("  INFO <filename>         - Show file details\n");
            printf("  LIST                    - List users\n");
            printf("  ADDACCESS -R/-W <file> <user> - Grant access\n");
            printf("  REMACCESS <file> <user> - Remove access\n");
            printf("  EXEC <filename>         - Execute file as commands\n");
            printf("  CHECKPOINT <file> <tag> - Create checkpoint\n");
            printf("  VIEWCHECKPOINT <file> <tag> - View checkpoint\n");
            printf("  REVERT <file> <tag>     - Revert to checkpoint\n");
            printf("  LISTCHECKPOINTS <file>  - List all checkpoints\n");
            printf("  CREATEFOLDER <folder>   - Create new folder\n");
            printf("  VIEWFOLDER <folder>     - View folder contents\n");
            printf("  MOVE <file> <folder>    - Move file to folder\n");
            printf("  REQUESTACCESS -R/-W <file> [msg] - Request file access\n");
            printf("  VIEWREQUESTS            - View pending requests (owners)\n");
            printf("  MYREQUESTS              - View your access requests\n");
            printf("  APPROVEREQUEST <id>     - Approve access request\n");
            printf("  REJECTREQUEST <id> [msg] - Reject access request\n");
            printf("  CANCELREQUEST <id>      - Cancel your pending request\n");
            printf("  QUIT                    - Exit\n\n");
            continue;
        }

        if (strcmp(line, "QUIT") == 0) {
            dprintf(ctx->nm_sock, "QUIT\n");
            printf("Goodbye!\n");
            break;
        }

        if (strncmp(line, "READ", 4) == 0) {
            char filename[256];
            if (line[4]!=' ') {
                printf("Usage: READ <filename>\n");
            } else if (sscanf(line + 5, "%255s", filename) == 1) {
                handle_read(ctx, filename);
            } else {
                printf("Usage: READ <filename>\n");
            }
        } else if (strncmp(line, "WRITE", 5) == 0) {
            char filename[256];
            int sentence_num;
            if (line[5]!=' ') {
                printf("Usage: WRITE <filename> <sentence_number>\n");
            } else if (sscanf(line + 6, "%255s %d", filename, &sentence_num) == 2) {
                handle_write(ctx, filename, sentence_num);
            } else {
                printf("Usage: WRITE <filename> <sentence_number>\n");
            }
        } else if (strncmp(line, "STREAM", 6) == 0) {
            char filename[256];
            if (line[6]!=' ') {
                printf("Usage: STREAM <filename>\n");
            } else if (sscanf(line + 7, "%255s", filename) == 1) {
                handle_stream(ctx, filename);
            } else {
                printf("Usage: STREAM <filename>\n");
            }
        } else if (strncmp(line, "UNDO", 4) == 0) {
            char filename[256];
            if (line[4]!=' ') {
                printf("Usage: UNDO <filename>\n");
            } else if (sscanf(line + 5, "%255s", filename) == 1) {
                handle_undo(ctx, filename);
            } else {
                printf("Usage: UNDO <filename>\n");
            }
        } else if (strncmp(line, "CHECKPOINT", 10) == 0) {
            char filename[256], tag[128];
            if (line[10]!=' ') {
                printf("Usage: CHECKPOINT <filename> <tag>\n");
            } else if (sscanf(line + 11, "%255s %127s", filename, tag) == 2) {
                handle_checkpoint(ctx, filename, tag);
            } else {
                printf("Usage: CHECKPOINT <filename> <tag>\n");
            }
        } else if (strncmp(line, "VIEWCHECKPOINT", 14) == 0) {
            char filename[256], tag[128];
            if (line[14]!=' ') {
                printf("Usage: VIEWCHECKPOINT <filename> <tag>\n");
            } else if (sscanf(line + 15, "%255s %127s", filename, tag) == 2) {
                handle_viewcheckpoint(ctx, filename, tag);
            } else {
                printf("Usage: VIEWCHECKPOINT <filename> <tag>\n");
            }
        } else if (strncmp(line, "REVERT", 6) == 0) {
            char filename[256], tag[128];
            if (line[6]!=' ') {
                printf("Usage: REVERT <filename> <tag>\n");
            } else if (sscanf(line + 7, "%255s %127s", filename, tag) == 2) {
                handle_revert(ctx, filename, tag);
            } else {
                printf("Usage: REVERT <filename> <tag>\n");
            }
        } else if (strncmp(line, "LISTCHECKPOINTS", 15) == 0) {
            char filename[256];
            if (line[15]!=' ') {
                printf("Usage: LISTCHECKPOINTS <filename>\n");
            } else if (sscanf(line + 16, "%255s", filename) == 1) {
                handle_listcheckpoints(ctx, filename);
            } else {
                printf("Usage: LISTCHECKPOINTS <filename>\n");
            }
        } else if (strncmp(line, "CREATEFOLDER", 12) == 0) {
            char foldername[256];
            if (line[12]!=' ') {
                printf("Usage: CREATEFOLDER <foldername>\n");
            } else if (sscanf(line + 13, "%255s", foldername) == 1) {
                handle_nm_command(ctx, line);
            } else {
                printf("Usage: CREATEFOLDER <foldername>\n");
            }
        } else if (strncmp(line, "VIEWFOLDER", 10) == 0) {
            char foldername[256];
            if (line[10]!=' ') {
                printf("Usage: VIEWFOLDER <foldername>\n");
            } else if (sscanf(line + 11, "%255s", foldername) == 1) {
                handle_nm_command(ctx, line);
            } else {
                printf("Usage: VIEWFOLDER <foldername>\n");
            }
        } else if (strncmp(line, "MOVE", 4) == 0) {
            char filename[256], folder[256];
            if (line[4]!=' ') {
                printf("Usage: MOVE <filename> <foldername>\n");
            } else if (sscanf(line + 5, "%255s %255s", filename, folder) == 2) {
                handle_nm_command(ctx, line);
            } else {
                printf("Usage: MOVE <filename> <foldername>\n");
            }
        } else if (strncmp(line, "REQUESTACCESS", 13) == 0) {
            char flag[8], filename[256], message[512] = "";
            if (line[13]!=' ') {
                printf("Usage: REQUESTACCESS -R/-W <filename> [message]\n");
            } else if (sscanf(line + 14, "%7s %255s %511[^\n]", flag, filename, message) >= 2) {
                handle_nm_command(ctx, line);
            } else {
                printf("Usage: REQUESTACCESS -R/-W <filename> [message]\n");
            }
        } else if (strcmp(line, "VIEWREQUESTS") == 0) {
            handle_nm_command(ctx, line);
        } else if (strcmp(line, "MYREQUESTS") == 0) {
            handle_nm_command(ctx, line);
        } else if (strncmp(line, "APPROVEREQUEST", 14) == 0) {
            int request_id;
            if (line[14]!=' ') {
                printf("Usage: APPROVEREQUEST <request_id>\n");
            } else if (sscanf(line + 15, "%d", &request_id) == 1) {
                handle_nm_command(ctx, line);
            } else {
                printf("Usage: APPROVEREQUEST <request_id>\n");
            }
        } else if (strncmp(line, "REJECTREQUEST", 13) == 0) {
            int request_id;
            char reason[256] = "";
            if (line[13]!=' ') {
                printf("Usage: REJECTREQUEST <request_id> [reason]\n");
            } else if (sscanf(line + 14, "%d %255[^\n]", &request_id, reason) >= 1) {
                handle_nm_command(ctx, line);
            } else {
                printf("Usage: REJECTREQUEST <request_id> [reason]\n");
            }
        } else if (strncmp(line, "CANCELREQUEST", 13) == 0) {
            int request_id;
            if (line[13]!=' ') {
                printf("Usage: CANCELREQUEST <request_id>\n");
            } else if (sscanf(line + 14, "%d", &request_id) == 1) {
                handle_nm_command(ctx, line);
            } else {
                printf("Usage: CANCELREQUEST <request_id>\n");
            }
        } else {
            handle_nm_command(ctx, line);
        }
    }
}

int main(int argc, char* argv[]) {
    ClientContext ctx;
    memset(&ctx, 0, sizeof(ctx));

    strcpy(ctx.nm_ip, NM_DEFAULT_IP);
    ctx.nm_port = NM_DEFAULT_PORT;
    ctx.username[0] = '\0';

    int arg_idx = 1;

    if (argc >= 2 && !strchr(argv[1], '.') && !strchr(argv[1], ':')) {
        strncpy(ctx.username, argv[1], sizeof(ctx.username) - 1);
        arg_idx = 2;
    }

    if (argc >= arg_idx + 1) {
        strncpy(ctx.nm_ip, argv[arg_idx], sizeof(ctx.nm_ip) - 1);
        arg_idx++;
    }

    if (argc >= arg_idx + 1) {
        ctx.nm_port = atoi(argv[arg_idx]);
    }

    printf("\n╔══════════════════════════════════════════════════════════╗\n");
    printf("║                  Docs++ Client v1.0                      ║\n");
    printf("╚══════════════════════════════════════════════════════════╝\n\n");

    if (ctx.username[0] == '\0') {
        printf("Username Requirements:\n");
        printf("  • At least 2 characters long\n");
        printf("  • Start with a letter\n");
        printf("  • Only letters, numbers, and underscores\n\n");

        while (true) {
            printf("Enter username: ");
            fflush(stdout);

            if (!fgets(ctx.username, sizeof(ctx.username), stdin)) {
                fprintf(stderr, "\nFailed to read username\n");
                return 1;
            }

            ctx.username[strcspn(ctx.username, "\n")] = 0;

            if (validate_username(ctx.username)) {
                printf("✓ Username '%s' accepted\n\n", ctx.username);
                break;
            }
            printf("Please try again.\n\n");
        }
    } else {

        if (!validate_username(ctx.username)) {
            fprintf(stderr, "Error: Invalid username '%s'\n", ctx.username);
            fprintf(stderr, "Username must:\n");
            fprintf(stderr, "  • Be at least 2 characters long\n");
            fprintf(stderr, "  • Start with a letter\n");
            fprintf(stderr, "  • Only contain letters, numbers, and underscores\n");
            return 1;
        }
        printf("Using username: %s\n\n", ctx.username);
    }

    printf("Connecting to Name Server at %s:%d...\n", ctx.nm_ip, ctx.nm_port);

    if (connect_to_nm(&ctx) < 0) {
        fprintf(stderr, "Failed to connect to Name Server\n");
        return 1;
    }

    interactive_mode(&ctx);

    close(ctx.nm_sock);
    return 0;
}
