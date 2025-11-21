#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <errno.h>
#include <ctype.h>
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

    struct timeval tv;
    tv.tv_sec = 10;
    tv.tv_usec = 0;
    setsockopt(ctx->nm_sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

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

    dprintf(ctx->nm_sock, "HELLO CLIENT %s\n", ctx->username);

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
                if (n <= 0) break;
                buf[n] = '\0';
                printf("%s", buf);
                total += n;
                if ((size_t)n < sizeof(buf) - 1) break;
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

            char buf[BUFFER_SIZE];
            while (1) {
                ssize_t n = recv(ss_sock, buf, sizeof(buf) - 1, 0);
                if (n <= 0) break;
                buf[n] = '\0';
                printf("%s", buf);
                fflush(stdout);
            }
            printf("\n\n--- Stream Complete ---\n");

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

static void handle_nm_command(ClientContext* ctx, const char* command) {
    dprintf(ctx->nm_sock, "%s\n", command);

    char buf[BUFFER_SIZE];
    int total = 0;

    while (1) {
        ssize_t n = recv(ctx->nm_sock, buf + total, sizeof(buf) - total - 1, 0);
        if (n <= 0) break;
        total += n;
        buf[total] = '\0';

        if (strstr(buf, "END\n") || strstr(buf, "BYE\n")) {
            break;
        }

        if (total > 100 && (strstr(buf, "OK ") || strstr(buf, "ERR "))) {
            break;
        }

        if ((size_t)total >= sizeof(buf) - 1) break;
    }

    if (total > 0) {
        buf[total] = '\0';
        printf("%s", buf);
        if (!strstr(buf, "\n")) printf("\n");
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

        if (!fgets(line, sizeof(line), stdin)) break;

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
            printf("  QUIT                    - Exit\n\n");
            continue;
        }

        if (strcmp(line, "QUIT") == 0) {
            dprintf(ctx->nm_sock, "QUIT\n");
            printf("Goodbye!\n");
            break;
        }

        if (strncmp(line, "READ ", 5) == 0) {
            char filename[256];
            if (sscanf(line + 5, "%255s", filename) == 1) {
                handle_read(ctx, filename);
            } else {
                printf("Usage: READ <filename>\n");
            }
        } else if (strncmp(line, "WRITE ", 6) == 0) {
            char filename[256];
            int sentence_num;
            if (sscanf(line + 6, "%255s %d", filename, &sentence_num) == 2) {
                handle_write(ctx, filename, sentence_num);
            } else {
                printf("Usage: WRITE <filename> <sentence_number>\n");
            }
        } else if (strncmp(line, "STREAM ", 7) == 0) {
            char filename[256];
            if (sscanf(line + 7, "%255s", filename) == 1) {
                handle_stream(ctx, filename);
            } else {
                printf("Usage: STREAM <filename>\n");
            }
        } else if (strncmp(line, "UNDO ", 5) == 0) {
            char filename[256];
            if (sscanf(line + 5, "%255s", filename) == 1) {
                handle_undo(ctx, filename);
            } else {
                printf("Usage: UNDO <filename>\n");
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

    if (argc < 2) {
        printf("Enter username: ");
        fflush(stdout);
        if (!fgets(ctx.username, sizeof(ctx.username), stdin)) {
            fprintf(stderr, "Failed to read username\n");
            return 1;
        }
        ctx.username[strcspn(ctx.username, "\n")] = 0;
    } else {
        strncpy(ctx.username, argv[1], sizeof(ctx.username) - 1);
    }

    if (argc >= 3) {
        strncpy(ctx.nm_ip, argv[2], sizeof(ctx.nm_ip) - 1);
    }

    if (argc >= 4) {
        ctx.nm_port = atoi(argv[3]);
    }

    printf("\n╔══════════════════════════════════════════════════════════╗\n");
    printf("║                  Docs++ Client v1.0                      ║\n");
    printf("╚══════════════════════════════════════════════════════════╝\n\n");
    printf("Connecting to Name Server at %s:%d...\n", ctx.nm_ip, ctx.nm_port);

    if (connect_to_nm(&ctx) < 0) {
        fprintf(stderr, "Failed to connect to Name Server\n");
        return 1;
    }

    interactive_mode(&ctx);

    close(ctx.nm_sock);
    return 0;
}
