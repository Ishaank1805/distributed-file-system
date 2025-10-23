#ifndef NM_H
#define NM_H

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <pthread.h>
#include <netinet/in.h>
#include <stdint.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <ctype.h>
#include <stdarg.h>

#define NM_MAX_STORAGE 32
#define NM_MAX_USERS 128
#define MAX_FILENAME_LEN 256
#define MAX_USERNAME_LEN 64
#define NM_LOG_FILE "nameserver.log"
#define NM_METADATA_FILE "metadata.db"
#define MAX_FILES 10000
#define MAX_STORAGE_SERVERS 100
#define MAX_MESSAGE_SIZE 65536
#define MAX_ACL_ENTRIES 64
#define FILE_HASH_SIZE 256

#define ERR_OK 0
#define ERR_UNKNOWN_CMD 1
#define ERR_BAD_HANDSHAKE 2
#define ERR_INTERNAL 3
#define ERR_NOTFOUND 4
#define ERR_EXISTS 5
#define ERR_NOACCESS 6
#define ERR_LOCKED 7
#define ERR_INVALID_INDEX 8

#define ACCESS_NONE 0
#define ACCESS_READ 1
#define ACCESS_WRITE 2

typedef enum {
    MSG_SS_REGISTER = 100,
    MSG_SS_REGISTER_INIT = 105,
    MSG_SS_FILE_CHUNK = 106,
    MSG_SS_REGISTER_COMPLETE = 107,
    MSG_SS_HEARTBEAT = 101,
    MSG_SS_FILE_CREATED = 102,
    MSG_SS_FILE_DELETED = 103,
    MSG_SS_FILE_UPDATED = 104,
    MSG_NM_REGISTER_ACK = 150,
    MSG_NM_READY_FOR_FILES = 155,
    MSG_NM_CHUNK_ACK = 156,
    MSG_NM_REGISTER_FINAL_ACK = 157,
    MSG_NM_CREATE_FILE = 151,
    MSG_NM_DELETE_FILE = 152,
    MSG_NM_GET_FILE_INFO = 153,
    MSG_NM_SHUTDOWN = 154,
    MSG_PING = 400,
    MSG_PONG = 401,
    MSG_UNKNOWN = 999
} MessageType;

typedef enum {
    STATUS_OK = 200,
    STATUS_CREATED = 201,
    STATUS_BAD_REQUEST = 400,
    STATUS_FORBIDDEN = 403,
    STATUS_NOT_FOUND = 404,
    STATUS_CONFLICT = 409,
    STATUS_INTERNAL_ERROR = 500,
    STATUS_SERVICE_UNAVAILABLE = 503
} StatusCode;

typedef struct {
    MessageType type;
    uint32_t message_id;
    uint32_t sequence_num;
    time_t timestamp;
    char username[MAX_USERNAME_LEN];
    uint32_t data_length;
    uint32_t checksum;
} MessageHeader;

typedef struct {
    MessageHeader header;
    int ss_id;
    char ip_address[16];
    int client_port;
    int nm_port;
    int file_count;
    char files[MAX_FILES][MAX_FILENAME_LEN];
} SSRegistrationMsg;

typedef struct {
    MessageHeader header;
    int assigned_ss_id;
    StatusCode status;
    char message[256];
} SSRegistrationAck;

typedef struct {
    MessageHeader header;
    int ss_id;
    int active_connections;
    unsigned long total_operations;
    float cpu_usage;
    float disk_usage;
} HeartbeatMsg;

typedef struct {
    MessageHeader header;
    char filename[MAX_FILENAME_LEN];
    char operation[32];
    char parameters[512];
} FileOperationMsg;

typedef struct StorageServerInfo {
    int id;
    char ip[64];
    int nm_port;
    int client_port;
    int alive;
    time_t registered_at;
    time_t last_heartbeat;
    int file_count;
    char **files;
    pthread_mutex_t lock;
} StorageServerInfo;

typedef struct UserInfo {
    char username[64];
    char client_ip[64];
    int client_nm_port;
    int client_ss_port;
    time_t first_seen;
    time_t last_seen;
    int active_connections;
} UserInfo;

typedef struct ConnInit {
    int sock;
    struct sockaddr_in addr;
    char first_line[1024];
} ConnInit;

extern pthread_mutex_t g_lock;
extern pthread_mutex_t g_log_lock;
extern StorageServerInfo g_servers[NM_MAX_STORAGE];
extern int g_server_count;
extern UserInfo g_users[NM_MAX_USERS];
extern int g_user_count;
extern FILE *g_logfile;
extern volatile int g_shutdown;

void nm_log(const char *fmt, ...);
void nm_log_init(const char *path);
void nm_log_close(void);
int register_storage_server(int sock, const char *line);
int register_user(int sock, const char *username, const char *ip, int nm_port, int ss_port);
int find_user(const char *username);
const char* error_message(int err_code);

void init_message_header(MessageHeader* header, MessageType type, const char* username);
uint32_t calculate_checksum(const void* data, size_t length);
int send_message(int socket_fd, const void* message, MessageType type);
MessageType receive_message(int socket_fd, void** message);
int send_error_response_proto(int socket_fd, StatusCode status, const char* error_message);
int send_success_response_proto(int socket_fd, const char* success_message);

void* client_thread(void* arg);
void* server_thread(void* arg);

int ss_send_command(const char* ss_ip, int ss_port, const char* command, 
                    char* response, size_t response_size);

#endif
