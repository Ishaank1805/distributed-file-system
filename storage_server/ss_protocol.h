 #ifndef SS_PROTOCOL_H
 #define SS_PROTOCOL_H

 #include "ss_common.h"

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
    MSG_NM_UPDATE_ACL = 158,

     MSG_CLIENT_READ = 200,
     MSG_CLIENT_WRITE_LOCK = 201,
     MSG_CLIENT_WRITE_UPDATE = 202,
     MSG_CLIENT_WRITE_RELEASE = 203,
     MSG_CLIENT_STREAM = 204,
     MSG_CLIENT_UNDO = 205,
     MSG_CLIENT_CHECKPOINT_CREATE = 206,
     MSG_CLIENT_CHECKPOINT_VIEW = 207,
     MSG_CLIENT_CHECKPOINT_REVERT = 208,
     MSG_CLIENT_CHECKPOINT_LIST = 209,

     MSG_SS_RESPONSE = 250,
     MSG_SS_FILE_CONTENT = 251,
     MSG_SS_STREAM_WORD = 252,
     MSG_SS_STREAM_END = 253,
     MSG_SS_ERROR = 254,

     MSG_REPLICATE_WRITE = 300,
     MSG_REPLICATE_DELETE = 301,
     MSG_REPLICATE_ACK = 302,
     MSG_SYNC_REQUEST = 303,
     MSG_SYNC_RESPONSE = 304,

     MSG_PING = 400,
     MSG_PONG = 401,
     MSG_DISCONNECT = 402,

     MSG_UNKNOWN = 999
 } MessageType;

 typedef enum {

     STATUS_OK = 200,
     STATUS_CREATED = 201,
     STATUS_ACCEPTED = 202,
     STATUS_NO_CONTENT = 204,

     STATUS_BAD_REQUEST = 400,
     STATUS_UNAUTHORIZED = 401,
     STATUS_FORBIDDEN = 403,
     STATUS_NOT_FOUND = 404,
     STATUS_CONFLICT = 409,
     STATUS_GONE = 410,
     STATUS_PRECONDITION_FAILED = 412,
     STATUS_PAYLOAD_TOO_LARGE = 413,
     STATUS_LOCKED = 423,
     STATUS_TOO_MANY_REQUESTS = 429,

     STATUS_INTERNAL_ERROR = 500,
     STATUS_NOT_IMPLEMENTED = 501,
     STATUS_SERVICE_UNAVAILABLE = 503,
     STATUS_TIMEOUT = 504,
     STATUS_INSUFFICIENT_STORAGE = 507,

     STATUS_UNKNOWN = 999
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
     int ss_id;
     char ip_address[16];
     int client_port;
     int nm_port;
     int total_file_count;
 } SSRegistrationInitMsg;

 #define CHUNK_SIZE 100
 typedef struct {
     MessageHeader header;
     int chunk_number;
     int file_count;
     int is_last_chunk;
     char files[CHUNK_SIZE][MAX_FILENAME_LEN];
 } FileListChunkMsg;

 typedef struct {
     MessageHeader header;
     int total_files_sent;
 } SSRegistrationCompleteMsg;

 typedef struct {
     MessageHeader header;
     int expected_file_count;
     StatusCode status;
     char message[256];
 } NMReadyForFilesMsg;

 typedef struct {
     MessageHeader header;
     int chunk_number;
     int files_received;
     StatusCode status;
 } NMChunkAckMsg;

 typedef struct {
     MessageHeader header;
     int assigned_ss_id;
     int total_files_received;
     StatusCode status;
     char message[256];
 } NMFinalRegisterAckMsg;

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

 typedef struct {
     MessageHeader header;
     char filename[MAX_FILENAME_LEN];
     char username[MAX_USERNAME_LEN];
     AccessType access;
     bool is_add;
 } NMACLUpdateMsg;

 typedef struct {
     MessageHeader header;
     char filename[MAX_FILENAME_LEN];
     bool check_access_only;
 } ReadFileRequest;

 typedef struct {
     MessageHeader header;
     char filename[MAX_FILENAME_LEN];
     int sentence_num;
     int timeout_seconds;
 } WriteLockRequest;

 typedef struct {
     MessageHeader header;
     char filename[MAX_FILENAME_LEN];
     int sentence_num;
     int word_index;
     char content[MAX_WORD_LEN];
 } WriteUpdateRequest;

 typedef struct {
     MessageHeader header;
     char filename[MAX_FILENAME_LEN];
     int sentence_num;
 } WriteReleaseRequest;

 typedef struct {
     MessageHeader header;
     char filename[MAX_FILENAME_LEN];
     int delay_ms;
 } StreamRequest;

 typedef struct {
     MessageHeader header;
     char filename[MAX_FILENAME_LEN];
 } UndoRequest;

 typedef struct {
     MessageHeader header;
     char filename[MAX_FILENAME_LEN];
     char tag[MAX_CHECKPOINT_TAG_LEN];
     char operation[16];
 } CheckpointRequest;

 typedef struct {
     MessageHeader header;
     StatusCode status;
     char message[512];
     uint32_t data_length;
     char data[MAX_MESSAGE_SIZE];
 } ResponseMsg;

 typedef struct {
     MessageHeader header;
     char filename[MAX_FILENAME_LEN];
     size_t content_size;
     int sentence_count;
     int word_count;
     int char_count;
     char* content;
 } FileContentResponse;

 typedef struct {
     MessageHeader header;
     int word_number;
     int total_words;
     char word[MAX_WORD_LEN];
     bool is_last;
 } StreamWordMsg;

 typedef struct {
     MessageHeader header;
     FileMetadata metadata;
     StatusCode status;
 } FileInfoResponse;

 typedef struct {
     MessageHeader header;
     int source_ss_id;
     char filename[MAX_FILENAME_LEN];
     char operation[32];
     size_t data_size;
     char* data;
 } ReplicationMsg;

 typedef struct {
     char tag[MAX_CHECKPOINT_TAG_LEN];
     time_t created;
     size_t size;
     char created_by[MAX_USERNAME_LEN];
 } CheckpointListEntry;

 typedef struct {
     MessageHeader header;
     char filename[MAX_FILENAME_LEN];
     int checkpoint_count;
     CheckpointListEntry checkpoints[MAX_CHECKPOINTS_PER_FILE];
 } CheckpointListResponse;

 void init_message_header(MessageHeader* header, MessageType type, const char* username);

 uint32_t calculate_checksum(const void* data, size_t length);

 bool verify_checksum(const MessageHeader* header, const void* data, size_t length);

 int serialize_message(const void* message, MessageType type, char* buffer, size_t buffer_size);

 int deserialize_message(const char* buffer, size_t buffer_size, void* message, MessageType* type);

 int send_message(int socket_fd, const void* message, MessageType type);

 MessageType receive_message(int socket_fd, void** message);

 int send_error_response(int socket_fd, StatusCode status, const char* error_message);

 int send_success_response(int socket_fd, const char* success_message);

 int send_data_response(int socket_fd, StatusCode status, const char* message, 
                        const void* data, size_t data_size);

 const char* get_status_message(StatusCode status);

 const char* get_message_type_name(MessageType type);

 int parse_client_command(const char* command, void** message, MessageType* type);

 char* format_file_content_response(const FileMetadata* metadata, const char* content);

 char* format_checkpoint_list_response(const char* filename, 
                                       const CheckpointListEntry* checkpoints, 
                                       int count);

 #define PROTOCOL_VERSION "1.0"

 #define PROTOCOL_MAGIC 0x44504C53

 #define MAX_PROTOCOL_MESSAGE_SIZE (16 * 1024 * 1024)

 #define SEND_TIMEOUT_MS 5000
 #define RECEIVE_TIMEOUT_MS 10000

 #define ERR_MSG_FILE_NOT_FOUND "File not found"
 #define ERR_MSG_NO_PERMISSION "Permission denied"
 #define ERR_MSG_FILE_LOCKED "File is locked by another user"
 #define ERR_MSG_SENTENCE_LOCKED "Sentence is locked by another user"
 #define ERR_MSG_INVALID_SENTENCE "Invalid sentence number"
 #define ERR_MSG_INVALID_WORD_INDEX "Invalid word index"
 #define ERR_MSG_FILE_EXISTS "File already exists"
 #define ERR_MSG_INTERNAL_ERROR "Internal server error"
 #define ERR_MSG_INVALID_REQUEST "Invalid request format"
 #define ERR_MSG_DISK_FULL "Insufficient storage space"
 #define ERR_MSG_FILE_TOO_LARGE "File size exceeds maximum limit"
 #define ERR_MSG_NO_UNDO_HISTORY "No undo history available"
 #define ERR_MSG_CHECKPOINT_NOT_FOUND "Checkpoint not found"
 #define ERR_MSG_TOO_MANY_CHECKPOINTS "Maximum checkpoints reached"
 #define ERR_MSG_INVALID_CHECKPOINT_TAG "Invalid checkpoint tag"
 #define ERR_MSG_CONNECTION_LOST "Connection lost to storage server"

 #define SUCCESS_MSG_FILE_CREATED "File created successfully"
 #define SUCCESS_MSG_FILE_DELETED "File deleted successfully"
 #define SUCCESS_MSG_WRITE_LOCKED "Sentence locked for writing"
 #define SUCCESS_MSG_WRITE_UPDATED "Write successful"
 #define SUCCESS_MSG_WRITE_RELEASED "Write lock released"
 #define SUCCESS_MSG_UNDO_COMPLETE "Undo successful"
 #define SUCCESS_MSG_CHECKPOINT_CREATED "Checkpoint created successfully"
 #define SUCCESS_MSG_CHECKPOINT_REVERTED "Reverted to checkpoint successfully"

 #endif
