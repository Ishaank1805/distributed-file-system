 #include "nm.h"

 static uint32_t g_message_counter = 0;
 static pthread_mutex_t g_msg_counter_lock = PTHREAD_MUTEX_INITIALIZER;

 void init_message_header(MessageHeader* header, MessageType type, const char* username) {
     if (!header) return;

     memset(header, 0, sizeof(MessageHeader));
     pthread_mutex_lock(&g_msg_counter_lock);
     header->message_id = ++g_message_counter;
     pthread_mutex_unlock(&g_msg_counter_lock);
     header->type = type;
     header->timestamp = time(NULL);

     if (username) {
         strncpy(header->username, username, MAX_USERNAME_LEN - 1);
     }
 }

 uint32_t calculate_checksum(const void* data, size_t length) {
     const uint8_t* bytes = (const uint8_t*)data;
     uint32_t crc = 0xFFFFFFFF;

     for (size_t i = 0; i < length; i++) {
         crc ^= bytes[i];
         for (int j = 0; j < 8; j++) {
             crc = (crc >> 1) ^ (0xEDB88320 & -(crc & 1));
         }
     }

     return crc ^ 0xFFFFFFFF;
 }

 static int send_all(int socket_fd, const char* buffer, size_t length) {
     size_t total_sent = 0;
     int retry_count = 0;
     const int MAX_RETRIES = 3;
     const int RETRY_DELAY_MS = 100;

     while (total_sent < length) {
         ssize_t sent = send(socket_fd, buffer + total_sent, 
                           length - total_sent, MSG_NOSIGNAL);

         if (sent < 0) {
             if (errno == EINTR) {
                 continue;
             }

             if (errno == EAGAIN || errno == EWOULDBLOCK) {

                 if (retry_count < MAX_RETRIES) {
                     retry_count++;
                     nm_log("Send would block, retry %d/%d (sent %zu/%zu)", 
                           retry_count, MAX_RETRIES, total_sent, length);
                     usleep(RETRY_DELAY_MS * 1000);
                     continue;
                 } else {
                     nm_log("Send failed after %d retries (sent %zu/%zu)", 
                           MAX_RETRIES, total_sent, length);
                     return -1;
                 }
             }

             if (errno == EPIPE || errno == ECONNRESET) {
                 nm_log("Connection broken: %s (sent %zu/%zu)", 
                       strerror(errno), total_sent, length);
                 return -1;
             }

             nm_log("send_all failed: %s (sent %zu/%zu bytes)", 
                    strerror(errno), total_sent, length);
             return -1;
         }

         if (sent == 0) {
             nm_log("send_all: connection closed (sent %zu/%zu bytes)", 
                    total_sent, length);
             return -1;
         }

         total_sent += sent;
         retry_count = 0;
     }
     return total_sent;
 }

 static int receive_all(int socket_fd, char* buffer, size_t length) {
     size_t total_received = 0;
     int retry_count = 0;
     const int MAX_RETRIES = 3;
     const int RETRY_DELAY_MS = 100;

     while (total_received < length) {
         ssize_t received = recv(socket_fd, buffer + total_received, 
                               length - total_received, 0);

         if (received < 0) {
             if (errno == EINTR) {
                 continue;
             }

             if (errno == EAGAIN || errno == EWOULDBLOCK) {

                 if (retry_count < MAX_RETRIES) {
                     retry_count++;
                     nm_log("Receive timeout, retry %d/%d (received %zu/%zu)", 
                           retry_count, MAX_RETRIES, total_received, length);
                     usleep(RETRY_DELAY_MS * 1000);
                     continue;
                 } else {
                     nm_log("Receive failed after %d retries (received %zu/%zu)", 
                           MAX_RETRIES, total_received, length);
                     return -1;
                 }
             }

             if (errno == ECONNRESET) {
                 nm_log("Connection reset by peer (received %zu/%zu)", 
                       total_received, length);
                 return -1;
             }

             nm_log("receive_all failed: %s (received %zu/%zu bytes)", 
                    strerror(errno), total_received, length);
             return -1;
         }

         if (received == 0) {
             nm_log("receive_all: connection closed (received %zu/%zu bytes)", 
                    total_received, length);
             return -1;
         }

         total_received += received;
         retry_count = 0;
     }
     return total_received;
 }

 int send_message(int socket_fd, const void* message, MessageType type) {
     if (socket_fd < 0 || !message) {
         nm_log("send_message: invalid parameters (fd=%d, msg=%p)", socket_fd, message);
         return -1;
     }

     size_t msg_size = 0;
     switch (type) {
         case MSG_NM_REGISTER_ACK:
             msg_size = sizeof(SSRegistrationAck);
             break;
         case MSG_NM_CREATE_FILE:
         case MSG_NM_DELETE_FILE:
         case MSG_NM_GET_FILE_INFO:
         case MSG_SS_FILE_CREATED:
         case MSG_SS_FILE_DELETED:
             msg_size = sizeof(FileOperationMsg);
             break;
         case MSG_PING:
         case MSG_PONG:
             msg_size = sizeof(MessageHeader);
             break;

         case MSG_NM_READY_FOR_FILES:
         case MSG_NM_CHUNK_ACK:
         case MSG_NM_REGISTER_FINAL_ACK:
             msg_size = 512;
             break;
         default:
             nm_log("send_message: unknown message type %d", type);
             msg_size = 512;
             break;
     }

     nm_log("Sending message type=%d size=%zu", type, msg_size);

     uint32_t size_network = htonl(msg_size);
     if (send_all(socket_fd, (char*)&size_network, sizeof(size_network)) < 0) {
         nm_log("Failed to send message size");
         return -1;
     }

     if (send_all(socket_fd, (char*)message, msg_size) < 0) {
         nm_log("Failed to send message data");
         return -1;
     }

     nm_log("Message sent successfully: type=%d size=%zu", type, msg_size);
     return msg_size;
 }

 MessageType receive_message(int socket_fd, void** message) {
     if (socket_fd < 0 || !message) {
         nm_log("receive_message: invalid parameters");
         return MSG_UNKNOWN;
     }

     uint32_t msg_size = 0;
     if (receive_all(socket_fd, (char*)&msg_size, sizeof(msg_size)) < 0) {
         nm_log("Failed to receive message size");
         return MSG_UNKNOWN;
     }

     msg_size = ntohl(msg_size);
     if (msg_size == 0 || msg_size > MAX_MESSAGE_SIZE) {
         nm_log("Invalid message size: %u", msg_size);
         return MSG_UNKNOWN;
     }

     nm_log("Receiving message of size %u", msg_size);

     char* buffer = malloc(msg_size);
     if (!buffer) {
         nm_log("Failed to allocate buffer for message");
         return MSG_UNKNOWN;
     }

     if (receive_all(socket_fd, buffer, msg_size) < 0) {
         nm_log("Failed to receive message data");
         free(buffer);
         return MSG_UNKNOWN;
     }

     MessageHeader* header = (MessageHeader*)buffer;
     MessageType type = header->type;

     if (type == MSG_SS_REGISTER) {
         SSRegistrationMsg* reg_msg = (SSRegistrationMsg*)calloc(1, sizeof(SSRegistrationMsg));
         if (!reg_msg) {
             free(buffer);
             nm_log("Failed to allocate SSRegistrationMsg");
             return MSG_UNKNOWN;
         }

         const char* ptr = buffer;

         memcpy(&reg_msg->header, ptr, sizeof(MessageHeader));
         ptr += sizeof(MessageHeader);

         memcpy(&reg_msg->ss_id, ptr, sizeof(int));
         ptr += sizeof(int);

         memcpy(reg_msg->ip_address, ptr, 16);
         ptr += 16;

         memcpy(&reg_msg->client_port, ptr, sizeof(int));
         ptr += sizeof(int);

         memcpy(&reg_msg->nm_port, ptr, sizeof(int));
         ptr += sizeof(int);

         memcpy(&reg_msg->file_count, ptr, sizeof(int));
         ptr += sizeof(int);

         for (int i = 0; i < reg_msg->file_count && i < MAX_FILES; i++) {
             memcpy(reg_msg->files[i], ptr, MAX_FILENAME_LEN);
             ptr += MAX_FILENAME_LEN;
         }

         nm_log("Deserialized SS registration: ss_id=%d client_port=%d files=%d",
                reg_msg->ss_id, reg_msg->client_port, reg_msg->file_count);

         free(buffer);
         *message = reg_msg;
         return type;
     }

     size_t struct_size = msg_size;

     if (type == MSG_SS_FILE_CREATED || type == MSG_SS_FILE_DELETED || type == MSG_SS_FILE_UPDATED) {
         struct_size = sizeof(FileOperationMsg);
     } else if (type == MSG_SS_HEARTBEAT) {
         struct_size = sizeof(HeartbeatMsg);
     }

     void* msg_struct = calloc(1, struct_size);
     if (!msg_struct) {
         free(buffer);
         nm_log("Failed to allocate message struct");
         return MSG_UNKNOWN;
     }

     memcpy(msg_struct, buffer, msg_size < struct_size ? msg_size : struct_size);
     free(buffer);

     *message = msg_struct;
     return type;
 }

 int send_error_response_proto(int socket_fd, StatusCode status, const char* error_message) {
     SSRegistrationAck response;
     memset(&response, 0, sizeof(response));
     init_message_header(&response.header, MSG_NM_REGISTER_ACK, "nameserver");
     response.assigned_ss_id = -1;
     response.status = status;
     snprintf(response.message, sizeof(response.message), "%s", 
              error_message ? error_message : "Error");

     nm_log("Sending error response: status=%d msg=%s", status, response.message);
     return send_message(socket_fd, &response, MSG_NM_REGISTER_ACK);
 }

 int send_success_response_proto(int socket_fd, const char* success_message) {
     SSRegistrationAck response;
     memset(&response, 0, sizeof(response));
     init_message_header(&response.header, MSG_NM_REGISTER_ACK, "nameserver");
     response.assigned_ss_id = 0;
     response.status = STATUS_OK;
     snprintf(response.message, sizeof(response.message), "%s", 
              success_message ? success_message : "Success");

     nm_log("Sending success response: msg=%s", response.message);
     return send_message(socket_fd, &response, MSG_NM_REGISTER_ACK);
 }
