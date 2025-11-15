 #include "ss_protocol.h"
 #include "ss_logging.h"
 #include <sys/time.h>
 #include <poll.h>

 static uint32_t g_message_counter = 0;
 static pthread_mutex_t g_message_counter_lock = PTHREAD_MUTEX_INITIALIZER;

 static uint32_t get_next_message_id(void) {
     pthread_mutex_lock(&g_message_counter_lock);
     uint32_t id = ++g_message_counter;
     pthread_mutex_unlock(&g_message_counter_lock);
     return id;
 }

 static int set_socket_timeout(int socket_fd, int timeout_ms, bool is_send) {
     struct timeval tv;
     tv.tv_sec = timeout_ms / 1000;
     tv.tv_usec = (timeout_ms % 1000) * 1000;

     int optname = is_send ? SO_SNDTIMEO : SO_RCVTIMEO;
     if (setsockopt(socket_fd, SOL_SOCKET, optname, &tv, sizeof(tv)) < 0) {
         log_error("Failed to set socket timeout: %s", strerror(errno));
         return -1;
     }
     return 0;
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
                     log_debug("Send would block, retry %d/%d (sent %zu/%zu)", 
                              retry_count, MAX_RETRIES, total_sent, length);
                     usleep(RETRY_DELAY_MS * 1000);
                     continue;
                 } else {
                     log_error("Send failed after %d retries (sent %zu/%zu)", 
                              MAX_RETRIES, total_sent, length);
                     return -1;
                 }
             }

             if (errno == EPIPE || errno == ECONNRESET) {
                 log_error("Connection broken: %s (sent %zu/%zu)", 
                          strerror(errno), total_sent, length);
                 return -1;
             }

             log_error("Send failed: %s (sent %zu/%zu)", 
                      strerror(errno), total_sent, length);
             return -1;
         }

         if (sent == 0) {
             log_error("Connection closed by peer (sent %zu/%zu)", 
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
                     log_debug("Receive timeout, retry %d/%d (received %zu/%zu)", 
                              retry_count, MAX_RETRIES, total_received, length);
                     usleep(RETRY_DELAY_MS * 1000);
                     continue;
                 } else {
                     log_error("Receive failed after %d retries (received %zu/%zu)", 
                              MAX_RETRIES, total_received, length);
                     return -1;
                 }
             }

             if (errno == ECONNRESET) {
                 log_error("Connection reset by peer (received %zu/%zu)", 
                          total_received, length);
                 return -1;
             }

             log_error("Receive failed: %s (received %zu/%zu)", 
                      strerror(errno), total_received, length);
             return -1;
         }

         if (received == 0) {
             log_error("Connection closed by peer (received %zu/%zu)", 
                      total_received, length);
             return -1;
         }

         total_received += received;
         retry_count = 0;
     }

     return total_received;
 }

 uint32_t calculate_checksum(const void* data, size_t length) {
     if (!data || length == 0) return 0;

     const uint8_t* bytes = (const uint8_t*)data;
     uint32_t crc = 0xFFFFFFFF;

     static const uint32_t crc_table[256] = {
         0x00000000, 0x77073096, 0xEE0E612C, 0x990951BA, 0x076DC419, 0x706AF48F,
         0xE963A535, 0x9E6495A3, 0x0EDB8832, 0x79DCB8A4, 0xE0D5E91E, 0x97D2D988,
         0x09B64C2B, 0x7EB17CBD, 0xE7B82D07, 0x90BF1D91, 0x1DB71064, 0x6AB020F2,
         0xF3B97148, 0x84BE41DE, 0x1ADAD47D, 0x6DDDE4EB, 0xF4D4B551, 0x83D385C7,
         0x136C9856, 0x646BA8C0, 0xFD62F97A, 0x8A65C9EC, 0x14015C4F, 0x63066CD9,
         0xFA0F3D63, 0x8D080DF5, 0x3B6E20C8, 0x4C69105E, 0xD56041E4, 0xA2677172,
         0x3C03E4D1, 0x4B04D447, 0xD20D85FD, 0xA50AB56B, 0x35B5A8FA, 0x42B2986C,
         0xDBBBC9D6, 0xACBCF940, 0x32D86CE3, 0x45DF5C75, 0xDCD60DCF, 0xABD13D59,
         0x26D930AC, 0x51DE003A, 0xC8D75180, 0xBFD06116, 0x21B4F4B5, 0x56B3C423,
         0xCFBA9599, 0xB8BDA50F, 0x2802B89E, 0x5F058808, 0xC60CD9B2, 0xB10BE924,
         0x2F6F7C87, 0x58684C11, 0xC1611DAB, 0xB6662D3D, 0x76DC4190, 0x01DB7106,
         0x98D220BC, 0xEFD5102A, 0x71B18589, 0x06B6B51F, 0x9FBFE4A5, 0xE8B8D433,
         0x7807C9A2, 0x0F00F934, 0x9609A88E, 0xE10E9818, 0x7F6A0DBB, 0x086D3D2D,
         0x91646C97, 0xE6635C01, 0x6B6B51F4, 0x1C6C6162, 0x856530D8, 0xF262004E,
         0x6C0695ED, 0x1B01A57B, 0x8208F4C1, 0xF50FC457, 0x65B0D9C6, 0x12B7E950,
         0x8BBEB8EA, 0xFCB9887C, 0x62DD1DDF, 0x15DA2D49, 0x8CD37CF3, 0xFBD44C65,
         0x4DB26158, 0x3AB551CE, 0xA3BC0074, 0xD4BB30E2, 0x4ADFA541, 0x3DD895D7,
         0xA4D1C46D, 0xD3D6F4FB, 0x4369E96A, 0x346ED9FC, 0xAD678846, 0xDA60B8D0,
         0x44042D73, 0x33031DE5, 0xAA0A4C5F, 0xDD0D7CC9, 0x5005713C, 0x270241AA,
         0xBE0B1010, 0xC90C2086, 0x5768B525, 0x206F85B3, 0xB966D409, 0xCE61E49F,
         0x5EDEF90E, 0x29D9C998, 0xB0D09822, 0xC7D7A8B4, 0x59B33D17, 0x2EB40D81,
         0xB7BD5C3B, 0xC0BA6CAD, 0xEDB88320, 0x9ABFB3B6, 0x03B6E20C, 0x74B1D29A,
         0xEAD54739, 0x9DD277AF, 0x04DB2615, 0x73DC1683, 0xE3630B12, 0x94643B84,
         0x0D6D6A3E, 0x7A6A5AA8, 0xE40ECF0B, 0x9309FF9D, 0x0A00AE27, 0x7D079EB1,
         0xF00F9344, 0x8708A3D2, 0x1E01F268, 0x6906C2FE, 0xF762575D, 0x806567CB,
         0x196C3671, 0x6E6B06E7, 0xFED41B76, 0x89D32BE0, 0x10DA7A5A, 0x67DD4ACC,
         0xF9B9DF6F, 0x8EBEEFF9, 0x17B7BE43, 0x60B08ED5, 0xD6D6A3E8, 0xA1D1937E,
         0x38D8C2C4, 0x4FDFF252, 0xD1BB67F1, 0xA6BC5767, 0x3FB506DD, 0x48B2364B,
         0xD80D2BDA, 0xAF0A1B4C, 0x36034AF6, 0x41047A60, 0xDF60EFC3, 0xA867DF55,
         0x316E8EEF, 0x4669BE79, 0xCB61B38C, 0xBC66831A, 0x256FD2A0, 0x5268E236,
         0xCC0C7795, 0xBB0B4703, 0x220216B9, 0x5505262F, 0xC5BA3BBE, 0xB2BD0B28,
         0x2BB45A92, 0x5CB36A04, 0xC2D7FFA7, 0xB5D0CF31, 0x2CD99E8B, 0x5BDEAE1D,
         0x9B64C2B0, 0xEC63F226, 0x756AA39C, 0x026D930A, 0x9C0906A9, 0xEB0E363F,
         0x72076785, 0x05005713, 0x95BF4A82, 0xE2B87A14, 0x7BB12BAE, 0x0CB61B38,
         0x92D28E9B, 0xE5D5BE0D, 0x7CDCEFB7, 0x0BDBDF21, 0x86D3D2D4, 0xF1D4E242,
         0x68DDB3F8, 0x1FDA836E, 0x81BE16CD, 0xF6B9265B, 0x6FB077E1, 0x18B74777,
         0x88085AE6, 0xFF0F6A70, 0x66063BCA, 0x11010B5C, 0x8F659EFF, 0xF862AE69,
         0x616BFFD3, 0x166CCF45, 0xA00AE278, 0xD70DD2EE, 0x4E048354, 0x3903B3C2,
         0xA7672661, 0xD06016F7, 0x4969474D, 0x3E6E77DB, 0xAED16A4A, 0xD9D65ADC,
         0x40DF0B66, 0x37D83BF0, 0xA9BCAE53, 0xDEBB9EC5, 0x47B2CF7F, 0x30B5FFE9,
         0xBDBDF21C, 0xCABAC28A, 0x53B39330, 0x24B4A3A6, 0xBAD03605, 0xCDD70693,
         0x54DE5729, 0x23D967BF, 0xB3667A2E, 0xC4614AB8, 0x5D681B02, 0x2A6F2B94,
         0xB40BBE37, 0xC30C8EA1, 0x5A05DF1B, 0x2D02EF8D
     };

     for (size_t i = 0; i < length; i++) {
         crc = crc_table[(crc ^ bytes[i]) & 0xFF] ^ (crc >> 8);
     }

     return crc ^ 0xFFFFFFFF;
 }

 bool verify_checksum(const MessageHeader* header, const void* data, size_t length) {
     if (!header) return false;

     uint32_t calculated = calculate_checksum(data, length);
     return calculated == header->checksum;
 }

 void init_message_header(MessageHeader* header, MessageType type, const char* username) {
     if (!header) return;

     memset(header, 0, sizeof(MessageHeader));
     header->type = type;
     header->message_id = get_next_message_id();
     header->sequence_num = 0;
     header->timestamp = time(NULL);
     header->data_length = 0;
     header->checksum = 0;

     if (username) {
         safe_strncpy(header->username, username, MAX_USERNAME_LEN);
     }
 }

 static int deserialize_header(const char* buffer, size_t buffer_size, MessageHeader* header) {
     if (!buffer || !header || buffer_size < sizeof(MessageHeader)) {
         return -1;
     }

     memcpy(header, buffer, sizeof(MessageHeader));
     return sizeof(MessageHeader);
 }

 static int serialize_ss_registration(const SSRegistrationMsg* msg, char* buffer, size_t buffer_size) {
    if (!msg || !buffer) return -1;

    char* ptr = buffer;

    memcpy(ptr, &msg->header, sizeof(MessageHeader));
    ptr += sizeof(MessageHeader);

    memcpy(ptr, &msg->ss_id, sizeof(int));
    ptr += sizeof(int);

    memcpy(ptr, msg->ip_address, 16);
    ptr += 16;

    memcpy(ptr, &msg->client_port, sizeof(int));
    ptr += sizeof(int);

    memcpy(ptr, &msg->nm_port, sizeof(int));
    ptr += sizeof(int);

    memcpy(ptr, &msg->file_count, sizeof(int));
    ptr += sizeof(int);

    for (int i = 0; i < msg->file_count && i < MAX_FILES; i++) {
        memcpy(ptr, msg->files[i], MAX_FILENAME_LEN);
        ptr += MAX_FILENAME_LEN;
    }

    size_t total_size = (ptr - buffer);

    if (total_size > buffer_size) {
        log_error("Buffer overflow in serialize_ss_registration: need %zu, have %zu", 
                  total_size, buffer_size);
        return -1;
    }

    return (int)total_size;
}

 static int serialize_read_request(const ReadFileRequest* req, char* buffer, size_t buffer_size) {
     if (!req || !buffer) return -1;

     size_t required_size = sizeof(ReadFileRequest);
     if (buffer_size < required_size) return -1;

     memcpy(buffer, req, required_size);
     return required_size;
 }

 static int serialize_write_lock_request(const WriteLockRequest* req, char* buffer, size_t buffer_size) {
     if (!req || !buffer) return -1;

     size_t required_size = sizeof(WriteLockRequest);
     if (buffer_size < required_size) return -1;

     memcpy(buffer, req, required_size);
     return required_size;
 }

 static int serialize_write_update_request(const WriteUpdateRequest* req, char* buffer, size_t buffer_size) {
     if (!req || !buffer) return -1;

     size_t required_size = sizeof(WriteUpdateRequest);
     if (buffer_size < required_size) return -1;

     memcpy(buffer, req, required_size);
     return required_size;
 }

 static int serialize_response(const ResponseMsg* resp, char* buffer, size_t buffer_size) {
     if (!resp || !buffer) return -1;

     size_t header_size = sizeof(MessageHeader);
     size_t fixed_size = sizeof(StatusCode) + 512 + sizeof(uint32_t);
     size_t total_size = header_size + fixed_size + resp->data_length;

     if (buffer_size < total_size) return -1;

     char* ptr = buffer;

     memcpy(ptr, &resp->header, header_size);
     ptr += header_size;

     memcpy(ptr, &resp->status, sizeof(StatusCode));
     ptr += sizeof(StatusCode);

     memcpy(ptr, resp->message, 512);
     ptr += 512;

     memcpy(ptr, &resp->data_length, sizeof(uint32_t));
     ptr += sizeof(uint32_t);

     if (resp->data_length > 0) {
         memcpy(ptr, resp->data, resp->data_length);
     }

     return total_size;
 }

 int serialize_message(const void* message, MessageType type, char* buffer, size_t buffer_size) {
     if (!message || !buffer || buffer_size == 0) {
         log_error("Invalid parameters for serialize_message");
         return -1;
     }

     int bytes_written = 0;

     switch (type) {
         case MSG_SS_REGISTER:
             bytes_written = serialize_ss_registration((const SSRegistrationMsg*)message, buffer, buffer_size);
             break;

         case MSG_CLIENT_READ:
             bytes_written = serialize_read_request((const ReadFileRequest*)message, buffer, buffer_size);
             break;

         case MSG_CLIENT_WRITE_LOCK:
             bytes_written = serialize_write_lock_request((const WriteLockRequest*)message, buffer, buffer_size);
             break;

         case MSG_CLIENT_WRITE_UPDATE:
             bytes_written = serialize_write_update_request((const WriteUpdateRequest*)message, buffer, buffer_size);
             break;

         case MSG_SS_RESPONSE:
         case MSG_SS_ERROR:
             bytes_written = serialize_response((const ResponseMsg*)message, buffer, buffer_size);
             break;

         case MSG_SS_FILE_CREATED:
         case MSG_SS_FILE_DELETED:
         case MSG_SS_FILE_UPDATED:

             if (buffer_size < sizeof(FileOperationMsg)) {
                 log_error("Buffer too small for FileOperationMsg");
                 return -1;
             }
             memcpy(buffer, message, sizeof(FileOperationMsg));
             bytes_written = sizeof(FileOperationMsg);
             break;

         case MSG_SS_HEARTBEAT:

             if (buffer_size < sizeof(HeartbeatMsg)) {
                 log_error("Buffer too small for HeartbeatMsg");
                 return -1;
             }
             memcpy(buffer, message, sizeof(HeartbeatMsg));
             bytes_written = sizeof(HeartbeatMsg);
             break;

         case MSG_SS_REGISTER_INIT:
             if (buffer_size < sizeof(SSRegistrationInitMsg)) {
                 log_error("Buffer too small for SSRegistrationInitMsg");
                 return -1;
             }
             memcpy(buffer, message, sizeof(SSRegistrationInitMsg));
             bytes_written = sizeof(SSRegistrationInitMsg);
             break;

         case MSG_SS_FILE_CHUNK:
             if (buffer_size < sizeof(FileListChunkMsg)) {
                 log_error("Buffer too small for FileListChunkMsg");
                 return -1;
             }
             memcpy(buffer, message, sizeof(FileListChunkMsg));
             bytes_written = sizeof(FileListChunkMsg);
             break;

         case MSG_SS_REGISTER_COMPLETE:
             if (buffer_size < sizeof(SSRegistrationCompleteMsg)) {
                 log_error("Buffer too small for SSRegistrationCompleteMsg");
                 return -1;
             }
             memcpy(buffer, message, sizeof(SSRegistrationCompleteMsg));
             bytes_written = sizeof(SSRegistrationCompleteMsg);
             break;

         case MSG_NM_READY_FOR_FILES:
             if (buffer_size < sizeof(NMReadyForFilesMsg)) {
                 log_error("Buffer too small for NMReadyForFilesMsg");
                 return -1;
             }
             memcpy(buffer, message, sizeof(NMReadyForFilesMsg));
             bytes_written = sizeof(NMReadyForFilesMsg);
             break;

         case MSG_NM_CHUNK_ACK:
             if (buffer_size < sizeof(NMChunkAckMsg)) {
                 log_error("Buffer too small for NMChunkAckMsg");
                 return -1;
             }
             memcpy(buffer, message, sizeof(NMChunkAckMsg));
             bytes_written = sizeof(NMChunkAckMsg);
             break;

         case MSG_NM_REGISTER_FINAL_ACK:
             if (buffer_size < sizeof(NMFinalRegisterAckMsg)) {
                 log_error("Buffer too small for NMFinalRegisterAckMsg");
                 return -1;
             }
             memcpy(buffer, message, sizeof(NMFinalRegisterAckMsg));
             bytes_written = sizeof(NMFinalRegisterAckMsg);
             break;

         default:
             log_error("Unsupported message type for serialization: %d", type);
             return -1;
     }

     if (bytes_written < 0) {
         log_error("Failed to serialize message type %d", type);
     }

     return bytes_written;
 }

 static int deserialize_ss_registration(const char* buffer, size_t buffer_size, SSRegistrationMsg* msg) {
     if (!buffer || !msg) return -1;

     const char* ptr = buffer;
     size_t bytes_read = 0;

     if (bytes_read + sizeof(MessageHeader) > buffer_size) return -1;
     memcpy(&msg->header, ptr, sizeof(MessageHeader));
     ptr += sizeof(MessageHeader);
     bytes_read += sizeof(MessageHeader);

     if (bytes_read + sizeof(int) > buffer_size) return -1;
     memcpy(&msg->ss_id, ptr, sizeof(int));
     ptr += sizeof(int);
     bytes_read += sizeof(int);

     if (bytes_read + 16 > buffer_size) return -1;
     memcpy(msg->ip_address, ptr, 16);
     ptr += 16;
     bytes_read += 16;

     if (bytes_read + sizeof(int) > buffer_size) return -1;
     memcpy(&msg->client_port, ptr, sizeof(int));
     ptr += sizeof(int);
     bytes_read += sizeof(int);

     if (bytes_read + sizeof(int) > buffer_size) return -1;
     memcpy(&msg->nm_port, ptr, sizeof(int));
     ptr += sizeof(int);
     bytes_read += sizeof(int);

     if (bytes_read + sizeof(int) > buffer_size) return -1;
     memcpy(&msg->file_count, ptr, sizeof(int));
     ptr += sizeof(int);
     bytes_read += sizeof(int);

     for (int i = 0; i < msg->file_count && i < MAX_FILES; i++) {
         if (bytes_read + MAX_FILENAME_LEN > buffer_size) return -1;
         memcpy(msg->files[i], ptr, MAX_FILENAME_LEN);
         ptr += MAX_FILENAME_LEN;
         bytes_read += MAX_FILENAME_LEN;
     }

     return bytes_read;
 }

 static int deserialize_read_request(const char* buffer, size_t buffer_size, ReadFileRequest* req) {
     if (!buffer || !req || buffer_size < sizeof(ReadFileRequest)) {
         return -1;
     }

     memcpy(req, buffer, sizeof(ReadFileRequest));
     return sizeof(ReadFileRequest);
 }

static int deserialize_ss_registration_ack(const char* buffer, size_t buffer_size, 
                                            SSRegistrationAck* ack) {
    if (!buffer || !ack) {
        log_error("Invalid parameters for deserialize_ss_registration_ack");
        return -1;
    }

    if (buffer_size < sizeof(SSRegistrationAck)) {
        log_error("Buffer too small: have %zu, need %zu", buffer_size, sizeof(SSRegistrationAck));
        return -1;
    }

    const char* ptr = buffer;

    memcpy(&ack->header, ptr, sizeof(MessageHeader));
    ptr += sizeof(MessageHeader);

    memcpy(&ack->assigned_ss_id, ptr, sizeof(int));
    ptr += sizeof(int);

    memcpy(&ack->status, ptr, sizeof(StatusCode));
    ptr += sizeof(StatusCode);

    memcpy(ack->message, ptr, 256);

    log_info("Deserialized ACK: ss_id=%d status=%d msg='%s'",
             ack->assigned_ss_id, ack->status, ack->message);

    return (ptr - buffer) + 256;
}

 static int deserialize_write_lock_request(const char* buffer, size_t buffer_size, WriteLockRequest* req) {
     if (!buffer || !req || buffer_size < sizeof(WriteLockRequest)) {
         return -1;
     }

     memcpy(req, buffer, sizeof(WriteLockRequest));
     return sizeof(WriteLockRequest);
 }

 static int deserialize_write_update_request(const char* buffer, size_t buffer_size, WriteUpdateRequest* req) {
     if (!buffer || !req || buffer_size < sizeof(WriteUpdateRequest)) {
         return -1;
     }

     memcpy(req, buffer, sizeof(WriteUpdateRequest));
     return sizeof(WriteUpdateRequest);
 }

 static int deserialize_response(const char* buffer, size_t buffer_size, ResponseMsg* resp) {
     if (!buffer || !resp) return -1;

     const char* ptr = buffer;
     size_t remaining = buffer_size;

     if (remaining < sizeof(MessageHeader)) return -1;
     memcpy(&resp->header, ptr, sizeof(MessageHeader));
     ptr += sizeof(MessageHeader);
     remaining -= sizeof(MessageHeader);

     if (remaining < sizeof(StatusCode)) return -1;
     memcpy(&resp->status, ptr, sizeof(StatusCode));
     ptr += sizeof(StatusCode);
     remaining -= sizeof(StatusCode);

     if (remaining < 512) return -1;
     memcpy(resp->message, ptr, 512);
     ptr += 512;
     remaining -= 512;

     if (remaining < sizeof(uint32_t)) return -1;
     memcpy(&resp->data_length, ptr, sizeof(uint32_t));
     ptr += sizeof(uint32_t);
     remaining -= sizeof(uint32_t);

     if (resp->data_length > 0) {
         if (remaining < resp->data_length) return -1;
         if (resp->data_length > MAX_MESSAGE_SIZE) return -1;
         memcpy(resp->data, ptr, resp->data_length);
     }

     return ptr - buffer + resp->data_length;
 }

int deserialize_message(const char* buffer, size_t buffer_size, void* message, MessageType* type) {
    if (!buffer || !message || !type || buffer_size < sizeof(MessageHeader)) {
        log_error("Invalid parameters for deserialize_message");
        return -1;
    }

    MessageHeader header;
    if (deserialize_header(buffer, buffer_size, &header) < 0) {
        log_error("Failed to deserialize message header");
        return -1;
    }

    *type = header.type;
    int bytes_read = 0;

    switch (*type) {
        case MSG_SS_REGISTER:
            bytes_read = deserialize_ss_registration(buffer, buffer_size, (SSRegistrationMsg*)message);
            break;

        case MSG_NM_REGISTER_ACK:
            bytes_read = deserialize_ss_registration_ack(buffer, buffer_size, (SSRegistrationAck*)message);
            break;

        case MSG_CLIENT_READ:
            bytes_read = deserialize_read_request(buffer, buffer_size, (ReadFileRequest*)message);
            break;

        case MSG_CLIENT_WRITE_LOCK:
            bytes_read = deserialize_write_lock_request(buffer, buffer_size, (WriteLockRequest*)message);
            break;

        case MSG_CLIENT_WRITE_UPDATE:
            bytes_read = deserialize_write_update_request(buffer, buffer_size, (WriteUpdateRequest*)message);
            break;

        case MSG_CLIENT_WRITE_RELEASE:
            if (buffer_size < sizeof(WriteReleaseRequest)) return -1;
            memcpy(message, buffer, sizeof(WriteReleaseRequest));
            bytes_read = sizeof(WriteReleaseRequest);
            break;

        case MSG_CLIENT_STREAM:
            if (buffer_size < sizeof(StreamRequest)) return -1;
            memcpy(message, buffer, sizeof(StreamRequest));
            bytes_read = sizeof(StreamRequest);
            break;

        case MSG_CLIENT_UNDO:
            if (buffer_size < sizeof(UndoRequest)) return -1;
            memcpy(message, buffer, sizeof(UndoRequest));
            bytes_read = sizeof(UndoRequest);
            break;

        case MSG_CLIENT_CHECKPOINT_CREATE:
        case MSG_CLIENT_CHECKPOINT_VIEW:
        case MSG_CLIENT_CHECKPOINT_REVERT:
        case MSG_CLIENT_CHECKPOINT_LIST:
            if (buffer_size < sizeof(CheckpointRequest)) return -1;
            memcpy(message, buffer, sizeof(CheckpointRequest));
            bytes_read = sizeof(CheckpointRequest);
            break;

        case MSG_SS_RESPONSE:
        case MSG_SS_ERROR:
            bytes_read = deserialize_response(buffer, buffer_size, (ResponseMsg*)message);
            break;

        case MSG_SS_HEARTBEAT:
            if (buffer_size < sizeof(HeartbeatMsg)) return -1;
            memcpy(message, buffer, sizeof(HeartbeatMsg));
            bytes_read = sizeof(HeartbeatMsg);
            break;

        case MSG_SS_REGISTER_INIT:
            if (buffer_size < sizeof(SSRegistrationInitMsg)) return -1;
            memcpy(message, buffer, sizeof(SSRegistrationInitMsg));
            bytes_read = sizeof(SSRegistrationInitMsg);
            break;

        case MSG_SS_FILE_CHUNK:
            if (buffer_size < sizeof(FileListChunkMsg)) return -1;
            memcpy(message, buffer, sizeof(FileListChunkMsg));
            bytes_read = sizeof(FileListChunkMsg);
            break;

        case MSG_SS_REGISTER_COMPLETE:
            if (buffer_size < sizeof(SSRegistrationCompleteMsg)) return -1;
            memcpy(message, buffer, sizeof(SSRegistrationCompleteMsg));
            bytes_read = sizeof(SSRegistrationCompleteMsg);
            break;

        case MSG_NM_READY_FOR_FILES:
            if (buffer_size < sizeof(NMReadyForFilesMsg)) return -1;
            memcpy(message, buffer, sizeof(NMReadyForFilesMsg));
            bytes_read = sizeof(NMReadyForFilesMsg);
            break;

        case MSG_NM_CHUNK_ACK:
            if (buffer_size < sizeof(NMChunkAckMsg)) return -1;
            memcpy(message, buffer, sizeof(NMChunkAckMsg));
            bytes_read = sizeof(NMChunkAckMsg);
            break;

        case MSG_NM_REGISTER_FINAL_ACK:
            if (buffer_size < sizeof(NMFinalRegisterAckMsg)) return -1;
            memcpy(message, buffer, sizeof(NMFinalRegisterAckMsg));
            bytes_read = sizeof(NMFinalRegisterAckMsg);
            break;

        case MSG_NM_CREATE_FILE:
        case MSG_NM_DELETE_FILE:
        case MSG_NM_GET_FILE_INFO:
        case MSG_SS_FILE_CREATED:
        case MSG_SS_FILE_DELETED:
        case MSG_SS_FILE_UPDATED:
            if (buffer_size < sizeof(FileOperationMsg)) return -1;
            memcpy(message, buffer, sizeof(FileOperationMsg));
            bytes_read = sizeof(FileOperationMsg);
            break;

        case MSG_NM_UPDATE_ACL:
            if (buffer_size < sizeof(NMACLUpdateMsg)) return -1;
            memcpy(message, buffer, sizeof(NMACLUpdateMsg));
            bytes_read = sizeof(NMACLUpdateMsg);
            break;

        case MSG_REPLICATE_WRITE:
        case MSG_REPLICATE_DELETE:
            if (buffer_size < sizeof(ReplicationMsg)) return -1;
            memcpy(message, buffer, sizeof(ReplicationMsg));
            bytes_read = sizeof(ReplicationMsg);
            break;

        case MSG_PING:
        case MSG_PONG:
        case MSG_DISCONNECT:
            if (buffer_size < sizeof(MessageHeader)) return -1;
            memcpy(message, buffer, sizeof(MessageHeader));
            bytes_read = sizeof(MessageHeader);
            break;

        default:
            log_error("Unsupported message type for deserialization: %d", *type);
            return -1;
    }

    if (bytes_read < 0) {
        log_error("Failed to deserialize message type %d", *type);
    }

    return bytes_read;
}

 int send_message(int socket_fd, const void* message, MessageType type) {
    if (socket_fd < 0 || !message) {
        log_error("Invalid socket or message for send_message");
        return -1;
    }

    char buffer[MAX_MESSAGE_SIZE];
    int serialized_size = serialize_message(message, type, buffer, sizeof(buffer));

    if (serialized_size < 0) {
        log_error("Failed to serialize message type %d", type);
        return -1;
    }

    set_socket_timeout(socket_fd, SEND_TIMEOUT_MS, true);

    uint32_t msg_size_network = htonl((uint32_t)serialized_size);
    if (send_all(socket_fd, (char*)&msg_size_network, sizeof(msg_size_network)) < 0) {
        log_error("Failed to send message size");
        return -1;
    }

    if (send_all(socket_fd, buffer, serialized_size) < 0) {
        log_error("Failed to send message data");
        return -1;
    }

    log_debug("Sent message type %s (%d bytes)", get_message_type_name(type), serialized_size);
    return serialized_size;
}

MessageType receive_message(int socket_fd, void** message) {
    if (socket_fd < 0 || !message) {
        log_error("Invalid socket or message pointer for receive_message");
        return MSG_UNKNOWN;
    }

    set_socket_timeout(socket_fd, RECEIVE_TIMEOUT_MS, false);

    uint32_t msg_size = 0;
    if (receive_all(socket_fd, (char*)&msg_size, sizeof(msg_size)) < 0) {
        log_error("Failed to receive message size");
        return MSG_UNKNOWN;
    }

    msg_size = ntohl(msg_size);

    if (msg_size == 0 || msg_size > MAX_PROTOCOL_MESSAGE_SIZE) {
        log_error("Invalid message size: %u", msg_size);
        return MSG_UNKNOWN;
    }

    char* buffer = malloc(msg_size);
    if (!buffer) {
        log_error("Failed to allocate buffer for message");
        return MSG_UNKNOWN;
    }

    if (receive_all(socket_fd, buffer, msg_size) < 0) {
        log_error("Failed to receive message data");
        free(buffer);
        return MSG_UNKNOWN;
    }

    MessageHeader header;
    if (deserialize_header(buffer, msg_size, &header) < 0) {
        log_error("Failed to deserialize header");
        free(buffer);
        return MSG_UNKNOWN;
    }

    MessageType type = header.type;

    void* msg_struct = NULL;
    size_t struct_size = 0;

    switch (type) {
        case MSG_SS_REGISTER:
            struct_size = sizeof(SSRegistrationMsg);
            break;
        case MSG_NM_REGISTER_ACK:
            struct_size = sizeof(SSRegistrationAck);
            break;
        case MSG_CLIENT_READ:
            struct_size = sizeof(ReadFileRequest);
            break;
        case MSG_CLIENT_WRITE_LOCK:
            struct_size = sizeof(WriteLockRequest);
            break;
        case MSG_CLIENT_WRITE_UPDATE:
            struct_size = sizeof(WriteUpdateRequest);
            break;
        case MSG_CLIENT_WRITE_RELEASE:
            struct_size = sizeof(WriteReleaseRequest);
            break;
        case MSG_CLIENT_STREAM:
            struct_size = sizeof(StreamRequest);
            break;
        case MSG_CLIENT_UNDO:
            struct_size = sizeof(UndoRequest);
            break;
        case MSG_CLIENT_CHECKPOINT_CREATE:
        case MSG_CLIENT_CHECKPOINT_VIEW:
        case MSG_CLIENT_CHECKPOINT_REVERT:
        case MSG_CLIENT_CHECKPOINT_LIST:
            struct_size = sizeof(CheckpointRequest);
            break;
        case MSG_SS_RESPONSE:
        case MSG_SS_ERROR:
            struct_size = sizeof(ResponseMsg);
            break;
        case MSG_SS_HEARTBEAT:
            struct_size = sizeof(HeartbeatMsg);
            break;
        case MSG_NM_CREATE_FILE:
        case MSG_NM_DELETE_FILE:
        case MSG_NM_GET_FILE_INFO:
        case MSG_SS_FILE_CREATED:
        case MSG_SS_FILE_DELETED:
        case MSG_SS_FILE_UPDATED:
            struct_size = sizeof(FileOperationMsg);
            break;
        case MSG_NM_UPDATE_ACL:
            struct_size = sizeof(NMACLUpdateMsg);
            break;
        case MSG_REPLICATE_WRITE:
        case MSG_REPLICATE_DELETE:
            struct_size = sizeof(ReplicationMsg);
            break;
        case MSG_PING:
        case MSG_PONG:
        case MSG_DISCONNECT:
            struct_size = sizeof(MessageHeader);
            break;

        case MSG_SS_REGISTER_INIT:
            struct_size = sizeof(SSRegistrationInitMsg);
            break;
        case MSG_NM_READY_FOR_FILES:
            struct_size = sizeof(NMReadyForFilesMsg);
            break;
        case MSG_SS_FILE_CHUNK:
            struct_size = sizeof(FileListChunkMsg);
            break;
        case MSG_NM_CHUNK_ACK:
            struct_size = sizeof(NMChunkAckMsg);
            break;
        case MSG_SS_REGISTER_COMPLETE:
            struct_size = sizeof(SSRegistrationCompleteMsg);
            break;
        case MSG_NM_REGISTER_FINAL_ACK:
            struct_size = sizeof(NMFinalRegisterAckMsg);
            break;
        default:
            log_error("Unknown message type: %d", type);
            free(buffer);
            return MSG_UNKNOWN;
    }

    msg_struct = malloc(struct_size);
    if (!msg_struct) {
        log_error("Failed to allocate structure for message");
        free(buffer);
        return MSG_UNKNOWN;
    }

    if (deserialize_message(buffer, msg_size, msg_struct, &type) < 0) {
        log_error("Failed to deserialize message");
        free(buffer);
        free(msg_struct);
        return MSG_UNKNOWN;
    }

    free(buffer);
    *message = msg_struct;

    log_debug("Received message type %s (%u bytes)", get_message_type_name(type), msg_size);
    return type;
}

 int send_error_response(int socket_fd, StatusCode status, const char* error_message) {
     ResponseMsg response;
     memset(&response, 0, sizeof(ResponseMsg));

     init_message_header(&response.header, MSG_SS_ERROR, "system");
     response.status = status;
     safe_strncpy(response.message, error_message ? error_message : "Unknown error", 512);
     response.data_length = 0;

     log_debug("Sending error response: %s (code %d)", response.message, status);
     return send_message(socket_fd, &response, MSG_SS_ERROR);
 }

 int send_success_response(int socket_fd, const char* success_message) {
     ResponseMsg response;
     memset(&response, 0, sizeof(ResponseMsg));

     init_message_header(&response.header, MSG_SS_RESPONSE, "system");
     response.status = STATUS_OK;
     safe_strncpy(response.message, success_message ? success_message : "Success", 512);
     response.data_length = 0;

     log_debug("Sending success response: %s", response.message);
     return send_message(socket_fd, &response, MSG_SS_RESPONSE);
 }

 int send_data_response(int socket_fd, StatusCode status, const char* message,
                        const void* data, size_t data_size) {
     if (data_size > MAX_MESSAGE_SIZE) {
         log_error("Data size exceeds maximum: %zu > %d", data_size, MAX_MESSAGE_SIZE);
         return send_error_response(socket_fd, STATUS_PAYLOAD_TOO_LARGE, 
                                    "Response data too large");
     }

     ResponseMsg response;
     memset(&response, 0, sizeof(ResponseMsg));

     init_message_header(&response.header, MSG_SS_RESPONSE, "system");
     response.status = status;
     safe_strncpy(response.message, message ? message : "", 512);
     response.data_length = data_size;

     if (data && data_size > 0) {
         memcpy(response.data, data, data_size);
     }

     log_debug("Sending data response: %s (%zu bytes)", response.message, data_size);
     return send_message(socket_fd, &response, MSG_SS_RESPONSE);
 }

 const char* get_status_message(StatusCode status) {
     switch (status) {
         case STATUS_OK: return "OK";
         case STATUS_CREATED: return "Created";
         case STATUS_ACCEPTED: return "Accepted";
         case STATUS_NO_CONTENT: return "No Content";
         case STATUS_BAD_REQUEST: return "Bad Request";
         case STATUS_UNAUTHORIZED: return "Unauthorized";
         case STATUS_FORBIDDEN: return "Forbidden";
         case STATUS_NOT_FOUND: return "Not Found";
         case STATUS_CONFLICT: return "Conflict";
         case STATUS_GONE: return "Gone";
         case STATUS_PRECONDITION_FAILED: return "Precondition Failed";
         case STATUS_PAYLOAD_TOO_LARGE: return "Payload Too Large";
         case STATUS_LOCKED: return "Locked";
         case STATUS_TOO_MANY_REQUESTS: return "Too Many Requests";
         case STATUS_INTERNAL_ERROR: return "Internal Server Error";
         case STATUS_NOT_IMPLEMENTED: return "Not Implemented";
         case STATUS_SERVICE_UNAVAILABLE: return "Service Unavailable";
         case STATUS_TIMEOUT: return "Timeout";
         case STATUS_INSUFFICIENT_STORAGE: return "Insufficient Storage";
         default: return "Unknown Status";
     }
 }

 const char* get_message_type_name(MessageType type) {
     switch (type) {
         case MSG_SS_REGISTER: return "SS_REGISTER";
         case MSG_SS_REGISTER_INIT: return "SS_REGISTER_INIT";
         case MSG_SS_FILE_CHUNK: return "SS_FILE_CHUNK";
         case MSG_SS_REGISTER_COMPLETE: return "SS_REGISTER_COMPLETE";
         case MSG_SS_HEARTBEAT: return "SS_HEARTBEAT";
         case MSG_SS_FILE_CREATED: return "SS_FILE_CREATED";
         case MSG_SS_FILE_DELETED: return "SS_FILE_DELETED";
         case MSG_SS_FILE_UPDATED: return "SS_FILE_UPDATED";
         case MSG_NM_REGISTER_ACK: return "NM_REGISTER_ACK";
         case MSG_NM_READY_FOR_FILES: return "NM_READY_FOR_FILES";
         case MSG_NM_CHUNK_ACK: return "NM_CHUNK_ACK";
         case MSG_NM_REGISTER_FINAL_ACK: return "NM_REGISTER_FINAL_ACK";
         case MSG_NM_CREATE_FILE: return "NM_CREATE_FILE";
         case MSG_NM_DELETE_FILE: return "NM_DELETE_FILE";
         case MSG_NM_GET_FILE_INFO: return "NM_GET_FILE_INFO";
         case MSG_NM_UPDATE_ACL: return "NM_UPDATE_ACL";
         case MSG_CLIENT_READ: return "CLIENT_READ";
         case MSG_CLIENT_WRITE_LOCK: return "CLIENT_WRITE_LOCK";
         case MSG_CLIENT_WRITE_UPDATE: return "CLIENT_WRITE_UPDATE";
         case MSG_CLIENT_WRITE_RELEASE: return "CLIENT_WRITE_RELEASE";
         case MSG_CLIENT_STREAM: return "CLIENT_STREAM";
         case MSG_CLIENT_UNDO: return "CLIENT_UNDO";
         case MSG_SS_RESPONSE: return "SS_RESPONSE";
         case MSG_SS_FILE_CONTENT: return "SS_FILE_CONTENT";
         case MSG_SS_STREAM_WORD: return "SS_STREAM_WORD";
         case MSG_SS_STREAM_END: return "SS_STREAM_END";
         case MSG_SS_ERROR: return "SS_ERROR";
         default: return "UNKNOWN";
     }
 }

 int parse_client_command(const char* command, void** message, MessageType* type) {
     if (!command || !message || !type) {
         return -1;
     }

     char cmd_copy[1024];
     safe_strncpy(cmd_copy, command, sizeof(cmd_copy));
     trim_whitespace(cmd_copy);

     char* token = strtok(cmd_copy, " ");
     if (!token) {
         return -1;
     }

     if (strcasecmp(token, "READ") == 0) {
         char* filename = strtok(NULL, " ");
         if (!filename) return -1;

         ReadFileRequest* req = malloc(sizeof(ReadFileRequest));
         if (!req) return -1;

         memset(req, 0, sizeof(ReadFileRequest));
         init_message_header(&req->header, MSG_CLIENT_READ, "");
         safe_strncpy(req->filename, filename, MAX_FILENAME_LEN);
         req->check_access_only = false;

         *message = req;
         *type = MSG_CLIENT_READ;
         return 0;

     } else if (strcasecmp(token, "WRITE") == 0) {
         char* filename = strtok(NULL, " ");
         char* sentence_str = strtok(NULL, " ");
         if (!filename || !sentence_str) return -1;

         WriteLockRequest* req = malloc(sizeof(WriteLockRequest));
         if (!req) return -1;

         memset(req, 0, sizeof(WriteLockRequest));
         init_message_header(&req->header, MSG_CLIENT_WRITE_LOCK, "");
         safe_strncpy(req->filename, filename, MAX_FILENAME_LEN);
         req->sentence_num = atoi(sentence_str);
         req->timeout_seconds = LOCK_TIMEOUT_SECONDS;

         *message = req;
         *type = MSG_CLIENT_WRITE_LOCK;
         return 0;

     } else if (strcasecmp(token, "STREAM") == 0) {
         char* filename = strtok(NULL, " ");
         if (!filename) return -1;

         StreamRequest* req = malloc(sizeof(StreamRequest));
         if (!req) return -1;

         memset(req, 0, sizeof(StreamRequest));
         init_message_header(&req->header, MSG_CLIENT_STREAM, "");
         safe_strncpy(req->filename, filename, MAX_FILENAME_LEN);
         req->delay_ms = STREAM_WORD_DELAY_MS;

         *message = req;
         *type = MSG_CLIENT_STREAM;
         return 0;

     } else if (strcasecmp(token, "UNDO") == 0) {
         char* filename = strtok(NULL, " ");
         if (!filename) return -1;

         UndoRequest* req = malloc(sizeof(UndoRequest));
         if (!req) return -1;

         memset(req, 0, sizeof(UndoRequest));
         init_message_header(&req->header, MSG_CLIENT_UNDO, "");
         safe_strncpy(req->filename, filename, MAX_FILENAME_LEN);

         *message = req;
         *type = MSG_CLIENT_UNDO;
         return 0;
     }

     return -1;
 }

 char* format_file_content_response(const FileMetadata* metadata, const char* content) {
     if (!metadata || !content) return NULL;

     size_t response_size = strlen(content) + 1024;
     char* response = malloc(response_size);
     if (!response) return NULL;

     snprintf(response, response_size,
              "File: %s\n"
              "Owner: %s\n"
              "Size: %zu bytes\n"
              "Words: %d\n"
              "Characters: %d\n"
              "Sentences: %d\n"
              "Last Modified: %s"
              "\n--- Content ---\n%s",
              metadata->filename,
              metadata->owner,
              metadata->size,
              metadata->word_count,
              metadata->char_count,
              metadata->sentence_count,
              ctime(&metadata->modified),
              content);

     return response;
 }

 char* format_checkpoint_list_response(const char* filename,
                                       const CheckpointListEntry* checkpoints,
                                       int count) {
     if (!filename || !checkpoints) return NULL;

     size_t response_size = 1024 + (count * 256);
     char* response = malloc(response_size);
     if (!response) return NULL;

     int offset = snprintf(response, response_size,
                          "Checkpoints for %s:\n"
                          "Total: %d\n\n",
                          filename, count);

     for (int i = 0; i < count && (size_t)offset < response_size - 256; i++) {
         offset += snprintf(response + offset, response_size - offset,
                           "%d. Tag: %s\n"
                           "   Created: %s"
                           "   Size: %zu bytes\n"
                           "   By: %s\n\n",
                           i + 1,
                           checkpoints[i].tag,
                           ctime(&checkpoints[i].created),
                           checkpoints[i].size,
                           checkpoints[i].created_by);
     }

     return response;
 }
