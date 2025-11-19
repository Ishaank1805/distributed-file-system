#ifndef SS_WAL_H
#define SS_WAL_H

#include <stdint.h>
#include <time.h>
#include <stddef.h>

#define WAL_MAX_FILENAME 256
#define WAL_MAX_USERNAME 64
#define WAL_MAX_DATA 4096

typedef enum {
    WAL_OP_CREATE = 1,
    WAL_OP_DELETE = 2,
    WAL_OP_WRITE = 3,
    WAL_OP_RENAME = 4,
    WAL_OP_CHECKPOINT = 5
} WALOperationType;

typedef struct {
    uint64_t sequence;
    time_t timestamp;
    WALOperationType operation;
    char filename[WAL_MAX_FILENAME];
    char username[WAL_MAX_USERNAME];
    char extra_data[WAL_MAX_FILENAME];
    uint32_t data_size;
    uint32_t checksum;
    uint8_t padding[32];
} __attribute__((packed)) WALHeader;

typedef struct {
    WALHeader header;
    char data[WAL_MAX_DATA];
} WALEntry;

int wal_init(const char* wal_path);
void wal_shutdown(void);

int wal_log_create(const char* filename, const char* username);
int wal_log_delete(const char* filename, const char* username);
int wal_log_write(const char* filename, const char* username, 
                  const char* data, size_t size);
int wal_log_rename(const char* old_name, const char* new_name, 
                   const char* username);
int wal_log_checkpoint(void);

int wal_replay(void);
int wal_truncate(void);

typedef struct {
    uint64_t entries_logged;
    uint64_t entries_replayed;
    uint64_t bytes_written;
    time_t last_checkpoint;
} WALStats;

void wal_get_stats(WALStats* stats);

#endif
