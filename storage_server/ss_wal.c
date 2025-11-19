#include "ss_wal.h"
#include "ss_logging.h"
#include "ss_errors.h"
#include "ss_protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <pthread.h>

static struct {
    FILE* file;
    int fd;
    pthread_mutex_t lock;
    uint64_t sequence;
    bool initialized;
    WALStats stats;
    char path[512];
} g_wal = {
    .file = NULL,
    .fd = -1,
    .lock = PTHREAD_MUTEX_INITIALIZER,
    .sequence = 0,
    .initialized = false
};

static uint32_t wal_calculate_checksum(const WALHeader* header, 
                                        const char* data, uint32_t data_size) {
    uint32_t checksum = 0;

    const uint8_t* ptr = (const uint8_t*)header;
    for (size_t i = 0; i < offsetof(WALHeader, checksum); i++) {
        checksum = ((checksum << 5) + checksum) + ptr[i];
    }

    if (data && data_size > 0) {
        for (uint32_t i = 0; i < data_size; i++) {
            checksum = ((checksum << 5) + checksum) + (uint8_t)data[i];
        }
    }

    return checksum;
}

int wal_init(const char* wal_path) {
    pthread_mutex_lock(&g_wal.lock);

    if (g_wal.initialized) {
        pthread_mutex_unlock(&g_wal.lock);
        return 0;
    }

    snprintf(g_wal.path, sizeof(g_wal.path), "%s", wal_path);

    g_wal.file = fopen(wal_path, "ab+");
    if (!g_wal.file) {
        log_error("Failed to open WAL file %s: %s", wal_path, strerror(errno));
        pthread_mutex_unlock(&g_wal.lock);
        return -1;
    }

    g_wal.fd = fileno(g_wal.file);

    setbuf(g_wal.file, NULL);

    fseek(g_wal.file, 0, SEEK_END);
    long size = ftell(g_wal.file);

    if (size > 0) {

        fseek(g_wal.file, -(long)sizeof(WALHeader), SEEK_END);
        WALHeader last_header;

        if (fread(&last_header, sizeof(WALHeader), 1, g_wal.file) == 1) {
            g_wal.sequence = last_header.sequence;
            log_info("WAL: Resuming from sequence %lu", g_wal.sequence);
        }
    }

    g_wal.initialized = true;
    memset(&g_wal.stats, 0, sizeof(WALStats));

    pthread_mutex_unlock(&g_wal.lock);

    log_info("✓ WAL initialized: %s", wal_path);

    return 0;
}

void wal_shutdown(void) {
    pthread_mutex_lock(&g_wal.lock);

    if (!g_wal.initialized) {
        pthread_mutex_unlock(&g_wal.lock);
        return;
    }

    if (g_wal.file) {
        fflush(g_wal.file);
        fsync(g_wal.fd);
        fclose(g_wal.file);
        g_wal.file = NULL;
        g_wal.fd = -1;
    }

    g_wal.initialized = false;

    pthread_mutex_unlock(&g_wal.lock);

    log_info("WAL shutdown complete");
}

static int wal_log_entry(WALOperationType op_type, const char* filename,
                        const char* username, const char* extra_data,
                        const char* data, uint32_t data_size) {
    if (!g_wal.initialized) {
        log_warning("WAL not initialized - operation not logged");
        return 0;
    }

    pthread_mutex_lock(&g_wal.lock);

    WALHeader header;
    memset(&header, 0, sizeof(WALHeader));

    header.sequence = ++g_wal.sequence;
    header.timestamp = time(NULL);
    header.operation = op_type;
    header.data_size = data_size;

    if (filename) {
        snprintf(header.filename, sizeof(header.filename), "%s", filename);
    }
    if (username) {
        snprintf(header.username, sizeof(header.username), "%s", username);
    }
    if (extra_data) {
        snprintf(header.extra_data, sizeof(header.extra_data), "%s", extra_data);
    }

    header.checksum = wal_calculate_checksum(&header, data, data_size);

    size_t written = fwrite(&header, sizeof(WALHeader), 1, g_wal.file);
    if (written != 1) {
        log_error("Failed to write WAL header: %s", strerror(errno));
        pthread_mutex_unlock(&g_wal.lock);
        return -1;
    }

    if (data && data_size > 0) {
        uint32_t to_write = (data_size > WAL_MAX_DATA) ? WAL_MAX_DATA : data_size;
        written = fwrite(data, 1, to_write, g_wal.file);

        if (written != to_write) {
            log_error("Failed to write WAL data: %s", strerror(errno));
            pthread_mutex_unlock(&g_wal.lock);
            return -1;
        }
    }

    fflush(g_wal.file);
    fsync(g_wal.fd);

    g_wal.stats.entries_logged++;
    g_wal.stats.bytes_written += sizeof(WALHeader) + data_size;

    pthread_mutex_unlock(&g_wal.lock);

    log_debug("WAL: Logged %s on %s (seq=%lu)", 
             op_type == WAL_OP_CREATE ? "CREATE" :
             op_type == WAL_OP_DELETE ? "DELETE" :
             op_type == WAL_OP_WRITE ? "WRITE" :
             op_type == WAL_OP_RENAME ? "RENAME" : "CHECKPOINT",
             filename, header.sequence);

    return 0;
}

int wal_log_create(const char* filename, const char* username) {
    return wal_log_entry(WAL_OP_CREATE, filename, username, NULL, NULL, 0);
}

int wal_log_delete(const char* filename, const char* username) {
    return wal_log_entry(WAL_OP_DELETE, filename, username, NULL, NULL, 0);
}

int wal_log_write(const char* filename, const char* username,
                  const char* data, size_t size) {
    return wal_log_entry(WAL_OP_WRITE, filename, username, NULL, data, size);
}

int wal_log_rename(const char* old_name, const char* new_name,
                   const char* username) {
    return wal_log_entry(WAL_OP_RENAME, old_name, username, new_name, NULL, 0);
}

int wal_log_checkpoint(void) {
    return wal_log_entry(WAL_OP_CHECKPOINT, NULL, "system", NULL, NULL, 0);
}

int wal_replay(void) {
    if (!g_wal.initialized) {
        log_info("WAL not initialized - skipping replay");
        return 0;
    }

    pthread_mutex_lock(&g_wal.lock);

    FILE* replay_file = fopen(g_wal.path, "rb");
    if (!replay_file) {
        pthread_mutex_unlock(&g_wal.lock);
        log_info("No WAL file to replay");
        return 0;
    }

    log_info("╔════════════════════════════════════════════════════════════╗");
    log_info("║              Replaying Write-Ahead Log                    ║");
    log_info("╚════════════════════════════════════════════════════════════╝");

    int replayed = 0;
    int corrupted = 0;
    WALHeader header;
    char data_buf[WAL_MAX_DATA];

    while (fread(&header, sizeof(WALHeader), 1, replay_file) == 1) {

        char* data = NULL;
        if (header.data_size > 0) {
            uint32_t to_read = (header.data_size > WAL_MAX_DATA) ? 
                              WAL_MAX_DATA : header.data_size;

            if (fread(data_buf, 1, to_read, replay_file) != to_read) {
                log_error("WAL entry %lu: Failed to read data", header.sequence);
                corrupted++;
                break;
            }
            data = data_buf;
        }

        uint32_t calc_checksum = wal_calculate_checksum(&header, data, header.data_size);
        if (calc_checksum != header.checksum) {
            log_error("WAL entry %lu: Checksum mismatch - stopping replay", 
                     header.sequence);
            corrupted++;
            break;
        }

        log_info("Replaying seq=%lu: %s on %s by %s",
                header.sequence,
                header.operation == WAL_OP_CREATE ? "CREATE" :
                header.operation == WAL_OP_DELETE ? "DELETE" :
                header.operation == WAL_OP_WRITE ? "WRITE" :
                header.operation == WAL_OP_RENAME ? "RENAME" : "CHECKPOINT",
                header.filename[0] ? header.filename : "(none)",
                header.username[0] ? header.username : "system");

        replayed++;
        g_wal.stats.entries_replayed++;
    }

    fclose(replay_file);

    pthread_mutex_unlock(&g_wal.lock);

    log_info("╔════════════════════════════════════════════════════════════╗");
    log_info("║  WAL Replay Complete: %d entries, %d corrupted            ║", 
            replayed, corrupted);
    log_info("╚════════════════════════════════════════════════════════════╝");

    return replayed;
}

int wal_truncate(void) {
    if (!g_wal.initialized) {
        return 0;
    }

    pthread_mutex_lock(&g_wal.lock);

    if (g_wal.file) {
        fclose(g_wal.file);
    }

    if (truncate(g_wal.path, 0) != 0) {
        log_error("Failed to truncate WAL: %s", strerror(errno));
        pthread_mutex_unlock(&g_wal.lock);
        return -1;
    }

    g_wal.file = fopen(g_wal.path, "ab+");
    if (!g_wal.file) {
        log_error("Failed to reopen WAL after truncate: %s", strerror(errno));
        pthread_mutex_unlock(&g_wal.lock);
        return -1;
    }

    g_wal.fd = fileno(g_wal.file);
    setbuf(g_wal.file, NULL);

    g_wal.sequence = 0;
    g_wal.stats.last_checkpoint = time(NULL);

    pthread_mutex_unlock(&g_wal.lock);

    log_info("✓ WAL truncated and checkpointed");

    return 0;
}

void wal_get_stats(WALStats* stats) {
    if (!stats) return;

    pthread_mutex_lock(&g_wal.lock);
    memcpy(stats, &g_wal.stats, sizeof(WALStats));
    pthread_mutex_unlock(&g_wal.lock);
}
