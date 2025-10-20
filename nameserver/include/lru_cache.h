#ifndef LRU_CACHE_H
#define LRU_CACHE_H

#include <time.h>
#include <stdatomic.h>
#include "filemeta.h"

#define LRU_CACHE_SIZE 100
#define MAX_FILENAME_LEN 256

typedef struct FileMeta FileMeta;

void lru_init(void);
void lru_put(const char *filename, FileMeta *fm);
FileMeta* lru_get(const char *filename);
void lru_invalidate(const char *filename);
void lru_clear(void);
void lru_stats(int *hits, int *misses, int *size);

#endif
