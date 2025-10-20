#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include "lru_cache.h"
#include "filemeta.h"
#include "nm.h"

#define CACHE_HASH_SIZE 128

typedef struct LRUNode {
    char filename[MAX_FILENAME_LEN];
    FileMeta *fm;
    time_t last_access;
    struct LRUNode *prev;
    struct LRUNode *next;
    struct LRUNode *hash_next;
} LRUNode;

typedef struct {
    LRUNode *head;
    LRUNode *tail;

    LRUNode *hash_table[CACHE_HASH_SIZE];

    int size;
    int hits;
    int misses;

    pthread_mutex_t lock;
} LRUCache;

static LRUCache g_cache;

static unsigned int hash_cache_key(const char *filename) {
    unsigned int hash = 5381;
    while (*filename) {
        hash = ((hash << 5) + hash) + (unsigned char)(*filename++);
    }
    return hash % CACHE_HASH_SIZE;
}

static void remove_from_list(LRUNode *node) {
    if (node->prev) {
        node->prev->next = node->next;
    } else {
        g_cache.head = node->next;
    }

    if (node->next) {
        node->next->prev = node->prev;
    } else {
        g_cache.tail = node->prev;
    }

    node->prev = NULL;
    node->next = NULL;
}

static void add_to_front(LRUNode *node) {
    node->next = g_cache.head;
    node->prev = NULL;

    if (g_cache.head) {
        g_cache.head->prev = node;
    }

    g_cache.head = node;

    if (!g_cache.tail) {
        g_cache.tail = node;
    }
}

static LRUNode* hash_lookup(const char *filename) {
    unsigned int idx = hash_cache_key(filename);

    LRUNode *curr = g_cache.hash_table[idx];
    while (curr) {
        if (strcmp(curr->filename, filename) == 0) {
            return curr;
        }
        curr = curr->hash_next;
    }

    return NULL;
}

static void hash_insert(LRUNode *node) {
    unsigned int idx = hash_cache_key(node->filename);

    node->hash_next = g_cache.hash_table[idx];
    g_cache.hash_table[idx] = node;
}

static void hash_remove(const char *filename) {
    unsigned int idx = hash_cache_key(filename);

    LRUNode **curr_ptr = &g_cache.hash_table[idx];

    while (*curr_ptr) {
        if (strcmp((*curr_ptr)->filename, filename) == 0) {
            *curr_ptr = (*curr_ptr)->hash_next;
            return;
        }
        curr_ptr = &(*curr_ptr)->hash_next;
    }
}

void lru_init(void) {
    memset(&g_cache, 0, sizeof(g_cache));
    pthread_mutex_init(&g_cache.lock, NULL);

    nm_log("LRU Cache initialized (size=%d, O(1) lookup with HashMap)", 
            LRU_CACHE_SIZE);
}

FileMeta* lru_get(const char *filename) {
    if (!filename) return NULL;

    pthread_mutex_lock(&g_cache.lock);

    LRUNode *node = hash_lookup(filename);

    if (node) {

        g_cache.hits++;
        node->last_access = time(NULL);

        if (node != g_cache.head) {
            remove_from_list(node);
            add_to_front(node);
        }

        FileMeta *result = node->fm;
        pthread_mutex_unlock(&g_cache.lock);

        return result;
    }

    g_cache.misses++;

    pthread_mutex_unlock(&g_cache.lock);

    return NULL;
}

void lru_put(const char *filename, FileMeta *fm) {
    if (!filename || !fm) return;

    pthread_mutex_lock(&g_cache.lock);

    LRUNode *existing = hash_lookup(filename);

    if (existing) {

        existing->fm = fm;
        existing->last_access = time(NULL);

        if (existing != g_cache.head) {
            remove_from_list(existing);
            add_to_front(existing);
        }

        pthread_mutex_unlock(&g_cache.lock);
        return;
    }

    LRUNode *node = (LRUNode*)malloc(sizeof(LRUNode));
    if (!node) {
        pthread_mutex_unlock(&g_cache.lock);
        return;
    }

    snprintf(node->filename, sizeof(node->filename), "%s", filename);
    node->fm = fm;
    node->last_access = time(NULL);
    node->prev = NULL;
    node->next = NULL;
    node->hash_next = NULL;

    hash_insert(node);

    add_to_front(node);

    g_cache.size++;

    if (g_cache.size > LRU_CACHE_SIZE) {
        LRUNode *victim = g_cache.tail;

        if (victim) {

            remove_from_list(victim);

            hash_remove(victim->filename);

            g_cache.size--;

            free(victim);
        }
    }

    pthread_mutex_unlock(&g_cache.lock);
}

void lru_invalidate(const char *filename) {
    pthread_mutex_lock(&g_cache.lock);

    LRUNode *node = hash_lookup(filename);

    if (node) {
        remove_from_list(node);
        hash_remove(filename);
        free(node);
        g_cache.size--;

    }

    pthread_mutex_unlock(&g_cache.lock);
}

void lru_clear(void) {
    pthread_mutex_lock(&g_cache.lock);

    LRUNode *curr = g_cache.head;
    while (curr) {
        LRUNode *next = curr->next;
        free(curr);
        curr = next;
    }

    memset(g_cache.hash_table, 0, sizeof(g_cache.hash_table));

    g_cache.head = NULL;
    g_cache.tail = NULL;
    g_cache.size = 0;

    pthread_mutex_unlock(&g_cache.lock);
}

void lru_stats(int *hits, int *misses, int *size) {
    pthread_mutex_lock(&g_cache.lock);

    if (hits) *hits = g_cache.hits;
    if (misses) *misses = g_cache.misses;
    if (size) *size = g_cache.size;

    int total = g_cache.hits + g_cache.misses;
    if (total > 0) {
        float hit_rate = (100.0f * g_cache.hits) / total;
        nm_log("Cache hit rate: %.2f%% (%d hits, %d misses)", 
                hit_rate, g_cache.hits, g_cache.misses);
    }

    pthread_mutex_unlock(&g_cache.lock);
}
