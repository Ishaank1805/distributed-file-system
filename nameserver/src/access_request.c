#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include "filemeta.h"
#include "nm.h"

static pthread_mutex_t request_lock = PTHREAD_MUTEX_INITIALIZER;

static unsigned int hash_request_id(int id) {
    return ((unsigned int)id) % REQUEST_HASH_SIZE;
}

void access_request_init(void) {
    memset(g_request_map, 0, sizeof(g_request_map));
    pthread_mutex_lock(&request_lock);
    g_next_request_id = 1;
    pthread_mutex_unlock(&request_lock);
}

int access_request_create(const char *filename, const char *requester, 
                          const char *owner, int permissions, const char *message) {
    if (!filename || !requester || !owner) return -1;

    pthread_mutex_lock(&request_lock);

    for (int i = 0; i < REQUEST_HASH_SIZE; i++) {
        for (AccessRequest *ar = g_request_map[i]; ar; ar = ar->next) {
            if (ar->status == REQUEST_PENDING &&
                strcmp(ar->filename, filename) == 0 &&
                strcmp(ar->requester, requester) == 0) {
                pthread_mutex_unlock(&request_lock);
                nm_log("Duplicate request: %s already has pending request for %s", 
                       requester, filename);
                return -2;
            }
        }
    }

    AccessRequest *ar = (AccessRequest*)calloc(1, sizeof(AccessRequest));
    if (!ar) {
        pthread_mutex_unlock(&request_lock);
        return -1;
    }

    int request_id = g_next_request_id++;

    ar->request_id = request_id;
    snprintf(ar->filename, sizeof(ar->filename), "%s", filename);
    snprintf(ar->requester, sizeof(ar->requester), "%s", requester);
    snprintf(ar->owner, sizeof(ar->owner), "%s", owner);
    ar->requested_permissions = permissions;
    ar->requested_at = time(NULL);
    ar->processed_at = 0;
    ar->status = REQUEST_PENDING;

    if (message) {
        snprintf(ar->message, sizeof(ar->message), "%s", message);
    } else {
        ar->message[0] = '\0';
    }

    unsigned int idx = hash_request_id(request_id);
    ar->next = g_request_map[idx];
    g_request_map[idx] = ar;

    pthread_mutex_unlock(&request_lock);

    nm_log("Access request created: id=%d, file=%s, requester=%s, owner=%s, perms=%d",
           request_id, filename, requester, owner, permissions);

    return request_id;
}

AccessRequest* access_request_find(int request_id) {
    unsigned int idx = hash_request_id(request_id);

    pthread_mutex_lock(&request_lock);
    for (AccessRequest *ar = g_request_map[idx]; ar; ar = ar->next) {
        if (ar->request_id == request_id) {
            pthread_mutex_unlock(&request_lock);
            return ar;
        }
    }
    pthread_mutex_unlock(&request_lock);

    return NULL;
}

AccessRequest** access_request_list_for_user(const char *username, int *count) {
    if (!username || !count) return NULL;

    *count = 0;
    AccessRequest **list = malloc(100 * sizeof(AccessRequest*));
    if (!list) return NULL;

    pthread_mutex_lock(&request_lock);

    int idx = 0;
    for (int i = 0; i < REQUEST_HASH_SIZE && idx < 100; i++) {
        for (AccessRequest *ar = g_request_map[i]; ar && idx < 100; ar = ar->next) {

            if (ar->status == REQUEST_PENDING && 
                strcmp(ar->owner, username) == 0) {
                list[idx++] = ar;
            }
        }
    }

    pthread_mutex_unlock(&request_lock);

    *count = idx;
    return list;
}

AccessRequest** access_request_list_for_file(const char *filename, int *count) {
    if (!filename || !count) return NULL;

    *count = 0;
    AccessRequest **list = malloc(100 * sizeof(AccessRequest*));
    if (!list) return NULL;

    pthread_mutex_lock(&request_lock);

    int idx = 0;
    for (int i = 0; i < REQUEST_HASH_SIZE && idx < 100; i++) {
        for (AccessRequest *ar = g_request_map[i]; ar && idx < 100; ar = ar->next) {
            if (strcmp(ar->filename, filename) == 0) {
                list[idx++] = ar;
            }
        }
    }

    pthread_mutex_unlock(&request_lock);

    *count = idx;
    return list;
}

int access_request_approve(int request_id, const char *approver) {
    AccessRequest *ar = access_request_find(request_id);
    if (!ar) return ERR_NOTFOUND;

    pthread_mutex_lock(&request_lock);

    if (strcmp(ar->owner, approver) != 0) {
        pthread_mutex_unlock(&request_lock);
        nm_log("Approval denied: %s is not owner of %s", approver, ar->filename);
        return ERR_NOACCESS;
    }

    if (ar->status != REQUEST_PENDING) {
        pthread_mutex_unlock(&request_lock);
        nm_log("Request %d already processed", request_id);
        return ERR_EXISTS;
    }

    pthread_mutex_unlock(&request_lock);

    int result = filemeta_add_access(ar->filename, ar->requester, ar->requested_permissions);

    if (result == ERR_OK) {
        pthread_mutex_lock(&request_lock);
        ar->status = REQUEST_APPROVED;
        ar->processed_at = time(NULL);
        pthread_mutex_unlock(&request_lock);

        nm_log("Access request %d approved: %s granted %s access to %s",
               request_id, ar->requester, 
               (ar->requested_permissions & ACCESS_WRITE) ? "WRITE" : "READ",
               ar->filename);
    }

    return result;
}

int access_request_reject(int request_id, const char *approver, const char *reason) {
    AccessRequest *ar = access_request_find(request_id);
    if (!ar) return ERR_NOTFOUND;

    pthread_mutex_lock(&request_lock);

    if (strcmp(ar->owner, approver) != 0) {
        pthread_mutex_unlock(&request_lock);
        return ERR_NOACCESS;
    }

    if (ar->status != REQUEST_PENDING) {
        pthread_mutex_unlock(&request_lock);
        return ERR_EXISTS;
    }

    ar->status = REQUEST_REJECTED;
    ar->processed_at = time(NULL);

    if (reason) {
        snprintf(ar->message, sizeof(ar->message), "Rejected: %s", reason);
    }

    nm_log("Access request %d rejected by %s", request_id, approver);

    pthread_mutex_unlock(&request_lock);

    return ERR_OK;
}

int access_request_cancel(int request_id, const char *requester) {
    AccessRequest *ar = access_request_find(request_id);
    if (!ar) return ERR_NOTFOUND;

    pthread_mutex_lock(&request_lock);

    if (strcmp(ar->requester, requester) != 0) {
        pthread_mutex_unlock(&request_lock);
        return ERR_NOACCESS;
    }

    if (ar->status != REQUEST_PENDING) {
        pthread_mutex_unlock(&request_lock);
        return ERR_EXISTS;
    }

    ar->status = REQUEST_CANCELLED;
    ar->processed_at = time(NULL);

    nm_log("Access request %d cancelled by requester %s", request_id, requester);

    pthread_mutex_unlock(&request_lock);

    return ERR_OK;
}

int access_request_cleanup_old(int days_old) {
    time_t cutoff = time(NULL) - (days_old * 24 * 3600);
    int cleaned = 0;

    pthread_mutex_lock(&request_lock);

    for (int i = 0; i < REQUEST_HASH_SIZE; i++) {
        AccessRequest **pp = &g_request_map[i];
        while (*pp) {
            AccessRequest *ar = *pp;

            if (ar->status != REQUEST_PENDING && ar->processed_at > 0 && ar->processed_at < cutoff) {
                *pp = ar->next;
                free(ar);
                cleaned++;
            } else {
                pp = &(*pp)->next;
            }
        }
    }

    pthread_mutex_unlock(&request_lock);

    nm_log("Cleaned %d old access requests (>%d days)", cleaned, days_old);
    return cleaned;
}

int access_request_save_all(const char *path) {
    FILE *f = fopen(path, "w");
    if (!f) return -1;

    pthread_mutex_lock(&request_lock);

    for (int i = 0; i < REQUEST_HASH_SIZE; i++) {
        for (AccessRequest *ar = g_request_map[i]; ar; ar = ar->next) {
            fprintf(f, "%d|%s|%s|%s|%d|%ld|%ld|%d|%s\n",
                    ar->request_id,
                    ar->filename,
                    ar->requester,
                    ar->owner,
                    ar->requested_permissions,
                    (long)ar->requested_at,
                    (long)ar->processed_at,
                    ar->status,
                    ar->message);
        }
    }

    pthread_mutex_unlock(&request_lock);

    fclose(f);
    return ERR_OK;
}

int access_request_load_all(const char *path) {
    FILE *f = fopen(path, "r");
    if (!f) {
        nm_log("No access requests file found, starting fresh");
        return ERR_OK;
    }

    char line[2048];
    int loaded = 0;

    while (fgets(line, sizeof(line), f)) {
        size_t len = strlen(line);
        if (len > 0 && line[len-1] == '\n') line[len-1] = '\0';

        int request_id, permissions, status;
        char filename[MAX_FILENAME_LEN], requester[64], owner[64], message[256];
        long requested, processed;

        char *save = NULL;
        char *tok = strtok_r(line, "|", &save);
        if (!tok) continue;
        request_id = atoi(tok);

        tok = strtok_r(NULL, "|", &save); if (!tok) continue;
        snprintf(filename, sizeof(filename), "%s", tok);

        tok = strtok_r(NULL, "|", &save); if (!tok) continue;
        snprintf(requester, sizeof(requester), "%s", tok);

        tok = strtok_r(NULL, "|", &save); if (!tok) continue;
        snprintf(owner, sizeof(owner), "%s", tok);

        tok = strtok_r(NULL, "|", &save); if (!tok) continue;
        permissions = atoi(tok);

        tok = strtok_r(NULL, "|", &save); if (!tok) continue;
        requested = atol(tok);

        tok = strtok_r(NULL, "|", &save); if (!tok) continue;
        processed = atol(tok);

        tok = strtok_r(NULL, "|", &save); if (!tok) continue;
        status = atoi(tok);

        tok = strtok_r(NULL, "|", &save);
        if (tok) snprintf(message, sizeof(message), "%s", tok);
        else message[0] = '\0';

        AccessRequest *ar = (AccessRequest*)calloc(1, sizeof(AccessRequest));
        if (!ar) continue;

        ar->request_id = request_id;
        snprintf(ar->filename, sizeof(ar->filename), "%s", filename);
        snprintf(ar->requester, sizeof(ar->requester), "%s", requester);
        snprintf(ar->owner, sizeof(ar->owner), "%s", owner);
        ar->requested_permissions = permissions;
        ar->requested_at = (time_t)requested;
        ar->processed_at = (time_t)processed;
        ar->status = (RequestStatus)status;
        snprintf(ar->message, sizeof(ar->message), "%s", message);

        unsigned int idx = hash_request_id(request_id);
        pthread_mutex_lock(&request_lock);
        ar->next = g_request_map[idx];
        g_request_map[idx] = ar;
        pthread_mutex_unlock(&request_lock);

        loaded++;

        if (request_id >= g_next_request_id) {
            g_next_request_id = request_id + 1;
        }
    }

    fclose(f);
    nm_log("Loaded %d access requests from %s", loaded, path);
    return ERR_OK;
}
