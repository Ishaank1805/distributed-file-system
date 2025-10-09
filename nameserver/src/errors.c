#include "nm.h"

const char* error_message(int err_code) {
    switch (err_code) {
        case ERR_OK: return "OK";
        case ERR_UNKNOWN_CMD: return "Unknown command";
        case ERR_BAD_HANDSHAKE: return "Bad handshake";
        case ERR_INTERNAL: return "Internal error";
        case ERR_NOTFOUND: return "Not found";
        case ERR_EXISTS: return "Already exists";
        case ERR_NOACCESS: return "Access denied";
        case ERR_LOCKED: return "Resource locked";
        case ERR_INVALID_INDEX: return "Invalid index";
        default: return "Unknown error";
    }
}
