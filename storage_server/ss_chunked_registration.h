#ifndef SS_CHUNKED_REGISTRATION_H
#define SS_CHUNKED_REGISTRATION_H

int nm_client_register_chunked(int nm_socket, int ss_id, const char* ip,
                               int client_port, int nm_port);

#endif
