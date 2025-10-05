.PHONY: all clean cleanall rebuild help
.PHONY: run-nameserver run-storage run-client

CYAN = \033[0;36m
GREEN = \033[0;32m
YELLOW = \033[1;33m
RED = \033[0;31m
NC = \033[0m

CC = gcc
CFLAGS = -Wall -Wextra -O2 -pthread -D_GNU_SOURCE -D_POSIX_C_SOURCE=200809L
LDFLAGS = -pthread

NM_DIR = nameserver
NM_SRC = $(NM_DIR)/src
NM_INC = $(NM_DIR)/include
SS_DIR = storage_server

NM_BIN = nm_server
SS_BIN = ss_server
CLIENT_BIN = client

all: banner $(NM_BIN) $(SS_BIN) $(CLIENT_BIN)
	@echo ""
	@echo "$(GREEN)╔══════════════════════════════════════════════════════════╗$(NC)"
	@echo "$(GREEN)║         ✓ All Components Built Successfully              ║$(NC)"
	@echo "$(GREEN)╚══════════════════════════════════════════════════════════╝$(NC)"
	@echo ""
	@echo "$(CYAN)Built components:$(NC)"
	@echo "  • Name Server:    ./$(NM_BIN)"
	@echo "  • Storage Server: ./$(SS_BIN)"
	@echo "  • Client:         ./$(CLIENT_BIN)"
	@echo ""
	@echo "$(YELLOW)Run 'make help' for usage information$(NC)"
	@echo ""

banner:
	@echo ""
	@echo "$(CYAN)╔══════════════════════════════════════════════════════════╗$(NC)"
	@echo "$(CYAN)║                                                          ║$(NC)"
	@echo "$(CYAN)║              📁 Docs++ Build System v1.0                 ║$(NC)"
	@echo "$(CYAN)║              Distributed File System                     ║$(NC)"
	@echo "$(CYAN)║                                                          ║$(NC)"
	@echo "$(CYAN)╚══════════════════════════════════════════════════════════╝$(NC)"
	@echo ""

NM_OBJS = main.o protocol.o filemeta.o access_request.o ss_handler.o client_handler.o \
          registry.o errors.o log.o netutil.o timeutil.o lru_cache.o nm_chunked_registration.o

$(NM_BIN): $(NM_OBJS)
	@echo "$(CYAN)Linking Name Server...$(NC)"
	$(CC) $(LDFLAGS) -o $@ $(NM_OBJS)
	@echo "$(GREEN)✓ Name Server ready$(NC)"

main.o: $(NM_SRC)/main.c $(NM_INC)/nm.h $(NM_INC)/filemeta.h $(NM_INC)/netutil.h
	@echo "$(CYAN)Compiling main.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -c $(NM_SRC)/main.c -o $@

protocol.o: $(NM_SRC)/protocol.c $(NM_INC)/nm.h
	@echo "$(CYAN)Compiling protocol.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -c $(NM_SRC)/protocol.c -o $@

filemeta.o: $(NM_SRC)/filemeta.c $(NM_INC)/filemeta.h $(NM_INC)/lru_cache.h
	@echo "$(CYAN)Compiling filemeta.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -c $(NM_SRC)/filemeta.c -o $@

access_request.o: $(NM_SRC)/access_request.c $(NM_INC)/filemeta.h $(NM_INC)/nm.h
	@echo "$(CYAN)Compiling access_request.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -c $(NM_SRC)/access_request.c -o $@
ss_handler.o: $(NM_SRC)/ss_handler.c $(NM_INC)/nm.h
	@echo "$(CYAN)Compiling ss_handler.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -c $(NM_SRC)/ss_handler.c -o $@

client_handler.o: $(NM_SRC)/client_handler.c $(NM_INC)/nm.h $(NM_INC)/filemeta.h $(NM_INC)/netutil.h $(NM_INC)/timeutil.h
	@echo "$(CYAN)Compiling client_handler.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -c $(NM_SRC)/client_handler.c -o $@

registry.o: $(NM_SRC)/registry.c $(NM_INC)/nm.h
	@echo "$(CYAN)Compiling registry.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -c $(NM_SRC)/registry.c -o $@

errors.o: $(NM_SRC)/errors.c $(NM_INC)/nm.h
	@echo "$(CYAN)Compiling errors.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -c $(NM_SRC)/errors.c -o $@

log.o: $(NM_SRC)/log.c $(NM_INC)/nm.h
	@echo "$(CYAN)Compiling log.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -c $(NM_SRC)/log.c -o $@

netutil.o: $(NM_SRC)/netutil.c $(NM_INC)/netutil.h
	@echo "$(CYAN)Compiling netutil.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -c $(NM_SRC)/netutil.c -o $@

timeutil.o: $(NM_SRC)/timeutil.c $(NM_INC)/timeutil.h
	@echo "$(CYAN)Compiling timeutil.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -c $(NM_SRC)/timeutil.c -o $@

lru_cache.o: $(NM_SRC)/lru_cache.c $(NM_INC)/lru_cache.h
	@echo "$(CYAN)Compiling lru_cache.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -c $(NM_SRC)/lru_cache.c -o $@

nm_chunked_registration.o: $(NM_SRC)/nm_chunked_registration.c $(NM_INC)/nm_chunked_registration.h
	@echo "$(CYAN)Compiling nm_chunked_registration.c...$(NC)"
	$(CC) $(CFLAGS) -I$(NM_INC) -I$(SS_DIR) -c $(NM_SRC)/nm_chunked_registration.c -o $@

SS_OBJS = ss_main.o ss_protocol.o ss_logging.o ss_errors.o ss_persistence.o \
          ss_file_ops.o ss_write.o ss_undo.o ss_stream.o ss_checkpoints.o \
          ss_replication.o ss_wal.o ss_server.o ss_nm_client.o ss_chunked_registration.o

$(SS_BIN): $(SS_OBJS)
	@echo "$(CYAN)Linking Storage Server...$(NC)"
	$(CC) $(LDFLAGS) -o $@ $(SS_OBJS)
	@echo "$(GREEN)✓ Storage Server ready$(NC)"

ss_main.o: $(SS_DIR)/ss_main.c $(SS_DIR)/ss_common.h
	@echo "$(CYAN)Compiling ss_main.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_main.c -o $@

ss_protocol.o: $(SS_DIR)/ss_protocol.c $(SS_DIR)/ss_protocol.h
	@echo "$(CYAN)Compiling ss_protocol.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_protocol.c -o $@

ss_logging.o: $(SS_DIR)/ss_logging.c $(SS_DIR)/ss_logging.h
	@echo "$(CYAN)Compiling ss_logging.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_logging.c -o $@

ss_errors.o: $(SS_DIR)/ss_errors.c $(SS_DIR)/ss_errors.h
	@echo "$(CYAN)Compiling ss_errors.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_errors.c -o $@

ss_persistence.o: $(SS_DIR)/ss_persistence.c $(SS_DIR)/ss_persistence.h
	@echo "$(CYAN)Compiling ss_persistence.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_persistence.c -o $@

ss_file_ops.o: $(SS_DIR)/ss_file_ops.c $(SS_DIR)/ss_file_ops.h
	@echo "$(CYAN)Compiling ss_file_ops.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_file_ops.c -o $@

ss_write.o: $(SS_DIR)/ss_write.c $(SS_DIR)/ss_write.h
	@echo "$(CYAN)Compiling ss_write.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_write.c -o $@

ss_undo.o: $(SS_DIR)/ss_undo.c $(SS_DIR)/ss_undo.h
	@echo "$(CYAN)Compiling ss_undo.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_undo.c -o $@

ss_stream.o: $(SS_DIR)/ss_stream.c $(SS_DIR)/ss_stream.h
	@echo "$(CYAN)Compiling ss_stream.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_stream.c -o $@

ss_checkpoints.o: $(SS_DIR)/ss_checkpoints.c $(SS_DIR)/ss_checkpoints.h
	@echo "$(CYAN)Compiling ss_checkpoints.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_checkpoints.c -o $@

ss_replication.o: $(SS_DIR)/ss_replication.c $(SS_DIR)/ss_replication.h
	@echo "$(CYAN)Compiling ss_replication.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_replication.c -o $@

ss_wal.o: $(SS_DIR)/ss_wal.c $(SS_DIR)/ss_wal.h
	@echo "$(CYAN)Compiling ss_wal.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_wal.c -o $@

ss_server.o: $(SS_DIR)/ss_server.c $(SS_DIR)/ss_server.h
	@echo "$(CYAN)Compiling ss_server.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_server.c -o $@

ss_nm_client.o: $(SS_DIR)/ss_nm_client.c $(SS_DIR)/ss_nm_client.h
	@echo "$(CYAN)Compiling ss_nm_client.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_nm_client.c -o $@

ss_chunked_registration.o: $(SS_DIR)/ss_chunked_registration.c $(SS_DIR)/ss_chunked_registration.h
	@echo "$(CYAN)Compiling ss_chunked_registration.c...$(NC)"
	$(CC) $(CFLAGS) -I$(SS_DIR) -c $(SS_DIR)/ss_chunked_registration.c -o $@

$(CLIENT_BIN): client.o
	@echo "$(CYAN)Linking Client...$(NC)"
	$(CC) $(LDFLAGS) -o $@ client.o
	@echo "$(GREEN)✓ Client ready$(NC)"

client.o: client.c
	@echo "$(CYAN)Compiling client.c...$(NC)"
	$(CC) $(CFLAGS) -c client.c -o $@

clean:
	@echo "$(YELLOW)Cleaning build artifacts...$(NC)"
	@rm -f $(NM_OBJS) $(SS_OBJS) client.o
	@rm -f $(NM_BIN) $(SS_BIN) $(CLIENT_BIN)
	@rm -f $(SS_DIR)/ss_text_pprotocol.c $(SS_DIR)/ss_text_pprotocol.o 2>/dev/null || true
	@rm -f *.tmp
	@echo "$(GREEN)✓ Build artifacts cleaned$(NC)"

cleanall: clean
	@echo "$(YELLOW)Cleaning all generated files (including logs, data)...$(NC)"
	@rm -f *.log *.db metadata.db nameserver.log
	@rm -f $(NM_DIR)/*.log $(NM_DIR)/*.db
	@rm -rf ss_storage ss_logs
	@rm -rf $(SS_DIR)/ss_storage $(SS_DIR)/ss_logs
	@echo "$(GREEN)✓ All generated files cleaned$(NC)"

rebuild: clean all

run-nameserver: $(NM_BIN)
	@echo "$(CYAN)╔══════════════════════════════════════════════════════════╗$(NC)"
	@echo "$(CYAN)║              Starting Name Server                        ║$(NC)"
	@echo "$(CYAN)╚══════════════════════════════════════════════════════════╝$(NC)"
	@echo ""
	./$(NM_BIN)

run-storage: $(SS_BIN)
	@echo "$(CYAN)╔══════════════════════════════════════════════════════════╗$(NC)"
	@echo "$(CYAN)║              Starting Storage Server                     ║$(NC)"
	@echo "$(CYAN)╚══════════════════════════════════════════════════════════╝$(NC)"
	@echo ""
	@if [ -z "$(NM_IP)" ] || [ -z "$(NM_PORT)" ]; then \
		echo "$(YELLOW)Starting with defaults: NM_IP=127.0.0.1 NM_PORT=8081 PORT=9000$(NC)"; \
		./$(SS_BIN) -n 127.0.0.1 -m 8081 -p 9000; \
	else \
		./$(SS_BIN) -n $(NM_IP) -m $(NM_PORT) $(if $(PORT),-p $(PORT),-p 9000); \
	fi

run-client: $(CLIENT_BIN)
	@echo "$(CYAN)╔══════════════════════════════════════════════════════════╗$(NC)"
	@echo "$(CYAN)║              Starting Docs++ Client                      ║$(NC)"
	@echo "$(CYAN)╚══════════════════════════════════════════════════════════╝$(NC)"
	@echo ""
	./$(CLIENT_BIN) $(if $(USER),$(USER),testuser)

help:
	@echo ""
	@echo "$(CYAN)╔══════════════════════════════════════════════════════════╗$(NC)"
	@echo "$(CYAN)║         Docs++ Distributed File System - Help            ║$(NC)"
	@echo "$(CYAN)╚══════════════════════════════════════════════════════════╝$(NC)"
	@echo ""
	@echo "$(GREEN)Build Targets:$(NC)"
	@echo "  make all              - Build all components (default)"
	@echo ""
	@echo "$(GREEN)Clean Targets:$(NC)"
	@echo "  make clean            - Remove build artifacts"
	@echo "  make cleanall         - Remove all files including logs/data"
	@echo "  make rebuild          - Clean and rebuild"
	@echo ""
	@echo "$(GREEN)Run Targets:$(NC)"
	@echo "  make run-nameserver   - Start Name Server on port 8081"
	@echo "  make run-storage      - Start Storage Server"
	@echo "    Optional: NM_IP=<ip> NM_PORT=<port> PORT=<client-port>"
	@echo "    Example: make run-storage NM_IP=127.0.0.1 NM_PORT=8081 PORT=9000"
	@echo "  make run-client       - Start Client"
	@echo "    Optional: USER=<username>"
	@echo ""
	@echo "$(YELLOW)Quick Start:$(NC)"
	@echo "  1. make all"
	@echo "  2. Terminal 1: make run-nameserver"
	@echo "  3. Terminal 2: make run-storage"
	@echo "  4. Terminal 3: make run-client USER=alice"
	@echo ""
	@echo "$(CYAN)Binaries created:$(NC)"
	@echo "  ./nm_server     - Name Server"
	@echo "  ./ss_server     - Storage Server"
	@echo "  ./client        - Client"
	@echo ""
