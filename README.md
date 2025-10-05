# Distributed File System

A multi-node distributed file system written in C. A central **Name Server**
keeps the directory of files and which storage node holds each one; multiple
**Storage Servers** hold the actual file data with replication and crash
recovery; and a **Client** talks to the name server to locate a file, then
streams data directly to and from the storage node that owns it.

The command-line tools and build system brand the project **Docs++**.

## Architecture

```
                 ┌──────────────────────────┐
                 │        Name Server        │
                 │  • file → storage mapping │
                 │  • metadata + LRU cache   │
                 │  • access control         │
                 │  • heartbeat / failover   │
                 │     listens on :8081      │
                 └────────────┬─────────────┘
              register / locate / heartbeat
        ┌─────────────────────┼──────────────────────┐
        │                     │                       │
┌───────▼────────┐   ┌────────▼───────┐               │ 1. "where is file X?"
│ Storage Server │   │ Storage Server │◀─ replication │
│  • file data   │◀─▶│  • file data   │               │
│  • WAL + undo  │   │  • checkpoints │               │
│  • per-client  │   │                │               │
│    port :9000  │   │                │               │
└───────▲────────┘   └────────────────┘               │
        │                                     ┌────────┴────────┐
        └─────────────────────────────────────│      Client      │
              2. read / write / stream         │  (interactive)   │
                 directly to the node          └──────────────────┘
```

A typical request: the client asks the name server where a file lives, the
name server replies with a storage server's address, and the client then
connects straight to that storage server to perform the operation. Storage
servers register with the name server on startup, send periodic heartbeats,
and replicate writes to their configured replicas.

## Features

- **Distributed storage** across any number of storage servers, coordinated by
  a single name server.
- **Metadata management** with an LRU cache for fast file lookups.
- **Replication** of file data across storage nodes, with a primary/replica
  model (can be disabled with `--no-replication`).
- **Crash recovery and durability** via write-ahead logging (WAL), undo logs,
  and persisted metadata, so state survives restarts.
- **Checkpoints** — tag a version of a file and list its checkpoints.
- **Access control** — per-file read/write permissions, plus an access-request
  workflow (request access, then the owner approves or rejects).
- **Heartbeat monitoring and failover** — the name server marks unresponsive
  storage servers as dead.
- **Concurrency** — both servers are multithreaded (POSIX threads), handling
  many clients at once.
- **Text-based protocol** over TCP, so sessions can be driven by hand or by a
  simple script (see the Python demos).

## Repository layout

```
.
├── Makefile                 # build + run targets
├── client.c                 # interactive client (command loop)
├── client_app.c             # client helpers
├── nameserver/
│   ├── include/             # name-server + shared headers (nm.h, filemeta.h, ...)
│   ├── src/                 # name server + shared utilities
│   │   ├── main.c           #   server bootstrap, accept loop, heartbeat
│   │   ├── registry.c       #   storage-server registry
│   │   ├── client_handler.c #   client request routing
│   │   ├── ss_handler.c     #   storage-server registration
│   │   ├── filemeta.c       #   file metadata model
│   │   ├── lru_cache.c      #   metadata cache
│   │   ├── access_request.c #   access-request workflow
│   │   ├── protocol.c       #   wire protocol
│   │   └── netutil / log / timeutil / errors
│   └── demos/               # Python scripts demonstrating the protocol
└── storage_server/
    ├── ss_main.c            # storage-server entry point + CLI
    ├── ss_server.c          # socket server
    ├── ss_nm_client.c       # registration with the name server
    ├── ss_file_ops.c        # read / write / stream / exec
    ├── ss_protocol.c        # request protocol handlers
    ├── ss_persistence.c     # persistence layer
    ├── ss_wal.c             # write-ahead log
    ├── ss_undo.c            # undo log
    ├── ss_checkpoints.c     # checkpoints
    └── ss_replication.c     # replication
```

## Building

Requirements: a C compiler (GCC), GNU Make, and POSIX threads (Linux is the
intended platform).

```bash
make all        # builds nm_server, ss_server, and client
```

Other targets:

```bash
make clean      # remove build artifacts
make cleanall   # also remove logs and runtime data
make rebuild    # clean and build
make help       # full target/usage listing
```

## Running

Start the three components in separate terminals. The simplest path runs them
all on one machine with the `run-*` targets:

```bash
# Terminal 1 — name server (listens on port 8081)
make run-nameserver

# Terminal 2 — storage server (defaults: name server at 127.0.0.1:8081,
#                              serves clients on port 9000)
make run-storage

# Terminal 3 — client (prompts for a username; or pass USER=)
make run-client USER=alice
```

You can also run the binaries directly.

**Name server** — listens on `0.0.0.0:8081`, no required arguments:

```bash
./nm_server
```

**Storage server** — needs the name server's address; everything else has a
default:

```bash
./ss_server -n <name-server-ip> -m <name-server-port> [options]
```

| Option | Meaning | Default |
| --- | --- | --- |
| `-n, --nm-ip IP` | Name server IP (required) | — |
| `-m, --nm-port PORT` | Name server port (required) | — |
| `-p, --port PORT` | Port this node serves clients on | `8080` |
| `-i, --my-ip IP` | Address this node advertises | auto-detected |
| `-s, --storage PATH` | Storage root directory | `./ss_storage` |
| `-l, --log PATH` | Log file | `./ss_logs/storage_server.log` |
| `-r, --replica IP:PORT` | Add a replica (repeatable) | — |
| `--no-replication` | Disable replication | off |
| `-v, --verbose` | Verbose (DEBUG) logging | off |

Examples:

```bash
./ss_server -n 127.0.0.1 -m 8081 -p 9000
./ss_server -n 192.168.1.100 -m 8081 -p 8080 -i 192.168.1.50 -s /data/storage
./ss_server -n localhost   -m 8081 -r 192.168.1.101:9000 -v
```

Storage-server signals: `SIGINT`/`SIGTERM` shut down gracefully, `SIGUSR1`
prints statistics, and `SIGUSR2` prints active write sessions.

**Client** — connects to the name server (default `127.0.0.1:8081`):

```bash
./client [username] [name-server-ip] [name-server-port]
```

If no username is given the client prompts for one (at least two characters,
starting with a letter, using letters, numbers, and underscores).

## Client commands

Type `HELP` in the client for the full list. The main commands:

| Command | Description |
| --- | --- |
| `VIEW [-a] [-l]` | List files |
| `CREATE <file>` | Create a new file |
| `DELETE <file>` | Delete a file |
| `READ <file>` | Read a file's contents |
| `WRITE <file> <sentence#>` | Edit a sentence in a file |
| `STREAM <file>` | Stream a file word by word |
| `INFO <file>` | Show file details |
| `EXEC <file>` | Execute a file's contents as commands |
| `LIST` | List users |
| `CREATEFOLDER <folder>` | Create a folder |
| `ADDACCESS -R/-W <file> <user>` | Grant read/write access |
| `REMACCESS <file> <user>` | Remove access |
| `REQUESTACCESS -R/-W <file> [msg]` | Request access to a file |
| `MYREQUESTS` | View your access requests |
| `APPROVEREQUEST <id>` | Approve a request |
| `REJECTREQUEST <id> [msg]` | Reject a request |
| `CHECKPOINT <file> <tag>` | Create a checkpoint |
| `LISTCHECKPOINTS <file>` | List a file's checkpoints |
| `QUIT` | Exit |

## Protocol and demos

Communication is line-based text over TCP. A client session opens with a
handshake — `HELLO CLIENT <username>` (or the extended form
`HELLO CLIENT <username> <ip> <nm_port> <ss_port>`) — and a storage server
greets the name server with a `HELLO SS ...` message. The `nameserver/demos/`
directory contains two Python scripts that exercise this protocol end to end:

- `demo_client_init.py` — the client initialization handshake (both the basic
  and extended forms).
- `demo_file_operations.py` — a walkthrough of `READ`, `WRITE`, `STREAM`, and
  `EXEC`, including an access-control check.

Run them against a live name/storage server, for example:

```bash
python3 nameserver/demos/demo_client_init.py
```

## Deployment notes

- The name server and storage servers bind all interfaces, so the system works
  across machines as well as on one host. When running on a single machine, the
  defaults (`127.0.0.1`, name server on `8081`) work as-is.
- A storage server registers the address it detects (or the one given with
  `-i/--my-ip`) and the name server hands that address to clients. On a host
  behind NAT, set `-i` to an address clients can actually reach, and open the
  storage server's client port (and the name server's `8081`) in the firewall.
- Storage servers write data and logs under their storage root (`./ss_storage`)
  and log directory (`./ss_logs`) by default; point `-s`/`-l` elsewhere for a
  real deployment.
