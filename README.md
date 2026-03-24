# sqlite-sync

[![Built with Claude Code](https://img.shields.io/badge/Built%20with-Claude%20Code-blue?logo=anthropic&logoColor=white)](https://claude.ai/code)


**Firebase but SQL.** Distributed SQLite with automatic P2P sync.

Wrap any SQLite database with change tracking and real-time sync via WebSocket. Every INSERT, UPDATE, and DELETE is captured in a changelog and replicated to all connected peers through a lightweight sync server. Includes conflict resolution, optional AES-256 encryption at rest, and a CLI for server management.

## Quickstart

```bash
pip install -e .

# Terminal 1: Start sync server
sqlite-sync serve --port 8765

# Terminal 2: Run the example todo app
python examples/todo_app.py --db todos_a.db --port 8765

# Terminal 3: Another instance that auto-syncs
python examples/todo_app.py --db todos_b.db --port 8765
```

## Features

- **Automatic change tracking** -- Every write is recorded in a changelog table
- **WebSocket sync** -- Real-time bidirectional sync between peers
- **Conflict resolution** -- Last-write-wins (default), first-write-wins, field-merge, manual review, or custom
- **AES-256-GCM encryption** -- Optional encryption at rest with passphrase-derived keys
- **Drop-in replacement** -- `SyncDB` wraps standard `sqlite3` with the same `execute()` API
- **Offline-first** -- Works without a server; changes queue and sync when reconnected
- **Central server** -- FastAPI-based sync server with REST status endpoints

## Python API

```python
from sqlite_sync import SyncDB

# Create a syncing database
db = SyncDB("myapp.db", server_url="ws://localhost:8765/sync")

# Use it like normal sqlite3
db.execute("CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, text TEXT)")
db.execute("INSERT INTO notes (text) VALUES (?)", ("Hello sync!",))

# Query
notes = db.query("SELECT * FROM notes")

# Start background sync
db.connect()

# Check status
print(db.get_sync_status())

# Manual sync
db.sync_now()

# Clean up
db.close()
```

## Server API

```python
from sqlite_sync import SyncServer

server = SyncServer(db_path="server.db", conflict_strategy="last-write-wins")
server.run(host="0.0.0.0", port=8765)
```

## CLI

```bash
sqlite-sync serve [--host 0.0.0.0] [--port 8765] [--db server.db]
sqlite-sync status <db_path> [--server ws://...]
sqlite-sync sync <db_path> --server ws://localhost:8765/sync
```

## Architecture

```
Client A (SyncDB)          Sync Server           Client B (SyncDB)
 sqlite3 + changelog  <-->  FastAPI/WS  <-->  sqlite3 + changelog
       |                       |                      |
  change tracking         master changelog       change tracking
  conflict resolver       relay + store         conflict resolver
```

## Conflict Resolution

| Strategy | Behavior |
|----------|----------|
| `last-write-wins` | Most recent timestamp wins (default) |
| `first-write-wins` | Original change preserved |
| `field-merge` | Merge at field level, newest per-field |
| `manual` | Queue for manual review |
| `custom` | Your function decides |

```python
# Custom resolver
def my_resolver(conflict):
    # conflict.local_change, conflict.remote_change
    conflict.resolution = "remote"
    conflict.merged_data = conflict.remote_change["data"]
    return conflict

db = SyncDB("app.db", conflict_strategy="custom")
db.resolver.custom_resolver = my_resolver
```

## Encryption

```python
db = SyncDB("secure.db", encryption_passphrase="my-secret-key")
```

Data is encrypted with AES-256-GCM using PBKDF2-derived keys (480,000 iterations).

## License

MIT
