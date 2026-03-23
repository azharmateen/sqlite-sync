"""Example: Simple todo app that syncs between instances.

Run multiple instances pointing to the same sync server:
    # Terminal 1: Start sync server
    sqlite-sync serve --port 8765

    # Terminal 2: Instance A
    python examples/todo_app.py --db todos_a.db --port 8765

    # Terminal 3: Instance B
    python examples/todo_app.py --db todos_b.db --port 8765

Todos created in one instance will appear in the other!
"""

import sys
import os
import time
import argparse

# Add parent dir to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sqlite_sync.client import SyncDB


def main():
    parser = argparse.ArgumentParser(description="Syncing todo app")
    parser.add_argument("--db", default="todos.db", help="Database path")
    parser.add_argument("--server", default="ws://localhost:8765/sync", help="Sync server URL")
    parser.add_argument("--port", default=None, type=int, help="Sync server port (shortcut for ws://localhost:PORT/sync)")
    args = parser.parse_args()

    server_url = args.server
    if args.port:
        server_url = f"ws://localhost:{args.port}/sync"

    # Create database
    db = SyncDB(args.db, server_url=server_url)

    # Create todos table
    db.execute("""
        CREATE TABLE IF NOT EXISTS todos (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            text TEXT NOT NULL,
            done INTEGER DEFAULT 0,
            created_at REAL DEFAULT (strftime('%s', 'now'))
        )
    """)

    # Start background sync
    try:
        db.connect()
        print(f"  Connected to sync server: {server_url}")
    except Exception as e:
        print(f"  Could not connect to sync server: {e}")
        print("  Running in offline mode.")

    print(f"\n  Todo App (device: {db.device_id})")
    print(f"  Database: {args.db}")
    print("-" * 40)
    print("  Commands: add <text>, done <id>, list, delete <id>, status, quit")
    print()

    while True:
        try:
            cmd = input("> ").strip()
        except (EOFError, KeyboardInterrupt):
            break

        if not cmd:
            continue

        parts = cmd.split(maxsplit=1)
        action = parts[0].lower()

        if action == "quit" or action == "q":
            break

        elif action == "add" and len(parts) > 1:
            db.execute("INSERT INTO todos (text) VALUES (?)", (parts[1],))
            print(f"  Added: {parts[1]}")

        elif action == "done" and len(parts) > 1:
            todo_id = parts[1]
            db.execute("UPDATE todos SET done = 1 WHERE id = ?", (todo_id,))
            print(f"  Marked #{todo_id} as done")

        elif action == "delete" and len(parts) > 1:
            todo_id = parts[1]
            db.execute("DELETE FROM todos WHERE id = ?", (todo_id,))
            print(f"  Deleted #{todo_id}")

        elif action == "list" or action == "ls":
            todos = db.query("SELECT id, text, done FROM todos ORDER BY id")
            if not todos:
                print("  No todos yet. Use 'add <text>' to create one.")
            for todo in todos:
                status = "[x]" if todo["done"] else "[ ]"
                print(f"  {status} #{todo['id']}: {todo['text']}")

        elif action == "status":
            info = db.get_sync_status()
            print(f"  Device: {info['device_id']}")
            print(f"  Server: {info['server_url']}")
            print(f"  Syncing: {info['connected']}")
            print(f"  Pending: {info['pending_changes']} changes")

        elif action == "sync":
            result = db.sync_now()
            print(f"  Sync result: {result}")

        else:
            print("  Unknown command. Try: add, done, list, delete, status, quit")

    db.close()
    print("\n  Goodbye!")


if __name__ == "__main__":
    main()
