"""SyncDB: wraps sqlite3, intercepts writes, tracks changes, syncs via WebSocket."""

import json
import sqlite3
import asyncio
import threading
import time
from typing import Optional, Callable

import websockets

from sqlite_sync.changelog import (
    init_changelog, record_change, get_changes_since,
    get_device_id, get_last_sync_time, set_last_sync_time
)
from sqlite_sync.sync_protocol import SyncProtocol
from sqlite_sync.conflict import ConflictResolver
from sqlite_sync.encryption import Encryptor


class SyncDB:
    """SQLite database wrapper with automatic change tracking and sync.

    Usage:
        db = SyncDB("myapp.db")
        db.execute("CREATE TABLE IF NOT EXISTS todos (id INTEGER PRIMARY KEY, text TEXT, done INTEGER)")
        db.execute("INSERT INTO todos (text, done) VALUES (?, ?)", ("Buy milk", 0))

        # Start syncing
        db.connect("ws://localhost:8765")
    """

    def __init__(self, db_path: str, server_url: Optional[str] = None,
                 conflict_strategy: str = "last-write-wins",
                 encryption_passphrase: Optional[str] = None):
        self.db_path = db_path
        self.server_url = server_url
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")

        # Initialize changelog
        init_changelog(self.conn)
        self.device_id = get_device_id(self.conn)

        # Sync protocol
        self.resolver = ConflictResolver(conflict_strategy)
        self.protocol = SyncProtocol(self.conn, self.device_id, self.resolver)

        # Optional encryption
        self.encryptor = None
        if encryption_passphrase:
            self.encryptor = Encryptor.from_passphrase(encryption_passphrase)

        # Sync state
        self._sync_thread = None
        self._sync_running = False
        self._ws = None
        self._tables_tracked = set()

        # Track which tables exist for change tracking
        self._discover_tables()

    def _discover_tables(self):
        """Find all user tables in the database."""
        rows = self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE '_sync_%' AND name NOT LIKE 'sqlite_%'"
        ).fetchall()
        self._tables_tracked = {r[0] for r in rows}

    def execute(self, sql: str, params: tuple = ()) -> sqlite3.Cursor:
        """Execute SQL with automatic change tracking."""
        sql_upper = sql.strip().upper()
        cursor = self.conn.execute(sql, params)

        # Track DDL
        if sql_upper.startswith("CREATE TABLE"):
            self.conn.commit()
            self._discover_tables()
            return cursor

        # Track DML
        if sql_upper.startswith("INSERT"):
            table = self._extract_table_name(sql, "INSERT")
            if table and table in self._tables_tracked:
                row_id = str(cursor.lastrowid)
                data = self._get_row_data(table, row_id)
                record_change(self.conn, table, row_id, "INSERT", data, self.device_id)

        elif sql_upper.startswith("UPDATE"):
            table = self._extract_table_name(sql, "UPDATE")
            if table and table in self._tables_tracked:
                # We can't easily get the affected row IDs before the update
                # Record with a best-effort approach
                row_id = str(cursor.lastrowid) if cursor.lastrowid else "0"
                # Try to get updated data
                data = self._get_row_data(table, row_id) if row_id != "0" else None
                record_change(self.conn, table, row_id, "UPDATE", data, self.device_id)

        elif sql_upper.startswith("DELETE"):
            table = self._extract_table_name(sql, "DELETE")
            if table and table in self._tables_tracked:
                record_change(self.conn, table, "0", "DELETE", None, self.device_id)

        self.conn.commit()
        return cursor

    def executemany(self, sql: str, param_list: list) -> sqlite3.Cursor:
        """Execute SQL for multiple parameter sets with change tracking."""
        for params in param_list:
            self.execute(sql, params)
        return self.conn.cursor()

    def query(self, sql: str, params: tuple = ()) -> list:
        """Execute a SELECT query and return results as list of dicts."""
        cursor = self.conn.execute(sql, params)
        columns = [desc[0] for desc in cursor.description] if cursor.description else []
        return [dict(zip(columns, row)) for row in cursor.fetchall()]

    def _extract_table_name(self, sql: str, operation: str) -> Optional[str]:
        """Extract table name from SQL statement."""
        import re
        sql_clean = sql.strip()
        if operation == "INSERT":
            match = re.search(r"INSERT\s+(?:OR\s+\w+\s+)?INTO\s+(\w+)", sql_clean, re.IGNORECASE)
        elif operation == "UPDATE":
            match = re.search(r"UPDATE\s+(\w+)", sql_clean, re.IGNORECASE)
        elif operation == "DELETE":
            match = re.search(r"DELETE\s+FROM\s+(\w+)", sql_clean, re.IGNORECASE)
        else:
            return None
        return match.group(1) if match else None

    def _get_row_data(self, table: str, row_id: str) -> Optional[dict]:
        """Get the current data for a row."""
        try:
            pk_col = self.protocol._get_pk_column(table)
            if pk_col:
                row = self.conn.execute(
                    f"SELECT * FROM {table} WHERE {pk_col} = ?", (row_id,)
                ).fetchone()
            else:
                row = self.conn.execute(
                    f"SELECT * FROM {table} WHERE rowid = ?", (row_id,)
                ).fetchone()

            if row:
                columns = [desc[0] for desc in self.conn.execute(
                    f"SELECT * FROM {table} LIMIT 0"
                ).description]
                return dict(zip(columns, row))
        except Exception:
            pass
        return None

    def connect(self, server_url: Optional[str] = None, auto_sync: bool = True):
        """Connect to sync server and start background sync."""
        if server_url:
            self.server_url = server_url
        if not self.server_url:
            raise ValueError("No server URL specified")

        self._sync_running = True
        self._sync_thread = threading.Thread(
            target=self._sync_loop, daemon=True
        )
        self._sync_thread.start()

    def disconnect(self):
        """Stop syncing."""
        self._sync_running = False
        if self._sync_thread:
            self._sync_thread.join(timeout=5)

    def sync_now(self) -> dict:
        """Perform a single sync cycle synchronously."""
        return asyncio.run(self._do_sync())

    def _sync_loop(self):
        """Background sync loop."""
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        while self._sync_running:
            try:
                loop.run_until_complete(self._do_sync())
            except Exception as e:
                print(f"Sync error: {e}")
            time.sleep(2)  # Sync every 2 seconds

        loop.close()

    async def _do_sync(self) -> dict:
        """Perform one sync cycle."""
        if not self.server_url:
            return {"error": "No server URL"}

        try:
            async with websockets.connect(self.server_url) as ws:
                # Step 1: Send our changes
                last_sync = get_last_sync_time(self.conn)
                local_changes = self.protocol.get_local_changes_only(last_sync)

                if local_changes:
                    msg = self.protocol.create_sync_message(
                        "push_changes", changes=local_changes
                    )
                    await ws.send(json.dumps(msg))
                    ack = json.loads(await ws.recv())

                # Step 2: Request remote changes
                request_msg = self.protocol.create_sync_message(
                    "request_changes", since=last_sync
                )
                await ws.send(json.dumps(request_msg))
                response = json.loads(await ws.recv())

                # Step 3: Apply remote changes
                stats = {"applied": 0, "skipped": 0, "conflicts": 0}
                if response.get("type") == "push_changes":
                    remote_changes = response.get("changes", [])
                    stats = self.protocol.apply_remote_changes(remote_changes)

                # Update sync timestamp
                set_last_sync_time(self.conn, time.time())
                return stats

        except (websockets.exceptions.ConnectionClosed,
                ConnectionRefusedError, OSError) as e:
            return {"error": str(e)}

    def get_changes(self, since: float = 0) -> list:
        """Get all tracked changes since a given timestamp.

        Convenience method wrapping the changelog query.
        """
        from sqlite_sync.changelog import get_changes_since
        return get_changes_since(self.conn, since_timestamp=since)

    def get_sync_status(self) -> dict:
        """Get current sync status."""
        last_sync = get_last_sync_time(self.conn)
        pending = len(self.protocol.get_local_changes_only(last_sync))
        conflicts = len(self.resolver.get_pending_conflicts())

        return {
            "device_id": self.device_id,
            "db_path": self.db_path,
            "server_url": self.server_url,
            "connected": self._sync_running,
            "last_sync": last_sync,
            "pending_changes": pending,
            "pending_conflicts": conflicts,
        }

    def close(self):
        """Close the database and stop syncing."""
        self.disconnect()
        self.conn.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
