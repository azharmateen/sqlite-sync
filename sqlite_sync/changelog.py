"""Change tracking: record every INSERT/UPDATE/DELETE in _sync_changelog."""

import json
import time
import uuid
import sqlite3
from typing import Optional


def init_changelog(conn: sqlite3.Connection):
    """Create the changelog table if it doesn't exist."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS _sync_changelog (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            change_id TEXT UNIQUE NOT NULL,
            table_name TEXT NOT NULL,
            row_id TEXT NOT NULL,
            operation TEXT NOT NULL CHECK(operation IN ('INSERT', 'UPDATE', 'DELETE')),
            data TEXT,
            timestamp REAL NOT NULL,
            device_id TEXT NOT NULL,
            applied INTEGER DEFAULT 1,
            vector_clock TEXT DEFAULT '{}'
        )
    """)
    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_changelog_timestamp
        ON _sync_changelog(timestamp)
    """)
    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_changelog_device
        ON _sync_changelog(device_id)
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS _sync_meta (
            key TEXT PRIMARY KEY,
            value TEXT
        )
    """)
    conn.commit()


def record_change(conn: sqlite3.Connection, table_name: str, row_id: str,
                  operation: str, data: Optional[dict], device_id: str,
                  vector_clock: Optional[dict] = None) -> str:
    """Record a change in the changelog. Returns the change_id."""
    change_id = f"{device_id}_{uuid.uuid4().hex[:12]}"
    timestamp = time.time()

    conn.execute(
        """INSERT INTO _sync_changelog
           (change_id, table_name, row_id, operation, data, timestamp, device_id, vector_clock)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            change_id,
            table_name,
            str(row_id),
            operation,
            json.dumps(data) if data else None,
            timestamp,
            device_id,
            json.dumps(vector_clock or {}),
        )
    )
    return change_id


def get_changes_since(conn: sqlite3.Connection, since_timestamp: float = 0,
                      exclude_device: Optional[str] = None,
                      limit: int = 1000) -> list:
    """Get changelog entries since a given timestamp."""
    if exclude_device:
        rows = conn.execute(
            """SELECT change_id, table_name, row_id, operation, data,
                      timestamp, device_id, vector_clock
               FROM _sync_changelog
               WHERE timestamp > ? AND device_id != ?
               ORDER BY timestamp ASC
               LIMIT ?""",
            (since_timestamp, exclude_device, limit)
        ).fetchall()
    else:
        rows = conn.execute(
            """SELECT change_id, table_name, row_id, operation, data,
                      timestamp, device_id, vector_clock
               FROM _sync_changelog
               WHERE timestamp > ?
               ORDER BY timestamp ASC
               LIMIT ?""",
            (since_timestamp, limit)
        ).fetchall()

    changes = []
    for row in rows:
        changes.append({
            "change_id": row[0],
            "table_name": row[1],
            "row_id": row[2],
            "operation": row[3],
            "data": json.loads(row[4]) if row[4] else None,
            "timestamp": row[5],
            "device_id": row[6],
            "vector_clock": json.loads(row[7]) if row[7] else {},
        })
    return changes


def has_change(conn: sqlite3.Connection, change_id: str) -> bool:
    """Check if a change has already been applied."""
    row = conn.execute(
        "SELECT 1 FROM _sync_changelog WHERE change_id = ?",
        (change_id,)
    ).fetchone()
    return row is not None


def get_last_sync_time(conn: sqlite3.Connection) -> float:
    """Get the timestamp of the last sync."""
    row = conn.execute(
        "SELECT value FROM _sync_meta WHERE key = 'last_sync_time'"
    ).fetchone()
    return float(row[0]) if row else 0.0


def set_last_sync_time(conn: sqlite3.Connection, timestamp: float):
    """Set the last sync timestamp."""
    conn.execute(
        "INSERT OR REPLACE INTO _sync_meta (key, value) VALUES ('last_sync_time', ?)",
        (str(timestamp),)
    )
    conn.commit()


class ChangeLogger:
    """Convenience class wrapping the changelog functions.

    Usage:
        logger = ChangeLogger(conn)
        logger.record("tasks", "1", "INSERT", {"title": "Test"})
        changes = logger.get_changes_since(0)
    """

    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn
        init_changelog(conn)
        self.device_id = get_device_id(conn)

    def record(self, table_name: str, row_id: str, operation: str,
               data: Optional[dict] = None, vector_clock: Optional[dict] = None) -> str:
        return record_change(self.conn, table_name, row_id, operation,
                             data, self.device_id, vector_clock)

    def get_changes_since(self, since: float = 0, exclude_device: Optional[str] = None,
                          limit: int = 1000) -> list:
        return get_changes_since(self.conn, since, exclude_device, limit)

    def has_change(self, change_id: str) -> bool:
        return has_change(self.conn, change_id)


def get_device_id(conn: sqlite3.Connection) -> str:
    """Get or create a device ID."""
    row = conn.execute(
        "SELECT value FROM _sync_meta WHERE key = 'device_id'"
    ).fetchone()
    if row:
        return row[0]

    device_id = uuid.uuid4().hex[:16]
    conn.execute(
        "INSERT INTO _sync_meta (key, value) VALUES ('device_id', ?)",
        (device_id,)
    )
    conn.commit()
    return device_id
