"""Sync protocol: exchange changelog entries between peers, handle conflicts."""

import json
import sqlite3
from typing import Optional

from sqlite_sync.changelog import (
    get_changes_since, has_change, record_change,
    get_last_sync_time, set_last_sync_time
)
from sqlite_sync.conflict import ConflictResolver, Conflict


class SyncProtocol:
    """Handles the sync protocol between a local database and remote peers."""

    def __init__(self, conn: sqlite3.Connection, device_id: str,
                 conflict_resolver: Optional[ConflictResolver] = None):
        self.conn = conn
        self.device_id = device_id
        self.resolver = conflict_resolver or ConflictResolver("last-write-wins")

    def get_outgoing_changes(self, since: float = 0) -> list:
        """Get local changes to send to peers."""
        return get_changes_since(
            self.conn, since_timestamp=since, exclude_device=None
        )

    def get_local_changes_only(self, since: float = 0) -> list:
        """Get only changes made on this device."""
        rows = self.conn.execute(
            """SELECT change_id, table_name, row_id, operation, data,
                      timestamp, device_id, vector_clock
               FROM _sync_changelog
               WHERE timestamp > ? AND device_id = ?
               ORDER BY timestamp ASC""",
            (since, self.device_id)
        ).fetchall()

        return [
            {
                "change_id": r[0], "table_name": r[1], "row_id": r[2],
                "operation": r[3], "data": json.loads(r[4]) if r[4] else None,
                "timestamp": r[5], "device_id": r[6],
                "vector_clock": json.loads(r[7]) if r[7] else {},
            }
            for r in rows
        ]

    def apply_remote_changes(self, changes: list) -> dict:
        """Apply changes received from a remote peer.

        Returns stats dict: {applied, skipped, conflicts}
        """
        stats = {"applied": 0, "skipped": 0, "conflicts": 0}

        for change in changes:
            change_id = change["change_id"]

            # Skip if already applied
            if has_change(self.conn, change_id):
                stats["skipped"] += 1
                continue

            # Check for conflicts (same row modified locally)
            conflict = self._detect_conflict(change)
            if conflict:
                resolved = self.resolver.resolve(conflict)
                stats["conflicts"] += 1

                if resolved.resolution == "local":
                    # Keep local, just record the remote change as seen
                    record_change(
                        self.conn, change["table_name"], change["row_id"],
                        change["operation"], change["data"],
                        change["device_id"], change.get("vector_clock")
                    )
                    stats["skipped"] += 1
                    continue
                elif resolved.resolution in ("remote", "merged"):
                    change["data"] = resolved.merged_data

            # Apply the change
            try:
                self._apply_change(change)
                # Record in changelog
                record_change(
                    self.conn, change["table_name"], change["row_id"],
                    change["operation"], change["data"],
                    change["device_id"], change.get("vector_clock")
                )
                stats["applied"] += 1
            except Exception as e:
                print(f"Error applying change {change_id}: {e}")
                stats["skipped"] += 1

        self.conn.commit()
        return stats

    def _detect_conflict(self, remote_change: dict) -> Optional[Conflict]:
        """Detect if a remote change conflicts with a local change."""
        last_sync = get_last_sync_time(self.conn)

        local_changes = self.conn.execute(
            """SELECT change_id, table_name, row_id, operation, data,
                      timestamp, device_id
               FROM _sync_changelog
               WHERE table_name = ? AND row_id = ?
                 AND device_id = ? AND timestamp > ?
               ORDER BY timestamp DESC LIMIT 1""",
            (remote_change["table_name"], remote_change["row_id"],
             self.device_id, last_sync)
        ).fetchone()

        if not local_changes:
            return None

        return Conflict(
            table_name=remote_change["table_name"],
            row_id=remote_change["row_id"],
            local_change={
                "data": json.loads(local_changes[4]) if local_changes[4] else None,
                "timestamp": local_changes[5],
                "operation": local_changes[3],
            },
            remote_change={
                "data": remote_change.get("data"),
                "timestamp": remote_change.get("timestamp", 0),
                "operation": remote_change.get("operation"),
            },
        )

    def _apply_change(self, change: dict):
        """Apply a single change to the actual database tables."""
        table = change["table_name"]
        operation = change["operation"]
        data = change["data"]
        row_id = change["row_id"]

        # Skip internal tables
        if table.startswith("_sync_"):
            return

        if operation == "INSERT" and data:
            columns = ", ".join(data.keys())
            placeholders = ", ".join(["?"] * len(data))
            values = list(data.values())
            self.conn.execute(
                f"INSERT OR REPLACE INTO {table} ({columns}) VALUES ({placeholders})",
                values
            )

        elif operation == "UPDATE" and data:
            set_clause = ", ".join([f"{k} = ?" for k in data.keys()])
            values = list(data.values())
            # Try to find the primary key column
            pk_col = self._get_pk_column(table)
            if pk_col and pk_col in data:
                self.conn.execute(
                    f"UPDATE {table} SET {set_clause} WHERE {pk_col} = ?",
                    values + [data[pk_col]]
                )
            else:
                # Fallback: use rowid
                self.conn.execute(
                    f"UPDATE {table} SET {set_clause} WHERE rowid = ?",
                    values + [row_id]
                )

        elif operation == "DELETE":
            pk_col = self._get_pk_column(table)
            if pk_col:
                self.conn.execute(
                    f"DELETE FROM {table} WHERE {pk_col} = ?",
                    (row_id,)
                )
            else:
                self.conn.execute(
                    f"DELETE FROM {table} WHERE rowid = ?",
                    (row_id,)
                )

    def _get_pk_column(self, table: str) -> Optional[str]:
        """Get the primary key column name for a table."""
        try:
            info = self.conn.execute(f"PRAGMA table_info({table})").fetchall()
            for col in info:
                if col[5] == 1:  # pk flag
                    return col[1]
        except Exception:
            pass
        return None

    def create_sync_message(self, msg_type: str, **kwargs) -> dict:
        """Create a sync protocol message."""
        return {
            "type": msg_type,
            "device_id": self.device_id,
            **kwargs,
        }

    def handle_sync_message(self, message: dict) -> dict:
        """Handle an incoming sync protocol message.

        Message types:
            - "request_changes": Peer wants changes since a timestamp
            - "push_changes": Peer is sending changes
            - "ping": Health check
        """
        msg_type = message.get("type", "")

        if msg_type == "request_changes":
            since = message.get("since", 0)
            changes = get_changes_since(
                self.conn, since,
                exclude_device=message.get("device_id")
            )
            return self.create_sync_message("push_changes", changes=changes)

        elif msg_type == "push_changes":
            changes = message.get("changes", [])
            stats = self.apply_remote_changes(changes)
            set_last_sync_time(self.conn, max(
                (c.get("timestamp", 0) for c in changes), default=0
            ))
            return self.create_sync_message("ack", stats=stats)

        elif msg_type == "ping":
            return self.create_sync_message("pong")

        return self.create_sync_message("error", error="Unknown message type")
