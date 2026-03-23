"""FastAPI + WebSocket sync server: relays changes between clients."""

import json
import time
import sqlite3
import asyncio
from typing import Optional, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
import uvicorn

from sqlite_sync.changelog import init_changelog, get_device_id, record_change, get_changes_since
from sqlite_sync.sync_protocol import SyncProtocol
from sqlite_sync.conflict import ConflictResolver


class SyncServer:
    """Central sync server that relays changes between connected clients.

    Usage:
        server = SyncServer(db_path="sync_server.db")
        server.run(host="0.0.0.0", port=8765)
    """

    def __init__(self, db_path: str = "sync_server.db",
                 conflict_strategy: str = "last-write-wins"):
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")
        init_changelog(self.conn)
        self.device_id = get_device_id(self.conn)

        self.resolver = ConflictResolver(conflict_strategy)
        self.protocol = SyncProtocol(self.conn, self.device_id, self.resolver)

        self.app = FastAPI(title="sqlite-sync server")
        self.clients: Set[WebSocket] = set()
        self._setup_routes()

    def _setup_routes(self):
        app = self.app

        @app.websocket("/sync")
        async def sync_endpoint(ws: WebSocket):
            await ws.accept()
            self.clients.add(ws)
            client_device = "unknown"

            try:
                while True:
                    raw = await ws.receive_text()
                    message = json.loads(raw)
                    client_device = message.get("device_id", "unknown")

                    response = self._handle_message(message)
                    await ws.send_text(json.dumps(response))

                    # Broadcast changes to other clients
                    if message.get("type") == "push_changes":
                        await self._broadcast(message, exclude=ws)

            except WebSocketDisconnect:
                pass
            except Exception as e:
                print(f"Client error ({client_device}): {e}")
            finally:
                self.clients.discard(ws)

        @app.get("/")
        async def index():
            return {
                "service": "sqlite-sync",
                "version": "0.1.0",
                "clients_connected": len(self.clients),
                "device_id": self.device_id,
            }

        @app.get("/status")
        async def status():
            return {
                "clients": len(self.clients),
                "device_id": self.device_id,
                "db_path": self.db_path,
                "changelog_entries": self._count_changes(),
            }

        @app.get("/changes")
        async def changes(since: float = 0, limit: int = 100):
            return get_changes_since(self.conn, since, limit=limit)

    def _handle_message(self, message: dict) -> dict:
        """Handle an incoming sync message from a client."""
        msg_type = message.get("type", "")

        if msg_type == "push_changes":
            changes = message.get("changes", [])
            stats = {"applied": 0, "skipped": 0}

            for change in changes:
                try:
                    # Store in server's changelog
                    from sqlite_sync.changelog import has_change
                    if not has_change(self.conn, change["change_id"]):
                        record_change(
                            self.conn,
                            change["table_name"],
                            change["row_id"],
                            change["operation"],
                            change.get("data"),
                            change["device_id"],
                            change.get("vector_clock"),
                        )
                        stats["applied"] += 1
                    else:
                        stats["skipped"] += 1
                except Exception as e:
                    print(f"Error storing change: {e}")
                    stats["skipped"] += 1

            self.conn.commit()
            return {
                "type": "ack",
                "device_id": self.device_id,
                "stats": stats,
            }

        elif msg_type == "request_changes":
            since = message.get("since", 0)
            requester = message.get("device_id", "")
            changes = get_changes_since(
                self.conn, since, exclude_device=requester
            )
            return {
                "type": "push_changes",
                "device_id": self.device_id,
                "changes": changes,
            }

        elif msg_type == "ping":
            return {"type": "pong", "device_id": self.device_id}

        return {"type": "error", "error": f"Unknown message type: {msg_type}"}

    async def _broadcast(self, message: dict, exclude: Optional[WebSocket] = None):
        """Broadcast a message to all connected clients except the sender."""
        data = json.dumps(message)
        disconnected = set()

        for client in self.clients:
            if client is exclude:
                continue
            try:
                await client.send_text(data)
            except Exception:
                disconnected.add(client)

        self.clients -= disconnected

    def _count_changes(self) -> int:
        row = self.conn.execute("SELECT COUNT(*) FROM _sync_changelog").fetchone()
        return row[0] if row else 0

    def run(self, host: str = "0.0.0.0", port: int = 8765):
        """Start the sync server."""
        print(f"  sqlite-sync server running at http://{host}:{port}")
        print(f"  WebSocket endpoint: ws://{host}:{port}/sync")
        uvicorn.run(self.app, host=host, port=port)


def create_app(db_path: str = "sync_server.db") -> FastAPI:
    """Create a FastAPI app for the sync server (for use with uvicorn)."""
    server = SyncServer(db_path=db_path)
    return server.app
