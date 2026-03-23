"""Conflict resolution strategies for sync operations."""

import json
from typing import Callable, Optional
from dataclasses import dataclass, field


@dataclass
class Conflict:
    """Represents a sync conflict."""
    table_name: str
    row_id: str
    local_change: dict
    remote_change: dict
    resolution: Optional[str] = None  # "local", "remote", "merged", "manual"
    merged_data: Optional[dict] = None


class ConflictResolver:
    """Pluggable conflict resolution for sync operations."""

    def __init__(self, strategy: str = "last-write-wins",
                 custom_resolver: Optional[Callable] = None):
        """
        Args:
            strategy: "last-write-wins", "first-write-wins", "manual", "custom"
            custom_resolver: Function(Conflict) -> Conflict with resolution set
        """
        self.strategy = strategy
        self.custom_resolver = custom_resolver
        self.manual_queue: list = []

    def resolve(self, conflict: Conflict) -> Conflict:
        """Resolve a conflict based on the configured strategy."""
        if self.strategy == "last-write-wins":
            return self._last_write_wins(conflict)
        elif self.strategy == "first-write-wins":
            return self._first_write_wins(conflict)
        elif self.strategy == "manual":
            return self._manual(conflict)
        elif self.strategy == "custom" and self.custom_resolver:
            return self.custom_resolver(conflict)
        elif self.strategy == "field-merge":
            return self._field_merge(conflict)
        else:
            return self._last_write_wins(conflict)

    def _last_write_wins(self, conflict: Conflict) -> Conflict:
        """Most recent change wins."""
        local_ts = conflict.local_change.get("timestamp", 0)
        remote_ts = conflict.remote_change.get("timestamp", 0)

        if remote_ts >= local_ts:
            conflict.resolution = "remote"
            conflict.merged_data = conflict.remote_change.get("data")
        else:
            conflict.resolution = "local"
            conflict.merged_data = conflict.local_change.get("data")
        return conflict

    def _first_write_wins(self, conflict: Conflict) -> Conflict:
        """First change wins (preserve original)."""
        local_ts = conflict.local_change.get("timestamp", 0)
        remote_ts = conflict.remote_change.get("timestamp", 0)

        if local_ts <= remote_ts:
            conflict.resolution = "local"
            conflict.merged_data = conflict.local_change.get("data")
        else:
            conflict.resolution = "remote"
            conflict.merged_data = conflict.remote_change.get("data")
        return conflict

    def _manual(self, conflict: Conflict) -> Conflict:
        """Queue conflict for manual resolution."""
        conflict.resolution = "manual"
        self.manual_queue.append(conflict)
        # Keep local version until manually resolved
        conflict.merged_data = conflict.local_change.get("data")
        return conflict

    def _field_merge(self, conflict: Conflict) -> Conflict:
        """Merge at field level: take the most recent value for each field."""
        local_data = conflict.local_change.get("data") or {}
        remote_data = conflict.remote_change.get("data") or {}
        local_ts = conflict.local_change.get("timestamp", 0)
        remote_ts = conflict.remote_change.get("timestamp", 0)

        # Start with older data, overlay newer
        if local_ts <= remote_ts:
            merged = {**local_data, **remote_data}
        else:
            merged = {**remote_data, **local_data}

        conflict.resolution = "merged"
        conflict.merged_data = merged
        return conflict

    def get_pending_conflicts(self) -> list:
        """Get conflicts waiting for manual resolution."""
        return [c for c in self.manual_queue if c.resolution == "manual"]

    def resolve_manual(self, index: int, keep: str = "local"):
        """Resolve a manual conflict.

        Args:
            index: Index in the manual queue
            keep: "local" or "remote"
        """
        if 0 <= index < len(self.manual_queue):
            conflict = self.manual_queue[index]
            if keep == "remote":
                conflict.resolution = "remote"
                conflict.merged_data = conflict.remote_change.get("data")
            else:
                conflict.resolution = "local"
                conflict.merged_data = conflict.local_change.get("data")
            return conflict
        return None
