"""
PipelineContext — shared key/value state that flows through every pipeline step.
"""

from __future__ import annotations

import copy
from typing import Any, Dict, Optional


class PipelineContext:
    """
    Shared mutable state that is passed between steps in a pipeline.

    Supports snapshotting and restoring state, making it safe to implement
    branching, rollback, or speculative execution patterns.
    """

    def __init__(self, initial: Optional[Dict[str, Any]] = None) -> None:
        self._data: Dict[str, Any] = dict(initial or {})

    # ------------------------------------------------------------------
    # Core accessors
    # ------------------------------------------------------------------

    def get(self, key: str, default: Any = None) -> Any:
        """Return the value stored under *key*, or *default* if absent."""
        return self._data.get(key, default)

    def set(self, key: str, value: Any) -> None:
        """Store *value* under *key*, overwriting any existing value."""
        self._data[key] = value

    def delete(self, key: str) -> None:
        """Remove *key* from the context (no-op if absent)."""
        self._data.pop(key, None)

    def has(self, key: str) -> bool:
        """Return True if *key* is present in the context."""
        return key in self._data

    # ------------------------------------------------------------------
    # Bulk operations
    # ------------------------------------------------------------------

    def merge(self, data: Dict[str, Any]) -> None:
        """
        Merge *data* into the context, overwriting any conflicting keys.

        Args:
            data: A dictionary whose keys/values will be added to or
                  updated in the current context.
        """
        self._data.update(data)

    def keys(self):
        """Return a view of all keys currently stored in the context."""
        return self._data.keys()

    def items(self):
        """Return a view of all (key, value) pairs in the context."""
        return self._data.items()

    def to_dict(self) -> Dict[str, Any]:
        """Return a shallow copy of the underlying data dictionary."""
        return dict(self._data)

    # ------------------------------------------------------------------
    # Snapshot / restore
    # ------------------------------------------------------------------

    def snapshot(self) -> Dict[str, Any]:
        """
        Capture the current state and return it as a deep-copied dictionary.

        The returned snapshot is independent of the live context; subsequent
        mutations to the context do not affect it.

        Returns:
            A deep copy of the current context data.
        """
        return copy.deepcopy(self._data)

    def restore(self, snapshot: Dict[str, Any]) -> None:
        """
        Overwrite the current context state with a previously captured snapshot.

        Args:
            snapshot: A dictionary previously returned by :meth:`snapshot`.
        """
        self._data = copy.deepcopy(snapshot)

    # ------------------------------------------------------------------
    # Dunder helpers
    # ------------------------------------------------------------------

    def __repr__(self) -> str:  # pragma: no cover
        return f"PipelineContext({self._data!r})"

    def __contains__(self, key: str) -> bool:
        return key in self._data

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self._data[key] = value
