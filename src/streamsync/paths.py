"""Dotted-path helpers for nested event payloads."""

from typing import Any


def split_path(path: str) -> list[str]:
    """Split a dotted path into segments."""
    if not path:
        raise ValueError("path must not be empty")
    return [part for part in path.split(".") if part]


def get_path(data: Any, path: str, default: Any = None) -> Any:
    """Read a nested value using a dotted path."""
    current = data
    for part in split_path(path):
        if isinstance(current, dict) and part in current:
            current = current[part]
        else:
            return default
    return current


def set_path(data: dict[str, Any], path: str, value: Any) -> None:
    """Write a nested value using a dotted path, creating objects as needed."""
    parts = split_path(path)
    current: dict[str, Any] = data
    for part in parts[:-1]:
        next_value = current.get(part)
        if not isinstance(next_value, dict):
            next_value = {}
            current[part] = next_value
        current = next_value
    current[parts[-1]] = value


def delete_path(data: dict[str, Any], path: str) -> bool:
    """Delete a nested value. Returns True if a value was removed."""
    parts = split_path(path)
    current: Any = data
    for part in parts[:-1]:
        if not isinstance(current, dict) or part not in current:
            return False
        current = current[part]
    if isinstance(current, dict) and parts[-1] in current:
        del current[parts[-1]]
        return True
    return False


def has_path(data: Any, path: str) -> bool:
    """Return True if the dotted path exists."""
    sentinel = object()
    return get_path(data, path, default=sentinel) is not sentinel
