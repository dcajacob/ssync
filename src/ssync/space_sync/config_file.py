"""TOML config file discovery and loading.

Sections: ``[global]`` (shared), ``[node]`` (the `ssyncd` daemon) and
``[monitor]``. Files are read lowest precedence first:
``~/.config/ssync/config.toml``, ``~/.ssync.toml``, ``./.ssync.toml``;
command-line options override them all.
"""

from __future__ import annotations

import math
import tomllib
from pathlib import Path
from typing import Any, Final

from .types import dscp_named

_LOG_LEVEL_CHOICES: Final[frozenset[str]] = frozenset(
    {"CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"}
)

# Key -> example of its type. A directory may also be `false`, which turns it off.
_GLOBAL_KEYS: Final[dict[str, object]] = {"log_level": "INFO"}

_NODE_KEYS: Final[dict[str, object]] = {
    "peer": "",
    "bind_host": "",
    "bind_port": 0,
    "root": Path(),
    "inbox": Path(),
    "outbox": Path(),
    "outbox_prefix": "",
    "allow_browse": True,
    "allow_delete": True,
    "allow_anywhere": False,
    "open_loop_passes": 0,
    "pass_interval_s": 0.0,
    "max_repair_rounds": 0,
    "max_data_rate_bps": 0,
    "dscp": "",
    "chunk_size": 0,
    "checksum_type": "",
    "hash_first": False,
    "auto_list": True,
    "wait_for_pass": False,
    "control_socket": Path(),
    "control_group": "",
}

_MONITOR_KEYS: Final[dict[str, object]] = {
    "output_dir": Path(),
    "refresh_interval_s": 0.0,
    "monitor_ipc_socket": Path(),
    "node_port": 0,
    "control_socket": Path(),
}

_SECTIONS: Final[dict[str, dict[str, object]]] = {
    "global": _GLOBAL_KEYS,
    "node": _NODE_KEYS,
    "monitor": _MONITOR_KEYS,
}

# Directories the node can run without.
_OPTIONAL_DIRECTORIES: Final[frozenset[str]] = frozenset({"inbox", "outbox"})


def _config_file_paths() -> list[Path]:
    """Lowest precedence first: XDG-style home config, then ~/.ssync.toml, then cwd."""
    home = Path.home()
    return [
        home / ".config" / "ssync" / "config.toml",
        home / ".ssync.toml",
        Path.cwd() / ".ssync.toml",
    ]


def _coerce_value(key: str, value: object, example: object, *, path: Path) -> object:
    kind = type(value).__name__
    if isinstance(example, Path):
        if value is False and key in _OPTIONAL_DIRECTORIES:
            return False
        if not isinstance(value, str) or not value:
            hint = " (or false to turn it off)" if key in _OPTIONAL_DIRECTORIES else ""
            raise ValueError(f"{key} in {path} must be a path{hint}, got {kind}")
        return Path(value)
    if key == "log_level":
        if not isinstance(value, str) or value.upper() not in _LOG_LEVEL_CHOICES:
            raise ValueError(
                f"Invalid log_level {value!r} in {path}; choices: {sorted(_LOG_LEVEL_CHOICES)}"
            )
        return value.upper()
    if key == "checksum_type":
        if not isinstance(value, str) or value not in {"sha256", "crc32", "none"}:
            raise ValueError(f"checksum_type in {path} must be sha256, crc32 or none")
        return value
    if key == "dscp":
        try:
            return dscp_named(value)
        except ValueError:
            raise ValueError(f"dscp in {path} must be le, cs1, none or 0 to 63") from None
    if isinstance(example, bool):
        if not isinstance(value, bool):
            raise ValueError(f"{key} in {path} must be a boolean")
        return value
    if isinstance(example, int):
        if type(value) is not int:
            raise ValueError(f"{key} in {path} must be an integer")
        return value
    if isinstance(example, float):
        if (
            not isinstance(value, (int, float))
            or isinstance(value, bool)
            or not math.isfinite(value)
        ):
            raise ValueError(f"{key} in {path} must be a finite number")
        return value
    if not isinstance(value, str):
        raise ValueError(f"{key} in {path} must be a string, got {kind}")
    return value


def load_cli_config_defaults(command: str, explicit: Path | None = None) -> dict[str, Any]:
    """Merged TOML defaults for one section (``node`` or ``monitor``).

    With ``explicit`` (e.g. a service's /etc/ssync/node.toml), only that file is
    read, and it must exist. Only [global] and the named section are used;
    unknown sections and keys are errors, so a typo cannot be silently ignored.
    """
    if command not in _SECTIONS or command == "global":
        raise ValueError(f"unsupported command for config: {command!r}")
    if explicit is not None and not explicit.is_file():
        raise ValueError(f"Config file {explicit} does not exist")
    paths = [explicit] if explicit is not None else _config_file_paths()

    merged: dict[str, Any] = {}
    for path in paths:
        if not path.is_file():
            continue
        try:
            doc = tomllib.loads(path.read_bytes().decode("utf-8"))
        except OSError as exc:
            raise ValueError(f"Could not read config file {path}: {exc}") from exc
        except (tomllib.TOMLDecodeError, UnicodeDecodeError) as exc:
            raise ValueError(f"Invalid TOML in config file {path}: {exc}") from exc
        for table_name, table in doc.items():
            if table_name not in _SECTIONS:
                raise ValueError(
                    f"Unknown config section [{table_name}] in {path}: "
                    f"allowed sections are {sorted(_SECTIONS)}"
                )
            if not isinstance(table, dict):
                raise ValueError(f"Invalid [{table_name}] in {path}: expected a table")
            keys = _SECTIONS[table_name]
            unknown = sorted(set(table) - set(keys))
            if unknown:
                joined = ", ".join(repr(k) for k in unknown)
                raise ValueError(f"Unknown config key(s) in [{table_name}] of {path}: {joined}")
            if table_name in {"global", command}:
                for key, value in table.items():
                    merged[key] = _coerce_value(key, value, keys[key], path=path)
    return merged
