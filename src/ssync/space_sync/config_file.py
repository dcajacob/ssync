"""TOML config file discovery and loading.

Sections: ``[global]`` (shared), ``[node]`` (the `ssyncd` daemon) and
``[monitor]``. Files are read lowest precedence first:
``~/.config/ssync/config.toml``, ``~/.ssync.toml``, ``./.ssync.toml``;
command-line options override them all.
"""

from __future__ import annotations

import importlib
import math
import re
import sys
from pathlib import Path
from typing import Any, Final, cast

from .fec import parse_fec_spec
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
    "fec": "",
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

_BARE_KEY_RE: Final[re.Pattern[str]] = re.compile(r"[A-Za-z0-9_-]+")
_DEC_INT_RE: Final[re.Pattern[str]] = re.compile(r"^[+-]?(?:0|[1-9](?:_?[0-9])*)$")
_HEX_INT_RE: Final[re.Pattern[str]] = re.compile(r"^0x[0-9A-Fa-f](?:_?[0-9A-Fa-f])*$")
_OCT_INT_RE: Final[re.Pattern[str]] = re.compile(r"^0o[0-7](?:_?[0-7])*$")
_BIN_INT_RE: Final[re.Pattern[str]] = re.compile(r"^0b[01](?:_?[01])*$")
_FLOAT_RE: Final[re.Pattern[str]] = re.compile(
    r"^[+-]?(?:0|[1-9](?:_?[0-9])*)"
    r"(?:\.[0-9](?:_?[0-9])*(?:[eE][+-]?[0-9](?:_?[0-9])*)?|[eE][+-]?[0-9](?:_?[0-9])*)$"
)
_SPECIAL_FLOATS: Final[frozenset[str]] = frozenset(
    {"inf", "+inf", "-inf", "nan", "+nan", "-nan"}
)
_BASIC_ESCAPES: Final[dict[str, str]] = {
    "b": "\b",
    "t": "\t",
    "n": "\n",
    "f": "\f",
    "r": "\r",
    '"': '"',
    "\\": "\\",
}


def _skip_ws(line: str, pos: int) -> int:
    while pos < len(line) and line[pos] in {" ", "\t"}:
        pos += 1
    return pos


def _parse_basic_string(line: str, pos: int, lineno: int) -> tuple[str, int]:
    if line.startswith('"""', pos):
        raise ValueError(f"line {lineno}: multi-line TOML strings require Python 3.11+ or tomli")
    pos += 1
    chars: list[str] = []
    while pos < len(line):
        ch = line[pos]
        if ch == '"':
            return "".join(chars), pos + 1
        if ch == "\\":
            pos += 1
            if pos >= len(line):
                raise ValueError(f"line {lineno}: unterminated escape sequence")
            esc = line[pos]
            if esc in _BASIC_ESCAPES:
                chars.append(_BASIC_ESCAPES[esc])
                pos += 1
            elif esc in {"u", "U"}:
                width = 4 if esc == "u" else 8
                hex_part = line[pos + 1 : pos + 1 + width]
                if len(hex_part) != width or any(
                    c not in "0123456789abcdefABCDEF" for c in hex_part
                ):
                    raise ValueError(f"line {lineno}: invalid Unicode escape \\{esc}{hex_part}")
                codepoint = int(hex_part, 16)
                if 0xD800 <= codepoint <= 0xDFFF or codepoint > 0x10FFFF:
                    raise ValueError(
                        f"line {lineno}: invalid Unicode scalar value U+{codepoint:04X}"
                    )
                chars.append(chr(codepoint))
                pos += 1 + width
            else:
                raise ValueError(f"line {lineno}: invalid escape sequence \\{esc}")
            continue
        code = ord(ch)
        if (code < 0x20 and ch != "\t") or code == 0x7F:
            raise ValueError(f"line {lineno}: unescaped control character in string")
        chars.append(ch)
        pos += 1
    raise ValueError(f"line {lineno}: unterminated basic string")


def _parse_literal_string(line: str, pos: int, lineno: int) -> tuple[str, int]:
    if line.startswith("'''", pos):
        raise ValueError(f"line {lineno}: multi-line TOML strings require Python 3.11+ or tomli")
    pos += 1
    start = pos
    while pos < len(line):
        ch = line[pos]
        if ch == "'":
            return line[start:pos], pos + 1
        code = ord(ch)
        if (code < 0x20 and ch != "\t") or code == 0x7F:
            raise ValueError(f"line {lineno}: unescaped control character in string")
        pos += 1
    raise ValueError(f"line {lineno}: unterminated literal string")


def _parse_key_segment(line: str, pos: int, lineno: int) -> tuple[str, int]:
    if pos >= len(line):
        raise ValueError(f"line {lineno}: expected key")
    if line[pos] == '"':
        return _parse_basic_string(line, pos, lineno)
    if line[pos] == "'":
        return _parse_literal_string(line, pos, lineno)
    match = _BARE_KEY_RE.match(line, pos)
    if match is None:
        raise ValueError(f"line {lineno}: invalid key near {line[pos:]!r}")
    return match.group(0), match.end()


def _parse_dotted_key(line: str, pos: int, lineno: int) -> tuple[tuple[str, ...], int]:
    parts: list[str] = []
    while True:
        part, pos = _parse_key_segment(line, pos, lineno)
        parts.append(part)
        pos = _skip_ws(line, pos)
        if pos < len(line) and line[pos] == ".":
            pos = _skip_ws(line, pos + 1)
            continue
        return tuple(parts), pos


def _parse_value(line: str, pos: int, lineno: int) -> tuple[object, int]:
    if pos >= len(line) or line[pos] == "#":
        raise ValueError(f"line {lineno}: missing value")
    ch = line[pos]
    if ch == '"':
        return _parse_basic_string(line, pos, lineno)
    if ch == "'":
        return _parse_literal_string(line, pos, lineno)
    if ch in {"[", "{"}:
        raise ValueError(
            f"line {lineno}: TOML arrays and inline tables require Python 3.11+ or tomli"
        )
    end = pos
    while end < len(line) and line[end] not in {" ", "\t", "#"}:
        end += 1
    token = line[pos:end]
    if token == "true":
        return True, end
    if token == "false":
        return False, end
    if token in _SPECIAL_FLOATS:
        return float(token), end
    if _DEC_INT_RE.match(token):
        return int(token.replace("_", ""), 10), end
    if _HEX_INT_RE.match(token):
        return int(token.replace("_", ""), 16), end
    if _OCT_INT_RE.match(token):
        return int(token.replace("_", ""), 8), end
    if _BIN_INT_RE.match(token):
        return int(token.replace("_", ""), 2), end
    if _FLOAT_RE.match(token):
        return float(token.replace("_", "")), end
    raise ValueError(f"line {lineno}: invalid TOML value {token!r}")


def _loads_toml_subset(text: str) -> dict[str, Any]:
    """Parse ssync's flat TOML config subset on Python 3.9-3.10 without external deps."""
    root: dict[str, Any] = {}
    current: dict[str, Any] = root
    defined_tables: set[tuple[str, ...]] = set()

    for lineno, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line.rstrip("\r\n")
        pos = _skip_ws(line, 0)
        if pos >= len(line) or line[pos] == "#":
            continue
        if line[pos] == "[":
            if line.startswith("[[", pos):
                raise ValueError(f"line {lineno}: arrays of tables require Python 3.11+ or tomli")
            pos = _skip_ws(line, pos + 1)
            table_path, pos = _parse_dotted_key(line, pos, lineno)
            if pos >= len(line) or line[pos] != "]":
                raise ValueError(f"line {lineno}: expected ']' after table header")
            pos = _skip_ws(line, pos + 1)
            if pos < len(line) and line[pos] != "#":
                raise ValueError(f"line {lineno}: unexpected text after table header")
            if table_path in defined_tables:
                raise ValueError(f"line {lineno}: duplicate table [{'.'.join(table_path)}]")
            defined_tables.add(table_path)
            target = root
            for segment in table_path:
                existing = target.get(segment)
                if existing is None:
                    existing = {}
                    target[segment] = existing
                elif not isinstance(existing, dict):
                    raise ValueError(
                        f"line {lineno}: cannot redefine key {segment!r} as a table"
                    )
                target = existing
            current = target
            continue

        key_path, pos = _parse_dotted_key(line, pos, lineno)
        if pos >= len(line) or line[pos] != "=":
            raise ValueError(f"line {lineno}: expected '=' after key")
        pos = _skip_ws(line, pos + 1)
        value, pos = _parse_value(line, pos, lineno)
        pos = _skip_ws(line, pos)
        if pos < len(line) and line[pos] != "#":
            raise ValueError(f"line {lineno}: unexpected trailing text {line[pos:]!r}")

        target = current
        for segment in key_path[:-1]:
            existing = target.get(segment)
            if existing is None:
                existing = {}
                target[segment] = existing
            elif not isinstance(existing, dict):
                raise ValueError(f"line {lineno}: cannot index into non-table {segment!r}")
            target = existing
        leaf = key_path[-1]
        if leaf in target:
            raise ValueError(f"line {lineno}: duplicate key {leaf!r}")
        target[leaf] = value

    return root


if sys.version_info >= (3, 11):
    import tomllib

    def _parse_toml(text: str) -> dict[str, Any]:
        try:
            return tomllib.loads(text)
        except tomllib.TOMLDecodeError as exc:
            raise ValueError(str(exc)) from exc
else:

    def _parse_toml(text: str) -> dict[str, Any]:
        try:
            tomli = importlib.import_module("tomli")
        except ModuleNotFoundError:
            return _loads_toml_subset(text)
        try:
            return cast(dict[str, Any], tomli.loads(text))
        except tomli.TOMLDecodeError as exc:
            raise ValueError(str(exc)) from exc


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
    if key == "fec":
        try:
            return parse_fec_spec(value).name
        except ValueError as exc:
            raise ValueError(f"fec in {path}: {exc}") from None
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
            doc = _parse_toml(path.read_bytes().decode("utf-8"))
        except OSError as exc:
            raise ValueError(f"Could not read config file {path}: {exc}") from exc
        except (ValueError, UnicodeDecodeError) as exc:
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
