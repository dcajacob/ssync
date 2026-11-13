"""Linux filesystem boundary for receiver payloads and private state.

Every component is opened relative to an already opened directory, without
following symlinks. The receiver root must be owned by the service user and
must not be writable by untrusted local users (including directory renames).
"""

from __future__ import annotations

import os
import re
import stat
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO, cast

STATE_DIR = ".ssync-state"
# sockaddr_un holds the path and its terminator: 108 bytes on Linux, 104 on BSDs.
UNIX_SOCKET_PATH_MAX = 107 if sys.platform.startswith("linux") else 103
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_STAGING_NAME = re.compile(r"\.[0-9a-f]{32}\.(?:part|tmp)$")


def unix_socket_path_problem(path: Path) -> str | None:
    """Why a Unix socket cannot live at this path, if it is too long to."""
    length = len(os.fsencode(str(path)))
    if length <= UNIX_SOCKET_PATH_MAX:
        return None
    return (
        f"socket path is {length} bytes, over the {UNIX_SOCKET_PATH_MAX}-byte limit "
        "for Unix sockets"
    )


def payload_parts(name: str) -> tuple[str, ...]:
    path = Path(name)
    if not name or "\0" in name or path.is_absolute() or ".." in path.parts:
        raise ValueError("invalid relative payload path")
    parts = path.parts
    if not parts or any(p.startswith(".ssync") or _STAGING_NAME.fullmatch(p) for p in parts):
        raise ValueError("reserved receiver path")
    return parts


class ReceiverStorage:
    def __init__(self, root: Path) -> None:
        self.root = root

    @contextmanager
    def parent(
        self, relative: str, *, internal: bool = False, create: bool = False
    ) -> Iterator[tuple[int, str]]:
        parts = Path(relative).parts if internal else payload_parts(relative)
        if not parts or Path(relative).is_absolute() or ".." in parts or "\0" in relative:
            raise ValueError("invalid storage path")
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(self.root, _DIRECTORY)
        try:
            for component in parts[:-1]:
                if create:
                    try:
                        os.mkdir(component, mode=0o700, dir_fd=fd)
                    except FileExistsError:
                        pass
                next_fd = os.open(component, _DIRECTORY, dir_fd=fd)
                os.close(fd)
                fd = next_fd
            yield fd, parts[-1]
        finally:
            os.close(fd)

    def open(self, relative: str, mode: str = "rb", *, internal: bool = False) -> BinaryIO:
        flags = {
            "rb": os.O_RDONLY,
            "r+b": os.O_RDWR,
            "xb": os.O_RDWR | os.O_CREAT | os.O_EXCL,
            "wb": os.O_RDWR | os.O_CREAT | os.O_TRUNC,
        }[mode]
        with self.parent(relative, internal=internal, create=mode in {"xb", "wb"}) as (fd, name):
            # Open nonblocking so a malicious FIFO/device cannot hang the receiver.
            raw = os.open(name, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=fd)
        try:
            if not stat.S_ISREG(os.fstat(raw).st_mode):
                raise ValueError("receiver storage requires a regular file")
            return cast(BinaryIO, os.fdopen(raw, mode.replace("x", "w")))
        except BaseException:
            os.close(raw)
            raise

    def unlink(self, relative: str, *, internal: bool = True) -> None:
        with self.parent(relative, internal=internal) as (fd, name):
            try:
                os.unlink(name, dir_fd=fd)
            except FileNotFoundError:
                pass

    def replace(self, source: str, destination: str, *, destination_internal: bool = False) -> None:
        with self.parent(source, internal=True) as (src, src_name):
            with self.parent(destination, internal=destination_internal, create=True) as (
                dst,
                name,
            ):
                os.replace(src_name, name, src_dir_fd=src, dst_dir_fd=dst)

    def write_journal(self, data: bytes) -> None:
        temp = f"{STATE_DIR}/journal.tmp"
        with self.open(temp, "wb", internal=True) as stream:
            stream.write(data)
            stream.flush()
        self.replace(temp, f"{STATE_DIR}/journal.json", destination_internal=True)
