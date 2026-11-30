"""Linux filesystem boundary for receiver payloads and private state.

Every component is opened relative to an already opened directory, without
following symlinks. The receiver root must be owned by the service user and
must not be writable by untrusted local users (including directory renames).
"""

from __future__ import annotations

import os
import re
import shutil
import stat
import sys
import tempfile
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO, cast

from .checksums import stream_digest
from .types import ChecksumType

ReceiptDigest = tuple[ChecksumType, bytes]

STATE_DIR = ".ssync-state"
# sockaddr_un holds the path and its terminator: 108 bytes on Linux, 104 on BSDs.
UNIX_SOCKET_PATH_MAX = 107 if sys.platform.startswith("linux") else 103
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_STAGING_NAME = re.compile(r"\.[0-9a-f]{32}\.(?:part|tmp)$")


def file_identity(value: os.stat_result) -> tuple[int, int, int, int, int]:
    return value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns


def check_file_version(
    path: Path, expected: tuple[int, ...] | None, digest: ReceiptDigest | None = None
) -> None:
    if digest is None:
        if expected is not None and file_identity(path.stat()) != expected:
            raise OSError(f"{path} changed after the requested file arrived")
        return
    algorithm, checksum = digest
    with path.open("rb") as stream:
        identity = file_identity(os.fstat(stream.fileno()))
        if expected is not None and identity != expected:
            raise OSError(f"{path} changed after the requested file arrived")
        if stream_digest(stream, algorithm) != checksum:
            raise OSError(f"{path} no longer has the contents of the requested file")
        if file_identity(path.stat()) != identity:
            raise OSError(f"{path} changed while its contents were being checked")


def copy_file_atomic(
    source: Path,
    destination: Path,
    expected: tuple[int, ...] | None = None,
    digest: ReceiptDigest | None = None,
) -> None:
    """Publish a complete copy while preserving an existing destination on failure."""
    with tempfile.NamedTemporaryFile(
        dir=destination.parent, prefix=".ssync-copy-", delete=False
    ) as f:
        staging = Path(f.name)
    try:
        with source.open("rb") as opened:
            # copy2 also takes the metadata from this exact inode. A pathname
            # replacement while it copies cannot substitute another file.
            pinned = Path(f"/proc/self/fd/{opened.fileno()}")
            check_file_version(pinned, expected)
            shutil.copy2(pinned, staging)
            check_file_version(pinned, expected)
        check_file_version(staging, None, digest)
        os.replace(staging, destination)
    finally:
        staging.unlink(missing_ok=True)


def copy_file_atomic_in_dir(
    source: Path,
    root: Path,
    relative_parts: tuple[str, ...],
    expected: tuple[int, ...] | None = None,
    digest: ReceiptDigest | None = None,
) -> None:
    """Publish a verified copy strictly inside ``root`` without following symlinks.

    Every intermediate directory under ``root`` is opened with ``O_NOFOLLOW``,
    and the final ``os.replace`` replaces the leaf entry in that pinned parent
    directory rather than following a leaf symlink outside ``root``.
    """
    if not relative_parts or any(part in ("", ".", "..") or "/" in part for part in relative_parts):
        raise ValueError("invalid relative destination path")
    root.mkdir(parents=True, exist_ok=True)
    parent_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    staging_name: str | None = None
    try:
        for component in relative_parts[:-1]:
            try:
                os.mkdir(component, dir_fd=parent_fd)
            except FileExistsError:
                pass
            next_fd = os.open(component, _DIRECTORY, dir_fd=parent_fd)
            os.close(parent_fd)
            parent_fd = next_fd
        leaf = relative_parts[-1]
        staging_name = f".ssync-copy-{uuid.uuid4().hex[:12]}"
        raw_fd = os.open(
            staging_name,
            os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=parent_fd,
        )
        try:
            with source.open("rb") as opened:
                src_stat = os.fstat(opened.fileno())
                if expected is not None and file_identity(src_stat) != expected:
                    raise OSError(f"{source} changed after the requested file arrived")
                with os.fdopen(os.dup(raw_fd), "wb") as dst_stream:
                    shutil.copyfileobj(opened, dst_stream)
                    dst_stream.flush()
                if expected is not None and file_identity(os.fstat(opened.fileno())) != expected:
                    raise OSError(f"{source} changed after the requested file arrived")
                os.utime(raw_fd, ns=(src_stat.st_atime_ns, src_stat.st_mtime_ns))
                os.fchmod(raw_fd, stat.S_IMODE(src_stat.st_mode))
            if digest is not None:
                algorithm, checksum = digest
                os.lseek(raw_fd, 0, os.SEEK_SET)
                with os.fdopen(os.dup(raw_fd), "rb") as check_stream:
                    if stream_digest(check_stream, algorithm) != checksum:
                        raise OSError(f"{source} no longer has the contents of the requested file")
        finally:
            os.close(raw_fd)
        os.replace(staging_name, leaf, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        staging_name = None
    finally:
        if staging_name is not None:
            try:
                os.unlink(staging_name, dir_fd=parent_fd)
            except OSError:
                pass
        os.close(parent_fd)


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
