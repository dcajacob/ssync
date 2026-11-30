"""Conditional removal of a directory entry owned by a completed operation."""

from __future__ import annotations

import ctypes
import errno
import logging
import os
import socket
import stat
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

from .storage import file_identity, unix_socket_path_problem

LOGGER = logging.getLogger(__name__)
CLAIM_PREFIX = ".ssync-claim-"


@contextmanager
def _open_directory(path: str | Path, parent_fd: int | None = None) -> Iterator[int]:
    flags = os.O_RDONLY | os.O_DIRECTORY
    if parent_fd is not None:  # only the private staging entry must never be a symlink
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags, dir_fd=parent_fd)
    try:
        yield fd
    finally:
        os.close(fd)


def _rename_noreplace(
    src_name: str, src_fd: int, dst_name: str, dst_fd: int
) -> None:
    """Move ``src_name`` to ``dst_name`` without replacing an existing entry."""
    rename = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if rename is not None:
        rename.argtypes = [
            ctypes.c_int,
            ctypes.c_char_p,
            ctypes.c_int,
            ctypes.c_char_p,
            ctypes.c_uint,
        ]
        rename.restype = ctypes.c_int
        if rename(src_fd, os.fsencode(src_name), dst_fd, os.fsencode(dst_name), 1) == 0:
            return
        error = ctypes.get_errno()
        if error not in {errno.ENOSYS, errno.EOPNOTSUPP, errno.EINVAL}:
            raise OSError(error, os.strerror(error), dst_name)
    # Older filesystems and C libraries can still publish non-directory leaves.
    os.link(src_name, dst_name, src_dir_fd=src_fd, dst_dir_fd=dst_fd, follow_symlinks=False)
    os.unlink(src_name, dir_fd=src_fd)


def _restore(name: str, claim_fd: int, parent_fd: int) -> None:
    """Put back even a directory or socket without displacing its new owner."""
    _rename_noreplace(name, claim_fd, name, parent_fd)


@contextmanager
def claim_path(path: Path, expected: os.stat_result) -> Iterator[Callable[[], None] | None]:
    """Claim an entry for deletion, or restore it if its owner didn't commit.

    Only the captured private name is ever unlinked. A publisher can replace
    the original name at any time. A crash or a restore conflict leaves the
    captured entry under its original basename inside the logged directory.
    """
    with _open_directory(path.parent) as parent_fd:
        try:
            before = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            yield None
            return
        if file_identity(before) != file_identity(expected):
            yield None
            return
        staging = CLAIM_PREFIX + uuid.uuid4().hex
        os.mkdir(staging, mode=0o700, dir_fd=parent_fd)
        try:
            with _open_directory(staging, parent_fd) as claim_fd:
                try:
                    os.rename(path.name, path.name, src_dir_fd=parent_fd, dst_dir_fd=claim_fd)
                except FileNotFoundError:
                    yield None
                    return
                claimed = True

                def remove() -> None:
                    nonlocal claimed
                    os.unlink(path.name, dir_fd=claim_fd)
                    claimed = False

                try:
                    moved = os.stat(path.name, dir_fd=claim_fd, follow_symlinks=False)
                    # rename updates ctime. Check the pinned object's other version
                    # fields and its type after moving it out of the published name.
                    same = file_identity(moved)[:4] == file_identity(expected)[:4]
                    yield (
                        remove
                        if same and stat.S_IFMT(moved.st_mode) == stat.S_IFMT(expected.st_mode)
                        else None
                    )
                finally:
                    if claimed:
                        try:
                            _restore(path.name, claim_fd, parent_fd)
                        except OSError:
                            # Report the pinned parent even if a publisher renamed it.
                            parent = Path(f"/proc/self/fd/{parent_fd}").resolve()
                            LOGGER.warning(
                                "could not restore %s; recover its entry from %s",
                                path,
                                parent / staging / path.name,
                                exc_info=True,
                            )
        finally:
            try:
                os.rmdir(staging, dir_fd=parent_fd)
            except OSError as exc:
                if exc.errno not in {errno.ENOTEMPTY, errno.EEXIST}:
                    raise


def bind_unix_socket(
    sock: socket.socket,
    path: Path,
    *,
    mode: int = 0o600,
    gid: int | None = None,
    backlog: int | None = None,
) -> os.stat_result:
    """Bind ``sock`` at ``path`` without umask exposure or bind-then-lstat races.

    When a short sibling temporary name fits ``UNIX_SOCKET_PATH_MAX``, the
    socket is bound privately, chowned before chmodded, optionally listened,
    lstat'd to capture our own inode, and published via ``RENAME_NOREPLACE``
    so it can never displace a concurrent replacement entry.
    """
    temp = path.parent / f".s{uuid.uuid4().hex[:8]}"
    use_temp = unix_socket_path_problem(temp) is None
    bind_target = temp if use_temp else path
    bound = False
    try:
        sock.bind(str(bind_target))
        bound = True
        if gid is not None:
            os.chown(bind_target, -1, gid)
        os.chmod(bind_target, mode)
        if backlog is not None:
            sock.listen(backlog)
        info = bind_target.lstat()
        if not stat.S_ISSOCK(info.st_mode):
            raise OSError(f"bound path is not a socket: {bind_target}")
        if use_temp:
            with _open_directory(path.parent) as parent_fd:
                _rename_noreplace(temp.name, parent_fd, path.name, parent_fd)
                # Refresh ctime updated by rename while verifying it is still our own inode.
                try:
                    published = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
                except OSError:
                    return info
                if (
                    published.st_dev == info.st_dev
                    and published.st_ino == info.st_ino
                    and stat.S_ISSOCK(published.st_mode)
                ):
                    return published
        return info
    except BaseException:
        if bound and use_temp:
            temp.unlink(missing_ok=True)
        elif bound and not use_temp:
            try:
                current = path.lstat()
                if stat.S_ISSOCK(current.st_mode):
                    path.unlink(missing_ok=True)
            except OSError:
                pass
        raise
