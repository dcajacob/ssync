from __future__ import annotations

import fcntl
import json
import os
import stat
import time
import uuid
from pathlib import Path

from .storage import STATE_DIR, ReceiverStorage


def _read_boot_id() -> str | None:
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip() or None
    except OSError:
        return None


_BOOT_ID = _read_boot_id()
# BOOTTIME includes suspend, unlike the monotonic timestamps used for IPC.
_BOOT_STARTED_AT_S = time.time() - time.clock_gettime(time.CLOCK_BOOTTIME)


def current_boot_id() -> str | None:
    return _BOOT_ID


def clear_record_is_current_boot(boot_id: object, modified_at_s: float) -> bool:
    if isinstance(boot_id, str):
        return boot_id == current_boot_id()
    # Older acknowledgments and journals have no clock identity. Their file
    # timestamp lets us reject records left by an earlier boot at any uptime.
    return boot_id is None and _BOOT_STARTED_AT_S <= modified_at_s <= time.time()


def clear_request_path(output_dir: Path) -> Path:
    return output_dir / STATE_DIR / "clear-request"


def write_clear_request(output_dir: Path) -> Path:
    storage = ReceiverStorage(output_dir)
    generation = uuid.uuid4().hex
    temporary = f"{STATE_DIR}/clear-request-{generation}.tmp"
    with storage.open(f"{STATE_DIR}/clear-request.lock", "wb", internal=True) as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        with storage.open(temporary, "wb", internal=True) as stream:
            stream.write(generation.encode("ascii"))
        storage.replace(temporary, f"{STATE_DIR}/clear-request", destination_internal=True)
    return clear_request_path(output_dir)


def read_clear_request(output_dir: Path) -> str | None:
    storage = ReceiverStorage(output_dir)
    try:
        with storage.open(f"{STATE_DIR}/clear-request", internal=True) as stream:
            generation = stream.read(128).decode("ascii").strip()
            identity = os.fstat(stream.fileno())
    except FileNotFoundError:
        return None
    if generation:
        return generation
    return (
        f"legacy-{identity.st_dev}-{identity.st_ino}-{identity.st_mtime_ns}-{identity.st_ctime_ns}"
    )


def finish_clear_request(output_dir: Path, generation: str) -> bool:
    storage = ReceiverStorage(output_dir)
    with storage.open(f"{STATE_DIR}/clear-request.lock", "wb", internal=True) as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        if read_clear_request(output_dir) != generation:
            return False
        storage.unlink(f"{STATE_DIR}/clear-request")
        return True


def acknowledge_clear_request(
    output_dir: Path,
    *,
    generation: str | None = None,
    cleared_at_s: float | None = None,
    boot_id: str | None = None,
) -> float:
    timestamp = time.monotonic() if cleared_at_s is None else cleared_at_s
    if generation is None:
        generation = read_clear_request(output_dir) or ""
    storage = ReceiverStorage(output_dir)
    with storage.open(f"{STATE_DIR}/clear-complete.tmp", "wb", internal=True) as stream:
        stream.write(
            json.dumps(
                {
                    "generation": generation,
                    "cleared_at_s": timestamp,
                    "boot_id": current_boot_id() if boot_id is None else boot_id,
                }
            ).encode()
        )
    storage.replace(
        f"{STATE_DIR}/clear-complete.tmp",
        f"{STATE_DIR}/clear-complete",
        destination_internal=True,
    )
    return timestamp


def clear_acknowledgment(output_dir: Path) -> tuple[str, float] | None:
    storage = ReceiverStorage(output_dir)
    try:
        with storage.open(f"{STATE_DIR}/clear-complete", internal=True) as stream:
            acknowledgement = json.loads(stream.read(512))
            modified_at_s = os.fstat(stream.fileno()).st_mtime
        if isinstance(acknowledgement, dict):
            generation = acknowledgement["generation"]
            timestamp = float(acknowledgement["cleared_at_s"])
            boot_id = acknowledgement.get("boot_id")
            if not isinstance(generation, str):
                return None
        else:
            generation, timestamp = "", float(acknowledgement)
            boot_id = None
    except (OSError, ValueError, KeyError, TypeError):
        return None
    if not clear_record_is_current_boot(boot_id, modified_at_s) or not (
        0 < timestamp <= time.monotonic()
    ):
        return None
    return generation, timestamp


def clear_acknowledged_at(output_dir: Path) -> float:
    acknowledgement = clear_acknowledgment(output_dir)
    return acknowledgement[1] if acknowledgement is not None else 0.0


def clear_acknowledgment_signature(output_dir: Path) -> tuple[int, int, int, int] | None:
    storage = ReceiverStorage(output_dir)
    try:
        with storage.open(f"{STATE_DIR}/clear-complete", internal=True) as stream:
            identity = os.fstat(stream.fileno())
    except (OSError, ValueError):
        return None
    return identity.st_dev, identity.st_ino, identity.st_mtime_ns, identity.st_ctime_ns


def consume_clear_request(output_dir: Path) -> bool:
    storage = ReceiverStorage(output_dir)
    try:
        with storage.open(f"{STATE_DIR}/clear-request", internal=True):
            pass
        storage.unlink(f"{STATE_DIR}/clear-request")
    except FileNotFoundError:
        return False
    return True


def _rmtree_at(parent_fd: int, name: str) -> None:
    """Remove a directory tree relative to ``parent_fd`` without following symlinks."""
    child_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
    try:
        for entry in os.listdir(child_fd):
            info = os.stat(entry, dir_fd=child_fd, follow_symlinks=False)
            if stat.S_ISDIR(info.st_mode):
                _rmtree_at(child_fd, entry)
            else:
                os.unlink(entry, dir_fd=child_fd)
    finally:
        os.close(child_fd)
    os.rmdir(name, dir_fd=parent_fd)


def clear_output_dir(output_dir: Path, *, preserve_paths: tuple[Path, ...] = ()) -> tuple[int, int]:
    """Clear payloads, preserving the private state directory and receiver lock.

    The receiver calls this while holding its transfer/finalization lock.
    Offline callers must ensure no receiver is running.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    resolved = output_dir.resolve()
    if output_dir.is_symlink() or resolved in {Path(resolved.anchor), Path.home().resolve()}:
        raise ValueError("refusing to clear unsafe output directory")
    files = directories = 0
    sockets: set[tuple[str, ...]] = set()
    for path in (output_dir / ".ssync-monitor.sock", *preserve_paths):
        try:
            sockets.add(path.resolve().relative_to(resolved).parts)
        except ValueError:
            pass  # Sockets outside the payload tree are unaffected by clear.
    storage = ReceiverStorage(output_dir)

    def clear_directory(fd: int, prefix: tuple[str, ...] = ()) -> None:
        nonlocal files, directories
        for name in os.listdir(fd):
            if not prefix and name == STATE_DIR:
                continue
            parts = (*prefix, name)
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if parts in sockets and stat.S_ISSOCK(info.st_mode):
                continue
            if stat.S_ISDIR(info.st_mode):
                if any(path[: len(parts)] == parts for path in sockets):
                    child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                    try:
                        clear_directory(child, parts)
                        empty = not os.listdir(child)
                    finally:
                        os.close(child)
                    if not empty:
                        continue
                    os.rmdir(name, dir_fd=fd)
                else:
                    _rmtree_at(fd, name)
                directories += 1
            else:
                os.unlink(name, dir_fd=fd)
                files += 1

    with storage.parent("placeholder", internal=True) as (fd, _):
        clear_directory(fd)
    return files, directories
