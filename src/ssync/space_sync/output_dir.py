from __future__ import annotations

import shutil
from pathlib import Path

from .storage import STATE_DIR, ReceiverStorage


def clear_request_path(output_dir: Path) -> Path:
    return output_dir / STATE_DIR / "clear-request"


def write_clear_request(output_dir: Path) -> Path:
    storage = ReceiverStorage(output_dir)
    with storage.open(f"{STATE_DIR}/clear-request", "wb", internal=True):
        pass
    return clear_request_path(output_dir)


def consume_clear_request(output_dir: Path) -> bool:
    storage = ReceiverStorage(output_dir)
    try:
        with storage.open(f"{STATE_DIR}/clear-request", internal=True):
            pass
        storage.unlink(f"{STATE_DIR}/clear-request")
    except FileNotFoundError:
        return False
    return True


def clear_output_dir(output_dir: Path) -> tuple[int, int]:
    """Clear payloads, preserving the private state directory and receiver lock.

    The receiver calls this while holding its transfer/finalization lock.
    Offline callers must ensure no receiver is running.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    resolved = output_dir.resolve()
    if output_dir.is_symlink() or resolved in {Path(resolved.anchor), Path.home().resolve()}:
        raise ValueError("refusing to clear unsafe output directory")
    files = directories = 0
    storage = ReceiverStorage(output_dir)
    with storage.parent("placeholder", internal=True) as (fd, _):
        import os

        for name in os.listdir(fd):
            if name == STATE_DIR:
                continue
            import stat

            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if stat.S_ISDIR(info.st_mode):
                shutil.rmtree(name, dir_fd=fd)
                directories += 1
            else:
                os.unlink(name, dir_fd=fd)
                files += 1
    return files, directories
