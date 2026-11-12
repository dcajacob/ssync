"""On-demand random test payloads for the local link lab."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

PAYLOADS = {
    "1kib": ("1 KiB", 1024),
    "64kib": ("64 KiB", 64 * 1024),
    "1mib": ("1 MiB", 1024**2),
    "16mib": ("16 MiB", 16 * 1024**2),
    "64mib": ("64 MiB", 64 * 1024**2),
    "256mib": ("256 MiB", 256 * 1024**2),
}
NESTED_FILES = {
    "root.bin": 1024,
    "images/frame.bin": 64 * 1024,
    "telemetry/day-001/log.bin": 1024**2,
    "telemetry/day-001/events/event.bin": 4096,
    "checks/empty.bin": 0,
}


def source_identity(path: Path) -> tuple[int, int, int, int, int]:
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def tree_hash(files: list[dict[str, Any]]) -> str:
    manifest = [
        {key: item[key] for key in ("relative_path", "size", "sha256")}
        for item in sorted(files, key=lambda item: item["relative_path"])
    ]
    return hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()


def _cached_random(path: Path, size: int) -> dict[str, Any]:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if path.is_symlink():
        raise ValueError("The cached test file must be a regular file")
    if path.exists():
        if not path.is_file() or path.stat().st_size != size:
            raise ValueError("The cached test file's size changed; start a new lab")
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        return {"path": str(path), "size": size, "sha256": digest}
    return random_file(path, size)


def random_file(path: Path, size: int) -> dict[str, Any]:
    digest = hashlib.sha256()
    stream = tempfile.NamedTemporaryFile(dir=path.parent, prefix=".payload-", delete=False)
    temporary = Path(stream.name)
    try:
        with stream:
            remaining = size
            while remaining:
                block = os.urandom(min(1024**2, remaining))
                stream.write(block)
                digest.update(block)
                remaining -= len(block)
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)
    return {"path": str(path), "size": size, "sha256": digest.hexdigest()}


def select_payload(
    root: Path,
    startup: Path,
    selection: object,
    *,
    stop_requested: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    if selection == "startup":
        if stop_requested is not None and stop_requested():
            raise InterruptedError("Startup preparation cancelled")
        info = json.loads((root / "source.json").read_text())
        identity = source_identity(startup)
        with startup.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            if (opened.st_dev, opened.st_ino) != identity[:2]:
                raise OSError("Startup file changed while preparing the trial")
            digest = hashlib.sha256()
            while True:
                if stop_requested is not None and stop_requested():
                    raise InterruptedError("Startup preparation cancelled")
                block = stream.read(1024**2)
                if not block:
                    break
                digest.update(block)
        if source_identity(startup) != identity:
            raise OSError("Startup file changed while preparing the trial")
        return {
            **info,
            "path": str(startup),
            "size": opened.st_size,
            "sha256": digest.hexdigest(),
            "source_identity": identity,
            "payload": "startup",
        }
    if not isinstance(selection, str) or selection not in {*PAYLOADS, "random", "nested"}:
        raise ValueError("Choose a test file from the payload selector")
    if selection == "nested":
        directory = root / "payloads" / "nested-folders"
        files = [
            {**_cached_random(directory / relative, size), "relative_path": relative}
            for relative, size in NESTED_FILES.items()
        ]
        return {
            "kind": "directory",
            "path": str(directory),
            "payload": "nested",
            "files": files,
            "size": sum(item["size"] for item in files),
            "sha256": tree_hash(files),
        }
    key = secrets.choice(list(PAYLOADS)) if selection == "random" else selection
    _, size = PAYLOADS[key]
    info = _cached_random(root / "payloads" / f"random-{key}.bin", size)
    return {**info, "payload": key, "selection": selection}
