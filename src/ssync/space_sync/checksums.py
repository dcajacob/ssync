"""Whole-file and block digests for the checksum types named in METADATA."""

from __future__ import annotations

import hashlib
import zlib
from pathlib import Path
from typing import BinaryIO, Protocol

from .types import ChecksumType

READ_SIZE = 1024 * 1024
CHECKSUM_NAMES: dict[str, ChecksumType] = {
    "sha256": ChecksumType.SHA256,
    "crc32": ChecksumType.CRC32,
    "none": ChecksumType.NONE,
}


class Hasher(Protocol):
    def update(self, data: bytes, /) -> None: ...

    def digest(self) -> bytes: ...


class _Crc32:
    def __init__(self) -> None:
        self._value = 0

    def update(self, data: bytes, /) -> None:
        self._value = zlib.crc32(data, self._value)

    def digest(self) -> bytes:
        return self._value.to_bytes(4, "big")


class _NoDigest:
    def update(self, data: bytes, /) -> None:
        pass

    def digest(self) -> bytes:
        return b""


def new_hasher(checksum_type: ChecksumType) -> Hasher:
    if checksum_type == ChecksumType.SHA256:
        return hashlib.sha256()
    if checksum_type == ChecksumType.CRC32:
        return _Crc32()
    return _NoDigest()


def checksum_type_named(name: str) -> ChecksumType:
    try:
        return CHECKSUM_NAMES[name.lower()]
    except KeyError:
        raise ValueError(f"checksum type must be one of {', '.join(CHECKSUM_NAMES)}") from None


def stream_digest(stream: BinaryIO, checksum_type: ChecksumType) -> bytes:
    hasher = new_hasher(checksum_type)
    if checksum_type != ChecksumType.NONE:
        for block in iter(lambda: stream.read(READ_SIZE), b""):
            hasher.update(block)
    return hasher.digest()


def file_digest(path: Path, checksum_type: ChecksumType) -> bytes:
    if checksum_type == ChecksumType.NONE:
        return b""
    with path.open("rb") as stream:
        return stream_digest(stream, checksum_type)
