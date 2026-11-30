from __future__ import annotations

import hashlib
import math
import uuid
from dataclasses import field
from pathlib import Path

from .compat import slotted_dataclass
from .types import TRANSFER_ID_SIZE, ChecksumType, MetadataType, Range


def fetch_prefix(token: bytes) -> str:
    return f"ssync-fetch-{token.hex()}/"


def fetch_landing(name: str, token: bytes | None) -> str:
    if token is None or len(token) != TRANSFER_ID_SIZE:
        return name
    return name.removeprefix(fetch_prefix(token))


@slotted_dataclass
class TransferManifest:
    transfer_id: bytes
    file_name: str
    file_size: int
    chunk_size: int
    total_chunks: int
    # The whole-file digest, of the algorithm named by checksum_type.
    sha256: bytes
    metadata: dict[int, bytes] = field(default_factory=dict)
    checksum_type: ChecksumType = ChecksumType.SHA256

    @property
    def published_name(self) -> str:
        return fetch_landing(self.file_name, self.metadata.get(int(MetadataType.IN_REPLY_TO)))

    @property
    def digest_pending(self) -> bool:
        """The sender hashes while sending; the digest comes in a later METADATA."""
        return not self.sha256 and self.checksum_type != ChecksumType.NONE

    @classmethod
    def from_file(
        cls,
        file_path: Path,
        chunk_size: int,
        remote_name: str | None = None,
        metadata: dict[int, bytes] | None = None,
    ) -> TransferManifest:
        raw = file_path.read_bytes()
        return cls.from_bytes(
            raw=raw,
            file_name=remote_name or file_path.name,
            chunk_size=chunk_size,
            metadata=metadata,
        )

    @classmethod
    def from_bytes(
        cls,
        *,
        raw: bytes,
        file_name: str,
        chunk_size: int,
        metadata: dict[int, bytes] | None = None,
    ) -> TransferManifest:
        file_size = len(raw)
        total_chunks = math.ceil(file_size / chunk_size) if file_size else 0
        return cls(
            transfer_id=uuid.uuid4().bytes,
            file_name=file_name,
            file_size=file_size,
            chunk_size=chunk_size,
            total_chunks=total_chunks,
            sha256=hashlib.sha256(raw).digest(),
            metadata=metadata or {},
        )


@slotted_dataclass
class RepairRequest:
    transfer_id: bytes
    missing_ranges: list[Range]


# Naming alias: METADATA terminology for the same model.
TransferMetadata = TransferManifest
