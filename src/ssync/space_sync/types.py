from __future__ import annotations

from dataclasses import dataclass, field
from enum import IntEnum, IntFlag
from pathlib import Path

PROTOCOL_MAGIC = b"SS"
PROTOCOL_VERSION = 2
TRANSFER_ID_SIZE = 16
SHA256_SIZE = 32
MAX_TLV_VALUE_SIZE = 65535
MAX_TLV_TOTAL_SIZE = 65535
MAX_FILE_NAME_BYTES = 4096
MAX_RANGES_PER_FRAME = 2048
DEFAULT_CHUNK_SIZE = 1200
DEFAULT_MANIFEST_REPEATS = 3
DEFAULT_METADATA_REPEATS = DEFAULT_MANIFEST_REPEATS
DEFAULT_SOCKET_TIMEOUT = 0.5


class FrameType(IntEnum):
    METADATA = 1
    DATA = 2
    REQUEST = 3
    STATUS = 4
    BEACON = 10


class NodeCapability(IntFlag):
    """What a node can do, advertised in its BEACON."""

    NONE = 0
    RECEIVES = 0x01  # accepts incoming files
    FEEDBACK = 0x02  # sends repair and completion STATUS for files it receives
    SENDS = 0x04  # sends files
    SERVES_REQUESTS = 0x08  # answers LIST and GET


class TransferState(IntEnum):
    INCOMPLETE = 0
    COMPLETE = 1
    HASH_MISMATCH = 2
    PENDING_METADATA = 3
    KEEPALIVE = 4


class StatusKind(IntEnum):
    TRANSFER = 0
    FILE_INFO_RESPONSE = 1
    # The STATUS ID is a request token; the state byte holds a ResultCode.
    REQUEST_RESULT = 2


class RequestOp(IntEnum):
    FILE_INFO = 1
    LIST = 2
    GET = 3
    CANCEL = 4
    QUEUE_INFO = 5
    # Remove a file from the export; TAKE sends it first and removes it once the
    # requester has confirmed it. A node may refuse both (NOT_PERMITTED).
    DELETE = 6
    TAKE = 7


class RequestFlag(IntEnum):
    NOW = 0x01


class RequestField(IntEnum):
    PATH = 1
    INCLUDE_CHECKSUM = 2
    RECURSIVE = 3
    PATTERN = 4
    SAVE_AS = 5
    TRANSFER_ID = 6


class ResultCode(IntEnum):
    ACCEPTED = 0
    NOT_FOUND = 1
    NOT_PERMITTED = 2
    NOT_SUPPORTED = 3
    BUSY = 4
    TOO_LARGE = 5
    BAD_REQUEST = 6
    SUPERSEDED = 7
    # Sender to receiver: this transfer was cancelled here and will not be sent;
    # drop it rather than keep asking for its chunks.
    CANCELLED = 8


class ChecksumType(IntEnum):
    NONE = 0
    CRC32 = 1
    SHA256 = 2


CHECKSUM_DIGEST_SIZES: dict[ChecksumType, int] = {
    ChecksumType.NONE: 0,
    ChecksumType.CRC32: 4,
    ChecksumType.SHA256: 32,
}


class ContentKind(IntEnum):
    FILE = 0
    DIRECTORY_LISTING = 1
    QUEUE_LISTING = 2


class MetadataType(IntEnum):
    MISSION_TAG = 1
    USER_NOTE = 2
    SOURCE_MTIME_NS = 3
    REPLY_PORT = 4
    PRIMARY_FRONTIER = 5
    IN_REPLY_TO = 6
    CONTENT_KIND = 7
    # Per-block CRC-32s, sent after the first pass so a receiver whose whole-file
    # check fails can find and re-request just the damaged blocks.
    BLOCK_CHUNKS = 8  # 4 bytes: chunks per block
    BLOCK_CRCS = 9  # 4-byte first block index, then one 4-byte CRC-32 per block
    # An absolute path on the receiver to move the finished file to. A receiver
    # that does not allow that refuses the transfer.
    DESTINATION = 10


Range = tuple[int, int]


@dataclass(slots=True)
class SenderConfig:
    chunk_size: int = DEFAULT_CHUNK_SIZE
    manifest_repeats: int = DEFAULT_MANIFEST_REPEATS
    inter_packet_delay_s: float = 0.0
    enable_feedback: bool = False
    auto_feedback_discovery: bool = True
    auto_feedback_idle_timeout_s: float = 60.0
    auto_feedback_probe_interval_chunks: int = 64
    feedback_wait_s: float = 2.0
    max_repair_rounds: int = 64
    max_feedback_idle_timeouts: int = 2
    drop_every_nth_data: int = 0
    drop_rate: float = 0.0
    max_data_rate_bps: int = 0
    midstream_repair_max_rounds_per_poll: int = 1
    midstream_repair_max_chunks_per_poll: int = 512
    repair_duplicate_suppression_s: float = 1.0
    beacon_interval_s: float = 1.0
    periodic_metadata_interval_s: float = 10.0
    periodic_metadata_every_n_chunks: int = 0
    tail_redundancy_chunks: int = 4
    revisit_incomplete_passes: int = 0
    revisit_max_rounds_per_pass: int = 8
    primary_feedback_max_rounds: int = 0
    primary_feedback_max_seconds: float = 0.0
    repair_queue_max_pending_requests: int = 1024
    repair_worker_max_chunks_per_burst: int = 256
    initial_pass_repair_max_chunks_per_burst: int = 16
    repair_worker_poll_interval_s: float = 0.01
    streaming_repairs: bool = True
    repair_policy: str = "priority"
    repair_share: float = 0.10
    transfer_silence_timeout_s: float = 60.0
    adaptive_feedback: bool = True
    uplink_loss_timeout_s: float = 5.0
    uplink_repeat_after_s: float = 30.0
    uplink_recovery_hold_s: float = 2.0
    uplink_max_repeat_passes: int = 3
    # For testing: with feedback off, send each file this many times in all
    # under one transfer ID; 0 repeats until the transfer is released or
    # cancelled (a test harness does that once the receiver has the file).
    open_loop_passes: int = 1
    # Pause between those passes.
    open_loop_pass_interval_s: float = 0.0
    # Whole-file digest sent in METADATA and checked by the receiver.
    checksum_type: ChecksumType = ChecksumType.SHA256
    # Hash during the first pass so the first byte leaves at once. Hashing
    # first instead lets a receiver that already has the file confirm it from
    # the first METADATA, before any DATA is sent.
    hash_while_sending: bool = True
    # Block size for per-block CRC-32s (rounded down to whole chunks); 0 disables.
    block_digest_bytes: int = 4 * 1024 * 1024
    max_live_files: int = 64
    max_live_bytes: int = 32 * 1024**3

    @property
    def metadata_repeats(self) -> int:
        return self.manifest_repeats


@dataclass(slots=True)
class ReceiverConfig:
    output_dir: Path
    enable_feedback: bool = False
    keep_part_files_on_complete: bool = False
    status_repeat: int = 3
    periodic_repair_request_s: float = 0.5
    periodic_repair_min_seen_chunks: int = 32
    max_repair_chunks_per_request: int = 256
    repair_pipeline_batches: int = 8
    adaptive_repair_window: bool = True
    repair_pipeline_max_batches: int = 64
    adaptive_leading_hole_boost: bool = True
    leading_hole_start_threshold_chunks: int = 512
    leading_hole_min_span_chunks: int = 2048
    leading_hole_boost_multiplier: int = 4
    leading_hole_max_repair_chunks_per_request: int = 2048
    transfer_inactivity_timeout_s: float = 10.0
    socket_rcvbuf_bytes: int = 8 * 1024 * 1024
    journal_flush_interval_s: float = 0.5
    repair_request_cooldown_s: float = 0.2
    repair_request_inflight_timeout_s: float = 1.5
    beacon_interval_s: float = 1.0
    pre_metadata_max_pending_bytes: int = 8 * 1024 * 1024
    pre_metadata_max_pending_bytes_per_transfer: int = 512 * 1024
    pre_metadata_max_pending_transfers: int = 128
    pre_metadata_ttl_s: float = 30.0
    forward_stream_quiet_s: float = 0.5
    incomplete_retention_s: float = 86400.0
    max_file_size_bytes: int = 8 * 1024**3
    max_active_transfers: int = 64
    max_active_allocation_bytes: int = 32 * 1024**3
    monitor_ipc_socket: Path | None = None
    adaptive_repair_timeout: bool = True
    streaming_repairs: bool = True

    def __post_init__(self) -> None:
        if not 1 <= self.repair_pipeline_batches <= 64:
            raise ValueError("repair_pipeline_batches must be between 1 and 64")
        if not 1 <= self.repair_pipeline_max_batches <= 64:
            raise ValueError("repair_pipeline_max_batches must be between 1 and 64")
        if (
            min(
                self.max_file_size_bytes,
                self.max_active_transfers,
                self.max_active_allocation_bytes,
                self.incomplete_retention_s,
            )
            <= 0
        ):
            raise ValueError("receiver resource limits and retention must be positive")


@dataclass(slots=True)
class SendResult:
    transfer_id_hex: str
    total_chunks: int
    repaired_chunks: int = 0
    repair_rounds: int = 0
    completed: bool = True
    outcome: str = ""
    repeated_chunks: int = 0
    # Why the receiver refused the transfer, when it did (a ResultCode name).
    reason: str = ""

    def __post_init__(self) -> None:
        if not self.outcome:
            self.outcome = "verified_complete" if self.completed else "incomplete"

    @property
    def transmission_complete(self) -> bool:
        return self.completed or self.outcome == "sent_unconfirmed"


@dataclass(slots=True)
class ReceivedTransferInfo:
    transfer_id_hex: str
    file_name: str
    completed: bool
    missing_ranges: list[Range] = field(default_factory=list)
    hash_mismatch: bool = False


@dataclass(slots=True)
class RemoteFileInfo:
    path: str
    exists: bool
    size: int = 0
    mtime_ns: int = 0
    sha256: bytes | None = None
